package chaos_test

import (
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"agentd.dev/agentd/internal/app"
	"agentd.dev/agentd/internal/config"
	"agentd.dev/agentd/internal/pluginmgr"
	"agentd.dev/agentd/internal/procgroup"
	"agentd.dev/agentd/internal/transport"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	"agentd.dev/agentd/sdk/go/agentd/v1/agentdv1connect"
	"connectrpc.com/connect"
)

func TestChaos10PluginReloadDrainsLiveGeneration(t *testing.T) {
	root := t.TempDir()
	cfg := config.Config{
		Profile: "chaos10", DataDir: filepath.Join(root, "profile"), PluginsDir: filepath.Join(root, "plugins"),
		LocalAuth: true, PluginAllowlist: make(map[string]string),
	}
	if err := os.MkdirAll(cfg.PluginsDir, 0700); err != nil {
		t.Fatal(err)
	}
	source := filepath.Join(root, "fixture.go")
	if err := os.WriteFile(source, []byte(reloadPluginSource), 0600); err != nil {
		t.Fatal(err)
	}
	name := "agentd-driver-chaos-reload"
	if runtime.GOOS == "windows" {
		name += ".exe"
	}
	active := filepath.Join(cfg.PluginsDir, name)
	next := filepath.Join(root, "next-"+name)
	digest := func(path string) string {
		t.Helper()
		hash, err := procgroup.ExecutableSHA256(path)
		if err != nil {
			t.Fatal(err)
		}
		return hash
	}
	for version, path := range map[string]string{"first": active, "second": next} {
		cmd := exec.CommandContext(t.Context(), "go", "build", "-ldflags=-X main.version="+version, "-o", path, source)
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("build fixture: %v\n%s", err, out)
		}
	}
	cfg.PluginAllowlist[name] = digest(active)
	application, err := app.Compose(t.Context(), cfg, nil)
	if err != nil {
		t.Fatal(err)
	}
	old := application.Plugins[0].Client
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = application.Kernel.Shutdown(ctx)
		application.Close()
	})

	const master = "chaos10-local-operator"
	handler := transport.NewDaemonServer(cfg, application.MachineID, application.Kernel).
		WithLocalAuthToken(master).WithEventBus(application.Bus).WithPluginManager(application.PluginSupervisor).Handler()
	// Serialize test allowlist writes with requests inspecting the profile.
	var configMu sync.RWMutex
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		configMu.RLock()
		defer configMu.RUnlock()
		handler.ServeHTTP(w, r)
	}))
	defer ts.Close()
	application.Kernel.WithLocalEndpoint(ts.URL).WithLocalAuthEnabled(true)
	client := agentdv1connect.NewDaemonServiceClient(ts.Client(), ts.URL)
	ctx, cancel := context.WithTimeout(t.Context(), 25*time.Second)
	defer cancel()

	scopeFile := filepath.Join(root, "scoped-token")
	start := func(id, version string, scoped bool) *pb.StartRunResponse {
		t.Helper()
		spec := &pb.RunSpec{RunId: id, RuntimeId: "chaos-reload"}
		if scoped {
			spec.AgentVisibility = pb.AgentVisibility_AGENT_VISIBILITY_SIBLINGS_READONLY
			spec.WorkspaceGroup = "chaos10-group"
			spec.Metadata = map[string]string{"scope_file": scopeFile}
		}
		resp, err := client.StartRun(ctx, chaosAuth(&pb.StartRunRequest{Spec: spec}, master))
		if err != nil {
			t.Fatal(err)
		}
		run, err := client.GetRun(ctx, chaosAuth(&pb.GetRunRequest{RunId: id}, master))
		if err != nil {
			t.Fatal(err)
		}
		if got := run.Msg.GetNativeSessionHandle(); got != version+"/"+id {
			t.Fatalf("run %s opened on %q, want %s", id, got, version)
		}
		return resp.Msg
	}
	finish := func(run *pb.StartRunResponse, version string) {
		t.Helper()
		cmd := &pb.DeliverInputRequest{RunId: run.GetRunId(), CommandId: "finish-" + run.GetRunId(),
			Input: &pb.DeliverInputCommand{InputId: "finish", Content: "finish", Mode: pb.DeliveryMode_DELIVERY_MODE_WHEN_IDLE}}
		res, err := client.DeliverInput(ctx, chaosAuth(cmd, master))
		if err != nil || !res.Msg.GetResult().GetAccepted() {
			t.Fatalf("finish run %s: %v, %v", run.GetRunId(), res, err)
		}
		eventReq := &pb.SubscribeEventsRequest{StreamId: run.GetStreamId(), Follow: true}
		stream, err := client.SubscribeEvents(ctx, chaosAuth(eventReq, master))
		if err != nil {
			t.Fatal(err)
		}
		defer stream.Close()
		var exited, completed bool
		for stream.Receive() {
			event := stream.Msg().GetRecord().GetControlEvent()
			if completed {
				t.Fatalf("trailing event after Run %s completed", run.GetRunId())
			}
			switch event.GetKind() {
			case pb.ControlEventKind_CONTROL_EVENT_KIND_RUNTIME_ENDED:
				if exited || event.GetRunState() != pb.RunState_RUN_STATE_SUCCEEDED || event.GetMessage() != version {
					t.Fatalf("unexpected plugin exit for %s: %v", run.GetRunId(), event)
				}
				exited = true
			case pb.ControlEventKind_CONTROL_EVENT_KIND_RUN_TERMINAL:
				if !exited || event.GetRunState() != pb.RunState_RUN_STATE_SUCCEEDED ||
					event.GetCleanupState() != pb.CleanupState_CLEANUP_STATE_CONFIRMED {
					t.Fatalf("unexpected terminal for %s: %v", run.GetRunId(), event)
				}
				completed = true
			}
		}
		if !completed || stream.Err() != nil {
			t.Fatalf("incomplete subscription for %s: %v", run.GetRunId(), stream.Err())
		}
	}
	list := func() []*pb.PluginRuntimeStatus {
		t.Helper()
		resp, err := client.ListPlugins(ctx, chaosAuth(&pb.ListPluginsRequest{}, master))
		if err != nil {
			t.Fatal(err)
		}
		return resp.Msg.GetPlugins()
	}
	reloadReq := &pb.ReloadPluginsRequest{PluginNames: []string{name}, DrainTimeoutSeconds: 20}
	reload := func() *pb.ReloadPluginsResponse {
		t.Helper()
		resp, err := client.ReloadPlugins(ctx, chaosAuth(reloadReq, master))
		if err != nil {
			t.Fatal(err)
		}
		return resp.Msg
	}

	run1 := start("run-1", "first", true)
	first := requirePluginGeneration(t, list(), name, "first", pb.PluginLifecycleState_PLUGIN_LIFECYCLE_STATE_LOADED)
	scope, err := os.ReadFile(scopeFile)
	if err != nil {
		t.Fatal(err)
	}
	if _, valid := application.Kernel.ValidateScopedToken(string(scope)); !valid {
		t.Fatal("fixture did not receive a valid scoped run token")
	}
	if _, err := client.ListPlugins(ctx, chaosAuth(&pb.ListPluginsRequest{}, string(scope))); connect.CodeOf(err) != connect.CodePermissionDenied {
		t.Fatalf("ListPlugins scoped bearer: %v", err)
	}
	if _, err := client.ReloadPlugins(ctx, chaosAuth(reloadReq, string(scope))); connect.CodeOf(err) != connect.CodePermissionDenied {
		t.Fatalf("ReloadPlugins scoped bearer: %v", err)
	}

	expected := digest(next)
	// Move the running executable aside before publishing a replacement. Its
	// image remains intact while Run 1 drains.
	if err := os.Rename(active, filepath.Join(root, "old-"+name)); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(next, active); err != nil {
		t.Fatal(err)
	}
	configMu.Lock()
	cfg.PluginAllowlist[name] = expected
	configMu.Unlock()
	swapped := reload()
	if len(swapped.GetErrors()) != 0 || !slices.Equal(swapped.GetReloaded(), []string{name}) || !slices.Equal(swapped.GetDraining(), []string{name}) {
		t.Fatalf("swap result: %v", swapped)
	}
	second := requirePluginGeneration(t, list(), name, "second", pb.PluginLifecycleState_PLUGIN_LIFECYCLE_STATE_LOADED)
	draining := requirePluginGeneration(t, list(), name, "first", pb.PluginLifecycleState_PLUGIN_LIFECYCLE_STATE_DRAINING)
	if draining.GetGeneration() != first.GetGeneration() || draining.GetActiveUses() < 1 || second.GetGeneration() <= first.GetGeneration() || old.Exited() {
		t.Fatalf("incorrect generation routing after swap: %v, %v", second, draining)
	}

	finish(start("run-2", "second", false), "second")
	finish(run1, "first")
	ticker := time.NewTicker(20 * time.Millisecond)
	defer ticker.Stop()
	for {
		statuses := list()
		if old.Exited() && !slices.ContainsFunc(statuses, func(p *pb.PluginRuntimeStatus) bool { return p.GetGeneration() == first.GetGeneration() }) {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatal("first generation did not exit after Run 1 closed")
		case <-ticker.C:
		}
	}

	configMu.Lock()
	cfg.PluginAllowlist[name] = strings.Repeat("0", 64)
	configMu.Unlock()
	failed := reload()
	if len(failed.GetErrors()) != 1 || !strings.Contains(failed.GetErrors()[0], "sha256 mismatch") || len(failed.GetReloaded()) != 0 {
		t.Fatalf("expected failed stage on SHA-256 mismatch: %v", failed)
	}
	stillLive := requirePluginGeneration(t, list(), name, "second", pb.PluginLifecycleState_PLUGIN_LIFECYCLE_STATE_LOADED)
	if stillLive.GetGeneration() != second.GetGeneration() {
		t.Fatalf("failed swap replaced the live generation: %v", stillLive)
	}
	finish(start("run-3", "second", false), "second")

	if err := pluginmgr.SetEnabled(cfg, name, false); err != nil {
		t.Fatal(err)
	}
	disabled := reload()
	if len(disabled.GetErrors()) != 0 || !slices.Equal(disabled.GetReloaded(), []string{name}) {
		t.Fatal(disabled)
	}
	requirePluginGeneration(t, list(), name, "second", pb.PluginLifecycleState_PLUGIN_LIFECYCLE_STATE_DISABLED)
	_, err = client.StartRun(ctx, chaosAuth(&pb.StartRunRequest{Spec: &pb.RunSpec{RuntimeId: "chaos-reload"}}, master))
	if connect.CodeOf(err) != connect.CodeFailedPrecondition {
		t.Fatalf("disabled runtime remained registered: %v", err)
	}
}

func requirePluginGeneration(t *testing.T, plugins []*pb.PluginRuntimeStatus, name, version string, state pb.PluginLifecycleState) *pb.PluginRuntimeStatus {
	t.Helper()
	for _, p := range plugins {
		if p.GetName() == name && p.GetPluginVersion() == version && p.GetState() == state {
			return p
		}
	}
	t.Fatalf("missing plugin %s version %s state %s in %v", name, version, state, plugins)
	return nil
}

const reloadPluginSource = `package main

import (
	"context"
	"os"
	"sync"

	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	plugin "github.com/hashicorp/go-plugin"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/types/known/timestamppb"
)

var version string

type driver struct {
	pb.UnimplementedDriverPluginServiceServer
	sessions sync.Map
}

func (d *driver) GetPluginManifest(context.Context, *pb.GetPluginManifestRequest) (*pb.GetPluginManifestResponse, error) {
	return &pb.GetPluginManifestResponse{ApiVersion: "1", PluginVersion: version, RuntimeIds: []string{"chaos-reload"}}, nil
}
func (d *driver) ProbePluginRuntime(context.Context, *pb.ProbePluginRuntimeRequest) (*pb.ProbePluginRuntimeResponse, error) {
	return &pb.ProbePluginRuntimeResponse{Runtime: &pb.RuntimeDescriptor{RuntimeId: "chaos-reload", Installed: true}}, nil
}
func (d *driver) OpenPluginSession(_ context.Context, r *pb.OpenPluginSessionRequest) (*pb.OpenPluginSessionResponse, error) {
	spec := r.GetSpec()
	if path := spec.GetMetadata()["scope_file"]; path != "" {
		if err := os.WriteFile(path, []byte(spec.GetRunCredentials()["AGENTD_RUN_TOKEN"]), 0600); err != nil {
			return nil, err
		}
	}
	id := spec.GetRunId()
	d.sessions.Store(id, make(chan struct{}, 1))
	return &pb.OpenPluginSessionResponse{PluginSessionId: id, NativeSessionHandle: version + "/" + id}, nil
}
func (d *driver) DeliverPluginInput(_ context.Context, r *pb.DeliverPluginInputRequest) (*pb.DeliverPluginInputResponse, error) {
	channel, ok := d.sessions.Load(r.GetPluginSessionId())
	if ok {
		select {
		case channel.(chan struct{}) <- struct{}{}:
		default:
		}
	}
	return &pb.DeliverPluginInputResponse{Result: &pb.CommandResult{Accepted: ok, DeliveryStatus: pb.DeliveryStatus_DELIVERY_STATUS_STARTED}}, nil
}
func (d *driver) StreamPluginRecords(r *pb.StreamPluginRecordsRequest, stream pb.DriverPluginService_StreamPluginRecordsServer) error {
	channel, ok := d.sessions.Load(r.GetPluginSessionId())
	if !ok {
		return nil
	}
	select {
	case <-channel.(chan struct{}):
	case <-stream.Context().Done():
		return stream.Context().Err()
	}
	return stream.Send(&pb.StreamPluginRecordsResponse{Record: &pb.RecordEnvelope{
		Seq: 1, ObservedAt: timestamppb.Now(),
		Payload: &pb.RecordEnvelope_ControlEvent{ControlEvent: &pb.ControlEvent{
			Kind: pb.ControlEventKind_CONTROL_EVENT_KIND_RUN_TERMINAL, RunState: pb.RunState_RUN_STATE_SUCCEEDED,
			Message: version, CleanupState: pb.CleanupState_CLEANUP_STATE_CONFIRMED,
		}},
	}})
}
func (d *driver) ClosePluginSession(_ context.Context, r *pb.ClosePluginSessionRequest) (*pb.ClosePluginSessionResponse, error) {
	d.sessions.Delete(r.GetPluginSessionId())
	return &pb.ClosePluginSessionResponse{CleanupState: pb.CleanupState_CLEANUP_STATE_CONFIRMED}, nil
}

type grpcPlugin struct{ plugin.NetRPCUnsupportedPlugin }

func (grpcPlugin) GRPCServer(_ *plugin.GRPCBroker, server *grpc.Server) error {
	pb.RegisterDriverPluginServiceServer(server, &driver{})
	return nil
}
func (grpcPlugin) GRPCClient(context.Context, *plugin.GRPCBroker, *grpc.ClientConn) (any, error) {
	panic("server only")
}
func main() {
	plugin.Serve(&plugin.ServeConfig{
		HandshakeConfig: plugin.HandshakeConfig{ProtocolVersion: 1, MagicCookieKey: "AGENTD_DRIVER_PLUGIN", MagicCookieValue: "agentd-v1-driver-spi"},
		Plugins: map[string]plugin.Plugin{"agentd_driver": grpcPlugin{}}, GRPCServer: plugin.DefaultGRPCServer,
	})
}
`
