// SPDX-License-Identifier: Apache-2.0

package chaos_test

import (
	"context"
	"errors"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"agentd.dev/agentd/internal/app"
	"agentd.dev/agentd/internal/config"
	"agentd.dev/agentd/internal/core"
	"agentd.dev/agentd/internal/pluginmgr"
	"agentd.dev/agentd/internal/procgroup"
	"agentd.dev/agentd/internal/transport"
	"agentd.dev/agentd/internal/vault"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	"agentd.dev/agentd/sdk/go/agentd/v1/agentdv1connect"
	"connectrpc.com/connect"
	"google.golang.org/protobuf/encoding/protojson"
)

const (
	chaosVaultInitial = "ghp_ChaosGate11SecretValue9876543210"
	chaosVaultRotated = "ghp_RotatedChaosGate11Secret55555555"
	chaosVaultAlias   = "github_token"
	chaosVaultMarker  = "{{agentd:secret:" + chaosVaultAlias + "}}"
	chaosHookRejected = pb.FailureCode_FAILURE_CODE_HOOK_REJECTED
)

func TestChaos11SecretVaultRoundTrip(t *testing.T) {
	// The plugin and its parent must share a test key independently of
	// whether either process can access the desktop keyring.
	t.Setenv("AGENTD_MASTER_KEY", strings.Repeat("11", 32))
	root := t.TempDir()
	cfg := config.Config{
		Profile: "chaos11", DataDir: filepath.Join(root, "daemon"),
		PluginsDir: filepath.Join(root, "plugins"), RuntimesDir: filepath.Join(root, "runtimes"),
		HooksDir: filepath.Join(root, "hooks"), AllowedWorkspaceRoot: []string{root},
		LocalAuth: true, PluginAllowlist: make(map[string]string),
	}
	vaultCfg := config.Config{Profile: cfg.Profile, DataDir: filepath.Join(root, "vault-profile")}
	if err := os.MkdirAll(cfg.PluginsDir, 0o700); err != nil {
		t.Fatal(err)
	}
	source := filepath.Join(root, "vault_driver.go")
	if err := os.WriteFile(source, []byte(chaosVaultDriverSource), 0o600); err != nil {
		t.Fatal(err)
	}
	hookName := "agentd-hook-secret-vault"
	driverName := "agentd-driver-vault-chaos"
	if runtime.GOOS == "windows" {
		hookName += ".exe"
		driverName += ".exe"
	}
	cfg.PluginAllowlist[hookName] = buildVaultChaosPlugin(t, cfg.PluginsDir, hookName, "../../cmd/agentd-hook-secret-vault")
	cfg.PluginAllowlist[driverName] = buildVaultChaosPlugin(t, cfg.PluginsDir, driverName, source)
	for key, value := range map[string]string{"profile": vaultCfg.Profile, "data_dir": vaultCfg.DataDir} {
		if err := pluginmgr.SetOption(cfg, hookName, key, value); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := vault.Set(vaultCfg, vault.SetRequest{
		Name: chaosVaultAlias, Value: chaosVaultInitial, AllowedRuntimes: []string{"vault-driver"},
	}); err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithTimeout(t.Context(), 40*time.Second)
	defer cancel()
	application, err := app.Compose(ctx, cfg, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		shutdown, stop := context.WithTimeout(context.Background(), 5*time.Second)
		defer stop()
		if err := application.Kernel.Shutdown(shutdown); err != nil {
			t.Error(err)
		}
		application.Close()
	})
	if len(application.Plugins) != 1 || len(application.HookPlugins) != 1 ||
		application.HookPlugins[0].SHA256 != cfg.PluginAllowlist[hookName] ||
		application.Plugins[0].SHA256 != cfg.PluginAllowlist[driverName] {
		t.Fatal("expected both SHA-256 approved plugins to be loaded")
	}

	const auth = "chaos11-local-operator"
	daemon := transport.NewDaemonServer(cfg, application.MachineID, application.Kernel).
		WithLocalAuthToken(auth).WithEventBus(application.Bus)
	httpServer := httptest.NewServer(daemon.Handler())
	defer httpServer.Close()
	client := agentdv1connect.NewDaemonServiceClient(httpServer.Client(), httpServer.URL)
	denialMarker := filepath.Join(root, "unauthorized-opened")
	makeSpec := func(id, runtimeID string) *pb.RunSpec {
		return &pb.RunSpec{
			RunId: id, RuntimeId: runtimeID, Prompt: "Use " + chaosVaultMarker,
			Workspace: &pb.WorkspaceSpec{Mode: pb.WorkspaceMode_WORKSPACE_MODE_LOCAL_DIR, LocalPath: root},
			Metadata:  map[string]string{"unauthorized_open_marker": denialMarker, "vault_refs": chaosVaultAlias},
		}
	}

	exerciseRun := func(id, expected string, testSteer bool) {
		t.Helper()
		resp, err := client.StartRun(ctx, chaosAuth(&pb.StartRunRequest{Spec: makeSpec(id, "vault-driver")}, auth))
		if err != nil {
			t.Fatal(err)
		}
		eventReq := &pb.SubscribeEventsRequest{StreamId: resp.Msg.GetStreamId(), Follow: true}
		stream, err := client.SubscribeEvents(ctx, chaosAuth(eventReq, auth))
		if err != nil {
			t.Fatal(err)
		}
		defer stream.Close()

		deliver := func(inputID, content string, parts ...*pb.InputPart) *pb.CommandResult {
			t.Helper()
			req := &pb.DeliverInputRequest{RunId: id, CommandId: id + "-" + inputID,
				Input: &pb.DeliverInputCommand{InputId: inputID, Content: content, Parts: parts, Mode: pb.DeliveryMode_DELIVERY_MODE_NOW}}
			got, err := client.DeliverInput(ctx, chaosAuth(req, auth))
			if err != nil {
				t.Fatal(err)
			}
			return got.Msg.GetResult()
		}

		var streamed []*pb.RecordEnvelope
		for stream.Receive() {
			rec := stream.Msg().GetRecord()
			streamed = append(streamed, rec)
			if rec.GetSemanticEvent().GetKind() == pb.SemanticEventKind_SEMANTIC_EVENT_KIND_ASSISTANT_TEXT_DELTA {
				break
			}
		}
		checkVaultChaosRecords(t, "SubscribeEvents", streamed, vaultCfg, expected)

		if testSteer {
			if got := deliver("steer", "Steer with "+chaosVaultMarker, &pb.InputPart{Kind: "text", Text: chaosVaultMarker}); !got.GetAccepted() {
				t.Fatal("driver did not receive annotated steer input")
			}
			if got := deliver("reject", "Use {{agentd:secret:other_secret}}"); got.GetAccepted() ||
				got.GetFailure().GetCode() != chaosHookRejected || !strings.Contains(got.GetFailure().GetMessage(), "was not injected when run started") {
				t.Fatal("steer referencing an uninjected secret did not fail closed")
			}
		}
		if !deliver("finish", "finish").GetAccepted() {
			t.Fatal("driver refused to finish")
		}
		for stream.Receive() {
			streamed = append(streamed, stream.Msg().GetRecord())
		}
		if err := stream.Err(); err != nil {
			t.Fatal(err)
		}
		if terminal := streamed[len(streamed)-1].GetControlEvent(); terminal.GetKind() != pb.ControlEventKind_CONTROL_EVENT_KIND_RUN_TERMINAL ||
			terminal.GetRunState() != pb.RunState_RUN_STATE_SUCCEEDED {
			t.Fatal("driver run did not finish successfully")
		}
		checkVaultChaosRecords(t, "SubscribeEvents after completion", streamed, vaultCfg, expected)

		persisted, err := application.Store.ListRecordsAfter(ctx, eventReq.GetStreamId(), 0, 100)
		if err != nil {
			t.Fatal(err)
		}
		checkVaultChaosRecords(t, "SQLite WAL", persisted, vaultCfg, expected)
		if meta, found, err := application.Store.GetRunHybridMeta(ctx, id); err != nil || !found ||
			meta.Metadata["vault_injected"] != chaosVaultAlias || meta.Metadata["vault_audited"] != "true" {
			t.Fatalf("vault audit metadata lost or redacted: found=%v meta=%v err=%v", found, meta.Metadata, err)
		}
	}

	exerciseRun("initial", chaosVaultInitial, true)
	deniedSpec := makeSpec("unauthorized", "vault-denied")
	_, err = client.StartRun(ctx, chaosAuth(&pb.StartRunRequest{Spec: deniedSpec}, auth))
	if connect.CodeOf(err) != connect.CodePermissionDenied ||
		!strings.Contains(err.Error(), `vault secret "github_token" is not available or not authorized for runtime "vault-denied"`) {
		t.Fatal("unauthorized runtime did not receive a fail-closed policy rejection")
	}
	// StartRun maps both hook and policy rejection to PermissionDenied on the wire.
	_, err = application.Kernel.StartRun(ctx, makeSpec("unauthorized-kernel", "vault-denied"), 0)
	var policy *core.PolicyError
	if !errors.As(err, &policy) || policy.Code != chaosHookRejected {
		t.Fatal("unauthorized runtime was not rejected by the hook")
	}
	if _, err := os.Stat(denialMarker); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("an unauthorized run reached OpenPluginSession")
	}
	if _, err := client.GetRun(ctx, chaosAuth(&pb.GetRunRequest{RunId: deniedSpec.GetRunId()}, auth)); connect.CodeOf(err) != connect.CodeNotFound {
		t.Fatal("unauthorized run was persisted")
	}

	if _, err := vault.Rotate(vaultCfg, chaosVaultAlias, chaosVaultRotated); err != nil {
		t.Fatal(err)
	}
	exerciseRun("rotated", chaosVaultRotated, false)
}

func buildVaultChaosPlugin(t *testing.T, pluginsDir, name, target string) string {
	t.Helper()
	path := filepath.Join(pluginsDir, name)
	cmd := exec.CommandContext(t.Context(), "go", "build", "-o", path, target)
	cmd.Env = append(os.Environ(), "CGO_ENABLED=0")
	procgroup.Configure(cmd)
	cmd.Cancel = func() error {
		procgroup.Terminate(cmd, 100*time.Millisecond)
		return nil
	}
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("build plugin %s: %v\n%s", name, err, out)
	}
	hash, err := procgroup.ExecutableSHA256(path)
	if err != nil {
		t.Fatal(err)
	}
	return hash
}

func checkVaultChaosRecords(t *testing.T, source string, records []*pb.RecordEnvelope, cfg config.Config, expected string) {
	t.Helper()
	found := false
	for _, record := range records {
		raw, err := protojson.Marshal(record)
		if err != nil {
			t.Fatal(err)
		}
		if strings.Contains(string(raw), chaosVaultInitial) || strings.Contains(string(raw), chaosVaultRotated) {
			t.Fatalf("%s exposed a raw vault value", source)
		}
		event := record.GetSemanticEvent()
		if event.GetKind() != pb.SemanticEventKind_SEMANTIC_EVENT_KIND_ASSISTANT_TEXT_DELTA {
			continue
		}
		if event.GetText() != "assistant echoed: "+chaosVaultMarker || !record.GetRedacted() {
			t.Fatalf("%s did not apply the named redaction", source)
		}
		revealed, count, err := vault.RevealText(cfg, event.GetText())
		if err != nil || count != 1 || revealed != "assistant echoed: "+expected {
			t.Fatalf("%s did not reveal the expected local vault value", source)
		}
		found = true
	}
	if !found {
		t.Fatalf("%s did not receive the fixture's assistant output", source)
	}
}

// This driver runs out of process and checks the real, unmasked RunSpec delivered
// by the daemon. It deliberately writes a synthetic credential to its event stream.
const chaosVaultDriverSource = `package main

import (
	"context"
	"errors"
	"os"
	"strings"
	"sync"

	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	plugin "github.com/hashicorp/go-plugin"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/types/known/timestamppb"
)

const (
	initial = "` + chaosVaultInitial + `"
	rotated = "` + chaosVaultRotated + `"
	annotation = "$GITHUB_TOKEN (` + chaosVaultMarker + `)"
)

type session struct {
	value string
	finish chan struct{}
	once sync.Once
}

type driver struct {
	pb.UnimplementedDriverPluginServiceServer
	sessions sync.Map
}

func (*driver) GetPluginManifest(context.Context, *pb.GetPluginManifestRequest) (*pb.GetPluginManifestResponse, error) {
	return &pb.GetPluginManifestResponse{
		ApiVersion: "1", PluginVersion: "test", RuntimeIds: []string{"vault-driver", "vault-denied"},
	}, nil
}

func (*driver) ProbePluginRuntime(_ context.Context, req *pb.ProbePluginRuntimeRequest) (*pb.ProbePluginRuntimeResponse, error) {
	return &pb.ProbePluginRuntimeResponse{Runtime: &pb.RuntimeDescriptor{RuntimeId: req.GetRuntimeId(), Installed: true}}, nil
}

func (d *driver) OpenPluginSession(_ context.Context, req *pb.OpenPluginSessionRequest) (*pb.OpenPluginSessionResponse, error) {
	spec := req.GetSpec()
	if spec.GetRuntimeId() == "vault-denied" {
		if err := os.WriteFile(spec.GetMetadata()["unauthorized_open_marker"], nil, 0o600); err != nil {
			return nil, errors.New("could not record unauthorized driver open")
		}
		return nil, errors.New("unauthorized driver was invoked")
	}
	if spec.GetPrompt() != "Use "+annotation || strings.Contains(spec.GetSystemInstructions(), initial) ||
		strings.Contains(spec.GetSystemInstructions(), rotated) {
		return nil, errors.New("driver did not receive a safe, annotated prompt")
	}
	expected := initial
	if spec.GetRunId() == "rotated" {
		expected = rotated
	}
	value := spec.GetWorkspace().GetEnvVars()["GITHUB_TOKEN"]
	if value != expected || spec.GetRunCredentials()["github_token"] != expected {
		return nil, errors.New("driver did not receive the expected vault credential")
	}
	d.sessions.Store(spec.GetRunId(), &session{value: value, finish: make(chan struct{})})
	return &pb.OpenPluginSessionResponse{PluginSessionId: spec.GetRunId()}, nil
}

func (d *driver) DeliverPluginInput(_ context.Context, req *pb.DeliverPluginInputRequest) (*pb.DeliverPluginInputResponse, error) {
	value, ok := d.sessions.Load(req.GetPluginSessionId())
	if !ok {
		return nil, errors.New("driver session missing")
	}
	input := req.GetInput()
	switch input.GetContent() {
	case "finish":
		s := value.(*session)
		s.once.Do(func() { close(s.finish) })
	case "Steer with " + annotation:
		if len(input.GetParts()) == 1 && input.GetParts()[0].GetText() == annotation {
			break
		}
		return nil, errors.New("driver did not receive an annotated steer text part")
	default:
		return nil, errors.New("driver received unexpected input")
	}
	return &pb.DeliverPluginInputResponse{Result: &pb.CommandResult{Accepted: true, DeliveryStatus: pb.DeliveryStatus_DELIVERY_STATUS_STARTED}}, nil
}

func (d *driver) StreamPluginRecords(req *pb.StreamPluginRecordsRequest, stream pb.DriverPluginService_StreamPluginRecordsServer) error {
	value, ok := d.sessions.Load(req.GetPluginSessionId())
	if !ok {
		return errors.New("driver session missing")
	}
	s := value.(*session)
	if err := stream.Send(&pb.StreamPluginRecordsResponse{Record: &pb.RecordEnvelope{
		Seq: 1, ObservedAt: timestamppb.Now(), Payload: &pb.RecordEnvelope_SemanticEvent{SemanticEvent: &pb.SemanticEvent{
			Kind: pb.SemanticEventKind_SEMANTIC_EVENT_KIND_ASSISTANT_TEXT_DELTA, Text: "assistant echoed: " + s.value,
		}},
	}}); err != nil {
		return err
	}
	select {
	case <-s.finish:
	case <-stream.Context().Done():
		return stream.Context().Err()
	}
	return stream.Send(&pb.StreamPluginRecordsResponse{Record: &pb.RecordEnvelope{
		Seq: 2, ObservedAt: timestamppb.Now(), Payload: &pb.RecordEnvelope_ControlEvent{ControlEvent: &pb.ControlEvent{
			Kind: pb.ControlEventKind_CONTROL_EVENT_KIND_RUN_TERMINAL, RunState: pb.RunState_RUN_STATE_SUCCEEDED,
			CleanupState: pb.CleanupState_CLEANUP_STATE_CONFIRMED,
		}},
	}})
}

func (d *driver) ClosePluginSession(_ context.Context, req *pb.ClosePluginSessionRequest) (*pb.ClosePluginSessionResponse, error) {
	d.sessions.Delete(req.GetPluginSessionId())
	return &pb.ClosePluginSessionResponse{CleanupState: pb.CleanupState_CLEANUP_STATE_CONFIRMED}, nil
}

type driverPlugin struct{ plugin.NetRPCUnsupportedPlugin }

func (driverPlugin) GRPCServer(_ *plugin.GRPCBroker, server *grpc.Server) error {
	pb.RegisterDriverPluginServiceServer(server, &driver{})
	return nil
}

func (driverPlugin) GRPCClient(context.Context, *plugin.GRPCBroker, *grpc.ClientConn) (any, error) {
	return nil, errors.New("driver fixture is server only")
}

func main() {
	plugin.Serve(&plugin.ServeConfig{
		HandshakeConfig: plugin.HandshakeConfig{
			ProtocolVersion: 1, MagicCookieKey: "AGENTD_DRIVER_PLUGIN", MagicCookieValue: "agentd-v1-driver-spi",
		},
		Plugins: map[string]plugin.Plugin{"agentd_driver": driverPlugin{}},
		GRPCServer: plugin.DefaultGRPCServer,
	})
}
`
