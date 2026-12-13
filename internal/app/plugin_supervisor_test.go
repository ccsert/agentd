package app

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"agentd.dev/agentd/internal/config"
	"agentd.dev/agentd/internal/hooks"
	"agentd.dev/agentd/internal/pluginmgr"
	"agentd.dev/agentd/internal/spi"
	"agentd.dev/agentd/internal/testkit"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	goplugin "github.com/hashicorp/go-plugin"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestMain(m *testing.M) {
	handshake := hooks.HandshakeConfig
	if os.Getenv("AGENTD_SUPERVISOR_FIXTURE") == "1" && os.Getenv(handshake.MagicCookieKey) == handshake.MagicCookieValue {
		goplugin.Serve(&goplugin.ServeConfig{
			HandshakeConfig: handshake,
			Plugins:         map[string]goplugin.Plugin{hooks.PluginKey: &hooks.GRPCPlugin{Impl: supervisorHook{}}},
			GRPCServer:      goplugin.DefaultGRPCServer,
		})
		return
	}
	os.Exit(testkit.RunWithIsolatedKeyring(m))
}

type supervisorHook struct {
	pb.UnimplementedHookPluginServiceServer
}

func (supervisorHook) GetHookPluginManifest(context.Context, *pb.GetHookPluginManifestRequest) (*pb.GetHookPluginManifestResponse, error) {
	mode := os.Getenv("AGENTD_PLUGIN_OPT_MODE")
	if mode == "reject" {
		return nil, errors.New("fixture rejected option " + os.Getenv("AGENTD_PLUGIN_OPT_TOKEN"))
	}
	return &pb.GetHookPluginManifestResponse{
		PluginName: "fixture", ApiVersion: "1", PluginVersion: mode,
		HookPoints: []pb.HookPoint{pb.HookPoint_HOOK_POINT_BEFORE_START_RUN},
		OptionSchemas: []*pb.PluginOptionSchema{
			{Key: "mode", Type: pb.PluginOptionType_PLUGIN_OPTION_TYPE_STRING, DefaultValue: "accept"},
			{Key: "token", Type: pb.PluginOptionType_PLUGIN_OPTION_TYPE_STRING, Secret: true, Required: true},
		},
	}, nil
}

func (supervisorHook) BeforeStartRun(context.Context, *pb.BeforeStartRunRequest) (*pb.BeforeStartRunResponse, error) {
	return &pb.BeforeStartRunResponse{DenyReason: "fixture token " + os.Getenv("AGENTD_PLUGIN_OPT_TOKEN")}, nil
}

func TestPluginSupervisorOptionsFailureAndRemoval(t *testing.T) {
	root := t.TempDir()
	t.Setenv("AGENTD_SUPERVISOR_FIXTURE", "1")
	t.Setenv("AGENTD_PLUGIN_OPT_MODE", "parent-mode")
	t.Setenv("AGENTD_PLUGIN_OPT_TOKEN", "parent-token")
	cfg := config.Config{Profile: "supervisor", DataDir: filepath.Join(root, "profile"), PluginsDir: filepath.Join(root, "plugins")}
	if err := os.Mkdir(cfg.PluginsDir, 0700); err != nil {
		t.Fatal(err)
	}
	name := "agentd-hook-fixture"
	if runtime.GOOS == "windows" {
		name += ".exe"
	}
	binary := filepath.Join(cfg.PluginsDir, name)
	copyFixtureExecutable(t, binary)
	const token = "plugin-credential-for-supervisor-tests"
	// The first handshake discovers an undeclared required secret. Cache the
	// schema so the profile can configure it and retry startup.
	if a, err := Compose(t.Context(), cfg, nil); err == nil || !strings.Contains(err.Error(), "required option") {
		if a != nil {
			a.Close()
		}
		t.Fatalf("startup should reject the missing required secret: %v", err)
	}
	if err := pluginmgr.SetOption(cfg, name, "token", token); err != nil {
		t.Fatal(err)
	}
	a, err := Compose(t.Context(), cfg, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(a.Close)
	s := a.PluginSupervisor
	old := a.HookPlugins[0]
	assertMaskedDeny := func() {
		t.Helper()
		_, runErr := a.Kernel.StartRun(t.Context(), &pb.RunSpec{RuntimeId: "codex"}, 0)
		if runErr == nil || !strings.Contains(runErr.Error(), "fixture token [REDACTED]") || strings.Contains(runErr.Error(), token) {
			t.Fatalf("hook error was not redacted: %v", runErr)
		}
	}
	raw, err := old.RPC.BeforeStartRun(t.Context(), &pb.BeforeStartRunRequest{})
	if err != nil || !strings.Contains(raw.GetDenyReason(), token) {
		t.Fatal("configured secret did not reach the child")
	}
	if old.Manifest.GetPluginVersion() != "accept" || os.Getenv("AGENTD_PLUGIN_OPT_TOKEN") != "parent-token" {
		t.Fatal("child did not receive the profile options in isolation")
	}
	assertMaskedDeny()

	if err := pluginmgr.SetOption(cfg, name, "mode", "reject"); err != nil {
		t.Fatal(err)
	}
	req := &pb.ReloadPluginsRequest{PluginNames: []string{name}}
	failed, err := s.ReloadPlugins(t.Context(), req)
	if err != nil || len(failed.GetErrors()) != 1 || !strings.Contains(failed.GetErrors()[0], "[REDACTED]") || old.Client.Exited() {
		t.Fatalf("failed stage changed the active hook: %v %v", failed, err)
	}
	if strings.Contains(failed.String(), token) {
		t.Fatal("reload response leaked the configured secret")
	}
	for _, status := range failed.GetPlugins() {
		for _, option := range status.GetOptions() {
			if option.GetKey() == "token" && (!option.GetSecret() || !option.GetIsSet() || option.GetValue() != "") {
				t.Fatal("secret option was not masked")
			}
		}
	}
	state, err := pluginmgr.LoadState(cfg)
	if err != nil || !strings.Contains(state.LastLoaded[name].LastError, "[REDACTED]") || strings.Contains(state.LastLoaded[name].LastError, token) {
		t.Fatal("persisted error was not redacted")
	}
	assertMaskedDeny()

	if err := pluginmgr.SetEnabled(cfg, name, false); err != nil {
		t.Fatal(err)
	}
	disabled, err := s.ReloadPlugins(t.Context(), req)
	if err != nil || !slices.Equal(disabled.GetReloaded(), []string{name}) || !old.Client.Exited() || len(a.Kernel.LifecycleHooks()) != 0 {
		t.Fatalf("disabled hook was not removed: %v, %v", disabled, err)
	}
	if err := pluginmgr.SetEnabled(cfg, name, true); err != nil {
		t.Fatal(err)
	}
	if err := pluginmgr.SetOption(cfg, name, "mode", "accept"); err != nil {
		t.Fatal(err)
	}
	reloaded, err := s.ReloadPlugins(t.Context(), req)
	if err != nil || len(reloaded.GetErrors()) != 0 || len(a.Kernel.LifecycleHooks()) != 1 {
		t.Fatalf("re-enable: %v, %v", reloaded, err)
	}
	client := s.live[name].client.(*hooks.LoadedPlugin).Client
	if err := os.Rename(binary, filepath.Join(root, "removed-"+name)); err != nil {
		t.Fatal(err)
	}
	removed, err := s.ReloadPlugins(t.Context(), &pb.ReloadPluginsRequest{})
	if err != nil || !slices.Equal(removed.GetReloaded(), []string{name}) || !client.Exited() || len(a.Kernel.LifecycleHooks()) != 0 {
		t.Fatalf("removed hook remained registered: %v, %v", removed, err)
	}
	if err := s.Close(t.Context()); err != nil {
		t.Fatal(err)
	}
	if _, err := s.ReloadPlugins(t.Context(), req); err == nil {
		t.Fatal("closed supervisor accepted reload")
	}
}

func copyFixtureExecutable(t *testing.T, path string) {
	t.Helper()
	source, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	in, err := os.Open(source)
	if err != nil {
		t.Fatal(err)
	}
	defer in.Close()
	out, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0700)
	if err != nil {
		t.Fatal(err)
	}
	_, copyErr := io.Copy(out, in)
	if err := errors.Join(copyErr, out.Close()); err != nil {
		t.Fatal(err)
	}
}

type countedDriver struct {
	spi.RuntimeDriver
	session spi.RuntimeSession
	err     error
}

func (d countedDriver) OpenSession(context.Context, spi.OpenRequest) (spi.RuntimeSession, error) {
	return d.session, d.err
}

func (countedDriver) ListSessions(context.Context, string, int, string) ([]*pb.RuntimeSessionInfo, string, error) {
	return nil, "next", nil
}

type countedSession struct {
	spi.RuntimeSession
	closes atomic.Int32
}

func (*countedSession) Compact(context.Context, string, string) (*pb.CommandResult, error) {
	return &pb.CommandResult{Accepted: true}, nil
}

func (s *countedSession) Close(context.Context, bool) pb.CleanupState {
	s.closes.Add(1)
	return pb.CleanupState_CLEANUP_STATE_CONFIRMED
}

func TestPluginDriverReferences(t *testing.T) {
	g := &pluginGeneration{zeroCh: make(chan struct{})}
	raw := &countedSession{}
	driver := wrapDriver(g, countedDriver{session: raw})
	if _, ok := driver.(spi.SessionLister); !ok {
		t.Fatal("session listing capability was lost")
	}
	failed := wrapDriver(g, countedDriver{err: errors.New("cannot open")})
	if _, err := failed.OpenSession(t.Context(), spi.OpenRequest{}); err == nil || g.active.Load() != 0 {
		t.Fatalf("failed open leaked a reference: %v", err)
	}
	session, err := driver.OpenSession(t.Context(), spi.OpenRequest{})
	if err != nil || g.active.Load() != 1 || !g.beginDrain() {
		t.Fatalf("session did not hold a reference: %v", err)
	}
	if _, ok := session.(spi.CompactingSession); !ok {
		t.Fatal("compaction capability was lost")
	}
	if _, err := driver.OpenSession(t.Context(), spi.OpenRequest{}); !errors.Is(err, errPluginDraining) {
		t.Fatalf("draining driver accepted a new session: %v", err)
	}
	var wg sync.WaitGroup
	for range 4 {
		wg.Go(func() {
			if result := session.Close(t.Context(), false); result != pb.CleanupState_CLEANUP_STATE_CONFIRMED {
				t.Errorf("incorrect cleanup result: %v", result)
			}
		})
	}
	wg.Wait()
	if raw.closes.Load() != 1 || g.active.Load() != 0 {
		t.Fatal("session closed or released more than once")
	}
	select {
	case <-g.zeroCh:
	default:
		t.Fatal("last reference did not wake the drain")
	}
}

type countedWorkspace struct {
	spi.WorkspaceProvider
}

func (countedWorkspace) Prepare(context.Context, string, *pb.WorkspaceSpec) (spi.PreparedWorkspace, error) {
	return spi.PreparedWorkspace{Path: "fixture"}, nil
}

func (countedWorkspace) Inspect(context.Context, string) (*pb.WorkspaceSummary, error) {
	return &pb.WorkspaceSummary{}, nil
}

type cleaningWorkspace struct {
	countedWorkspace
	calls  atomic.Int32
	errors []error
}

func (w *cleaningWorkspace) Cleanup(context.Context, string, spi.PreparedWorkspace) error {
	call := int(w.calls.Add(1))
	if call <= len(w.errors) {
		return w.errors[call-1]
	}
	return nil
}

func TestPluginWorkspaceCleanupRetry(t *testing.T) {
	for _, result := range []codes.Code{codes.OK, codes.NotFound} {
		t.Run(result.String(), func(t *testing.T) {
			ctx := t.Context()
			generation := &pluginGeneration{zeroCh: make(chan struct{})}
			cleaningErr := status.Error(codes.Unavailable, "transient cleanup error")
			raw := &cleaningWorkspace{errors: []error{cleaningErr, status.Error(result, "workspace absent")}}
			provider := wrapWorkspace(generation, raw)
			prepared, err := provider.Prepare(ctx, "retry", nil)
			if err != nil || !generation.beginDrain() {
				t.Fatalf("prepare and drain: %v", err)
			}
			cleaner := provider.(spi.WorkspaceCleaner)
			if err := cleaner.Cleanup(ctx, "retry", prepared); !errors.Is(err, cleaningErr) || generation.active.Load() != 1 {
				t.Fatalf("failed cleanup released the reference: %v", err)
			}
			if err := cleaner.Cleanup(ctx, "retry", prepared); err != nil || raw.calls.Load() != 2 || generation.active.Load() != 0 {
				t.Fatalf("cleanup retry: calls=%d references=%d, %v", raw.calls.Load(), generation.active.Load(), err)
			}
			if err := cleaner.Cleanup(ctx, "retry", prepared); err != nil || raw.calls.Load() != 2 {
				t.Fatalf("cleanup repeated after confirmation: calls=%d, %v", raw.calls.Load(), err)
			}
		})
	}
}

func (*cleaningWorkspace) Diff(context.Context, string, bool, int) (*pb.GetRunDiffResponse, error) {
	return &pb.GetRunDiffResponse{}, nil
}

func TestPluginWorkspaceReferences(t *testing.T) {
	ctx := t.Context()
	g := &pluginGeneration{zeroCh: make(chan struct{})}
	raw := &cleaningWorkspace{}
	provider := wrapWorkspace(g, raw)
	prepared, err := provider.Prepare(ctx, "work", nil)
	if err != nil || g.active.Load() != 1 || !g.beginDrain() {
		t.Fatalf("prepared workspace did not hold the generation: %v", err)
	}
	if _, err := provider.(spi.WorkspaceInspector).Inspect(ctx, prepared.Path); err != nil {
		t.Fatalf("drain rejected inspection of a live workspace: %v", err)
	}
	if _, ok := provider.(spi.WorkspaceDiffer); !ok {
		t.Fatal("diff capability was lost")
	}
	if _, ok := provider.(spi.WorkspaceMerger); ok {
		t.Fatal("wrapper advertised an unsupported merge capability")
	}
	for range 2 {
		if err := provider.(spi.WorkspaceCleaner).Cleanup(ctx, "work", prepared); err != nil {
			t.Fatal(err)
		}
	}
	if raw.calls.Load() != 1 || g.active.Load() != 0 {
		t.Fatal("workspace cleaned or released more than once")
	}

	noCleanup := &pluginGeneration{zeroCh: make(chan struct{})}
	provider = wrapWorkspace(noCleanup, countedWorkspace{})
	if _, ok := provider.(spi.WorkspaceCleaner); ok {
		t.Fatal("wrapper advertised unsupported cleanup")
	}
	if _, err := provider.Prepare(ctx, "work", nil); err != nil || noCleanup.beginDrain() {
		t.Fatalf("workspace without cleanup blocked drain: %v", err)
	}
}

func TestPluginSupervisorCloseStopsDrains(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	stopCtx, stop := context.WithCancel(context.Background())
	s := &PluginSupervisor{stopCh: stopCtx.Done(), stop: stop, done: make(chan struct{}), drains: make(map[int64]*pluginGeneration)}
	var closed atomic.Int32
	for number := int64(1); number <= 2; number++ {
		g := &pluginGeneration{number: number, zeroCh: make(chan struct{}), closeFn: func() { closed.Add(1) }}
		if err := g.acquire(false); err != nil {
			t.Fatal(err)
		}
		timeout := time.Hour
		if number == 1 {
			timeout = time.Millisecond
		}
		s.retire(g, timeout)
	}
	deadline := time.NewTimer(time.Second)
	defer deadline.Stop()
	tick := time.NewTicker(time.Millisecond)
	defer tick.Stop()
	for closed.Load() == 0 {
		select {
		case <-deadline.C:
			t.Fatal("drain deadline did not force close")
		case <-tick.C:
		}
	}
	if err := s.Close(ctx); err != nil || closed.Load() != 2 || len(s.drains) != 0 {
		t.Fatalf("shutdown did not reap draining generations: closed=%d, error=%v", closed.Load(), err)
	}
}

func TestPluginSupervisorReloadsDeclarativeManifests(t *testing.T) {
	root := t.TempDir()
	cfg := config.Config{Profile: "declarations", DataDir: root, HooksDir: filepath.Join(root, "hooks"), RuntimesDir: filepath.Join(root, "runtimes")}
	for _, dir := range []string{cfg.HooksDir, cfg.RuntimesDir} {
		if err := os.Mkdir(dir, 0700); err != nil {
			t.Fatal(err)
		}
	}
	writeDeclarations := func(id string) {
		t.Helper()
		hook := fmt.Sprintf("apiVersion: agentd/v1\nkind: HookManifest\nmetadata:\n  id: %s\nspec:\n  executable: fixture\n  hookPoints: [before_start_run]\n", id)
		acp := fmt.Sprintf("apiVersion: agentd.dev/v1\nkind: RuntimeManifest\nmetadata:\n  id: %s\nspec:\n  protocolFamily: acp\n  executable: fixture\n", id)
		for path, body := range map[string]string{
			filepath.Join(cfg.HooksDir, "fixture.yaml"):    hook,
			filepath.Join(cfg.RuntimesDir, "fixture.yaml"): acp,
		} {
			if err := os.WriteFile(path, []byte(body), 0600); err != nil {
				t.Fatal(err)
			}
		}
	}
	writeDeclarations("old")
	a, err := Compose(t.Context(), cfg, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(a.Close)
	writeDeclarations("new")
	s := a.PluginSupervisor
	targeted, err := s.ReloadPlugins(t.Context(), &pb.ReloadPluginsRequest{PluginNames: []string{"../fixture"}})
	if err != nil || len(targeted.GetErrors()) != 1 || a.Kernel.LifecycleHooks()[0].Name() != "old" {
		t.Fatalf("targeted reload modified declarative manifests: %v, %v", targeted, err)
	}
	reload, err := s.ReloadPlugins(t.Context(), &pb.ReloadPluginsRequest{})
	if err != nil || len(reload.GetErrors()) != 0 {
		t.Fatalf("reload manifests: %v, %v", reload, err)
	}
	if got := a.Kernel.LifecycleHooks(); len(got) != 1 || got[0].Name() != "new" {
		t.Fatalf("hooks were not replaced: %v", got)
	}
	if _, exists := a.Runtimes.Get("old"); exists {
		t.Fatal("removed declaration remained registered")
	}
	if _, exists := a.Runtimes.Get("new"); !exists {
		t.Fatal("new declaration was not registered")
	}
}
