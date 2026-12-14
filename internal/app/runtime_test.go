package app

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"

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

	"agentd.dev/agentd/internal/config"
	"agentd.dev/agentd/internal/core"
	"agentd.dev/agentd/internal/localnet"

	"agentd.dev/agentd/internal/spi"
	agentdv1 "agentd.dev/agentd/sdk/go/agentd/v1"
)

func TestComposeWiresHybridPolicyAndRestoresCachedBundle(t *testing.T) {
	dir := t.TempDir()
	cfg := config.Config{
		Profile: "hybrid-compose", DataDir: dir,
		RuntimesDir: filepath.Join(dir, "runtimes.d"), PluginsDir: filepath.Join(dir, "plugins"),
		LocalSyncMode: config.LocalSyncModeFullRedacted, RemoteDispatchMode: config.RemoteDispatchModeDisabled,
		MaxConcurrentRuns: 4, MaxRemoteConcurrentRuns: 2,
	}
	ctx := t.Context()
	first, err := Compose(ctx, cfg, nil)
	if err != nil {
		t.Fatal(err)
	}
	err = first.Kernel.ApplyCapabilityBundle(ctx, &agentdv1.CapabilityBundle{
		BundleVersion: "cached-v1",
		McpServers:    []*agentdv1.McpServerSpec{{Name: "locked", Locked: true, BearerToken: "fixture-token"}},
	})
	first.Close()
	if err != nil {
		t.Fatal(err)
	}
	restarted, err := Compose(ctx, cfg, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer restarted.Close()
	got := restarted.Kernel.GetEffectiveCapabilities()
	if got.GetEffectiveLocalSyncMode() != agentdv1.LocalSyncMode_LOCAL_SYNC_MODE_FULL_REDACTED ||
		got.GetRemoteDispatchMode() != config.RemoteDispatchModeDisabled || got.GetMaxRemoteConcurrentRuns() != 2 {
		t.Fatalf("hybrid policy was not applied: %v", got)
	}
	bundle := got.GetActiveBundle()
	servers := bundle.GetMcpServers()
	if bundle.GetBundleVersion() != "cached-v1" || len(servers) != 1 || !servers[0].GetLocked() || servers[0].GetBearerToken() != "" {
		t.Fatalf("cached capability bundle was not restored safely: %v", bundle)
	}
	_, err = restarted.Kernel.StartRun(ctx, &agentdv1.RunSpec{RuntimeId: "unused"}, 1)
	var rejection *core.PolicyError
	if !errors.As(err, &rejection) || rejection.Message != "remote dispatch is disabled" {
		t.Fatalf("configured dispatch policy did not reject a remote run: %v", err)
	}
}

func TestBuildWorkspacesIncludesDockerProvider(t *testing.T) {
	cfg := config.Config{
		Profile: "test",
		DataDir: t.TempDir(),
	}
	reg := BuildWorkspaces(cfg)

	names := reg.Names()
	for _, want := range []string{"local_dir", "git_worktree", "docker"} {
		if !slices.Contains(names, want) {
			t.Fatalf("expected workspace provider %q in %v", want, names)
		}
	}
	provider, err := reg.Resolve(&agentdv1.WorkspaceSpec{Mode: agentdv1.WorkspaceMode_WORKSPACE_MODE_DOCKER})
	if err != nil {
		t.Fatalf("resolve docker workspace provider: %v", err)
	}
	if provider.Name() != "docker" {
		t.Fatalf("unexpected docker provider name %q", provider.Name())
	}
}

func TestComposeWiresOptionalTelemetry(t *testing.T) {
	var (
		mu          sync.Mutex
		tracePosts  int
		metricPosts int
	)
	collector := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.ReadAll(r.Body)
		mu.Lock()
		switch r.URL.Path {
		case "/v1/traces":
			tracePosts++
		case "/v1/metrics":
			metricPosts++
		}
		mu.Unlock()
		w.WriteHeader(http.StatusOK)
	}))
	defer collector.Close()

	dir := t.TempDir()
	cfg := config.Config{
		Profile:           "otel-compose",
		DataDir:           dir,
		ListenAddr:        "127.0.0.1:0",
		TrustTier:         "personal",
		MaxConcurrentRuns: 2,
		RuntimesDir:       filepath.Join(dir, "runtimes.d"),
		PluginsDir:        filepath.Join(dir, "plugins"),
		Telemetry: config.TelemetryConfig{
			Enabled:               true,
			OTLPEndpoint:          collector.URL,
			OTLPInsecure:          true,
			ServiceName:           "agentd-compose-test",
			ExportIntervalSeconds: 60,
		},
	}

	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	app, err := Compose(context.Background(), cfg, logger)
	if err != nil {
		t.Fatalf("Compose failed: %v", err)
	}
	if app.Telemetry == nil || app.Telemetry.RecordHook() == nil {
		t.Fatalf("expected enabled telemetry provider and record hook")
	}

	now := time.Now()
	app.Bus.Publish(context.Background(), spi.Event{
		Kind:       spi.EventRunStarted,
		RunID:      "run-compose-1",
		SessionID:  "sess-compose-1",
		StreamID:   "stream-compose-1",
		RuntimeID:  "codex",
		OccurredAt: now,
	})
	app.Bus.Publish(context.Background(), spi.Event{
		Kind:       spi.EventRunCompleted,
		RunID:      "run-compose-1",
		SessionID:  "sess-compose-1",
		StreamID:   "stream-compose-1",
		RuntimeID:  "codex",
		State:      agentdv1.RunState_RUN_STATE_SUCCEEDED,
		OccurredAt: now.Add(25 * time.Millisecond),
	})

	// Close must flush telemetry before closing SQLite.
	app.Close()

	mu.Lock()
	defer mu.Unlock()
	if tracePosts == 0 {
		t.Fatalf("expected OTLP /v1/traces export on Close, got 0")
	}
	if metricPosts == 0 {
		t.Fatalf("expected OTLP /v1/metrics export on Close, got 0")
	}
}

func TestBuildRuntimesRegistersPi(t *testing.T) {
	dir := t.TempDir()
	cfg := config.Config{
		RuntimesDir: filepath.Join(dir, "runtimes.d"),
		PluginsDir:  filepath.Join(dir, "plugins"),
	}
	reg, plugins, err := BuildRuntimes(t.Context(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer closePlugins(plugins)
	driver, ok := reg.Get("pi")
	if !ok || driver.Family() != agentdv1.ProtocolFamily_PROTOCOL_FAMILY_PI || driver.Source() != "builtin" {
		t.Fatalf("expected built-in Pi driver, got %v", driver)
	}
}

func TestBuildRuntimesRegistersCursor(t *testing.T) {
	dir := t.TempDir()
	reg, plugins, err := BuildRuntimes(t.Context(), config.Config{
		RuntimesDir: filepath.Join(dir, "runtimes.d"),
		PluginsDir:  filepath.Join(dir, "plugins"),
	})
	if err != nil {
		t.Fatal(err)
	}
	defer closePlugins(plugins)
	driver, ok := reg.Get("cursor")
	if !ok || driver.Family() != agentdv1.ProtocolFamily_PROTOCOL_FAMILY_CURSOR || driver.Source() != "builtin" {
		t.Fatalf("expected built-in Cursor driver, got %v", driver)
	}
}

func TestComposeRunsDeclarativeLifecycleHook(t *testing.T) {
	cat, err := exec.LookPath("cat")
	if err != nil {
		t.Skip("cat required for the stdio hook fixture")
	}
	dir := t.TempDir()
	cfg := config.Config{Profile: "hook-test", DataDir: dir, HooksDir: filepath.Join(dir, "hooks.d")}
	if err := os.Mkdir(cfg.HooksDir, 0700); err != nil {
		t.Fatal(err)
	}
	response := filepath.Join(dir, "decision.json")
	if err := os.WriteFile(response, []byte(`{"allow":false,"denyReason":"fixture denied this run"}`), 0600); err != nil {
		t.Fatal(err)
	}
	manifest := fmt.Sprintf(`apiVersion: agentd/v1
kind: HookManifest
metadata:
  id: deny-run
spec:
  executable: %q
  args: [%q]
  hookPoints: [before_start_run]
  failurePolicy: fail_closed
`, cat, response)
	if err := os.WriteFile(filepath.Join(cfg.HooksDir, "deny.yaml"), []byte(manifest), 0600); err != nil {
		t.Fatal(err)
	}
	app, err := Compose(t.Context(), cfg, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer app.Close()
	got := app.Kernel.LifecycleHooks()
	if len(got) != 1 || got[0].Name() != "deny-run" {
		t.Fatalf("unexpected lifecycle hooks: %v", got)
	}
	_, err = app.Kernel.StartRun(t.Context(), &agentdv1.RunSpec{RuntimeId: "codex"}, 0)
	var denial *core.PolicyError
	if !errors.As(err, &denial) || !strings.Contains(denial.Message, "fixture denied this run") {
		t.Fatalf("expected the declarative hook to deny StartRun, got %v", err)
	}
}

func TestComposeLoadsAndClosesExternalPlugins(t *testing.T) {
	dir := t.TempDir()
	cfg := config.Config{Profile: "plugin-test", DataDir: dir, PluginsDir: filepath.Join(dir, "plugins"),
		PluginAllowlist: make(map[string]string), HooksDir: filepath.Join(dir, "hooks.d")}
	if err := os.Mkdir(cfg.PluginsDir, 0700); err != nil {
		t.Fatal(err)
	}
	hookBinary := "agentd-hook-policy"
	workspaceBinary := "agentd-workspace-sandbox"
	if runtime.GOOS == "windows" {
		hookBinary += ".exe"
		workspaceBinary += ".exe"
	}
	for _, fixture := range []struct{ name, example string }{
		{hookBinary, "go-hook-policy"},
		{workspaceBinary, "go-workspace-sandbox"},
	} {
		path := filepath.Join(cfg.PluginsDir, fixture.name)
		cmd := exec.CommandContext(t.Context(), "go", "build", "-o", path, "../../examples/plugins/"+fixture.example)
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("build plugin %s: %v\n%s", fixture.name, err, out)
		}
		binary, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		cfg.PluginAllowlist[fixture.name] = fmt.Sprintf("%x", sha256.Sum256(binary))
	}
	// A binary omitted from the allowlist must be ignored.
	if err := os.WriteFile(filepath.Join(cfg.PluginsDir, "agentd-hook-unlisted"), nil, 0700); err != nil {
		t.Fatal(err)
	}
	app, err := Compose(t.Context(), cfg, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(app.Close)
	if len(app.WorkspacePlugins) != 1 || len(app.HookPlugins) != 1 {
		t.Fatal("expected one plugin of each kind")
	}
	workspace, hook := app.WorkspacePlugins[0], app.HookPlugins[0]
	if workspace.Client.Exited() || hook.Client.Exited() {
		t.Fatal("plugin exited before application shutdown")
	}
	provider, err := app.Workspace.Resolve(&agentdv1.WorkspaceSpec{
		Mode: agentdv1.WorkspaceMode_WORKSPACE_MODE_PLUGIN, PluginDriver: "sandbox-dir",
	})
	if err != nil || provider.Name() != "sandbox-dir" || provider.Mode() != agentdv1.WorkspaceMode_WORKSPACE_MODE_PLUGIN {
		t.Fatalf("resolve external workspace: %v, %v", provider, err)
	}
	got := app.Kernel.LifecycleHooks()
	if len(got) != 1 || got[0].Name() != "go-hook-policy" {
		t.Fatalf("unexpected external hooks: %v", got)
	}
	app.Close()
	if !workspace.Client.Exited() || !hook.Client.Exited() {
		t.Fatal("application close left plugin processes running")
	}

	if err := os.Mkdir(cfg.HooksDir, 0700); err != nil {
		t.Fatal(err)
	}
	duplicate := filepath.Join(cfg.HooksDir, "duplicate.yaml")
	if err := os.WriteFile(duplicate, []byte(`apiVersion: agentd/v1
kind: HookManifest
metadata:
  id: go-hook-policy
spec:
  executable: fixture
  hookPoints: [before_start_run]
`), 0600); err != nil {
		t.Fatal(err)
	}
	if failed, err := Compose(t.Context(), cfg, nil); err == nil || !strings.Contains(err.Error(), "duplicate lifecycle hook") {
		if failed != nil {
			failed.Close()
		}
		t.Fatalf("expected startup failure for duplicate hook, got %v", err)
	}
	if err := os.Remove(duplicate); err != nil {
		t.Fatal(err)
	}

	cfg.PluginAllowlist[hookBinary] = strings.Repeat("0", 64)
	if failed, err := Compose(t.Context(), cfg, nil); err == nil || !strings.Contains(err.Error(), "sha256 mismatch") {
		if failed != nil {
			failed.Close()
		}
		t.Fatalf("expected startup failure for mismatched digest, got %v", err)
	}
}

func TestDialableTCPAddress(t *testing.T) {
	for bound, want := range map[string]string{
		"0.0.0.0:1234": "127.0.0.1:1234", ":1234": "127.0.0.1:1234",
		"[::]:1234": "[::1]:1234", "[::1]:1234": "[::1]:1234", "192.0.2.1:1234": "192.0.2.1:1234",
	} {
		if got := dialableTCPAddress(bound); got != want {
			t.Errorf("%s => %s, want %s", bound, got, want)
		}
	}
}

func TestConfigureLocalEndpointPropagatesAuth(t *testing.T) {
	for _, auth := range []bool{false, true} {
		t.Run(fmt.Sprint(auth), func(t *testing.T) {
			dir := t.TempDir()
			application, err := Compose(t.Context(), config.Config{
				Profile: "test", DataDir: dir, LocalAuth: auth,
				RuntimesDir: filepath.Join(dir, "runtimes"), PluginsDir: filepath.Join(dir, "plugins"),
			}, nil)
			if err != nil {
				t.Fatal(err)
			}
			defer application.Close()
			application.configureLocalEndpoint("127.0.0.1:0", localnet.Endpoint{Network: "tcp", Scheme: "http"}, &net.TCPAddr{IP: net.IPv4zero, Port: 1234})
			_, err = application.Kernel.StartRun(t.Context(), &agentdv1.RunSpec{
				RuntimeId: "missing-test-driver", AgentVisibility: agentdv1.AgentVisibility_AGENT_VISIBILITY_SIBLINGS_READONLY, WorkspaceGroup: "fixture",
			}, 0)
			if err == nil {
				t.Fatal("unregistered runtime unexpectedly started")
			}
			if rejected := strings.Contains(err.Error(), "requires local_auth"); rejected == auth {
				t.Fatalf("LocalAuth=%t, start error=%v", auth, err)
			}
		})
	}
}

func TestBuildWorkspacesDefaultMode(t *testing.T) {
	for setting, want := range map[string]agentdv1.WorkspaceMode{
		"":          agentdv1.WorkspaceMode_WORKSPACE_MODE_GIT_WORKTREE,
		"local_dir": agentdv1.WorkspaceMode_WORKSPACE_MODE_LOCAL_DIR,
	} {
		reg := BuildWorkspaces(config.Config{DataDir: t.TempDir(), DefaultWorkspaceMode: setting})
		provider, err := reg.Resolve(&agentdv1.WorkspaceSpec{})
		if err != nil || provider.Mode() != want {
			t.Errorf("resolve mode %q = %v, %v", setting, provider, err)
		}
	}
}

func TestNativeAlternativesPreserveACPDefaults(t *testing.T) {
	reg := buildBuiltinRuntimes(config.Config{DataDir: t.TempDir()})
	for name, family := range map[string]agentdv1.ProtocolFamily{
		"dsh":  agentdv1.ProtocolFamily_PROTOCOL_FAMILY_DSH,
		"kimi": agentdv1.ProtocolFamily_PROTOCOL_FAMILY_KIMI,
		"qwen": agentdv1.ProtocolFamily_PROTOCOL_FAMILY_QWEN,
	} {
		for id, want := range map[string]agentdv1.ProtocolFamily{name: agentdv1.ProtocolFamily_PROTOCOL_FAMILY_ACP, name + "-native": family} {
			driver, ok := reg.Get(id)
			if !ok || driver.Family() != want || driver.Source() != "builtin" {
				t.Errorf("incorrect built-in binding %q, expected %v, got %v", id, want, driver)
			}
		}
	}
}

func TestIndependentProtocolRegistrations(t *testing.T) {
	reg := buildBuiltinRuntimes(config.Config{DataDir: t.TempDir()})
	for id, want := range map[string]agentdv1.ProtocolFamily{
		"muse":    agentdv1.ProtocolFamily_PROTOCOL_FAMILY_MUSE,
		"bottega": agentdv1.ProtocolFamily_PROTOCOL_FAMILY_BOTTEGA,
		"droid":   agentdv1.ProtocolFamily_PROTOCOL_FAMILY_DROID,
		"qoder":   agentdv1.ProtocolFamily_PROTOCOL_FAMILY_QODER,
	} {
		if driver, ok := reg.Get(id); !ok || driver.Family() != want || driver.Source() != "builtin" {
			t.Errorf("missing built-in %q for %v", id, want)
		}
	}
}
