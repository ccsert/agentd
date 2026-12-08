package app

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"slices"
	"sync"
	"testing"
	"time"

	"agentd.dev/agentd/internal/config"
	"agentd.dev/agentd/internal/core"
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
