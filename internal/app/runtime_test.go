package app

import (
	"context"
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
	"agentd.dev/agentd/internal/spi"
	agentdv1 "agentd.dev/agentd/sdk/go/agentd/v1"
)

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
