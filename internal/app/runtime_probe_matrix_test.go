package app

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	"agentd.dev/agentd/internal/config"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
)

// Run only through the isolated test-probe-matrix target. The real CLIs do
// metadata discovery only, with no dependency on a configured model account.
func TestInstalledProbeMatrix(t *testing.T) {
	if os.Getenv("AGENTD_TEST_PROBE_MATRIX") != "1" {
		t.Skip("opt in with make test-probe-matrix")
	}
	cwd, err := os.Getwd()
	if err != nil || os.Getenv("HOME") != filepath.Join(filepath.Dir(cwd), "home") ||
		os.TempDir() != filepath.Join(filepath.Dir(cwd), "tmp") {
		t.Fatal("matrix requires isolated directories")
	}
	for _, id := range []string{"codex", "pi", "claude", "opencode", "gemini"} {
		t.Run(id, func(t *testing.T) {
			// Keep CLI startup files and project observations independent.
			dir := t.TempDir()
			t.Chdir(dir)
			home := filepath.Join(dir, "home")
			for _, sub := range []string{".codex", ".claude", ".gemini"} {
				if err := os.MkdirAll(filepath.Join(home, sub), 0700); err != nil {
					t.Fatal(err)
				}
			}
			t.Setenv("HOME", home)
			t.Setenv("CODEX_HOME", filepath.Join(home, ".codex"))
			t.Setenv("CLAUDE_CONFIG_DIR", filepath.Join(home, ".claude"))
			reg := buildBuiltinRuntimes(config.Config{DataDir: t.TempDir()})
			start := time.Now()
			d, err := reg.ProbeHeartbeat(t.Context(), pb.ProbeLevel_PROBE_LEVEL_MODELS, id)
			elapsed := time.Since(start)
			if err != nil || !d.GetInstalled() || d.GetRuntimeId() != id {
				t.Fatal("missing CLI or descriptor")
			}
			t.Logf("probe_result runtime=%s auth=%s catalog=%s issue=%s count=%d duration_ms=%d",
				id, d.AuthState, d.ModelCatalogState, d.ModelCatalogIssue, len(d.Models), elapsed.Milliseconds())
			if id == "gemini" {
				if _, err := os.Stat(filepath.Join(home, ".gemini", "projects.json.lock")); !os.IsNotExist(err) {
					t.Error("project index still locked after probe")
				}
			}
			if elapsed > 15*time.Second {
				t.Error("exceeded 15 second probe budget")
			}
			if d.AuthState == pb.RuntimeAuthState_RUNTIME_AUTH_STATE_UNSPECIFIED ||
				d.AuthState == pb.RuntimeAuthState_RUNTIME_AUTH_STATE_NOT_PROBED ||
				d.AuthState == pb.RuntimeAuthState_RUNTIME_AUTH_STATE_PROBE_FAILED ||
				d.Authenticated != (d.AuthState == pb.RuntimeAuthState_RUNTIME_AUTH_STATE_AUTHENTICATED) {
				t.Error("account probe failed or inconsistent")
			}
			switch d.ModelCatalogState {
			case pb.ModelCatalogState_MODEL_CATALOG_STATE_AVAILABLE:
				if len(d.Models) == 0 || d.ModelCatalogIssue != 0 {
					t.Error("invalid complete catalog")
				}
			case pb.ModelCatalogState_MODEL_CATALOG_STATE_PARTIAL:
				if len(d.Models) == 0 || d.ModelCatalogIssue == 0 {
					t.Error("invalid partial catalog")
				}
			case pb.ModelCatalogState_MODEL_CATALOG_STATE_EMPTY:
				if len(d.Models) != 0 || d.ModelCatalogIssue != 0 {
					t.Error("invalid empty catalog")
				}
			default:
				t.Error("model discovery unavailable")
			}
		})
	}
}
