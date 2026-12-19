package codex

import (
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"agentd.dev/agentd/internal/runtimes"
	"agentd.dev/agentd/internal/spi"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
)

func TestCodexPreviewVersionHelper(t *testing.T) {
	version := os.Getenv("AGENTD_CODEX_PREVIEW_TEST_VERSION")
	if version == "" {
		return
	}
	i := slices.Index(os.Args, "--")
	if i < 0 {
		t.Fatal("missing helper argv")
	}
	if slices.Equal(os.Args[i+1:], []string{"--version"}) {
		fmt.Println(version)
		os.Exit(0)
	}
	// Fail immediately if a probe unexpectedly spawns app-server or login status.
	fmt.Fprintln(os.Stderr, "unexpected subprocess invocation")
	os.Exit(2)
}

func previewHelperDriver(t *testing.T, version string) *Driver {
	t.Helper()
	t.Setenv("AGENTD_CODEX_PREVIEW_TEST_VERSION", version)
	d := New(os.Args[0])
	d.prefixArgs = []string{"-test.run=^TestCodexPreviewVersionHelper$", "--"}
	return d
}

func newLocalDesc(version string) *pb.RuntimeDescriptor {
	d := &pb.RuntimeDescriptor{
		RuntimeId: "codex",
		Installed: true,
		Version:   version,
		AuthState: pb.RuntimeAuthState_RUNTIME_AUTH_STATE_NOT_PROBED,
	}
	runtimes.SetCatalog(d, pb.ModelCatalogState_MODEL_CATALOG_STATE_NOT_PROBED, pb.ModelCatalogIssue_MODEL_CATALOG_ISSUE_UNSPECIFIED)
	return d
}

func writeCacheFile(t *testing.T, dir, content string) string {
	t.Helper()
	path := filepath.Join(dir, modelsCacheFileName)
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

func sampleCacheJSON(version string, fetchedAt time.Time) string {
	return fmt.Sprintf(`{
		"client_version": %q,
		"fetched_at": %q,
		"private_note": "secret-token-must-not-leak",
		"models": [
			{
				"slug": "gpt-5.4",
				"display_name": "GPT-5.4",
				"visibility": "list",
				"context_window": 272000,
				"is_default": true,
				"base_instructions": "private-system-prompt",
				"supported_reasoning_levels": [
					{"effort": "low", "description": "fast"},
					{"effort": "high"},
					{"effort": "high"},
					{"effort": "bad effort"},
					{"effort": ""}
				]
			},
			{
				"slug": "hidden-model",
				"display_name": "Hidden",
				"visibility": "hide"
			},
			{
				"slug": "unlisted-model",
				"visibility": "none"
			},
			{
				"slug": "missing-visibility"
			},
			null,
			{
				"slug": "bad\nid",
				"visibility": "list"
			},
			{
				"slug": "gpt-5.4",
				"display_name": "Duplicate",
				"visibility": "list"
			},
			{
				"slug": "gpt-5.4-mini",
				"display_name": "bad\tname",
				"visibility": "list",
				"context_window": "not-an-int"
			}
		]
	}`, version, fetchedAt.UTC().Format(time.RFC3339Nano))
}

func TestApplyLocalModelPreviewValidAndSanitized(t *testing.T) {
	now := time.Date(2026, 12, 19, 6, 50, 0, 0, time.UTC)
	for _, cliVersion := range []string{"codex-cli 0.179.0", "codex 0.179.0", "0.179.0"} {
		t.Run(cliVersion, func(t *testing.T) {
			home := t.TempDir()
			t.Setenv("CODEX_HOME", home)
			writeCacheFile(t, home, sampleCacheJSON("0.179.0", now.Add(-maxModelsCacheAge)))

			desc := newLocalDesc(cliVersion)
			applyLocalModelPreview(desc, now)

			if desc.GetModelCatalogState() != pb.ModelCatalogState_MODEL_CATALOG_STATE_PARTIAL ||
				desc.GetModelCatalogIssue() != pb.ModelCatalogIssue_MODEL_CATALOG_ISSUE_UNSPECIFIED {
				t.Fatalf("unexpected catalog state=%s issue=%s", desc.GetModelCatalogState(), desc.GetModelCatalogIssue())
			}
			if desc.GetAuthState() != pb.RuntimeAuthState_RUNTIME_AUTH_STATE_NOT_PROBED ||
				desc.GetAuthenticated() || desc.GetDefaultModel() != "" || desc.GetAccountLabel() != "" ||
				desc.GetProbeError() != "" || len(desc.GetQuotaWindows()) != 0 {
				t.Fatalf("preview leaked auth or default metadata: %v", desc)
			}
			if len(desc.Models) != 2 {
				t.Fatalf("got %d models, want 2: %v", len(desc.Models), desc.Models)
			}
			first := desc.Models[0]
			if first.Id != "gpt-5.4" || first.DisplayName != "GPT-5.4" || first.ContextWindow != 272000 ||
				first.IsDefault || first.SupportsPriority || !slices.Equal(first.ReasoningEfforts, []string{"low", "high"}) {
				t.Fatalf("unexpected first model: %v", first)
			}
			second := desc.Models[1]
			if second.Id != "gpt-5.4-mini" || second.DisplayName != "" || second.ContextWindow != 0 ||
				second.IsDefault || second.SupportsPriority {
				t.Fatalf("unexpected second model: %v", second)
			}
			encoded := desc.String()
			for _, forbidden := range []string{"secret-token", "private-system-prompt", "hidden-model", "unlisted-model", "missing-visibility"} {
				if strings.Contains(encoded, forbidden) {
					t.Fatalf("descriptor leaked %q", forbidden)
				}
			}
		})
	}
}

func TestApplyLocalModelPreviewRejections(t *testing.T) {
	now := time.Date(2026, 12, 19, 6, 50, 0, 0, time.UTC)
	cases := []struct {
		name    string
		version string
		setup   func(t *testing.T) string
	}{
		{
			name:    "stale cache",
			version: "codex-cli 0.179.0",
			setup: func(t *testing.T) string {
				dir := t.TempDir()
				writeCacheFile(t, dir, sampleCacheJSON("0.179.0", now.Add(-maxModelsCacheAge-time.Nanosecond)))
				return dir
			},
		},
		{
			name:    "future timestamp",
			version: "codex-cli 0.179.0",
			setup: func(t *testing.T) string {
				dir := t.TempDir()
				writeCacheFile(t, dir, sampleCacheJSON("0.179.0", now.Add(time.Nanosecond)))
				return dir
			},
		},
		{
			name:    "version mismatch",
			version: "codex-cli 0.179.1",
			setup: func(t *testing.T) string {
				dir := t.TempDir()
				writeCacheFile(t, dir, sampleCacheJSON("0.179.0", now))
				return dir
			},
		},
		{
			name:    "empty cli version",
			version: "",
			setup: func(t *testing.T) string {
				dir := t.TempDir()
				writeCacheFile(t, dir, sampleCacheJSON("0.179.0", now))
				return dir
			},
		},
		{
			name:    "non semver cli version",
			version: "codex-cli fake",
			setup: func(t *testing.T) string {
				dir := t.TempDir()
				writeCacheFile(t, dir, sampleCacheJSON("fake", now))
				return dir
			},
		},
		{
			name:    "wrong cli prefix",
			version: "other-cli 0.179.0",
			setup: func(t *testing.T) string {
				dir := t.TempDir()
				writeCacheFile(t, dir, sampleCacheJSON("0.179.0", now))
				return dir
			},
		},
		{
			name:    "symlink home",
			version: "codex-cli 0.179.0",
			setup: func(t *testing.T) string {
				target := t.TempDir()
				writeCacheFile(t, target, sampleCacheJSON("0.179.0", now))
				link := filepath.Join(t.TempDir(), "codex-link")
				if err := os.Symlink(target, link); err != nil {
					t.Fatal(err)
				}
				return link
			},
		},
		{
			name:    "symlink cache file",
			version: "codex-cli 0.179.0",
			setup: func(t *testing.T) string {
				dir := t.TempDir()
				target := filepath.Join(t.TempDir(), "real.json")
				if err := os.WriteFile(target, []byte(sampleCacheJSON("0.179.0", now)), 0o600); err != nil {
					t.Fatal(err)
				}
				if err := os.Symlink(target, filepath.Join(dir, modelsCacheFileName)); err != nil {
					t.Fatal(err)
				}
				return dir
			},
		},
		{
			name:    "directory instead of file",
			version: "codex-cli 0.179.0",
			setup: func(t *testing.T) string {
				dir := t.TempDir()
				if err := os.Mkdir(filepath.Join(dir, modelsCacheFileName), 0o700); err != nil {
					t.Fatal(err)
				}
				return dir
			},
		},
		{
			name:    "oversized file",
			version: "codex-cli 0.179.0",
			setup: func(t *testing.T) string {
				dir := t.TempDir()
				payload := strings.Repeat(" ", maxModelsCacheBytes+1)
				writeCacheFile(t, dir, payload)
				return dir
			},
		},
		{
			name:    "only hidden models",
			version: "codex-cli 0.179.0",
			setup: func(t *testing.T) string {
				dir := t.TempDir()
				writeCacheFile(t, dir, fmt.Sprintf(`{"client_version":"0.179.0","fetched_at":%q,"models":[{"slug":"a","visibility":"hide"}]}`, now.Format(time.RFC3339)))
				return dir
			},
		},
		{
			name:    "invalid json",
			version: "codex-cli 0.179.0",
			setup: func(t *testing.T) string {
				dir := t.TempDir()
				writeCacheFile(t, dir, `{invalid`)
				return dir
			},
		},
		{
			name:    "relative codex home",
			version: "codex-cli 0.179.0",
			setup:   func(t *testing.T) string { return "relative-codex-home" },
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv("CODEX_HOME", tc.setup(t))
			desc := newLocalDesc(tc.version)
			applyLocalModelPreview(desc, now)
			if desc.GetModelCatalogState() != pb.ModelCatalogState_MODEL_CATALOG_STATE_NOT_PROBED ||
				desc.GetModelCatalogIssue() != pb.ModelCatalogIssue_MODEL_CATALOG_ISSUE_UNSPECIFIED ||
				len(desc.GetModels()) != 0 {
				t.Fatalf("expected ignored cache, got state=%s issue=%s models=%v",
					desc.GetModelCatalogState(), desc.GetModelCatalogIssue(), desc.GetModels())
			}
		})
	}
}

func TestApplyLocalModelPreviewDefaultHomeReadOnly(t *testing.T) {
	now := time.Now().UTC()
	userHome := t.TempDir()
	t.Setenv("CODEX_HOME", "")
	t.Setenv("HOME", userHome)
	t.Setenv("USERPROFILE", userHome)

	// Missing ~/.codex must remain absent (strictly read-only).
	desc := newLocalDesc("codex-cli 0.179.0")
	applyLocalModelPreview(desc, now)
	if _, err := os.Stat(filepath.Join(userHome, ".codex")); !os.IsNotExist(err) {
		t.Fatalf("preview modified user home: err=%v", err)
	}

	codexDir := filepath.Join(userHome, ".codex")
	if err := os.Mkdir(codexDir, 0o700); err != nil {
		t.Fatal(err)
	}
	writeCacheFile(t, codexDir, sampleCacheJSON("0.179.0", now))

	desc = newLocalDesc("codex-cli 0.179.0")
	applyLocalModelPreview(desc, now)
	if desc.GetModelCatalogState() != pb.ModelCatalogState_MODEL_CATALOG_STATE_PARTIAL || len(desc.Models) != 2 {
		t.Fatalf("default ~/.codex preview failed: state=%s models=%v", desc.GetModelCatalogState(), desc.Models)
	}
}

func TestDriverProbeLocalPreviewGating(t *testing.T) {
	home := t.TempDir()
	t.Setenv("CODEX_HOME", home)
	writeCacheFile(t, home, sampleCacheJSON("0.179.0", time.Now().UTC()))
	driver := previewHelperDriver(t, "codex-cli 0.179.0")

	// Plain LOCAL probe (used by heartbeats, enrollment, registration) must not leak cache.
	plain, err := driver.Probe(t.Context(), pb.ProbeLevel_PROBE_LEVEL_LOCAL)
	if err != nil || plain.GetModelCatalogState() != pb.ModelCatalogState_MODEL_CATALOG_STATE_NOT_PROBED || len(plain.GetModels()) != 0 {
		t.Fatalf("plain LOCAL leaked preview: state=%s models=%d err=%v", plain.GetModelCatalogState(), len(plain.GetModels()), err)
	}

	// Explicit catalog-only LOCAL probe returns sanitized PARTIAL preview without spawning app-server.
	preview, err := driver.Probe(spi.WithCatalogOnly(t.Context()), pb.ProbeLevel_PROBE_LEVEL_LOCAL)
	if err != nil || preview.GetModelCatalogState() != pb.ModelCatalogState_MODEL_CATALOG_STATE_PARTIAL ||
		preview.GetAuthState() != pb.RuntimeAuthState_RUNTIME_AUTH_STATE_NOT_PROBED ||
		preview.GetAuthenticated() || preview.GetDefaultModel() != "" || len(preview.GetModels()) != 2 {
		t.Fatalf("catalog-only LOCAL preview failed: state=%s auth=%s default=%q models=%d err=%v",
			preview.GetModelCatalogState(), preview.GetAuthState(), preview.GetDefaultModel(), len(preview.GetModels()), err)
	}

	// UNSPECIFIED must not attach preview.
	unspecified, err := driver.Probe(spi.WithCatalogOnly(t.Context()), pb.ProbeLevel_PROBE_LEVEL_UNSPECIFIED)
	if err != nil || unspecified.GetModelCatalogState() != pb.ModelCatalogState_MODEL_CATALOG_STATE_NOT_PROBED || len(unspecified.GetModels()) != 0 {
		t.Fatalf("UNSPECIFIED leaked preview: state=%s models=%d err=%v", unspecified.GetModelCatalogState(), len(unspecified.GetModels()), err)
	}

	// Full MODELS+catalogOnly must not fall back to local preview when app-server fails.
	models, err := driver.Probe(spi.WithCatalogOnly(t.Context()), pb.ProbeLevel_PROBE_LEVEL_MODELS)
	if err != nil || models.GetModelCatalogState() != pb.ModelCatalogState_MODEL_CATALOG_STATE_FAILED || len(models.GetModels()) != 0 {
		t.Fatalf("MODELS probe used local preview: state=%s models=%d err=%v", models.GetModelCatalogState(), len(models.GetModels()), err)
	}
}
