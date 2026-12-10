package config_test

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"agentd.dev/agentd/internal/config"
)

func TestSaveAndClearControlPlaneBindingPreservesFields(t *testing.T) {
	dir := t.TempDir()
	cfgPath := filepath.Join(dir, "config.yaml")
	initial := "max_concurrent_runs: 6\nlog_level: debug\nlabels:\n  existing: keep\n"
	if err := os.WriteFile(cfgPath, []byte(initial), 0o600); err != nil {
		t.Fatal(err)
	}

	err := config.SaveControlPlaneBinding("work", cfgPath, config.ControlPlaneBinding{
		ControlPlaneEndpoint: "https://cp.example.test/rpc",
		TrustTier:            "personal",
		LocalSyncMode:        config.LocalSyncModeFullRedacted,
		RemoteDispatchMode:   config.RemoteDispatchModeIsolatedOnly,
		Labels:               map[string]string{"team": "platform"},
	})
	if err != nil {
		t.Fatalf("SaveControlPlaneBinding: %v", err)
	}

	loaded, err := config.Load("work", cfgPath)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if loaded.Profile != "work" || loaded.ControlPlaneEndpoint != "https://cp.example.test/rpc" {
		t.Fatalf("endpoint = %q", loaded.ControlPlaneEndpoint)
	}
	if loaded.MaxConcurrentRuns != 6 || loaded.LogLevel != "debug" {
		t.Fatalf("existing fields lost: max=%d level=%q", loaded.MaxConcurrentRuns, loaded.LogLevel)
	}
	if loaded.Labels["existing"] != "keep" || loaded.Labels["team"] != "platform" {
		t.Fatalf("labels not merged: %+v", loaded.Labels)
	}
	if loaded.LocalSyncMode != config.LocalSyncModeFullRedacted {
		t.Fatalf("local_sync_mode = %q", loaded.LocalSyncMode)
	}

	raw, err := os.ReadFile(cfgPath)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(raw), "control_plane_token") {
		t.Fatalf("secrets must never appear in config.yaml: %s", string(raw))
	}

	if err := config.ClearControlPlaneEndpoint("work", cfgPath); err != nil {
		t.Fatalf("ClearControlPlaneEndpoint: %v", err)
	}
	reloaded, err := config.Load("work", cfgPath)
	if err != nil {
		t.Fatalf("Load after clear: %v", err)
	}
	if reloaded.ControlPlaneEndpoint != "" {
		t.Fatalf("expected cleared endpoint, got %q", reloaded.ControlPlaneEndpoint)
	}
	if reloaded.MaxConcurrentRuns != 6 {
		t.Fatalf("expected preserved max_concurrent_runs, got %d", reloaded.MaxConcurrentRuns)
	}
}

func TestSaveControlPlaneBindingRejectsInvalidWithoutOverwriting(t *testing.T) {
	dir := t.TempDir()
	cfgPath := filepath.Join(dir, "config.yaml")
	initial := "max_concurrent_runs: 5\nlocal_sync_mode: off\n"
	if err := os.WriteFile(cfgPath, []byte(initial), 0o600); err != nil {
		t.Fatal(err)
	}
	err := config.SaveControlPlaneBinding("work", cfgPath, config.ControlPlaneBinding{
		ControlPlaneEndpoint: "https://cp.example.test/rpc",
		LocalSyncMode:        "invalid_mode",
	})
	if err == nil {
		t.Fatal("expected validation error for invalid local_sync_mode")
	}
	after, readErr := os.ReadFile(cfgPath)
	if readErr != nil {
		t.Fatal(readErr)
	}
	if string(after) != initial {
		t.Fatalf("existing config.yaml was overwritten on validation failure:\ngot:  %q\nwant: %q", string(after), initial)
	}
}

func TestSaveControlPlaneBindingRejectsInvalidCandidate(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "config.yaml")
	initial := "# keep this byte for byte\ncontrol_plane_endpoint: https://old.example.test\nheartbeat_probe_interval_seconds: -1\n"
	if err := os.WriteFile(path, []byte(initial), 0o600); err != nil {
		t.Fatal(err)
	}
	err := config.SaveControlPlaneBinding("work", path, config.ControlPlaneBinding{
		ControlPlaneEndpoint: "https://new.example.test",
	})
	if err == nil || !strings.Contains(err.Error(), "validate candidate config") {
		t.Fatalf("expected candidate validation error, got %v", err)
	}
	if raw, err := os.ReadFile(path); err != nil || string(raw) != initial {
		t.Fatalf("config changed on failed validation: %q, %v", raw, err)
	}
	if entries, err := os.ReadDir(dir); err != nil || len(entries) != 1 {
		t.Fatalf("candidate files left after failed validation: %v, %v", entries, err)
	}
}

func TestNormalizeControlPlaneEndpoint(t *testing.T) {
	for _, invalid := range []string{"", "host.test", "ftp://host.test", "https:///rpc", "http://:80", "https://host.test:bad", "https://host.test/with space", "https://host.test/rpc?q=1", "https://host.test/#frag", "https://user:pass@host.test"} {
		if _, err := config.NormalizeControlPlaneEndpoint(invalid); err == nil {
			t.Errorf("accepted invalid endpoint %q", invalid)
		}
	}
	endpoint, err := config.NormalizeControlPlaneEndpoint("  https://[::1]:8443/rpc///  ")
	if err != nil || endpoint != "https://[::1]:8443/rpc" {
		t.Fatalf("normalize endpoint = %q, %v", endpoint, err)
	}
}
