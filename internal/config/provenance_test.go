package config_test

import (
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"agentd.dev/agentd/internal/config"
)

func TestLoadWithProvenance(t *testing.T) {
	path := filepath.Join(t.TempDir(), "config.yaml")
	const yaml = `log_level: info
profile: from-file
heartbeat_probe_level: " MODELS "
max_record_payload_bytes: 0
auto_gc_enabled: true
max_concurrent_runs: 6
labels:
  team: file-team
  region: file-region
  "rack.number": "3"
telemetry:
  enabled: true
  service_name: file-service
  otlp_endpoint: https://collector:credential@example.test/otlp?token=fixture-secret#private
`
	if err := os.WriteFile(path, []byte(yaml), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("AGENTD_DATA_DIR", t.TempDir())
	t.Setenv("AGENTD_AUTO_GC_ENABLED", "false")
	t.Setenv("AGENTD_AUTO_GC_MAX_BYTES", "0")
	t.Setenv("AGENTD_LABELS.region", "env-region")
	t.Setenv("AGENTD_TELEMETRY.ENABLED", "true") // Same value as the file still has env provenance.
	t.Setenv("AGENTD_LOCAL_TOKEN", "sensitive-token")
	t.Setenv("AGENTD_CONTROL_PLANE_ENDPOINT", "") // Empty, explicit override.
	got, entries, err := config.LoadWithProvenance("selector", path)
	if err != nil {
		t.Fatal(err)
	}
	plain, err := config.Load("selector", path)
	if err != nil || !reflect.DeepEqual(*got, plain) {
		t.Fatalf("config differs from Load: %v", err)
	}
	profile, resolvedPath, err := got.ConfigFile("")
	if err != nil || profile != "selector" || resolvedPath != path || !got.HasFileHeartbeatProbeLevel() {
		t.Fatalf("wrong file metadata: %q %q %v", profile, resolvedPath, err)
	}
	var keys []string
	byKey := make(map[string]config.ProvenanceEntry)
	for _, entry := range entries {
		keys = append(keys, entry.Key)
		if _, exists := byKey[entry.Key]; exists {
			t.Fatalf("duplicate key %q", entry.Key)
		}
		byKey[entry.Key] = entry
	}
	if !slices.IsSorted(keys) || len(entries) < 30 {
		t.Fatalf("unexpected provenance keys: %v", keys)
	}
	for _, want := range []config.ProvenanceEntry{
		{Key: "log_level", Value: "info", Source: config.SourceConfigFile},
		{Key: "profile", Value: "from-file", Source: config.SourceConfigFile},
		{Key: "data_dir", Value: got.DataDir, Source: config.SourceEnv, EnvVar: "AGENTD_DATA_DIR"},
		{Key: "scratch_dir", Value: got.EffectiveScratchDir(), Source: config.SourceDefault},
		{Key: "heartbeat_probe_level", Value: "models", Source: config.SourceConfigFile},
		{Key: "max_remote_concurrent_runs", Value: "6", Source: config.SourceDefault},
		{Key: "max_record_payload_bytes", Value: "262144", Source: config.SourceConfigFile},
		{Key: "auto_gc_enabled", Value: "false", Source: config.SourceEnv, EnvVar: "AGENTD_AUTO_GC_ENABLED"},
		{Key: "auto_gc_interval_minutes", Value: "360", Source: config.SourceDefault},
		{Key: "auto_gc_max_bytes", Value: "0", Source: config.SourceEnv, EnvVar: "AGENTD_AUTO_GC_MAX_BYTES"},
		{Key: "labels.team", Value: "file-team", Source: config.SourceConfigFile},
		{Key: "labels.rack.number", Value: "3", Source: config.SourceConfigFile},
		{Key: "labels.region", Value: "env-region", Source: config.SourceEnv, EnvVar: "AGENTD_LABELS.region"},
		{Key: "telemetry.enabled", Value: "true", Source: config.SourceEnv, EnvVar: "AGENTD_TELEMETRY.ENABLED"},
		{Key: "telemetry.export_interval_seconds", Value: "15", Source: config.SourceDefault},
		{Key: "telemetry.service_name", Value: "file-service", Source: config.SourceConfigFile},
		{Key: "telemetry.otlp_endpoint", Value: "https://example.test/otlp", Source: config.SourceConfigFile},
		{Key: "control_plane_endpoint", Value: "", Source: config.SourceEnv, EnvVar: "AGENTD_CONTROL_PLANE_ENDPOINT"},
	} {
		if entry := byKey[want.Key]; entry != want {
			t.Errorf("%s = %+v, want %+v", want.Key, entry, want)
		}
	}
	if _, exists := byKey["local_token"]; exists {
		t.Fatal("provenance included credentials outside the config schema")
	}
}

func TestMaintenanceConfigDefaultsAndValidation(t *testing.T) {
	defaults, err := config.DefaultConfig("maintenance")
	if err != nil || !defaults.AutoGCEnabled || defaults.AutoGCInterval() != 6*time.Hour ||
		defaults.AutoGCRetention() != 14*24*time.Hour || defaults.AutoGCMaxBytes != 5<<30 || defaults.EffectiveMaxRecordPayloadBytes() != 256<<10 {
		t.Fatalf("unexpected maintenance defaults: %+v, %v", defaults, err)
	}
	for _, tc := range []struct{ key, value string }{
		{"auto_gc_enabled", "bad"}, {"auto_gc_enabled", "2"}, {"auto_gc_interval_minutes", "-1"}, {"auto_gc_interval_minutes", "200000000"},
		{"auto_gc_retention_days", "-1"}, {"auto_gc_retention_days", "200000"}, {"auto_gc_max_bytes", "-1"},
		{"max_record_payload_bytes", "-1"}, {"max_record_payload_bytes", "-0.5"}, {"max_record_payload_bytes", "63"},
		{"auto_gc_max_bytes", "9223372036854775808"},
	} {
		t.Run(tc.key+"/"+tc.value, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "config.yaml")
			if err := os.WriteFile(path, []byte(tc.key+": "+tc.value+"\n"), 0o600); err != nil {
				t.Fatal(err)
			}
			if _, _, err := config.LoadWithProvenance("maintenance", path); err == nil || !strings.Contains(err.Error(), tc.key) {
				t.Fatalf("expected validation error for %s: %v", tc.key, err)
			}
		})
	}

	t.Setenv("AGENTD_MAX_RECORD_PAYLOAD_BYTES", "1048576")
	t.Setenv("AGENTD_AUTO_GC_INTERVAL_MINUTES", "1")
	t.Setenv("AGENTD_AUTO_GC_RETENTION_DAYS", "0")
	path := filepath.Join(t.TempDir(), "config.yaml")
	if err := os.WriteFile(path, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	cfg, err := config.Load("maintenance", path)
	if err != nil || cfg.EffectiveMaxRecordPayloadBytes() != 1<<20 || cfg.AutoGCInterval() != time.Minute || cfg.AutoGCRetention() != 14*24*time.Hour {
		t.Fatalf("unexpected maintenance overrides: %+v, %v", cfg, err)
	}
}
