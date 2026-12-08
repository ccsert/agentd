package config_test

import (
	"os"
	"path/filepath"
	"reflect"
	"testing"

	"agentd.dev/agentd/internal/config"
)

func TestStorageConfigDefaults(t *testing.T) {
	cfg, err := config.DefaultConfig("storage")
	if err != nil {
		t.Fatal(err)
	}
	assertStorageDefaults(t, cfg)

	path := filepath.Join(t.TempDir(), "config.yaml")
	if err := os.WriteFile(path, []byte("data_dir: override-data\nmax_snapshot_bytes: -1\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	cfg, err = config.Load("storage", path)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.DataDir != "override-data" {
		t.Fatalf("data dir = %q", cfg.DataDir)
	}
	assertStorageDefaults(t, cfg)
}

func assertStorageDefaults(t *testing.T, cfg config.Config) {
	t.Helper()
	if cfg.EffectiveScratchDir() != filepath.Join(cfg.DataDir, "tmp") ||
		cfg.EffectiveArtifactsDir() != filepath.Join(cfg.DataDir, "artifacts") ||
		cfg.EffectiveMaxSnapshotBytes() != 128<<20 || cfg.EffectiveDefaultStorageDriver() != "localfs" ||
		len(cfg.AllowedArtifactHosts) != 0 {
		t.Fatalf("unexpected storage defaults: %+v", cfg)
	}
}

func TestLoadStorageConfigOverrides(t *testing.T) {
	path := filepath.Join(t.TempDir(), "config.yaml")
	yaml := `scratch_dir: custom-tmp
artifacts_dir: custom-artifacts
allowed_artifact_hosts: [store.example, backup.example]
max_snapshot_bytes: 4294967296
default_storage_driver: custom
`
	if err := os.WriteFile(path, []byte(yaml), 0o600); err != nil {
		t.Fatal(err)
	}
	cfg, err := config.Load("storage", path)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.EffectiveScratchDir() != "custom-tmp" || cfg.EffectiveArtifactsDir() != "custom-artifacts" ||
		cfg.EffectiveMaxSnapshotBytes() != 1<<32 || cfg.EffectiveDefaultStorageDriver() != "custom" ||
		!reflect.DeepEqual(cfg.AllowedArtifactHosts, []string{"store.example", "backup.example"}) {
		t.Fatalf("storage overrides = %+v", cfg)
	}
	t.Setenv("AGENTD_SCRATCH_DIR", "env-tmp")
	t.Setenv("AGENTD_MAX_SNAPSHOT_BYTES", "65536")
	cfg, err = config.Load("storage", path)
	if err != nil || cfg.EffectiveScratchDir() != "env-tmp" || cfg.EffectiveMaxSnapshotBytes() != 65536 {
		t.Fatalf("environment overrides = %+v, %v", cfg, err)
	}
}
