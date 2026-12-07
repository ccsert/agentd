package config_test

import (
	"os"
	"path/filepath"
	"runtime"
	"testing"

	"agentd.dev/agentd/internal/config"
	"agentd.dev/agentd/internal/localnet"
)

func TestLoadTelemetryConfig(t *testing.T) {
	configPath := filepath.Join(t.TempDir(), "config.yaml")
	defaults := config.TelemetryConfig{ServiceName: "agentd", ExportIntervalSeconds: 15}
	loaded, err := config.Load("work", configPath)
	if err != nil || loaded.Telemetry != defaults {
		t.Fatalf("telemetry defaults: %+v, %v", loaded.Telemetry, err)
	}

	for _, tc := range []struct {
		name string
		yaml string
		want config.TelemetryConfig
	}{
		{
			name: "partial",
			yaml: "telemetry:\n  enabled: true\n",
			want: config.TelemetryConfig{Enabled: true, ServiceName: "agentd", ExportIntervalSeconds: 15},
		},
		{
			name: "overrides",
			yaml: `telemetry:
  enabled: true
  otlp_endpoint: http://127.0.0.1:4318
  otlp_insecure: true
  service_name: test-agentd
  export_interval_seconds: 7
`,
			want: config.TelemetryConfig{
				Enabled:               true,
				OTLPEndpoint:          "http://127.0.0.1:4318",
				OTLPInsecure:          true,
				ServiceName:           "test-agentd",
				ExportIntervalSeconds: 7,
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if err := os.WriteFile(configPath, []byte(tc.yaml), 0o600); err != nil {
				t.Fatal(err)
			}
			loaded, err := config.Load("work", configPath)
			if err != nil || loaded.Telemetry != tc.want {
				t.Fatalf("telemetry YAML: %+v, %v", loaded.Telemetry, err)
			}
		})
	}
}

func TestLocalTransportProfileConfig(t *testing.T) {
	cfg, err := config.DefaultConfig("work")
	if err != nil {
		t.Fatal(err)
	}
	if cfg.LocalAuth || cfg.ListenAddr != "127.0.0.1:17420" {
		t.Fatalf("local defaults: addr=%q auth=%t", cfg.ListenAddr, cfg.LocalAuth)
	}
	cfg.DataDir = filepath.Join(os.TempDir(), "ag with space #")
	if cfg.LocalTokenPath() != filepath.Join(cfg.DataDir, "daemon.token") {
		t.Fatalf("unexpected token path: %s", cfg.LocalTokenPath())
	}
	endpoint, err := localnet.ParseEndpoint(cfg.DefaultLocalSocketAddr())
	if err != nil {
		t.Fatal(err)
	}
	if runtime.GOOS == "windows" {
		if endpoint.Address != `\\.\pipe\agentd-work` {
			t.Fatalf("unexpected profile pipe: %+v", endpoint)
		}
		a, b := cfg, cfg
		a.Profile, b.Profile = "work/ops", "work-ops"
		if a.DefaultLocalSocketAddr() == b.DefaultLocalSocketAddr() {
			t.Fatal("two profiles share the same sanitized pipe name")
		}
	} else if endpoint.Address != cfg.SocketPath() || endpoint.Network != "unix" {
		t.Fatalf("unexpected profile socket: %+v", endpoint)
	}

	configPath := filepath.Join(t.TempDir(), "config.yaml")
	if err := os.WriteFile(configPath, []byte("listen_addr: auto\nlocal_auth: true\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	loaded, err := config.Load("work", configPath)
	if err != nil || loaded.ListenAddr != "auto" || !loaded.LocalAuth {
		t.Fatalf("local YAML config: addr=%q auth=%t, %v", loaded.ListenAddr, loaded.LocalAuth, err)
	}
	t.Setenv("AGENTD_LOCAL_AUTH", "false")
	loaded, err = config.Load("work", configPath)
	if err != nil || loaded.LocalAuth {
		t.Fatalf("local auth env override: %t, %v", loaded.LocalAuth, err)
	}
}

func TestLoadDeclarativeRuntimeManifests(t *testing.T) {
	dir := t.TempDir()
	validYAML := `apiVersion: agentd.dev/v1
kind: RuntimeManifest
metadata:
  id: custom-acp
  displayName: Custom ACP Agent
spec:
  protocolFamily: acp
  executable: custom-agent
  args: ["acp"]
  capabilitiesOverride:
    supportsResume: true
    supportsSteer: true
    attributionTier: nested
`
	if err := os.WriteFile(filepath.Join(dir, "custom.yaml"), []byte(validYAML), 0o600); err != nil {
		t.Fatal(err)
	}

	manifests, err := config.LoadRuntimeManifests(dir)
	if err != nil {
		t.Fatalf("load valid manifest: %v", err)
	}
	if len(manifests) != 1 || manifests[0].Metadata.ID != "custom-acp" || !manifests[0].Spec.Capabilities.SupportsSteer {
		t.Fatalf("unexpected manifests: %+v", manifests)
	}

	// Shell injection metacharacters must be rejected.
	badDir := t.TempDir()
	badYAML := `metadata:
  id: evil
spec:
  protocolFamily: acp
  executable: "sh; rm -rf /"
`
	if err := os.WriteFile(filepath.Join(badDir, "bad.yaml"), []byte(badYAML), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := config.LoadRuntimeManifests(badDir); err == nil {
		t.Fatalf("expected error for shell metacharacters in spec.executable")
	}
}
