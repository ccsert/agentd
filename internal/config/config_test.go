package config_test

import (
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"testing"
	"time"

	"agentd.dev/agentd/internal/config"
	"agentd.dev/agentd/internal/localnet"
)

func TestHeartbeatOnlyEnvironmentCannotSwitchBinding(t *testing.T) {
	path := filepath.Join(t.TempDir(), "config.yaml")
	if err := os.WriteFile(path, []byte("heartbeat_only: true\ncontrol_plane_endpoint: https://cp.test\nremote_dispatch_mode: disabled\n"), 0600); err != nil {
		t.Fatal(err)
	}
	for key, value := range map[string]string{"AGENTD_HEARTBEAT_ONLY": "false", "AGENTD_CONTROL_PLANE_ENDPOINT": "https://other.test", "AGENTD_LOCAL_SYNC_MODE": "metadata_usage", "AGENTD_REMOTE_DISPATCH_MODE": "allow_all"} {
		t.Run(key, func(t *testing.T) {
			t.Setenv(key, value)
			if _, err := config.Load("inventory", path); err == nil || !strings.Contains(err.Error(), "heartbeat_only") {
				t.Fatalf("unsafe override %s: %v", key, err)
			}
		})
	}
}

func TestDefaultHybridConfig(t *testing.T) {
	cfg, err := config.DefaultConfig("work")
	if err != nil {
		t.Fatal(err)
	}
	if cfg.LocalSyncMode != "off" || cfg.RemoteDispatchMode != "isolated_only" || cfg.MaxRemoteConcurrentRuns != 0 {
		t.Fatalf("hybrid defaults: local=%q remote=%q limit=%d", cfg.LocalSyncMode, cfg.RemoteDispatchMode, cfg.MaxRemoteConcurrentRuns)
	}
	if err := cfg.Validate(); err != nil {
		t.Fatalf("invalid defaults: %v", err)
	}
}

func TestLoadHybridConfig(t *testing.T) {
	configPath := filepath.Join(t.TempDir(), "config.yaml")
	const yaml = `local_sync_mode: metadata_usage
remote_dispatch_mode: disabled
max_remote_concurrent_runs: 2
`
	if err := os.WriteFile(configPath, []byte(yaml), 0o600); err != nil {
		t.Fatal(err)
	}

	cfg, err := config.Load("work", configPath)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.LocalSyncMode != config.LocalSyncModeMetadataUsage || cfg.RemoteDispatchMode != config.RemoteDispatchModeDisabled || cfg.MaxRemoteConcurrentRuns != 2 {
		t.Fatalf("hybrid YAML config: local=%q remote=%q limit=%d", cfg.LocalSyncMode, cfg.RemoteDispatchMode, cfg.MaxRemoteConcurrentRuns)
	}

	t.Setenv("AGENTD_LOCAL_SYNC_MODE", "full_redacted")
	t.Setenv("AGENTD_REMOTE_DISPATCH_MODE", "allow_all")
	t.Setenv("AGENTD_MAX_REMOTE_CONCURRENT_RUNS", "3")
	cfg, err = config.Load("work", configPath)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.LocalSyncMode != config.LocalSyncModeFullRedacted || cfg.RemoteDispatchMode != config.RemoteDispatchModeAllowAll || cfg.MaxRemoteConcurrentRuns != 3 {
		t.Fatalf("hybrid env override: local=%q remote=%q limit=%d", cfg.LocalSyncMode, cfg.RemoteDispatchMode, cfg.MaxRemoteConcurrentRuns)
	}
}

func TestLoadRejectsInvalidHybridConfig(t *testing.T) {
	for _, tc := range []struct {
		key   string
		value string
	}{
		{key: "local_sync_mode", value: "full"},
		{key: "remote_dispatch_mode", value: "isolated"},
		{key: "max_remote_concurrent_runs", value: "-1"},
		{key: "heartbeat_probe_level", value: "remote"},
		{key: "heartbeat_probe_interval_seconds", value: "-1"},
	} {
		t.Run(tc.key+"/yaml", func(t *testing.T) {
			configPath := filepath.Join(t.TempDir(), "config.yaml")
			if err := os.WriteFile(configPath, []byte(tc.key+": "+tc.value+"\n"), 0o600); err != nil {
				t.Fatal(err)
			}
			if _, err := config.Load("work", configPath); err == nil || !strings.Contains(err.Error(), tc.key) {
				t.Fatalf("Load error = %v, want error for %s", err, tc.key)
			}
		})
		t.Run(tc.key+"/env", func(t *testing.T) {
			t.Setenv("AGENTD_"+strings.ToUpper(tc.key), tc.value)
			home := t.TempDir()
			t.Setenv("HOME", home)
			t.Setenv("USERPROFILE", home)
			if _, err := config.Load("work", ""); err == nil || !strings.Contains(err.Error(), tc.key) {
				t.Fatalf("Load error = %v, want error for %s", err, tc.key)
			}
		})
	}
}

func TestHeartbeatProbeAndLogConfig(t *testing.T) {
	defaults := config.Config{DataDir: t.TempDir()}
	if defaults.EffectiveHeartbeatProbeLevel() != config.HeartbeatProbeLevelLocal ||
		defaults.EffectiveHeartbeatProbeInterval() != 60*time.Second ||
		defaults.EffectiveLogFilePath() != filepath.Join(defaults.DataDir, "logs", "agentd.log") {
		t.Fatalf("unexpected heartbeat or log defaults: %+v", defaults)
	}
	for _, level := range []string{"none", "local", "account", "models"} {
		cfg := config.Config{HeartbeatProbeLevel: " " + strings.ToUpper(level) + " ", HeartbeatProbeIntervalSeconds: 13}
		if err := cfg.Validate(); err != nil || cfg.EffectiveHeartbeatProbeLevel() != level ||
			cfg.EffectiveHeartbeatProbeInterval() != 13*time.Second {
			t.Fatalf("unexpected probe config for %q: %+v, %v", level, cfg, err)
		}
	}
	path := filepath.Join(t.TempDir(), "config.yaml")
	yaml := "heartbeat_probe_level: account\nheartbeat_probe_interval_seconds: 7\nlog_file: logs/custom.log\n"
	if err := os.WriteFile(path, []byte(yaml), 0o600); err != nil {
		t.Fatal(err)
	}
	cfg, err := config.Load("work", path)
	if err != nil || cfg.EffectiveHeartbeatProbeLevel() != config.HeartbeatProbeLevelAccount ||
		cfg.EffectiveHeartbeatProbeInterval() != 7*time.Second || cfg.EffectiveLogFilePath() != "logs/custom.log" {
		t.Fatalf("unexpected YAML config: %+v, %v", cfg, err)
	}
	if err := (config.Config{LogFile: "malformed\x00path"}).Validate(); err == nil || !strings.Contains(err.Error(), "log_file") {
		t.Fatalf("malformed log file validation: %v", err)
	}
	if err := os.WriteFile(path, []byte("log_file: \"malformed\\0path\"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := config.Load("work", path); err == nil || !strings.Contains(err.Error(), "log_file") {
		t.Fatalf("malformed YAML log file validation: %v", err)
	}
}

func TestEffectiveHybridModes(t *testing.T) {
	for _, tc := range []struct {
		name       string
		cfg        config.Config
		wantLocal  string
		wantRemote string
	}{
		{
			name: "zero value", cfg: config.Config{},
			wantLocal: config.LocalSyncModeOff, wantRemote: config.RemoteDispatchModeIsolatedOnly,
		},
		{
			name:      "whitespace only",
			cfg:       config.Config{LocalSyncMode: " \t", RemoteDispatchMode: "\n "},
			wantLocal: config.LocalSyncModeOff, wantRemote: config.RemoteDispatchModeIsolatedOnly,
		},
		{
			name:      "trim valid modes",
			cfg:       config.Config{LocalSyncMode: " metadata_usage ", RemoteDispatchMode: "\tdisabled "},
			wantLocal: config.LocalSyncModeMetadataUsage, wantRemote: config.RemoteDispatchModeDisabled,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if err := tc.cfg.Validate(); err != nil {
				t.Fatalf("Validate: %v", err)
			}
			if got := tc.cfg.EffectiveLocalSyncMode(); got != tc.wantLocal {
				t.Errorf("EffectiveLocalSyncMode = %q, want %q", got, tc.wantLocal)
			}
			if got := tc.cfg.EffectiveRemoteDispatchMode(); got != tc.wantRemote {
				t.Errorf("EffectiveRemoteDispatchMode = %q, want %q", got, tc.wantRemote)
			}
		})
	}
}

func TestEffectiveMaxRemoteConcurrentRuns(t *testing.T) {
	for _, tc := range []struct {
		name                string
		total, remote, want int
	}{
		{name: "inherit", total: 4, remote: 0, want: 4},
		{name: "independent limit", total: 4, remote: 2, want: 2},
		{name: "equal limits", total: 4, remote: 4, want: 4},
		{name: "clamp to total", total: 4, remote: 6, want: 4},
		{name: "zero value", total: 0, remote: 0, want: 1},
		{name: "non-positive total", total: -1, remote: 3, want: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := config.Config{MaxConcurrentRuns: tc.total, MaxRemoteConcurrentRuns: tc.remote}
			if err := cfg.Validate(); err != nil {
				t.Fatalf("Validate: %v", err)
			}
			if got := cfg.EffectiveMaxRemoteConcurrentRuns(); got != tc.want {
				t.Errorf("EffectiveMaxRemoteConcurrentRuns = %d, want %d", got, tc.want)
			}
		})
	}
}

func TestLoadTelemetryConfig(t *testing.T) {
	home := t.TempDir()
	t.Setenv("HOME", home)
	t.Setenv("USERPROFILE", home)
	configPath := filepath.Join(home, "config.yaml")
	defaults := config.TelemetryConfig{ServiceName: "agentd", ExportIntervalSeconds: 15}
	loaded, err := config.Load("work", "")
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
	if !cfg.LocalAuth || cfg.ListenAddr != "127.0.0.1:17420" {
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

func TestUnauthenticatedListenAddressMustBeLocal(t *testing.T) {
	for _, address := range []string{":17420", "0.0.0.0:17420", "[::]:17420", "192.0.2.1:17420"} {
		cfg := config.Config{ListenAddr: address}
		if err := cfg.Validate(); err == nil {
			t.Errorf("accepted unauthenticated %s", address)
		}
		cfg.LocalAuth = true
		if err := cfg.Validate(); err != nil {
			t.Errorf("rejected authenticated %s: %v", address, err)
		}
	}
	for _, address := range []string{"127.0.0.1:17420", "[::1]:17420", "localhost:17420", "auto"} {
		if err := (config.Config{ListenAddr: address}).Validate(); err != nil {
			t.Errorf("rejected local address %s: %v", address, err)
		}
	}
}

func TestWorkspaceModeAndSkillsConfig(t *testing.T) {
	cfg, err := config.DefaultConfig("work")
	if err != nil {
		t.Fatal(err)
	}
	home, err := os.UserHomeDir()
	if err != nil {
		t.Fatal(err)
	}
	if cfg.EffectiveDefaultWorkspaceMode() != "git_worktree" || cfg.SkillsDir != filepath.Join(home, ".agentd", "skills") {
		t.Fatalf("unexpected defaults: mode %q, skills_dir %q", cfg.EffectiveDefaultWorkspaceMode(), cfg.SkillsDir)
	}
	for _, mode := range []string{"", "git_worktree", "local_dir", "docker", "unknown", " "} {
		cfg.DefaultWorkspaceMode = mode
		valid := mode == "" || mode == "git_worktree" || mode == "local_dir" || mode == "docker"
		if err := cfg.Validate(); (err == nil) != valid {
			t.Errorf("Validate mode %q = %v, want valid %t", mode, err, valid)
		}
	}
	dir := t.TempDir()
	path := filepath.Join(dir, "config.yaml")
	if err := os.WriteFile(path, []byte("default_workspace_mode: local_dir\nskills_dir: custom-skills\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	cfg, err = config.Load("work", path)
	if err != nil || cfg.EffectiveDefaultWorkspaceMode() != "local_dir" || cfg.SkillsDir != "custom-skills" {
		t.Fatalf("Load = mode %q, skills_dir %q, err %v", cfg.EffectiveDefaultWorkspaceMode(), cfg.SkillsDir, err)
	}
}

func TestRepoCABundleConfig(t *testing.T) {
	root := t.TempDir()
	bundle := filepath.Join(root, "ca.pem")
	if err := os.WriteFile(bundle, []byte("CA fixture"), 0600); err != nil {
		t.Fatal(err)
	}
	configFile := filepath.Join(root, "config.yaml")
	if err := os.WriteFile(configFile, []byte("repo_ca_bundle_path: "+strconv.Quote(bundle)+"\n"), 0600); err != nil {
		t.Fatal(err)
	}
	cfg, err := config.Load("ca-test", configFile)
	if err != nil || cfg.RepoCABundlePath != bundle {
		t.Fatalf("CA bundle path = %q, %v", cfg.RepoCABundlePath, err)
	}
	for _, invalid := range []string{root, filepath.Join(root, "missing"), bundle + "\x00"} {
		cfg.RepoCABundlePath = invalid
		if err := cfg.Validate(); err == nil || !strings.Contains(err.Error(), "repo_ca_bundle_path") {
			t.Fatalf("invalid CA bundle path accepted: %q, %v", invalid, err)
		}
	}
}
