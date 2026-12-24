package config

import (
	"crypto/sha256"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"runtime"
	"strings"

	"github.com/knadh/koanf/parsers/yaml"
	"github.com/knadh/koanf/providers/env"
	"github.com/knadh/koanf/providers/file"
	"github.com/knadh/koanf/providers/structs"
	"github.com/knadh/koanf/v2"
)

// Config holds profile-scoped agentd configuration loaded via koanf/v2.
type Config struct {
	Profile               string            `koanf:"profile"`
	DataDir               string            `koanf:"data_dir"`
	ListenAddr            string            `koanf:"listen_addr"`
	LocalAuth             bool              `koanf:"local_auth"`
	HeartbeatOnly         bool              `koanf:"heartbeat_only"`
	ControlPlaneEndpoint  string            `koanf:"control_plane_endpoint"`
	TrustTier             string            `koanf:"trust_tier"` // "personal" or "shared_isolated"
	MaxConcurrentRuns     int               `koanf:"max_concurrent_runs"`
	Labels                map[string]string `koanf:"labels"`
	RepoCABundlePath      string            `koanf:"repo_ca_bundle_path"`
	DefaultWorkspaceMode  string            `koanf:"default_workspace_mode"`
	ScratchDir            string            `koanf:"scratch_dir"`
	ArtifactsDir          string            `koanf:"artifacts_dir"`
	AllowedArtifactHosts  []string          `koanf:"allowed_artifact_hosts"`
	MaxSnapshotBytes      int64             `koanf:"max_snapshot_bytes"`
	DefaultStorageDriver  string            `koanf:"default_storage_driver"`
	MaxRecordPayloadBytes int               `koanf:"max_record_payload_bytes"`
	AutoGCEnabled         bool              `koanf:"auto_gc_enabled"`
	AutoGCIntervalMinutes int               `koanf:"auto_gc_interval_minutes"`
	AutoGCRetentionDays   int               `koanf:"auto_gc_retention_days"`
	AutoGCMaxBytes        int64             `koanf:"auto_gc_max_bytes"`
	SkillsDir             string            `koanf:"skills_dir"`
	AllowedWorkspaceRoot  []string          `koanf:"allowed_workspace_roots"`
	RuntimesDir           string            `koanf:"runtimes_dir"`
	PluginsDir            string            `koanf:"plugins_dir"`
	HooksDir              string            `koanf:"hooks_dir"`
	PluginAllowlist       map[string]string `koanf:"plugin_sha256_allowlist"`
	LogLevel              string            `koanf:"log_level"`
	LogFile               string            `koanf:"log_file"`
	Telemetry             TelemetryConfig   `koanf:"telemetry"`
	Sandbox               SandboxConfig     `koanf:"sandbox"`

	LocalSyncMode                 string `koanf:"local_sync_mode"`
	RemoteDispatchMode            string `koanf:"remote_dispatch_mode"`
	MaxRemoteConcurrentRuns       int    `koanf:"max_remote_concurrent_runs"` // 0 inherits MaxConcurrentRuns.
	HeartbeatProbeLevel           string `koanf:"heartbeat_probe_level"`
	HeartbeatProbeIntervalSeconds int    `koanf:"heartbeat_probe_interval_seconds"`

	loadedProfile           string
	loadedPath              string
	fileHeartbeatProbeLevel string
}

const (
	DefaultTelemetryServiceName           = "agentd"
	DefaultTelemetryExportIntervalSeconds = 15
)

// TelemetryConfig controls optional OTLP/HTTP export for the profile.
type TelemetryConfig struct {
	Enabled               bool   `koanf:"enabled"`
	OTLPEndpoint          string `koanf:"otlp_endpoint"`
	OTLPInsecure          bool   `koanf:"otlp_insecure"` // Allows plaintext HTTP.
	ServiceName           string `koanf:"service_name"`
	ExportIntervalSeconds int    `koanf:"export_interval_seconds"`
}

// RuntimeManifest describes a zero-code declarative ACP runtime loaded from runtimes.d/*.yaml.
type RuntimeManifest struct {
	APIVersion string `koanf:"apiVersion"`
	Kind       string `koanf:"kind"`
	Metadata   struct {
		ID          string `koanf:"id"`
		DisplayName string `koanf:"displayName"`
	} `koanf:"metadata"`
	Spec struct {
		ProtocolFamily string   `koanf:"protocolFamily"`
		Executable     string   `koanf:"executable"`
		Args           []string `koanf:"args"`
		VersionArgs    []string `koanf:"versionArgs"`
		EnvAllowlist   []string `koanf:"envAllowlist"`
		Capabilities   struct {
			DisableMCP      bool   `koanf:"disableMcp"`
			SupportsResume  bool   `koanf:"supportsResume"`
			SupportsSteer   bool   `koanf:"supportsSteer"`
			AttributionTier string `koanf:"attributionTier"`
		} `koanf:"capabilitiesOverride"`
	} `koanf:"spec"`
}

// DefaultConfig returns sensible profile defaults rooted under ~/.agentd/profiles/<profile>.
func DefaultConfig(profile string) (Config, error) {
	if strings.TrimSpace(profile) == "" {
		profile = "default"
	}
	home, err := os.UserHomeDir()
	if err != nil {
		return Config{}, fmt.Errorf("resolve user home: %w", err)
	}
	root := filepath.Join(home, ".agentd")
	profileDir := filepath.Join(root, "profiles", profile)
	return Config{
		Profile:               profile,
		DataDir:               profileDir,
		ListenAddr:            "127.0.0.1:17420",
		LocalAuth:             true,
		TrustTier:             "personal",
		MaxConcurrentRuns:     4,
		Labels:                map[string]string{},
		RuntimesDir:           filepath.Join(root, "runtimes.d"),
		PluginsDir:            filepath.Join(root, "plugins"),
		HooksDir:              filepath.Join(root, "hooks.d"),
		SkillsDir:             filepath.Join(root, "skills"),
		PluginAllowlist:       map[string]string{},
		LogLevel:              "info",
		MaxRecordPayloadBytes: defaultMaxRecordPayloadBytes,
		AutoGCEnabled:         true,
		AutoGCIntervalMinutes: defaultAutoGCIntervalMinutes,
		AutoGCRetentionDays:   defaultAutoGCRetentionDays,
		AutoGCMaxBytes:        5 << 30,
		Telemetry: TelemetryConfig{
			ServiceName:           DefaultTelemetryServiceName,
			ExportIntervalSeconds: DefaultTelemetryExportIntervalSeconds,
		},
		Sandbox:            defaultSandboxConfig(),
		LocalSyncMode:      LocalSyncModeOff,
		RemoteDispatchMode: RemoteDispatchModeIsolatedOnly,
	}, nil
}

// Load reads profile configuration with precedence: defaults < config.yaml < AGENTD_* env.
func Load(profile, configPath string) (Config, error) {
	cfg, _, err := loadConfig(profile, configPath, false)
	return cfg, err
}

func loadConfig(profile, configPath string, explain bool) (Config, []ProvenanceEntry, error) {
	defaults, err := DefaultConfig(profile)
	if err != nil {
		return Config{}, nil, err
	}

	k := koanf.New(".")
	if err := k.Load(structs.Provider(defaults, "koanf"), nil); err != nil {
		return Config{}, nil, fmt.Errorf("load default config: %w", err)
	}
	var fileLayer, envLayer *koanf.Koanf
	var envNames map[string]string
	if explain {
		fileLayer, envLayer = koanf.New("."), koanf.New(".")
		envNames = make(map[string]string)
	}

	explicitConfig := configPath != ""
	if !explicitConfig {
		configPath = filepath.Join(defaults.DataDir, "config.yaml")
	}
	if _, statErr := os.Stat(configPath); statErr == nil {
		if err := loadConfigLayer(k, fileLayer, file.Provider(configPath), yaml.Parser()); err != nil {
			return Config{}, nil, fmt.Errorf("load config file %s: %w", configPath, err)
		}
	} else if explicitConfig || !errors.Is(statErr, os.ErrNotExist) {
		return Config{}, nil, fmt.Errorf("stat config file %s: %w", configPath, statErr)
	}

	fileProbeLevel := k.String("heartbeat_probe_level")
	fileHeartbeatOnly, fileEndpoint := k.Bool("heartbeat_only"), k.String("control_plane_endpoint")
	envProvider := env.Provider("AGENTD_", ".", func(name string) string {
		key := strings.ToLower(strings.TrimPrefix(name, "AGENTD_"))
		if explain {
			envNames[key] = name
		}
		return key
	})
	if err := loadConfigLayer(k, envLayer, envProvider, nil); err != nil {
		return Config{}, nil, fmt.Errorf("load env config: %w", err)
	}
	if err := validateStorageInput(k); err != nil {
		return Config{}, nil, fmt.Errorf("invalid config: %w", err)
	}

	var cfg Config
	if err := k.Unmarshal("", &cfg); err != nil {
		return Config{}, nil, fmt.Errorf("unmarshal config: %w", err)
	}
	// Never route a saved inventory credential into a full tunnel or a
	// different server through an inherited environment override.
	if fileHeartbeatOnly && (!cfg.HeartbeatOnly || cfg.ControlPlaneEndpoint != fileEndpoint) {
		return Config{}, nil, errors.New("environment cannot override a heartbeat_only binding")
	}
	if cfg.MaxConcurrentRuns <= 0 {
		cfg.MaxConcurrentRuns = 1
	}
	if err := cfg.Validate(); err != nil {
		return Config{}, nil, fmt.Errorf("invalid config: %w", err)
	}
	cfg.loadedProfile, cfg.loadedPath = defaults.Profile, configPath
	cfg.fileHeartbeatProbeLevel = fileProbeLevel
	if explain {
		return cfg, configProvenance(cfg, fileLayer, envLayer, envNames), nil
	}
	return cfg, nil, nil
}

func loadConfigLayer(dst, layer *koanf.Koanf, provider koanf.Provider, parser koanf.Parser) error {
	if layer == nil {
		return dst.Load(provider, parser)
	}
	if err := layer.Load(provider, parser); err != nil {
		return err
	}
	return dst.Merge(layer)
}

// HasFileHeartbeatProbeLevel reports whether the profile already sets a probe level.
func (c Config) HasFileHeartbeatProbeLevel() bool {
	return strings.TrimSpace(c.fileHeartbeatProbeLevel) != ""
}

// ConfigFile returns the profile selector and path used for file operations.
// DataDir may be overridden independently of the path selected by Load.
func (c Config) ConfigFile(path string) (profile, configPath string, err error) {
	profile = c.loadedProfile
	if profile == "" {
		profile = c.Profile
	}
	if path != "" {
		return profile, path, nil
	}
	if c.loadedPath != "" {
		return profile, c.loadedPath, nil
	}
	defaults, err := DefaultConfig(profile)
	if err != nil {
		return "", "", err
	}
	return defaults.Profile, filepath.Join(defaults.DataDir, "config.yaml"), nil
}

const (
	DefaultWorkspaceGitWorktree = "git_worktree"
	DefaultWorkspaceLocalDir    = "local_dir"
	DefaultWorkspaceDocker      = "docker"
)

func (c Config) EffectiveDefaultWorkspaceMode() string {
	if c.DefaultWorkspaceMode == "" {
		return DefaultWorkspaceGitWorktree
	}
	return c.DefaultWorkspaceMode
}

// StateDBPath returns the isolated SQLite WAL database path for this profile.
func (c Config) StateDBPath() string {
	return filepath.Join(c.DataDir, "state.db")
}

// SocketPath returns the profile's Unix socket file path.
func (c Config) SocketPath() string {
	return filepath.Join(c.DataDir, "agentd.sock")
}

// DefaultLocalSocketAddr returns the profile's platform-specific endpoint.
func (c Config) DefaultLocalSocketAddr() string {
	if runtime.GOOS != "windows" {
		socket := c.SocketPath()
		if abs, err := filepath.Abs(socket); err == nil {
			socket = abs
		}
		return (&url.URL{Scheme: "unix", Path: socket}).String()
	}
	profile := c.Profile
	if profile == "" {
		profile = "default"
	}
	prefix := strings.Map(func(r rune) rune {
		if (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') ||
			(r >= '0' && r <= '9') || r == '-' || r == '_' {
			return r
		}
		return '-'
	}, profile)
	if prefix != profile || len(prefix) > 64 {
		digest := sha256.Sum256([]byte(profile))
		prefix = fmt.Sprintf("%s-%x", prefix[:min(len(prefix), 64)], digest[:8])
	}
	return "npipe:////./pipe/agentd-" + prefix
}

// LocalTokenPath returns the profile's local DaemonService credential path.
func (c Config) LocalTokenPath() string {
	return filepath.Join(c.DataDir, "daemon.token")
}

// RepoCacheDir returns the shared bare git repository cache directory for this profile.
func (c Config) RepoCacheDir() string {
	return filepath.Join(c.DataDir, "repos")
}

// WorktreesDir returns the isolated linked worktree root for this profile.
func (c Config) WorktreesDir() string {
	return filepath.Join(c.DataDir, "workspaces")
}

// LoadRuntimeManifests parses declarative YAML files under runtimesDir (typically ~/.agentd/runtimes.d).
func LoadRuntimeManifests(runtimesDir string) ([]RuntimeManifest, error) {
	entries, err := os.ReadDir(runtimesDir)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("read runtimes dir %s: %w", runtimesDir, err)
	}

	var out []RuntimeManifest
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		ext := strings.ToLower(filepath.Ext(entry.Name()))
		if ext != ".yaml" && ext != ".yml" {
			continue
		}
		fullPath := filepath.Join(runtimesDir, entry.Name())
		k := koanf.New(".")
		if err := k.Load(file.Provider(fullPath), yaml.Parser()); err != nil {
			return nil, fmt.Errorf("parse runtime manifest %s: %w", fullPath, err)
		}
		var m RuntimeManifest
		if err := k.Unmarshal("", &m); err != nil {
			return nil, fmt.Errorf("unmarshal runtime manifest %s: %w", fullPath, err)
		}
		if err := validateManifest(m); err != nil {
			return nil, fmt.Errorf("invalid runtime manifest %s: %w", fullPath, err)
		}
		out = append(out, m)
	}
	return out, nil
}

func validateManifest(m RuntimeManifest) error {
	if strings.TrimSpace(m.Metadata.ID) == "" {
		return errors.New("metadata.id is required")
	}
	if strings.TrimSpace(m.Spec.Executable) == "" {
		return errors.New("spec.executable is required")
	}
	if strings.ContainsAny(m.Spec.Executable, ";|&$`\n\r") {
		return errors.New("spec.executable contains disallowed shell metacharacters")
	}
	if m.Spec.ProtocolFamily == "" {
		return errors.New("spec.protocolFamily is required")
	}
	return nil
}

func validateRepoCABundle(path string) error {
	if path == "" {
		return nil
	}
	if strings.ContainsRune(path, 0) {
		return errors.New("repo_ca_bundle_path contains a null byte")
	}
	info, err := os.Stat(path)
	if err != nil {
		return fmt.Errorf("repo_ca_bundle_path: %w", err)
	}
	if !info.Mode().IsRegular() {
		return errors.New("repo_ca_bundle_path must be a readable regular file")
	}
	f, err := os.Open(path)
	if err != nil {
		return fmt.Errorf("repo_ca_bundle_path: %w", err)
	}
	defer f.Close()
	info, err = f.Stat()
	if err != nil {
		return fmt.Errorf("repo_ca_bundle_path: %w", err)
	}
	if !info.Mode().IsRegular() {
		return errors.New("repo_ca_bundle_path must be a readable regular file")
	}
	return nil
}
