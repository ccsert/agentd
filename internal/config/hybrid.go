package config

import (
	"fmt"
	"strings"
	"time"

	"agentd.dev/agentd/internal/localnet"
)

const (
	LocalSyncModeOff           string = "off"
	LocalSyncModeMetadataUsage string = "metadata_usage"
	LocalSyncModeFullRedacted  string = "full_redacted"

	RemoteDispatchModeDisabled     string = "disabled"
	RemoteDispatchModeIsolatedOnly string = "isolated_only"
	RemoteDispatchModeAllowAll     string = "allow_all"

	HeartbeatProbeLevelNone    string = "none"
	HeartbeatProbeLevelLocal   string = "local"
	HeartbeatProbeLevelAccount string = "account"
	HeartbeatProbeLevelModels  string = "models"
)

// Validate checks the profile settings.
func (c Config) Validate() error {
	if err := c.ValidateListen(); err != nil {
		return err
	}
	if err := c.validateHybridModes(); err != nil {
		return err
	}
	if err := c.validateStorageMaintenance(); err != nil {
		return err
	}
	switch mode := c.EffectiveDefaultWorkspaceMode(); mode {
	case DefaultWorkspaceGitWorktree, DefaultWorkspaceLocalDir, DefaultWorkspaceDocker:
	default:
		return fmt.Errorf("default_workspace_mode %q must be git_worktree, local_dir, or docker", mode)
	}
	if err := c.Sandbox.Validate(); err != nil {
		return err
	}
	if c.MaxRemoteConcurrentRuns < 0 {
		return fmt.Errorf("max_remote_concurrent_runs must be non-negative, got %d", c.MaxRemoteConcurrentRuns)
	}
	if err := c.validateHeartbeatProbeLevel(); err != nil {
		return err
	}
	if c.HeartbeatProbeIntervalSeconds < 0 {
		return fmt.Errorf("heartbeat_probe_interval_seconds must be non-negative, got %d", c.HeartbeatProbeIntervalSeconds)
	}
	if strings.ContainsRune(c.LogFile, 0) {
		return fmt.Errorf("log_file contains a null byte")
	}
	return validateRepoCABundle(c.RepoCABundlePath)
}

func (c Config) validateHybridModes() error {
	if c.HeartbeatOnly && (c.EffectiveLocalSyncMode() != LocalSyncModeOff || c.EffectiveRemoteDispatchMode() != RemoteDispatchModeDisabled) {
		return fmt.Errorf("heartbeat_only requires local_sync_mode=off and remote_dispatch_mode=disabled")
	}
	switch mode := c.EffectiveLocalSyncMode(); mode {
	case LocalSyncModeOff, LocalSyncModeMetadataUsage, LocalSyncModeFullRedacted:
	default:
		return fmt.Errorf("local_sync_mode %q must be off, metadata_usage, or full_redacted", mode)
	}
	switch mode := c.EffectiveRemoteDispatchMode(); mode {
	case RemoteDispatchModeDisabled, RemoteDispatchModeIsolatedOnly, RemoteDispatchModeAllowAll:
	default:
		return fmt.Errorf("remote_dispatch_mode %q must be disabled, isolated_only, or allow_all", mode)
	}
	return nil
}

// ValidateListen checks the listener after configuration and flag overrides.
func (c Config) ValidateListen() error {
	if addr := strings.TrimSpace(c.ListenAddr); !c.LocalAuth && addr != "" && addr != "auto" {
		ep, err := localnet.ParseEndpoint(addr)
		if err != nil {
			return fmt.Errorf("listen_addr: %w", err)
		}
		if ep.Network == "tcp" && (strings.HasPrefix(ep.Address, ":") || !ep.IsLocal()) {
			return fmt.Errorf("local_auth is required for a non-loopback TCP listener")
		}
	}
	return nil
}

// EffectiveLocalSyncMode returns the trimmed mode, defaulting to off.
func (c Config) EffectiveLocalSyncMode() string {
	if mode := strings.TrimSpace(c.LocalSyncMode); mode != "" {
		return mode
	}
	return LocalSyncModeOff
}

// EffectiveRemoteDispatchMode defaults to isolated_only.
func (c Config) EffectiveRemoteDispatchMode() string {
	if mode := strings.TrimSpace(c.RemoteDispatchMode); mode != "" {
		return mode
	}
	return RemoteDispatchModeIsolatedOnly
}

// EffectiveMaxRemoteConcurrentRuns returns the remote limit bounded by the total limit.
func (c Config) EffectiveMaxRemoteConcurrentRuns() int {
	if c.MaxRemoteConcurrentRuns > 0 && c.MaxRemoteConcurrentRuns <= c.MaxConcurrentRuns {
		return c.MaxRemoteConcurrentRuns
	}
	return max(c.MaxConcurrentRuns, 1)
}

func (c Config) validateHeartbeatProbeLevel() error {
	switch level := c.EffectiveHeartbeatProbeLevel(); level {
	case HeartbeatProbeLevelNone, HeartbeatProbeLevelLocal, HeartbeatProbeLevelAccount, HeartbeatProbeLevelModels:
		return nil
	default:
		return fmt.Errorf("heartbeat_probe_level %q must be none, local, account, or models", level)
	}
}

// EffectiveHeartbeatProbeLevel defaults to "local" so heartbeats carry installed runtime readiness.
func (c Config) EffectiveHeartbeatProbeLevel() string {
	if level := strings.ToLower(strings.TrimSpace(c.HeartbeatProbeLevel)); level != "" {
		return level
	}
	return HeartbeatProbeLevelLocal
}

// EffectiveHeartbeatProbeInterval defaults to 60s to avoid spawning runtime CLIs on every heartbeat.
func (c Config) EffectiveHeartbeatProbeInterval() time.Duration {
	if c.HeartbeatProbeIntervalSeconds > 0 {
		return time.Duration(c.HeartbeatProbeIntervalSeconds) * time.Second
	}
	return 60 * time.Second
}
