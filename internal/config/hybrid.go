package config

import (
	"fmt"
	"strings"
)

const (
	LocalSyncModeOff           string = "off"
	LocalSyncModeMetadataUsage string = "metadata_usage"
	LocalSyncModeFullRedacted  string = "full_redacted"

	RemoteDispatchModeDisabled     string = "disabled"
	RemoteDispatchModeIsolatedOnly string = "isolated_only"
	RemoteDispatchModeAllowAll     string = "allow_all"
)

// Validate checks the profile's local sync and remote dispatch settings.
func (c Config) Validate() error {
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
	if c.MaxRemoteConcurrentRuns < 0 {
		return fmt.Errorf("max_remote_concurrent_runs must be non-negative, got %d", c.MaxRemoteConcurrentRuns)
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

// EffectiveRemoteDispatchMode preserves allow_all for zero-value configurations.
// DefaultConfig explicitly selects isolated_only for profiles.
func (c Config) EffectiveRemoteDispatchMode() string {
	if mode := strings.TrimSpace(c.RemoteDispatchMode); mode != "" {
		return mode
	}
	return RemoteDispatchModeAllowAll
}

// EffectiveMaxRemoteConcurrentRuns returns the remote limit bounded by the total limit.
func (c Config) EffectiveMaxRemoteConcurrentRuns() int {
	if c.MaxRemoteConcurrentRuns > 0 && c.MaxRemoteConcurrentRuns <= c.MaxConcurrentRuns {
		return c.MaxRemoteConcurrentRuns
	}
	return max(c.MaxConcurrentRuns, 1)
}
