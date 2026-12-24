package config

import (
	"errors"
	"fmt"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"unicode"
)

const (
	DefaultSandboxRuntime            = "runc"
	DefaultSandboxNetwork            = "bridge"
	DefaultSandboxMaxMemoryMB        = int64(4096)
	DefaultSandboxMaxCPUs            = 4.0
	DefaultSandboxMaxPidsLimit       = int32(512)
	DefaultSandboxMemoryMB           = int64(2048)
	DefaultSandboxCPUs               = 2.0
	DefaultSandboxPidsLimit          = int32(256)
	DefaultSandboxMaxContainers      = 32
	DefaultSandboxSessionIdleTTLSecs = 300
)

// SandboxConfig configures operator-owned defaults and guardrails for
// container-isolated runtime execution (WORKSPACE_MODE_DOCKER).
type SandboxConfig struct {
	DefaultImage                 string            `koanf:"default_image"`
	AllowedImages                []string          `koanf:"allowed_images"`
	DefaultRuntime               string            `koanf:"default_runtime"`
	AllowedRuntimes              []string          `koanf:"allowed_runtimes"`
	DefaultNetwork               string            `koanf:"default_network"`
	AllowedNetworks              []string          `koanf:"allowed_networks"`
	AllowHostGateway             bool              `koanf:"allow_host_gateway"`
	ContainerUser                string            `koanf:"container_user"`
	MaxMemoryMB                  int64             `koanf:"max_memory_mb"`
	MaxCPUs                      float64           `koanf:"max_cpus"`
	MaxPidsLimit                 int32             `koanf:"max_pids_limit"`
	DefaultMemoryMB              int64             `koanf:"default_memory_mb"`
	DefaultCPUs                  float64           `koanf:"default_cpus"`
	DefaultPidsLimit             int32             `koanf:"default_pids_limit"`
	MaxSandboxContainers         int               `koanf:"max_sandbox_containers"`
	DefaultSessionIdleTTLSeconds int               `koanf:"default_session_idle_ttl_seconds"`
	ProxyEnv                     map[string]string `koanf:"proxy_env"`
	CABundlePath                 string            `koanf:"ca_bundle_path"`
}

func defaultSandboxConfig() SandboxConfig {
	return SandboxConfig{
		DefaultRuntime:               DefaultSandboxRuntime,
		AllowedRuntimes:              []string{DefaultSandboxRuntime},
		DefaultNetwork:               DefaultSandboxNetwork,
		AllowedNetworks:              []string{DefaultSandboxNetwork, "none"},
		MaxMemoryMB:                  DefaultSandboxMaxMemoryMB,
		MaxCPUs:                      DefaultSandboxMaxCPUs,
		MaxPidsLimit:                 DefaultSandboxMaxPidsLimit,
		DefaultMemoryMB:              DefaultSandboxMemoryMB,
		DefaultCPUs:                  DefaultSandboxCPUs,
		DefaultPidsLimit:             DefaultSandboxPidsLimit,
		MaxSandboxContainers:         DefaultSandboxMaxContainers,
		DefaultSessionIdleTTLSeconds: DefaultSandboxSessionIdleTTLSecs,
		ProxyEnv:                     map[string]string{},
	}
}

var sandboxTokenRe = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9._-]{0,127}$`)

func (c Config) SandboxSessionsDir() string {
	if c.DataDir == "" {
		return ""
	}
	return filepath.Join(c.DataDir, "sandbox-sessions")
}

func (c SandboxConfig) Validate() error {
	if err := validateSandboxRuntimeList(c.DefaultRuntime, c.AllowedRuntimes); err != nil {
		return err
	}
	if err := validateSandboxNetworkList(c.DefaultNetwork, c.AllowedNetworks); err != nil {
		return err
	}
	if err := validateSandboxContainerUser(c.ContainerUser); err != nil {
		return err
	}
	if err := validateSandboxLimits(c); err != nil {
		return err
	}
	for _, pattern := range c.AllowedImages {
		trimmed := strings.TrimSpace(pattern)
		if trimmed == "" || strings.ContainsFunc(trimmed, unicode.IsControl) {
			return errors.New("sandbox.allowed_images contains an invalid entry")
		}
	}
	if strings.ContainsFunc(c.DefaultImage, unicode.IsControl) {
		return errors.New("sandbox.default_image contains control characters")
	}
	for key, val := range c.ProxyEnv {
		switch strings.ToUpper(strings.TrimSpace(key)) {
		case "HTTP_PROXY", "HTTPS_PROXY", "NO_PROXY":
		default:
			return fmt.Errorf("sandbox.proxy_env key %q is not an allowed proxy variable", key)
		}
		if strings.ContainsFunc(val, unicode.IsControl) {
			return fmt.Errorf("sandbox.proxy_env[%q] contains control characters", key)
		}
	}
	if c.CABundlePath != "" {
		if err := validateRepoCABundle(c.CABundlePath); err != nil {
			return fmt.Errorf("sandbox.ca_bundle_path: %w", err)
		}
	}
	return nil
}

func validateSandboxRuntimeList(def string, allowed []string) error {
	for _, item := range allowed {
		if !sandboxTokenRe.MatchString(strings.TrimSpace(item)) {
			return fmt.Errorf("sandbox.allowed_runtimes contains invalid runtime %q", item)
		}
	}
	if trimmed := strings.TrimSpace(def); trimmed != "" {
		if !sandboxTokenRe.MatchString(trimmed) {
			return fmt.Errorf("sandbox.default_runtime %q is invalid", def)
		}
		if len(allowed) > 0 && !slices.Contains(allowed, trimmed) {
			return fmt.Errorf("sandbox.default_runtime %q must appear in sandbox.allowed_runtimes", trimmed)
		}
	}
	return nil
}

func validateSandboxNetworkList(def string, allowed []string) error {
	for _, item := range allowed {
		trimmed := strings.TrimSpace(item)
		if strings.HasPrefix(strings.ToLower(trimmed), "container:") {
			return fmt.Errorf("sandbox.allowed_networks cannot allow %q", item)
		}
		if !sandboxTokenRe.MatchString(trimmed) {
			return fmt.Errorf("sandbox.allowed_networks contains invalid network %q", item)
		}
	}
	if trimmed := strings.TrimSpace(def); trimmed != "" {
		if strings.HasPrefix(strings.ToLower(trimmed), "container:") || !sandboxTokenRe.MatchString(trimmed) {
			return fmt.Errorf("sandbox.default_network %q is invalid", def)
		}
		if len(allowed) > 0 && !slices.Contains(allowed, trimmed) {
			return fmt.Errorf("sandbox.default_network %q must appear in sandbox.allowed_networks", trimmed)
		}
	}
	return nil
}

func validateSandboxContainerUser(user string) error {
	trimmed := strings.TrimSpace(user)
	if trimmed == "" {
		return nil
	}
	if strings.ContainsFunc(trimmed, unicode.IsControl) || strings.ContainsAny(trimmed, " \t/") {
		return fmt.Errorf("sandbox.container_user %q is invalid", user)
	}
	uid, gid, hasGID := strings.Cut(trimmed, ":")
	if isRootIdentity(uid) || (hasGID && isRootIdentity(gid)) {
		return errors.New("sandbox.container_user must be a non-root uid:gid")
	}
	return nil
}

func isRootIdentity(part string) bool {
	lower := strings.ToLower(strings.TrimSpace(part))
	return lower == "" || lower == "0" || lower == "root"
}

func validateSandboxLimits(c SandboxConfig) error {
	if c.MaxMemoryMB < 0 || c.DefaultMemoryMB < 0 {
		return errors.New("sandbox memory limits must be non-negative")
	}
	if c.MaxMemoryMB > 0 && c.DefaultMemoryMB > c.MaxMemoryMB {
		return errors.New("sandbox.default_memory_mb exceeds sandbox.max_memory_mb")
	}
	if c.MaxCPUs < 0 || c.DefaultCPUs < 0 {
		return errors.New("sandbox CPU limits must be non-negative")
	}
	if c.MaxCPUs > 0 && c.DefaultCPUs > c.MaxCPUs {
		return errors.New("sandbox.default_cpus exceeds sandbox.max_cpus")
	}
	if c.MaxPidsLimit < 0 || c.DefaultPidsLimit < 0 {
		return errors.New("sandbox pids limits must be non-negative")
	}
	if c.MaxPidsLimit > 0 && c.DefaultPidsLimit > c.MaxPidsLimit {
		return errors.New("sandbox.default_pids_limit exceeds sandbox.max_pids_limit")
	}
	if c.MaxSandboxContainers < 0 || c.DefaultSessionIdleTTLSeconds < 0 {
		return errors.New("sandbox container count and idle TTL must be non-negative")
	}
	return nil
}
