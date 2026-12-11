package config

import (
	"fmt"
	"os"
	"path/filepath"

	"go.yaml.in/yaml/v3"
)

// InitializeProfile publishes a minimal profile without overwriting a config
// created by another agentd process or provisioned by the operator.
func InitializeProfile(profile, path, endpoint string) (Config, string, error) {
	defaults, err := DefaultConfig(profile)
	if err != nil {
		return Config{}, "", err
	}
	profile, path, err = defaults.ConfigFile(path)
	if err != nil {
		return Config{}, "", err
	}
	workspaceMode := DefaultWorkspaceLocalDir
	if endpoint != "" {
		endpoint, err = NormalizeControlPlaneEndpoint(endpoint)
		if err != nil {
			return Config{}, "", err
		}
		workspaceMode = DefaultWorkspaceGitWorktree
	}
	contents, err := yaml.Marshal(struct {
		ListenAddr           string `yaml:"listen_addr"`
		LocalAuth            bool   `yaml:"local_auth"`
		DefaultWorkspaceMode string `yaml:"default_workspace_mode"`
		ControlPlaneEndpoint string `yaml:"control_plane_endpoint,omitempty"`
		LocalSyncMode        string `yaml:"local_sync_mode"`
		RemoteDispatchMode   string `yaml:"remote_dispatch_mode"`
	}{
		ListenAddr: "auto", LocalAuth: true, DefaultWorkspaceMode: workspaceMode, ControlPlaneEndpoint: endpoint,
		LocalSyncMode: LocalSyncModeOff, RemoteDispatchMode: RemoteDispatchModeIsolatedOnly,
	})
	if err != nil {
		return Config{}, "", err
	}
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return Config{}, "", err
	}
	candidate, err := stageConfig(dir, contents)
	if err != nil {
		return Config{}, "", err
	}
	defer os.Remove(candidate)
	cfg, err := Load(profile, candidate)
	if err != nil {
		return Config{}, "", err
	}
	if err := os.Link(candidate, path); err != nil {
		return Config{}, "", fmt.Errorf("create new profile config %s: %w", path, err)
	}
	cfg.loadedPath = path
	return cfg, path, nil
}
