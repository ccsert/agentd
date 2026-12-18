package config

import (
	"errors"
	"fmt"
	"io"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"unicode"
	"unicode/utf8"

	"go.yaml.in/yaml/v3"
)

// ControlPlaneBinding contains the non-secret profile fields written by connect.
type ControlPlaneBinding struct {
	HeartbeatOnly        bool
	ControlPlaneEndpoint string
	TrustTier            string
	LocalSyncMode        string
	RemoteDispatchMode   string
	HeartbeatProbeLevel  string
	Labels               map[string]string
	// AutoListenOnCreate is set by connect only for a new node. Check file
	// existence on each preparation, including the post-enrollment rewrite.
	AutoListenOnCreate bool
}

// NormalizeControlPlaneEndpoint validates a base URL for control-plane RPCs.
func NormalizeControlPlaneEndpoint(endpoint string) (string, error) {
	endpoint = strings.TrimSpace(endpoint)
	u, err := url.Parse(endpoint)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Hostname() == "" ||
		u.User != nil || strings.ContainsAny(endpoint, "?#") || strings.ContainsFunc(endpoint, unicode.IsSpace) {
		return "", errors.New("control plane endpoint must be an HTTP(S) URL with a host and without credentials, query, or fragment")
	}
	return strings.TrimRight(endpoint, "/"), nil
}

// SaveControlPlaneBinding atomically replaces the profile config after validating
// the candidate and preserves unrelated user configuration.
func SaveControlPlaneBinding(profile, configPath string, binding ControlPlaneBinding) error {
	update, err := PrepareControlPlaneBinding(profile, configPath, binding)
	if err != nil {
		return err
	}
	defer update.Close()
	return update.Commit()
}

// ControlPlaneConfigUpdate stages a validated candidate and the previous
// config in the same directory so both publication and rollback use rename.
type ControlPlaneConfigUpdate struct {
	path      string
	candidate string
	backup    string
}

// PrepareControlPlaneBinding leaves the active config untouched until Commit.
func PrepareControlPlaneBinding(profile, configPath string, binding ControlPlaneBinding) (*ControlPlaneConfigUpdate, error) {
	if strings.TrimSpace(configPath) == "" {
		return nil, errors.New("config path is required")
	}
	if err := binding.Validate(); err != nil {
		return nil, err
	}
	path, raw, original, err := readConfigForUpdate(configPath)
	if err != nil {
		return nil, err
	}
	doc := map[string]any{}
	if len(raw) != 0 {
		if err := yaml.Unmarshal(raw, &doc); err != nil {
			return nil, fmt.Errorf("parse config %s: %w", configPath, err)
		}
		if doc == nil {
			doc = map[string]any{}
		}
	}
	binding.apply(doc)
	if original == nil && binding.AutoListenOnCreate && binding.ControlPlaneEndpoint != "" &&
		strings.TrimSpace(profile) != "" && profile != "default" {
		doc["listen_addr"] = "auto"
	}
	encoded, err := yaml.Marshal(doc)
	if err != nil {
		return nil, fmt.Errorf("encode config yaml: %w", err)
	}

	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, fmt.Errorf("create config dir %s: %w", dir, err)
	}
	candidate, err := stageConfig(dir, encoded)
	if err != nil {
		return nil, err
	}
	update := &ControlPlaneConfigUpdate{path: path, candidate: candidate}
	loaded, err := Load(profile, candidate)
	if err == nil && binding.ControlPlaneEndpoint != "" && (binding.HeartbeatOnly || loaded.HeartbeatOnly) &&
		(loaded.HeartbeatOnly != binding.HeartbeatOnly || loaded.ControlPlaneEndpoint != binding.ControlPlaneEndpoint) {
		err = errors.New("environment overrides heartbeat_only or control_plane_endpoint")
	}
	if err != nil {
		update.Close()
		return nil, fmt.Errorf("validate candidate config for %s: %w", configPath, err)
	}
	if original != nil {
		update.backup, err = stageConfig(dir, raw)
		if err != nil {
			update.Close()
			return nil, fmt.Errorf("stage previous config: %w", err)
		}
		if err := os.Chmod(update.backup, original.Mode().Perm()); err != nil {
			update.Close()
			return nil, fmt.Errorf("preserve previous config permissions: %w", err)
		}
	}
	return update, nil
}

// Validate normalizes and checks non-secret binding fields before staging.
func (b *ControlPlaneBinding) Validate() error {
	if b.ControlPlaneEndpoint != "" {
		endpoint, err := NormalizeControlPlaneEndpoint(b.ControlPlaneEndpoint)
		if err != nil {
			return err
		}
		b.ControlPlaneEndpoint = endpoint
	}
	b.TrustTier = strings.TrimSpace(b.TrustTier)
	switch b.TrustTier {
	case "", "personal", "shared_isolated":
	default:
		return fmt.Errorf("trust_tier %q must be personal or shared_isolated", b.TrustTier)
	}
	b.LocalSyncMode = strings.TrimSpace(b.LocalSyncMode)
	b.RemoteDispatchMode = strings.TrimSpace(b.RemoteDispatchMode)
	modes := Config{HeartbeatOnly: b.HeartbeatOnly, LocalSyncMode: b.LocalSyncMode, RemoteDispatchMode: b.RemoteDispatchMode}
	if err := modes.validateHybridModes(); err != nil {
		return err
	}
	b.HeartbeatProbeLevel = strings.ToLower(strings.TrimSpace(b.HeartbeatProbeLevel))
	if err := (Config{HeartbeatProbeLevel: b.HeartbeatProbeLevel}).validateHeartbeatProbeLevel(); err != nil {
		return err
	}
	for key, value := range b.Labels {
		if strings.TrimSpace(key) == "" || !utf8.ValidString(key) || !utf8.ValidString(value) ||
			strings.ContainsRune(key, 0) || strings.ContainsRune(value, 0) {
			return errors.New("labels require a non-empty key and valid UTF-8 without null bytes")
		}
	}
	return nil
}

func (b ControlPlaneBinding) apply(doc map[string]any) {
	if b.ControlPlaneEndpoint == "" {
		delete(doc, "control_plane_endpoint")
	} else {
		doc["control_plane_endpoint"] = b.ControlPlaneEndpoint
	}
	for key, value := range map[string]string{
		"trust_tier":            b.TrustTier,
		"local_sync_mode":       b.LocalSyncMode,
		"remote_dispatch_mode":  b.RemoteDispatchMode,
		"heartbeat_probe_level": b.HeartbeatProbeLevel,
	} {
		if value != "" {
			doc[key] = value
		}
	}
	if len(b.Labels) > 0 {
		merged := existingStringMap(doc["labels"])
		for k, v := range b.Labels {
			merged[strings.TrimSpace(k)] = v
		}
		doc["labels"] = merged
	}
	if b.HeartbeatOnly {
		doc["heartbeat_only"] = true
	} else {
		delete(doc, "heartbeat_only")
	}
	delete(doc, "control_plane_token")
}

// Commit atomically publishes the staged candidate.
func (u *ControlPlaneConfigUpdate) Commit() error {
	if err := os.Rename(u.candidate, u.path); err != nil {
		return fmt.Errorf("replace config %s: %w", u.path, err)
	}
	u.candidate = ""
	return nil
}

// Rollback restores the config that preceded a successful Commit.
func (u *ControlPlaneConfigUpdate) Rollback() error {
	if u.backup == "" {
		return os.Remove(u.path)
	}
	if err := os.Rename(u.backup, u.path); err != nil {
		backup := u.backup
		u.backup = ""
		return fmt.Errorf("restore config %s from %s: %w", u.path, backup, err)
	}
	u.backup = ""
	return nil
}

// Close discards the temporary files.
func (u *ControlPlaneConfigUpdate) Close() {
	if u.candidate != "" {
		_ = os.Remove(u.candidate)
		u.candidate = ""
	}
	if u.backup != "" {
		_ = os.Remove(u.backup)
		u.backup = ""
	}
}

// ClearControlPlaneEndpoint removes control_plane_endpoint if the config exists.
func ClearControlPlaneEndpoint(profile, configPath string) error {
	if _, err := os.Lstat(configPath); errors.Is(err, os.ErrNotExist) {
		return nil
	}
	return SaveControlPlaneBinding(profile, configPath, ControlPlaneBinding{})
}

func readConfigForUpdate(path string) (string, []byte, os.FileInfo, error) {
	info, err := os.Lstat(path)
	if errors.Is(err, os.ErrNotExist) {
		return path, nil, nil, nil
	}
	if err != nil {
		return "", nil, nil, fmt.Errorf("inspect config %s: %w", path, err)
	}
	if info.Mode()&os.ModeSymlink != 0 {
		target, err := filepath.EvalSymlinks(path)
		if err != nil {
			return "", nil, nil, fmt.Errorf("resolve config symlink %s: %w", path, err)
		}
		return readConfigForUpdate(target)
	}
	if !info.Mode().IsRegular() {
		return "", nil, nil, fmt.Errorf("config path %s must be a regular file", path)
	}
	f, err := os.OpenFile(path, os.O_RDWR, 0)
	if err != nil {
		return "", nil, nil, fmt.Errorf("open config %s for writing: %w", path, err)
	}
	defer f.Close()
	opened, err := f.Stat()
	if err != nil {
		return "", nil, nil, fmt.Errorf("stat open config %s: %w", path, err)
	}
	if !os.SameFile(info, opened) {
		return "", nil, nil, fmt.Errorf("config %s changed while opening", path)
	}
	raw, err := io.ReadAll(f)
	if err != nil {
		return "", nil, nil, fmt.Errorf("read config %s: %w", path, err)
	}
	return path, raw, info, nil
}

func existingStringMap(raw any) map[string]string {
	out := map[string]string{}
	if typed, ok := raw.(map[string]any); ok {
		for k, v := range typed {
			out[k] = fmt.Sprintf("%v", v)
		}
	}
	return out
}

func stageConfig(dir string, contents []byte) (string, error) {
	tmp, err := os.CreateTemp(dir, ".config-*.yaml")
	if err != nil {
		return "", fmt.Errorf("create temp config: %w", err)
	}
	path := tmp.Name()
	ok := false
	defer func() {
		if !ok {
			_ = tmp.Close()
			_ = os.Remove(path)
		}
	}()
	if _, err := tmp.Write(contents); err != nil {
		return "", err
	}
	if err := tmp.Sync(); err != nil {
		return "", err
	}
	if err := tmp.Close(); err != nil {
		return "", err
	}
	ok = true
	return path, nil
}
