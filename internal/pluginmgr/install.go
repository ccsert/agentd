package pluginmgr

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path"
	"path/filepath"
	"strings"
	"time"

	"agentd.dev/agentd/internal/config"
)

type installPackage struct {
	file     string
	name     string
	manifest PackageManifest
}

func Install(cfg config.Config, req InstallRequest) (InstallResult, error) {
	scratch := cfg.ScratchDir
	if scratch == "" && cfg.DataDir != "" {
		scratch = cfg.EffectiveScratchDir()
	}
	staging, err := newStagingDir(scratch, "agentd-plugin-*")
	if err != nil {
		return InstallResult{}, err
	}
	defer os.RemoveAll(staging)
	pkg, err := stagePackage(req, staging)
	if err != nil {
		return InstallResult{}, err
	}
	binary := filepath.Join(staging, "binary")
	digest, err := snapshotBinary(pkg.file, binary)
	if err != nil {
		return InstallResult{}, err
	}
	for _, expected := range []string{req.SHA256, pkg.manifest.Spec.SHA256} {
		if expected != "" && !strings.EqualFold(expected, digest) {
			return InstallResult{}, errors.New("plugin SHA-256 mismatch")
		}
	}
	source, err := filepath.Abs(req.Path)
	if err != nil {
		return InstallResult{}, err
	}
	version := pkg.manifest.Metadata.Version
	if version == "" {
		version = "local"
	}
	return withInstallation(cfg, pkg.name, func(reg Registry, state ProfileState) (InstallResult, error) {
		name := pkg.name
		previous, err := archiveActive(cfg, name, reg.Plugins[name], staging)
		if err != nil {
			return InstallResult{}, err
		}
		record := VersionRecord{
			Version: version, Platform: hostPlatform(), SHA256: digest, InstalledAt: time.Now().UTC(),
			Source: source, OptionSchemas: pkg.manifest.schemas(),
		}
		record.StorePath, err = storeBinary(cfg, name, record, binary)
		if err != nil {
			return InstallResult{}, err
		}
		next := InstalledPlugin{Name: name, Kind: PluginKindFromName(name), VersionRecord: record, Previous: previous}
		if previous != nil && previous.StorePath == record.StorePath {
			next.Previous = reg.Plugins[name].Previous
		}
		if err := activateInstall(cfg, reg, state, next, previous, binary, req.Enable); err != nil {
			return InstallResult{}, err
		}
		return installResult(next, req.Enable), nil
	})
}

func newStagingDir(scratchDir, pattern string) (string, error) {
	var root string
	if scratchDir != "" {
		root = filepath.Join(scratchDir, "staging")
		if err := os.MkdirAll(root, 0700); err != nil {
			return "", fmt.Errorf("create plugin staging root: %w", err)
		}
	}
	return os.MkdirTemp(root, pattern)
}

func stagePackage(req InstallRequest, staging string) (installPackage, error) {
	var pkg installPackage
	f, err := openRegular(req.Path)
	if err != nil {
		return pkg, err
	}
	defer f.Close()
	if req.ManifestPath != "" {
		pkg.manifest, err = readPackageManifest(req.ManifestPath)
		if err != nil {
			return pkg, err
		}
	}
	pkg.file, pkg.name = req.Path, filepath.Base(req.Path)
	if format := archiveFormat(req.Path); format != "" {
		entries, err := scanArchive(f, format, staging)
		if err != nil {
			return pkg, err
		}
		var manifestDir string
		if req.ManifestPath == "" {
			for _, entry := range entries {
				if path.Base(entry.name) != packageManifestName {
					continue
				}
				if manifestDir != "" {
					return pkg, errors.New("multiple plugin package manifests")
				}
				pkg.manifest, err = readPackageManifest(entry.file)
				if err != nil {
					return pkg, err
				}
				manifestDir = path.Dir(entry.name)
			}
		}
		binary, err := selectArchiveBinary(entries, pkg.manifest, manifestDir)
		if err != nil {
			return pkg, err
		}
		pkg.file, pkg.name = binary.file, path.Base(binary.name)
	} else if binary := pkg.manifest.Spec.Binary; binary != "" {
		if safe, err := archivePath(binary); err != nil || path.Base(safe) != pkg.name {
			return pkg, errors.New("manifest spec.binary does not match local binary")
		}
	}
	if pkg.manifest.Metadata.Name != "" {
		pkg.name = pkg.manifest.Metadata.Name
	}
	return pkg, validateName(pkg.name)
}

func Rollback(cfg config.Config, name string) (InstallResult, error) {
	return withInstallation(cfg, name, func(reg Registry, state ProfileState) (InstallResult, error) {
		current, exists := reg.Plugins[name]
		if !exists || current.Previous == nil {
			return InstallResult{}, errors.New("plugin has no previous installation")
		}
		scratch := cfg.ScratchDir
		if scratch == "" && cfg.DataDir != "" {
			scratch = cfg.EffectiveScratchDir()
		}
		staging, err := newStagingDir(scratch, "agentd-plugin-rollback-*")
		if err != nil {
			return InstallResult{}, err
		}
		defer os.RemoveAll(staging)
		prior := *current.Previous
		p, err := storePath(cfg, name, prior)
		if err != nil {
			return InstallResult{}, err
		}
		binary := filepath.Join(staging, "binary")
		digest, err := snapshotBinary(p, binary)
		if err != nil {
			return InstallResult{}, fmt.Errorf("read plugin rollback backup: %w", err)
		}
		if digest != prior.SHA256 {
			return InstallResult{}, errors.New("plugin rollback SHA-256 mismatch")
		}
		active, err := archiveActive(cfg, name, current, staging)
		if err != nil {
			return InstallResult{}, err
		}
		next := InstalledPlugin{Name: name, Kind: PluginKindFromName(name), VersionRecord: prior, Previous: active}
		if active != nil && active.StorePath == prior.StorePath {
			next.Previous = &current.VersionRecord
		}
		enabled := IsEnabled(state, name)
		if err := activateInstall(cfg, reg, state, next, active, binary, enabled); err != nil {
			return InstallResult{}, err
		}
		return installResult(next, enabled), nil
	})
}

func Remove(cfg config.Config, name string, purge bool) error {
	_, err := withInstallation(cfg, name, func(reg Registry, state ProfileState) (InstallResult, error) {
		target := filepath.Join(cfg.PluginsDir, name)
		if info, err := os.Lstat(target); err == nil && info.IsDir() {
			return InstallResult{}, errors.New("plugin target is a directory")
		}
		if err := os.Remove(target); err != nil && !errors.Is(err, os.ErrNotExist) {
			return InstallResult{}, err
		}
		delete(reg.Plugins, name)
		delete(state.Enabled, name)
		delete(state.LastLoaded, name)
		err := errors.Join(writeJSON(registryPath(cfg), 0o644, reg), writeJSON(statePath(cfg), 0o600, state))
		if err == nil && purge {
			dir := filepath.Join(cfg.PluginsDir, ".store")
			if info, statErr := os.Lstat(dir); statErr == nil && !info.IsDir() {
				return InstallResult{}, errors.New("plugin store is not a directory")
			} else if statErr != nil && !errors.Is(statErr, os.ErrNotExist) {
				return InstallResult{}, statErr
			}
			err = os.RemoveAll(filepath.Join(dir, name))
		}
		return InstallResult{}, err
	})
	return err
}

func withInstallation(cfg config.Config, name string, action func(Registry, ProfileState) (InstallResult, error)) (InstallResult, error) {
	if err := validateName(name); err != nil {
		return InstallResult{}, err
	}
	unlockRegistry, err := lockDirectory(cfg.PluginsDir, "plugin-registry")
	if err != nil {
		return InstallResult{}, err
	}
	defer unlockRegistry()
	unlockState, err := lockDirectory(cfg.DataDir, "plugins-state")
	if err != nil {
		return InstallResult{}, err
	}
	defer unlockState()
	reg, err := LoadRegistry(cfg)
	if err != nil {
		return InstallResult{}, err
	}
	state, err := LoadState(cfg)
	if err != nil {
		return InstallResult{}, err
	}
	return action(reg, state)
}

func activateInstall(cfg config.Config, reg Registry, state ProfileState, next InstalledPlugin, active *VersionRecord, binary string, enabled bool) error {
	name := next.Name
	target := filepath.Join(cfg.PluginsDir, name)
	oldEnabled, hadEntry := state.Enabled[name]
	setEnabled := func(value bool) error {
		state.Enabled[name] = value
		return writeJSON(statePath(cfg), 0o600, state)
	}
	restoreState := func() error {
		if hadEntry {
			state.Enabled[name] = oldEnabled
		} else {
			delete(state.Enabled, name)
		}
		return writeJSON(statePath(cfg), 0o600, state)
	}
	if !enabled {
		// A package installed without explicit consent is disabled before any
		// active file can become visible to a concurrently starting daemon.
		if err := setEnabled(false); err != nil {
			return err
		}
	}
	if err := copyBinary(target, binary); err != nil {
		if !enabled {
			return errors.Join(err, restoreState())
		}
		return err
	}
	old, installed := reg.Plugins[name]
	reg.Plugins[name] = next
	err := writeJSON(registryPath(cfg), 0o644, reg)
	if err == nil && enabled {
		err = setEnabled(true)
	}
	if err == nil {
		return nil
	}
	var restoreBinary error
	if active != nil {
		restoreBinary = copyBinary(target, active.StorePath)
	} else {
		restoreBinary = os.Remove(target)
	}
	if restoreBinary != nil {
		return errors.Join(err, restoreBinary, setEnabled(false))
	}
	if installed {
		reg.Plugins[name] = old
	} else {
		delete(reg.Plugins, name)
	}
	return errors.Join(err, writeJSON(registryPath(cfg), 0o644, reg), restoreState())
}

func installResult(entry InstalledPlugin, enabled bool) InstallResult {
	out := InstallResult{
		Name: entry.Name, Kind: entry.Kind, SHA256: entry.SHA256, Enabled: enabled, Version: entry.Version,
		AllowlistSnippet: fmt.Sprintf("plugin_sha256_allowlist:\n  %s: %q", entry.Name, entry.SHA256),
	}
	if entry.Previous != nil {
		out.PreviousVersion = entry.Previous.Version
	}
	return out
}

func archiveActive(cfg config.Config, name string, installed InstalledPlugin, staging string) (*VersionRecord, error) {
	old := filepath.Join(staging, "active")
	digest, err := snapshotBinary(filepath.Join(cfg.PluginsDir, name), old)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	record := installed.VersionRecord
	if record.SHA256 != digest {
		record = VersionRecord{Version: "unmanaged", SHA256: digest, Platform: hostPlatform(), InstalledAt: time.Now().UTC(), Source: "manual"}
	}
	record.StorePath, err = storeBinary(cfg, name, record, old)
	return &record, err
}

func storeBinary(cfg config.Config, name string, record VersionRecord, binary string) (string, error) {
	filename, err := storePath(cfg, name, record)
	if err != nil {
		return "", err
	}
	sum, err := hashBinary(filename)
	if err == nil {
		if sum != record.SHA256 {
			return "", errors.New("stored plugin SHA-256 mismatch")
		}
		return filename, nil
	}
	if !errors.Is(err, os.ErrNotExist) {
		return "", err
	}
	if err := os.MkdirAll(filepath.Dir(filename), 0o700); err != nil {
		return "", err
	}
	return filename, copyBinary(filename, binary)
}

func storePath(cfg config.Config, name string, record VersionRecord) (string, error) {
	raw, err := hex.DecodeString(record.SHA256)
	if err != nil || len(raw) != sha256.Size || !validVersion(record.Version) {
		return "", errors.New("invalid plugin version record")
	}
	root, err := filepath.Abs(cfg.PluginsDir)
	if err != nil {
		return "", err
	}
	for _, segment := range []string{".store", name, record.Version + "-" + record.SHA256[:12]} {
		root = filepath.Join(root, segment)
		info, err := os.Lstat(root)
		if err != nil && !errors.Is(err, os.ErrNotExist) {
			return "", err
		}
		if err == nil && !info.IsDir() {
			return "", errors.New("plugin store path must be a directory")
		}
	}
	filename := filepath.Join(root, name)
	if record.StorePath != "" && record.StorePath != filename {
		return "", errors.New("backup path does not match plugin version record")
	}
	return filename, nil
}

func hashBinary(source string) (string, error) {
	return readBinary(source, io.Discard)
}

func snapshotBinary(source, dest string) (string, error) {
	f, err := os.OpenFile(dest, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return "", err
	}
	digest, readErr := readBinary(source, f)
	return digest, errors.Join(readErr, f.Close())
}

func readBinary(source string, dest io.Writer) (string, error) {
	src, err := openRegular(source)
	if err != nil {
		return "", err
	}
	defer src.Close()
	h := sha256.New()
	n, err := io.Copy(io.MultiWriter(dest, h), io.LimitReader(src, maxPluginBytes+1))
	if err != nil {
		return "", err
	}
	if n == 0 || n > maxPluginBytes {
		return "", errors.New("plugin binary is empty or exceeds size limit")
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}

func copyBinary(target, binary string) error {
	f, err := openRegular(binary)
	if err != nil {
		return err
	}
	defer f.Close()
	return atomicWrite(target, 0o755, f)
}
