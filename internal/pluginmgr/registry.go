package pluginmgr

import (
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"strings"

	"agentd.dev/agentd/internal/config"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
)

var pluginName = regexp.MustCompile(`^agentd-(driver|workspace|hook)-[a-z0-9][a-z0-9_-]{0,127}(\.exe)?$`)

func PluginKindFromName(name string) pb.PluginKind {
	match := pluginName.FindStringSubmatch(name)
	if match != nil {
		switch match[1] {
		case "driver":
			return pb.PluginKind_PLUGIN_KIND_DRIVER
		case "workspace":
			return pb.PluginKind_PLUGIN_KIND_WORKSPACE
		case "hook":
			return pb.PluginKind_PLUGIN_KIND_HOOK
		}
	}
	return pb.PluginKind_PLUGIN_KIND_UNSPECIFIED
}

func LoadRegistry(cfg config.Config) (Registry, error) {
	registry := Registry{Plugins: make(map[string]InstalledPlugin)}
	if err := readJSON(registryPath(cfg), &registry); err != nil {
		return Registry{}, err
	}
	if registry.Plugins == nil {
		registry.Plugins = make(map[string]InstalledPlugin)
	}
	return registry, nil
}

func registryPath(cfg config.Config) string {
	if cfg.PluginsDir == "" {
		return ""
	}
	return filepath.Join(cfg.PluginsDir, "registry.json")
}

func readJSON(path string, target any) error {
	if path == "" {
		return nil
	}
	f, err := openRegular(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	defer f.Close()
	raw, err := io.ReadAll(io.LimitReader(f, (16<<20)+1))
	if err != nil {
		return err
	}
	if len(raw) > 16<<20 {
		return errors.New("plugin metadata exceeds size limit")
	}
	return json.Unmarshal(raw, target)
}

func writeJSON(path string, mode os.FileMode, value any) error {
	data, err := json.MarshalIndent(value, "", "  ")
	if err != nil {
		return err
	}
	return atomicWrite(path, mode, strings.NewReader(string(data)+"\n"))
}

func atomicWrite(path string, mode os.FileMode, data io.Reader) error {
	f, err := os.CreateTemp(filepath.Dir(path), ".agentd-*")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	defer f.Close()
	if _, err := io.Copy(f, data); err != nil {
		return err
	}
	if err := f.Chmod(mode); err != nil {
		return err
	}
	if err := f.Sync(); err != nil {
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	return os.Rename(f.Name(), path)
}

func openRegular(path string) (*os.File, error) {
	before, err := os.Lstat(path)
	if err != nil {
		return nil, err
	}
	if !before.Mode().IsRegular() {
		return nil, errors.New("expected a regular file")
	}
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	after, err := f.Stat()
	if err != nil || !after.Mode().IsRegular() || !os.SameFile(before, after) {
		f.Close()
		return nil, errors.New("file changed while opening")
	}
	return f, nil
}

func lockDirectory(dir, name string) (func(), error) {
	if dir == "" {
		return nil, errors.New("plugin directory is not configured")
	}
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, err
	}
	f, err := os.OpenFile(filepath.Join(dir, "."+name+".lock"), os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return nil, err
	}
	if err := lockFile(f); err != nil {
		f.Close()
		return nil, err
	}
	// The OS releases the lock on close, including after a process crash.
	return func() { _ = f.Close() }, nil
}
