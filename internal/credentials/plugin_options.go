package credentials

import (
	"errors"
	"os"
	"path/filepath"
	"regexp"
	"strings"
)

var pluginOptionKey = regexp.MustCompile(`^plugin:agentd-(driver|workspace|hook)-[a-z0-9][a-z0-9_-]{0,127}(\.exe)?:[a-z][a-z0-9_]{0,127}$`)

// Plugin options use the profile's private file backend so offline inspection
// can validate credentials without invoking an OS keyring subprocess.
func (s *Store) pluginOptionPath(key string) string {
	parts := strings.Split(key, ":")
	return filepath.Join(s.fallbackDir, "plugin", parts[1], parts[2]+".secret")
}

func (s *Store) getPluginOption(key string) (string, error) {
	value, err := os.ReadFile(s.pluginOptionPath(key))
	if errors.Is(err, os.ErrNotExist) {
		return "", ErrNotFound
	}
	return string(value), err
}

func (s *Store) setPluginOption(key, value string) error {
	path := s.pluginOptionPath(key)
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return err
	}
	f, err := os.CreateTemp(dir, ".secret-*")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	defer f.Close()
	if _, err := f.WriteString(value); err != nil {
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
