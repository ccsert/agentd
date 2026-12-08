package credentials

import (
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
	return readPrivateCredential(s.pluginOptionPath(key))
}

func (s *Store) setPluginOption(key, value string) error {
	return writePrivateCredential(s.pluginOptionPath(key), value)
}
