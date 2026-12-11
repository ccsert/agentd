package credentials

import (
	"path/filepath"
	"regexp"
	"strings"
)

var pluginOptionKey = regexp.MustCompile(`^plugin:agentd-(driver|workspace|hook)-[a-z0-9][a-z0-9_-]{0,127}(\.exe)?:[a-z][a-z0-9_]{0,127}$`)

func (s *Store) pluginOptionPath(key string) string {
	parts := strings.Split(key, ":")
	return filepath.Join(s.fallbackDir, "plugin", parts[1], parts[2]+".secret")
}
