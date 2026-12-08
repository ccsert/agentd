package acp

import (
	"runtime"
	"strings"
)

func (d *Driver) filterEnvironment(base []string) []string {
	if len(d.spec.EnvAllowlist) == 0 {
		return base
	}
	keys := make(map[string]bool, len(d.spec.EnvAllowlist))
	for _, key := range d.spec.EnvAllowlist {
		keys[envKey(key)] = true
	}
	env := make([]string, 0, len(base))
	for _, entry := range base {
		key, _, ok := strings.Cut(entry, "=")
		if !ok || key == "" {
			continue
		}
		key = envKey(key)
		if baseEnvironmentKey(key) || keys[key] {
			env = append(env, entry)
		}
	}
	return env
}

func envKey(key string) string {
	if runtime.GOOS == "windows" {
		return strings.ToUpper(key)
	}
	return key
}

func baseEnvironmentKey(key string) bool {
	switch key {
	case "PATH", "HOME", "TMPDIR", "USER", "LANG", "TERM":
		return true
	case "SYSTEMROOT", "COMSPEC":
		return runtime.GOOS == "windows"
	default:
		return strings.HasPrefix(key, "LC_") || strings.HasPrefix(key, "XDG_")
	}
}
