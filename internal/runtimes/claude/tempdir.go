package claude

import (
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
)

// prepareTempDir returns only the directory owned by this process, if any.
func prepareTempDir(cmd *exec.Cmd, scratch string) (string, error) {
	env := cmd.Environ()
	path := childEnvValue(env, "TMPDIR")
	if runtime.GOOS == "windows" && path == "" {
		path = childEnvValue(env, "TEMP")
		if path == "" {
			path = childEnvValue(env, "TMP")
		}
	}
	var owned string
	if !writableTempPath(path) {
		if scratch == "" {
			scratch = os.TempDir()
		} else {
			scratch = filepath.Join(scratch, "runtime-cfg")
		}
		root, err := filepath.Abs(scratch)
		if err != nil {
			return "", fmt.Errorf("resolve Claude temporary directory root: %w", err)
		}
		if err := os.MkdirAll(root, 0o700); err != nil {
			return "", fmt.Errorf("create Claude temporary directory root: %w", err)
		}
		owned, err = os.MkdirTemp(root, "claude-tmp-")
		if err != nil {
			return "", fmt.Errorf("create Claude temporary directory: %w", err)
		}
		path = owned
	}
	cmd.Env = append(env, "TMPDIR="+path)
	if runtime.GOOS == "windows" {
		cmd.Env = append(cmd.Env, "TEMP="+path, "TMP="+path)
	}
	return owned, nil
}

func childEnvValue(env []string, key string) string {
	for i := len(env) - 1; i >= 0; i-- {
		name, value, _ := strings.Cut(env[i], "=")
		if name == key || (runtime.GOOS == "windows" && strings.EqualFold(name, key)) {
			return value
		}
	}
	return ""
}

func writableTempPath(path string) bool {
	if !filepath.IsAbs(path) {
		return false
	}
	f, err := os.CreateTemp(path, ".agentd-write-")
	if err != nil {
		return false
	}
	closeErr, removeErr := f.Close(), os.Remove(f.Name())
	return closeErr == nil && removeErr == nil
}
