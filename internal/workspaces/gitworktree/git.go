package gitworktree

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
)

type worktreeMeta struct {
	BaseSHA   string `json:"base_sha"`
	ShadowGit bool   `json:"shadow_git"`
}

func gitEnv(extra []string) []string {
	env := make([]string, 0)
	for _, item := range os.Environ() {
		key, _, _ := strings.Cut(item, "=")
		switch strings.ToUpper(key) {
		case "GIT_DIR", "GIT_COMMON_DIR", "GIT_WORK_TREE", "GIT_INDEX_FILE", "GIT_OBJECT_DIRECTORY", "GIT_ALTERNATE_OBJECT_DIRECTORIES", "GIT_NAMESPACE", "GIT_PREFIX", "GIT_CEILING_DIRECTORIES", "GIT_CONFIG_COUNT", "GIT_CONFIG_PARAMETERS":
			continue
		}
		env = append(env, item)
	}
	return append(append(env, "GIT_TERMINAL_PROMPT=0", "GIT_NO_LAZY_FETCH=1", "GIT_OPTIONAL_LOCKS=0"), extra...)
}

func gitOutput(ctx context.Context, dir string, args ...string) ([]byte, error) {
	var out bytes.Buffer
	err := executeGit(ctx, dir, nil, nil, &out, args...)
	return out.Bytes(), err
}

func gitText(ctx context.Context, dir string, args ...string) (string, error) {
	out, err := gitOutput(ctx, dir, args...)
	return strings.TrimSuffix(string(out), "\n"), err
}

func runGit(ctx context.Context, dir string, args ...string) error {
	return executeGit(ctx, dir, nil, nil, nil, args...)
}

func gitDir(ctx context.Context, dir string) (string, error) {
	return revParse(ctx, dir, "--absolute-git-dir")
}

func commonDir(ctx context.Context, dir string) (string, error) {
	path, err := revParse(ctx, dir, "--path-format=absolute", "--git-common-dir")
	if err != nil {
		return "", err
	}
	return canonicalDir(path)
}

func resolveCommit(ctx context.Context, dir, ref string) (string, error) {
	return revParse(ctx, dir, "--verify", "--end-of-options", ref+"^{commit}")
}

func canonicalDir(path string) (string, error) {
	abs, err := filepath.Abs(path)
	if err != nil {
		return "", err
	}
	abs, err = filepath.EvalSymlinks(abs)
	if err != nil {
		return "", err
	}
	info, err := os.Stat(abs)
	if err != nil {
		return "", err
	}
	if !info.IsDir() {
		return "", fmt.Errorf("%q is not a directory", path)
	}
	return abs, nil
}

func readJSON(path string, value any) error {
	data, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	return json.Unmarshal(data, value)
}

func writeJSON(path string, value any) error {
	f, err := os.CreateTemp(filepath.Dir(path), ".agentd-meta-")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	if err := json.NewEncoder(f).Encode(value); err != nil {
		f.Close()
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	return os.Rename(f.Name(), path)
}

func nulFields(out []byte) []string {
	return strings.Split(strings.TrimSuffix(string(out), "\x00"), "\x00")
}
