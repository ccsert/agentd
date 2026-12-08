package gitworktree

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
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
		case "GIT_CONFIG", "GIT_CONFIG_SYSTEM", "GIT_CONFIG_GLOBAL", "GIT_CONFIG_NOSYSTEM", "GIT_ATTR_NOSYSTEM", "GIT_ALLOW_PROTOCOL", "GIT_PROTOCOL_FROM_USER", "GIT_TEMPLATE_DIR", "GIT_DIR", "GIT_COMMON_DIR", "GIT_WORK_TREE", "GIT_INDEX_FILE", "GIT_OBJECT_DIRECTORY", "GIT_ALTERNATE_OBJECT_DIRECTORIES", "GIT_NAMESPACE", "GIT_PREFIX", "GIT_CEILING_DIRECTORIES", "GIT_CONFIG_COUNT", "GIT_CONFIG_PARAMETERS":
			continue
		}
		env = append(env, item)
	}
	return append(append(env, "GIT_ALLOW_PROTOCOL=https:ssh:file", "GIT_CONFIG_NOSYSTEM=1", "GIT_CONFIG_GLOBAL="+os.DevNull, "GIT_ATTR_NOSYSTEM=1", "GIT_TERMINAL_PROMPT=0", "GIT_NO_LAZY_FETCH=1", "GIT_OPTIONAL_LOCKS=0"), extra...)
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
	if err := f.Sync(); err != nil {
		f.Close()
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	if err := os.Rename(f.Name(), path); err != nil {
		return err
	}
	return syncDir(filepath.Dir(path))
}

func nulFields(out []byte) []string {
	return strings.Split(strings.TrimSuffix(string(out), "\x00"), "\x00")
}

// Git still reads repository and worktree config with global/system config disabled.
// Neutralize named execution drivers as well as the built-in hook and monitor paths.
func safeGitArgs(ctx context.Context, dir string) ([]string, error) {
	args := []string{
		"-c", "core.hooksPath=" + os.DevNull, "-c", "core.fsmonitor=false", "-c", "diff.external=",
		"-c", "merge.default=", "-c", "core.attributesFile=" + os.DevNull, "-c", "submodule.recurse=false",
		"-c", "fetch.recurseSubmodules=false", "-c", "core.sshCommand=ssh", "-c", "credential.helper=", "-c", "core.askPass=" + os.DevNull, "-c", "core.gitProxy=",
		"-c", "maintenance.auto=false", "-c", "gc.auto=0", "-c", "core.fsync=committed,reference",
		"-c", "protocol.allow=never", "-c", "protocol.https.allow=always", "-c", "protocol.ssh.allow=always", "-c", "protocol.file.allow=always",
	}
	if dir == "" {
		return args, nil
	}
	cmd := exec.CommandContext(ctx, "git", "config", "--includes", "--null", "--name-only", "--list")
	cmd.Dir, cmd.Env = dir, gitEnv(nil)
	out, err := cmd.Output()
	if err != nil {
		return nil, fmt.Errorf("read Git configuration: %w", err)
	}
	for _, key := range nulFields(out) {
		section, _, _ := strings.Cut(key, ".")
		switch section {
		case "filter":
			if strings.Count(key, ".") < 2 {
				continue
			}
			group := key[:strings.LastIndex(key, ".")]
			args = append(args, "-c", group+".process=", "-c", group+".clean=", "-c", group+".smudge=", "-c", group+".required=false")
		case "merge":
			if strings.HasSuffix(key, ".driver") {
				args = append(args, "-c", key+"=false")
			}
		case "diff":
			if strings.HasSuffix(key, ".command") || strings.HasSuffix(key, ".textconv") {
				args = append(args, "-c", key+"=")
			}
		case "protocol":
			if key != "protocol.allow" && key != "protocol.https.allow" && key != "protocol.ssh.allow" && key != "protocol.file.allow" && strings.HasSuffix(key, ".allow") {
				args = append(args, "-c", key+"=never")
			}
		}
	}
	return args, nil
}
