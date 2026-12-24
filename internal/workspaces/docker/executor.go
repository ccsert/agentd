package docker

import (
	"context"
	"errors"
	"fmt"
	"io"
	"maps"
	"os"
	"os/exec"
	"path"
	"slices"
	"strings"
	"sync"
	"time"

	"agentd.dev/agentd/internal/procgroup"
	"agentd.dev/agentd/internal/spi"
	agentdv1 "agentd.dev/agentd/sdk/go/agentd/v1"
)

const (
	containerStagingRoot    = "/run/agentd"
	containerConfigDir      = "/run/agentd/cfg"
	containerSkillsDir      = "/run/agentd/skills"
	containerSessionDir     = "/run/agentd/session"
	containerTmpDir         = "/run/agentd/tmp"
	containerCABundleTarget = "/run/agentd/certs/ca-bundle.crt"
)

type containerExecutor struct {
	provider    *Provider
	containerID string
	workdir     string
	user        string
	staging     spi.SandboxStagingPaths
}

func (e *containerExecutor) Workdir() string { return e.workdir }

func (e *containerExecutor) ResolveStaging(kind spi.SandboxStagingKind) (string, string, error) {
	switch kind {
	case spi.SandboxStagingConfig:
		if e.staging.ConfigDir == "" {
			return "", "", errors.New("sandbox config staging directory is unavailable")
		}
		return e.staging.ConfigDir, containerConfigDir, nil
	case spi.SandboxStagingSkills:
		if e.staging.SkillsDir == "" {
			return "", "", errors.New("sandbox skills staging directory is unavailable")
		}
		return e.staging.SkillsDir, containerSkillsDir, nil
	case spi.SandboxStagingSession:
		if e.staging.SessionDir == "" {
			return "", "", errors.New("sandbox session staging directory is unavailable")
		}
		return e.staging.SessionDir, containerSessionDir, nil
	case spi.SandboxStagingTmp:
		if e.staging.TmpDir == "" {
			return "", "", errors.New("sandbox tmp staging directory is unavailable")
		}
		return e.staging.TmpDir, containerTmpDir, nil
	default:
		return "", "", fmt.Errorf("unknown sandbox staging kind %q", kind)
	}
}

func (e *containerExecutor) StartProcess(ctx context.Context, spec spi.SandboxProcessSpec) (spi.ManagedProcess, error) {
	bin := strings.TrimSpace(spec.Binary)
	if bin == "" || hasControl(bin) {
		return nil, errors.New("sandbox process binary is required")
	}
	dir := strings.TrimSpace(spec.Dir)
	if dir == "" {
		dir = e.workdir
	}
	if err := validateContainerPath(dir, "sandbox process dir"); err != nil {
		return nil, err
	}
	dir = path.Clean(dir)

	args := make([]string, 0, len(e.provider.dockerPrefixArgs)+16+len(spec.Env)*2+len(spec.Args))
	if len(e.provider.dockerPrefixArgs) != 0 {
		args = append(args, e.provider.dockerPrefixArgs...)
	}
	args = append(args, "exec", "-i")
	if e.user != "" {
		args = append(args, "-u", e.user)
	}
	args = append(args, "-w", dir)

	// Pass per-process environment values through the Docker CLI process
	// environment (using `-e KEY`) so secrets never appear in host argv.
	// Use a clean key-deduped environment map built on top of host env.
	envOverlay := make(map[string]string, len(spec.Env)+2)
	for k, v := range spec.Env {
		if strings.TrimSpace(k) == "" || strings.Contains(k, "=") || hasControl(k) || strings.ContainsRune(v, 0) {
			return nil, fmt.Errorf("invalid sandbox process env key %q", k)
		}
		if isDockerCLIControlEnv(k) {
			return nil, fmt.Errorf("sandbox process env cannot override Docker CLI setting %q", k)
		}
		envOverlay[k] = v
	}
	if e.staging.TmpDir != "" {
		if _, ok := envOverlay["TMPDIR"]; !ok {
			envOverlay["TMPDIR"] = containerTmpDir
		}
	}
	processEnv := mergeProcessEnv(os.Environ(), envOverlay)
	for _, key := range slices.Sorted(maps.Keys(envOverlay)) {
		args = append(args, "-e", key)
	}
	args = append(args, e.containerID, bin)
	args = append(args, spec.Args...)

	cmd := exec.CommandContext(context.WithoutCancel(ctx), e.provider.dockerBin, args...)
	cmd.Env = processEnv
	procgroup.Configure(cmd)

	childIn, stdin, err := os.Pipe()
	if err != nil {
		return nil, fmt.Errorf("open sandbox stdin pipe: %w", err)
	}
	defer childIn.Close()
	stdout, childOut, err := os.Pipe()
	if err != nil {
		_ = stdin.Close()
		return nil, fmt.Errorf("open sandbox stdout pipe: %w", err)
	}
	defer childOut.Close()
	stderr, childErr, err := os.Pipe()
	if err != nil {
		_ = stdin.Close()
		_ = stdout.Close()
		return nil, fmt.Errorf("open sandbox stderr pipe: %w", err)
	}
	defer childErr.Close()

	cmd.Stdin, cmd.Stdout, cmd.Stderr = childIn, childOut, childErr
	if err := cmd.Start(); err != nil {
		_ = stdin.Close()
		_ = stdout.Close()
		_ = stderr.Close()
		return nil, fmt.Errorf("start docker exec: %w", err)
	}
	if err := procgroup.Assign(cmd); err != nil {
		_ = stdin.Close()
		_ = stdout.Close()
		_ = stderr.Close()
		procgroup.Terminate(cmd, 0)
		_ = cmd.Wait()
		return nil, fmt.Errorf("isolate docker exec process tree: %w", err)
	}
	return &execProcess{
		cmd:    cmd,
		stdin:  stdin,
		stdout: stdout,
		stderr: stderr,
		exited: make(chan struct{}),
	}, nil
}

func isDockerCLIControlEnv(key string) bool {
	upper := strings.ToUpper(key)
	return strings.HasPrefix(upper, "DOCKER_") || strings.HasPrefix(upper, "COMPOSE_") ||
		strings.HasPrefix(upper, "LD_") || strings.HasPrefix(upper, "DYLD_") ||
		upper == "GODEBUG" || upper == "GLIBC_TUNABLES"
}

func mergeProcessEnv(base []string, overlay map[string]string) []string {
	out := make([]string, 0, len(base)+len(overlay))
	for _, entry := range base {
		key, _, ok := strings.Cut(entry, "=")
		if ok {
			if _, overridden := overlay[key]; overridden {
				continue
			}
		}
		out = append(out, entry)
	}
	for _, key := range slices.Sorted(maps.Keys(overlay)) {
		out = append(out, key+"="+overlay[key])
	}
	return out
}

type execProcess struct {
	cmd      *exec.Cmd
	stdin    *os.File
	stdout   *os.File
	stderr   *os.File
	waitOnce sync.Once
	waitErr  error
	exited   chan struct{}
}

func (p *execProcess) Stdin() io.WriteCloser { return p.stdin }
func (p *execProcess) Stdout() io.ReadCloser { return p.stdout }
func (p *execProcess) Stderr() io.ReadCloser { return p.stderr }

func (p *execProcess) Wait() error {
	p.waitOnce.Do(func() {
		p.waitErr = p.cmd.Wait()
		close(p.exited)
	})
	return p.waitErr
}

func (p *execProcess) Terminate(grace time.Duration) agentdv1.CleanupState {
	_ = p.stdin.Close()
	state := procgroup.Terminate(p.cmd, grace)
	if state != agentdv1.CleanupState_CLEANUP_STATE_CONFIRMED {
		timer := time.NewTimer(max(grace, 150*time.Millisecond))
		select {
		case <-p.exited:
		case <-timer.C:
		}
		timer.Stop()
		state = procgroup.ConfirmAfterWait(p.cmd, state)
	}
	return state
}
