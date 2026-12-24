package docker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"os"
	"os/exec"
	"regexp"
	"slices"
	"strings"
	"time"

	"agentd.dev/agentd/internal/spi"
)

type containerState struct {
	id, workspace string
	running       bool
}

var containerID = regexp.MustCompile(`^[0-9a-f]{64}$`)

func (p *Provider) buildMounts(hostWorkdir string, cfg containerSpec, staging spi.SandboxStagingPaths, hasStaging bool) ([]string, string, error) {
	mainMount, err := bindMountWithOptions(hostWorkdir, cfg.workdir, false)
	if err != nil {
		return nil, "", err
	}
	mounts := []string{mainMount}
	if hasStaging {
		for _, pair := range []struct {
			host   string
			target string
			ro     bool
		}{
			{staging.ConfigDir, containerConfigDir, false},
			{staging.SkillsDir, containerSkillsDir, staging.SkillsReadOnly},
			{staging.SessionDir, containerSessionDir, false},
			{staging.TmpDir, containerTmpDir, false},
		} {
			if pair.host == "" {
				continue
			}
			m, err := bindMountWithOptions(pair.host, pair.target, pair.ro)
			if err != nil {
				return nil, "", err
			}
			mounts = append(mounts, m)
		}
	}
	if p.caBundlePath != "" {
		m, err := bindMountWithOptions(p.caBundlePath, containerCABundleTarget, true)
		if err != nil {
			return nil, "", err
		}
		mounts = append(mounts, m)
	}
	for _, extra := range cfg.extraMounts {
		m, err := bindMountWithOptions(extra.hostPath, extra.containerPath, extra.readOnly)
		if err != nil {
			return nil, "", err
		}
		mounts = append(mounts, m)
	}
	return mounts, strings.Join(mounts, "\x00"), nil
}

func (p *Provider) cleanupFailedPrepare(ctx context.Context, name, sessionID, identity string) error {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	state, err := p.inspect(ctx, name, sessionID)
	if err != nil || state.id == "" || state.workspace != identity {
		return err
	}
	_, _, err = p.command(ctx, nil, "rm", "-f", state.id)
	return err
}

func (p *Provider) inspect(ctx context.Context, name, sessionID string) (containerState, error) {
	const format = "{{.Id}}|{{.State.Running}}|{{json .Config.Labels}}"
	var state containerState
	out, stderr, err := p.command(ctx, nil, "inspect", "--type", "container", "--format", format, name)
	if err != nil {
		var exitErr *exec.ExitError
		if errors.As(err, &exitErr) && containerAbsent(stderr, name) {
			return state, nil
		}
		return state, fmt.Errorf("inspect Docker container: %w", err)
	}
	fields := strings.SplitN(strings.TrimSpace(out), "|", 3)
	var labels map[string]string
	if len(fields) != 3 || !containerID.MatchString(fields[0]) || (fields[1] != "true" && fields[1] != "false") ||
		json.Unmarshal([]byte(fields[2]), &labels) != nil {
		return state, errors.New("invalid Docker inspect response")
	}
	if labels["agentd.managed"] != "true" || labels["agentd.session"] != sessionID || labels["agentd.owner"] != p.owner {
		return state, errors.New("Docker container is not owned by this session")
	}
	return containerState{id: fields[0], running: fields[1] == "true", workspace: labels["agentd.workspace"]}, nil
}

func containerAbsent(stderr, name string) bool {
	switch strings.TrimSpace(stderr) {
	case "Error: No such object: " + name, "Error: No such container: " + name,
		"Error response from daemon: No such container: " + name:
		return true
	default:
		return false
	}
}

func (p *Provider) create(ctx context.Context, name, sessionID, runID string, cfg containerSpec, mounts []string, identity string, env map[string]string, hasStaging bool) error {
	args := []string{
		"run", "-d", "--name", name,
		"--label", "agentd.managed=true",
		"--label", "agentd.role=sandbox",
		"--label", "agentd.session=" + sessionID,
		"--label", "agentd.owner=" + p.owner,
		"--label", "agentd.workspace=" + identity,
		"--network", cfg.network,
		"--user", cfg.user,
		"--cap-drop", "ALL",
		"--security-opt", "no-new-privileges:true",
		"--entrypoint", "",
		"--workdir", cfg.workdir,
	}
	if runID != "" {
		args = append(args, "--label", "agentd.run_id="+runID)
	}
	if cfg.ociRuntime != "" && cfg.ociRuntime != "runc" {
		args = append(args, "--runtime", cfg.ociRuntime)
	}
	if cfg.readOnlyRootfs {
		args = append(args, "--read-only", "--tmpfs", "/tmp:rw,nosuid,nodev,size=256m")
	}
	if cfg.memoryMB > 0 {
		args = append(args, "--memory", fmt.Sprintf("%dm", cfg.memoryMB))
	}
	if cfg.cpus > 0 {
		args = append(args, "--cpus", fmt.Sprintf("%.2f", cfg.cpus))
	}
	if cfg.pidsLimit > 0 {
		args = append(args, "--pids-limit", fmt.Sprintf("%d", cfg.pidsLimit))
	}
	if p.allowHostGateway {
		args = append(args, "--add-host", "host.docker.internal:host-gateway")
	}
	for _, mount := range mounts {
		args = append(args, "--mount", mount)
	}
	overlay := make(map[string]string, len(env)+len(p.proxyEnv)*2+6)
	for k, v := range p.proxyEnv {
		if v == "" {
			continue
		}
		overlay[k] = v
		upper, lower := strings.ToUpper(k), strings.ToLower(k)
		if _, ok := overlay[upper]; !ok {
			overlay[upper] = v
		}
		if _, ok := overlay[lower]; !ok {
			overlay[lower] = v
		}
	}
	if p.caBundlePath != "" {
		overlay["SSL_CERT_FILE"] = containerCABundleTarget
		overlay["NODE_EXTRA_CA_CERTS"] = containerCABundleTarget
		overlay["GIT_SSL_CAINFO"] = containerCABundleTarget
		overlay["CURL_CA_BUNDLE"] = containerCABundleTarget
		overlay["REQUESTS_CA_BUNDLE"] = containerCABundleTarget
	}
	if hasStaging {
		overlay["TMPDIR"] = containerTmpDir
	}
	for k, v := range env {
		overlay[k] = v
	}
	processEnv := mergeProcessEnv(os.Environ(), overlay)
	for _, key := range slices.Sorted(maps.Keys(overlay)) {
		args = append(args, "-e", key)
	}
	args = append(args, cfg.image, "sleep", "infinity")
	if _, _, err := p.command(ctx, processEnv, args...); err != nil {
		return fmt.Errorf("run Docker container: %w", err)
	}
	return nil
}
