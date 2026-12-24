package cli

import (
	"fmt"
	"path/filepath"
	"strings"

	agentdv1 "agentd.dev/agentd/sdk/go/agentd/v1"
	"github.com/spf13/cobra"
	"google.golang.org/protobuf/proto"
)

type runSandboxOptions struct {
	sandboxScope          string
	sandboxRuntime        string
	sandboxLifecycle      string
	sandboxIdleTTL        int32
	extraMounts           []string
	sandboxMemoryMB       int64
	sandboxCPUs           float64
	sandboxPids           int32
	sandboxWritableRootfs bool
	forceNewContainer     bool
}

func (opts *runSandboxOptions) bindRunSandbox(cmd *cobra.Command) {
	f := cmd.Flags()
	f.StringVar(&opts.sandboxScope, "sandbox-scope", "", "opaque isolation scope ID for persistent container session storage")
	f.StringVar(&opts.sandboxRuntime, "sandbox-runtime", "", "OCI container runtime (for example: runc, runsc, kata)")
	f.StringVar(&opts.sandboxLifecycle, "sandbox-lifecycle", "", "container lifecycle: per_run (default) | per_session")
	f.Int32Var(&opts.sandboxIdleTTL, "sandbox-idle-ttl", 0, "idle timeout in seconds for per_session containers")
	f.StringArrayVar(&opts.extraMounts, "extra-mount", nil, "additional sandbox mount host_path:container_path[:ro|rw] (repeatable)")
	f.Int64Var(&opts.sandboxMemoryMB, "sandbox-memory-mb", 0, "container memory limit in MiB")
	f.Float64Var(&opts.sandboxCPUs, "sandbox-cpus", 0, "container CPU limit (for example: 2.0)")
	f.Int32Var(&opts.sandboxPids, "sandbox-pids", 0, "container maximum PIDs limit")
	f.BoolVar(&opts.sandboxWritableRootfs, "sandbox-writable-rootfs", false, "mount container root filesystem writable instead of read-only")
	f.BoolVar(&opts.forceNewContainer, "force-new-container", false, "force creation of a fresh container instead of reusing an idle session container")
}

func (opts runSandboxOptions) hasSandboxFlags() bool {
	return opts.sandboxScope != "" ||
		opts.sandboxRuntime != "" ||
		opts.sandboxLifecycle != "" ||
		opts.sandboxIdleTTL != 0 ||
		len(opts.extraMounts) > 0 ||
		opts.sandboxMemoryMB != 0 ||
		opts.sandboxCPUs != 0 ||
		opts.sandboxPids != 0 ||
		opts.sandboxWritableRootfs ||
		opts.forceNewContainer
}

func (opts runSandboxOptions) applyRunSandbox(spec *agentdv1.RunSpec) error {
	if !opts.hasSandboxFlags() {
		return nil
	}
	if opts.sandboxIdleTTL < 0 {
		return fmt.Errorf("--sandbox-idle-ttl must be >= 0")
	}
	if opts.sandboxMemoryMB < 0 {
		return fmt.Errorf("--sandbox-memory-mb must be >= 0")
	}
	if opts.sandboxCPUs < 0 {
		return fmt.Errorf("--sandbox-cpus must be >= 0")
	}
	if opts.sandboxPids < 0 {
		return fmt.Errorf("--sandbox-pids must be >= 0")
	}

	ws := spec.GetWorkspace()
	switch ws.GetMode() {
	case agentdv1.WorkspaceMode_WORKSPACE_MODE_GIT_WORKTREE, agentdv1.WorkspaceMode_WORKSPACE_MODE_PLUGIN:
		return fmt.Errorf("sandbox options cannot be used with Git worktree or workspace plugin modes")
	}
	if ws == nil {
		ws = &agentdv1.WorkspaceSpec{Mode: agentdv1.WorkspaceMode_WORKSPACE_MODE_DOCKER}
		spec.Workspace = ws
	} else if ws.Mode == agentdv1.WorkspaceMode_WORKSPACE_MODE_UNSPECIFIED || ws.Mode == agentdv1.WorkspaceMode_WORKSPACE_MODE_LOCAL_DIR {
		ws.Mode = agentdv1.WorkspaceMode_WORKSPACE_MODE_DOCKER
	}

	sb := &agentdv1.ContainerSandboxSpec{
		ContainerRuntime:  strings.TrimSpace(opts.sandboxRuntime),
		IdleTtlSeconds:    opts.sandboxIdleTTL,
		SandboxScopeId:    strings.TrimSpace(opts.sandboxScope),
		ForceNewContainer: opts.forceNewContainer,
	}
	switch strings.ToLower(strings.TrimSpace(opts.sandboxLifecycle)) {
	case "":
	case "per_run", "per-run":
		sb.LifecycleMode = agentdv1.SandboxLifecycleMode_SANDBOX_LIFECYCLE_MODE_PER_RUN
	case "per_session", "per-session":
		sb.LifecycleMode = agentdv1.SandboxLifecycleMode_SANDBOX_LIFECYCLE_MODE_PER_SESSION
	default:
		return fmt.Errorf("invalid --sandbox-lifecycle %q (want per_run or per_session)", opts.sandboxLifecycle)
	}
	if opts.sandboxIdleTTL > 0 && sb.LifecycleMode == agentdv1.SandboxLifecycleMode_SANDBOX_LIFECYCLE_MODE_PER_RUN {
		return fmt.Errorf("--sandbox-idle-ttl cannot be used with --sandbox-lifecycle per_run")
	}

	if opts.sandboxMemoryMB > 0 || opts.sandboxCPUs > 0 || opts.sandboxPids > 0 || opts.sandboxWritableRootfs {
		sb.Limits = &agentdv1.ContainerResourceLimits{
			MemoryMb:       opts.sandboxMemoryMB,
			Cpus:           opts.sandboxCPUs,
			PidsLimit:      opts.sandboxPids,
			ReadOnlyRootfs: proto.Bool(!opts.sandboxWritableRootfs),
		}
	}

	for _, raw := range opts.extraMounts {
		m, err := parseExtraMountFlag(raw)
		if err != nil {
			return fmt.Errorf("--extra-mount %q: %w", raw, err)
		}
		sb.ExtraMounts = append(sb.ExtraMounts, m)
	}
	ws.Sandbox = sb
	return nil
}

// parseExtraMountFlag parses "<host_path>:<container_path>[:ro|rw]".
// Splitting from the right preserves Windows drive letters such as "C:\data:/shared:ro".
func parseExtraMountFlag(raw string) (*agentdv1.SandboxMount, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return nil, fmt.Errorf("want host_path:container_path[:ro|rw]")
	}
	readOnly := false
	rest := trimmed
	if idx := strings.LastIndex(rest, ":"); idx > 0 {
		suffix := strings.ToLower(strings.TrimSpace(rest[idx+1:]))
		switch suffix {
		case "ro":
			readOnly = true
			rest = rest[:idx]
		case "rw":
			readOnly = false
			rest = rest[:idx]
		}
	}
	sep := strings.LastIndex(rest, ":")
	if sep <= 0 || sep == len(rest)-1 {
		return nil, fmt.Errorf("want host_path:container_path[:ro|rw]")
	}
	hostPath := strings.TrimSpace(rest[:sep])
	containerPath := strings.TrimSpace(rest[sep+1:])
	if hostPath == "" || !strings.HasPrefix(containerPath, "/") {
		return nil, fmt.Errorf("host_path must be non-empty and container_path must be an absolute POSIX path")
	}
	absHost, err := filepath.Abs(hostPath)
	if err != nil {
		return nil, fmt.Errorf("resolve host path: %w", err)
	}
	return &agentdv1.SandboxMount{
		HostPath:      absHost,
		ContainerPath: containerPath,
		ReadOnly:      readOnly,
	}, nil
}
