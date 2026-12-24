package docker

import (
	"encoding/csv"
	"errors"
	"fmt"
	"os"
	"path"
	"regexp"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"unicode"

	"agentd.dev/agentd/internal/spi"
	agentdv1 "agentd.dev/agentd/sdk/go/agentd/v1"
)

type containerSpec struct {
	image           string
	workdir         string
	network         string
	ociRuntime      string
	user            string
	memoryMB        int64
	cpus            float64
	pidsLimit       int32
	readOnlyRootfs  bool
	lifecycle       agentdv1.SandboxLifecycleMode
	idleTTLSeconds  int32
	forceNew        bool
	extraMounts     []resolvedMount
}

type resolvedMount struct {
	hostPath      string
	containerPath string
	readOnly      bool
}

var imageReference = regexp.MustCompile(`^[a-zA-Z0-9\[][a-zA-Z0-9._:/@\[\]-]*$`)
var dockerTokenRe = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9._-]{0,127}$`)

func (p *Provider) validate(spec *agentdv1.WorkspaceSpec, staging spi.SandboxStagingPaths) (containerSpec, error) {
	var cfg containerSpec
	if spec == nil {
		return cfg, errors.New("workspace spec is required")
	}
	cfg.image = strings.TrimSpace(spec.GetContainerImage())
	if cfg.image == "" {
		cfg.image = p.defaultImage
	}
	if cfg.image == "" {
		return cfg, errors.New("workspace.container_image is required for docker")
	}
	if !imageReference.MatchString(cfg.image) {
		return cfg, errors.New("workspace.container_image is invalid")
	}
	if err := p.checkImageAllowed(cfg.image, staging.AllowedImages); err != nil {
		return cfg, err
	}

	cfg.workdir = strings.TrimSpace(spec.GetContainerWorkdir())
	if cfg.workdir == "" {
		cfg.workdir = "/workspace"
	}
	if err := validateContainerPath(cfg.workdir, "workspace.container_workdir"); err != nil {
		return cfg, err
	}
	cfg.workdir = path.Clean(cfg.workdir)

	cfg.network = strings.TrimSpace(spec.GetNetworkMode())
	if cfg.network == "" {
		cfg.network = p.defaultNetworkMode
	}
	if err := p.checkNetworkAllowed(cfg.network); err != nil {
		return cfg, err
	}

	sb := spec.GetSandbox()
	cfg.ociRuntime = strings.TrimSpace(sb.GetContainerRuntime())
	if cfg.ociRuntime == "" {
		cfg.ociRuntime = p.defaultRuntime
	}
	if err := p.checkRuntimeAllowed(cfg.ociRuntime, staging.AllowedRuntimes); err != nil {
		return cfg, err
	}

	user, err := p.resolveContainerUser()
	if err != nil {
		return cfg, err
	}
	cfg.user = user

	limits, err := p.resolveLimits(sb.GetLimits())
	if err != nil {
		return cfg, err
	}
	cfg.memoryMB = limits.memoryMB
	cfg.cpus = limits.cpus
	cfg.pidsLimit = limits.pidsLimit
	cfg.readOnlyRootfs = limits.readOnlyRootfs

	cfg.lifecycle = sb.GetLifecycleMode()
	if cfg.lifecycle == agentdv1.SandboxLifecycleMode_SANDBOX_LIFECYCLE_MODE_UNSPECIFIED {
		cfg.lifecycle = agentdv1.SandboxLifecycleMode_SANDBOX_LIFECYCLE_MODE_PER_RUN
	}
	cfg.idleTTLSeconds = sb.GetIdleTtlSeconds()
	if cfg.idleTTLSeconds <= 0 && cfg.lifecycle == agentdv1.SandboxLifecycleMode_SANDBOX_LIFECYCLE_MODE_PER_SESSION {
		cfg.idleTTLSeconds = int32(p.defaultSessionIdleTTL.Seconds())
	}
	cfg.forceNew = sb.GetForceNewContainer()

	extraMounts, err := p.validateExtraMounts(sb.GetExtraMounts(), cfg.workdir)
	if err != nil {
		return cfg, err
	}
	cfg.extraMounts = extraMounts

	if err := validateWorkspaceEnvVars(spec.GetEnvVars()); err != nil {
		return cfg, err
	}
	return cfg, nil
}

type resolvedLimits struct {
	memoryMB       int64
	cpus           float64
	pidsLimit      int32
	readOnlyRootfs bool
}

func (p *Provider) resolveLimits(req *agentdv1.ContainerResourceLimits) (resolvedLimits, error) {
	out := resolvedLimits{
		memoryMB:       p.defaultMemoryMB,
		cpus:           p.defaultCPUs,
		pidsLimit:      p.defaultPidsLimit,
		readOnlyRootfs: true,
	}
	if req != nil {
		if req.GetMemoryMb() < 0 || req.GetCpus() < 0 || req.GetPidsLimit() < 0 {
			return out, errors.New("sandbox resource limits must be non-negative")
		}
		if req.GetMemoryMb() > 0 {
			out.memoryMB = req.GetMemoryMb()
		}
		if req.GetCpus() > 0 {
			out.cpus = req.GetCpus()
		}
		if req.GetPidsLimit() > 0 {
			out.pidsLimit = req.GetPidsLimit()
		}
		if req.ReadOnlyRootfs != nil {
			out.readOnlyRootfs = *req.ReadOnlyRootfs
		}
	}
	if p.maxMemoryMB > 0 && out.memoryMB > p.maxMemoryMB {
		return out, fmt.Errorf("requested memory_mb %d exceeds profile limit %d", out.memoryMB, p.maxMemoryMB)
	}
	if p.maxCPUs > 0 && out.cpus > p.maxCPUs {
		return out, fmt.Errorf("requested cpus %.2f exceeds profile limit %.2f", out.cpus, p.maxCPUs)
	}
	if p.maxPidsLimit > 0 && out.pidsLimit > p.maxPidsLimit {
		return out, fmt.Errorf("requested pids_limit %d exceeds profile limit %d", out.pidsLimit, p.maxPidsLimit)
	}
	return out, nil
}

func (p *Provider) checkImageAllowed(image string, policyPatterns []string) error {
	if len(p.allowedImages) > 0 && !matchesAnyImage(image, p.allowedImages) {
		return fmt.Errorf("workspace.container_image %q is not in profile sandbox.allowed_images", image)
	}
	if len(policyPatterns) > 0 && !matchesAnyImage(image, policyPatterns) {
		return fmt.Errorf("workspace.container_image %q is disallowed by policy", image)
	}
	return nil
}

func matchesAnyImage(image string, patterns []string) bool {
	for _, raw := range patterns {
		pattern := strings.TrimSpace(raw)
		if pattern == "" {
			continue
		}
		if pattern == image {
			return true
		}
		if ok, err := path.Match(pattern, image); err == nil && ok {
			return true
		}
		if strings.HasSuffix(pattern, "*") && strings.HasPrefix(image, strings.TrimSuffix(pattern, "*")) {
			return true
		}
	}
	return false
}

func (p *Provider) checkNetworkAllowed(network string) error {
	lower := strings.ToLower(network)
	if strings.HasPrefix(lower, "container:") {
		return errors.New("workspace.network_mode cannot share another container network namespace")
	}
	if !dockerTokenRe.MatchString(network) {
		return errors.New("workspace.network_mode contains invalid characters")
	}
	if len(p.allowedNetworks) > 0 {
		if !slices.Contains(p.allowedNetworks, network) {
			return fmt.Errorf("workspace.network_mode %q is not in allowed_networks", network)
		}
		return nil
	}
	if network != "none" && network != "bridge" {
		return errors.New("workspace.network_mode must be none, bridge, or an operator-allowed network")
	}
	return nil
}

func (p *Provider) checkRuntimeAllowed(rt string, policyRuntimes []string) error {
	if rt == "" {
		return nil
	}
	if !dockerTokenRe.MatchString(rt) {
		return errors.New("sandbox.container_runtime is invalid")
	}
	if len(p.allowedRuntimes) > 0 && !slices.Contains(p.allowedRuntimes, rt) {
		return fmt.Errorf("sandbox.container_runtime %q is not in allowed_runtimes", rt)
	}
	if len(policyRuntimes) > 0 && !slices.Contains(policyRuntimes, rt) {
		return fmt.Errorf("sandbox.container_runtime %q is disallowed by policy", rt)
	}
	return nil
}

func (p *Provider) resolveContainerUser() (string, error) {
	user := strings.TrimSpace(p.containerUser)
	if user == "" {
		uid, gid := os.Getuid(), os.Getgid()
		if uid > 0 && gid > 0 {
			return strconv.Itoa(uid) + ":" + strconv.Itoa(gid), nil
		}
		return "1000:1000", nil
	}
	if strings.ContainsFunc(user, unicode.IsControl) || strings.ContainsAny(user, " \t/") {
		return "", errors.New("sandbox container_user is invalid")
	}
	uid, gid, hasGID := strings.Cut(user, ":")
	if isRootPart(uid) || (hasGID && isRootPart(gid)) {
		return "", errors.New("sandbox container_user must be non-root")
	}
	return user, nil
}

func isRootPart(part string) bool {
	lower := strings.ToLower(strings.TrimSpace(part))
	return lower == "" || lower == "0" || lower == "root"
}

func (p *Provider) validateExtraMounts(mounts []*agentdv1.SandboxMount, workdir string) ([]resolvedMount, error) {
	if len(mounts) == 0 {
		return nil, nil
	}
	seenTargets := map[string]struct{}{workdir: {}}
	out := make([]resolvedMount, 0, len(mounts))
	for _, m := range mounts {
		if m == nil {
			continue
		}
		hostDir, err := realDirectory(m.GetHostPath())
		if err != nil {
			return nil, fmt.Errorf("resolve sandbox extra_mount host_path: %w", err)
		}
		if !p.allowed(hostDir) {
			return nil, errors.New("sandbox extra_mount host_path is outside configured allowed host roots")
		}
		target := strings.TrimSpace(m.GetContainerPath())
		if err := validateContainerPath(target, "sandbox extra_mount container_path"); err != nil {
			return nil, err
		}
		target = path.Clean(target)
		if isReservedContainerPath(target) {
			return nil, fmt.Errorf("sandbox extra_mount container_path %q overlaps a reserved path", target)
		}
		if _, dup := seenTargets[target]; dup {
			return nil, fmt.Errorf("duplicate sandbox mount target %q", target)
		}
		seenTargets[target] = struct{}{}
		out = append(out, resolvedMount{hostPath: hostDir, containerPath: target, readOnly: m.GetReadOnly()})
	}
	return out, nil
}

func validateContainerPath(target, field string) error {
	if target == "" || !path.IsAbs(target) || slices.Contains(strings.Split(target, "/"), "..") || hasControl(target) {
		return fmt.Errorf("%s must be an absolute POSIX path without parent segments or control characters", field)
	}
	if path.Clean(target) == "/" {
		return fmt.Errorf("%s cannot be root /", field)
	}
	return nil
}

func isReservedContainerPath(target string) bool {
	for _, reserved := range []string{"/run/agentd", "/proc", "/sys", "/dev", "/etc", "/bin", "/sbin", "/usr", "/lib"} {
		if target == reserved || strings.HasPrefix(target, reserved+"/") {
			return true
		}
	}
	return false
}

func validateWorkspaceEnvVars(env map[string]string) error {
	seen := make(map[string]struct{})
	for key, value := range env {
		if strings.TrimSpace(key) == "" || strings.Contains(key, "=") || hasControl(key) || strings.ContainsRune(value, 0) {
			return errors.New("workspace.env_vars contains an invalid entry")
		}
		if configuresDockerProcess(key) {
			return errors.New("workspace.env_vars cannot override Docker CLI or host process settings")
		}
		if runtime.GOOS == "windows" {
			name := strings.ToUpper(key)
			if _, duplicate := seen[name]; duplicate {
				return errors.New("workspace.env_vars contains duplicate names on Windows")
			}
			seen[name] = struct{}{}
		}
	}
	return nil
}

func bindMountWithOptions(hostPath, containerPath string, readOnly bool) (string, error) {
	if hasControl(hostPath) || hasControl(containerPath) {
		return "", errors.New("Docker mount path contains control characters")
	}
	fields := []string{"type=bind", "source=" + hostPath, "target=" + containerPath}
	if readOnly {
		fields = append(fields, "readonly")
	}
	var record strings.Builder
	writer := csv.NewWriter(&record)
	if err := writer.Write(fields); err != nil {
		return "", fmt.Errorf("encode Docker bind mount: %w", err)
	}
	writer.Flush()
	return strings.TrimSuffix(record.String(), "\n"), writer.Error()
}
