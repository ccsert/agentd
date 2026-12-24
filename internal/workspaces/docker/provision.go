package docker

import (
	"context"
	"errors"
	"fmt"
	"os/exec"
	"slices"
	"strings"
	"time"

	"agentd.dev/agentd/internal/spi"
)

type standbyEntry struct {
	containerID string
	name        string
	image       string
	runtime     string
	expiresAt   time.Time
}

type sessionEntry struct {
	containerID string
	sessionID   string
	idleSince   time.Time
	idleTTL     time.Duration
}

type imageProbeCacheEntry struct {
	digest string
	probes map[string]spi.SandboxRuntimeProbe
}

var runtimeBinaries = map[string]struct {
	binary      string
	versionArgs []string
}{
	"codex":      {binary: "codex", versionArgs: []string{"--version"}},
	"claude":     {binary: "claude", versionArgs: []string{"--version"}},
	"dsh-native": {binary: "dsh", versionArgs: []string{"--version"}},
	"dsh":        {binary: "dsh", versionArgs: []string{"--version"}},
	"pi":         {binary: "pi", versionArgs: []string{"--version"}},
	"opencode":   {binary: "opencode", versionArgs: []string{"--version"}},
	"gemini":     {binary: "gemini", versionArgs: []string{"--version"}},
	"qwen":       {binary: "qwen", versionArgs: []string{"--version"}},
}

func (p *Provider) DefaultSandboxImage() string { return p.defaultImage }

func (p *Provider) SandboxMetrics(context.Context) (active, limit int, supportedRuntimes []string) {
	p.mu.Lock()
	active = len(p.activeContainers) + len(p.idleSessions) + len(p.standbys) + p.pendingCreates
	p.mu.Unlock()
	runtimes := slices.Clone(p.allowedRuntimes)
	if len(runtimes) == 0 && p.defaultRuntime != "" {
		runtimes = []string{p.defaultRuntime}
	}
	return active, p.maxContainers, runtimes
}

// reserveContainerSlot atomically claims capacity for a new sandbox container
// under p.maxContainers, evicting a standby or oldest idle PER_SESSION
// container first so idle slots never starve active runs.
func (p *Provider) reserveContainerSlot(ctx context.Context) error {
	var victim string
	p.mu.Lock()
	if p.maxContainers > 0 {
		used := len(p.activeContainers) + len(p.idleSessions) + len(p.standbys) + p.pendingCreates
		if used >= p.maxContainers {
			if cid := p.popEvictableLocked(); cid != "" {
				victim = cid
			} else {
				p.mu.Unlock()
				return fmt.Errorf("sandbox container limit (%d) reached", p.maxContainers)
			}
		}
	}
	p.pendingCreates++
	p.mu.Unlock()

	if victim == "" {
		return nil
	}
	if _, stderr, err := p.command(ctx, nil, "rm", "-f", victim); err != nil {
		var exitErr *exec.ExitError
		if !errors.As(err, &exitErr) || !containerAbsent(stderr, victim) {
			p.mu.Lock()
			p.pendingCreates--
			p.mu.Unlock()
			return fmt.Errorf("evict idle sandbox container %s: %w", victim, err)
		}
	}
	return nil
}

func (p *Provider) popEvictableLocked() string {
	var bestStandby string
	var earliestExpiry time.Time
	for cid, entry := range p.standbys {
		if bestStandby == "" || entry.expiresAt.Before(earliestExpiry) {
			bestStandby, earliestExpiry = cid, entry.expiresAt
		}
	}
	if bestStandby != "" {
		delete(p.standbys, bestStandby)
		return bestStandby
	}
	var oldestIdle string
	var earliestIdle time.Time
	for cid, entry := range p.idleSessions {
		if oldestIdle == "" || entry.idleSince.Before(earliestIdle) {
			oldestIdle, earliestIdle = cid, entry.idleSince
		}
	}
	if oldestIdle != "" {
		delete(p.idleSessions, oldestIdle)
		return oldestIdle
	}
	return ""
}

// Provision pre-pulls an approved sandbox image and optionally starts bounded
// TTL standby containers for fast scheduling.
func (p *Provider) Provision(ctx context.Context, req spi.SandboxProvisionRequest) (spi.SandboxProvisionResult, error) {
	image := strings.TrimSpace(req.ContainerImage)
	if image == "" {
		image = p.defaultImage
	}
	if image == "" {
		return spi.SandboxProvisionResult{}, errors.New("container_image is required for sandbox provisioning")
	}
	if !imageReference.MatchString(image) {
		return spi.SandboxProvisionResult{}, errors.New("container_image is invalid")
	}
	if err := p.checkImageAllowed(image, nil); err != nil {
		return spi.SandboxProvisionResult{}, err
	}
	ociRuntime := strings.TrimSpace(req.ContainerRuntime)
	if ociRuntime == "" {
		ociRuntime = p.defaultRuntime
	}
	if err := p.checkRuntimeAllowed(ociRuntime, nil); err != nil {
		return spi.SandboxProvisionResult{}, err
	}
	if req.PullIfMissing {
		if _, _, err := p.command(ctx, nil, "image", "inspect", "--format", "{{.Id}}", image); err != nil {
			if _, _, pullErr := p.command(ctx, nil, "pull", image); pullErr != nil {
				return spi.SandboxProvisionResult{}, fmt.Errorf("pull sandbox image: %w", pullErr)
			}
		}
	}
	if req.Count <= 0 {
		return spi.SandboxProvisionResult{Accepted: true, PreparedCount: 0, Message: "sandbox image ready"}, nil
	}
	ttl := req.TTL
	if ttl <= 0 {
		ttl = 5 * time.Minute
	}
	user, err := p.resolveContainerUser()
	if err != nil {
		return spi.SandboxProvisionResult{}, err
	}
	p.mu.Lock()
	headroom := req.Count
	if p.maxContainers > 0 {
		used := len(p.activeContainers) + len(p.idleSessions) + len(p.standbys) + p.pendingCreates
		headroom = min(headroom, max(0, p.maxContainers-used))
	}
	if headroom > 0 {
		p.pendingCreates += headroom
	}
	p.mu.Unlock()
	if headroom <= 0 {
		return spi.SandboxProvisionResult{Accepted: false, Message: "sandbox container capacity reached"}, nil
	}
	remaining := headroom
	defer func() {
		if remaining > 0 {
			p.mu.Lock()
			p.pendingCreates -= remaining
			p.mu.Unlock()
		}
	}()

	var prepared int
	for i := 0; i < headroom; i++ {
		name := fmt.Sprintf("agentd-sb-standby-%s-%d-%d", p.owner, time.Now().UnixNano(), i)
		args := []string{
			"run", "-d", "--name", name,
			"--label", "agentd.managed=true",
			"--label", "agentd.owner=" + p.owner,
			"--label", "agentd.role=standby",
			"--network", "none",
			"--user", user,
			"--cap-drop", "ALL",
			"--security-opt", "no-new-privileges:true",
			"--entrypoint", "",
			"--read-only",
			"--tmpfs", "/tmp:rw,nosuid,nodev,size=64m",
		}
		if ociRuntime != "" && ociRuntime != "runc" {
			args = append(args, "--runtime", ociRuntime)
		}
		if p.defaultMemoryMB > 0 {
			args = append(args, "--memory", fmt.Sprintf("%dm", p.defaultMemoryMB))
		}
		if p.defaultCPUs > 0 {
			args = append(args, "--cpus", fmt.Sprintf("%.2f", p.defaultCPUs))
		}
		if p.defaultPidsLimit > 0 {
			args = append(args, "--pids-limit", fmt.Sprintf("%d", p.defaultPidsLimit))
		}
		args = append(args, image, "sleep", "infinity")
		out, _, err := p.command(ctx, nil, args...)
		if err != nil {
			return spi.SandboxProvisionResult{Accepted: prepared > 0, PreparedCount: prepared}, fmt.Errorf("start standby sandbox: %w", err)
		}
		cid := strings.TrimSpace(out)
		p.mu.Lock()
		p.pendingCreates--
		remaining--
		p.standbys[cid] = standbyEntry{
			containerID: cid, name: name, image: image, runtime: ociRuntime, expiresAt: time.Now().Add(ttl),
		}
		p.mu.Unlock()
		prepared++
	}
	return spi.SandboxProvisionResult{Accepted: true, PreparedCount: prepared, Message: "standby sandboxes ready"}, nil
}

// ReapOrphans removes containers belonging to this profile owner that are not
// tracked as active runs or live standby containers.
func (p *Provider) ReapOrphans(ctx context.Context, activeContainerIDs map[string]struct{}) (int, error) {
	out, _, err := p.command(ctx, nil, "ps", "-aq", "--no-trunc",
		"--filter", "label=agentd.managed=true",
		"--filter", "label=agentd.owner="+p.owner)
	if err != nil {
		// Docker daemon unavailable on non-Docker setups should not break startup.
		return 0, nil
	}
	p.mu.Lock()
	liveStandbys := make(map[string]struct{}, len(p.standbys))
	now := time.Now()
	for cid, entry := range p.standbys {
		if now.Before(entry.expiresAt) {
			liveStandbys[cid] = struct{}{}
		}
	}
	liveIdle := make(map[string]struct{}, len(p.idleSessions))
	for cid := range p.idleSessions {
		liveIdle[cid] = struct{}{}
	}
	p.mu.Unlock()

	var reaped int
	var errs error
	for _, line := range strings.Split(strings.TrimSpace(out), "\n") {
		cid := strings.TrimSpace(line)
		if cid == "" {
			continue
		}
		if _, active := activeContainerIDs[cid]; active {
			continue
		}
		if _, ok := liveStandbys[cid]; ok {
			continue
		}
		if _, ok := liveIdle[cid]; ok {
			continue
		}
		if _, stderr, err := p.command(ctx, nil, "rm", "-f", cid); err != nil {
			var exitErr *exec.ExitError
			if !errors.As(err, &exitErr) || !containerAbsent(stderr, cid) {
				errs = errors.Join(errs, fmt.Errorf("reap orphan container %s: %w", cid, err))
				continue
			}
		}
		reaped++
	}
	return reaped, errs
}

// ReclaimIdle evicts expired standby and PER_SESSION idle containers.
func (p *Provider) ReclaimIdle(ctx context.Context, now time.Time) (int, error) {
	var victims []string
	p.mu.Lock()
	for cid, entry := range p.standbys {
		if !now.Before(entry.expiresAt) {
			victims = append(victims, cid)
			delete(p.standbys, cid)
		}
	}
	for cid, entry := range p.idleSessions {
		if entry.idleTTL > 0 && now.Sub(entry.idleSince) >= entry.idleTTL {
			victims = append(victims, cid)
			delete(p.idleSessions, cid)
		}
	}
	p.mu.Unlock()

	var reclaimed int
	var errs error
	for _, cid := range victims {
		if _, stderr, err := p.command(ctx, nil, "rm", "-f", cid); err != nil {
			var exitErr *exec.ExitError
			if !errors.As(err, &exitErr) || !containerAbsent(stderr, cid) {
				errs = errors.Join(errs, fmt.Errorf("reclaim container %s: %w", cid, err))
				continue
			}
		}
		reclaimed++
	}
	return reclaimed, errs
}

// CloseSandboxes removes all standby and idle session containers on shutdown.
func (p *Provider) CloseSandboxes(ctx context.Context) error {
	var victims []string
	p.mu.Lock()
	for cid := range p.standbys {
		victims = append(victims, cid)
		delete(p.standbys, cid)
	}
	for cid := range p.idleSessions {
		victims = append(victims, cid)
		delete(p.idleSessions, cid)
	}
	p.mu.Unlock()
	var errs error
	for _, cid := range victims {
		if _, stderr, err := p.command(ctx, nil, "rm", "-f", cid); err != nil {
			var exitErr *exec.ExitError
			if !errors.As(err, &exitErr) || !containerAbsent(stderr, cid) {
				errs = errors.Join(errs, err)
			}
		}
	}
	return errs
}

// ProbeImageRuntimes inspects which requested runtimes exist inside image and
// caches results by immutable image digest to avoid repeated container launches.
func (p *Provider) ProbeImageRuntimes(ctx context.Context, image string, runtimeIDs []string) ([]spi.SandboxRuntimeProbe, error) {
	image = strings.TrimSpace(image)
	if image == "" || !imageReference.MatchString(image) || len(runtimeIDs) == 0 {
		return nil, nil
	}
	if err := p.checkImageAllowed(image, nil); err != nil {
		return nil, err
	}
	out, _, err := p.command(ctx, nil, "image", "inspect", "--format", "{{.Id}}", image)
	if err != nil {
		return nil, err
	}
	digest := strings.TrimSpace(out)
	if digest == "" {
		return nil, nil
	}
	user, err := p.resolveContainerUser()
	if err != nil {
		return nil, err
	}

	results := make([]spi.SandboxRuntimeProbe, 0, len(runtimeIDs))
	for _, id := range runtimeIDs {
		spec, known := runtimeBinaries[id]
		if !known {
			continue
		}
		p.mu.Lock()
		cached, hit := p.probeCache[digest]
		if hit {
			if row, ok := cached.probes[id]; ok {
				p.mu.Unlock()
				results = append(results, row)
				continue
			}
		}
		p.mu.Unlock()

		probeCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
		args := []string{
			"run", "--rm", "--network", "none", "--user", user,
			"--cap-drop", "ALL", "--security-opt", "no-new-privileges:true",
			"--entrypoint", "", "--read-only",
			"--tmpfs", "/tmp:rw,noexec,nosuid,size=64m",
			"-e", "HOME=/tmp", "-e", "TMPDIR=/tmp",
			"-e", "XDG_DATA_HOME=/tmp", "-e", "XDG_CONFIG_HOME=/tmp",
			"-e", "XDG_CACHE_HOME=/tmp", "-e", "XDG_STATE_HOME=/tmp",
		}
		if p.defaultRuntime != "" && p.defaultRuntime != "runc" {
			args = append(args, "--runtime", p.defaultRuntime)
		}
		args = append(args, image, spec.binary)
		args = append(args, spec.versionArgs...)
		verOut, _, runErr := p.command(probeCtx, nil, args...)
		cancel()

		row := spi.SandboxRuntimeProbe{
			RuntimeID:   id,
			Installed:   runErr == nil,
			Executable:  spec.binary,
			ImageDigest: digest,
		}
		if runErr == nil {
			if first, _, _ := strings.Cut(strings.TrimSpace(verOut), "\n"); first != "" {
				row.Version = strings.TrimSpace(first)
			}
		}
		p.mu.Lock()
		entry := p.probeCache[digest]
		if entry.probes == nil {
			entry = imageProbeCacheEntry{digest: digest, probes: make(map[string]spi.SandboxRuntimeProbe)}
		}
		entry.probes[id] = row
		p.probeCache[digest] = entry
		p.mu.Unlock()
		results = append(results, row)
	}
	return results, nil
}
