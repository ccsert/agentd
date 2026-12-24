package core

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"agentd.dev/agentd/internal/spi"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	"google.golang.org/protobuf/proto"
)

func (k *Kernel) sandboxProvisioners() []spi.SandboxProvisioner {
	if k.workspaces == nil {
		return nil
	}
	var out []spi.SandboxProvisioner
	for _, provider := range k.workspaces.Providers() {
		if prov, ok := provider.(spi.SandboxProvisioner); ok {
			out = append(out, prov)
		}
	}
	return out
}

func isSandboxProvider(provider spi.WorkspaceProvider) bool {
	if provider == nil {
		return false
	}
	_, ok := provider.(spi.SandboxProvisioner)
	return ok
}

func (k *Kernel) applySandboxBundleDefaults(spec *pb.RunSpec, bundle *pb.CapabilityBundle, provider spi.WorkspaceProvider) {
	if !isSandboxProvider(provider) || spec == nil || bundle == nil {
		return
	}
	ws := spec.GetWorkspace()
	if ws == nil || strings.TrimSpace(ws.GetContainerImage()) != "" {
		return
	}
	for _, profile := range bundle.GetSandboxImages() {
		if profile == nil || strings.TrimSpace(profile.GetImage()) == "" {
			continue
		}
		if len(profile.GetRuntimeIds()) > 0 && !slices.Contains(profile.GetRuntimeIds(), spec.GetRuntimeId()) {
			continue
		}
		ws.ContainerImage = profile.GetImage()
		if ws.Sandbox == nil && (profile.GetContainerRuntime() != "" || profile.GetDefaultLimits() != nil) {
			ws.Sandbox = &pb.ContainerSandboxSpec{}
		}
		if ws.Sandbox != nil {
			if ws.Sandbox.GetContainerRuntime() == "" {
				ws.Sandbox.ContainerRuntime = profile.GetContainerRuntime()
			}
			if ws.Sandbox.GetLimits() == nil && profile.GetDefaultLimits() != nil {
				ws.Sandbox.Limits = proto.CloneOf(profile.GetDefaultLimits())
			}
		}
		return
	}
}

func checkSandboxPolicy(spec *pb.RunSpec, drv spi.RuntimeDriver, provider spi.WorkspaceProvider, origin pb.RunOrigin, guard *pb.PolicyGuardrails) error {
	sandboxed := isSandboxProvider(provider)
	if origin == originRemote && guard.GetRequireIsolatedRuntimeForRemote() && !sandboxed {
		return policyRejected("remote runs require an isolated container runtime")
	}
	if !sandboxed {
		return nil
	}
	if !spi.SupportsSandbox(drv) {
		return unsupportedSessionOption(fmt.Sprintf("runtime %q does not support container sandbox execution", spec.GetRuntimeId()))
	}
	ws := spec.GetWorkspace()
	if allowed := guard.GetAllowedContainerImages(); len(allowed) > 0 {
		img := strings.TrimSpace(ws.GetContainerImage())
		if img == "" {
			if prov, ok := provider.(spi.SandboxProvisioner); ok {
				img = strings.TrimSpace(prov.DefaultSandboxImage())
			}
		}
		if img == "" || !matchesContainerImageAllowlist(img, allowed) {
			return policyRejected("container image is disallowed by policy")
		}
	}
	if allowed := guard.GetAllowedContainerRuntimes(); len(allowed) > 0 {
		rt := strings.TrimSpace(ws.GetSandbox().GetContainerRuntime())
		if rt != "" && !slices.Contains(allowed, rt) {
			return policyRejected("container runtime is disallowed by policy")
		}
	}
	return nil
}

func matchesContainerImageAllowlist(image string, patterns []string) bool {
	for _, pattern := range patterns {
		p := strings.TrimSpace(pattern)
		if p == "" {
			continue
		}
		if p == image {
			return true
		}
		if matched, err := path.Match(p, image); err == nil && matched {
			return true
		}
		if strings.HasSuffix(p, "*") && strings.HasPrefix(image, strings.TrimSuffix(p, "*")) {
			return true
		}
	}
	return false
}

func (k *Kernel) prepareSandboxStaging(spec *pb.RunSpec, guard *pb.PolicyGuardrails) (spi.SandboxStagingPaths, string, error) {
	scratch := k.scratchDir()
	if scratch == "" {
		var err error
		scratch, err = os.MkdirTemp("", "agentd-sandbox-scratch-")
		if err != nil {
			return spi.SandboxStagingPaths{}, "", fmt.Errorf("create fallback sandbox scratch dir: %w", err)
		}
	}
	perSession := spec.GetWorkspace().GetSandbox().GetLifecycleMode() == pb.SandboxLifecycleMode_SANDBOX_LIFECYCLE_MODE_PER_SESSION
	var runRoot, cleanupRoot string
	if perSession {
		sessKey := strings.TrimSpace(spec.GetSessionId())
		if sessKey == "" {
			sessKey = spec.GetRunId()
		}
		sessHash, err := spi.SandboxScopeHash(sessKey)
		if err != nil {
			return spi.SandboxStagingPaths{}, "", fmt.Errorf("%w: %w", ErrWorkspacePrecondition, err)
		}
		runRoot = filepath.Join(scratch, "sandboxes", "session-"+sessHash)
	} else {
		runRoot = filepath.Join(scratch, "sandboxes", spec.GetRunId())
		cleanupRoot = runRoot
	}
	cfgDir := filepath.Join(runRoot, "cfg")
	skillsDir := filepath.Join(runRoot, "skills")
	tmpDir := filepath.Join(runRoot, "tmp")
	for _, dir := range []string{runRoot, cfgDir, skillsDir, tmpDir} {
		if err := os.MkdirAll(dir, 0o700); err != nil {
			if cleanupRoot != "" {
				_ = os.RemoveAll(cleanupRoot)
			}
			return spi.SandboxStagingPaths{}, "", fmt.Errorf("prepare sandbox staging directory: %w", err)
		}
	}
	if perSession {
		// Clear stale per-turn config/skills files without unlinking the mounted
		// directory inodes so a parked PER_SESSION container keeps valid mounts.
		_ = clearDirContents(cfgDir)
		_ = clearDirContents(skillsDir)
	}
	scopeKey := strings.TrimSpace(spec.GetWorkspace().GetSandbox().GetSandboxScopeId())
	if scopeKey == "" {
		scopeKey = spec.GetSessionId()
	}
	scopeHash, err := spi.SandboxScopeHash(scopeKey)
	if err != nil {
		if cleanupRoot != "" {
			_ = os.RemoveAll(cleanupRoot)
		}
		return spi.SandboxStagingPaths{}, "", fmt.Errorf("%w: %w", ErrWorkspacePrecondition, err)
	}
	sessionsRoot := k.sandboxSessionsDir()
	if sessionsRoot == "" {
		sessionsRoot = filepath.Join(scratch, "sandbox-sessions")
	}
	sessionDir := filepath.Join(sessionsRoot, scopeHash)
	if err := os.MkdirAll(sessionDir, 0o700); err != nil {
		if cleanupRoot != "" {
			_ = os.RemoveAll(cleanupRoot)
		}
		return spi.SandboxStagingPaths{}, "", fmt.Errorf("prepare isolated sandbox session dir: %w", err)
	}
	return spi.SandboxStagingPaths{
		RunID:           spec.GetRunId(),
		ConfigDir:       cfgDir,
		SkillsDir:       skillsDir,
		SessionDir:      sessionDir,
		TmpDir:          tmpDir,
		SkillsReadOnly:  true,
		AllowedImages:   slices.Clone(guard.GetAllowedContainerImages()),
		AllowedRuntimes: slices.Clone(guard.GetAllowedContainerRuntimes()),
	}, cleanupRoot, nil
}

func clearDirContents(dir string) error {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return err
	}
	for _, entry := range entries {
		_ = os.RemoveAll(filepath.Join(dir, entry.Name()))
	}
	return nil
}

// ReconcileSandboxes sweeps orphaned sandbox containers left behind by a prior
// unclean daemon shutdown. Active containers owned by this kernel are spared.
func (k *Kernel) ReconcileSandboxes(ctx context.Context) (int, error) {
	k.mu.RLock()
	active := make(map[string]struct{}, len(k.activeRuns))
	for _, ar := range k.activeRuns {
		if ar.prepared.ContainerID != "" {
			active[ar.prepared.ContainerID] = struct{}{}
		}
	}
	k.mu.RUnlock()

	var total int
	var errs error
	for _, prov := range k.sandboxProvisioners() {
		reaped, err := prov.ReapOrphans(ctx, active)
		total += reaped
		errs = errors.Join(errs, err)
	}
	return total, errs
}

// ReclaimIdleSandboxes evicts PER_SESSION sandbox containers whose idle TTL
// expired while preserving their host workspaces and isolated session stores.
func (k *Kernel) ReclaimIdleSandboxes(ctx context.Context) (int, error) {
	if k.workspaces == nil {
		return 0, nil
	}
	now := time.Now()
	var total int
	var errs error
	for _, provider := range k.workspaces.Providers() {
		if reclaimer, ok := provider.(spi.SandboxIdleReclaimer); ok {
			n, err := reclaimer.ReclaimIdle(ctx, now)
			total += n
			errs = errors.Join(errs, err)
		}
	}
	return total, errs
}

// PrepareRuntimeSpec handles both local warm-process preparation and active
// container sandbox provisioning (image pre-pull / standby sandbox pool).
func (k *Kernel) PrepareRuntimeSpec(ctx context.Context, req *pb.PrepareRuntimeRequest) *pb.PrepareRuntimeResponse {
	if req == nil || ctx.Err() != nil {
		return &pb.PrepareRuntimeResponse{Accepted: false, Message: "invalid prepare request"}
	}
	sandboxRequested := strings.TrimSpace(req.GetContainerImage()) != "" ||
		strings.TrimSpace(req.GetContainerRuntime()) != "" ||
		req.GetCount() > 0 || req.GetPullIfMissing()
	if !sandboxRequested {
		accepted := k.PrepareRuntime(ctx, req.GetRuntimeId())
		res := &pb.PrepareRuntimeResponse{Accepted: accepted}
		if accepted {
			res.PreparedCount = 1
		}
		return res
	}
	_, bundle := k.hybridSnapshot()
	guard := bundle.GetPolicy()
	if req.GetRuntimeId() != "" {
		if !runtimePermitted(guard, req.GetRuntimeId()) {
			return &pb.PrepareRuntimeResponse{Accepted: false, Message: "runtime is disallowed by policy"}
		}
		if drv, ok := k.runtimes.Get(req.GetRuntimeId()); ok && !spi.SupportsSandbox(drv) {
			return &pb.PrepareRuntimeResponse{Accepted: false, Message: "runtime does not support container sandbox execution"}
		}
	}
	image := strings.TrimSpace(req.GetContainerImage())
	if image == "" && bundle != nil {
		for _, p := range bundle.GetSandboxImages() {
			if p != nil && p.GetImage() != "" && (len(p.GetRuntimeIds()) == 0 || slices.Contains(p.GetRuntimeIds(), req.GetRuntimeId())) {
				image = p.GetImage()
				break
			}
		}
	}
	if allowed := guard.GetAllowedContainerImages(); len(allowed) > 0 && image != "" && !matchesContainerImageAllowlist(image, allowed) {
		return &pb.PrepareRuntimeResponse{Accepted: false, Message: "container image is disallowed by policy"}
	}
	if allowed := guard.GetAllowedContainerRuntimes(); len(allowed) > 0 && req.GetContainerRuntime() != "" && !slices.Contains(allowed, req.GetContainerRuntime()) {
		return &pb.PrepareRuntimeResponse{Accepted: false, Message: "container runtime is disallowed by policy"}
	}
	provisioners := k.sandboxProvisioners()
	if len(provisioners) == 0 {
		return &pb.PrepareRuntimeResponse{Accepted: false, Message: "no sandbox provisioner registered"}
	}
	provReq := spi.SandboxProvisionRequest{
		RuntimeID:        req.GetRuntimeId(),
		ContainerImage:   image,
		ContainerRuntime: strings.TrimSpace(req.GetContainerRuntime()),
		Count:            int(req.GetCount()),
		TTL:              time.Duration(req.GetTtlSeconds()) * time.Second,
		PullIfMissing:    req.GetPullIfMissing(),
	}
	result, err := provisioners[0].Provision(ctx, provReq)
	if err != nil {
		slog.Warn("sandbox provisioning failed", "runtime_id", req.GetRuntimeId(), "error", err)
		return &pb.PrepareRuntimeResponse{Accepted: false, Message: err.Error()}
	}
	return &pb.PrepareRuntimeResponse{
		Accepted:      result.Accepted,
		PreparedCount: int32(result.PreparedCount),
		Message:       result.Message,
	}
}

// ProbeRuntimesWithSandboxes probes local runtimes and enriches descriptors
// with runtimes discovered inside configured sandbox images.
func (k *Kernel) ProbeRuntimesWithSandboxes(ctx context.Context, level pb.ProbeLevel, filterIDs []string) ([]*pb.RuntimeDescriptor, error) {
	runtimes, err := k.runtimes.ProbeAll(ctx, level, filterIDs)
	if err != nil {
		return nil, err
	}
	return k.EnrichSandboxRuntimes(ctx, runtimes), nil
}

// EnrichSandboxRuntimes tags host execution targets and merges container-image
// probe findings from registered sandbox provisioners.
func (k *Kernel) EnrichSandboxRuntimes(ctx context.Context, runtimes []*pb.RuntimeDescriptor) []*pb.RuntimeDescriptor {
	if len(runtimes) == 0 {
		return runtimes
	}
	out := make([]*pb.RuntimeDescriptor, len(runtimes))
	byID := make(map[string]*pb.RuntimeDescriptor, len(runtimes))
	ids := make([]string, 0, len(runtimes))
	for i, desc := range runtimes {
		cloned := proto.CloneOf(desc)
		if cloned.GetInstalled() && !slices.Contains(cloned.ExecutionTargets, "host") {
			cloned.ExecutionTargets = append(cloned.ExecutionTargets, "host")
		}
		out[i] = cloned
		byID[cloned.GetRuntimeId()] = cloned
		if drv, ok := k.runtimes.Get(cloned.GetRuntimeId()); ok && spi.SupportsSandbox(drv) {
			ids = append(ids, cloned.GetRuntimeId())
		}
	}
	if len(ids) == 0 {
		return out
	}
	_, bundle := k.hybridSnapshot()
	for _, prov := range k.sandboxProvisioners() {
		images := collectProbeImages(prov, bundle)
		for _, image := range images {
			probes, err := prov.ProbeImageRuntimes(ctx, image, ids)
			if err != nil {
				continue
			}
			for _, probe := range probes {
				desc := byID[probe.RuntimeID]
				if desc == nil || !probe.Installed {
					continue
				}
				if !slices.Contains(desc.ExecutionTargets, "container") {
					desc.ExecutionTargets = append(desc.ExecutionTargets, "container")
				}
				if !desc.Installed {
					desc.Installed = true
					if desc.Version == "" {
						desc.Version = probe.Version
					}
					if desc.ExecutablePath == "" {
						desc.ExecutablePath = probe.Executable
					}
				}
				if desc.SandboxImageDigest == "" && probe.ImageDigest != "" {
					desc.SandboxImageDigest = probe.ImageDigest
				}
			}
		}
	}
	return out
}

func collectProbeImages(prov spi.SandboxProvisioner, bundle *pb.CapabilityBundle) []string {
	var images []string
	add := func(img string) {
		img = strings.TrimSpace(img)
		if img != "" && !slices.Contains(images, img) {
			images = append(images, img)
		}
	}
	add(prov.DefaultSandboxImage())
	for _, profile := range bundle.GetSandboxImages() {
		add(profile.GetImage())
	}
	return images
}

func (k *Kernel) closeSandboxes(ctx context.Context) {
	for _, prov := range k.sandboxProvisioners() {
		if err := prov.CloseSandboxes(ctx); err != nil {
			slog.Warn("close standby sandboxes failed", "error", err)
		}
	}
}
