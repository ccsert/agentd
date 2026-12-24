package spi

import (
	"context"
	"errors"
	"fmt"
	"io"
	"slices"
	"sort"
	"sync"
	"time"

	agentdv1 "agentd.dev/agentd/sdk/go/agentd/v1"
)

// ErrWorkspaceBusy indicates another active run holds the exclusive write lease
// for the target workspace's canonical conflict key.
var ErrWorkspaceBusy = errors.New("workspace write lease held by another active run")

// PreparedWorkspace holds the resolved execution directory and optional Git or
// container sandbox metadata.
type PreparedWorkspace struct {
	BaseSHA          string
	ShadowGit        bool
	Driver           string
	Path             string
	Branch           string
	HeadSHA          string
	ManagedWT        bool
	CleanupPolicy    agentdv1.WorktreeCleanupPolicy
	DeleteBranch     bool
	ContainerID      string
	ContainerWorkdir string
	Sandbox          SandboxExecutor
	WriteConflictKey string
	// Opaque identity of the original remote and managed cache. Never a credential.
	RepositoryBinding string
}

// WorkspaceWriteKeyer is optionally implemented by WorkspaceProviders that can
// derive a canonical mutual-exclusion key before Prepare so conflicting runs
// serialize or fail fast without consuming execution concurrency slots.
type WorkspaceWriteKeyer interface {
	WriteConflictKey(ctx context.Context, spec *agentdv1.WorkspaceSpec) (string, error)
}

// WorkspaceSessionWriteKeyer lets a provider coordinate explicit session
// reuse before Prepare touches the directory. The key must match the one in
// PreparedWorkspace and be computable without creating the workspace.
type WorkspaceSessionWriteKeyer interface {
	SessionWriteConflictKey(ctx context.Context, sessionID string, spec *agentdv1.WorkspaceSpec) (string, error)
}

// WorkspaceProvider is the pluggable workspace/sandbox SPI (local_dir, git_worktree,
// and future docker / devcontainer / microvm providers) registered at startup.
type WorkspaceProvider interface {
	Name() string
	Mode() agentdv1.WorkspaceMode
	Prepare(ctx context.Context, sessionID string, spec *agentdv1.WorkspaceSpec) (PreparedWorkspace, error)
}

// RunWorkspaceProvider creates a fresh work directory per run and releases it
// before the run publishes its terminal cleanup state.
type RunWorkspaceProvider interface {
	WorkspaceProvider
	WorkspaceCleaner
	PrepareRun(ctx context.Context, runID string, spec *agentdv1.WorkspaceSpec) (PreparedWorkspace, error)
}

type WorkspaceDiffer interface {
	Diff(ctx context.Context, workdir string, includePatch bool, maxPatchBytes int) (*agentdv1.GetRunDiffResponse, error)
}

// WorkspaceSnapshottable is optionally implemented by workspace providers
// that can export and restore their workspace state as a stream.
type WorkspaceSnapshottable interface {
	ExportSnapshot(ctx context.Context, workdir string, w io.Writer) (SnapshotManifest, error)
	RestoreSnapshot(ctx context.Context, dstDir string, r io.Reader, manifest SnapshotManifest, opts SnapshotRestoreOptions) (PreparedWorkspace, error)
}

type WorkspaceMerger interface {
	CheckMerge(ctx context.Context, workdirs []string, targetBaseRef string, applyToLocalPath bool) (*agentdv1.CheckMergeWorkspacesResponse, error)
}

// WorkspaceCleaner optionally releases resources allocated during Prepare.
type WorkspaceCleaner interface {
	Cleanup(ctx context.Context, sessionID string, prepared PreparedWorkspace) error
}

// GuardedWorkspaceCleaner verifies the original base, unchanged branch and
// ignored files under the same locks used to remove the worktree.
type GuardedWorkspaceCleaner interface {
	WorkspaceRunCleaner
	SupportsGuardedCleanup() bool
}

type WorkspaceCleanupOptions struct {
	RequireUnchanged bool
	DeleteBranch     bool
	Force            bool
}

type WorkspaceCleanupResult struct {
	Cleaned       bool
	BranchDeleted bool
	Message       string
}

// WorkspaceRunCleaner controls cleanup of a managed worktree after a run.
type WorkspaceRunCleaner interface {
	CleanupRunWorkspace(ctx context.Context, sessionID string, prepared PreparedWorkspace, opts WorkspaceCleanupOptions) (WorkspaceCleanupResult, error)
}

// WorkspaceInspector is optionally implemented by WorkspaceProviders that can
// report final VCS metadata (branch, head SHA, and safe ref) at run completion.
type WorkspaceInspector interface {
	Inspect(ctx context.Context, path string) (*agentdv1.WorkspaceSummary, error)
}

// WorkspaceRepoCacheLister is optionally implemented by WorkspaceProviders that
// maintain local repository caches visible to managed artifact inventory.
type WorkspaceRepoCacheLister interface {
	ListRepoCaches(ctx context.Context) ([]ManagedArtifactRecord, error)
}

// WorkspaceRepoCachePruner is optionally implemented by WorkspaceProviders that
// support TTL-based reclamation of unreferenced local repository caches.
type WorkspaceRepoCachePruner interface {
	PruneRepoCaches(ctx context.Context, olderThan time.Duration, dryRun bool) (pruned, freedBytes int64, warnings []string, err error)
}

// WorkspaceRegistry resolves a WorkspaceSpec dynamically to a registered provider
// without hardcoding workspace branches in internal/core.
type WorkspaceRegistry struct {
	mu          sync.RWMutex
	byMode      map[agentdv1.WorkspaceMode][]WorkspaceProvider
	byName      map[string]WorkspaceProvider
	defaultMode agentdv1.WorkspaceMode
}

func NewWorkspaceRegistry(defaultMode agentdv1.WorkspaceMode) *WorkspaceRegistry {
	return &WorkspaceRegistry{
		byMode:      make(map[agentdv1.WorkspaceMode][]WorkspaceProvider),
		byName:      make(map[string]WorkspaceProvider),
		defaultMode: defaultMode,
	}
}

func (r *WorkspaceRegistry) Register(p WorkspaceProvider) error {
	return r.register(p, false)
}

func (r *WorkspaceRegistry) Upsert(p WorkspaceProvider) error {
	return r.register(p, true)
}

func (r *WorkspaceRegistry) register(p WorkspaceProvider, replace bool) error {
	if p == nil || p.Name() == "" {
		return fmt.Errorf("workspace provider and non-empty name are required")
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if old, exists := r.byName[p.Name()]; exists {
		if !replace {
			return fmt.Errorf("duplicate workspace provider %q", p.Name())
		}
		r.removeMode(old)
	}
	r.byName[p.Name()] = p
	if mode := p.Mode(); mode != agentdv1.WorkspaceMode_WORKSPACE_MODE_UNSPECIFIED && mode != agentdv1.WorkspaceMode_WORKSPACE_MODE_PLUGIN {
		r.byMode[mode] = append(r.byMode[mode], p)
	}
	return nil
}

func (r *WorkspaceRegistry) Unregister(name string) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	p, exists := r.byName[name]
	if exists {
		r.removeMode(p)
		delete(r.byName, name)
	}
	return exists
}

func (r *WorkspaceRegistry) removeMode(p WorkspaceProvider) {
	mode := p.Mode()
	providers := slices.DeleteFunc(r.byMode[mode], func(candidate WorkspaceProvider) bool {
		return candidate.Name() == p.Name()
	})
	if len(providers) == 0 {
		delete(r.byMode, mode)
	} else {
		r.byMode[mode] = providers
	}
}

func (r *WorkspaceRegistry) MustRegister(p WorkspaceProvider) {
	if err := r.Register(p); err != nil {
		panic(err)
	}
}

func (r *WorkspaceRegistry) Resolve(spec *agentdv1.WorkspaceSpec) (WorkspaceProvider, error) {
	if spec == nil {
		return nil, fmt.Errorf("workspace spec is required")
	}
	mode := spec.GetMode()
	r.mu.RLock()
	defer r.mu.RUnlock()
	if name := spec.GetPluginDriver(); name != "" {
		p, ok := r.byName[name]
		if !ok {
			return nil, fmt.Errorf("no workspace provider registered with name %q", name)
		}
		if mode != agentdv1.WorkspaceMode_WORKSPACE_MODE_UNSPECIFIED && p.Mode() != mode {
			return nil, fmt.Errorf("workspace provider %q does not support mode %s", name, mode)
		}
		return p, nil
	}
	if mode == agentdv1.WorkspaceMode_WORKSPACE_MODE_UNSPECIFIED {
		mode = r.defaultMode
	}
	if mode == agentdv1.WorkspaceMode_WORKSPACE_MODE_PLUGIN {
		return nil, fmt.Errorf("plugin_driver is required for mode %s", mode)
	}
	providers := r.byMode[mode]
	if len(providers) == 0 {
		return nil, fmt.Errorf("no workspace provider registered for mode %s", mode.String())
	}
	return providers[len(providers)-1], nil
}

func (r *WorkspaceRegistry) Names() []string {
	r.mu.RLock()
	defer r.mu.RUnlock()
	names := make([]string, 0, len(r.byName))
	for name := range r.byName {
		names = append(names, name)
	}
	sort.Strings(names)
	return names
}

// Providers returns all registered workspace providers in deterministic name order.
func (r *WorkspaceRegistry) Providers() []WorkspaceProvider {
	r.mu.RLock()
	defer r.mu.RUnlock()
	names := make([]string, 0, len(r.byName))
	for name := range r.byName {
		names = append(names, name)
	}
	sort.Strings(names)
	out := make([]WorkspaceProvider, 0, len(names))
	for _, name := range names {
		out = append(out, r.byName[name])
	}
	return out
}

type WorkspaceMergeApplier interface {
	ApplyMerge(ctx context.Context, workdirs []string, expectedMergedTreeSHA, targetBaseRef string) (*agentdv1.ApplyWorkspaceMergeResponse, error)
}

type WorkspacePruner interface {
	PruneOrphans(ctx context.Context, activeWorkdirs map[string]struct{}, olderThan time.Duration, dryRun bool) (pruned int64, freedBytes int64, warnings []string, err error)
}
