package spi

import (
	"context"
	"fmt"
	"sort"
	"sync"
	"time"

	agentdv1 "agentd.dev/agentd/sdk/go/agentd/v1"
)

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
	ContainerID      string
	ContainerWorkdir string
}

// WorkspaceProvider is the pluggable workspace/sandbox SPI (local_dir, git_worktree,
// and future docker / devcontainer / microvm providers) registered at startup.
type WorkspaceProvider interface {
	Name() string
	Mode() agentdv1.WorkspaceMode
	Prepare(ctx context.Context, sessionID string, spec *agentdv1.WorkspaceSpec) (PreparedWorkspace, error)
}

type WorkspaceDiffer interface {
	Diff(ctx context.Context, workdir string, includePatch bool, maxPatchBytes int) (*agentdv1.GetRunDiffResponse, error)
}

type WorkspaceMerger interface {
	CheckMerge(ctx context.Context, workdirs []string, targetBaseRef string, applyToLocalPath bool) (*agentdv1.CheckMergeWorkspacesResponse, error)
}

// WorkspaceCleaner optionally releases resources allocated during Prepare.
type WorkspaceCleaner interface {
	Cleanup(ctx context.Context, sessionID string, prepared PreparedWorkspace) error
}

// WorkspaceInspector is optionally implemented by WorkspaceProviders that can
// report final VCS metadata (branch, head SHA, and safe ref) at run completion.
type WorkspaceInspector interface {
	Inspect(ctx context.Context, path string) (*agentdv1.WorkspaceSummary, error)
}

// WorkspaceRegistry resolves a WorkspaceSpec dynamically to a registered provider
// without hardcoding workspace branches in internal/core.
type WorkspaceRegistry struct {
	mu          sync.RWMutex
	byMode      map[agentdv1.WorkspaceMode]WorkspaceProvider
	byName      map[string]WorkspaceProvider
	defaultMode agentdv1.WorkspaceMode
}

func NewWorkspaceRegistry(defaultMode agentdv1.WorkspaceMode) *WorkspaceRegistry {
	return &WorkspaceRegistry{
		byMode:      make(map[agentdv1.WorkspaceMode]WorkspaceProvider),
		byName:      make(map[string]WorkspaceProvider),
		defaultMode: defaultMode,
	}
}

func (r *WorkspaceRegistry) Register(p WorkspaceProvider) error {
	if p == nil || p.Name() == "" {
		return fmt.Errorf("workspace provider and non-empty name are required")
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if _, dup := r.byName[p.Name()]; dup {
		return fmt.Errorf("duplicate workspace provider %q", p.Name())
	}
	r.byName[p.Name()] = p
	if p.Mode() != agentdv1.WorkspaceMode_WORKSPACE_MODE_UNSPECIFIED && p.Mode() != agentdv1.WorkspaceMode_WORKSPACE_MODE_PLUGIN {
		r.byMode[p.Mode()] = p
	}
	return nil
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
	p, ok := r.byMode[mode]
	if !ok {
		return nil, fmt.Errorf("no workspace provider registered for mode %s", mode.String())
	}
	return p, nil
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

type WorkspaceMergeApplier interface {
	ApplyMerge(ctx context.Context, workdirs []string, expectedMergedTreeSHA, targetBaseRef string) (*agentdv1.ApplyWorkspaceMergeResponse, error)
}

type WorkspacePruner interface {
	PruneOrphans(ctx context.Context, activeWorkdirs map[string]struct{}, olderThan time.Duration, dryRun bool) (pruned int64, freedBytes int64, warnings []string, err error)
}
