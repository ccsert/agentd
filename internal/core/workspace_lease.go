package core

import (
	"context"
	"fmt"

	"agentd.dev/agentd/internal/spi"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
)

// A startup owns its keys until the active run takes over or startup rolls back.
type workspaceLease struct {
	kernel *Kernel
	owner  string
	keys   []string
}

func workspaceBusyError(_ string) *PolicyError {
	return &PolicyError{
		Code: pb.FailureCode_FAILURE_CODE_WORKSPACE_BUSY, Err: spi.ErrWorkspaceBusy,
		Message: "workspace write lease is held by another active run",
	}
}

func workspaceWriteKey(ctx context.Context, provider spi.WorkspaceProvider, sessionID string, spec *pb.WorkspaceSpec, r *Redactor) (string, error) {
	var key string
	var err error
	if scoped, ok := provider.(spi.WorkspaceSessionWriteKeyer); ok && spec.GetReuseExistingWorktree() {
		key, err = scoped.SessionWriteConflictKey(ctx, sessionID, spec)
		if err == nil && key == "" {
			return "", fmt.Errorf("%w: missing session workspace write key", ErrWorkspacePrecondition)
		}
	} else if ordinary, ok := provider.(spi.WorkspaceWriteKeyer); ok {
		key, err = ordinary.WriteConflictKey(ctx, spec)
	}
	if err != nil {
		return "", fmt.Errorf("%w: resolve workspace write key: %w", ErrWorkspacePrecondition, scrubAgentOpenError(r, err))
	}
	return key, nil
}

// Cleanup, GC and push share the same write keys as startup. A Run lock by
// itself cannot serialize two different Runs that use the same directory.
func (k *Kernel) lockManagedWorkspace(ctx context.Context, provider spi.WorkspaceProvider, run spi.RunRecord) (*workspaceLease, error) {
	lease := &workspaceLease{kernel: k, owner: mustUUIDv7()}
	ws := &pb.WorkspaceSpec{Mode: provider.Mode(), ReuseExistingWorktree: true}
	var key string
	var err error
	switch keyer := provider.(type) {
	case spi.WorkspaceSessionWriteKeyer:
		key, err = keyer.SessionWriteConflictKey(ctx, run.SessionID, ws)
	case spi.WorkspaceWriteKeyer:
		ws.WorktreePath = run.Workdir
		key, err = keyer.WriteConflictKey(ctx, ws)
	default:
		return lease, nil
	}
	if err != nil || key == "" {
		return nil, fmt.Errorf("%w: cannot confirm managed workspace", ErrWorkspacePrecondition)
	}
	if lease.tryAcquire(key) != nil {
		return nil, workspaceBusyError(key)
	}
	return lease, nil
}

func ownsWorktree(current spi.ManagedArtifactRecord, run spi.RunRecord, driver string) bool {
	return current.Managed && current.Kind == artifactWorktree && current.RunID == run.RunID &&
		current.SessionID == run.SessionID && current.Driver == driver && current.Path == run.Workdir
}

// tryAcquire returns a notification to retry on contention. It never waits.
func (l *workspaceLease) tryAcquire(key string) <-chan struct{} {
	if key == "" {
		return nil
	}
	k := l.kernel
	k.mu.Lock()
	defer k.mu.Unlock()
	owner := k.workspaceLeases[key]
	if owner == l.owner {
		return nil
	}
	if owner != "" {
		if k.workspaceLeaseChanged[key] == nil {
			k.workspaceLeaseChanged[key] = make(chan struct{})
		}
		return k.workspaceLeaseChanged[key]
	}
	k.workspaceLeases[key] = l.owner
	l.keys = append(l.keys, key)
	return nil
}

func (l *workspaceLease) release() {
	if len(l.keys) == 0 {
		return
	}
	k := l.kernel
	k.mu.Lock()
	defer k.mu.Unlock()
	for _, key := range l.keys {
		delete(k.workspaceLeases, key)
		if changed := k.workspaceLeaseChanged[key]; changed != nil {
			close(changed)
			delete(k.workspaceLeaseChanged, key)
		}
	}
	l.keys = nil
}
