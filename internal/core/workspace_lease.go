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

func workspaceWriteKey(ctx context.Context, provider spi.WorkspaceProvider, spec *pb.WorkspaceSpec, r *Redactor) (string, error) {
	keyer, ok := provider.(spi.WorkspaceWriteKeyer)
	if !ok {
		return "", nil
	}
	key, err := keyer.WriteConflictKey(ctx, spec)
	if err != nil {
		return "", fmt.Errorf("%w: resolve workspace write key: %w", ErrWorkspacePrecondition, scrubAgentOpenError(r, err))
	}
	return key, nil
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
