package core

import (
	"context"
	"errors"
	"reflect"
	"slices"
	"time"

	"agentd.dev/agentd/internal/spi"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
)

const (
	maxPreparedProcesses = 2
	preparationTimeout   = 15 * time.Second
	preparedIdle         = 90 * time.Second
	preparationJoinLimit = 2 * time.Second
)

type pendingProcess struct {
	driver spi.RuntimeDriver
	cancel context.CancelFunc
	offer  chan spi.PreparedProcess
	touch  chan struct{}
}

type allowPreparedKey struct{}

// WithPreparedProcess is a local launch hint, separate from the durable run
// spec and its idempotency digest.
func WithPreparedProcess(ctx context.Context) context.Context {
	return context.WithValue(ctx, allowPreparedKey{}, true)
}

func runtimePermitted(guard *pb.PolicyGuardrails, id string) bool {
	return !slices.Contains(guard.GetDeniedRuntimes(), id) &&
		(len(guard.GetAllowedRuntimes()) == 0 || slices.Contains(guard.GetAllowedRuntimes(), id))
}

// PrepareRuntime accepts a bounded, best-effort hint. No prompt, directory,
// user credentials or per-run settings are accepted before run admission.
func (k *Kernel) PrepareRuntime(ctx context.Context, id string) bool {
	if ctx.Err() != nil || id == "" {
		return false
	}
	driver, ok := k.runtimes.Get(id)
	if !ok || driver.Source() != "builtin" || !reflect.ValueOf(driver).Comparable() {
		return false
	}
	preparer, ok := driver.(spi.ProcessPreparer)
	if !ok || !preparer.SupportsProcessPreparation() {
		return false
	}
	_, bundle := k.hybridSnapshot()
	if !runtimePermitted(bundle.GetPolicy(), id) || platformModelProvider(bundle, id) != nil {
		return false
	}
	// A parked process isn't a run startup. Track its lifetime during
	// shutdown without blocking unrelated workspace maintenance while idle.
	k.admission.Lock()
	defer k.admission.Unlock()
	if k.stopping || k.pruning {
		return false
	}
	if entry := k.preparing[id]; entry != nil {
		if entry.driver != driver {
			return false
		}
		// Coalesce repeated intent without creating a second process.
		select {
		case entry.touch <- struct{}{}:
		default:
		}
		return true
	}
	if len(k.preparing) >= maxPreparedProcesses {
		return false
	}
	if k.preparing == nil {
		k.preparing = make(map[string]*pendingProcess)
	}
	lifetime, cancel := context.WithCancel(context.Background())
	entry := &pendingProcess{
		driver: driver, cancel: cancel, offer: make(chan spi.PreparedProcess), touch: make(chan struct{}, 1),
	}
	k.preparing[id] = entry
	k.wg.Go(func() {
		defer cancel()
		entry.prepare(lifetime, preparer, k.scratchDir(), preparedIdle)
		k.admission.Lock()
		delete(k.preparing, id)
		close(entry.offer)
		k.admission.Unlock()
	})
	return true
}

func (p *pendingProcess) prepare(ctx context.Context, preparer spi.ProcessPreparer, scratch string, ttl time.Duration) {
	startup, cancel := context.WithTimeout(ctx, preparationTimeout)
	process, err := preparer.PrepareProcess(startup, scratch)
	cancel()
	if err != nil || ctx.Err() != nil || process == nil {
		if process != nil {
			process.Discard()
		}
		return
	}
	timer := time.NewTimer(ttl)
	defer timer.Stop()
	for {
		select {
		case p.offer <- process:
			return // exactly one recipient takes ownership
		case <-p.touch:
			timer.Reset(ttl)
			continue
		case <-timer.C:
		case <-ctx.Done():
		}
		process.Discard()
		return
	}
}

func canPrepareRun(req spi.OpenRequest) bool {
	spec := req.Spec
	ws := spec.GetWorkspace()
	return (ws.GetMode() == pb.WorkspaceMode_WORKSPACE_MODE_EPHEMERAL || ws.GetMode() == pb.WorkspaceMode_WORKSPACE_MODE_GIT_WORKTREE) &&
		req.ResolvedWorkdir != "" && !hasWorkspaceRestore(ws) && len(ws.GetEnvVars()) == 0 &&
		spec.GetNativeSessionHandle() == "" && !spec.GetForkSession() && spec.GetForkAnchor() == "" &&
		!spec.GetCloseAfterTurn() && spec.GetWarmIdleSeconds() == 0 &&
		spec.GetCollaborationMode() == localOnly && spec.GetAgentVisibility() <= visibilityOff &&
		spi.EffectiveUserQuestionsMode(spec) == "host" && spec.GetUserConfigurationMode() != "exclude" &&
		spec.GetModelProvider() == nil && len(spec.GetRunCredentials()) == 0 &&
		len(spec.GetMcpServers()) == 0 && len(spec.GetSkills()) == 0 && len(req.Skills.Receipts()) == 0
}

func (k *Kernel) openPrepared(ctx context.Context, driver spi.RuntimeDriver, req spi.OpenRequest, origin pb.RunOrigin) (spi.RuntimeSession, error) {
	if ctx.Value(allowPreparedKey{}) != true || origin != originLocal || !canPrepareRun(req) {
		return nil, nil
	}
	k.admission.Lock()
	entry := k.preparing[driver.ID()]
	k.admission.Unlock()
	if entry == nil || entry.driver != driver {
		return nil, nil
	}
	// A send may overtake initialization. Share normal startup work, but
	// never put the full speculative startup timeout on the send path.
	wait := time.NewTimer(preparationJoinLimit)
	defer wait.Stop()
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-wait.C:
		entry.cancel()
		return nil, nil
	case process := <-entry.offer:
		if process == nil {
			return nil, nil
		}
		if err := ctx.Err(); err != nil {
			process.Discard()
			return nil, err
		}
		session, err := process.OpenSession(ctx, req)
		if err != nil {
			process.Discard()
			if errors.Is(err, spi.ErrWarmUnavailable) {
				return nil, nil
			}
		}
		return session, err
	}
}
