package core

import (
	"context"
	"errors"
	"fmt"
	"hash/maphash"
	"sync"
	"sync/atomic"
	"time"

	"agentd.dev/agentd/internal/spi"
	agentdv1 "agentd.dev/agentd/sdk/go/agentd/v1"
	"google.golang.org/protobuf/types/known/timestamppb"
)

type activeRun struct {
	scopeToken            string
	broker                spi.AgentBrokerSession
	skills                *spi.MaterializedSkills
	prepared              spi.PreparedWorkspace
	workspaceLease        *workspaceLease
	snapshotBeforeCleanup snapshotCleanupConfig
	hookContext           *agentdv1.HookRunContext
	runID                 string
	sessionID             string
	runtimeID             string
	streamID              string
	leaseEpoch            int64 // protected by the kernel's per-run lock
	origin                agentdv1.RunOrigin
	record                spi.RunRecord
	session               spi.RuntimeSession
	workspace             spi.WorkspaceProvider
	redactor              *Redactor
	deadline              time.Time
	watchdog              runWatchdog
	outputSchema          *outputSchema
	strictOutputSchema    bool
	workspaceSummary      *agentdv1.WorkspaceSummary
	appliedSkills         []*agentdv1.SkillReceipt
	skillCachePaths       []string
	inputs                inputQueue
	interactions          map[string]bool
	interactionSlots      atomic.Int32
	interactionCalls      atomic.Int32

	closeAfterTurn bool
	turnIdle       bool
	pendingTurns   int
	delivering     int

	commandMu     sync.Mutex
	stopMu        sync.Mutex
	cancelCommand context.CancelFunc
	intent        runStop
	stop          chan struct{}
	done          chan struct{}
	cleanup       agentdv1.CleanupState
	finishErr     error
}

type runStop struct {
	cancelled bool
	timedOut  bool
	fenced    bool
	abort     bool
	force     bool
	reason    string
	failure   *agentdv1.FailureDetail
}

func (s runStop) hasOutcome() bool {
	return s.cancelled || s.timedOut || s.failure != nil
}

func (ar *activeRun) requestStop(intent runStop) {
	ar.stopMu.Lock()
	defer ar.stopMu.Unlock()
	ar.requestStopLocked(intent)
}

func (ar *activeRun) requestStopLocked(intent runStop) {
	if intent.failure != nil {
		select {
		case <-ar.stop:
			return
		default:
		}
	}
	if intent.fenced || (intent.hasOutcome() && !ar.intent.fenced && !ar.intent.hasOutcome()) {
		ar.intent = intent
	}
	ar.intent.force = ar.intent.force || intent.force
	select {
	case <-ar.stop:
	default:
		close(ar.stop)
		if ar.cancelCommand != nil {
			ar.cancelCommand()
		}
	}
}

func (ar *activeRun) beginCommand(ctx context.Context) (context.Context, func()) {
	ar.stopMu.Lock()
	defer ar.stopMu.Unlock()
	select {
	case <-ar.stop:
		return ctx, nil
	default:
		commandCtx, cancel := context.WithCancel(ctx)
		ar.cancelCommand = cancel
		return commandCtx, func() {
			ar.stopMu.Lock()
			ar.cancelCommand = nil
			ar.stopMu.Unlock()
			cancel()
		}
	}
}

func (ar *activeRun) stopReason() runStop {
	ar.stopMu.Lock()
	defer ar.stopMu.Unlock()
	return ar.intent
}

func (ar *activeRun) closeSession() {
	ar.commandMu.Lock()
	defer ar.commandMu.Unlock()
	intent := ar.stopReason()
	if intent.abort {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		_ = ar.session.Abort(ctx, intent.reason)
		cancel()
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	ar.cleanup = ar.session.Close(ctx, ar.stopReason().force)
}

func (k *Kernel) activeRun(runID string) *activeRun {
	k.mu.RLock()
	defer k.mu.RUnlock()
	return k.activeRuns[runID]
}

func (k *Kernel) runLock(runID string) *sync.Mutex {
	return &k.runLocks[maphash.String(k.lockSeed, runID)%uint64(len(k.runLocks))]
}

// FenceRun retires this daemon's lease. RPCs tied to a known epoch pass it to
// keep a late response from stopping a replacement run.
func (k *Kernel) FenceRun(ctx context.Context, runID string, epoch ...int64) error {
	lock := k.runLock(runID)
	lock.Lock()
	ar := k.activeRun(runID)
	if ar != nil {
		matches := ar.leaseEpoch > 0 && (len(epoch) == 0 || epoch[0] == ar.leaseEpoch)
		if matches {
			ar.requestStop(runStop{fenced: true, force: true})
		}
		lock.Unlock()
		if matches {
			return waitForRun(ctx, ar)
		}
		return nil
	}
	defer lock.Unlock()
	rec, err := k.store.GetRun(ctx, runID)
	if errors.Is(err, spi.ErrRunNotFound) {
		return nil
	}
	if err != nil {
		return err
	}
	if rec.LeaseEpoch == 0 || (len(epoch) > 0 && epoch[0] != rec.LeaseEpoch) {
		return nil
	}
	return k.fenceStoredRun(ctx, rec)
}

func (k *Kernel) fenceStoredRun(ctx context.Context, rec spi.RunRecord) error {
	seq, _, err := k.store.GetStreamCursor(ctx, rec.StreamID)
	if err != nil {
		return err
	}
	event, err := k.terminalEvent(ctx, rec, seq)
	if err != nil || event.GetFailure().GetCode() == agentdv1.FailureCode_FAILURE_CODE_FENCING_REJECTED {
		return err
	}
	report := &agentdv1.CompleteRunRequest{
		TerminalState: agentdv1.RunState_RUN_STATE_FAILED, CleanupState: rec.CleanupState,
		NativeSessionHandle: rec.NativeSessionHandle, Usage: event.GetUsage(),
		Failure: fencingFailure(), CompletedAt: timestamppb.Now(),
	}
	terminal, err := k.persistTerminal(ctx, rec, report, seq, true, nil)
	if terminal != nil {
		k.broadcast(rec.StreamID)
	}
	return err
}

func waitForRun(ctx context.Context, ar *activeRun) error {
	select {
	case <-ar.done:
		return ar.finishErr
	case <-ctx.Done():
		return ctx.Err()
	}
}

// UpdateLeaseEpoch keeps the durable WAL and pending terminal on the epoch
// returned by RenewLease, including a terminal persisted during the RPC.
func (k *Kernel) UpdateLeaseEpoch(ctx context.Context, runID string, previous, current int64) error {
	if previous <= 0 || current <= previous {
		return nil
	}
	lock := k.runLock(runID)
	lock.Lock()
	defer lock.Unlock()
	ar := k.activeRun(runID)
	if ar != nil && (ar.leaseEpoch != previous || ar.stopReason().fenced) {
		return nil
	}
	if err := k.store.RenewRunLease(ctx, runID, previous, current); err != nil {
		return err
	}
	if ar != nil {
		ar.leaseEpoch = current
		ar.record.LeaseEpoch = current
	}
	return nil
}

func (k *Kernel) launchRun(ctx context.Context, spec *agentdv1.RunSpec, leaseEpoch int64, previous spi.RunRecord, found bool, policy HybridPolicy, guard *agentdv1.PolicyGuardrails, redactor *Redactor, provider spi.WorkspaceProvider, lease *workspaceLease, schema *outputSchema) (response *agentdv1.StartRunResponse, err error) {
	defer func() {
		if err != nil {
			lease.release()
		}
	}()
	if err := k.reserveRun(ctx, spec.GetRunId(), originForEpoch(leaseEpoch), policy); err != nil {
		return nil, err
	}
	defer func() {
		k.mu.Lock()
		delete(k.openingRuns, spec.GetRunId())
		k.mu.Unlock()
	}()
	if found {
		if err := k.fenceStoredRun(ctx, previous); err != nil {
			return nil, err
		}
	}
	return k.openRun(ctx, spec, leaseEpoch, previous.StreamID, policy, guard, redactor, provider, lease, schema)
}

func (k *Kernel) openRun(ctx context.Context, spec *agentdv1.RunSpec, leaseEpoch int64, previousStream string, policy HybridPolicy, guard *agentdv1.PolicyGuardrails, redactor *Redactor, provider spi.WorkspaceProvider, lease *workspaceLease, schema *outputSchema) (*agentdv1.StartRunResponse, error) {
	drv, ok := k.runtimes.Get(spec.GetRuntimeId())
	if !ok {
		return nil, fmt.Errorf("%w: %q", ErrRuntimeNotRegistered, spec.GetRuntimeId())
	}
	var prepared spi.PreparedWorkspace
	ownsWorkspace := false
	snapshot := workspaceSnapshotPolicy(spec, guard)
	if provider != nil {
		var err error
		prepared, err = k.prepareRunWorkspace(ctx, spec, provider, lease, originForEpoch(leaseEpoch), policy, guard, redactor)
		if err != nil {
			return nil, err
		}
		ownsWorkspace = true
		defer func() {
			if ownsWorkspace {
				record := spi.RunRecord{RunID: spec.GetRunId(), SessionID: spec.GetSessionId(), Workdir: prepared.Path}
				k.cleanupWorkspace(ctx, provider, record, prepared, agentdv1.RunState_RUN_STATE_FAILED, snapshot, redactor)
			}
		}()
		if lease.tryAcquire(prepared.WriteConflictKey) != nil {
			return nil, workspaceBusyError(prepared.WriteConflictKey)
		}
		if err := k.trackWorktree(ctx, spec.GetRunId(), spec.GetSessionId(), prepared, artifactActive, snapshot); err != nil {
			return nil, fmt.Errorf("record managed workspace: %w", err)
		}
		if err := k.afterWorkspacePrepare(ctx, spec, prepared, originForEpoch(leaseEpoch), redactor); err != nil {
			return nil, err
		}
	}

	scopeToken, broker, err := k.openAgentScope(ctx, spec, redactor)
	ownsScope := true
	defer func() {
		if ownsScope {
			k.closeAgentScope(scopeToken, broker)
		}
	}()
	if err != nil {
		return nil, scrubAgentOpenError(redactor, err)
	}

	skills, skillCachePaths, err := k.materializeRunSkills(ctx, spec.GetSkills(), guard, redactor)
	ownsSkills := skills != nil
	defer func() {
		if ownsSkills {
			k.cleanupSkills(ctx, skills)
		}
	}()
	if err != nil {
		var rejected *PolicyError
		if errors.As(err, &rejected) {
			return nil, &PolicyError{Code: rejected.Code, Message: scrub(redactor, rejected.Message)}
		}
		return nil, fmt.Errorf("%w: %w", ErrWorkspacePrecondition, scrubAgentOpenError(redactor, err))
	}

	if err := k.trackSkills(ctx, spec, skills); err != nil {
		return nil, fmt.Errorf("record skill projection: %w", err)
	}

	sess, err := drv.OpenSession(ctx, spi.OpenRequest{
		Spec:            specWithProjectedSkills(spec),
		ResolvedWorkdir: prepared.Path,
		Host:            &sessionHost{redactor: redactor, bus: k.bus},
		Skills:          skills,
		ScratchDir:      k.scratchDir(),
		SessionStoreDir: k.sessionStoreDir(),
	})
	if err != nil {
		return nil, scrubAgentOpenError(redactor, err)
	}

	streamID := sess.StreamID()
	if streamID == "" || streamID == previousStream {
		streamID = mustUUIDv7()
	}
	started := time.Now()
	now := started.UTC()
	if err := k.store.CreateEventStream(ctx, streamID, "", spec.GetRunId(), spec.GetSessionId()); err != nil {
		sess.Close(context.WithoutCancel(ctx), true)
		return nil, fmt.Errorf("create event stream: %w", err)
	}
	record := spi.RunRecord{
		RunID:               spec.GetRunId(),
		SessionID:           spec.GetSessionId(),
		RuntimeID:           spec.GetRuntimeId(),
		StreamID:            streamID,
		LeaseEpoch:          leaseEpoch,
		State:               agentdv1.RunState_RUN_STATE_RUNNING,
		NativeSessionHandle: sess.NativeSessionHandle(),
		Workdir:             prepared.Path,
		StartedAt:           now,
		UpdatedAt:           now,
	}
	if err := k.store.UpsertRun(ctx, record); err != nil {
		sess.Close(context.WithoutCancel(ctx), true)
		return nil, fmt.Errorf("persist run: %w", err)
	}
	meta := spi.RunHybridMeta{
		RunID: record.RunID, WorkspaceGroup: spec.GetWorkspaceGroup(), AgentVisibility: spec.GetAgentVisibility(), Origin: originForEpoch(leaseEpoch),
		CollaborationMode: spec.GetCollaborationMode(), LocalSyncMode: spec.GetLocalSyncMode(),
		Model:          scrub(redactor, spec.GetModel()),
		CorrelationRef: scrubLabels(redactor, spec.GetCorrelationRef(), false),
		Metadata:       scrubLabels(redactor, spec.GetMetadata(), false),
		AppliedSkills:  skills.Receipts(),
	}
	for _, receipt := range meta.AppliedSkills {
		// Only caller-supplied receipt fields can contain credentials.
		receipt.Name = scrub(redactor, receipt.GetName())
		receipt.Version = scrub(redactor, receipt.GetVersion())
	}
	if provider != nil {
		meta.WorkspaceSummary = workspaceSummary(spec.GetWorkspace(), prepared, redactor)
	}
	if err := k.store.UpsertRunHybridMeta(ctx, meta); err != nil {
		cleanup := sess.Close(context.WithoutCancel(ctx), true)
		report := &agentdv1.CompleteRunRequest{
			TerminalState: agentdv1.RunState_RUN_STATE_FAILED, CleanupState: cleanup,
			NativeSessionHandle: record.NativeSessionHandle, CompletedAt: timestamppb.Now(),
			Failure: &agentdv1.FailureDetail{
				Code: agentdv1.FailureCode_FAILURE_CODE_INTERNAL, Message: "failed to persist run hybrid metadata",
			},
		}
		persistCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		_, finishErr := k.persistTerminal(persistCtx, record, report, 0, false, nil)
		return nil, errors.Join(fmt.Errorf("persist run hybrid metadata: %w", err), finishErr)
	}

	ar := &activeRun{
		scopeToken: scopeToken, broker: broker, skills: skills, skillCachePaths: skillCachePaths,
		appliedSkills: meta.AppliedSkills, workspaceSummary: meta.WorkspaceSummary,
		outputSchema: schema, strictOutputSchema: spec.GetStrictOutputSchema(),
		watchdog: runWatchdog{
			idle:           time.Duration(spec.GetIdleTimeoutSeconds()) * time.Second,
			toolIdle:       time.Duration(spec.GetToolIdleTimeoutSeconds()) * time.Second,
			interactionTTL: time.Duration(spec.GetInteractionTimeoutSeconds()) * time.Second,
			lastRecord:     started, changed: make(chan struct{}, 1), resolved: make(chan struct{}, 1),
		},
		snapshotBeforeCleanup: snapshot, closeAfterTurn: spec.GetCloseAfterTurn(),
		runID: record.RunID, sessionID: record.SessionID, runtimeID: record.RuntimeID,
		streamID: streamID, leaseEpoch: leaseEpoch, origin: meta.Origin, record: record,
		session: sess, workspace: provider, prepared: prepared, workspaceLease: lease,
		hookContext: runHookContext(spec, meta.Origin), redactor: redactor, stop: make(chan struct{}), done: make(chan struct{}),
	}
	ownsSkills = false
	ar.hookContext.StreamId = streamID
	if duration := spec.GetMaxDurationSeconds(); duration > 0 {
		ar.deadline = started.Add(time.Duration(duration) * time.Second)
	}
	if input := inputWALRecord(spec.GetInputId(), spec.GetSender(), spec.GetPrompt(), spec.GetInputParts()); input != nil {
		ar.inputs.expect(input, spec.GetPrompt() == "").accepted = true
	}

	k.admission.Lock()
	if k.stopping {
		ar.requestStop(runStop{abort: true, cancelled: true, reason: "daemon shutting down"})
	}
	k.mu.Lock()
	delete(k.openingRuns, spec.GetRunId())
	k.activeRuns[spec.GetRunId()] = ar
	k.pumps[ar] = struct{}{}
	k.mu.Unlock()
	k.admission.Unlock()

	if k.bus != nil {
		k.bus.Publish(ctx, spi.Event{
			Kind:      spi.EventRunStarted,
			RunID:     ar.runID,
			SessionID: ar.sessionID,
			StreamID:  ar.streamID,
			RuntimeID: ar.runtimeID,
			State:     agentdv1.RunState_RUN_STATE_RUNNING,
		})
	}

	ownsWorkspace = false
	ownsScope = false
	k.wg.Go(func() { k.consumeSession(ar) })

	return &agentdv1.StartRunResponse{
		RunId:     spec.GetRunId(),
		SessionId: spec.GetSessionId(),
		StreamId:  streamID,
		State:     agentdv1.RunState_RUN_STATE_RUNNING,
	}, nil
}
