package core

import (
	"context"
	"log/slog"
	"os"
	"sync"
	"time"

	"agentd.dev/agentd/internal/spi"
	agentdv1 "agentd.dev/agentd/sdk/go/agentd/v1"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// Subscribe replays persisted WAL records after afterSeq and optionally follows
// live RecordEnvelope events for a stream until the run terminates or ctx ends.
func (k *Kernel) Subscribe(ctx context.Context, streamID string, afterSeq uint64, follow bool, emit func(*agentdv1.RecordEnvelope) error) error {
	return k.subscribe(ctx, streamID, afterSeq, follow, nil, emit)
}

// SubscribeScoped ties an authorized stream to the lifetime of the caller's token.
func (k *Kernel) SubscribeScoped(ctx context.Context, token, runID, streamID string, afterSeq uint64, follow bool, emit func(*agentdv1.RecordEnvelope) error) error {
	scope := k.lookupScopedToken(token)
	if scope.revoked == nil {
		return policyRejected("run token has expired")
	}
	streamID, err := k.ScopedStream(ctx, scope.principal, runID, streamID)
	if err != nil {
		return err
	}
	owner, err := k.store.GetStreamRunID(ctx, streamID)
	if err != nil {
		return err
	}
	return k.subscribe(ctx, streamID, afterSeq, follow, scope.revoked, func(rec *agentdv1.RecordEnvelope) error {
		if rec.GetRunId() != owner {
			return policyRejected("record is outside the caller's scope")
		}
		return emit(rec)
	})
}

func (k *Kernel) subscribe(ctx context.Context, streamID string, afterSeq uint64, follow bool, revoked <-chan struct{}, emit func(*agentdv1.RecordEnvelope) error) error {
	send := func(rec *agentdv1.RecordEnvelope) error {
		select {
		case <-revoked:
			return policyRejected("run token has expired")
		default:
			return emit(rec)
		}
	}

	var liveCh chan struct{}
	streamActive := false
	if follow {
		liveCh = make(chan struct{}, 1)
		k.mu.Lock()
		streamActive = k.streamActiveLocked(streamID)
		if streamActive {
			if k.subscribers[streamID] == nil {
				k.subscribers[streamID] = make(map[chan struct{}]struct{})
			}
			k.subscribers[streamID][liveCh] = struct{}{}
		}
		k.mu.Unlock()
		if streamActive {
			defer func() {
				k.mu.Lock()
				delete(k.subscribers[streamID], liveCh)
				if len(k.subscribers[streamID]) == 0 {
					delete(k.subscribers, streamID)
				}
				k.mu.Unlock()
			}()
		}
	}

	lastSent := afterSeq
	replay := func() error {
		for {
			batch, err := k.store.ListRecordsAfter(ctx, streamID, lastSent, 200)
			if err != nil {
				return err
			}
			for _, rec := range batch {
				if err := send(rec); err != nil {
					return err
				}
				lastSent = rec.GetSeq()
			}
			if len(batch) < 200 {
				return nil
			}
		}
	}
	if err := replay(); err != nil {
		return err
	}
	if !follow || !streamActive {
		return nil
	}

	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-revoked:
			return policyRejected("run token has expired")
		case _, ok := <-liveCh:
			if err := replay(); err != nil {
				return err
			}
			if !ok {
				return nil
			}
		}
	}
}

func (k *Kernel) streamActiveLocked(streamID string) bool {
	for ar := range k.pumps {
		if ar.streamID == streamID {
			return true
		}
	}
	return false
}

func (k *Kernel) closeSubscribersLocked(streamID string) {
	subs := k.subscribers[streamID]
	for ch := range subs {
		close(ch)
	}
	delete(k.subscribers, streamID)
}

func (k *Kernel) consumeSession(ar *activeRun) {
	defer func() {
		k.mu.Lock()
		delete(k.pumps, ar)
		k.closeSubscribersLocked(ar.streamID)
		close(ar.done)
		k.mu.Unlock()
	}()
	defer k.closeAgentScope(ar.scopeToken, ar.broker)
	interactionCtx, cancelInteractions := context.WithCancel(context.Background())
	defer cancelInteractions()
	events := ar.session.Events()
	var closer sync.WaitGroup
	closed := make(chan struct{})
	closer.Go(func() {
		defer close(closed)
		ar.waitForStop()
		cancelInteractions()
		ar.closeSession()
	})

	bg := context.Background()
	outcome := runOutcome{}
	if ar.outputSchema != nil {
		outcome.summaryLimit = maxStructuredSummaryBytes
	}
	var seq uint64
	rootTurnsSeen := 0
	persist := func(rec *agentdv1.RecordEnvelope) {
		rec = proto.CloneOf(rec)
		rec.StreamId, rec.RunId, rec.SessionId = ar.streamID, ar.runID, ar.sessionID
		rec.Seq = seq + 1
		if rec.GetObservedAt() == nil {
			rec.ObservedAt = timestamppb.Now()
		}
		control := rec.GetControlEvent()
		semantic := rec.GetSemanticEvent()
		semanticKind, toolCallID := semantic.GetKind(), semantic.GetToolCallId()
		requestID := control.GetInteraction().GetRequestId()
		var pending *interactionDeadline
		var fresh bool
		switch control.GetKind() {
		case agentdv1.ControlEventKind_CONTROL_EVENT_KIND_INTERACTION_REQUESTED:
			pending, fresh = ar.watchdog.prepareInteraction(control.GetInteraction(), time.Now())
		case agentdv1.ControlEventKind_CONTROL_EVENT_KIND_INTERACTION_RESOLVED:
			ar.watchdog.resolveInteraction(requestID)
		}
		k.redactRecord(bg, ar.redactor, rec)
		outcome.observe(rec)
		if outcome.writeErr == nil {
			if err := k.store.AppendRecord(bg, rec); err != nil {
				outcome.writeErr = err
				ar.requestStop(runStop{force: true})
			} else {
				seq = rec.GetSeq()
				ar.watchdog.recordPersisted(semanticKind, toolCallID)
				if fresh {
					k.watchInteraction(interactionCtx, ar, requestID, pending)
				}
				k.evaluateInteraction(interactionCtx, ar, rec.GetControlEvent(), requestID)
				k.publishRecord(bg, ar, rec)
			}
		}
		if len(rec.GetAgentPath()) == 0 {
			switch rec.GetControlEvent().GetKind() {
			case agentdv1.ControlEventKind_CONTROL_EVENT_KIND_TURN_STARTED:
				rootTurnsSeen++
				ar.stopMu.Lock()
				ar.turnIdle = false
				if rootTurnsSeen > 1 && ar.pendingTurns > 0 {
					ar.pendingTurns--
				}
				ar.stopMu.Unlock()
			case agentdv1.ControlEventKind_CONTROL_EVENT_KIND_TURN_ENDED:
				ar.stopMu.Lock()
				ar.turnIdle = true
				ar.warmTurn = rec.GetControlEvent().GetRunState() == agentdv1.RunState_RUN_STATE_SUCCEEDED
				if ar.closeAfterTurn && ar.delivering == 0 && ar.pendingTurns == 0 {
					ar.requestStopLocked(runStop{reason: "turn completed"})
				}
				ar.stopMu.Unlock()
			}
		}
		if runtimeTerminalState(rec.GetControlEvent().GetRunState()) &&
			rec.GetControlEvent().GetKind() == agentdv1.ControlEventKind_CONTROL_EVENT_KIND_RUN_TERMINAL {
			ar.requestStop(runStop{})
		}
	}
	flushInputs := func() {
		for _, input := range ar.inputs.takeAccepted() {
			persist(input)
		}
	}
	consume := func(rec *agentdv1.RecordEnvelope) {
		if rec == nil {
			return
		}
		control := rec.GetControlEvent().GetKind()
		switch {
		case rec.GetSemanticEvent().GetKind() == agentdv1.SemanticEventKind_SEMANTIC_EVENT_KIND_USER_INPUT,
			control == agentdv1.ControlEventKind_CONTROL_EVENT_KIND_INTERACTION_RESOLVED:
			if rec = ar.inputs.consumeEcho(rec); rec == nil {
				return
			}
		case control != agentdv1.ControlEventKind_CONTROL_EVENT_KIND_SESSION_OPENED:
			flushInputs()
		}
		persist(rec)
	}

drain:
	for {
		select {
		case rec, ok := <-events:
			if !ok {
				ar.requestStop(runStop{})
				break drain
			}
			consume(rec)
		case <-ar.watchdog.resolved:
			flushInputs()
		case <-closed:
			if ar.parked {
				for rec := range events {
					consume(rec)
				}
				break drain
			}
			// Close may finish while records are still buffered, or the driver may
			// leave its events channel open. Persist everything already emitted.
			for {
				select {
				case rec, ok := <-events:
					if !ok {
						break drain
					}
					consume(rec)
				default:
					break drain
				}
			}
		}
	}
	closer.Wait()
	ar.watchdog.workers.Wait()
	flushInputs()

	lock := k.runLock(ar.runID)
	lock.Lock()
	defer lock.Unlock()
	k.revokeAgentScope(ar.scopeToken)
	if broker, ok := ar.broker.(spi.AgentBrokerRevoker); ok {
		broker.Revoke()
	}
	report := outcome.report(ar)
	report.RecoveryHandoff.LastSeq = seq
	if workspace := ar.inspectWorkspace(bg); workspace != nil {
		report.WorkspaceSummary = workspace
		report.WorkspaceBranch, report.WorkspaceHeadSha = workspace.GetCheckoutBranch(), workspace.GetHeadSha()
		info, err := os.Stat(ar.record.Workdir)
		report.RecoveryHandoff.WorkspaceExists = err == nil && info.IsDir()
		fillHandoffDiff(report.RecoveryHandoff, workspace.GetDiffStats())
	}
	defer ar.workspaceLease.release()
	if !ar.parked {
		defer k.cleanupSkills(bg, ar.skills)
		if ar.warm != nil {
			defer closeWarmBridge(ar.warm.bridge)
		}
	}
	if workspace, ok := ar.workspace.(spi.RunWorkspaceProvider); ok {
		ctx, cancel := context.WithTimeout(bg, 10*time.Second)
		if err := workspace.Cleanup(ctx, ar.sessionID, ar.prepared); err != nil {
			report.CleanupState = agentdv1.CleanupState_CLEANUP_STATE_UNKNOWN
			slog.Warn("run workspace cleanup failed", "run_id", ar.runID)
		}
		cancel()
	} else {
		defer k.cleanupWorkspace(bg, ar.workspace, ar.record, ar.prepared, report.GetTerminalState(), ar.snapshotBeforeCleanup, ar.redactor)
	}
	terminal, err := k.finishSessionRun(bg, ar, report, seq)
	ar.finishErr = err
	if err != nil {
		slog.Error("persist run terminal", "run_id", ar.runID, "err", err)
	}
	if terminal == nil {
		return
	}
	k.publishRecord(bg, ar, terminal)
	if k.bus != nil {
		k.bus.Publish(bg, spi.Event{
			Kind: spi.EventRunCompleted, RunID: ar.runID, SessionID: ar.sessionID,
			StreamID: ar.streamID, RuntimeID: ar.runtimeID, State: report.GetTerminalState(),
		})
	}
	k.afterRunCompleted(bg, ar)
}

func (k *Kernel) redactRecord(ctx context.Context, redactor *Redactor, rec *agentdv1.RecordEnvelope) {
	_ = redactor.Process(ctx, rec)
	if len(k.hooks) == 0 {
		return
	}
	for _, hook := range k.hooks {
		_ = hook.Process(ctx, rec)
	}
	_ = redactor.Process(ctx, rec)
}

func (k *Kernel) publishRecord(ctx context.Context, ar *activeRun, rec *agentdv1.RecordEnvelope) {
	k.broadcast(ar.streamID)
	if k.bus != nil {
		k.bus.Publish(ctx, spi.Event{
			Kind: spi.EventRecordAppended, RunID: ar.runID, SessionID: ar.sessionID,
			StreamID: ar.streamID, RuntimeID: ar.runtimeID, Seq: rec.GetSeq(),
		})
	}
}

func (k *Kernel) broadcast(streamID string) {
	k.mu.RLock()
	subs := k.subscribers[streamID]
	for ch := range subs {
		select {
		case ch <- struct{}{}:
		default:
			// The pending notification replays every record persisted so far.
		}
	}
	k.mu.RUnlock()
}
