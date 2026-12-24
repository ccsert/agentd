package core

import (
	"context"
	"crypto/sha256"
	"log/slog"
	"os"
	"sync"
	"time"

	"agentd.dev/agentd/internal/spi"
	agentdv1 "agentd.dev/agentd/sdk/go/agentd/v1"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

const (
	recordBatchSize   = 32
	recordBatchWindow = 10 * time.Millisecond
)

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
	// Keep only digests, not old prompts, actors or native IDs. The pump
	// owns this set and is the only writer of records for the stream.
	var settled map[[sha256.Size]byte]struct{}
	var seq uint64
	batchStore, _ := k.store.(spi.RecordBatchAppender)
	var batchBuffer [recordBatchSize]*agentdv1.RecordEnvelope
	batch := batchBuffer[:0]
	var flushBy time.Time
	writeFailed := func(err error) {
		outcome.writeErr = err
		ar.requestStop(runStop{force: true})
	}
	flush := func() {
		if len(batch) == 0 {
			return
		}
		if err := batchStore.AppendRecords(bg, batch); err != nil {
			writeFailed(err)
		} else {
			seq = batch[len(batch)-1].GetSeq()
			// Batched output contains no tool lifecycle or interaction changes.
			ar.watchdog.recordPersisted(agentdv1.SemanticEventKind_SEMANTIC_EVENT_KIND_UNSPECIFIED, "")
			for _, rec := range batch {
				k.publishRecord(bg, ar, rec)
			}
		}
		clear(batch)
		batch = batch[:0]
	}
	persist := func(rec *agentdv1.RecordEnvelope) {
		batchable := batchStore != nil && isBatchableOutput(rec)
		if !batchable {
			flush()
		}
		rec = proto.CloneOf(rec)
		rec.StreamId, rec.RunId, rec.SessionId = ar.streamID, ar.runID, ar.sessionID
		rec.Seq = seq + uint64(len(batch)) + 1
		if rec.GetObservedAt() == nil {
			rec.ObservedAt = timestamppb.Now()
		}
		control := rec.GetControlEvent()
		semantic := rec.GetSemanticEvent()
		semanticKind, toolCallID := semantic.GetKind(), semantic.GetToolCallId()
		requestID := control.GetInteraction().GetRequestId()
		if requestID != "" && (control.GetKind() == agentdv1.ControlEventKind_CONTROL_EVENT_KIND_INTERACTION_REQUESTED || control.GetKind() == agentdv1.ControlEventKind_CONTROL_EVENT_KIND_INTERACTION_RESOLVED) {
			id := sha256.Sum256([]byte(requestID))
			if _, done := settled[id]; done {
				return
			}
			if control.GetKind() == agentdv1.ControlEventKind_CONTROL_EVENT_KIND_INTERACTION_RESOLVED {
				if settled == nil {
					settled = make(map[[sha256.Size]byte]struct{})
				}
				settled[id] = struct{}{}
			}
		}
		var pending *interactionDeadline
		var fresh bool
		switch control.GetKind() {
		case agentdv1.ControlEventKind_CONTROL_EVENT_KIND_INTERACTION_REQUESTED:
			pending, fresh = ar.watchdog.prepareInteraction(control.GetInteraction(), time.Now())
		case agentdv1.ControlEventKind_CONTROL_EVENT_KIND_INTERACTION_RESOLVED:
			ar.watchdog.resolveInteraction(requestID)
		}
		k.redactRecord(bg, ar.redactor, rec)
		// Drivers report their own outcome. Only FinishRun commits the Run's
		// terminal event, after buffered output and cleanup have been drained.
		if event := rec.GetControlEvent(); event.GetKind() == agentdv1.ControlEventKind_CONTROL_EVENT_KIND_RUN_TERMINAL {
			event.Kind = agentdv1.ControlEventKind_CONTROL_EVENT_KIND_RUNTIME_ENDED
		}
		outcome.observe(rec)
		truncateRecordPayload(rec, k.maxRecordPayloadBytes)
		if outcome.writeErr == nil && batchable && isBatchableOutput(rec) {
			if len(batch) == 0 {
				flushBy = time.Now().Add(recordBatchWindow)
			}
			batch = append(batch, rec)
			if len(batch) == recordBatchSize || !time.Now().Before(flushBy) {
				flush()
			}
			return
		}
		flush()
		if outcome.writeErr == nil {
			if err := k.store.AppendRecord(bg, rec); err != nil {
				writeFailed(err)
			} else {
				seq = rec.GetSeq()
				if len(rec.GetAgentPath()) == 0 && rec.GetControlEvent().GetUsage() != nil {
					ar.stopMu.Lock()
					ar.usageSnapshot, ar.usageSeq = proto.CloneOf(outcome.usage), seq
					ar.stopMu.Unlock()
				}
				ar.observeTurn(rec)
				ar.watchdog.recordPersisted(semanticKind, toolCallID)
				if fresh {
					k.watchInteraction(interactionCtx, ar, requestID, pending)
					k.queueInteraction(interactionCtx, ar, rec.GetControlEvent().GetInteraction(), requestID, pending)
				}
				k.publishRecord(bg, ar, rec)
			}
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
			// Gather ready events only. Flush before blocking for the next event.
		ready:
			for len(batch) > 0 && time.Now().Before(flushBy) {
				select {
				case rec, ok := <-events:
					if !ok {
						ar.requestStop(runStop{})
						break drain
					}
					consume(rec)
				default:
					break ready
				}
			}
			flush()
		case <-ar.watchdog.resolved:
			// The driver may have queued an echo with a native turn ID
			// before returning its receipt. This is the only reader. Consume
			// the buffered prefix before synthesizing any missing inputs.
			// Bound the drain to the snapshot so a busy stream cannot starve it.
			for range len(events) {
				consume(<-events)
			}
			flushInputs()
			flush()
		case <-closed:
			if ar.parked {
				for rec := range events {
					consume(rec)
					if len(events) == 0 {
						flush()
					}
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
	flush()
	closer.Wait()
	ar.watchdog.workers.Wait()
	flushInputs()
	flush()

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
	if ar.sandboxStagingDir != "" {
		defer func() { _ = os.RemoveAll(ar.sandboxStagingDir) }()
	}
	if !ar.parked {
		if ar.prepared.Sandbox == nil || ar.sandboxStagingDir != "" {
			defer k.cleanupSkills(bg, ar.skills)
		}
		if ar.warm != nil {
			defer closeWarmBridge(ar.warm.bridge)
		}
	}
	if workspace, ok := ar.workspace.(spi.RunWorkspaceProvider); ok && !ar.prepared.ManagedWT {
		ctx, cancel := context.WithTimeout(bg, 10*time.Second)
		if err := workspace.Cleanup(ctx, ar.sessionID, ar.prepared); err != nil {
			report.CleanupState = agentdv1.CleanupState_CLEANUP_STATE_UNKNOWN
			slog.Warn("run workspace cleanup failed", "run_id", ar.runID)
		}
		cancel()
	} else if ar.prepared.Sandbox != nil && !ar.prepared.ManagedWT {
		if cleaner, ok := ar.workspace.(spi.WorkspaceCleaner); ok {
			ctx, cancel := context.WithTimeout(bg, 10*time.Second)
			if err := cleaner.Cleanup(ctx, ar.sessionID, ar.prepared); err != nil {
				report.CleanupState = agentdv1.CleanupState_CLEANUP_STATE_UNKNOWN
				slog.Warn("sandbox workspace cleanup failed", "run_id", ar.runID)
			}
			cancel()
		}
	} else if ar.prepared.Sandbox != nil {
		k.cleanupWorkspace(bg, ar.workspace, ar.record, ar.prepared, report.GetTerminalState(), ar.snapshotBeforeCleanup, ar.redactor)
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

func isBatchableOutput(rec *agentdv1.RecordEnvelope) bool {
	if rec.GetNativeFrame() != nil {
		return true
	}
	event := rec.GetSemanticEvent()
	switch event.GetKind() {
	case agentdv1.SemanticEventKind_SEMANTIC_EVENT_KIND_ASSISTANT_TEXT_DELTA,
		agentdv1.SemanticEventKind_SEMANTIC_EVENT_KIND_REASONING_DELTA,
		agentdv1.SemanticEventKind_SEMANTIC_EVENT_KIND_TOOL_CALL_DELTA:
		return !event.GetIsError()
	default:
		return false
	}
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
	if rec.GetStreamId() == ar.streamID {
		k.broadcast(rec)
	}
	if k.bus != nil {
		k.bus.Publish(ctx, spi.Event{
			Kind: spi.EventRecordAppended, RunID: ar.runID, SessionID: ar.sessionID,
			StreamID: ar.streamID, RuntimeID: ar.runtimeID, Seq: rec.GetSeq(),
		})
	}
}
