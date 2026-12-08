package core

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strconv"

	"agentd.dev/agentd/internal/spi"
	agentdv1 "agentd.dev/agentd/sdk/go/agentd/v1"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// ReconcileInterruptedRuns marks the previous daemon's unfinished runs as unsafe
// to resume. Call it before serving requests or connecting to the control plane.
// Runs owned by this kernel's active sessions are skipped.
func (k *Kernel) ReconcileInterruptedRuns(ctx context.Context) (int, error) {
	const batchSize = 128
	var reconciled int
	runs, err := k.store.ListInterruptedRuns(ctx, batchSize)
	for {
		if err != nil {
			return reconciled, fmt.Errorf("list interrupted runs: %w", err)
		}
		for _, run := range runs {
			if err := ctx.Err(); err != nil {
				return reconciled, err
			}
			if k.activeRun(run.RunID) != nil {
				continue
			}
			event, err := k.reconcileInterruptedRun(ctx, run.RunID)
			if err != nil {
				return reconciled, fmt.Errorf("reconcile interrupted run %q: %w", run.RunID, err)
			}
			if event != nil {
				reconciled++
				if k.bus != nil {
					k.bus.Publish(ctx, *event)
				}
			}
		}
		if len(runs) < batchSize {
			return reconciled, nil
		}
		// Advance past active rows even when they occupy the entire page.
		runs, err = k.store.ListInterruptedRunsAfter(ctx, runs[len(runs)-1], batchSize)
	}
}

func (k *Kernel) reconcileInterruptedRun(ctx context.Context, runID string) (*spi.Event, error) {
	lock := k.runLock(runID)
	lock.Lock()
	defer lock.Unlock()
	if k.activeRun(runID) != nil {
		return nil, nil
	}

	rec, err := k.store.GetRun(ctx, runID)
	if errors.Is(err, spi.ErrRunNotFound) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("read run: %w", err)
	}
	switch rec.State {
	case agentdv1.RunState_RUN_STATE_CLAIMED, agentdv1.RunState_RUN_STATE_RUNNING, agentdv1.RunState_RUN_STATE_WAITING_INTERACTION:
	default:
		return nil, nil
	}

	if rec.StreamID == "" {
		rec.StreamID = mustUUIDv7()
	}
	seq, _, err := k.store.GetStreamCursor(ctx, rec.StreamID)
	if errors.Is(err, spi.ErrStreamNotFound) {
		if err := k.store.CreateEventStream(ctx, rec.StreamID, "", rec.RunID, rec.SessionID); err != nil {
			return nil, fmt.Errorf("restore event stream: %w", err)
		}
		seq, _, err = k.store.GetStreamCursor(ctx, rec.StreamID)
	}
	if err != nil {
		return nil, fmt.Errorf("read event stream cursor: %w", err)
	}

	meta, found, err := k.runHybridMeta(ctx, rec)
	if err != nil {
		return nil, fmt.Errorf("read interrupted run metadata: %w", err)
	}
	handoff, details, err := k.recoveryHandoff(ctx, rec, meta, seq)
	if err != nil {
		return nil, err
	}
	if !found {
		// Older records can predate hybrid metadata. FinishRun updates existing
		// metadata atomically with the terminal record.
		if err := k.store.UpsertRunHybridMeta(ctx, meta); err != nil {
			return nil, fmt.Errorf("initialize interrupted run metadata: %w", err)
		}
	}

	report := &agentdv1.CompleteRunRequest{
		TerminalState:       agentdv1.RunState_RUN_STATE_UNKNOWN_RECONCILING,
		CleanupState:        agentdv1.CleanupState_CLEANUP_STATE_UNKNOWN,
		NativeSessionHandle: rec.NativeSessionHandle,
		Failure: &agentdv1.FailureDetail{
			Code:    agentdv1.FailureCode_FAILURE_CODE_RESUME_UNSAFE,
			Message: "daemon process crashed while run was active",
			Details: details,
		},
		CompletedAt: timestamppb.Now(), RecoveryHandoff: handoff, AppliedSkills: meta.AppliedSkills,
	}
	terminal, err := k.persistTerminal(ctx, rec, report, seq, false, nil)
	if err != nil {
		return nil, fmt.Errorf("persist reconciliation terminal: %w", err)
	}
	if rec.Workdir != "" {
		k.updateWorktreeStatus(ctx, rec.RunID, rec.Workdir, artifactRetained)
	}
	return &spi.Event{
		Kind: spi.EventRunCompleted, RunID: rec.RunID, SessionID: rec.SessionID,
		StreamID: rec.StreamID, RuntimeID: rec.RuntimeID, State: report.GetTerminalState(), Seq: terminal.GetSeq(),
	}, nil
}

func (k *Kernel) recoveryHandoff(ctx context.Context, rec spi.RunRecord, meta spi.RunHybridMeta, seq uint64) (*agentdv1.RecoveryHandoff, map[string]string, error) {
	handoff := &agentdv1.RecoveryHandoff{
		PreviousState: rec.State, HasNativeSessionHandle: rec.NativeSessionHandle != "", LastSeq: seq,
	}
	openTools, incomplete, err := k.scanRecoveryRecords(ctx, rec.StreamID, handoff)
	if err != nil {
		return nil, nil, fmt.Errorf("scan interrupted run WAL: %w", err)
	}
	diffFailed := k.inspectRecoveryWorkspace(ctx, rec.Workdir, meta.WorkspaceSummary, handoff)
	switch {
	case handoff.WorkspaceDirty || handoff.FilesChanged > 0:
		handoff.Classification = agentdv1.RecoveryClassification_RECOVERY_CLASSIFICATION_DIRTY_WORKSPACE
		handoff.Recommendation = "inspect_diff_before_retry"
	case handoff.ToolCallsStarted > handoff.ToolCallsCompleted || (rec.Workdir != "" && !handoff.WorkspaceExists) || diffFailed || incomplete:
		handoff.Classification = agentdv1.RecoveryClassification_RECOVERY_CLASSIFICATION_SIDE_EFFECTS_UNKNOWN
		handoff.Recommendation = "reconcile_external_side_effects"
	case handoff.HasNativeSessionHandle:
		handoff.Classification = agentdv1.RecoveryClassification_RECOVERY_CLASSIFICATION_RESUMABLE_SESSION
		handoff.Recommendation = "resume_or_fork_session"
	case handoff.ToolCallsStarted == 0:
		handoff.Classification = agentdv1.RecoveryClassification_RECOVERY_CLASSIFICATION_CLEAN_RETRYABLE
		handoff.Recommendation = "safe_to_retry"
	default:
		handoff.Classification = agentdv1.RecoveryClassification_RECOVERY_CLASSIFICATION_SIDE_EFFECTS_UNKNOWN
		handoff.Recommendation = "reconcile_external_side_effects"
	}
	return handoff, map[string]string{
		"recovery_classification": handoff.Classification.String(), "recommendation": handoff.Recommendation,
		"workspace_dirty": strconv.FormatBool(handoff.WorkspaceDirty), "open_tool_calls": strconv.Itoa(openTools),
		"has_native_session_handle": strconv.FormatBool(handoff.HasNativeSessionHandle),
	}, nil
}

func (k *Kernel) scanRecoveryRecords(ctx context.Context, streamID string, handoff *agentdv1.RecoveryHandoff) (int, bool, error) {
	const pageSize, scanLimit = 200, 10000
	pending := make(map[string]struct{})
	var tools openToolCalls
	var after uint64
	for scanned := 0; scanned < scanLimit && after < handoff.LastSeq; {
		records, err := k.store.ListRecordsAfter(ctx, streamID, after, int64(min(pageSize, scanLimit-scanned)))
		if err != nil {
			return 0, false, err
		}
		if len(records) == 0 {
			break
		}
		for _, record := range records {
			event := record.GetSemanticEvent()
			switch event.GetKind() {
			case agentdv1.SemanticEventKind_SEMANTIC_EVENT_KIND_TOOL_CALL_STARTED:
				handoff.ToolCallsStarted++
			case agentdv1.SemanticEventKind_SEMANTIC_EVENT_KIND_TOOL_CALL_COMPLETED:
				handoff.ToolCallsCompleted++
			}
			tools.observe(event.GetKind(), event.GetToolCallId())
			control := record.GetControlEvent()
			if id := control.GetInteraction().GetRequestId(); id != "" {
				switch control.GetKind() {
				case agentdv1.ControlEventKind_CONTROL_EVENT_KIND_INTERACTION_REQUESTED:
					pending[id] = struct{}{}
				case agentdv1.ControlEventKind_CONTROL_EVENT_KIND_INTERACTION_RESOLVED:
					delete(pending, id)
				}
			}
		}
		scanned += len(records)
		after = records[len(records)-1].GetSeq()
	}
	handoff.PendingInteraction = len(pending) > 0
	return tools.count(), after < handoff.LastSeq, nil
}

func (k *Kernel) inspectRecoveryWorkspace(ctx context.Context, workdir string, summary *agentdv1.WorkspaceSummary, handoff *agentdv1.RecoveryHandoff) (failed bool) {
	if workdir == "" {
		return false
	}
	info, err := os.Stat(workdir)
	handoff.WorkspaceExists = err == nil && info.IsDir()
	if !handoff.WorkspaceExists || k.workspaces == nil {
		return false
	}
	provider, err := k.workspaces.Resolve(&agentdv1.WorkspaceSpec{PluginDriver: summary.GetDriver(), Mode: summary.GetMode()})
	if err != nil {
		return false
	}
	differ, ok := provider.(spi.WorkspaceDiffer)
	if !ok {
		return false
	}
	diff, err := inspectWorkspaceDiff(ctx, differ, workdir)
	if err != nil || diff == nil {
		return true
	}
	handoff.FilesChanged = int32(len(diff.GetFiles()))
	handoff.WorkspaceDirty = diff.GetDirty()
	return false
}
