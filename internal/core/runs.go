package core

import (
	"context"
	"encoding/base64"
	"errors"
	"strings"
	"time"

	"agentd.dev/agentd/internal/spi"
	agentdv1 "agentd.dev/agentd/sdk/go/agentd/v1"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// GetRun fetches persisted run state and the latest WAL cursor.
func (k *Kernel) GetRun(ctx context.Context, runID string) (*agentdv1.GetRunResponse, error) {
	inspection, err := k.store.InspectRun(ctx, runID)
	if err != nil {
		return nil, err
	}
	rec := inspection.RunRecord
	run, err := k.getRunSummary(ctx, rec)
	if err != nil {
		return nil, err
	}
	k.populateContextUsage(ctx, rec, run)
	guarded := k.worktreeActions(ctx, rec, run)
	return &agentdv1.GetRunResponse{
		GuardedCleanupSupported: guarded,
		SupportsPriorContext:    run.Origin == originLocal && run.CollaborationMode == localOnly && run.WorkspaceSummary.GetManagedWorktree(),
		RunId:                   run.RunId, SessionId: run.SessionId, RuntimeId: run.RuntimeId, StreamId: run.StreamId,
		Activity: run.Activity,
		State:    run.State, CleanupState: run.CleanupState, NativeSessionHandle: run.NativeSessionHandle,
		LatestSeq: run.LatestSeq, Usage: run.Usage, Failure: run.Failure,
		Origin: run.Origin, CollaborationMode: run.CollaborationMode, LocalSyncMode: run.LocalSyncMode,
		Model: run.Model, WorkspaceSummary: run.WorkspaceSummary, ResolvedWorkdir: rec.Workdir,
		AppliedSkills: run.AppliedSkills, StructuredOutput: run.StructuredOutput, RecoveryHandoff: run.RecoveryHandoff,
		InteractionPolicy: rec.InteractionPolicy, PendingInteractions: inspection.PendingInteractions,
		PendingInteractionsTruncated: inspection.PendingInteractionsTruncated,
	}, nil
}

func (k *Kernel) GetRunSummary(ctx context.Context, runID string) (*agentdv1.RunSummary, error) {
	rec, err := k.store.GetRun(ctx, runID)
	if err != nil {
		return nil, err
	}
	run, err := k.getRunSummary(ctx, rec)
	if err == nil {
		k.worktreeActions(ctx, rec, run)
	}
	return run, err
}

func (k *Kernel) getRunSummary(ctx context.Context, rec spi.RunRecord) (*agentdv1.RunSummary, error) {
	meta, _, err := k.runHybridMeta(ctx, rec)
	if err != nil {
		return nil, err
	}
	return k.runSummary(ctx, rec, meta)
}

func (k *Kernel) runHybridMeta(ctx context.Context, rec spi.RunRecord) (spi.RunHybridMeta, bool, error) {
	meta, found, err := k.store.GetRunHybridMeta(ctx, rec.RunID)
	if err == nil && !found {
		meta = spi.RunHybridMeta{
			RunID: rec.RunID, AgentVisibility: visibilityOff, Origin: originForEpoch(rec.LeaseEpoch), CollaborationMode: localOnly, LocalSyncMode: syncOff,
		}
	}
	return meta, found, err
}

func (k *Kernel) runSummary(ctx context.Context, rec spi.RunRecord, meta spi.RunHybridMeta) (*agentdv1.RunSummary, error) {
	seq, _, err := k.store.GetStreamCursor(ctx, rec.StreamID)
	if err != nil {
		return nil, err
	}
	updatedAt := rec.UpdatedAt
	if meta.UpdatedAt.After(updatedAt) {
		updatedAt = meta.UpdatedAt
	}
	run := &agentdv1.RunSummary{
		RunId: rec.RunID, SessionId: rec.SessionID, RuntimeId: rec.RuntimeID, StreamId: rec.StreamID,
		State: rec.State, CleanupState: rec.CleanupState, NativeSessionHandle: rec.NativeSessionHandle, LatestSeq: seq,
		StartedAt: timestamppb.New(rec.StartedAt), UpdatedAt: timestamppb.New(updatedAt),
		Origin: meta.Origin, CollaborationMode: meta.CollaborationMode, LocalSyncMode: meta.LocalSyncMode,
		WorkspaceGroup: meta.WorkspaceGroup, AgentVisibility: meta.AgentVisibility, Model: meta.Model, WorkspaceSummary: meta.WorkspaceSummary, CorrelationRef: meta.CorrelationRef, Metadata: meta.Metadata,
		AppliedSkills: meta.AppliedSkills, StructuredOutput: meta.StructuredOutput, RecoveryHandoff: meta.RecoveryHandoff,
	}
	if rec.CompletedAt != nil {
		run.CompletedAt = timestamppb.New(*rec.CompletedAt)
	}
	return run, k.populateTerminalSummary(ctx, run)
}

func (k *Kernel) populateTerminalSummary(ctx context.Context, run *agentdv1.RunSummary) error {
	run.Activity = k.sessionActivity(run)
	rec := spi.RunRecord{StreamID: run.GetStreamId(), State: run.GetState()}
	terminal, err := k.terminalEvent(ctx, rec, run.GetLatestSeq())
	run.Usage, run.Failure = terminal.GetUsage(), terminal.GetFailure()
	if terminal == nil && (run.State == agentdv1.RunState_RUN_STATE_RUNNING || run.State == agentdv1.RunState_RUN_STATE_WAITING_INTERACTION) {
		if ar := k.activeRun(run.RunId); ar != nil && ar.streamID == run.StreamId {
			ar.stopMu.Lock()
			if ar.usageSeq <= run.LatestSeq {
				run.Usage = proto.CloneOf(ar.usageSnapshot)
			}
			ar.stopMu.Unlock()
		}
	}
	return err
}

func (k *Kernel) populateContextUsage(ctx context.Context, rec spi.RunRecord, run *agentdv1.RunSummary) {
	if k.runtimes == nil || rec.NativeSessionHandle == "" || rec.Workdir == "" || rec.StartedAt.IsZero() {
		return
	}
	existing := run.GetUsage()
	if existing.GetContextUsedTokens() > 0 && existing.GetContextWindowTokens() > 0 {
		return
	}
	var completedAt *time.Time
	switch {
	case rec.CompletedAt != nil && !rec.CompletedAt.IsZero():
		completedAt = rec.CompletedAt
	case runtimeTerminalState(rec.State) && !rec.UpdatedAt.IsZero():
		ended := rec.UpdatedAt
		completedAt = &ended
	case rec.State == agentdv1.RunState_RUN_STATE_RUNNING || rec.State == agentdv1.RunState_RUN_STATE_WAITING_INTERACTION:
		if ar := k.activeRun(rec.RunID); ar == nil || ar.streamID != rec.StreamID {
			return
		}
	default:
		return
	}
	if completedAt != nil && completedAt.Before(rec.StartedAt) {
		return
	}
	ctxUsage, err := k.runtimes.ReadContextUsage(ctx, spi.RunUsageQuery{
		RunID:               rec.RunID,
		SessionID:           rec.SessionID,
		RuntimeID:           rec.RuntimeID,
		NativeSessionHandle: rec.NativeSessionHandle,
		Workdir:             rec.Workdir,
		StartedAt:           rec.StartedAt,
		UpdatedAt:           rec.UpdatedAt,
		CompletedAt:         completedAt,
	})
	if err != nil || ctxUsage == nil {
		return
	}
	fillUsed := existing.GetContextUsedTokens() == 0 && ctxUsage.UsedTokens > 0
	fillWindow := existing.GetContextWindowTokens() == 0 && ctxUsage.WindowTokens > 0
	if !fillUsed && !fillWindow {
		return
	}
	merged := &agentdv1.UsageMetrics{Source: agentdv1.UsageSource_USAGE_SOURCE_RUNTIME_REPORTED}
	if existing != nil {
		merged = proto.CloneOf(existing)
	}
	if fillUsed {
		merged.ContextUsedTokens = ctxUsage.UsedTokens
	}
	if fillWindow {
		merged.ContextWindowTokens = ctxUsage.WindowTokens
	}
	run.Usage = merged
}

func (k *Kernel) ListRuns(ctx context.Context, req *agentdv1.ListRunsRequest) (*agentdv1.ListRunsResponse, error) {
	limit := int(req.GetLimit())
	if limit <= 0 {
		limit = 64
	}
	limit = min(limit, 256)
	filter := spi.RunListFilter{
		WorkspaceGroup: req.GetWorkspaceGroup(), Origin: req.GetOrigin(), States: req.GetStates(), SessionID: req.GetSessionId(), Limit: int64(limit + 1),
	}
	if req.GetCursor() != "" {
		cursor, err := decodeRunCursor(req.GetCursor())
		if err != nil {
			return nil, err
		}
		filter.After = cursor
	}
	runs, err := k.store.ListRuns(ctx, filter)
	if err != nil {
		return nil, err
	}
	page := &agentdv1.ListRunsResponse{Runs: runs}
	if len(runs) > limit {
		page.Runs = runs[:limit]
		last := page.Runs[limit-1]
		cursor := last.GetStartedAt().AsTime().Format(time.RFC3339Nano) + "|" + last.GetRunId()
		page.NextCursor = base64.RawURLEncoding.EncodeToString([]byte(cursor))
	}
	for _, run := range page.Runs {
		if err := k.populateTerminalSummary(ctx, run); err != nil {
			return nil, err
		}
	}
	return page, nil
}

func decodeRunCursor(cursor string) (*spi.RunListCursor, error) {
	raw, err := base64.RawURLEncoding.DecodeString(cursor)
	stamp, id, ok := strings.Cut(string(raw), "|")
	if err != nil || !ok || id == "" {
		return nil, errors.New("invalid run list cursor")
	}
	started, err := time.Parse(time.RFC3339Nano, stamp)
	if err != nil {
		return nil, errors.New("invalid timestamp in run list cursor")
	}
	return &spi.RunListCursor{StartedAt: started, RunID: id}, nil
}

func (k *Kernel) SetRunCollaboration(ctx context.Context, runID string, mode agentdv1.CollaborationMode) (*agentdv1.RunSummary, error) {
	if mode != localOnly && mode != shared {
		return nil, policyRejected("a valid collaboration mode is required")
	}
	lock := k.runLock(runID)
	lock.Lock()
	summary, err := k.setRunCollaboration(ctx, runID, mode)
	lock.Unlock()
	if err == nil && k.bus != nil {
		k.bus.Publish(ctx, spi.Event{
			Kind: spi.EventCollaborationUpdated, RunID: runID, SessionID: summary.GetSessionId(),
			StreamID: summary.GetStreamId(), RuntimeID: summary.GetRuntimeId(), CollaborationMode: mode,
		})
	}
	return summary, err
}

func (k *Kernel) setRunCollaboration(ctx context.Context, runID string, mode agentdv1.CollaborationMode) (*agentdv1.RunSummary, error) {
	rec, err := k.store.GetRun(ctx, runID)
	if err != nil {
		return nil, err
	}
	meta, found, err := k.runHybridMeta(ctx, rec)
	if err != nil {
		return nil, err
	}
	if meta.Origin != originLocal {
		return nil, policyRejected("collaboration can only be changed for a local run")
	}
	_, bundle := k.hybridSnapshot()
	if mode == shared && !localCollaborationAllowed(bundle.GetPolicy()) {
		return nil, policyRejected("shared local collaboration is disabled by policy")
	}
	if !found {
		if err := k.store.UpsertRunHybridMeta(ctx, meta); err != nil {
			return nil, err
		}
	}
	if err := k.store.UpdateRunCollaboration(ctx, runID, mode); err != nil {
		return nil, err
	}
	meta, _, err = k.runHybridMeta(ctx, rec)
	if err != nil {
		return nil, err
	}
	return k.runSummary(ctx, rec, meta)
}

func (k *Kernel) remoteCollaborationBlocked(ctx context.Context, runID string) (bool, error) {
	meta, found, err := k.store.GetRunHybridMeta(ctx, runID)
	if err != nil {
		return false, err
	}
	if !found {
		rec, err := k.store.GetRun(ctx, runID)
		if errors.Is(err, spi.ErrRunNotFound) {
			return false, nil
		}
		return originForEpoch(rec.LeaseEpoch) == originLocal, err
	}
	_, bundle := k.hybridSnapshot()
	return meta.Origin == originLocal &&
		(meta.CollaborationMode != shared || !localCollaborationAllowed(bundle.GetPolicy())), nil
}
