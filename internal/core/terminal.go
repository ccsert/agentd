package core

import (
	"context"
	"math"
	"strings"
	"time"
	"unicode/utf8"

	"agentd.dev/agentd/internal/spi"
	agentdv1 "agentd.dev/agentd/sdk/go/agentd/v1"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

type runOutcome struct {
	terminal        *agentdv1.ControlEvent
	lastTurn        *agentdv1.ControlEvent
	usage           *agentdv1.UsageMetrics
	summary         string
	previousSummary string
	handoff         agentdv1.RecoveryHandoff
	writeErr        error
	summaryLimit    int
}

func (o *runOutcome) observe(rec *agentdv1.RecordEnvelope) {
	if event := rec.GetControlEvent(); event != nil {
		if len(rec.GetAgentPath()) == 0 {
			switch event.GetKind() {
			case agentdv1.ControlEventKind_CONTROL_EVENT_KIND_RUNTIME_ENDED, agentdv1.ControlEventKind_CONTROL_EVENT_KIND_RUN_TERMINAL:
				o.terminal = event
			case agentdv1.ControlEventKind_CONTROL_EVENT_KIND_TURN_ENDED:
				o.lastTurn = event
			case agentdv1.ControlEventKind_CONTROL_EVENT_KIND_TURN_STARTED:
				if strings.TrimSpace(o.summary) != "" {
					o.previousSummary = o.summary
				}
				o.summary = ""
			}
		}
		// Child usage remains on its own path. A root snapshot can already
		// include children, so folding their counters here would double count.
		if event.GetUsage() != nil && len(rec.GetAgentPath()) == 0 {
			o.usage = mergeUsage(o.usage, event.GetUsage())
		}
	}
	event := rec.GetSemanticEvent()
	o.observeHandoffTool(event)
	if event.GetKind() == agentdv1.SemanticEventKind_SEMANTIC_EVENT_KIND_ASSISTANT_TEXT_DELTA && len(rec.GetAgentPath()) == 0 {
		o.summary += event.GetText()
		limit := o.summaryLimit
		if limit == 0 {
			limit = 8192
		}
		if len(o.summary) > limit {
			offset := len(o.summary) - limit
			for offset < len(o.summary) && !utf8.RuneStart(o.summary[offset]) {
				offset++
			}
			o.summary = strings.Clone(o.summary[offset:])
		}
	}
}

func mergeUsage(existing, incoming *agentdv1.UsageMetrics) *agentdv1.UsageMetrics {
	if incoming == nil {
		return proto.CloneOf(existing)
	}
	merged := proto.CloneOf(incoming)
	if incoming.GetScope() == agentdv1.UsageScope_USAGE_SCOPE_DELTA {
		merged.InputTokens += existing.GetInputTokens()
		merged.OutputTokens += existing.GetOutputTokens()
		merged.CacheReadTokens += existing.GetCacheReadTokens()
		merged.CacheWriteTokens += existing.GetCacheWriteTokens()
		merged.ReasoningTokens += existing.GetReasoningTokens()
		merged.EstimatedCostUsd += existing.GetEstimatedCostUsd()
		merged.Scope = agentdv1.UsageScope_USAGE_SCOPE_CUMULATIVE
	} else if existing != nil {
		merged.InputTokens = max(existing.GetInputTokens(), incoming.GetInputTokens())
		merged.OutputTokens = max(existing.GetOutputTokens(), incoming.GetOutputTokens())
		merged.CacheReadTokens = max(existing.GetCacheReadTokens(), incoming.GetCacheReadTokens())
		merged.CacheWriteTokens = max(existing.GetCacheWriteTokens(), incoming.GetCacheWriteTokens())
		merged.ReasoningTokens = max(existing.GetReasoningTokens(), incoming.GetReasoningTokens())
		merged.EstimatedCostUsd = max(existing.GetEstimatedCostUsd(), incoming.GetEstimatedCostUsd())
		if incoming.GetScope() == agentdv1.UsageScope_USAGE_SCOPE_UNSPECIFIED {
			merged.Scope = existing.GetScope()
		}
	}
	merged.Complete = existing.GetComplete() || incoming.GetComplete()
	merged.IncludesChildren = existing.GetIncludesChildren() || incoming.GetIncludesChildren()
	if merged.GetSource() == agentdv1.UsageSource_USAGE_SOURCE_UNSPECIFIED {
		merged.Source = existing.GetSource()
	}
	if merged.GetModelId() == "" {
		merged.ModelId = existing.GetModelId()
	}
	if merged.GetProviderId() == "" {
		merged.ProviderId = existing.GetProviderId()
	}
	// Totals span model switches. A context window belongs to a single
	// provider/model pair, even for a sparse cumulative report.
	if (existing.GetModelId() != "" && merged.ModelId != existing.GetModelId()) ||
		(existing.GetProviderId() != "" && merged.ProviderId != existing.GetProviderId()) {
		return merged
	}
	if merged.GetContextWindowTokens() == 0 {
		merged.ContextWindowTokens = existing.GetContextWindowTokens()
	}
	if merged.GetContextUsedTokens() == 0 {
		merged.ContextUsedTokens = existing.GetContextUsedTokens()
	}
	return merged
}

func (o *runOutcome) report(ar *activeRun) *agentdv1.CompleteRunRequest {
	state, failure := o.runtimeOutcome()
	intent := ar.stopReason()
	switch {
	case intent.fenced:
		state, failure = agentdv1.RunState_RUN_STATE_FAILED, fencingFailure()
	case intent.failure != nil:
		state, failure = agentdv1.RunState_RUN_STATE_FAILED, intent.failure
	case intent.timedOut:
		state = agentdv1.RunState_RUN_STATE_FAILED
		failure = &agentdv1.FailureDetail{Code: agentdv1.FailureCode_FAILURE_CODE_TIMEOUT, Message: intent.reason}
	case intent.cancelled:
		state = agentdv1.RunState_RUN_STATE_CANCELLED
		message := intent.reason
		if message == "" {
			message = "run cancelled"
		}
		failure = &agentdv1.FailureDetail{Code: agentdv1.FailureCode_FAILURE_CODE_CANCELLED, Message: message}
	case o.writeErr != nil:
		state = agentdv1.RunState_RUN_STATE_FAILED
		failure = &agentdv1.FailureDetail{Code: agentdv1.FailureCode_FAILURE_CODE_INTERNAL, Message: "failed to persist runtime records"}
	}
	handle := ar.session.NativeSessionHandle()
	if handle == "" {
		handle = ar.record.NativeSessionHandle
	}
	summary, _ := ar.redactor.Scrub(strings.TrimSpace(o.summary))
	var structured *agentdv1.StructuredOutputResult
	if ar.outputSchema != nil && state == agentdv1.RunState_RUN_STATE_SUCCEEDED {
		structured, summary = ar.outputSchema.validateSummary(summary, ar.redactor)
		if !structured.GetValid() && ar.strictOutputSchema {
			state = agentdv1.RunState_RUN_STATE_FAILED
			failure = &agentdv1.FailureDetail{
				Code:    agentdv1.FailureCode_FAILURE_CODE_OUTPUT_SCHEMA_INVALID,
				Message: structured.GetValidationError(),
			}
		}
	}
	if failure != nil {
		failure = proto.CloneOf(failure)
		ar.redactor.scrubFailure(failure)
	}
	handoff := &agentdv1.RecoveryHandoff{HasNativeSessionHandle: handle != ""}
	o.fillHandoffText(handoff, ar.redactor)
	return &agentdv1.CompleteRunRequest{
		RecoveryHandoff: handoff,
		TerminalState:   state, CleanupState: ar.cleanup, NativeSessionHandle: handle,
		FinalSummary: summary, Usage: o.usage, Failure: failure, CompletedAt: timestamppb.Now(),
		AppliedSkills: ar.appliedSkills, StructuredOutput: structured,
	}
}

func (o *runOutcome) runtimeOutcome() (agentdv1.RunState, *agentdv1.FailureDetail) {
	event := o.lastTurn
	if runtimeTerminalState(o.terminal.GetRunState()) || o.terminal.GetFailure() != nil {
		event = o.terminal
	}
	if event == nil {
		return agentdv1.RunState_RUN_STATE_FAILED, &agentdv1.FailureDetail{
			Code: agentdv1.FailureCode_FAILURE_CODE_PROCESS_CRASHED, Message: "runtime record stream ended without a run or turn result",
		}
	}
	state, failure := event.GetRunState(), event.GetFailure()
	if !runtimeTerminalState(state) {
		switch failure.GetCode() {
		case agentdv1.FailureCode_FAILURE_CODE_CANCELLED:
			state = agentdv1.RunState_RUN_STATE_CANCELLED
		default:
			state = agentdv1.RunState_RUN_STATE_FAILED
			if failure == nil {
				state = agentdv1.RunState_RUN_STATE_SUCCEEDED
			}
		}
	}
	if failure == nil {
		switch state {
		case agentdv1.RunState_RUN_STATE_FAILED:
			failure = &agentdv1.FailureDetail{Code: agentdv1.FailureCode_FAILURE_CODE_PROCESS_CRASHED, Message: "runtime reported failure"}
		case agentdv1.RunState_RUN_STATE_CANCELLED:
			failure = &agentdv1.FailureDetail{Code: agentdv1.FailureCode_FAILURE_CODE_CANCELLED, Message: "runtime cancelled"}
		}
	}
	return state, failure
}

func runtimeTerminalState(state agentdv1.RunState) bool {
	switch state {
	case agentdv1.RunState_RUN_STATE_SUCCEEDED, agentdv1.RunState_RUN_STATE_FAILED, agentdv1.RunState_RUN_STATE_CANCELLED:
		return true
	default:
		return false
	}
}

func fencingFailure() *agentdv1.FailureDetail {
	return &agentdv1.FailureDetail{Code: agentdv1.FailureCode_FAILURE_CODE_FENCING_REJECTED, Message: "control-plane lease fenced"}
}

func (k *Kernel) terminalEvent(ctx context.Context, rec spi.RunRecord, seq uint64) (*agentdv1.ControlEvent, error) {
	if seq == 0 || (!runtimeTerminalState(rec.State) && rec.State != agentdv1.RunState_RUN_STATE_UNKNOWN_RECONCILING) {
		return nil, nil
	}
	records, err := k.store.ListRecordsAfter(ctx, rec.StreamID, seq-1, 1)
	if err != nil || len(records) == 0 {
		return nil, err
	}
	event := records[0].GetControlEvent()
	if event.GetKind() != agentdv1.ControlEventKind_CONTROL_EVENT_KIND_RUN_TERMINAL {
		return nil, nil
	}
	return event, nil
}

func (ar *activeRun) inspectWorkspace(ctx context.Context) *agentdv1.WorkspaceSummary {
	if ar == nil || ar.record.Workdir == "" {
		return nil
	}
	summary := proto.CloneOf(ar.workspaceSummary)
	if summary == nil {
		summary = workspaceSummary(&agentdv1.WorkspaceSpec{}, ar.prepared, ar.redactor)
	}
	includePatch := ar.includeWorkspacePatch && ar.origin == originRemote && ar.prepared.ManagedWT && !ar.prepared.ShadowGit &&
		summary.GetManagedWorktree() && summary.GetMode() == agentdv1.WorkspaceMode_WORKSPACE_MODE_GIT_WORKTREE
	if inspector, ok := ar.workspace.(spi.WorkspaceInspector); ok {
		inspectCtx, cancel := context.WithTimeout(ctx, workspaceInspectionTimeout)
		final, err := inspector.Inspect(inspectCtx, ar.record.Workdir)
		cancel()
		// Do not publish contents if ownership could not be reconfirmed at completion.
		includePatch = includePatch && err == nil && final.GetManagedWorktree() && !final.GetShadowGit() &&
			(final.GetMode() == 0 || final.GetMode() == summary.GetMode())
		if err == nil && final != nil {
			if final.GetMode() != 0 {
				summary.Mode = final.GetMode()
			}
			summary.CheckoutBranch = scrub(ar.redactor, final.GetCheckoutBranch())
			summary.HeadSha = scrub(ar.redactor, final.GetHeadSha())
			if final.GetWorkspaceRef() != "" {
				summary.WorkspaceRef = scrub(ar.redactor, final.GetWorkspaceRef())
			}
		}
	}
	if differ, ok := ar.workspace.(spi.WorkspaceDiffer); ok {
		if includePatch {
			patchCtx, cancel := context.WithTimeout(ctx, workspaceInspectionTimeout)
			diff, err := differ.Diff(patchCtx, ar.record.Workdir, true, maxWorkspacePatchInput)
			cancel()
			if err == nil && diff != nil {
				summary.DiffStats = workspaceDiffStats(diff, ar.redactor)
				summary.PatchPreview, summary.PatchTruncated = workspacePatchPreview(diff, ar.redactor)
				return summary
			}
			// A patch failure must not suppress the ordinary file statistics.
		}
		diff, err := inspectWorkspaceDiff(ctx, differ, ar.record.Workdir)
		if err == nil && diff != nil {
			summary.DiffStats = workspaceDiffStats(diff, ar.redactor)
		}
	}
	return summary
}

const workspaceInspectionTimeout = 3 * time.Second

func inspectWorkspaceDiff(ctx context.Context, differ spi.WorkspaceDiffer, workdir string) (*agentdv1.GetRunDiffResponse, error) {
	ctx, cancel := context.WithTimeout(ctx, workspaceInspectionTimeout)
	defer cancel()
	return differ.Diff(ctx, workdir, false, 0)
}

func workspaceDiffStats(diff *agentdv1.GetRunDiffResponse, r *Redactor) *agentdv1.WorkspaceDiffStats {
	const maxFiles = 256
	files := diff.GetFiles()
	stats := &agentdv1.WorkspaceDiffStats{
		FilesChanged: int32(min(len(files), math.MaxInt32)), Dirty: diff.GetDirty() || len(files) != 0, Truncated: len(files) > maxFiles,
		Files: make([]*agentdv1.WorkspaceDiffFile, 0, min(len(files), maxFiles)),
	}
	var additions, deletions int64
	for i, file := range files {
		additions += int64(file.GetAdditions())
		deletions += int64(file.GetDeletions())
		if i < maxFiles {
			stats.Files = append(stats.Files, &agentdv1.WorkspaceDiffFile{
				Path: scrub(r, file.GetPath()), Status: scrub(r, file.GetStatus()),
				Additions: file.GetAdditions(), Deletions: file.GetDeletions(),
			})
		}
	}
	stats.Additions, stats.Deletions = int32(min(additions, math.MaxInt32)), int32(min(deletions, math.MaxInt32))
	return stats
}

func (k *Kernel) persistTerminal(ctx context.Context, rec spi.RunRecord, report *agentdv1.CompleteRunRequest, seq uint64, fenced bool) (*agentdv1.RecordEnvelope, error) {
	report.RunId, report.LeaseEpoch = rec.RunID, rec.LeaseEpoch
	completed := report.GetCompletedAt().AsTime()
	rec.State, rec.CleanupState = report.GetTerminalState(), report.GetCleanupState()
	rec.NativeSessionHandle = report.GetNativeSessionHandle()
	rec.UpdatedAt, rec.CompletedAt = completed, &completed

	terminal := &agentdv1.RecordEnvelope{
		RunId: rec.RunID, SessionId: rec.SessionID, StreamId: rec.StreamID,
		Seq: seq + 1, ObservedAt: report.GetCompletedAt(),
		Payload: &agentdv1.RecordEnvelope_ControlEvent{ControlEvent: &agentdv1.ControlEvent{
			Kind:     agentdv1.ControlEventKind_CONTROL_EVENT_KIND_RUN_TERMINAL,
			RunState: rec.State, CleanupState: rec.CleanupState,
			Usage: report.GetUsage(), Failure: report.GetFailure(),
		}},
	}
	metadata := spi.TerminalRunMetadata{
		FinalSummary: report.GetFinalSummary(), WorkspaceSummary: report.GetWorkspaceSummary(),
		AppliedSkills: report.GetAppliedSkills(), StructuredOutput: report.GetStructuredOutput(), RecoveryHandoff: report.GetRecoveryHandoff(),
	}
	// Only the remote completion outbox may retain the preview. Run metadata
	// also feeds local sync and session discovery, independently of this lease.
	if ws := metadata.WorkspaceSummary; ws.GetPatchPreview() != "" || ws.GetPatchTruncated() {
		metadata.WorkspaceSummary = proto.CloneOf(ws)
		metadata.WorkspaceSummary.PatchPreview = ""
		metadata.WorkspaceSummary.PatchTruncated = false
	}
	if rec.LeaseEpoch <= 0 || fenced {
		report = nil
	}
	if err := k.store.FinishRun(ctx, rec, terminal, report, fenced, metadata); err != nil {
		return nil, err
	}
	return terminal, nil
}
