package core

import (
	"context"
	"strings"
	"time"
	"unicode/utf8"

	"agentd.dev/agentd/internal/spi"
	agentdv1 "agentd.dev/agentd/sdk/go/agentd/v1"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

type runOutcome struct {
	terminal *agentdv1.ControlEvent
	lastTurn *agentdv1.ControlEvent
	usage    *agentdv1.UsageMetrics
	summary  string
	writeErr error
}

func (o *runOutcome) observe(rec *agentdv1.RecordEnvelope) {
	if event := rec.GetControlEvent(); event != nil {
		switch event.GetKind() {
		case agentdv1.ControlEventKind_CONTROL_EVENT_KIND_RUN_TERMINAL:
			o.terminal = event
		case agentdv1.ControlEventKind_CONTROL_EVENT_KIND_TURN_ENDED:
			o.lastTurn = event
		case agentdv1.ControlEventKind_CONTROL_EVENT_KIND_TURN_STARTED:
			o.summary = ""
		}
		if event.GetUsage() != nil {
			o.usage = mergeUsage(o.usage, event.GetUsage())
		}
	}
	if event := rec.GetSemanticEvent(); event.GetKind() == agentdv1.SemanticEventKind_SEMANTIC_EVENT_KIND_ASSISTANT_TEXT_DELTA && len(rec.GetAgentPath()) == 0 {
		o.summary += event.GetText()
		const maxSummaryBytes = 8192
		if len(o.summary) > maxSummaryBytes {
			offset := len(o.summary) - maxSummaryBytes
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
	if failure != nil {
		failure = proto.CloneOf(failure)
		ar.redactor.scrubFailure(failure)
	}
	return &agentdv1.CompleteRunRequest{
		TerminalState: state, CleanupState: ar.cleanup, NativeSessionHandle: handle,
		FinalSummary: summary, Usage: o.usage, Failure: failure, CompletedAt: timestamppb.Now(),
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
	inspector, ok := ar.workspace.(spi.WorkspaceInspector)
	if !ok {
		return nil
	}
	ctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	final, err := inspector.Inspect(ctx, ar.record.Workdir)
	if err != nil || final == nil {
		return nil
	}
	return &agentdv1.WorkspaceSummary{
		Driver: scrub(ar.redactor, ar.prepared.Driver), Mode: final.GetMode(), CheckoutBranch: scrub(ar.redactor, final.GetCheckoutBranch()),
		BaseSha: scrub(ar.redactor, ar.prepared.BaseSHA), ShadowGit: ar.prepared.ShadowGit, HeadSha: scrub(ar.redactor, final.GetHeadSha()), WorkspaceRef: scrub(ar.redactor, final.GetWorkspaceRef()),
		ManagedWorktree: ar.prepared.ManagedWT, CleanupPolicy: ar.prepared.CleanupPolicy,
	}
}

func (k *Kernel) persistTerminal(ctx context.Context, rec spi.RunRecord, report *agentdv1.CompleteRunRequest, seq uint64, fenced bool, ar *activeRun) (*agentdv1.RecordEnvelope, error) {
	report.RunId, report.LeaseEpoch = rec.RunID, rec.LeaseEpoch
	workspace := ar.inspectWorkspace(ctx)
	if workspace != nil {
		report.WorkspaceBranch, report.WorkspaceHeadSha = workspace.GetCheckoutBranch(), workspace.GetHeadSha()
	}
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
	summary := report.GetFinalSummary()
	if rec.LeaseEpoch <= 0 || fenced {
		report = nil
	}
	metadata := spi.TerminalRunMetadata{FinalSummary: summary, WorkspaceSummary: workspace}
	if err := k.store.FinishRun(ctx, rec, terminal, report, fenced, metadata); err != nil {
		return nil, err
	}
	return terminal, nil
}
