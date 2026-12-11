package pi

import (
	"encoding/json"

	"agentd.dev/agentd/internal/runtimes"
	"agentd.dev/agentd/internal/spi"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	"github.com/google/uuid"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

type assistantMessage struct {
	Role         string          `json:"role"`
	StopReason   string          `json:"stopReason"`
	ErrorMessage string          `json:"errorMessage"`
	Error        json.RawMessage `json:"error"`
	StatusCode   int             `json:"statusCode"`
	HTTPStatus   int             `json:"http_status"`
	Model        string          `json:"model"`
	Provider     string          `json:"provider"`
	Usage        *usage          `json:"usage"`
	Content      []content       `json:"content"`
}

type content struct {
	ID   string `json:"id"`
	Name string `json:"name"`
}

type usage struct {
	Input         *int64 `json:"input"`
	Output        *int64 `json:"output"`
	CacheRead     *int64 `json:"cacheRead"`
	CacheWrite    *int64 `json:"cacheWrite"`
	Reasoning     *int64 `json:"reasoningTokens"`
	ContextWindow *int64 `json:"contextWindow"`
	ContextUsed   *int64 `json:"contextUsedTokens"`
	Model         string `json:"model"`
	Provider      string `json:"provider"`
	Cost          struct {
		Total *float64 `json:"total"`
	} `json:"cost"`
}

type messageEvent struct {
	Message json.RawMessage `json:"message"`
	Delta   struct {
		Type         string           `json:"type"`
		Text         string           `json:"delta"`
		ContentIndex int              `json:"contentIndex"`
		Partial      assistantMessage `json:"partial"`
	} `json:"assistantMessageEvent"`
}

type toolEvent struct {
	ID            string          `json:"toolCallId"`
	Name          string          `json:"toolName"`
	Args          json.RawMessage `json:"args"`
	Result        json.RawMessage `json:"result"`
	PartialResult json.RawMessage `json:"partialResult"`
	IsError       bool            `json:"isError"`
}

func (s *session) project(event frame, raw string) {
	switch event.Type {
	case "agent_start":
		if !s.inAgentCycle && s.outcome != pb.RunState_RUN_STATE_UNSPECIFIED {
			s.stderr.Reset()
		}
		s.setBusy(true)
		s.inAgentCycle = true
		s.outcome, s.failure = pb.RunState_RUN_STATE_UNSPECIFIED, nil
		s.statsID, s.statsTurnID, s.wantContextStats = "", "", false
		if s.turnID == "" {
			s.turnID = uuid.NewString()
		}
		s.emitControl(&pb.ControlEvent{Kind: pb.ControlEventKind_CONTROL_EVENT_KIND_TURN_STARTED, RunState: pb.RunState_RUN_STATE_RUNNING})
	case "turn_start":
		s.setBusy(true)
		if !s.inAgentCycle {
			if s.turnID == "" {
				s.turnID = uuid.NewString()
			}
			s.emitControl(&pb.ControlEvent{Kind: pb.ControlEventKind_CONTROL_EVENT_KIND_TURN_STARTED, RunState: pb.RunState_RUN_STATE_RUNNING})
		}
	case "message_update":
		s.messageDelta(raw)
	case "message_end", "turn_end":
		s.messageOutcome(event.Type, raw)
	case "tool_execution_start", "tool_execution_update", "tool_execution_end":
		s.toolProjection(event.Type, raw)
	case "agent_error", "error":
		s.outcome = pb.RunState_RUN_STATE_FAILED
		s.failure = s.rpcFailure(event)
	case "agent_end":
		// Older Pi versions end the agent cycle at agent_end. Newer
		// versions include willRetry and send agent_settled separately.
		if event.WillRetry == nil {
			s.settle(false)
		}
	case "agent_settled":
		if runtimes.DiagnosticText(event.Error) != "" && !event.Aborted {
			s.outcome, s.failure = pb.RunState_RUN_STATE_FAILED, s.rpcFailure(event)
		}
		s.settle(event.Aborted)
	}
}

func (s *session) messageDelta(raw string) {
	var event messageEvent
	if json.Unmarshal([]byte(raw), &event) != nil {
		return
	}
	delta := event.Delta
	record := &pb.SemanticEvent{Text: delta.Text}
	switch delta.Type {
	case "text_delta":
		record.Kind = pb.SemanticEventKind_SEMANTIC_EVENT_KIND_ASSISTANT_TEXT_DELTA
	case "thinking_delta":
		record.Kind = pb.SemanticEventKind_SEMANTIC_EVENT_KIND_REASONING_DELTA
	case "toolcall_delta":
		record.Kind = pb.SemanticEventKind_SEMANTIC_EVENT_KIND_TOOL_CALL_DELTA
		if delta.ContentIndex >= 0 && delta.ContentIndex < len(delta.Partial.Content) {
			part := delta.Partial.Content[delta.ContentIndex]
			record.ToolCallId, record.ToolName = part.ID, part.Name
		}
	default:
		return
	}
	s.emitSemantic(record)
}

func (s *session) toolProjection(kind, raw string) {
	var tool toolEvent
	if json.Unmarshal([]byte(raw), &tool) != nil {
		return
	}
	ev := &pb.SemanticEvent{ToolCallId: tool.ID, ToolName: tool.Name, IsError: tool.IsError}
	switch kind {
	case "tool_execution_start":
		ev.Kind, ev.ArgumentsJson = pb.SemanticEventKind_SEMANTIC_EVENT_KIND_TOOL_CALL_STARTED, string(tool.Args)
	case "tool_execution_update":
		ev.Kind, ev.ResultJson = pb.SemanticEventKind_SEMANTIC_EVENT_KIND_TOOL_CALL_DELTA, string(tool.PartialResult)
	case "tool_execution_end":
		ev.Kind, ev.ResultJson = pb.SemanticEventKind_SEMANTIC_EVENT_KIND_TOOL_CALL_COMPLETED, string(tool.Result)
	}
	s.emitSemantic(ev)
}

func (s *session) messageOutcome(kind, raw string) {
	var event messageEvent
	var msg assistantMessage
	if json.Unmarshal([]byte(raw), &event) == nil {
		_ = json.Unmarshal(event.Message, &msg)
	}
	if kind == "message_end" {
		if msg.Role == "assistant" {
			s.recordUsage(msg.Usage, msg.Model, msg.Provider)
			s.setOutcome(msg)
		}
		return
	}
	if msg.Role == "assistant" {
		s.setOutcome(msg)
	}
	if !s.inAgentCycle {
		s.emitControl(&pb.ControlEvent{
			Kind: pb.ControlEventKind_CONTROL_EVENT_KIND_TURN_ENDED, RunState: s.outcome, Failure: proto.CloneOf(s.failure),
		})
		s.turnID = ""
	}
}

func (s *session) recordUsage(tokens *usage, model, provider string) {
	if tokens == nil || (tokens.Input == nil && tokens.Output == nil && tokens.CacheRead == nil && tokens.CacheWrite == nil &&
		tokens.Reasoning == nil && tokens.Cost.Total == nil && tokens.ContextUsed == nil && tokens.ContextWindow == nil) {
		return
	}
	if model == "" {
		model = tokens.Model
	}
	if model == "" {
		model = s.model.ID
	}
	if provider == "" {
		provider = tokens.Provider
	}
	if provider == "" {
		provider = s.model.Provider
	}
	if s.usage == nil {
		s.usage = &pb.UsageMetrics{
			Source: pb.UsageSource_USAGE_SOURCE_RUNTIME_REPORTED, Scope: pb.UsageScope_USAGE_SCOPE_CUMULATIVE,
			Complete: true, ModelId: model, ProviderId: provider,
		}
	} else {
		// A cumulative snapshot can span multiple models or providers.
		if model != "" && s.usage.ModelId != model {
			s.usage.ModelId = ""
		}
		if provider != "" && s.usage.ProviderId != provider {
			s.usage.ProviderId = ""
		}
	}
	s.usage.InputTokens += runtimes.Value(tokens.Input)
	s.usage.OutputTokens += runtimes.Value(tokens.Output)
	s.usage.CacheReadTokens += runtimes.Value(tokens.CacheRead)
	s.usage.CacheWriteTokens += runtimes.Value(tokens.CacheWrite)
	s.usage.ReasoningTokens += runtimes.Value(tokens.Reasoning)
	s.usage.EstimatedCostUsd += runtimes.Value(tokens.Cost.Total)
	s.usage.ContextUsedTokens = runtimes.Value(tokens.ContextUsed)
	s.wantContextStats = tokens.ContextUsed == nil
	s.usage.ContextWindowTokens = runtimes.Value(tokens.ContextWindow)
	if tokens.ContextWindow == nil && model == s.model.ID && provider == s.model.Provider {
		s.usage.ContextWindowTokens = s.model.ContextWindow
	}
	s.emitControl(&pb.ControlEvent{Kind: pb.ControlEventKind_CONTROL_EVENT_KIND_USAGE_REPORTED, Usage: proto.CloneOf(s.usage)})
}

func (s *session) setOutcome(msg assistantMessage) {
	switch msg.StopReason {
	case "error":
		s.outcome = pb.RunState_RUN_STATE_FAILED
		failure := runtimes.UpstreamFailure(spi.UpstreamFailureInput{Message: msg.ErrorMessage, HTTPStatus: max(msg.StatusCode, msg.HTTPStatus)}, msg.Error)
		s.failure = s.diagnostics.Failure(runtimes.WithUpstreamDetails(failure, s.failure))
	case "aborted":
		s.outcome = pb.RunState_RUN_STATE_CANCELLED
		s.failure = &pb.FailureDetail{Code: pb.FailureCode_FAILURE_CODE_CANCELLED, Message: "Pi turn aborted"}
	default:
		s.outcome, s.failure = pb.RunState_RUN_STATE_SUCCEEDED, nil
	}
}

func (s *session) settle(aborted bool) {
	s.finishInteractions("Pi interaction closed when the turn ended")
	if aborted {
		s.setOutcome(assistantMessage{StopReason: "aborted"})
	}
	if s.inAgentCycle || s.turnID != "" {
		if s.outcome == pb.RunState_RUN_STATE_FAILED {
			stderrFailure := s.diagnostics.Failure(s.stderr.Failure(pb.FailureCode_FAILURE_CODE_INTERNAL))
			s.failure = runtimes.WithUpstreamDetails(s.failure, stderrFailure)
		}
		if s.outcome == pb.RunState_RUN_STATE_UNSPECIFIED {
			s.outcome = pb.RunState_RUN_STATE_SUCCEEDED
		}
		s.emitControl(&pb.ControlEvent{
			Kind: pb.ControlEventKind_CONTROL_EVENT_KIND_TURN_ENDED, RunState: s.outcome, Failure: proto.CloneOf(s.failure),
		})
		s.requestContextStats()
		s.inAgentCycle = false
		s.turnID = ""
	}
	s.setBusy(false)
}

func (s *session) envelope() *pb.RecordEnvelope {
	s.seq++
	return &pb.RecordEnvelope{
		RunId: s.runID, SessionId: s.sessionID, StreamId: s.streamID, NativeSessionId: s.nativeID,
		TurnId: s.turnID, Seq: s.seq, ObservedAt: timestamppb.Now(),
	}
}

func (s *session) emit(rec *pb.RecordEnvelope) {
	if !s.recording {
		return
	}
	if len(s.events) >= eventBuffer {
		s.stopLocked(true, &pb.FailureDetail{
			Code: pb.FailureCode_FAILURE_CODE_INTERNAL, Message: "Pi record consumer fell behind",
		})
		return
	}
	s.events <- rec
}

func (s *session) native(kind, raw string) {
	if kind == "agent_start" || (kind == "turn_start" && s.turnID == "") {
		s.turnID = uuid.NewString()
	}
	rec := s.envelope()
	rec.Payload = &pb.RecordEnvelope_NativeFrame{NativeFrame: &pb.NativeFrame{
		ProtocolFamily: pb.ProtocolFamily_PROTOCOL_FAMILY_PI, Direction: pb.FrameDirection_FRAME_DIRECTION_INBOUND,
		FrameType: kind, RawJson: raw,
	}}
	s.emit(rec)
}

func (s *session) emitSemantic(ev *pb.SemanticEvent) {
	rec := s.envelope()
	rec.Payload = &pb.RecordEnvelope_SemanticEvent{SemanticEvent: ev}
	s.emit(rec)
}

func (s *session) control(ev *pb.ControlEvent) *pb.RecordEnvelope {
	rec := s.envelope()
	rec.Payload = &pb.RecordEnvelope_ControlEvent{ControlEvent: ev}
	return rec
}

func (s *session) emitControl(ev *pb.ControlEvent) {
	s.emit(s.control(ev))
}

func (s *session) finish() {
	s.mu.Lock()
	defer s.mu.Unlock()
	defer close(s.events)
	if !s.recording {
		return
	}
	s.finishInteractions("Pi interaction closed with the session")
	outcome, failure := s.outcome, s.failure
	switch {
	case s.processFailure != nil:
		outcome, failure = pb.RunState_RUN_STATE_FAILED, s.processFailure
		if runtimes.UpstreamObserved(s.failure) {
			failure = s.failure
		} else if upstream := s.stderr.Failure(failure.Code); upstream != nil {
			failure = s.diagnostics.Failure(upstream)
		}
	case s.busy:
		outcome = pb.RunState_RUN_STATE_CANCELLED
		failure = &pb.FailureDetail{Code: pb.FailureCode_FAILURE_CODE_CANCELLED, Message: "Pi session closed during a turn"}
	case outcome == pb.RunState_RUN_STATE_UNSPECIFIED:
		outcome = pb.RunState_RUN_STATE_SUCCEEDED
	}
	s.events <- s.control(&pb.ControlEvent{Kind: pb.ControlEventKind_CONTROL_EVENT_KIND_SESSION_CLOSED, CleanupState: s.cleanup})
	s.events <- s.control(&pb.ControlEvent{
		Kind: pb.ControlEventKind_CONTROL_EVENT_KIND_RUN_TERMINAL, RunState: outcome,
		CleanupState: s.cleanup, Failure: failure, Usage: proto.CloneOf(s.usage),
	})
}

// Pi's session stats optionally expose the current context estimate. Keep the
// counters derived from this attachment's messages, since session stats can also
// include history loaded when resuming. A stats reply never gates turn delivery.
func (s *session) requestContextStats() {
	if !s.wantContextStats || s.usage == nil || s.outcome != pb.RunState_RUN_STATE_SUCCEEDED {
		return
	}
	req := request{ID: uuid.NewString(), Type: "get_session_stats"}
	select {
	case s.writes <- req:
		s.statsID, s.statsTurnID = req.ID, s.turnID
	default:
	}
	s.wantContextStats = false
}

func (s *session) recordContextStats(event frame) {
	turnID := s.statsTurnID
	s.statsID, s.statsTurnID = "", ""
	var stats struct {
		ContextUsage *struct {
			Used   *int64 `json:"tokens"`
			Window *int64 `json:"contextWindow"`
		} `json:"contextUsage"`
	}
	if !event.Success || s.usage == nil || s.turnID != "" || json.Unmarshal(event.Data, &stats) != nil || stats.ContextUsage == nil {
		return
	}
	context := stats.ContextUsage
	if context.Used == nil && context.Window == nil {
		return
	}
	if context.Window != nil {
		s.usage.ContextWindowTokens = *context.Window
	}
	if context.Used != nil {
		s.usage.ContextUsedTokens = *context.Used
	}
	rec := s.control(&pb.ControlEvent{Kind: pb.ControlEventKind_CONTROL_EVENT_KIND_USAGE_REPORTED, Usage: proto.CloneOf(s.usage)})
	rec.TurnId = turnID
	s.emit(rec)
}
