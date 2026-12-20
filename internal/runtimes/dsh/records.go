package dsh

import (
	"encoding/json"
	"slices"

	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

type notification struct {
	SessionID, ParentSessionID, ChildSessionID, Status string
	Model                                              string `json:"model"`
	ModelID                                            string `json:"modelId"`
	RequestID, ToolName, Reason                        string
	Questions                                          []question
	Event                                              struct {
		Type string
		Data json.RawMessage
	}
}

func (s *session) notification(f frame, line string) {
	p := f.Params
	id := p.SessionID
	if f.Method == "subagent.started" || f.Method == "subagent.finished" {
		id = p.ParentSessionID
	}
	path, known := s.paths[id]
	// SDK notifications can include unrelated sessions.
	if !known {
		if f.ID != nil {
			s.fail("DSH interaction outside session tree")
		}
		return
	}
	s.native(id, f.Method, line)
	if len(f.ID) > 0 {
		if s.turn == "" {
			s.fail("unexpected DSH callback outside a prompt")
			return
		}
		s.interact(f)
		return
	}
	switch f.Method {
	case "user-question.cancelled":
		for key, item := range s.pending {
			if item.nativeID == p.RequestID && item.session == id && len(item.questions) > 0 {
				s.resolve(key, "cancelled")
			}
		}
	case "subagent.started":
		child := p.ChildSessionID
		if _, exists := s.paths[child]; exists || child == "" || len(path) >= 64 {
			return
		}
		s.paths[child] = append(slices.Clone(path), child)
		model := p.Model
		if model == "" {
			model = p.ModelID
		}
		if model != "" {
			s.models[child] = model
		}
		event := &pb.SemanticEvent{Kind: pb.SemanticEventKind_SEMANTIC_EVENT_KIND_SUBAGENT_LINKED, ChildSessionId: child}
		if model != "" {
			event.TurnModel = &pb.TurnModelOptions{Model: model}
		}
		s.semantic(id, event)
	case "session.event":
		if s.turn != "" {
			s.project(id, p.Event.Type, p.Event.Data)
		}
	}
}

func (s *session) project(id, kind string, raw json.RawMessage) {
	var data struct {
		ContextWindow           int64
		Name, CallID, Arguments string
		Reason                  struct{ Kind string }
		Message                 json.RawMessage
		Usage                   *struct{ InputTokens, OutputTokens, CacheReadTokens, CacheWriteTokens, ReasoningTokens int64 }
	}
	switch kind {
	case "request/context", "turn/end", "assistant/message", "tool/call", "tool/result":
	default:
		return
	}
	if json.Unmarshal(raw, &data) != nil {
		s.fail("invalid DSH session event")
		return
	}
	switch kind {
	case "request/context":
		if id == s.handle {
			s.window = data.ContextWindow
		}
	case "turn/end":
		if id == s.handle {
			s.reason = data.Reason.Kind
		}
	case "assistant/message":
		var msg struct{ Content []struct{ Type, Text string } }
		if json.Unmarshal(data.Message, &msg) != nil {
			s.fail("invalid DSH assistant message")
			return
		}
		for _, block := range msg.Content {
			if block.Type == "text" && block.Text != "" {
				s.semantic(id, &pb.SemanticEvent{Kind: pb.SemanticEventKind_SEMANTIC_EVENT_KIND_ASSISTANT_TEXT_DELTA, Text: block.Text})
			}
		}
		if u := data.Usage; u != nil {
			if s.usage == nil {
				s.usage = &pb.UsageMetrics{Source: pb.UsageSource_USAGE_SOURCE_RUNTIME_REPORTED, Scope: pb.UsageScope_USAGE_SCOPE_CUMULATIVE, ProviderId: provider, ModelId: s.model}
			}
			s.usage.IncludesChildren = s.usage.IncludesChildren || id != s.handle
			s.usage.InputTokens += u.InputTokens
			s.usage.OutputTokens += u.OutputTokens
			s.usage.CacheReadTokens += u.CacheReadTokens
			s.usage.CacheWriteTokens += u.CacheWriteTokens
			s.usage.ReasoningTokens += u.ReasoningTokens
			s.usage.ContextWindowTokens = s.window
			s.control(&pb.ControlEvent{Kind: pb.ControlEventKind_CONTROL_EVENT_KIND_USAGE_REPORTED, Usage: proto.CloneOf(s.usage)})
		}
	case "tool/call":
		s.semantic(id, &pb.SemanticEvent{Kind: pb.SemanticEventKind_SEMANTIC_EVENT_KIND_TOOL_CALL_STARTED, ToolCallId: data.CallID, ToolName: data.Name, ArgumentsJson: data.Arguments})
	case "tool/result":
		var msg struct {
			CallID, ToolCallID, ToolName, Name string
			IsError                            bool
		}
		if json.Unmarshal(data.Message, &msg) != nil {
			s.fail("invalid DSH tool result")
			return
		}
		if msg.CallID == "" {
			msg.CallID = msg.ToolCallID
		}
		if msg.ToolName == "" {
			msg.ToolName = msg.Name
		}
		s.semantic(id, &pb.SemanticEvent{Kind: pb.SemanticEventKind_SEMANTIC_EVENT_KIND_TOOL_CALL_COMPLETED, ToolCallId: msg.CallID, ToolName: msg.ToolName, IsError: msg.IsError, ResultJson: string(data.Message)})
	}
}

func (s *session) envelope(id string) *pb.RecordEnvelope {
	s.seq++
	return &pb.RecordEnvelope{RunId: s.runID, SessionId: s.sessionID, StreamId: s.stream, NativeSessionId: id, AgentPath: slices.Clone(s.paths[id]), TurnId: s.turn, Seq: s.seq, ObservedAt: timestamppb.Now()}
}

func (s *session) emit(rec *pb.RecordEnvelope) {
	if len(s.events) >= cap(s.events)-2 {
		s.fail("DSH event consumer fell behind")
		return
	}
	s.events <- rec
}

func (s *session) native(id, method, line string) {
	rec := s.envelope(id)
	rec.Payload = &pb.RecordEnvelope_NativeFrame{NativeFrame: &pb.NativeFrame{ProtocolFamily: pb.ProtocolFamily_PROTOCOL_FAMILY_DSH, Direction: pb.FrameDirection_FRAME_DIRECTION_INBOUND, FrameType: method, RawJson: line}}
	s.emit(rec)
}

func (s *session) semantic(id string, event *pb.SemanticEvent) {
	if event.GetTurnModel().GetModel() == "" {
		if model := s.models[id]; model != "" {
			event.TurnModel = &pb.TurnModelOptions{Model: model}
		}
	}
	rec := s.envelope(id)
	rec.Payload = &pb.RecordEnvelope_SemanticEvent{SemanticEvent: event}
	s.emit(rec)
}

func (s *session) control(ev *pb.ControlEvent) { s.controlFor(s.handle, ev) }

func (s *session) controlFor(id string, ev *pb.ControlEvent) {
	rec := s.envelope(id)
	rec.Payload = &pb.RecordEnvelope_ControlEvent{ControlEvent: ev}
	s.emit(rec)
}

func (s *session) finish() {
	defer close(s.events)
	for id := range s.pending {
		s.resolve(id, "session closed")
	}
	if s.turn != "" && s.state != pb.RunState_RUN_STATE_FAILED {
		s.state = pb.RunState_RUN_STATE_CANCELLED
		s.failure = &pb.FailureDetail{Code: pb.FailureCode_FAILURE_CODE_CANCELLED, Message: "DSH turn cancelled"}
	}
	for _, control := range []*pb.ControlEvent{
		{Kind: pb.ControlEventKind_CONTROL_EVENT_KIND_SESSION_CLOSED, CleanupState: s.cleanup},
		{Kind: pb.ControlEventKind_CONTROL_EVENT_KIND_RUN_TERMINAL, RunState: s.state, Failure: s.failure, CleanupState: s.cleanup, Usage: s.usage},
	} {
		rec := s.envelope(s.handle)
		rec.Payload = &pb.RecordEnvelope_ControlEvent{ControlEvent: control}
		s.events <- rec
	}
}
