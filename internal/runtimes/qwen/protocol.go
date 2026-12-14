package qwen

import (
	"encoding/json"
	"errors"
	"strings"
	"time"

	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	"github.com/google/uuid"
	"google.golang.org/protobuf/types/known/timestamppb"
)

type frame struct {
	Type      string
	Subtype   string
	SessionID string `json:"session_id"`
	RequestID string `json:"request_id"`
	IsError   bool   `json:"is_error"`
	Request   struct {
		Subtype string
		Tool    string `json:"tool_name"`
		Input   json.RawMessage
	}
	Response struct {
		Subtype string
		ID      string `json:"request_id"`
	}
	Message struct{ Content json.RawMessage }
	Usage   *struct {
		Input  *int64 `json:"input_tokens"`
		Output *int64 `json:"output_tokens"`
	}
}
type block struct {
	Type, Text, ID, Name string
	Input, Content       json.RawMessage
	ToolID               string `json:"tool_use_id"`
	Error                bool   `json:"is_error"`
}

func (s *session) request(id, subtype string) {
	s.send("control_request", map[string]any{"type": "control_request", "request_id": id, "request": map[string]string{"subtype": subtype}})
}
func (s *session) send(kind string, value any) {
	if s.fatal != nil {
		return
	}
	data, err := json.Marshal(value)
	if err != nil || len(data) >= maxFrame {
		s.fatal = errors.New("invalid Qwen SDK outbound frame")
		return
	}
	select {
	case s.writes <- append(data, '\n'):
		if kind != "" {
			s.native(kind, string(data), pb.FrameDirection_FRAME_DIRECTION_OUTBOUND)
		}
	default:
		s.fatal = errors.New("Qwen SDK write queue exhausted")
	}
}
func (s *session) receive(raw string) error {
	if strings.TrimSpace(raw) == "" {
		return nil
	}
	var f frame
	if json.Unmarshal([]byte(raw), &f) != nil || f.Type == "" {
		return errors.New("malformed Qwen SDK frame")
	}
	s.native(f.Type, raw, pb.FrameDirection_FRAME_DIRECTION_INBOUND)
	switch f.Type {
	case "control_response":
		switch {
		case f.Response.ID != "" && f.Response.ID == s.initID:
			if f.Response.Subtype != "success" {
				return errors.New("Qwen SDK initialization rejected")
			}
			s.initID = ""
			s.control(&pb.ControlEvent{Kind: pb.ControlEventKind_CONTROL_EVENT_KIND_SESSION_OPENED, Capabilities: capabilities()})
			close(s.ready)
		case f.Response.ID != "" && f.Response.ID == s.interruptID && f.Response.Subtype != "success":
			return errors.New("Qwen SDK interrupt rejected")
		}
	case "control_request":
		return s.permission(f)
	case "control_cancel_request":
		for id, p := range s.pending {
			if p.wire == f.RequestID {
				s.resolved(id)
			}
		}
	case "assistant", "user":
		if s.turn == "" {
			return nil
		}
		var blocks []block
		if json.Unmarshal(f.Message.Content, &blocks) != nil {
			if f.Type == "user" {
				return nil
			}
			return errors.New("malformed Qwen assistant blocks")
		}
		for _, b := range blocks {
			switch {
			case f.Type == "assistant" && b.Type == "text" && b.Text != "":
				s.semantic(&pb.SemanticEvent{Kind: pb.SemanticEventKind_SEMANTIC_EVENT_KIND_ASSISTANT_TEXT_DELTA, Text: b.Text})
			case f.Type == "assistant" && b.Type == "tool_use":
				s.semantic(&pb.SemanticEvent{Kind: pb.SemanticEventKind_SEMANTIC_EVENT_KIND_TOOL_CALL_STARTED, ToolCallId: b.ID, ToolName: b.Name, ArgumentsJson: string(b.Input)})
			case f.Type == "user" && b.Type == "tool_result":
				s.semantic(&pb.SemanticEvent{Kind: pb.SemanticEventKind_SEMANTIC_EVENT_KIND_TOOL_CALL_COMPLETED, ToolCallId: b.ToolID, ResultJson: string(b.Content), IsError: b.Error})
			}
		}
	case "result":
		if s.turn == "" || f.SessionID != "" && f.SessionID != s.handle {
			return errors.New("unexpected Qwen result")
		}
		for id := range s.pending {
			s.resolved(id)
		}
		if u := f.Usage; u != nil && u.Input != nil && u.Output != nil && *u.Input >= 0 && *u.Output >= 0 {
			s.control(&pb.ControlEvent{Kind: pb.ControlEventKind_CONTROL_EVENT_KIND_USAGE_REPORTED, Usage: &pb.UsageMetrics{InputTokens: *u.Input, OutputTokens: *u.Output, Source: pb.UsageSource_USAGE_SOURCE_RUNTIME_REPORTED, Scope: pb.UsageScope_USAGE_SCOPE_DELTA}})
		}
		switch {
		case s.interruptID != "":
			s.outcome = pb.RunState_RUN_STATE_CANCELLED
			s.failure = &pb.FailureDetail{Code: pb.FailureCode_FAILURE_CODE_CANCELLED, Message: "Qwen turn interrupted"}
		case f.IsError || f.Subtype != "success":
			s.outcome = pb.RunState_RUN_STATE_FAILED
			s.failure = &pb.FailureDetail{Code: pb.FailureCode_FAILURE_CODE_INTERNAL, Message: "Qwen SDK reported a failed turn"}
		default:
			s.outcome = pb.RunState_RUN_STATE_SUCCEEDED
		}
		s.control(&pb.ControlEvent{Kind: pb.ControlEventKind_CONTROL_EVENT_KIND_TURN_ENDED, RunState: s.outcome, Failure: s.failure, InputId: s.active.id, CommandId: s.active.command})
		s.turn, s.interruptID, s.abortDeadline = "", "", nil
		s.active = input{}
		if len(s.queue) > 0 && s.fatal == nil {
			next := s.queue[0]
			s.queue[0] = input{}
			s.queue = s.queue[1:]
			return s.start(next)
		}
	}
	return s.fatal
}

type permission struct {
	wire    string
	input   json.RawMessage
	expires time.Time
}

func (s *session) permission(f frame) error {
	if f.RequestID == "" || len(s.pending) >= 128 {
		return errors.New("invalid or excessive Qwen approvals")
	}
	for _, p := range s.pending {
		if p.wire == f.RequestID {
			return nil
		}
	}
	if f.Request.Subtype != "can_use_tool" {
		s.send("control_response", map[string]any{"type": "control_response", "response": map[string]any{"subtype": "error", "request_id": f.RequestID, "error": "unsupported request"}})
		return s.fatal
	}
	id := uuid.NewString()
	p := permission{f.RequestID, f.Request.Input, time.Now().Add(s.ttl)}
	s.pending[id] = p
	switch {
	case s.deny || s.turn == "" || s.interruptID != "" || f.Request.Tool == "" || len(p.input) == 0 || p.input[0] != '{':
		s.resolve(id, false)
	case s.mode == "auto":
		s.resolve(id, true)
	default:
		s.control(&pb.ControlEvent{Kind: pb.ControlEventKind_CONTROL_EVENT_KIND_INTERACTION_REQUESTED, RunState: pb.RunState_RUN_STATE_WAITING_INTERACTION, Interaction: &pb.InteractionRequest{Kind: "approval", RequestId: id, Prompt: f.Request.Tool + " " + string(p.input), ExpiresAt: timestamppb.New(p.expires), TimeoutSeconds: int32(s.ttl / time.Second), TimeoutAction: "deny"}})
	}
	return s.fatal
}
func (s *session) resolved(id string) {
	delete(s.pending, id)
	s.control(&pb.ControlEvent{Kind: pb.ControlEventKind_CONTROL_EVENT_KIND_INTERACTION_RESOLVED, Interaction: &pb.InteractionRequest{Kind: "approval", RequestId: id}})
}
func (s *session) resolve(id string, approved bool) {
	p := s.pending[id]
	body := map[string]any{"behavior": "deny", "message": "Permission denied"}
	if approved {
		body = map[string]any{"behavior": "allow", "updatedInput": p.input}
	}
	s.send("control_response", map[string]any{"type": "control_response", "response": map[string]any{"subtype": "success", "request_id": p.wire, "response": body}})
	s.resolved(id)
}

func (s *session) emit(r *pb.RecordEnvelope, terminal bool) {
	if !terminal && len(s.events) >= cap(s.events)-3 {
		s.fatal = errors.New("Qwen SDK event buffer exhausted")
		return
	}
	s.seq++
	r.StreamId, r.Seq, r.SessionId, r.RunId, r.TurnId, r.NativeSessionId = s.streamID, s.seq, s.sessionID, s.runID, s.turn, s.handle
	r.ObservedAt = timestamppb.Now()
	s.events <- r
}
func (s *session) native(kind, raw string, direction pb.FrameDirection) {
	s.emit(&pb.RecordEnvelope{Payload: &pb.RecordEnvelope_NativeFrame{NativeFrame: &pb.NativeFrame{ProtocolFamily: pb.ProtocolFamily_PROTOCOL_FAMILY_QWEN, FrameType: kind, Direction: direction, RawJson: raw}}}, false)
}
func (s *session) semantic(e *pb.SemanticEvent) {
	s.emit(&pb.RecordEnvelope{Payload: &pb.RecordEnvelope_SemanticEvent{SemanticEvent: e}}, false)
}
func (s *session) control(e *pb.ControlEvent) {
	s.emit(&pb.RecordEnvelope{Payload: &pb.RecordEnvelope_ControlEvent{ControlEvent: e}}, false)
}
func (s *session) finish(force bool, err error) {
	switch {
	case err != nil:
		s.outcome = pb.RunState_RUN_STATE_FAILED
		s.failure = &pb.FailureDetail{Code: pb.FailureCode_FAILURE_CODE_PROCESS_CRASHED, Message: err.Error()}
	case force || s.turn != "":
		s.outcome = pb.RunState_RUN_STATE_CANCELLED
		s.failure = &pb.FailureDetail{Code: pb.FailureCode_FAILURE_CODE_CANCELLED, Message: "Qwen session closed"}
	case s.outcome == pb.RunState_RUN_STATE_UNSPECIFIED:
		s.outcome = pb.RunState_RUN_STATE_SUCCEEDED
	}
	for id := range s.pending {
		s.resolved(id)
	}
	if s.turn != "" {
		s.emit(&pb.RecordEnvelope{Payload: &pb.RecordEnvelope_ControlEvent{ControlEvent: &pb.ControlEvent{Kind: pb.ControlEventKind_CONTROL_EVENT_KIND_TURN_ENDED, RunState: s.outcome, Failure: s.failure, InputId: s.active.id}}}, true)
	}
	for _, kind := range []pb.ControlEventKind{pb.ControlEventKind_CONTROL_EVENT_KIND_RUN_TERMINAL, pb.ControlEventKind_CONTROL_EVENT_KIND_SESSION_CLOSED} {
		s.emit(&pb.RecordEnvelope{Payload: &pb.RecordEnvelope_ControlEvent{ControlEvent: &pb.ControlEvent{Kind: kind, RunState: s.outcome, Failure: s.failure, CleanupState: s.cleanup}}}, true)
	}
}
