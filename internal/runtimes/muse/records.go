package muse

import (
	"encoding/json"
	"errors"

	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	"google.golang.org/protobuf/types/known/timestamppb"
)

type notification struct {
	SessionID, TurnID, Terminal, Field, ItemID, Delta, Mode string
	Item                                                    struct{ ItemID, TurnID, Kind, Text, ChildSessionID, CallID, Tool, Args, Status, VisibleOutput string }
	Cumulative                                              *struct{ PromptTokens, OutputTokens int64 }
}

func (s *session) receive(line, id string, result any) (bool, error) {
	var f struct {
		JSONRPC, Method   string
		ID, Error, Result json.RawMessage
		Params            notification
	}
	invalid := errors.New("invalid MSP frame")
	if json.Unmarshal([]byte(line), &f) != nil || f.JSONRPC != "2.0" {
		return false, invalid
	}
	if f.Method == "" {
		var key string
		if id == "" || json.Unmarshal(f.ID, &key) != nil || key != id {
			return false, invalid
		}
		if f.Error != nil {
			return true, errors.New("Muse rejected request")
		}
		if string(f.Result) == "null" || json.Unmarshal(f.Result, result) != nil {
			return false, invalid
		}
		return true, nil
	}
	if len(f.ID) > 0 {
		if !s.send(object{"jsonrpc": "2.0", "id": f.ID, "error": object{"code": -32601, "message": "unsupported interaction"}}) {
			return false, invalid
		}
		return false, nil
	}
	p := f.Params
	if s.handle == "" || s.handle != p.SessionID {
		return false, nil
	}
	if f.Method == "session/approvalModeChanged" && p.Mode != "denyUnmatched" {
		return false, invalid
	}
	if s.turn == "" || p.TurnID != "" && p.TurnID != s.turn || p.Item.TurnID != "" && p.Item.TurnID != s.turn {
		return false, nil
	}
	rec := s.envelope()
	rec.Payload = &pb.RecordEnvelope_NativeFrame{NativeFrame: &pb.NativeFrame{ProtocolFamily: pb.ProtocolFamily_PROTOCOL_FAMILY_MUSE, Direction: pb.FrameDirection_FRAME_DIRECTION_INBOUND, FrameType: f.Method, RawJson: line}}
	s.emit(rec)
	item := p.Item
	if item.Kind == "toolCall" && (f.Method == "item/started" || f.Method == "item/completed") {
		id := item.CallID
		if id == "" {
			id = item.ItemID
		}
		if id != "" {
			ev := &pb.SemanticEvent{ToolCallId: id, ToolName: item.Tool, Kind: pb.SemanticEventKind_SEMANTIC_EVENT_KIND_TOOL_CALL_STARTED}
			if json.Valid([]byte(item.Args)) {
				ev.ArgumentsJson = item.Args
			}
			if f.Method == "item/completed" {
				ev.Kind = pb.SemanticEventKind_SEMANTIC_EVENT_KIND_TOOL_CALL_COMPLETED
				ev.IsError = item.Status != "completed"
				ev.Attributes = map[string]string{"status": item.Status}
				output, _ := json.Marshal(item.VisibleOutput)
				ev.ResultJson = string(output)
			}
			s.semantic(ev)
		}
	}
	switch f.Method {
	case "item/started":
		if item.Kind == "agentMessage" && item.ItemID != "" {
			s.texts[item.ItemID] = 0
		}
		if item.ChildSessionID != "" {
			s.semantic(&pb.SemanticEvent{Kind: pb.SemanticEventKind_SEMANTIC_EVENT_KIND_SUBAGENT_LINKED, ChildSessionId: item.ChildSessionID})
		}
	case "item/delta":
		if n, ok := s.texts[p.ItemID]; ok && p.Field == "text" && p.Delta != "" {
			s.texts[p.ItemID] = n + len(p.Delta)
			s.text(p.Delta)
		}
	case "item/completed":
		if item.Kind == "agentMessage" {
			if n := s.texts[item.ItemID]; len(item.Text) > n {
				s.text(item.Text[n:])
			}
			delete(s.texts, item.ItemID)
		}
	case "session/tokenUsage":
		if u := p.Cumulative; u != nil {
			s.usage = &pb.UsageMetrics{Scope: pb.UsageScope_USAGE_SCOPE_CUMULATIVE, Source: pb.UsageSource_USAGE_SOURCE_RUNTIME_REPORTED, InputTokens: u.PromptTokens, OutputTokens: u.OutputTokens}
			s.control(&pb.ControlEvent{Kind: pb.ControlEventKind_CONTROL_EVENT_KIND_USAGE_REPORTED, Usage: s.usage})
		}
	case "turn/completed":
		if p.TurnID != s.turn {
			return false, invalid
		}
		end := &pb.ControlEvent{Kind: pb.ControlEventKind_CONTROL_EVENT_KIND_TURN_ENDED}
		switch p.Terminal {
		case "completed":
			s.state = pb.RunState_RUN_STATE_SUCCEEDED
			end.ForkAnchor = s.turn
		case "cancelled":
			s.state = pb.RunState_RUN_STATE_CANCELLED
		default:
			s.state = pb.RunState_RUN_STATE_FAILED
			s.failure = &pb.FailureDetail{Code: pb.FailureCode_FAILURE_CODE_INTERNAL, Message: "Muse reported failed turn"}
		}
		end.RunState = s.state
		end.Failure = s.failure
		s.control(end)
		s.turn = ""
		s.abortTimer = nil
	}
	return false, nil
}

func (s *session) text(text string) {
	s.semantic(&pb.SemanticEvent{Kind: pb.SemanticEventKind_SEMANTIC_EVENT_KIND_ASSISTANT_TEXT_DELTA, Text: text})
}

func (s *session) envelope() *pb.RecordEnvelope {
	s.seq++
	return &pb.RecordEnvelope{RunId: s.runID, SessionId: s.sessionID, StreamId: s.stream, Seq: s.seq, TurnId: s.turn, NativeSessionId: s.handle, ObservedAt: timestamppb.Now()}
}

func (s *session) emit(rec *pb.RecordEnvelope) {
	if len(s.events) >= cap(s.events)-2 {
		s.fail("Muse event queue exhausted")
		return
	}
	s.events <- rec
}

func (s *session) semantic(ev *pb.SemanticEvent) {
	r := s.envelope()
	r.Payload = &pb.RecordEnvelope_SemanticEvent{SemanticEvent: ev}
	s.emit(r)
}

func (s *session) control(ev *pb.ControlEvent) {
	r := s.envelope()
	r.Payload = &pb.RecordEnvelope_ControlEvent{ControlEvent: ev}
	s.emit(r)
}
