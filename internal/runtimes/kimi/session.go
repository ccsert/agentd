package kimi

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"sync"

	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	"github.com/google/uuid"
	"golang.org/x/net/websocket"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

type input struct {
	id, command, text, prompt string
	sender                    *pb.ActorRef
}
type session struct {
	*process
	*api
	run, sid, stream, model string
	events                  chan *pb.RecordEnvelope
	done, stop              chan struct{}
	once                    sync.Once
	workers                 sync.WaitGroup
	mu                      sync.Mutex
	active                  *input
	cleanupState            pb.CleanupState
	// Single writer: the WebSocket reader.
	lastState   pb.RunState
	lastFailure *pb.FailureDetail
	seq         uint64
	turn        string
	paths       map[string][]string
	items       map[string]string
}

func (s *session) StreamID() string { return s.stream }

func (s *session) NativeSessionHandle() string { return s.id }

func (s *session) EffectiveCapabilities() *pb.RuntimeCapabilities { return capabilities() }

func (s *session) Events() <-chan *pb.RecordEnvelope { return s.events }

func (s *session) submit(ctx context.Context, i *input) error {
	i.prompt = uuid.NewString()
	s.mu.Lock()
	defer s.mu.Unlock()
	select {
	case <-s.stop:
		return errors.New("KAP closed")
	default:
	}
	if s.active != nil {
		return errBusy
	}
	var ack struct {
		ID     string `json:"prompt_id"`
		Status string
	}
	err := s.call(ctx, "/sessions/"+s.id+"/prompts", object{"prompt_id": i.prompt, "content": []object{{"type": "text", "text": i.text}}}, &ack)
	if err != nil {
		return err
	}
	if ack.ID != i.prompt || ack.Status != "running" {
		return errors.New("KAP prompt not acknowledged")
	}
	s.active = i
	return nil
}

var errBusy = errors.New("KAP busy")

func (s *session) Deliver(ctx context.Context, id string, sender *pb.ActorRef, c *pb.DeliverInputCommand) (*pb.CommandResult, error) {
	r := &pb.CommandResult{CommandId: id, RunId: s.run, ProcessedAt: timestamppb.Now()}
	text, err := inputText(c.GetContent(), c.GetParts())
	if err != nil || text == "" || (c.GetMode() != pb.DeliveryMode_DELIVERY_MODE_WHEN_IDLE && c.GetMode() != pb.DeliveryMode_DELIVERY_MODE_UNSPECIFIED) {
		r.DeliveryStatus = pb.DeliveryStatus_DELIVERY_STATUS_REJECTED_UNSUPPORTED
		return r, nil
	}
	err = s.submit(ctx, &input{id: c.GetInputId(), command: id, text: text, sender: proto.CloneOf(sender)})
	if errors.Is(err, errBusy) {
		r.DeliveryStatus = pb.DeliveryStatus_DELIVERY_STATUS_REJECTED_BUSY
		return r, nil
	}
	if err != nil {
		s.shutdown()
		return nil, err
	}
	r.Accepted = true
	r.DeliveryStatus = pb.DeliveryStatus_DELIVERY_STATUS_STARTED
	return r, nil
}

func (s *session) Abort(ctx context.Context, _ string) error {
	s.mu.Lock()
	i := s.active
	s.mu.Unlock()
	if i == nil {
		return nil
	}
	return s.call(ctx, "/sessions/"+s.id+"/prompts/"+i.prompt+":abort", object{}, nil)
}

func (s *session) Withdraw(context.Context, string) error {
	return unsupported("KAP has no input queue")
}

func (s *session) AnswerInteraction(context.Context, *pb.AnswerInteractionCommand) error {
	return unsupported("KAP is unattended")
}

func (s *session) shutdown() { s.once.Do(func() { close(s.stop); s.api.close() }) }

func (s *session) Close(ctx context.Context, _ bool) pb.CleanupState {
	s.shutdown()
	select {
	case <-s.done:
		s.workers.Wait()
		return s.cleanupState
	case <-ctx.Done():
		return pb.CleanupState_CLEANUP_STATE_TIMEOUT
	}
}

func (s *session) drain() { defer s.workers.Done(); _, _ = io.Copy(io.Discard, s.stdout) }

func (s *session) read() {
	defer s.workers.Done()
	defer close(s.done)
	defer close(s.events)
	for {
		var raw []byte
		if websocket.Message.Receive(s.ws, &raw) != nil {
			break
		}
		var f frame
		if json.Unmarshal(raw, &f) != nil || !s.project(f, raw) {
			break
		}
	}
	state := pb.RunState_RUN_STATE_FAILED
	select {
	case <-s.stop:
		state = pb.RunState_RUN_STATE_SUCCEEDED
	default:
	}
	s.shutdown()
	s.cleanupState = s.cleanup()
	s.mu.Lock()
	i := s.active
	s.mu.Unlock()
	var failure *pb.FailureDetail
	if state == pb.RunState_RUN_STATE_FAILED {
		failure = &pb.FailureDetail{Code: pb.FailureCode_FAILURE_CODE_PROCESS_CRASHED, Message: "KAP disconnected or received unsupported event"}
	} else if i != nil {
		state = pb.RunState_RUN_STATE_CANCELLED
	} else if s.lastState != pb.RunState_RUN_STATE_UNSPECIFIED {
		state, failure = s.lastState, s.lastFailure
	}
	if i != nil {
		s.end(i, state, failure)
	}
	s.emit("", nil, &pb.ControlEvent{Kind: pb.ControlEventKind_CONTROL_EVENT_KIND_RUNTIME_ENDED, RunState: state, CleanupState: s.cleanupState, Failure: failure}, nil)
}

func (s *session) emit(agent string, e *pb.SemanticEvent, c *pb.ControlEvent, n *pb.NativeFrame) {
	s.seq++
	r := &pb.RecordEnvelope{StreamId: s.stream, RunId: s.run, SessionId: s.sid, NativeSessionId: s.id, TurnId: s.turn, Seq: s.seq, ObservedAt: timestamppb.Now(), AgentPath: s.paths[agent]}
	switch {
	case e != nil:
		r.Payload = &pb.RecordEnvelope_SemanticEvent{SemanticEvent: e}
	case c != nil:
		r.Payload = &pb.RecordEnvelope_ControlEvent{ControlEvent: c}
	case n != nil:
		r.Payload = &pb.RecordEnvelope_NativeFrame{NativeFrame: n}
	}
	select {
	case s.events <- r:
		return
	default:
	}
	select {
	case s.events <- r:
	case <-s.stop:
	}
}

func (s *session) end(i *input, state pb.RunState, f *pb.FailureDetail) {
	s.mu.Lock()
	s.lastState, s.lastFailure = state, proto.CloneOf(f)
	s.active = nil
	s.mu.Unlock()
	s.emit("main", nil, &pb.ControlEvent{Kind: pb.ControlEventKind_CONTROL_EVENT_KIND_TURN_ENDED, RunState: state, Failure: f, CommandId: i.command, InputId: i.id, Sender: i.sender}, nil)
	s.turn = ""
	clear(s.items)
}

type frame struct {
	Model                            string
	Permission                       string `json:"permission_mode"`
	ContextTokens                    int64  `json:"context_tokens"`
	MaxContextTokens                 int64  `json:"max_context_tokens"`
	Type, Field, Delta, Status, Kind string
	RequestID                        string `json:"request_id"`
	Code                             *int
	Session                          string `json:"session_id"`
	Agent                            string `json:"agent_id"`
	Child                            string `json:"child_agent_id"`
	ParentTool                       string `json:"parent_tool_call_id"`
	ItemID                           string `json:"item_id"`
	TurnID                           string `json:"turn_id"`
	Item                             struct {
		ID                        string `json:"item_id"`
		Type, Name, Text, Outcome string
		Input, Output             json.RawMessage
	}
	Turn struct {
		ID            string `json:"turn_id"`
		Kind, Outcome string
		Error         struct {
			Code      string
			Status    int32 `json:"status_code"`
			Retryable bool
		}
		Usage *struct {
			Input  int64 `json:"input_other"`
			Output int64
			Read   int64 `json:"input_cache_read"`
			Write  int64 `json:"input_cache_creation"`
		}
	}
}

func (s *session) project(f frame, raw []byte) bool {
	if f.Type == "response" {
		return f.Code != nil && *f.Code == 0
	}
	if f.Session != s.id {
		return true
	}
	if _, ok := s.paths[f.Agent]; !ok {
		return true
	}
	if f.Type == "context" && f.Agent == "main" && f.MaxContextTokens > 0 && f.ContextTokens >= 0 {
		s.emit("main", nil, &pb.ControlEvent{Kind: pb.ControlEventKind_CONTROL_EVENT_KIND_USAGE_REPORTED, Usage: &pb.UsageMetrics{ModelId: s.model, ContextWindowTokens: f.MaxContextTokens, ContextUsedTokens: f.ContextTokens, Source: pb.UsageSource_USAGE_SOURCE_RUNTIME_REPORTED, Scope: pb.UsageScope_USAGE_SCOPE_DELTA}}, nil)
		return true
	}
	s.mu.Lock()
	i := s.active
	s.mu.Unlock()
	if i == nil {
		return true
	}
	if f.Type == "interaction" && f.Status == "pending" {
		return false
	}
	if f.Type == "turn.started" && f.Agent == "main" && f.Turn.Kind == "agent" {
		if s.turn != "" || f.Turn.ID == "" {
			return false
		}
		s.turn = f.Turn.ID
		s.emit("main", &pb.SemanticEvent{Kind: pb.SemanticEventKind_SEMANTIC_EVENT_KIND_USER_INPUT, Sender: i.sender, Text: i.text, Attributes: map[string]string{"input_id": i.id}}, nil, nil)
		s.emit("main", nil, &pb.ControlEvent{Kind: pb.ControlEventKind_CONTROL_EVENT_KIND_TURN_STARTED, InputId: i.id, CommandId: i.command, Sender: i.sender}, nil)
	}
	if s.turn == "" || (f.Agent == "main" && f.TurnID != "" && f.TurnID != s.turn) {
		return true
	}
	switch f.Type {
	case "turn.started", "turn.ended", "item.started", "item.delta", "item.ended", "item.updated", "task":
		s.emit(f.Agent, nil, nil, &pb.NativeFrame{ProtocolFamily: pb.ProtocolFamily_PROTOCOL_FAMILY_KIMI, Direction: pb.FrameDirection_FRAME_DIRECTION_INBOUND, FrameType: f.Type, RawJson: string(raw)})
	}
	e := &pb.SemanticEvent{}
	switch f.Type {
	case "task":
		if f.Kind != "subagent" || f.Child == "" || s.paths[f.Child] != nil || f.Child == "main" {
			return true
		}
		if len(s.paths) >= 128 {
			return false
		}
		s.paths[f.Child] = append(append([]string(nil), s.paths[f.Agent]...), f.Child)
		e.Kind = pb.SemanticEventKind_SEMANTIC_EVENT_KIND_SUBAGENT_LINKED
		e.ToolCallId = f.ParentTool
		e.ChildSessionId = f.Child
		if f.Status == "running" {
			if _, err := s.subscribe(f.Child); err != nil {
				return false
			}
		}
	case "item.started", "item.delta", "item.ended":
		id := f.Item.ID
		if id == "" {
			id = f.ItemID
		}
		key := f.Agent + "\x00" + id
		if f.Type == "item.started" {
			if len(s.items) >= 4096 {
				return false
			}
			s.items[key] = f.Item.Type
		}
		typ := s.items[key]
		if f.Type == "item.ended" {
			delete(s.items, key)
			if f.Item.Type != "tool_call" {
				return true
			}
			typ = f.Item.Type
		}
		switch typ {
		case "tool_call":
			e.ToolCallId = id
			e.ToolName = f.Item.Name
			switch f.Type {
			case "item.started":
				e.Kind = pb.SemanticEventKind_SEMANTIC_EVENT_KIND_TOOL_CALL_STARTED
			case "item.delta":
				e.Kind = pb.SemanticEventKind_SEMANTIC_EVENT_KIND_TOOL_CALL_DELTA
				e.Text = f.Delta
			case "item.ended":
				e.Kind = pb.SemanticEventKind_SEMANTIC_EVENT_KIND_TOOL_CALL_COMPLETED
				e.ArgumentsJson = string(f.Item.Input)
				e.ResultJson = string(f.Item.Output)
				e.IsError = f.Item.Outcome != "completed"
			}
		case "assistant_message", "reasoning":
			e.Kind = pb.SemanticEventKind_SEMANTIC_EVENT_KIND_ASSISTANT_TEXT_DELTA
			if typ == "reasoning" {
				e.Kind = pb.SemanticEventKind_SEMANTIC_EVENT_KIND_REASONING_DELTA
			}
			e.Text = f.Item.Text
			if f.Field == "text" {
				e.Text = f.Delta
			}
			if e.Text == "" {
				return true
			}
		default:
			return true
		}
	case "turn.ended":
		if f.Agent != "main" || f.Turn.ID != s.turn {
			return true
		}
		if u := f.Turn.Usage; u != nil {
			s.emit("main", nil, &pb.ControlEvent{Kind: pb.ControlEventKind_CONTROL_EVENT_KIND_USAGE_REPORTED, Usage: &pb.UsageMetrics{ModelId: s.model, InputTokens: u.Input, OutputTokens: u.Output, CacheReadTokens: u.Read, CacheWriteTokens: u.Write, Source: pb.UsageSource_USAGE_SOURCE_RUNTIME_REPORTED, Scope: pb.UsageScope_USAGE_SCOPE_DELTA}}, nil)
		}
		switch f.Turn.Outcome {
		case "completed":
			s.end(i, pb.RunState_RUN_STATE_SUCCEEDED, nil)
		case "interrupted":
			s.end(i, pb.RunState_RUN_STATE_CANCELLED, &pb.FailureDetail{Code: pb.FailureCode_FAILURE_CODE_CANCELLED, Message: "KAP interrupted"})
		default:
			code := pb.FailureCode_FAILURE_CODE_INTERNAL
			switch f.Turn.Error.Code {
			case "provider.auth_error":
				code = pb.FailureCode_FAILURE_CODE_AUTH_EXPIRED
			case "provider.rate_limit":
				code = pb.FailureCode_FAILURE_CODE_RATE_LIMITED
			}
			s.end(i, pb.RunState_RUN_STATE_FAILED, &pb.FailureDetail{Code: code, Message: "KAP turn failed", HttpStatus: f.Turn.Error.Status, Retryable: f.Turn.Error.Retryable})
		}
		return true
	default:
		return true
	}
	s.emit(f.Agent, e, nil, nil)
	return true
}
