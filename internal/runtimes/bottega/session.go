package bottega

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"agentd.dev/agentd/internal/runtimes"
	"agentd.dev/agentd/internal/spi"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	"github.com/google/uuid"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

var errClosing = errors.New("Bottega session closed")
var errWire = errors.New("invalid Bottega protocol stream")

type call struct {
	perform func() error
	result  chan error
}

type session struct {
	stream, runID, sessionID, handle string
	persist                          bool
	events                           chan *pb.RecordEnvelope
	stop, done, broken               chan struct{}
	once                             sync.Once
	force                            atomic.Bool
	lifecycle                        sync.WaitGroup
	cleanup                          pb.CleanupState
	calls                            chan call
	writes                           chan any
	frames                           chan string

	// Only the session event loop mutates the following fields.
	seq      uint64
	turn     string
	state    pb.RunState
	failure  *pb.FailureDetail
	usage    *pb.UsageMetrics
	cancelBy time.Time
	overflow bool
}

func (s *session) StreamID() string                               { return s.stream }
func (s *session) NativeSessionHandle() string                    { return s.handle }
func (s *session) EffectiveCapabilities() *pb.RuntimeCapabilities { return capabilities(s.persist) }
func (s *session) Events() <-chan *pb.RecordEnvelope              { return s.events }
func (s *session) shutdown(force bool) {
	if force {
		s.force.Store(true)
	}
	s.once.Do(func() { close(s.stop) })
}
func (s *session) Close(ctx context.Context, force bool) pb.CleanupState {
	s.shutdown(force)
	select {
	case <-ctx.Done():
		return pb.CleanupState_CLEANUP_STATE_UNKNOWN
	case <-s.done:
		s.lifecycle.Wait()
		return s.cleanup
	}
}

func (s *session) invoke(ctx context.Context, fn func() error) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, 25*time.Second)
	defer cancel()
	c := call{perform: fn, result: make(chan error, 1)}
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-s.stop:
		return errClosing
	case s.calls <- c:
	}
	select {
	case err := <-c.result:
		return err
	case <-ctx.Done():
		s.shutdown(true)
		return ctx.Err()
	}
}

func (s *session) loop() error {
	// The CLI may send ready immediately. Only open consumes the handshake.
	select {
	case <-s.stop:
		return errClosing
	case first := <-s.calls:
		err := first.perform()
		first.result <- err
		if err != nil {
			return err
		}
	}

	timer := time.NewTicker(200 * time.Millisecond)
	defer timer.Stop()
	for {
		if s.overflow {
			return errWire
		}
		select {
		case <-s.stop:
			return errClosing
		case <-s.broken:
			return errWire
		case <-timer.C:
			if !s.cancelBy.IsZero() && time.Now().After(s.cancelBy) {
				return errWire
			}
		case c := <-s.calls:
			err := c.perform()
			c.result <- err
			if err != nil {
				return err
			}
		case line, ok := <-s.frames:
			if !ok {
				return errWire
			}
			item, err := s.decode(line)
			if err != nil || item.Type == "response" || item.Type == "ready" {
				return errWire
			}
		}
	}
}

func (s *session) await(id string) (frame, error) {
	timer := time.NewTimer(10 * time.Second)
	defer timer.Stop()
	for {
		select {
		case <-s.stop:
			return frame{}, errClosing
		case <-timer.C:
			return frame{}, errWire
		case <-s.broken:
			return frame{}, errWire
		case line, ok := <-s.frames:
			if !ok {
				return frame{}, errWire
			}
			f, err := s.decode(line)
			if err != nil {
				return frame{}, err
			}
			if id == "" {
				if f.Type != "ready" || f.Protocol != 1 {
					return frame{}, unsupported("protocol 1 required")
				}
				return f, nil
			}
			if f.Type == "response" {
				if f.ID != id {
					return frame{}, errWire
				}
				return f, nil
			}
			if f.Type == "ready" {
				return frame{}, errWire
			}
		}
	}
}

func (s *session) request(method string, args map[string]any) (frame, error) {
	id := uuid.NewString()
	args["id"], args["method"] = id, method
	select {
	case s.writes <- args:
		return s.await(id)
	default:
		return frame{}, errWire
	}
}

func (s *session) open(cwd string, sp *pb.RunSpec) error {
	if _, err := s.await(""); err != nil {
		return err
	}
	method := "open"
	params := map[string]any{"cwd": cwd}
	if sp.NativeSessionHandle != "" {
		method = "resume"
		params["sessionId"] = sp.NativeSessionHandle
	} else {
		params["provider"] = "anthropic"
		params["model"] = sp.Model
		params["apps"] = []string{"chat"}
		params["baseUrl"] = sp.ModelProvider.BaseUrl
	}
	if sp.ReasoningEffort != "" {
		params["thinking"] = sp.ReasoningEffort
	}
	if sp.SystemInstructions != "" {
		params["instructions"] = sp.SystemInstructions
	}
	response, err := s.request(method, params)
	if err != nil {
		return err
	}
	r := response.Result
	if method == "resume" && (response.Error != nil || r == nil || r.SessionID != sp.NativeSessionHandle) {
		return &spi.StartupError{Code: pb.FailureCode_FAILURE_CODE_RESUME_REJECTED, Message: "Bottega rejected resume"}
	}
	if response.Error != nil || r == nil || !handlePattern.MatchString(r.SessionID) || r.Provider != "anthropic" || r.Model != sp.Model || len(r.Apps) != 1 || r.Apps[0] != "chat" || sp.ReasoningEffort != "" && r.Thinking != sp.ReasoningEffort {
		return unsupported("session settings not confirmed")
	}
	s.handle = r.SessionID
	s.control(&pb.ControlEvent{Kind: pb.ControlEventKind_CONTROL_EVENT_KIND_SESSION_OPENED, Capabilities: s.EffectiveCapabilities(), RunState: pb.RunState_RUN_STATE_RUNNING})
	return nil
}

func (s *session) input(method, text, id string, sender *pb.ActorRef) error {
	if id == "" {
		id = uuid.NewString()
	}
	if method == "prompt" {
		s.turn = uuid.NewString()
		s.state = pb.RunState_RUN_STATE_RUNNING
		s.failure = nil
	}
	f, err := s.request(method, map[string]any{"inputId": id, "text": text, "origin": map[string]string{"kind": "user"}})
	if err != nil {
		return err
	}
	if f.Error != nil || f.Result == nil || f.Result.As != "line" {
		return errWire
	}
	s.semantic(runtimes.UserInputEvent(id, sender, text))
	return nil
}

func (s *session) Deliver(ctx context.Context, id string, sender *pb.ActorRef, cmd *pb.DeliverInputCommand) (*pb.CommandResult, error) {
	r := &pb.CommandResult{RunId: s.runID, CommandId: id, ProcessedAt: timestamppb.Now()}
	if strings.TrimSpace(cmd.GetContent()) == "" || len(cmd.GetParts()) > 0 || len(cmd.GetContent()) > 1<<20 {
		r.DeliveryStatus = pb.DeliveryStatus_DELIVERY_STATUS_REJECTED_UNSUPPORTED
		return r, nil
	}
	mode, text, inputID := cmd.Mode, cmd.Content, cmd.InputId
	sender = proto.CloneOf(sender)
	err := s.invoke(ctx, func() error {
		method := "prompt"
		switch mode {
		case pb.DeliveryMode_DELIVERY_MODE_NOW:
			if s.turn == "" {
				r.DeliveryStatus = pb.DeliveryStatus_DELIVERY_STATUS_REJECTED_NO_ACTIVE_TURN
				return nil
			}
			if !s.cancelBy.IsZero() {
				r.DeliveryStatus = pb.DeliveryStatus_DELIVERY_STATUS_REJECTED_BUSY
				return nil
			}
			method = "steer"
			r.DeliveryStatus = pb.DeliveryStatus_DELIVERY_STATUS_INJECTED
		case pb.DeliveryMode_DELIVERY_MODE_AFTER_TURN, pb.DeliveryMode_DELIVERY_MODE_WHEN_IDLE, pb.DeliveryMode_DELIVERY_MODE_UNSPECIFIED:
			if s.turn != "" {
				r.DeliveryStatus = pb.DeliveryStatus_DELIVERY_STATUS_REJECTED_BUSY
				return nil
			}
			r.DeliveryStatus = pb.DeliveryStatus_DELIVERY_STATUS_STARTED
		default:
			r.DeliveryStatus = pb.DeliveryStatus_DELIVERY_STATUS_REJECTED_UNSUPPORTED
			return nil
		}
		if err := s.input(method, text, inputID, sender); err != nil {
			return err
		}
		r.Accepted = true
		s.control(&pb.ControlEvent{Kind: pb.ControlEventKind_CONTROL_EVENT_KIND_DELIVERY_ACK, CommandId: id, InputId: inputID, Sender: sender, DeliveryStatus: r.DeliveryStatus})
		return nil
	})
	if err != nil {
		return nil, err
	}
	return r, nil
}

func (s *session) Abort(ctx context.Context, _ string) error {
	return s.invoke(ctx, func() error {
		if s.turn == "" || !s.cancelBy.IsZero() {
			return nil
		}
		f, err := s.request("cancel", map[string]any{})
		if err != nil {
			return err
		}
		if f.Error != nil || f.Result == nil {
			return errWire
		}
		if s.turn != "" {
			s.cancelBy = time.Now().Add(5 * time.Second)
		}
		return nil
	})
}
func (*session) Withdraw(context.Context, string) error { return unsupported("no pending queue") }
func (*session) AnswerInteraction(context.Context, *pb.AnswerInteractionCommand) error {
	return unsupported("no permission callback")
}

type frame struct {
	Type, ID, Who, Text, InputID, Outcome, Provider, Model string
	Protocol                                               int
	Result                                                 *struct {
		As, SessionID, Provider, Model, Thinking string
		Apps                                     []string
	}
	Error *struct{ Code string }
	Usage *struct{ Input, Output, CacheRead, CacheWrite int64 }
}

func (s *session) decode(line string) (frame, error) {
	var f frame
	if json.Unmarshal([]byte(line), &f) != nil || f.Type == "" {
		return f, errWire
	}
	r := s.record()
	r.Payload = &pb.RecordEnvelope_NativeFrame{NativeFrame: &pb.NativeFrame{ProtocolFamily: pb.ProtocolFamily_PROTOCOL_FAMILY_BOTTEGA, Direction: pb.FrameDirection_FRAME_DIRECTION_INBOUND, FrameType: f.Type, RawJson: line}}
	s.emit(r)
	switch f.Type {
	case "turn_started":
		if s.turn == "" {
			s.turn = uuid.NewString()
		}
		s.state = pb.RunState_RUN_STATE_RUNNING
		s.failure = nil
		s.control(&pb.ControlEvent{Kind: pb.ControlEventKind_CONTROL_EVENT_KIND_TURN_STARTED, InputId: f.InputID, RunState: s.state})
	case "said":
		if f.Who == "agent" && f.Text != "" {
			s.semantic(&pb.SemanticEvent{Kind: pb.SemanticEventKind_SEMANTIC_EVENT_KIND_ASSISTANT_TEXT_DELTA, Text: f.Text})
		}
	case "step":
		if u := f.Usage; u != nil {
			if u.Input < 0 || u.Output < 0 || u.CacheRead < 0 || u.CacheWrite < 0 {
				return f, errWire
			}
			if s.usage == nil {
				s.usage = &pb.UsageMetrics{Source: pb.UsageSource_USAGE_SOURCE_RUNTIME_REPORTED, Scope: pb.UsageScope_USAGE_SCOPE_CUMULATIVE, ProviderId: f.Provider, ModelId: f.Model}
			}
			s.usage.InputTokens += u.Input
			s.usage.OutputTokens += u.Output
			s.usage.CacheReadTokens += u.CacheRead
			s.usage.CacheWriteTokens += u.CacheWrite
			s.control(&pb.ControlEvent{Kind: pb.ControlEventKind_CONTROL_EVENT_KIND_USAGE_REPORTED, Usage: s.usage})
		}
	case "turn_ended":
		if s.turn == "" {
			return f, errWire
		}
		switch f.Outcome {
		case "completed":
			s.state = pb.RunState_RUN_STATE_SUCCEEDED
		case "aborted":
			s.state = pb.RunState_RUN_STATE_CANCELLED
			s.failure = &pb.FailureDetail{Code: pb.FailureCode_FAILURE_CODE_CANCELLED, Message: "Bottega turn cancelled"}
		default:
			s.state = pb.RunState_RUN_STATE_FAILED
			s.failure = &pb.FailureDetail{Code: pb.FailureCode_FAILURE_CODE_INTERNAL, Message: "Bottega turn failed"}
		}
		s.control(&pb.ControlEvent{Kind: pb.ControlEventKind_CONTROL_EVENT_KIND_TURN_ENDED, RunState: s.state, Failure: s.failure, Usage: s.usage})
		s.turn = ""
		s.cancelBy = time.Time{}
	case "input_dropped":
		return f, errWire
	}
	if s.overflow {
		return f, errWire
	}
	return f, nil
}
