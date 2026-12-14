package qoder

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"strings"
	"sync"
	"time"

	"agentd.dev/agentd/internal/runtimes"
	"agentd.dev/agentd/internal/spi"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	"github.com/google/uuid"
	"google.golang.org/protobuf/types/known/timestamppb"
)

type approval struct {
	id      string
	input   json.RawMessage
	expires time.Time
}

// A single loop owns protocol state. Command callbacks never wait on OS pipes.
type session struct {
	run, local, stream, handle, cwd, resume, mode    string
	turn, command, input, phase, expected, interrupt string
	seq                                              uint64
	timeout                                          time.Duration
	cancelDeadline                                   <-chan time.Time
	permissions                                      map[string]approval
	events                                           chan *pb.RecordEnvelope
	writes                                           chan []byte
	calls                                            chan func()
	stop                                             chan bool
	ready, done                                      chan struct{}
	workers                                          sync.WaitGroup
	failure                                          error
	cleanup                                          pb.CleanupState
	outcome                                          pb.RunState
}

func newSession(req spi.OpenRequest) *session {
	sp := req.Spec
	timeout := time.Duration(sp.InteractionTimeoutSeconds) * time.Second
	if timeout <= 0 {
		timeout = 2 * time.Minute
	}
	return &session{run: sp.RunId, local: sp.SessionId, stream: uuid.NewString(), cwd: req.ResolvedWorkdir, resume: sp.NativeSessionHandle, mode: sp.ApprovalMode, timeout: timeout, permissions: map[string]approval{}, events: make(chan *pb.RecordEnvelope, 515), writes: make(chan []byte, 32), calls: make(chan func()), stop: make(chan bool, 1), ready: make(chan struct{}), done: make(chan struct{})}
}
func (s *session) StreamID() string                               { return s.stream }
func (s *session) NativeSessionHandle() string                    { return s.handle }
func (s *session) Events() <-chan *pb.RecordEnvelope              { return s.events }
func (s *session) EffectiveCapabilities() *pb.RuntimeCapabilities { return capabilities() }
func (s *session) Close(ctx context.Context, force bool) pb.CleanupState {
	select {
	case s.stop <- force:
	default:
	}
	select {
	case <-s.done:
		s.workers.Wait()
		return s.cleanup
	case <-ctx.Done():
		return pb.CleanupState_CLEANUP_STATE_TIMEOUT
	}
}
func (s *session) call(ctx context.Context, f func() error) error {
	if ctx.Err() != nil {
		return ctx.Err()
	}
	result := make(chan error, 1)
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-s.done:
		return io.ErrClosedPipe
	case s.calls <- func() { result <- f() }:
		return <-result
	}
}
func (s *session) loop(lines <-chan string, failed, exited <-chan struct{}) (bool, error) {
	tick := time.NewTicker(250 * time.Millisecond)
	defer tick.Stop()
	s.request("daemon.initialize", object{"daemon_protocol_version": 2, "sdk_version": "1.0.62", "capabilities": []string{"multi_session_v2"}, "auth": object{"type": "qodercli"}})
	var drain <-chan time.Time
	for s.failure == nil {
		select {
		case force := <-s.stop:
			return force, nil
		case <-failed:
			return true, errors.New("Qoder write failed")
		case <-exited:
			exited = nil
			drain = time.After(300 * time.Millisecond)
		case <-drain:
			return true, errors.New("Qoder exited")
		case <-s.cancelDeadline:
			return true, errors.New("Qoder interrupt timed out")
		case t := <-tick.C:
			for id, p := range s.permissions {
				if !t.Before(p.expires) {
					s.answer(id, false)
				}
			}
		case call := <-s.calls:
			call()
		case line, ok := <-lines:
			if !ok {
				return true, errors.New("Qoder output closed or frame exceeded limit")
			}
			if err := s.receive(line); err != nil {
				return true, err
			}
		}
	}
	return true, s.failure
}
func (s *session) start(command, id string, sender *pb.ActorRef, text string) error {
	s.turn, s.command, s.input = uuid.NewString(), command, id
	s.send(object{"type": "user", "uuid": s.turn, "parent_tool_use_id": nil, "message": object{"role": "user", "content": text}})
	if s.failure != nil {
		return s.failure
	}
	s.control(&pb.ControlEvent{Kind: pb.ControlEventKind_CONTROL_EVENT_KIND_TURN_STARTED, RunState: pb.RunState_RUN_STATE_RUNNING, CommandId: command, InputId: id, Sender: sender})
	s.semantic(runtimes.UserInputEvent(id, sender, text))
	return s.failure
}
func (s *session) Deliver(ctx context.Context, id string, sender *pb.ActorRef, cmd *pb.DeliverInputCommand) (*pb.CommandResult, error) {
	r := &pb.CommandResult{CommandId: id, RunId: s.run, ProcessedAt: timestamppb.Now()}
	text, err := asText(cmd.GetContent(), cmd.GetParts())
	mode := cmd.GetMode()
	if err != nil || strings.TrimSpace(text) == "" || (mode != pb.DeliveryMode_DELIVERY_MODE_WHEN_IDLE && mode != pb.DeliveryMode_DELIVERY_MODE_AFTER_TURN && mode != pb.DeliveryMode_DELIVERY_MODE_UNSPECIFIED) {
		r.DeliveryStatus = pb.DeliveryStatus_DELIVERY_STATUS_REJECTED_UNSUPPORTED
		r.Failure = &pb.FailureDetail{Code: pb.FailureCode_FAILURE_CODE_UNSUPPORTED_OPTION, Message: "Qoder supports plain text while idle"}
		return r, nil
	}
	err = s.call(ctx, func() error {
		if s.turn != "" {
			r.DeliveryStatus = pb.DeliveryStatus_DELIVERY_STATUS_REJECTED_BUSY
			return nil
		}
		if err := s.start(id, cmd.GetInputId(), sender, text); err != nil {
			return err
		}
		r.Accepted = true
		r.DeliveryStatus = pb.DeliveryStatus_DELIVERY_STATUS_STARTED
		s.control(&pb.ControlEvent{Kind: pb.ControlEventKind_CONTROL_EVENT_KIND_DELIVERY_ACK, CommandId: id, InputId: cmd.GetInputId(), Sender: sender, DeliveryStatus: r.DeliveryStatus})
		return s.failure
	})
	return r, err
}
func (s *session) Withdraw(context.Context, string) error { return unsupported("no queued input") }
func (s *session) Abort(ctx context.Context, _ string) error {
	return s.call(ctx, func() error {
		if s.turn != "" && s.interrupt == "" {
			for id := range s.permissions {
				s.answer(id, false)
			}
			s.interrupt = uuid.NewString()
			s.cancelDeadline = time.After(5 * time.Second)
			s.send(object{"type": "control_request", "request_id": s.interrupt, "request": object{"type": "interrupt"}})
		}
		return s.failure
	})
}
func (s *session) AnswerInteraction(ctx context.Context, c *pb.AnswerInteractionCommand) error {
	return s.call(ctx, func() error {
		p, ok := s.permissions[c.GetRequestId()]
		if !ok {
			return errors.New("stale Qoder approval")
		}
		if !time.Now().Before(p.expires) {
			s.answer(c.RequestId, false)
			return errors.New("expired Qoder approval")
		}
		s.answer(c.RequestId, c.Approved)
		return s.failure
	})
}

func (s *session) emit(r *pb.RecordEnvelope, terminal bool) {
	if !terminal && len(s.events) >= cap(s.events)-3 {
		s.failure = errors.New("Qoder event buffer exhausted")
		return
	}
	s.seq++
	r.Seq, r.StreamId, r.RunId, r.SessionId, r.NativeSessionId, r.TurnId = s.seq, s.stream, s.run, s.local, s.handle, s.turn
	r.ObservedAt = timestamppb.Now()
	s.events <- r
}
func (s *session) control(c *pb.ControlEvent) {
	s.emit(&pb.RecordEnvelope{Payload: &pb.RecordEnvelope_ControlEvent{ControlEvent: c}}, false)
}
func (s *session) semantic(e *pb.SemanticEvent) {
	s.emit(&pb.RecordEnvelope{Payload: &pb.RecordEnvelope_SemanticEvent{SemanticEvent: e}}, false)
}
func (s *session) finish(force bool, err error) {
	s.failure = err
	var detail *pb.FailureDetail
	switch {
	case err != nil:
		s.outcome = pb.RunState_RUN_STATE_FAILED
		detail = &pb.FailureDetail{Code: pb.FailureCode_FAILURE_CODE_PROCESS_CRASHED, Message: err.Error()}
	case force || s.turn != "":
		s.outcome = pb.RunState_RUN_STATE_CANCELLED
	case s.outcome == pb.RunState_RUN_STATE_UNSPECIFIED:
		s.outcome = pb.RunState_RUN_STATE_SUCCEEDED
	}
	for id := range s.permissions {
		s.resolve(id)
	}
	for _, kind := range []pb.ControlEventKind{pb.ControlEventKind_CONTROL_EVENT_KIND_TURN_ENDED, pb.ControlEventKind_CONTROL_EVENT_KIND_RUN_TERMINAL, pb.ControlEventKind_CONTROL_EVENT_KIND_SESSION_CLOSED} {
		if kind == pb.ControlEventKind_CONTROL_EVENT_KIND_TURN_ENDED && s.turn == "" {
			continue
		}
		e := &pb.ControlEvent{Kind: kind, RunState: s.outcome, Failure: detail, CleanupState: s.cleanup, InputId: s.input, CommandId: s.command}
		s.emit(&pb.RecordEnvelope{Payload: &pb.RecordEnvelope_ControlEvent{ControlEvent: e}}, true)
	}
}
