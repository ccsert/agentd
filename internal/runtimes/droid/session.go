package droid

import (
	"context"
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

type permission struct {
	wire    string
	expires time.Time
}

// Only the protocol loop mutates session state. Opening publishes the handle,
// and closing publishes the final cleanup state.
type session struct {
	stream, handle, runID, sessionID     string
	workdir, model, effort, system, mode string
	ttl                                  time.Duration
	pending                              map[string]permission
	events                               chan *pb.RecordEnvelope
	writes                               chan []byte
	calls                                chan func()
	stop                                 chan bool
	ready, done                          chan struct{}
	group                                sync.WaitGroup
	fatal                                error
	cleanup                              pb.CleanupState
	force                                bool
	openID, addID, interruptID           string
	abortTimeout, addTimeout             <-chan time.Time
	accepted                             chan error
	seq                                  uint64
	turn, command, inputID               string
	status                               pb.RunState
	detail                               *pb.FailureDetail
}

func newSession(req spi.OpenRequest) *session {
	sp := req.Spec
	ttl := time.Duration(sp.InteractionTimeoutSeconds) * time.Second
	if ttl <= 0 {
		ttl = 120 * time.Second
	}
	return &session{stream: uuid.NewString(), runID: sp.RunId, sessionID: sp.SessionId, handle: sp.NativeSessionHandle, workdir: req.ResolvedWorkdir, model: sp.Model, effort: sp.ReasoningEffort, system: sp.SystemInstructions, mode: sp.ApprovalMode,
		ttl: ttl, pending: make(map[string]permission), events: make(chan *pb.RecordEnvelope, 515), writes: make(chan []byte, 16), calls: make(chan func()), stop: make(chan bool, 1), ready: make(chan struct{}), done: make(chan struct{})}
}

func (s *session) StreamID() string { return s.stream }

func (s *session) NativeSessionHandle() string { return s.handle }

func (s *session) EffectiveCapabilities() *pb.RuntimeCapabilities { return capabilities() }

func (s *session) Events() <-chan *pb.RecordEnvelope { return s.events }

func (s *session) Close(ctx context.Context, force bool) pb.CleanupState {
	select {
	case s.stop <- force:
	default:
	}
	select {
	case <-s.done:
		s.group.Wait()
		return s.cleanup
	case <-ctx.Done():
		return pb.CleanupState_CLEANUP_STATE_TIMEOUT
	}
}

func (s *session) failureError() error {
	if s.fatal != nil {
		return s.fatal
	}
	return io.ErrClosedPipe
}

func (s *session) submit(ctx context.Context, fn func() error) error {
	if ctx.Err() != nil {
		return ctx.Err()
	}
	result := make(chan error, 1)
	select {
	case s.calls <- func() { result <- fn() }:
		return <-result
	case <-s.done:
		return s.failureError()
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (s *session) loop(lines <-chan string, failed, exited <-chan struct{}) {
	ticker := time.NewTicker(200 * time.Millisecond)
	defer ticker.Stop()
	s.open()
	var drain <-chan time.Time
	for s.fatal == nil {
		select {
		case s.force = <-s.stop:
			return
		case <-failed:
			s.fatal = errors.New("Droid stdin failed")
		case <-exited:
			exited = nil
			drain = time.After(300 * time.Millisecond)
		case <-drain:
			s.fatal = errors.New("Droid process exited")
		case <-s.abortTimeout:
			s.fatal = errors.New("Droid interrupt timed out")
		case <-s.addTimeout:
			s.fatal = errors.New("Droid input acknowledgement timed out")
		case now := <-ticker.C:
			for id, p := range s.pending {
				if !now.Before(p.expires) {
					s.resolve(id, false)
				}
			}
		case fn := <-s.calls:
			fn()
		case line, ok := <-lines:
			if !ok {
				s.fatal = errors.New("Droid output ended or exceeded frame limit")
				return
			}
			if err := s.receive(line); err != nil {
				s.fatal = err
			}
		}
	}
}

var busy = errors.New("Droid is busy")

func (s *session) prompt(ctx context.Context, command, id string, sender *pb.ActorRef, text string) error {
	ack := make(chan error, 1)
	err := s.submit(ctx, func() error {
		if s.turn != "" || s.addID != "" {
			return busy
		}
		s.turn, s.command, s.inputID = uuid.NewString(), command, id
		s.status, s.detail = pb.RunState_RUN_STATE_RUNNING, nil
		s.accepted = ack
		s.addTimeout = time.After(10 * time.Second)
		s.addID = s.request("add_user_message", fields{"text": text, "messageId": s.turn})
		s.control(&pb.ControlEvent{Kind: pb.ControlEventKind_CONTROL_EVENT_KIND_TURN_STARTED, RunState: s.status, InputId: id, CommandId: command, Sender: sender})
		s.semantic(runtimes.UserInputEvent(id, sender, text))
		return s.fatal
	})
	if err != nil {
		return err
	}
	select {
	case err = <-ack:
		return err
	case <-s.done:
		return s.failureError()
	case <-ctx.Done():
		// An unacknowledged prompt cannot safely be retried on this connection.
		select {
		case s.stop <- true:
		default:
		}
		return ctx.Err()
	}
}

func (s *session) Deliver(ctx context.Context, id string, sender *pb.ActorRef, cmd *pb.DeliverInputCommand) (*pb.CommandResult, error) {
	result := &pb.CommandResult{RunId: s.runID, CommandId: id, ProcessedAt: timestamppb.Now()}
	text, err := input(cmd.GetContent(), cmd.GetParts())
	switch cmd.GetMode() {
	case pb.DeliveryMode_DELIVERY_MODE_UNSPECIFIED, pb.DeliveryMode_DELIVERY_MODE_WHEN_IDLE, pb.DeliveryMode_DELIVERY_MODE_AFTER_TURN:
	default:
		err = unsupported("delivery mode")
	}
	if err != nil || strings.TrimSpace(text) == "" {
		result.DeliveryStatus = pb.DeliveryStatus_DELIVERY_STATUS_REJECTED_UNSUPPORTED
		result.Failure = &pb.FailureDetail{Code: pb.FailureCode_FAILURE_CODE_UNSUPPORTED_OPTION, Message: "Droid requires idle text delivery"}
		return result, nil
	}
	err = s.prompt(ctx, id, cmd.GetInputId(), sender, text)
	if errors.Is(err, busy) {
		result.DeliveryStatus = pb.DeliveryStatus_DELIVERY_STATUS_REJECTED_BUSY
		return result, nil
	}
	if err != nil {
		return nil, err
	}
	result.Accepted = true
	result.DeliveryStatus = pb.DeliveryStatus_DELIVERY_STATUS_STARTED
	return result, nil
}

func (s *session) Withdraw(context.Context, string) error { return unsupported("no local queue") }

func (s *session) Abort(ctx context.Context, _ string) error {
	return s.submit(ctx, func() error {
		if s.turn != "" && s.interruptID == "" {
			for id := range s.pending {
				s.resolve(id, false)
			}
			s.interruptID = s.request("interrupt_session", fields{})
			s.abortTimeout = time.After(8 * time.Second)
		}
		return s.fatal
	})
}

func (s *session) AnswerInteraction(ctx context.Context, answer *pb.AnswerInteractionCommand) error {
	return s.submit(ctx, func() error {
		id := answer.GetRequestId()
		p, ok := s.pending[id]
		if !ok {
			return errors.New("unknown Droid permission request")
		}
		if !time.Now().Before(p.expires) {
			s.resolve(id, false)
			return errors.New("expired Droid permission request")
		}
		s.resolve(id, answer.GetApproved())
		return s.fatal
	})
}

func (s *session) emit(e *pb.RecordEnvelope, terminal bool) {
	if !terminal && len(s.events) >= cap(s.events)-3 {
		s.fatal = errors.New("Droid event queue exhausted")
		return
	}
	s.seq++
	e.Seq, e.StreamId, e.RunId, e.SessionId, e.NativeSessionId, e.TurnId = s.seq, s.stream, s.runID, s.sessionID, s.handle, s.turn
	e.ObservedAt = timestamppb.Now()
	s.events <- e
}

func (s *session) control(c *pb.ControlEvent) {
	s.emit(&pb.RecordEnvelope{Payload: &pb.RecordEnvelope_ControlEvent{ControlEvent: c}}, false)
}

func (s *session) semantic(e *pb.SemanticEvent) {
	s.emit(&pb.RecordEnvelope{Payload: &pb.RecordEnvelope_SemanticEvent{SemanticEvent: e}}, false)
}

func (s *session) native(kind, raw string, dir pb.FrameDirection) {
	s.emit(&pb.RecordEnvelope{Payload: &pb.RecordEnvelope_NativeFrame{NativeFrame: &pb.NativeFrame{ProtocolFamily: pb.ProtocolFamily_PROTOCOL_FAMILY_DROID, FrameType: kind, Direction: dir, RawJson: raw}}}, false)
}

func (s *session) finish() {
	switch {
	case s.fatal != nil:
		s.status = pb.RunState_RUN_STATE_FAILED
		s.detail = &pb.FailureDetail{Code: pb.FailureCode_FAILURE_CODE_PROCESS_CRASHED, Message: s.fatal.Error()}
	case s.turn != "" || s.force:
		s.status = pb.RunState_RUN_STATE_CANCELLED
		s.detail = &pb.FailureDetail{Code: pb.FailureCode_FAILURE_CODE_CANCELLED, Message: "Droid session closed"}
	case s.status == pb.RunState_RUN_STATE_UNSPECIFIED:
		s.status = pb.RunState_RUN_STATE_SUCCEEDED
	}
	if s.turn != "" {
		s.endTurn(true)
	}
	for _, kind := range []pb.ControlEventKind{pb.ControlEventKind_CONTROL_EVENT_KIND_RUN_TERMINAL, pb.ControlEventKind_CONTROL_EVENT_KIND_SESSION_CLOSED} {
		s.emit(&pb.RecordEnvelope{Payload: &pb.RecordEnvelope_ControlEvent{ControlEvent: &pb.ControlEvent{Kind: kind, RunState: s.status, Failure: s.detail, CleanupState: s.cleanup}}}, true)
	}
}

func (s *session) endTurn(terminal bool) {
	for id := range s.pending {
		s.resolved(id)
	}
	s.emit(&pb.RecordEnvelope{Payload: &pb.RecordEnvelope_ControlEvent{ControlEvent: &pb.ControlEvent{Kind: pb.ControlEventKind_CONTROL_EVENT_KIND_TURN_ENDED, RunState: s.status, Failure: s.detail, CommandId: s.command, InputId: s.inputID}}}, terminal)
	s.turn, s.interruptID, s.abortTimeout = "", "", nil
}
