package qwen

import (
	"context"
	"errors"
	"io"
	"slices"
	"strings"
	"sync"
	"time"

	"agentd.dev/agentd/internal/runtimes"
	"agentd.dev/agentd/internal/spi"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	"github.com/google/uuid"
	"google.golang.org/protobuf/types/known/timestamppb"
)

const maxQueue = 32

type input struct {
	command, id, text string
	sender            *pb.ActorRef
}

func newInput(command, id string, sender *pb.ActorRef, content string, parts []*pb.InputPart) (input, error) {
	values := []string{}
	if content != "" {
		values = append(values, content)
	}
	for _, p := range parts {
		if p.GetKind() != "text" {
			return input{}, unsupported("non-text input")
		}
		values = append(values, p.Text)
	}
	text := strings.Join(values, "\n")
	if len(text) > maxFrame/8 {
		return input{}, unsupported("text over 1 MiB")
	}
	return input{command, id, text, sender}, nil
}

// All mutable protocol state belongs to loop. Commands complete in that loop
// without waiting on OS pipes or on a consumer of the public event channel.
type session struct {
	servers                            map[string]any
	runID, sessionID, streamID, handle string
	mode                               string
	deny                               bool
	ttl                                time.Duration
	events                             chan *pb.RecordEnvelope
	writes                             chan []byte
	calls                              chan func()
	stop                               chan bool
	ready, done                        chan struct{}
	lifecycle                          sync.WaitGroup
	cleanup                            pb.CleanupState

	initID, interruptID, turn string
	abortDeadline             <-chan time.Time
	pending                   map[string]permission
	queue                     []input
	active                    input
	seq                       uint64
	outcome                   pb.RunState
	failure                   *pb.FailureDetail
	fatal                     error
}

func newSession(req spi.OpenRequest, handle string) *session {
	sp := req.Spec
	ttl := time.Duration(sp.InteractionTimeoutSeconds) * time.Second
	if ttl <= 0 {
		ttl = 120 * time.Second
	}
	return &session{runID: sp.RunId, sessionID: sp.SessionId, streamID: uuid.NewString(), handle: handle,
		mode: sp.ApprovalMode, deny: spi.EffectiveUserQuestionsMode(sp) == "unattended", ttl: ttl,
		events: make(chan *pb.RecordEnvelope, 512+3), writes: make(chan []byte, 16), calls: make(chan func()), stop: make(chan bool, 1), ready: make(chan struct{}), done: make(chan struct{}),
		initID: uuid.NewString(), pending: make(map[string]permission)}
}
func (s *session) StreamID() string                               { return s.streamID }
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
		s.lifecycle.Wait()
		return s.cleanup
	case <-ctx.Done():
		return pb.CleanupState_CLEANUP_STATE_TIMEOUT
	}
}

func (s *session) call(ctx context.Context, f func() error) error {
	if err := ctx.Err(); err != nil {
		return err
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
	s.initialize()
	var drain <-chan time.Time
	for s.fatal == nil {
		select {
		case force := <-s.stop:
			return force, nil
		case <-failed:
			return true, errors.New("Qwen SDK write failed")
		case <-exited:
			exited = nil
			drain = time.After(300 * time.Millisecond)
		case <-drain:
			return true, errors.New("Qwen SDK process exited")
		case <-s.abortDeadline:
			return true, errors.New("Qwen SDK interrupt timed out")
		case now := <-tick.C:
			for id, p := range s.pending {
				if !now.Before(p.expires) {
					s.resolve(id, false)
				}
			}
		case c := <-s.calls:
			c()
		case raw, ok := <-lines:
			if !ok {
				return true, errors.New("Qwen SDK output closed or exceeded frame limit")
			}
			if err := s.receive(raw); err != nil {
				return true, err
			}
		}
	}
	return true, s.fatal
}

func (s *session) start(in input) error {
	s.turn = uuid.NewString()
	s.active = in
	s.outcome, s.failure = pb.RunState_RUN_STATE_RUNNING, nil
	s.send("user", map[string]any{"type": "user", "uuid": uuid.NewString(), "session_id": s.handle, "parent_tool_use_id": nil, "message": map[string]any{"role": "user", "content": []any{map[string]string{"type": "text", "text": in.text}}}})
	if s.fatal != nil {
		return s.fatal
	}
	s.control(&pb.ControlEvent{Kind: pb.ControlEventKind_CONTROL_EVENT_KIND_TURN_STARTED, RunState: s.outcome, InputId: in.id, CommandId: in.command, Sender: in.sender})
	s.semantic(runtimes.UserInputEvent(in.id, in.sender, in.text))
	return s.fatal
}
func (s *session) Deliver(ctx context.Context, id string, sender *pb.ActorRef, cmd *pb.DeliverInputCommand) (*pb.CommandResult, error) {
	in, err := newInput(id, cmd.GetInputId(), sender, cmd.GetContent(), cmd.GetParts())
	r := &pb.CommandResult{CommandId: id, RunId: s.runID, ProcessedAt: timestamppb.Now()}
	reject := func(status pb.DeliveryStatus, msg string) {
		r.DeliveryStatus = status
		r.Failure = &pb.FailureDetail{Code: pb.FailureCode_FAILURE_CODE_UNSUPPORTED_OPTION, Message: msg}
	}
	if err != nil || strings.TrimSpace(in.text) == "" {
		reject(pb.DeliveryStatus_DELIVERY_STATUS_REJECTED_UNSUPPORTED, "Qwen requires non-empty text input up to 1 MiB")
		return r, nil
	}
	err = s.call(ctx, func() error {
		switch cmd.Mode {
		case pb.DeliveryMode_DELIVERY_MODE_AFTER_TURN, pb.DeliveryMode_DELIVERY_MODE_UNSPECIFIED, pb.DeliveryMode_DELIVERY_MODE_WHEN_IDLE:
		default:
			reject(pb.DeliveryStatus_DELIVERY_STATUS_REJECTED_UNSUPPORTED, "Qwen SDK does not support this delivery mode")
			return nil
		}
		if s.turn != "" {
			if cmd.Mode == pb.DeliveryMode_DELIVERY_MODE_WHEN_IDLE || len(s.queue) >= maxQueue || s.interruptID != "" {
				reject(pb.DeliveryStatus_DELIVERY_STATUS_REJECTED_BUSY, "Qwen is busy or its queue is full")
				return nil
			}
			s.queue = append(s.queue, in)
			r.DeliveryStatus = pb.DeliveryStatus_DELIVERY_STATUS_QUEUED_LOCAL_WAL
		} else {
			if err := s.start(in); err != nil {
				return err
			}
			r.DeliveryStatus = pb.DeliveryStatus_DELIVERY_STATUS_STARTED
		}
		r.Accepted = true
		s.control(&pb.ControlEvent{Kind: pb.ControlEventKind_CONTROL_EVENT_KIND_DELIVERY_ACK, CommandId: id, InputId: in.id, Sender: sender, DeliveryStatus: r.DeliveryStatus})
		return s.fatal
	})
	if err != nil {
		return nil, err
	}
	return r, nil
}
func (s *session) Withdraw(ctx context.Context, id string) error {
	return s.call(ctx, func() error {
		for i, in := range s.queue {
			if in.id == id && id != "" {
				s.queue = slices.Delete(s.queue, i, i+1)
				return nil
			}
		}
		return errors.New("Qwen input not queued")
	})
}
func (s *session) Abort(ctx context.Context, reason string) error {
	_, err := s.AbortWithQueueReport(ctx, reason)
	return err
}
func (s *session) AbortWithQueueReport(ctx context.Context, _ string) (int, error) {
	dropped := 0
	err := s.call(ctx, func() error {
		dropped = len(s.queue)
		s.queue = nil
		return s.interruptActive()
	})
	return dropped, err
}

func (s *session) InterruptTurn(ctx context.Context, id string) error {
	return s.call(ctx, func() error {
		if id == "" || id != s.turn {
			return nil
		}
		return s.interruptActive()
	})
}

func (s *session) interruptActive() error {
	if s.turn != "" && s.interruptID == "" {
		s.interruptID = uuid.NewString()
		s.abortDeadline = time.After(5 * time.Second)
		s.request(s.interruptID, "interrupt")
		for id := range s.pending {
			s.resolve(id, false)
		}
	}
	return s.fatal
}

func (s *session) AnswerInteraction(ctx context.Context, c *pb.AnswerInteractionCommand) error {
	return s.call(ctx, func() error {
		p, ok := s.pending[c.GetRequestId()]
		if !ok {
			return errors.New("unknown Qwen approval")
		}
		if !time.Now().Before(p.expires) {
			s.resolve(c.RequestId, false)
			return errors.New("expired Qwen approval")
		}
		s.resolve(c.RequestId, c.Approved)
		return s.fatal
	})
}
