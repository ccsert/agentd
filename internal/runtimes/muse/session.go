package muse

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"io"
	"os/exec"
	"sync"
	"time"

	"agentd.dev/agentd/internal/procgroup"
	"agentd.dev/agentd/internal/runtimes"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	"github.com/google/uuid"
	"google.golang.org/protobuf/types/known/timestamppb"
)

type operation struct {
	apply func() error
	reply chan error
}
type session struct {
	stream, runID, sessionID, handle string
	mcp                              bool
	events                           chan *pb.RecordEnvelope
	lines                            chan string
	writes                           chan object
	ops                              chan operation
	stop, done                       chan struct{}
	once                             sync.Once
	group                            sync.WaitGroup
	cleanup                          pb.CleanupState

	// Only run processes commands and inbound frames.
	seq        uint64
	turn       string
	texts      map[string]int
	state      pb.RunState
	failure    *pb.FailureDetail
	usage      *pb.UsageMetrics
	abortTimer <-chan time.Time
}

func newSession(spec *pb.RunSpec) *session {
	return &session{stream: uuid.NewString(), runID: spec.RunId, sessionID: spec.SessionId,
		events: make(chan *pb.RecordEnvelope, 512), lines: make(chan string), writes: make(chan object, 4), ops: make(chan operation), stop: make(chan struct{}), done: make(chan struct{}), state: pb.RunState_RUN_STATE_SUCCEEDED}
}

func commandID() string { return uuid.Must(uuid.NewV7()).String() }

func (s *session) StreamID() string { return s.stream }

func (s *session) NativeSessionHandle() string { return s.handle }

func (s *session) EffectiveCapabilities() *pb.RuntimeCapabilities { return capabilities(s.mcp) }

func (s *session) Events() <-chan *pb.RecordEnvelope { return s.events }

func (s *session) shutdown() { s.once.Do(func() { close(s.stop) }) }

func (s *session) Close(ctx context.Context, force bool) pb.CleanupState {
	if !force {
		short, cancel := context.WithTimeout(ctx, time.Second)
		_ = s.invoke(short, func() error {
			if s.turn != "" || s.handle == "" {
				return nil
			}
			return s.rpc("session/leave", object{"commandId": commandID(), "sessionId": s.handle}, &struct{}{})
		})
		cancel()
	}
	s.shutdown()
	select {
	case <-ctx.Done():
		return pb.CleanupState_CLEANUP_STATE_UNKNOWN
	case <-s.done:
		s.group.Wait()
		return s.cleanup
	}
}

func (s *session) invoke(ctx context.Context, fn func() error) error {
	ctx, cancel := context.WithTimeout(ctx, 25*time.Second)
	defer cancel()
	op := operation{fn, make(chan error, 1)}
	if ctx.Err() != nil {
		return ctx.Err()
	}
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-s.stop:
		return io.ErrClosedPipe
	case s.ops <- op:
	}
	select {
	case <-ctx.Done():
		s.shutdown()
		return ctx.Err()
	case err := <-op.reply:
		return err
	}
}

func (s *session) Abort(ctx context.Context, _ string) error {
	return s.invoke(ctx, func() error {
		if s.turn == "" || s.abortTimer != nil {
			return nil
		}
		target := s.turn
		id := commandID()
		var r receipt
		err := s.rpc("turn/interrupt", object{"commandId": id, "sessionId": s.handle, "turnId": target}, &r)
		if s.turn == "" {
			return nil
		}
		if err != nil || !r.valid(id) || r.TurnID != target {
			s.fail("Muse interrupt unconfirmed")
			return errors.New("Muse interrupt unconfirmed")
		}
		s.abortTimer = time.After(5 * time.Second)
		return nil
	})
}

func (s *session) Withdraw(context.Context, string) error { return rejected("withdrawal") }

func (s *session) AnswerInteraction(context.Context, *pb.AnswerInteractionCommand) error {
	return rejected("interactions")
}

func (s *session) Deliver(ctx context.Context, id string, sender *pb.ActorRef, input *pb.DeliverInputCommand) (*pb.CommandResult, error) {
	result := &pb.CommandResult{CommandId: id, RunId: s.runID, ProcessedAt: timestamppb.Now(), DeliveryStatus: pb.DeliveryStatus_DELIVERY_STATUS_REJECTED_UNSUPPORTED}
	if input.GetContent() == "" || len(input.GetParts()) != 0 {
		return result, nil
	}
	switch input.GetMode() {
	case pb.DeliveryMode_DELIVERY_MODE_NOW, pb.DeliveryMode_DELIVERY_MODE_AFTER_TURN, pb.DeliveryMode_DELIVERY_MODE_WHEN_IDLE:
	default:
		return result, nil
	}
	err := s.invoke(ctx, func() error {
		steer := input.Mode == pb.DeliveryMode_DELIVERY_MODE_NOW
		if steer && s.turn == "" {
			result.DeliveryStatus = pb.DeliveryStatus_DELIVERY_STATUS_REJECTED_NO_ACTIVE_TURN
			return nil
		}
		if s.abortTimer != nil || !steer && s.turn != "" {
			result.DeliveryStatus = pb.DeliveryStatus_DELIVERY_STATUS_REJECTED_BUSY
			return nil
		}
		if err := s.submit(input.InputId, sender, input.Content, steer); err != nil {
			return err
		}
		result.Accepted = true
		result.DeliveryStatus = pb.DeliveryStatus_DELIVERY_STATUS_STARTED
		if steer {
			result.DeliveryStatus = pb.DeliveryStatus_DELIVERY_STATUS_INJECTED
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return result, nil
}

type receipt struct {
	CommandID, Status, TurnID, Disposition string
	StartedNewTurn                         bool
}

func (r receipt) valid(id string) bool {
	return r.CommandID == id && r.Status == "accepted" && r.TurnID != ""
}

func (s *session) submit(inputID string, sender *pb.ActorRef, text string, steer bool) error {
	method := "turn/start"
	id := commandID()
	params := object{"commandId": id, "sessionId": s.handle, "input": []object{{"type": "text", "text": text}}}
	if steer {
		method = "turn/steer"
		params["expectedTurnId"] = s.turn
	}
	var r receipt
	if err := s.rpc(method, params, &r); err != nil {
		return err
	}
	if !r.valid(id) || steer && r.TurnID != s.turn || !steer && (r.Disposition != "started" || !r.StartedNewTurn) {
		s.fail("invalid Muse turn receipt")
		return errors.New("invalid Muse turn receipt")
	}
	if !steer {
		s.turn = r.TurnID
		s.state = pb.RunState_RUN_STATE_RUNNING
		s.failure = nil
		s.texts = map[string]int{}
	}
	s.semantic(runtimes.UserInputEvent(inputID, sender, text))
	if !steer {
		s.control(&pb.ControlEvent{Kind: pb.ControlEventKind_CONTROL_EVENT_KIND_TURN_STARTED, RunState: s.state})
	}
	return nil
}

func (s *session) run(cmd *exec.Cmd, in io.WriteCloser, out io.ReadCloser) {
	defer close(s.done)
	var workers sync.WaitGroup
	exited := make(chan struct{})
	workers.Go(func() { _ = procgroup.ObserveExit(cmd); close(exited) })
	workers.Go(func() {
		defer close(s.lines)
		sc := bufio.NewScanner(out)
		sc.Buffer(nil, 10<<20)
		for sc.Scan() {
			select {
			case s.lines <- sc.Text():
			case <-s.stop:
				return
			}
		}
	})
	workers.Go(func() {
		defer in.Close()
		enc := json.NewEncoder(in)
		for {
			select {
			case <-s.stop:
				return
			case value := <-s.writes:
				if enc.Encode(value) != nil {
					_ = out.Close()
					return
				}
			}
		}
	})
loop:
	for {
		select {
		case <-s.stop:
			break loop
		case <-s.abortTimer:
			s.fail("Muse cancellation timed out")
			break loop
		case op := <-s.ops:
			op.reply <- op.apply()
		case line, ok := <-s.lines:
			if !ok {
				s.fail("Muse process or stream ended")
				break loop
			}
			if _, err := s.receive(line, "", nil); err != nil {
				s.fail("invalid Muse frame")
				break loop
			}
		case <-exited:
			s.fail("Muse process exited")
			break loop
		}
	}
	select {
	case <-exited:
	case <-time.After(400 * time.Millisecond):
	}
	s.cleanup = procgroup.TerminateOnExit(cmd, 200*time.Millisecond, exited)
	_ = out.Close()
	workers.Wait()
	_ = cmd.Wait()
	s.cleanup = procgroup.ConfirmAfterWait(cmd, s.cleanup)
	if s.state == pb.RunState_RUN_STATE_RUNNING {
		s.state = pb.RunState_RUN_STATE_CANCELLED
	}
	for _, c := range []*pb.ControlEvent{{Kind: pb.ControlEventKind_CONTROL_EVENT_KIND_SESSION_CLOSED, CleanupState: s.cleanup}, {Kind: pb.ControlEventKind_CONTROL_EVENT_KIND_RUN_TERMINAL, RunState: s.state, Failure: s.failure, Usage: s.usage, CleanupState: s.cleanup}} {
		rec := s.envelope()
		rec.Payload = &pb.RecordEnvelope_ControlEvent{ControlEvent: c}
		s.events <- rec
	}
	close(s.events)
}

func (s *session) fail(msg string) {
	s.failure = &pb.FailureDetail{Code: pb.FailureCode_FAILURE_CODE_PROCESS_CRASHED, Message: msg}
	s.state = pb.RunState_RUN_STATE_FAILED
	s.shutdown()
}

func (s *session) send(msg object) bool {
	select {
	case <-s.stop:
		return false
	case s.writes <- msg:
		return true
	default:
		s.fail("Muse writer unavailable")
		return false
	}
}

func (s *session) rpc(method string, params object, result any) error {
	id := uuid.NewString()
	if !s.send(object{"jsonrpc": "2.0", "id": id, "method": method, "params": params}) {
		return io.ErrClosedPipe
	}
	for {
		select {
		case <-s.stop:
			return io.ErrClosedPipe
		case line, ok := <-s.lines:
			if !ok {
				s.fail("Muse connection closed")
				return io.ErrUnexpectedEOF
			}
			done, err := s.receive(line, id, result)
			if err != nil && !done {
				s.fail("invalid Muse protocol frame")
			}
			if done || err != nil {
				return err
			}
		}
	}
}
