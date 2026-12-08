package claude

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	"github.com/google/uuid"
	"google.golang.org/protobuf/types/known/timestamppb"
)

const interruptLimit = 2 * time.Second

var errInterruptExpired = errors.New("Claude interrupt wait expired")

type interruptDelivery struct {
	input     input
	done      chan error
	cancelled <-chan struct{}
	deadline  time.Time
}

func (s *session) Deliver(ctx context.Context, commandID string, sender *pb.ActorRef, cmd *pb.DeliverInputCommand) (*pb.CommandResult, error) {
	if cmd == nil {
		return nil, fmt.Errorf("Claude input is required")
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	in, err := newInput(commandID, cmd.GetInputId(), sender, cmd.GetContent(), cmd.GetParts())
	status := pb.DeliveryStatus_DELIVERY_STATUS_REJECTED_UNSUPPORTED
	if err == nil {
		status, err = s.deliver(ctx, cmd.GetMode(), in)
	}
	result := &pb.CommandResult{
		CommandId: commandID, RunId: s.runID, DeliveryStatus: status, ProcessedAt: timestamppb.Now(),
	}
	switch status {
	case pb.DeliveryStatus_DELIVERY_STATUS_STARTED, pb.DeliveryStatus_DELIVERY_STATUS_INJECTED,
		pb.DeliveryStatus_DELIVERY_STATUS_QUEUED_LOCAL_WAL, pb.DeliveryStatus_DELIVERY_STATUS_INTERRUPTED_AND_STARTED:
		result.Accepted = true
	default:
		code := pb.FailureCode_FAILURE_CODE_UNSUPPORTED_OPTION
		if status == pb.DeliveryStatus_DELIVERY_STATUS_FAILED {
			code = pb.FailureCode_FAILURE_CODE_INTERNAL
		}
		if status == pb.DeliveryStatus_DELIVERY_STATUS_ABORT_PENDING {
			code = pb.FailureCode_FAILURE_CODE_TIMEOUT
		}
		result.Failure = &pb.FailureDetail{Code: code, Message: err.Error()}
	}
	return result, nil
}

func (s *session) deliver(ctx context.Context, mode pb.DeliveryMode, in input) (pb.DeliveryStatus, error) {
	s.mu.Lock()
	if s.isStopping() {
		s.mu.Unlock()
		return pb.DeliveryStatus_DELIVERY_STATUS_FAILED, errClosed
	}
	if mode == pb.DeliveryMode_DELIVERY_MODE_INTERRUPT && s.active != nil {
		if s.replacement != nil {
			s.mu.Unlock()
			return pb.DeliveryStatus_DELIVERY_STATUS_ABORT_PENDING, fmt.Errorf("Claude already has an interrupt delivery pending")
		}
		wait, cancel := context.WithTimeout(ctx, interruptLimit)
		defer cancel()
		if err := s.interrupt(wait); err != nil {
			s.mu.Unlock()
			return pb.DeliveryStatus_DELIVERY_STATUS_FAILED, err
		}
		deadline, _ := wait.Deadline()
		delivery := &interruptDelivery{input: in, done: make(chan error, 1), cancelled: wait.Done(), deadline: deadline}
		s.replacement = delivery
		s.mu.Unlock()
		return s.awaitInterrupt(wait, delivery)
	}
	defer s.mu.Unlock()
	switch mode {
	case pb.DeliveryMode_DELIVERY_MODE_NOW:
		if s.active == nil {
			return pb.DeliveryStatus_DELIVERY_STATUS_REJECTED_NO_ACTIVE_TURN, fmt.Errorf("Claude has no active turn")
		}
		if err := s.sendInput(ctx, in); err != nil {
			return pb.DeliveryStatus_DELIVERY_STATUS_FAILED, err
		}
		s.deliveryAck(in, pb.DeliveryStatus_DELIVERY_STATUS_INJECTED)
		return pb.DeliveryStatus_DELIVERY_STATUS_INJECTED, nil
	case pb.DeliveryMode_DELIVERY_MODE_WHEN_IDLE:
		if s.active != nil {
			return pb.DeliveryStatus_DELIVERY_STATUS_REJECTED_BUSY, fmt.Errorf("Claude already has an active turn")
		}
	case pb.DeliveryMode_DELIVERY_MODE_UNSPECIFIED, pb.DeliveryMode_DELIVERY_MODE_AFTER_TURN:
		if s.active != nil {
			s.queue = append(s.queue, in)
			s.deliveryAck(in, pb.DeliveryStatus_DELIVERY_STATUS_QUEUED_LOCAL_WAL)
			return pb.DeliveryStatus_DELIVERY_STATUS_QUEUED_LOCAL_WAL, nil
		}
	case pb.DeliveryMode_DELIVERY_MODE_INTERRUPT:
	default:
		return pb.DeliveryStatus_DELIVERY_STATUS_REJECTED_UNSUPPORTED, fmt.Errorf("unsupported delivery mode %s", mode)
	}
	if err := s.startTurn(ctx, in); err != nil {
		return pb.DeliveryStatus_DELIVERY_STATUS_FAILED, err
	}
	s.deliveryAck(in, pb.DeliveryStatus_DELIVERY_STATUS_STARTED)
	return pb.DeliveryStatus_DELIVERY_STATUS_STARTED, nil
}

func (s *session) Abort(ctx context.Context, _ string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.isStopping() {
		return errClosed
	}
	if s.active == nil {
		return nil
	}
	return s.interrupt(ctx)
}

func (s *session) interrupt(ctx context.Context) error {
	if s.interruptID != "" {
		return nil
	}
	id := uuid.NewString()
	if err := s.write(ctx, newControlRequest("interrupt", id)); err != nil {
		return err
	}
	s.interruptID = id
	return nil
}

func (s *session) awaitInterrupt(ctx context.Context, delivery *interruptDelivery) (pb.DeliveryStatus, error) {
	select {
	case err := <-delivery.done:
		return interruptResult(err)
	case <-s.stopping:
	case <-s.done:
	case <-ctx.Done():
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	select {
	case err := <-delivery.done:
		return interruptResult(err)
	default:
	}
	if s.replacement == delivery {
		s.replacement = nil
	}
	if err := ctx.Err(); err != nil {
		return pb.DeliveryStatus_DELIVERY_STATUS_ABORT_PENDING, err
	}
	return pb.DeliveryStatus_DELIVERY_STATUS_FAILED, errClosed
}

func interruptResult(err error) (pb.DeliveryStatus, error) {
	if errors.Is(err, errInterruptExpired) {
		return pb.DeliveryStatus_DELIVERY_STATUS_ABORT_PENDING, err
	}
	if err != nil {
		return pb.DeliveryStatus_DELIVERY_STATUS_FAILED, err
	}
	return pb.DeliveryStatus_DELIVERY_STATUS_INTERRUPTED_AND_STARTED, nil
}

func (s *session) Withdraw(ctx context.Context, inputID string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	for i, in := range s.queue {
		if in.id == inputID {
			s.queue = slices.Delete(s.queue, i, i+1)
			return nil
		}
	}
	return fmt.Errorf("Claude input %q is not queued", inputID)
}

func (s *session) startTurn(ctx context.Context, in input) error {
	if s.lastState != pb.RunState_RUN_STATE_UNSPECIFIED {
		s.stderr.Reset()
	}
	if err := s.write(ctx, makeUserMessage(s.nativeID, in.wireContent())); err != nil {
		return err
	}
	s.active = &in
	s.busy.Store(true)
	s.turnID = uuid.NewString()
	s.lastFailure = nil
	s.authRetries = 0
	s.control("", &pb.ControlEvent{Kind: pb.ControlEventKind_CONTROL_EVENT_KIND_TURN_STARTED, InputId: in.id,
		CommandId: in.commandID, Sender: in.sender})
	s.recordInput(in)
	return nil
}

func (s *session) sendInput(ctx context.Context, in input) error {
	if err := s.write(ctx, makeUserMessage(s.nativeID, in.wireContent())); err != nil {
		return err
	}
	s.recordInput(in)
	return nil
}

func (s *session) recordInput(in input) {
	s.semantic("", &pb.SemanticEvent{Kind: pb.SemanticEventKind_SEMANTIC_EVENT_KIND_USER_INPUT,
		Text: in.content, Sender: in.sender})
}

func (s *session) deliveryAck(in input, status pb.DeliveryStatus) {
	s.control("", &pb.ControlEvent{Kind: pb.ControlEventKind_CONTROL_EVENT_KIND_DELIVERY_ACK, InputId: in.id,
		CommandId: in.commandID, Sender: in.sender, DeliveryStatus: status})
}

func (s *session) startNextTurn() error {
	swap := s.replacement
	s.replacement, s.interruptID = nil, ""
	if s.isStopping() {
		if swap != nil {
			swap.done <- errClosed
		}
		return nil
	}
	if swap != nil {
		select {
		case <-swap.cancelled:
			swap.done <- errInterruptExpired
		default:
			if time.Now().Before(swap.deadline) {
				ctx, cancel := context.WithDeadline(context.Background(), swap.deadline)
				err := s.startTurn(ctx, swap.input)
				cancel()
				if err == nil {
					s.deliveryAck(swap.input, pb.DeliveryStatus_DELIVERY_STATUS_INTERRUPTED_AND_STARTED)
				}
				swap.done <- err
				return err
			}
			swap.done <- errInterruptExpired
		}
	}
	if len(s.queue) == 0 {
		return nil
	}
	in := s.queue[0]
	s.queue[0] = input{}
	s.queue = s.queue[1:]
	return s.startTurn(context.Background(), in)
}
