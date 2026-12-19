package acp

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"time"

	agentdv1 "agentd.dev/agentd/sdk/go/agentd/v1"
	acpsdk "github.com/coder/acp-go-sdk"
	"google.golang.org/protobuf/types/known/timestamppb"
)

const turnActionTimeout = 2 * time.Second

func (s *acpSession) Deliver(ctx context.Context, commandID string, sender *agentdv1.ActorRef, cmd *agentdv1.DeliverInputCommand) (*agentdv1.CommandResult, error) {
	if cmd == nil {
		return nil, errors.New("deliver command is required")
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	input, err := newPromptInput(cmd.GetInputId(), sender, cmd.GetContent(), cmd.GetParts(), s.imageSupported)
	result := &agentdv1.CommandResult{CommandId: commandID}
	if err != nil {
		reject(result, agentdv1.DeliveryStatus_DELIVERY_STATUS_REJECTED_UNSUPPORTED, agentdv1.FailureCode_FAILURE_CODE_UNSUPPORTED_OPTION, err.Error())
		result.ProcessedAt = timestamppb.Now()
		return result, nil
	}
	switch cmd.GetMode() {
	case agentdv1.DeliveryMode_DELIVERY_MODE_NOW:
		s.steer(ctx, input, result)
	case agentdv1.DeliveryMode_DELIVERY_MODE_INTERRUPT:
		s.interrupt(ctx, input, result)
	case agentdv1.DeliveryMode_DELIVERY_MODE_WHEN_IDLE,
		agentdv1.DeliveryMode_DELIVERY_MODE_AFTER_TURN,
		agentdv1.DeliveryMode_DELIVERY_MODE_UNSPECIFIED:
		s.mu.Lock()
		busy := s.active != nil || s.transition
		switch {
		case s.closing:
			reject(result, agentdv1.DeliveryStatus_DELIVERY_STATUS_FAILED, agentdv1.FailureCode_FAILURE_CODE_CANCELLED, errSessionClosed.Error())
		case s.modelConfigInvalid:
			rejectModelConfigInvalid(result)
		case busy && cmd.GetMode() == agentdv1.DeliveryMode_DELIVERY_MODE_WHEN_IDLE:
			reject(result, agentdv1.DeliveryStatus_DELIVERY_STATUS_REJECTED_BUSY, agentdv1.FailureCode_FAILURE_CODE_UNSUPPORTED_OPTION, "ACP turn is active")
		default:
			s.enqueueLocked(input)
			result.Accepted = true
			result.DeliveryStatus = agentdv1.DeliveryStatus_DELIVERY_STATUS_STARTED
			if busy {
				result.DeliveryStatus = agentdv1.DeliveryStatus_DELIVERY_STATUS_QUEUED_LOCAL_WAL
			}
		}
		s.mu.Unlock()
	default:
		reject(result, agentdv1.DeliveryStatus_DELIVERY_STATUS_REJECTED_UNSUPPORTED, agentdv1.FailureCode_FAILURE_CODE_UNSUPPORTED_OPTION, "unsupported ACP delivery mode")
	}
	result.ProcessedAt = timestamppb.Now()
	return result, nil
}

func reject(result *agentdv1.CommandResult, status agentdv1.DeliveryStatus, code agentdv1.FailureCode, message string) {
	result.DeliveryStatus = status
	result.Failure = &agentdv1.FailureDetail{Code: code, Message: message}
}

// beginAction reserves the current turn until cancel or steer completes. The
// prompt worker can finish it, but cannot dispatch another prompt in that gap.
func (s *acpSession) beginAction(ctx context.Context) (*promptTurn, error) {
	select {
	case s.action <- struct{}{}:
	case <-s.stopping:
		return nil, errSessionClosed
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closing || ctx.Err() != nil {
		<-s.action
		if s.closing {
			return nil, errSessionClosed
		}
		return nil, ctx.Err()
	}
	s.lifecycle.Add(1)
	s.transition = true
	return s.active, nil
}

func (s *acpSession) endAction() {
	s.mu.Lock()
	s.transition = false
	s.startNextLocked()
	s.mu.Unlock()
	<-s.action
	s.lifecycle.Done()
}

func (s *acpSession) waitForPromptWrite(ctx context.Context, turn *promptTurn) (bool, error) {
	select {
	case <-turn.sent:
		return !disconnected(turn.done), nil
	case <-turn.done:
		return false, nil
	case <-s.stopping:
		return false, errSessionClosed
	case <-ctx.Done():
		return false, ctx.Err()
	}
}

func (s *acpSession) steer(ctx context.Context, input promptInput, result *agentdv1.CommandResult) {
	ctx, cancel := context.WithTimeout(ctx, turnActionTimeout)
	defer cancel()
	turn, err := s.beginAction(ctx)
	if err != nil {
		rejectAction(result, err)
		return
	}
	defer s.endAction()

	s.mu.Lock()
	supported, nativeID, invalid := s.caps.GetSupportsSteer(), s.nativeID, s.modelConfigInvalid
	s.mu.Unlock()
	if invalid {
		rejectModelConfigInvalid(result)
		return
	}
	if !supported {
		rejectSteeringUnsupported(result, s.steeringUnavailable())
		return
	}
	if turn == nil {
		rejectNoTurn(result)
		return
	}
	sent, err := s.waitForPromptWrite(ctx, turn)
	if err != nil {
		rejectAction(result, err)
		return
	}
	if !sent {
		rejectNoTurn(result)
		return
	}

	raw, err := s.conn.CallExtension(ctx, steeringMethod, acpsdk.PromptRequest{
		SessionId: nativeID,
		Prompt:    input.blocks,
		Meta:      acpsdk.Meta{"steering": json.RawMessage(`{"idleBehavior":"promptRequired"}`)},
	})
	if rpcErrorCode(err, -32601) {
		s.mu.Lock()
		s.caps.SupportsSteer = false
		s.steeringMissing = true
		s.capabilitiesUpdatedLocked()
		s.mu.Unlock()
		rejectSteeringUnsupported(result, "ACP "+steeringMethod+" returned -32601 (method not found)")
		return
	}
	if err != nil {
		if disconnected(turn.done) && rpcErrorCode(err, -32600) {
			rejectNoTurn(result)
			return
		}
		if ctx.Err() != nil {
			err = ctx.Err()
		}
		rejectAction(result, safeRPCError(err))
		return
	}

	var response struct {
		Outcome string `json:"outcome"`
	}
	if err := json.Unmarshal(raw, &response); err != nil {
		rejectAction(result, errors.New("invalid ACP steering response"))
		return
	}
	switch response.Outcome {
	case "injected":
		s.mu.Lock()
		s.userInputLocked(input)
		s.mu.Unlock()
		result.Accepted = true
		result.DeliveryStatus = agentdv1.DeliveryStatus_DELIVERY_STATUS_INJECTED
	case "promptRequired":
		rejectNoTurn(result)
	default:
		rejectAction(result, errors.New("ACP steering did not confirm injection"))
	}
}

func (s *acpSession) steeringUnavailable() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.steeringMissing {
		return "ACP " + steeringMethod + " returned -32601 (method not found)"
	}
	return "The ACP handshake did not advertise steering"
}

func rejectSteeringUnsupported(result *agentdv1.CommandResult, message string) {
	reject(result, agentdv1.DeliveryStatus_DELIVERY_STATUS_REJECTED_UNSUPPORTED, agentdv1.FailureCode_FAILURE_CODE_UNSUPPORTED_OPTION, message)
}

func rejectNoTurn(result *agentdv1.CommandResult) {
	reject(result, agentdv1.DeliveryStatus_DELIVERY_STATUS_REJECTED_NO_ACTIVE_TURN, agentdv1.FailureCode_FAILURE_CODE_UNSUPPORTED_OPTION, "no ACP turn can accept steering")
}

func rejectAction(result *agentdv1.CommandResult, err error) {
	code := agentdv1.FailureCode_FAILURE_CODE_INTERNAL
	switch {
	case errors.Is(err, context.DeadlineExceeded):
		code = agentdv1.FailureCode_FAILURE_CODE_TIMEOUT
	case errors.Is(err, context.Canceled), errors.Is(err, errSessionClosed):
		code = agentdv1.FailureCode_FAILURE_CODE_CANCELLED
	}
	reject(result, agentdv1.DeliveryStatus_DELIVERY_STATUS_FAILED, code, err.Error())
}

func (s *acpSession) interrupt(ctx context.Context, input promptInput, result *agentdv1.CommandResult) {
	ctx, cancel := context.WithTimeout(ctx, turnActionTimeout)
	defer cancel()
	turn, err := s.beginAction(ctx)
	if err != nil {
		rejectAction(result, err)
		return
	}
	defer s.endAction()
	if turn != nil {
		if err := s.cancelTurn(ctx, turn); err != nil {
			if errors.Is(err, context.DeadlineExceeded) {
				reject(result, agentdv1.DeliveryStatus_DELIVERY_STATUS_ABORT_PENDING, agentdv1.FailureCode_FAILURE_CODE_TIMEOUT, "ACP turn has not stopped")
			} else {
				rejectAction(result, err)
			}
			return
		}
		select {
		case <-turn.done:
		case <-s.stopping:
			rejectAction(result, errSessionClosed)
			return
		case <-ctx.Done():
			reject(result, agentdv1.DeliveryStatus_DELIVERY_STATUS_ABORT_PENDING, agentdv1.FailureCode_FAILURE_CODE_TIMEOUT, "ACP turn has not stopped")
			return
		}
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closing {
		rejectAction(result, errSessionClosed)
		return
	}
	if s.modelConfigInvalid {
		rejectModelConfigInvalid(result)
		return
	}
	s.startLocked(input)
	result.Accepted = true
	result.DeliveryStatus = agentdv1.DeliveryStatus_DELIVERY_STATUS_INTERRUPTED_AND_STARTED
}

func (s *acpSession) Abort(ctx context.Context, _ string) error {
	return s.abortPrompt(ctx, "")
}

func (s *acpSession) InterruptTurn(ctx context.Context, id string) error {
	if id == "" {
		return errors.New("missing target turn")
	}
	return s.abortPrompt(ctx, id)
}

func (s *acpSession) abortPrompt(ctx context.Context, id string) error {
	ctx, cancel := context.WithTimeout(ctx, turnActionTimeout)
	defer cancel()
	turn, err := s.beginAction(ctx)
	if err != nil {
		return err
	}
	defer s.endAction()
	if turn == nil || (id != "" && id != turn.turnID) {
		return nil
	}
	return s.cancelTurn(ctx, turn)
}

func (s *acpSession) cancelTurn(ctx context.Context, turn *promptTurn) error {
	sent, err := s.waitForPromptWrite(ctx, turn)
	if err != nil || !sent {
		return err
	}
	id := acpsdk.SessionId(s.NativeSessionHandle())
	if err := s.conn.Cancel(ctx, acpsdk.CancelNotification{SessionId: id}); err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		return fmt.Errorf("send ACP cancel: %w", safeRPCError(err))
	}
	s.mu.Lock()
	turn.cancelInteractions()
	s.mu.Unlock()
	return nil
}

func (s *acpSession) Withdraw(ctx context.Context, inputID string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closing {
		return errSessionClosed
	}
	for i, input := range s.queue {
		if input.id == inputID {
			s.queue = slices.Delete(s.queue, i, i+1)
			return nil
		}
	}
	return fmt.Errorf("ACP input %q is not queued", inputID)
}
