package codex

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"
	"unicode"

	"agentd.dev/agentd/internal/runtimes"
	agentdv1 "agentd.dev/agentd/sdk/go/agentd/v1"
	"google.golang.org/protobuf/types/known/timestamppb"
)

const interruptTimeout = 5 * time.Second

type turnState struct {
	inputID               string
	id                    string
	model                 string
	ready, ended, settled chan struct{}
}

type turnOptions struct {
	model       string
	effort      string
	serviceTier string
}

type turnInfo struct {
	ID     string          `json:"id"`
	Status string          `json:"status"`
	Error  json.RawMessage `json:"error"`
}

type turnInput struct {
	ThreadID string          `json:"threadId"`
	Input    []turnInputItem `json:"input"`
}

func (s *session) reserveLocked() *turnState {
	turn := &turnState{ready: make(chan struct{}), ended: make(chan struct{}), settled: make(chan struct{})}
	s.active, s.starting = turn, turn
	return turn
}

func (s *session) setTurnIDLocked(turn *turnState, id string) {
	if turn.id == "" && id != "" {
		turn.id = id
		close(turn.ready)
	}
}

func (s *session) activeTurnModelLocked(turnID string) string {
	if turnID == "" || turnID != s.lastTurnID {
		for _, turn := range []*turnState{s.active, s.starting} {
			if turn != nil && turn.model != "" && (turnID == "" || turn.id == "" || turn.id == turnID) {
				return turn.model
			}
		}
	}
	return s.modelID
}

func validateTurnModelOptions(opts *agentdv1.TurnModelOptions, supportsPriority bool) (turnOptions, error) {
	model, effort, tier := opts.GetModel(), opts.GetReasoningEffort(), opts.GetServiceTier()
	if model != strings.TrimSpace(model) || strings.IndexFunc(model, unicode.IsControl) >= 0 {
		return turnOptions{}, errors.New("codex model option contains invalid whitespace or control characters")
	}
	if effort != strings.TrimSpace(effort) || strings.IndexFunc(effort, unicode.IsControl) >= 0 {
		return turnOptions{}, errors.New("codex reasoning effort option contains invalid whitespace or control characters")
	}
	if tier != "" && (tier != "priority" || !supportsPriority) {
		return turnOptions{}, fmt.Errorf("codex does not support service tier %q", tier)
	}
	return turnOptions{model: model, effort: effort, serviceTier: tier}, nil
}

func (s *session) resolveTurnModelOptionsLocked(req turnOptions) (turnOptions, error) {
	if s.customProvider != "" && req.model != "" {
		req.model = strings.TrimPrefix(req.model, s.customProvider+"/")
		if req.model == "" {
			return turnOptions{}, errors.New("codex model option is empty after removing provider prefix")
		}
	}
	if s.modelExplicit && req.model == "" {
		return turnOptions{}, errors.New("codex cannot reset model to default on an active thread")
	}
	if s.effort != "" && req.effort == "" {
		return turnOptions{}, errors.New("codex cannot reset reasoning effort to default on an active thread")
	}
	if s.serviceTier != "" && req.serviceTier == "" {
		return turnOptions{}, errors.New("codex cannot disable priority service tier on an active thread")
	}
	return req, nil
}

func (s *session) startTurn(ctx context.Context, turn *turnState, input delivery, override *turnOptions) (string, error) {
	s.mu.Lock()
	turn.inputID = input.inputID
	threadID := s.nativeID
	schema := s.outputSchema
	selected := turnOptions{model: s.turnModel, effort: s.effort, serviceTier: s.serviceTier}
	if override != nil {
		selected = *override
	}
	s.mu.Unlock()
	params := struct {
		turnInput
		Model        string          `json:"model,omitempty"`
		Effort       string          `json:"effort,omitempty"`
		ServiceTier  string          `json:"serviceTier,omitempty"`
		OutputSchema json.RawMessage `json:"outputSchema,omitempty"`
	}{turnInput{threadID, input.items}, selected.model, selected.effort, selected.serviceTier, schema}
	var result struct {
		Turn turnInfo `json:"turn"`
	}
	err := s.call(ctx, "turn/start", params, &result)

	s.mu.Lock()
	defer s.mu.Unlock()
	if err == nil && result.Turn.ID == "" {
		err = errors.New("codex turn/start response did not contain a turn ID")
	}
	if err == nil && turn.id != "" && turn.id != result.Turn.ID {
		err = errors.New("codex turn/start response did not match the observed turn")
	}
	if err == nil {
		if override != nil {
			if override.model != "" {
				s.modelID = override.model
				s.turnModel = override.model
				s.modelExplicit = true
			}
			s.effort = override.effort
			s.serviceTier = override.serviceTier
		}
		s.setTurnIDLocked(turn, result.Turn.ID)
		s.emitLocked(recordLocation{turnID: turn.id}, runtimes.UserInputEvent(input.inputID, input.sender, input.content))
	} else {
		var rejected *rpcError
		var unsent *unsentError
		if !errors.As(err, &rejected) && !errors.As(err, &unsent) && !s.stopped() {
			// A lost start acknowledgement leaves the native turn unknown.
			s.processFailure("codex turn/start outcome could not be confirmed")
		}
		if s.active == turn && turn.id == "" {
			close(turn.ended)
			s.active = nil
		}
	}
	s.starting = nil
	close(turn.settled)
	s.wakeQueueLocked()
	return turn.id, err
}

func (s *session) Deliver(ctx context.Context, commandID string, sender *agentdv1.ActorRef, cmd *agentdv1.DeliverInputCommand) (*agentdv1.CommandResult, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if cmd == nil {
		return nil, errors.New("codex deliver requires input")
	}
	input, err := newDelivery(commandID, cmd.GetInputId(), sender, cmd.GetContent(), cmd.GetParts())
	if err != nil {
		return s.ack(input, "", agentdv1.DeliveryStatus_DELIVERY_STATUS_REJECTED_UNSUPPORTED, err), nil
	}
	turnID, status, err := s.deliver(ctx, input, cmd.GetMode(), nil)
	if errors.Is(err, errSessionClosed) {
		return nil, err
	}
	return s.ack(input, turnID, status, err), nil
}

func (s *session) DeliverModelInput(ctx context.Context, commandID string, sender *agentdv1.ActorRef, cmd *agentdv1.DeliverInputCommand, opts *agentdv1.TurnModelOptions) (*agentdv1.CommandResult, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if cmd == nil {
		return nil, errors.New("codex deliver requires input")
	}
	if opts == nil {
		return nil, errors.New("codex deliver model input requires model options")
	}
	input, err := newDelivery(commandID, cmd.GetInputId(), sender, cmd.GetContent(), cmd.GetParts())
	if err != nil {
		return s.ack(input, "", agentdv1.DeliveryStatus_DELIVERY_STATUS_REJECTED_UNSUPPORTED, err), nil
	}
	if cmd.GetMode() != agentdv1.DeliveryMode_DELIVERY_MODE_WHEN_IDLE {
		return s.ack(input, "", agentdv1.DeliveryStatus_DELIVERY_STATUS_REJECTED_UNSUPPORTED,
			errors.New("codex model switching requires DELIVERY_MODE_WHEN_IDLE")), nil
	}
	requested, err := validateTurnModelOptions(opts, s.EffectiveCapabilities().GetSupportsPriority())
	if err != nil {
		return s.ack(input, "", agentdv1.DeliveryStatus_DELIVERY_STATUS_REJECTED_UNSUPPORTED, err), nil
	}
	turnID, status, err := s.deliver(ctx, input, cmd.GetMode(), &requested)
	if errors.Is(err, errSessionClosed) {
		return nil, err
	}
	return s.ack(input, turnID, status, err), nil
}

func (s *session) deliver(ctx context.Context, input delivery, mode agentdv1.DeliveryMode, override *turnOptions) (string, agentdv1.DeliveryStatus, error) {
	s.mu.Lock()
	if s.stopped() {
		s.mu.Unlock()
		return "", agentdv1.DeliveryStatus_DELIVERY_STATUS_FAILED, errSessionClosed
	}
	busy := s.busyLocked() || len(s.queue) != 0
	switch mode {
	case agentdv1.DeliveryMode_DELIVERY_MODE_NOW:
		var turnID string
		if s.active != nil {
			turnID = s.active.id
		}
		s.mu.Unlock()
		if turnID == "" {
			return "", agentdv1.DeliveryStatus_DELIVERY_STATUS_REJECTED_NO_ACTIVE_TURN, nil
		}
		return s.steer(ctx, turnID, input)
	case agentdv1.DeliveryMode_DELIVERY_MODE_INTERRUPT:
		if s.interrupting {
			s.mu.Unlock()
			return "", agentdv1.DeliveryStatus_DELIVERY_STATUS_REJECTED_BUSY, nil
		}
		target := s.currentTurnLocked()
		if target != nil {
			s.interrupting = true
			s.mu.Unlock()
			return s.interruptAndStart(ctx, target, input)
		}
	case agentdv1.DeliveryMode_DELIVERY_MODE_WHEN_IDLE:
		if busy {
			s.mu.Unlock()
			return "", agentdv1.DeliveryStatus_DELIVERY_STATUS_REJECTED_BUSY, nil
		}
		if override != nil {
			resolved, err := s.resolveTurnModelOptionsLocked(*override)
			if err != nil {
				s.mu.Unlock()
				return "", agentdv1.DeliveryStatus_DELIVERY_STATUS_REJECTED_UNSUPPORTED, err
			}
			override = &resolved
		}
	case agentdv1.DeliveryMode_DELIVERY_MODE_UNSPECIFIED, agentdv1.DeliveryMode_DELIVERY_MODE_AFTER_TURN:
		if busy {
			if len(s.queue) >= maxQueue {
				s.mu.Unlock()
				return "", agentdv1.DeliveryStatus_DELIVERY_STATUS_REJECTED_BUSY, errors.New("codex input queue is full")
			}
			s.queue = append(s.queue, input)
			var turnID string
			if s.active != nil {
				turnID = s.active.id
			}
			// Publish the queued acknowledgement before the worker can
			// dequeue the entry and publish its start acknowledgement.
			s.ackLocked(input, turnID, agentdv1.DeliveryStatus_DELIVERY_STATUS_QUEUED_LOCAL_WAL, nil)
			s.mu.Unlock()
			return turnID, agentdv1.DeliveryStatus_DELIVERY_STATUS_QUEUED_LOCAL_WAL, nil
		}
	default:
		s.mu.Unlock()
		return "", agentdv1.DeliveryStatus_DELIVERY_STATUS_REJECTED_UNSUPPORTED, nil
	}

	turn := s.reserveLocked()
	if override != nil {
		turn.model = override.model
	}
	s.mu.Unlock()
	turnID, err := s.startTurn(ctx, turn, input, override)
	if err != nil {
		return turnID, agentdv1.DeliveryStatus_DELIVERY_STATUS_FAILED, err
	}
	return turnID, agentdv1.DeliveryStatus_DELIVERY_STATUS_STARTED, nil
}

func (s *session) steer(ctx context.Context, turnID string, input delivery) (string, agentdv1.DeliveryStatus, error) {
	params := struct {
		turnInput
		ExpectedTurnID string `json:"expectedTurnId"`
	}{turnInput{s.threadID(), input.items}, turnID}
	var result struct {
		TurnID string `json:"turnId"`
	}
	err := s.call(ctx, "turn/steer", params, &result)
	if err != nil {
		if staleTurnError(err) {
			return turnID, agentdv1.DeliveryStatus_DELIVERY_STATUS_REJECTED_NO_ACTIVE_TURN, err
		}
		return turnID, agentdv1.DeliveryStatus_DELIVERY_STATUS_FAILED, err
	}
	if result.TurnID != turnID {
		return turnID, agentdv1.DeliveryStatus_DELIVERY_STATUS_FAILED, errors.New("codex steer response did not confirm the expected turn")
	}
	s.mu.Lock()
	s.emitLocked(recordLocation{turnID: turnID}, runtimes.UserInputEvent(input.inputID, input.sender, input.content))
	s.mu.Unlock()
	return turnID, agentdv1.DeliveryStatus_DELIVERY_STATUS_INJECTED, nil
}

func staleTurnError(err error) bool {
	var rejected *rpcError
	if !errors.As(err, &rejected) {
		return false
	}
	message := strings.ToLower(rejected.Message)
	for _, phrase := range []string{"no active turn", "not the active turn", "turn id mismatch", "turn mismatch", "expected turn", "stale turn", "turn already completed", "turn has already completed", "turn is no longer active"} {
		if strings.Contains(message, phrase) {
			return true
		}
	}
	return false
}

func (s *session) currentTurnLocked() *turnState {
	if s.active != nil {
		return s.active
	}
	return s.starting
}

func (s *session) interruptAndStart(ctx context.Context, target *turnState, input delivery) (string, agentdv1.DeliveryStatus, error) {
	interruptCtx, cancel := context.WithTimeout(ctx, interruptTimeout)
	err := s.interrupt(interruptCtx, target)
	if err == nil {
		err = s.waitTurnSignal(interruptCtx, target.ended)
	}
	if err == nil {
		err = s.waitTurnSignal(interruptCtx, target.settled)
	}
	cancel()

	s.mu.Lock()
	s.interrupting = false
	if err != nil || s.stopped() || s.busyLocked() {
		s.wakeQueueLocked()
		s.mu.Unlock()
		if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) {
			return "", agentdv1.DeliveryStatus_DELIVERY_STATUS_ABORT_PENDING, err
		}
		if err == nil {
			err = errors.New("codex could not reserve the next turn after interruption")
		}
		return "", agentdv1.DeliveryStatus_DELIVERY_STATUS_FAILED, err
	}
	turn := s.reserveLocked()
	s.mu.Unlock()

	turnID, err := s.startTurn(ctx, turn, input, nil)
	if err != nil {
		return turnID, agentdv1.DeliveryStatus_DELIVERY_STATUS_FAILED, err
	}
	return turnID, agentdv1.DeliveryStatus_DELIVERY_STATUS_INTERRUPTED_AND_STARTED, nil
}

func (s *session) waitTurnSignal(ctx context.Context, signal <-chan struct{}) error {
	select {
	case <-signal:
		return nil
	case <-s.stop:
		return errSessionClosed
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (s *session) interrupt(ctx context.Context, target *turnState) error {
	select {
	case <-target.ended:
		return nil
	case <-target.ready:
	case <-s.stop:
		return errSessionClosed
	case <-ctx.Done():
		return ctx.Err()
	}
	// The ID is immutable after ready closes. The native precondition
	// prevents a concurrent completion from interrupting a different turn.
	err := s.call(ctx, "turn/interrupt", struct {
		ThreadID string `json:"threadId"`
		TurnID   string `json:"turnId"`
	}{s.threadID(), target.id}, nil)
	if staleTurnError(err) {
		return nil
	}
	if err != nil {
		select {
		case <-target.ended:
			return nil
		default:
		}
	}
	return err
}

func (s *session) InterruptTurn(ctx context.Context, id string) error {
	s.mu.Lock()
	target := s.currentTurnLocked()
	match := target != nil && id != "" && target.id == id
	s.mu.Unlock()
	if !match {
		return nil
	}
	ctx, cancel := context.WithTimeout(ctx, interruptTimeout)
	defer cancel()
	return s.interrupt(ctx, target)
}

func (s *session) Abort(ctx context.Context, reason string) error {
	_, err := s.AbortWithQueueReport(ctx, reason)
	return err
}

func (s *session) AbortWithQueueReport(ctx context.Context, _ string) (int, error) {
	s.mu.Lock()
	if err := ctx.Err(); err != nil {
		s.mu.Unlock()
		return 0, err
	}
	dropped := len(s.queue)
	s.queue = nil
	target := s.currentTurnLocked()
	s.mu.Unlock()
	if target == nil {
		return dropped, nil
	}
	ctx, cancel := context.WithTimeout(ctx, interruptTimeout)
	defer cancel()
	return dropped, s.interrupt(ctx, target)
}

func (s *session) ack(input delivery, turnID string, status agentdv1.DeliveryStatus, err error) *agentdv1.CommandResult {
	if status != agentdv1.DeliveryStatus_DELIVERY_STATUS_QUEUED_LOCAL_WAL {
		s.mu.Lock()
		s.ackLocked(input, turnID, status, err)
		s.mu.Unlock()
	}
	return &agentdv1.CommandResult{
		CommandId: input.commandID, RunId: s.runID, Accepted: accepted(status), DeliveryStatus: status,
		Failure: s.diagnostics.Failure(deliveryFailure(status, err)), ProcessedAt: timestamppb.Now(),
	}
}

func (s *session) ackLocked(input delivery, turnID string, status agentdv1.DeliveryStatus, err error) {
	s.emitLocked(recordLocation{turnID: turnID}, &agentdv1.ControlEvent{
		Kind: agentdv1.ControlEventKind_CONTROL_EVENT_KIND_DELIVERY_ACK, CommandId: input.commandID, InputId: input.inputID,
		Sender: input.sender, DeliveryStatus: status, Failure: s.diagnostics.Failure(deliveryFailure(status, err)),
	})
}

func accepted(status agentdv1.DeliveryStatus) bool {
	switch status {
	case agentdv1.DeliveryStatus_DELIVERY_STATUS_STARTED, agentdv1.DeliveryStatus_DELIVERY_STATUS_INJECTED,
		agentdv1.DeliveryStatus_DELIVERY_STATUS_QUEUED_LOCAL_WAL, agentdv1.DeliveryStatus_DELIVERY_STATUS_INTERRUPTED_AND_STARTED:
		return true
	default:
		return false
	}
}

func deliveryFailure(status agentdv1.DeliveryStatus, err error) *agentdv1.FailureDetail {
	if accepted(status) {
		return nil
	}
	if status == agentdv1.DeliveryStatus_DELIVERY_STATUS_REJECTED_NO_ACTIVE_TURN {
		return &agentdv1.FailureDetail{
			Code:    agentdv1.FailureCode_FAILURE_CODE_UNSUPPORTED_OPTION,
			Message: "No active turn to steer. Send a new turn or queue the input.",
		}
	}
	code := agentdv1.FailureCode_FAILURE_CODE_INTERNAL
	switch {
	case status == agentdv1.DeliveryStatus_DELIVERY_STATUS_REJECTED_UNSUPPORTED:
		code = agentdv1.FailureCode_FAILURE_CODE_UNSUPPORTED_OPTION
	case errors.Is(err, context.DeadlineExceeded):
		code = agentdv1.FailureCode_FAILURE_CODE_TIMEOUT
	case errors.Is(err, context.Canceled):
		code = agentdv1.FailureCode_FAILURE_CODE_CANCELLED
	}
	message := fmt.Sprintf("codex delivery: %s", status)
	if err != nil {
		message = err.Error()
	}
	if code == agentdv1.FailureCode_FAILURE_CODE_INTERNAL {
		var rejected *rpcError
		if errors.As(err, &rejected) {
			return classifyCodexError(rejected.Message, rejected.Code, code, rejected.Data)
		}
	}
	return &agentdv1.FailureDetail{Code: code, Message: message}
}
