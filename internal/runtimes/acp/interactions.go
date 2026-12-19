package acp

import (
	"context"
	"errors"
	"fmt"

	"agentd.dev/agentd/internal/spi"
	agentdv1 "agentd.dev/agentd/sdk/go/agentd/v1"
	acpsdk "github.com/coder/acp-go-sdk"
	"github.com/google/uuid"
)

type interactionReply struct {
	accepted   bool
	permission acpsdk.PermissionOptionId
	form       map[string]acpsdk.ElicitationContentValue
}

type pendingInteraction struct {
	resolve               func(*agentdv1.AnswerInteractionCommand) (interactionReply, error)
	reply                 chan interactionReply
	requestDone, turnDone <-chan struct{}
}

func (s *acpSession) RequestPermission(ctx context.Context, params acpsdk.RequestPermissionRequest) (acpsdk.RequestPermissionResponse, error) {
	s.mu.Lock()
	mode := s.approvalMode
	s.mu.Unlock()
	if mode == "auto" || mode == "unattended" {
		s.mu.Lock()
		defer s.mu.Unlock()
		if s.closing || ctx.Err() != nil || (s.active != nil && disconnected(s.active.interactions)) {
			return selectPermission(nil), nil
		}
		if mode == "auto" {
			return selectPermission(params.Options, acpsdk.PermissionOptionKindAllowOnce, acpsdk.PermissionOptionKindAllowAlways), nil
		}
		s.reportDeclinedInteraction(s.controlLocked, "approval")
		return selectPermission(params.Options, acpsdk.PermissionOptionKindRejectOnce), nil
	}
	if mode == "auto_safe" {
		s.mu.Lock()
		approved := s.canAutoApproveLocked(ctx, params)
		s.mu.Unlock()
		if approved {
			result := selectPermission(params.Options, acpsdk.PermissionOptionKindAllowOnce)
			if result.Outcome.Selected != nil {
				return result, nil
			}
		}
		if !s.hostQuestions {
			s.mu.Lock()
			s.reportDeclinedInteraction(s.controlLocked, "approval")
			s.mu.Unlock()
			return selectPermission(params.Options, acpsdk.PermissionOptionKindRejectOnce), nil
		}
	}
	req := &agentdv1.InteractionRequest{
		Kind:   "approval",
		Prompt: value(params.ToolCall.Title.Ptr()),
	}
	for _, option := range params.Options {
		req.Options = append(req.Options, string(option.OptionId))
	}
	meta := value(params.ToolCall.Meta.Ptr())
	reply, _ := s.ask(ctx, params.SessionId, readSessionTags(meta), req, func(cmd *agentdv1.AnswerInteractionCommand) (interactionReply, error) {
		return permissionAnswer(params.Options, cmd)
	})
	outcome := acpsdk.NewRequestPermissionOutcomeCancelled()
	if reply.permission != "" {
		outcome = acpsdk.NewRequestPermissionOutcomeSelected(reply.permission)
	}
	return acpsdk.RequestPermissionResponse{Outcome: outcome}, nil
}

func selectPermission(options []acpsdk.PermissionOption, preferred ...acpsdk.PermissionOptionKind) acpsdk.RequestPermissionResponse {
	for _, kind := range preferred {
		for _, option := range options {
			if option.Kind == kind {
				return acpsdk.RequestPermissionResponse{Outcome: acpsdk.NewRequestPermissionOutcomeSelected(option.OptionId)}
			}
		}
	}
	return acpsdk.RequestPermissionResponse{Outcome: acpsdk.NewRequestPermissionOutcomeCancelled()}
}

func permissionAnswer(options []acpsdk.PermissionOption, cmd *agentdv1.AnswerInteractionCommand) (interactionReply, error) {
	selection := cmd.GetSelectedOptions()
	if len(selection) == 0 {
		if !cmd.GetApproved() {
			// A host denial is distinct from cancellation of the ACP request.
			// Never infer an enduring permission from a single decision.
			for _, option := range options {
				if option.Kind == acpsdk.PermissionOptionKindRejectOnce {
					return interactionReply{permission: option.OptionId}, nil
				}
			}
			return interactionReply{}, nil
		}
		for _, option := range options {
			if option.Kind == acpsdk.PermissionOptionKindAllowOnce {
				return interactionReply{accepted: true, permission: option.OptionId}, nil
			}
		}
		return interactionReply{}, errors.New("select an explicit ACP permission option")
	}
	if len(selection) != 1 {
		return interactionReply{}, errors.New("select one ACP permission option")
	}
	for _, option := range options {
		if string(option.OptionId) != selection[0] {
			continue
		}
		switch option.Kind {
		case acpsdk.PermissionOptionKindAllowOnce, acpsdk.PermissionOptionKindAllowAlways:
			if !cmd.GetApproved() {
				return interactionReply{}, errors.New("ACP allow option requires approval")
			}
			return interactionReply{accepted: true, permission: option.OptionId}, nil
		case acpsdk.PermissionOptionKindRejectOnce, acpsdk.PermissionOptionKindRejectAlways:
			return interactionReply{permission: option.OptionId}, nil
		}
	}
	return interactionReply{}, errors.New("unknown ACP permission option")
}

func (s *acpSession) ask(ctx context.Context, nativeID acpsdk.SessionId, tags sessionTags, req *agentdv1.InteractionRequest, resolve func(*agentdv1.AnswerInteractionCommand) (interactionReply, error)) (interactionReply, bool) {
	s.mu.Lock()
	return s.askLocked(ctx, nativeID, tags, req, resolve)
}

// askLocked takes ownership of mu and releases it before waiting for a reply.
func (s *acpSession) askLocked(ctx context.Context, nativeID acpsdk.SessionId, tags sessionTags, req *agentdv1.InteractionRequest, resolve func(*agentdv1.AnswerInteractionCommand) (interactionReply, error)) (interactionReply, bool) {
	if s.closing || s.parked {
		s.mu.Unlock()
		return interactionReply{}, false
	}
	nativeID = s.updateSessionLocked(nativeID, tags, true)
	path := s.agentPathLocked(nativeID)
	emit := func(event *agentdv1.ControlEvent) {
		s.recordLocked(&agentdv1.RecordEnvelope{
			NativeSessionId: string(nativeID),
			AgentPath:       path,
			Payload:         &agentdv1.RecordEnvelope_ControlEvent{ControlEvent: event},
		})
	}
	if !s.hostQuestions || s.caps == nil {
		s.reportDeclinedInteraction(emit, req.GetKind())
		s.mu.Unlock()
		return interactionReply{}, false
	}
	var turnDone <-chan struct{}
	if s.active != nil {
		turnDone = s.active.interactions
	}
	if ctx.Err() != nil || disconnected(turnDone) {
		s.mu.Unlock()
		return interactionReply{}, false
	}
	req.RequestId = uuid.NewString()
	pending := &pendingInteraction{
		resolve: resolve, reply: make(chan interactionReply, 1),
		requestDone: ctx.Done(), turnDone: turnDone,
	}
	s.interactions[req.RequestId] = pending
	s.lifecycle.Add(1)
	defer s.lifecycle.Done()
	emit(&agentdv1.ControlEvent{
		Kind:        agentdv1.ControlEventKind_CONTROL_EVENT_KIND_INTERACTION_REQUESTED,
		Interaction: req,
		RunState:    agentdv1.RunState_RUN_STATE_WAITING_INTERACTION,
	})
	s.mu.Unlock()

	var reply interactionReply
	var answered bool
	select {
	case reply = <-pending.reply:
		answered = true
	case <-pending.requestDone:
	case <-pending.turnDone:
	case <-s.stopping:
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	// A concurrent answer that acquired the lock first is authoritative.
	if !answered {
		select {
		case reply = <-pending.reply:
			answered = true
		default:
		}
	}
	delete(s.interactions, req.RequestId)
	message := "cancelled"
	if answered {
		message = "declined"
		if reply.accepted {
			message = "answered"
		}
	}
	state := agentdv1.RunState_RUN_STATE_RUNNING
	if len(s.interactions) != 0 {
		state = agentdv1.RunState_RUN_STATE_WAITING_INTERACTION
	}
	emit(&agentdv1.ControlEvent{
		Kind:        agentdv1.ControlEventKind_CONTROL_EVENT_KIND_INTERACTION_RESOLVED,
		Interaction: &agentdv1.InteractionRequest{RequestId: req.RequestId},
		RunState:    state,
		Message:     message,
	})
	return reply, answered
}

func (s *acpSession) reportDeclinedInteraction(emit func(*agentdv1.ControlEvent), kind string) {
	reason := "ACP " + kind + " declined because host interaction is unavailable"
	emit(&agentdv1.ControlEvent{Kind: agentdv1.ControlEventKind_CONTROL_EVENT_KIND_WARNING, Message: reason})
	emit(&agentdv1.ControlEvent{Kind: agentdv1.ControlEventKind_CONTROL_EVENT_KIND_INTERACTION_RESOLVED,
		Interaction: &agentdv1.InteractionRequest{RequestId: uuid.NewString(), Kind: kind}, Message: reason})
}

func (s *acpSession) AnswerInteraction(ctx context.Context, cmd *agentdv1.AnswerInteractionCommand) error {
	if cmd.GetRequestId() == "" {
		return errors.New("ACP interaction request ID is required")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	if s.closing {
		return errSessionClosed
	}
	pending := s.interactions[cmd.GetRequestId()]
	// The waiting callback may not have reacquired mu to unregister yet.
	// Check its original turn, even if another turn has already started.
	if pending == nil || disconnected(pending.requestDone) || disconnected(pending.turnDone) {
		return fmt.Errorf("ACP interaction %q is not pending", cmd.GetRequestId())
	}
	var reply interactionReply
	if !spi.InteractionTimedOut(ctx) {
		var err error
		reply, err = pending.resolve(cmd)
		if err != nil {
			return err
		}
	}
	delete(s.interactions, cmd.GetRequestId())
	pending.reply <- reply
	return nil
}

func (s *acpSession) CompleteElicitation(_ context.Context, _ acpsdk.CompleteElicitationNotification) error {
	return nil
}

func (s *acpSession) canAutoApproveLocked(ctx context.Context, req acpsdk.RequestPermissionRequest) bool {
	if s.closing || ctx.Err() != nil || s.active == nil || disconnected(s.active.interactions) || req.SessionId != s.nativeID {
		return false
	}
	switch value(req.ToolCall.Kind.Ptr()) {
	case acpsdk.ToolKindRead, acpsdk.ToolKindSearch, acpsdk.ToolKindFetch:
		return s.lockedTools.Allows(value(req.ToolCall.Name.Ptr()))
	default:
		return false
	}
}
