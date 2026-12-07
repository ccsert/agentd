package acp

import (
	"context"
	"errors"
	"fmt"

	agentdv1 "agentd.dev/agentd/sdk/go/agentd/v1"
	acpsdk "github.com/coder/acp-go-sdk"
	"github.com/google/uuid"
)

var _ acpsdk.Client = (*acpSession)(nil)

type interactionReply struct {
	accepted   bool
	permission acpsdk.PermissionOptionId
	form       map[string]acpsdk.ElicitationContentValue
}

type pendingInteraction struct {
	resolve func(*agentdv1.AnswerInteractionCommand) (interactionReply, error)
	reply   chan interactionReply
}

func (s *acpSession) RequestPermission(ctx context.Context, params acpsdk.RequestPermissionRequest) (acpsdk.RequestPermissionResponse, error) {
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

func permissionAnswer(options []acpsdk.PermissionOption, cmd *agentdv1.AnswerInteractionCommand) (interactionReply, error) {
	selection := cmd.GetSelectedOptions()
	if len(selection) == 0 {
		if !cmd.GetApproved() {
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
	if s.closing {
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
		emit(&agentdv1.ControlEvent{
			Kind:    agentdv1.ControlEventKind_CONTROL_EVENT_KIND_WARNING,
			Message: "ACP " + req.Kind + " declined because host interaction is unavailable",
		})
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
	pending := &pendingInteraction{resolve: resolve, reply: make(chan interactionReply, 1)}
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
	case <-ctx.Done():
	case <-turnDone:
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

func (s *acpSession) AnswerInteraction(ctx context.Context, cmd *agentdv1.AnswerInteractionCommand) error {
	if cmd.GetRequestId() == "" {
		return errors.New("ACP interaction request ID is required")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closing {
		return errSessionClosed
	}
	pending := s.interactions[cmd.GetRequestId()]
	if pending == nil {
		return fmt.Errorf("ACP interaction %q is not pending", cmd.GetRequestId())
	}
	reply, err := pending.resolve(cmd)
	if err != nil {
		return err
	}
	delete(s.interactions, cmd.GetRequestId())
	pending.reply <- reply
	return nil
}

func (s *acpSession) CompleteElicitation(_ context.Context, _ acpsdk.CompleteElicitationNotification) error {
	return nil
}

func (s *acpSession) ReadTextFile(_ context.Context, _ acpsdk.ReadTextFileRequest) (acpsdk.ReadTextFileResponse, error) {
	return acpsdk.ReadTextFileResponse{}, errors.New("client fs.readTextFile disabled by host policy")
}

func (s *acpSession) WriteTextFile(_ context.Context, _ acpsdk.WriteTextFileRequest) (acpsdk.WriteTextFileResponse, error) {
	return acpsdk.WriteTextFileResponse{}, errors.New("client fs.writeTextFile disabled by host policy")
}

func (s *acpSession) CreateTerminal(_ context.Context, _ acpsdk.CreateTerminalRequest) (acpsdk.CreateTerminalResponse, error) {
	return acpsdk.CreateTerminalResponse{}, errors.New("client terminal capability disabled by host policy")
}

func (s *acpSession) KillTerminal(_ context.Context, _ acpsdk.KillTerminalRequest) (acpsdk.KillTerminalResponse, error) {
	return acpsdk.KillTerminalResponse{}, errors.New("client terminal capability disabled")
}

func (s *acpSession) TerminalOutput(_ context.Context, _ acpsdk.TerminalOutputRequest) (acpsdk.TerminalOutputResponse, error) {
	return acpsdk.TerminalOutputResponse{}, errors.New("client terminal capability disabled")
}

func (s *acpSession) ReleaseTerminal(_ context.Context, _ acpsdk.ReleaseTerminalRequest) (acpsdk.ReleaseTerminalResponse, error) {
	return acpsdk.ReleaseTerminalResponse{}, errors.New("client terminal capability disabled")
}

func (s *acpSession) WaitForTerminalExit(_ context.Context, _ acpsdk.WaitForTerminalExitRequest) (acpsdk.WaitForTerminalExitResponse, error) {
	return acpsdk.WaitForTerminalExitResponse{}, errors.New("client terminal capability disabled")
}
