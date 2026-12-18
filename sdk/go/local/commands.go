package local

import (
	"context"
	"errors"
	"strings"

	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	"connectrpc.com/connect"
	"github.com/google/uuid"
)

// Answer responds to a question or approval on this run. Copy the exact
// request ID from the interaction, including after a reconnect.
func (s *Session) Answer(ctx context.Context, answer *pb.AnswerInteractionCommand) error {
	if strings.TrimSpace(answer.GetRequestId()) == "" {
		return errors.New("interaction request ID required")
	}
	id, err := s.activeRun()
	if err != nil {
		return err
	}
	res, err := s.host.Client.AnswerInteraction(ctx, connect.NewRequest(&pb.AnswerInteractionRequest{
		RunId: id, CommandId: uuid.NewString(), Answer: answer,
	}))
	if err != nil {
		return diagnose(err)
	}
	return accepted(res.Msg.GetResult())
}

// SetReasoningEffort requests a live change on a compatible idle runtime.
// The returned value is the runtime's confirmation.
func (s *Session) SetReasoningEffort(ctx context.Context, effort string) (string, error) {
	level := strings.TrimSpace(effort)
	if level == "" {
		return "", errors.New("reasoning effort is required")
	}
	id, err := s.activeRun()
	if err != nil {
		return "", err
	}
	res, err := s.host.Client.SetReasoningEffort(ctx, connect.NewRequest(&pb.SetReasoningEffortRequest{
		RunId: id, CommandId: uuid.NewString(), ReasoningEffort: level,
	}))
	if err != nil {
		return "", diagnose(err)
	}
	if err := accepted(res.Msg.GetResult()); err != nil {
		return "", err
	}
	effective := res.Msg.Result.GetEffectiveReasoningEffort()
	if effective != level {
		return effective, errors.New("runtime did not confirm requested reasoning effort")
	}
	return effective, nil
}

// Finish requests successful completion of an idle session. A busy run
// refuses this request. Continue reading until the terminal event.
func (s *Session) Finish(ctx context.Context) error { return s.stop(ctx, true) }

// Cancel requests cancellation of the run, including its current turn.
func (s *Session) Cancel(ctx context.Context) error { return s.stop(ctx, false) }

func (s *Session) stop(ctx context.Context, idle bool) error {
	id, err := s.activeRun()
	if err != nil {
		return err
	}
	res, err := s.host.Client.CancelRun(ctx, connect.NewRequest(&pb.CancelRunRequest{
		RunId: id, CommandId: uuid.NewString(), CompleteIfIdle: idle,
	}))
	if err != nil {
		return diagnose(err)
	}
	return accepted(res.Msg.GetResult())
}
