package core

import (
	"context"
	"time"

	"agentd.dev/agentd/internal/spi"
	agentdv1 "agentd.dev/agentd/sdk/go/agentd/v1"
)

// A background decision is valid only for the request that scheduled it.
// Its driver may reuse the same native ID in a later turn.
type interactionGuard struct {
	request *interactionDeadline
	timeout bool
}

func rejectInteraction(code agentdv1.FailureCode, reason string) (*agentdv1.CommandResult, error) {
	return &agentdv1.CommandResult{DeliveryStatus: agentdv1.DeliveryStatus_DELIVERY_STATUS_FAILED,
		Failure: &agentdv1.FailureDetail{Code: code, Message: reason}}, nil
}

func (k *Kernel) AnswerInteraction(ctx context.Context, runID, commandID string, sender *agentdv1.ActorRef, answer *agentdv1.AnswerInteractionCommand) (*agentdv1.CommandResult, error) {
	return k.answerInteraction(ctx, runID, commandID, sender, answer, interactionGuard{})
}

func (k *Kernel) answerInteraction(ctx context.Context, runID, commandID string, sender *agentdv1.ActorRef, answer *agentdv1.AnswerInteractionCommand, guard interactionGuard) (*agentdv1.CommandResult, error) {
	return k.execute(ctx, runID, commandID, false, answerInteraction(commandID, sender, answer, guard))
}

func answerInteraction(commandID string, sender *agentdv1.ActorRef, answer *agentdv1.AnswerInteractionCommand, guard interactionGuard) runCommand {
	return func(ctx context.Context, ar *activeRun) (*agentdv1.CommandResult, error) {
		// invokeActive holds the per-run command lock. Resolve the pending
		// entry before releasing it, even when the driver omits its echo.
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		request := ar.watchdog.pendingInteraction(answer.GetRequestId())
		if request == nil || (guard.request != nil && request != guard.request) {
			return rejectInteraction(agentdv1.FailureCode_FAILURE_CODE_POLICY_REJECTED, "interaction is not pending on this run")
		}
		if !guard.timeout && !request.at.IsZero() && !time.Now().Before(request.at) {
			return rejectInteraction(agentdv1.FailureCode_FAILURE_CODE_INTERACTION_TIMEOUT, "interaction deadline has passed")
		}
		secret := request.secret
		receipt := answer
		if secret {
			if sender.GetKind() == "hook" {
				return rejectInteraction(agentdv1.FailureCode_FAILURE_CODE_POLICY_REJECTED, "secret interaction requires a manual response")
			}
			// Register even short values before the driver can echo them, but
			// never queue an answer value in a synthesized WAL receipt.
			ar.redactor.registerInteractionAnswer(answer.GetAnswerText())
			for _, option := range answer.GetSelectedOptions() {
				ar.redactor.registerInteractionAnswer(option)
			}
			receipt = &agentdv1.AnswerInteractionCommand{RequestId: answer.GetRequestId()}
		}
		record := interactionResolutionRecord(commandID, sender, receipt)
		if secret {
			record.GetControlEvent().Interaction.Kind = spi.InteractionKindSecret
			record.Redacted = answer.GetAnswerText() != "" || len(answer.GetSelectedOptions()) > 0
		}
		if guard.timeout {
			ctx = spi.WithInteractionTimeout(ctx)
			record.GetControlEvent().Message = "interaction request timed out without a response; automatically declined"
		}
		pending := ar.inputs.expect(record, secret || sender.GetKind() == "hook" || guard.timeout)
		err := ar.session.AnswerInteraction(ctx, answer)
		ar.inputs.resolve(pending, err == nil)
		if err != nil {
			return rejectInteraction(agentdv1.FailureCode_FAILURE_CODE_INTERNAL, err.Error())
		}
		ar.watchdog.resolveInteraction(answer.GetRequestId())
		notifyWatchdog(ar.watchdog.resolved)
		return &agentdv1.CommandResult{Accepted: true}, nil
	}
}
