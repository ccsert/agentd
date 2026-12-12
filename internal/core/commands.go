package core

import (
	"context"
	"errors"

	"hash/maphash"
	"time"

	"agentd.dev/agentd/internal/spi"
	agentdv1 "agentd.dev/agentd/sdk/go/agentd/v1"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

type runCommand func(context.Context, *activeRun) (*agentdv1.CommandResult, error)

func (k *Kernel) DeliverInput(ctx context.Context, runID, commandID string, sender *agentdv1.ActorRef, input *agentdv1.DeliverInputCommand) (*agentdv1.CommandResult, error) {
	return k.execute(ctx, runID, commandID, false, k.deliverInput(commandID, sender, input))
}

func (k *Kernel) deliverInput(commandID string, sender *agentdv1.ActorRef, input *agentdv1.DeliverInputCommand) runCommand {
	return func(ctx context.Context, ar *activeRun) (*agentdv1.CommandResult, error) {
		input, failure := k.beforeDeliverInput(ctx, ar, commandID, sender, input)
		if failure != nil {
			return &agentdv1.CommandResult{DeliveryStatus: agentdv1.DeliveryStatus_DELIVERY_STATUS_FAILED, Failure: failure}, nil
		}
		var pending *pendingInput
		if record := inputWALRecord(input.GetInputId(), sender, input.GetContent(), input.GetParts()); record != nil {
			pending = ar.inputs.expect(record, input.GetContent() == "")
		}
		ar.stopMu.Lock()
		ar.delivering++
		ar.stopMu.Unlock()
		res, err := ar.session.Deliver(ctx, commandID, sender, input)
		ar.inputs.resolve(pending, err == nil && res.GetAccepted())
		ar.stopMu.Lock()
		ar.delivering--
		if err == nil && res.GetAccepted() {
			switch res.GetDeliveryStatus() {
			case agentdv1.DeliveryStatus_DELIVERY_STATUS_QUEUED_NATIVE,
				agentdv1.DeliveryStatus_DELIVERY_STATUS_QUEUED_LOCAL_WAL,
				agentdv1.DeliveryStatus_DELIVERY_STATUS_STARTED,
				agentdv1.DeliveryStatus_DELIVERY_STATUS_INTERRUPTED_AND_STARTED:
				ar.pendingTurns++
				ar.turnIdle = false
			}
		}
		if ar.closeAfterTurn && ar.turnIdle && ar.delivering == 0 && ar.pendingTurns == 0 {
			ar.requestStopLocked(runStop{reason: "turn completed"})
		}
		ar.stopMu.Unlock()
		return res, err
	}
}

// CompactRun requests native context compaction for an active session.
func (k *Kernel) CompactRun(ctx context.Context, runID, commandID, instructions string) (*agentdv1.CommandResult, error) {
	return k.execute(ctx, runID, commandID, false, compactRun(commandID, instructions))
}

func compactRun(commandID, instructions string) runCommand {
	return func(ctx context.Context, ar *activeRun) (*agentdv1.CommandResult, error) {
		if session, ok := ar.session.(spi.CompactingSession); ok {
			return session.Compact(ctx, commandID, instructions)
		}
		return &agentdv1.CommandResult{
			DeliveryStatus: agentdv1.DeliveryStatus_DELIVERY_STATUS_REJECTED_UNSUPPORTED,
			Failure: &agentdv1.FailureDetail{
				Code: agentdv1.FailureCode_FAILURE_CODE_UNSUPPORTED_OPTION, Message: "runtime does not support native compaction",
			},
		}, nil
	}
}

func (k *Kernel) AbortRun(ctx context.Context, runID, commandID, reason string) (*agentdv1.CommandResult, error) {
	return k.execute(ctx, runID, commandID, false, abortRun(reason))
}

func abortRun(reason string) runCommand {
	return sessionCommand(func(ctx context.Context, ar *activeRun) error {
		return ar.session.Abort(ctx, reason)
	})
}

func (k *Kernel) WithdrawInput(ctx context.Context, runID, commandID, inputID string) (*agentdv1.CommandResult, error) {
	return k.execute(ctx, runID, commandID, false, withdrawInput(inputID))
}

func withdrawInput(inputID string) runCommand {
	return sessionCommand(func(ctx context.Context, ar *activeRun) error {
		if err := ar.session.Withdraw(ctx, inputID); err != nil {
			return err
		}
		ar.stopMu.Lock()
		if ar.pendingTurns > 0 {
			ar.pendingTurns--
		}
		if ar.closeAfterTurn && ar.turnIdle && ar.delivering == 0 && ar.pendingTurns == 0 {
			ar.requestStopLocked(runStop{reason: "turn completed"})
		}
		ar.stopMu.Unlock()
		return nil
	})
}

func (k *Kernel) AnswerInteraction(ctx context.Context, runID, commandID string, sender *agentdv1.ActorRef, answer *agentdv1.AnswerInteractionCommand) (*agentdv1.CommandResult, error) {
	return k.answerInteraction(ctx, runID, commandID, sender, answer, nil)
}

func (k *Kernel) answerInteraction(ctx context.Context, runID, commandID string, sender *agentdv1.ActorRef, answer *agentdv1.AnswerInteractionCommand, deadline *interactionDeadline) (*agentdv1.CommandResult, error) {
	return k.execute(ctx, runID, commandID, false, answerInteraction(commandID, sender, answer, deadline))
}

func answerInteraction(commandID string, sender *agentdv1.ActorRef, answer *agentdv1.AnswerInteractionCommand, deadline *interactionDeadline) runCommand {
	return sessionCommand(func(ctx context.Context, ar *activeRun) error {
		request := ar.watchdog.pendingInteraction(answer.GetRequestId())
		if deadline != nil && request != deadline {
			return errors.New("interaction is no longer pending")
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		secret := request != nil && request.secret
		receipt := answer
		if secret {
			if sender.GetKind() == "hook" || (deadline == nil && !request.at.IsZero() && !time.Now().Before(request.at)) {
				return errors.New("secret interaction requires a timely manual response")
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
		if deadline != nil {
			record.GetControlEvent().Message = "interaction request timed out without a response; automatically declined"
		}
		pending := ar.inputs.expect(record, secret || sender.GetKind() == "hook" || deadline != nil)
		err := ar.session.AnswerInteraction(ctx, answer)
		ar.inputs.resolve(pending, err == nil)
		if err == nil {
			ar.watchdog.resolveInteraction(answer.GetRequestId())
			notifyWatchdog(ar.watchdog.resolved)
		}
		return err
	})
}

func (k *Kernel) CancelRun(ctx context.Context, runID, commandID, reason string, forceKill bool) (*agentdv1.CommandResult, error) {
	return k.cancelRun(ctx, runID, commandID, false, reason, forceKill)
}

func (k *Kernel) CloseRun(ctx context.Context, runID, commandID, reason string) (*agentdv1.CommandResult, error) {
	var target *activeRun
	res, err := k.execute(ctx, runID, commandID, false, sessionCommand(func(_ context.Context, ar *activeRun) error {
		target = ar
		ar.requestStop(runStop{reason: reason})
		return nil
	}))
	if err == nil && res.GetAccepted() && target != nil {
		err = waitForRun(ctx, target)
	}
	return res, err
}

func (k *Kernel) cancelRun(ctx context.Context, runID, commandID string, remote bool, reason string, forceKill bool) (*agentdv1.CommandResult, error) {
	var target *activeRun
	res, err := k.execute(ctx, runID, commandID, remote, sessionCommand(func(ctx context.Context, ar *activeRun) error {
		target = ar
		ar.requestStop(runStop{abort: !forceKill, cancelled: true, reason: reason, force: forceKill})
		return nil
	}))
	if err == nil && res.GetAccepted() && target != nil && target.stopReason().cancelled {
		err = waitForRun(ctx, target)
	}
	return res, err
}

func (k *Kernel) ExecuteCommand(ctx context.Context, cmd *agentdv1.CommandEnvelope) (*agentdv1.CommandResult, error) {
	runID, commandID := cmd.GetRunId(), cmd.GetCommandId()
	if runID == "" || commandID == "" {
		return nil, errors.New("run_id and command_id are required")
	}
	var invoke runCommand
	switch payload := cmd.GetCommand().(type) {
	case *agentdv1.CommandEnvelope_DeliverInput:
		invoke = k.deliverInput(commandID, cmd.GetSender(), payload.DeliverInput)
	case *agentdv1.CommandEnvelope_Abort:
		invoke = abortRun(payload.Abort.GetReason())
	case *agentdv1.CommandEnvelope_Withdraw:
		invoke = withdrawInput(payload.Withdraw.GetInputId())
	case *agentdv1.CommandEnvelope_AnswerInteraction:
		invoke = answerInteraction(commandID, cmd.GetSender(), payload.AnswerInteraction, nil)
	case *agentdv1.CommandEnvelope_CancelRun:
		return k.cancelRun(ctx, runID, commandID, true, payload.CancelRun.GetReason(), payload.CancelRun.GetForceKill())
	case *agentdv1.CommandEnvelope_Compact:
		invoke = compactRun(commandID, payload.Compact.GetInstructions())
	}
	return k.execute(ctx, runID, commandID, true, invoke)
}

func sessionCommand(invoke func(context.Context, *activeRun) error) runCommand {
	return func(ctx context.Context, ar *activeRun) (*agentdv1.CommandResult, error) {
		res := &agentdv1.CommandResult{Accepted: true}
		if err := invoke(ctx, ar); err != nil {
			res.Accepted = false
			res.Failure = &agentdv1.FailureDetail{Code: agentdv1.FailureCode_FAILURE_CODE_INTERNAL, Message: err.Error()}
		}
		return res, nil
	}
}

func (k *Kernel) execute(ctx context.Context, runID, commandID string, remote bool, invoke runCommand) (*agentdv1.CommandResult, error) {
	ar := k.activeRun(runID)
	r := k.workspaceRedactor(runID)
	if ar != nil {
		r = ar.redactor
	}
	if commandID != "" {
		lock := &k.cmdLocks[maphash.String(k.lockSeed, commandID)%uint64(len(k.cmdLocks))]
		lock.Lock()
		defer lock.Unlock()
		prev, found, err := k.store.GetCommandResult(ctx, commandID)
		if err != nil {
			return nil, err
		}
		if found {
			if prev.GetRunId() != runID {
				return nil, errors.New("command_id belongs to a different run")
			}
			return prev, nil
		}
	}

	var res *agentdv1.CommandResult
	if remote {
		blocked, err := k.remoteCollaborationBlocked(ctx, runID)
		if err != nil {
			return nil, err
		}
		if blocked {
			res = &agentdv1.CommandResult{
				DeliveryStatus: agentdv1.DeliveryStatus_DELIVERY_STATUS_FAILED,
				Failure: &agentdv1.FailureDetail{
					Code:    agentdv1.FailureCode_FAILURE_CODE_COLLABORATION_DISABLED,
					Message: "remote collaboration is disabled for this local run",
				},
			}
		}
	}
	if res == nil && invoke == nil {
		res = &agentdv1.CommandResult{
			DeliveryStatus: agentdv1.DeliveryStatus_DELIVERY_STATUS_REJECTED_UNSUPPORTED,
			Failure: &agentdv1.FailureDetail{
				Code: agentdv1.FailureCode_FAILURE_CODE_UNSUPPORTED_OPTION, Message: "unsupported command",
			},
		}
	}
	if res == nil {
		var err error
		res, err = invokeActive(ctx, ar, invoke)
		if err != nil {
			return nil, scrubAgentOpenError(r, err)
		}
	}
	res = proto.CloneOf(res)
	res.CommandId, res.RunId = commandID, runID
	scrubHookMessage(r, res.ProtoReflect())
	if res.GetProcessedAt() == nil {
		res.ProcessedAt = timestamppb.Now()
	}

	if commandID != "" {
		// Preserve a receipt even when the caller disconnects after the driver acted.
		persistCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		if err := k.store.SaveCommandResult(persistCtx, res, commandID); err != nil {
			return nil, err
		}
	}
	if k.bus != nil && ar != nil {
		k.bus.Publish(ctx, spi.Event{
			Kind: spi.EventCommandAcked, RunID: runID, SessionID: ar.sessionID,
			StreamID: ar.streamID, RuntimeID: ar.runtimeID,
		})
	}
	return res, nil
}

func invokeActive(ctx context.Context, ar *activeRun, invoke runCommand) (*agentdv1.CommandResult, error) {
	if ar != nil {
		ar.commandMu.Lock()
		defer ar.commandMu.Unlock()
		commandCtx, done := ar.beginCommand(ctx)
		if done != nil {
			defer done()
			res, err := invoke(commandCtx, ar)
			if err != nil {
				return nil, err
			}
			if res == nil {
				return nil, errors.New("runtime did not return a command receipt")
			}
			return res, nil
		}
	}
	return &agentdv1.CommandResult{
		DeliveryStatus: agentdv1.DeliveryStatus_DELIVERY_STATUS_REJECTED_NO_ACTIVE_TURN,
		Failure: &agentdv1.FailureDetail{
			Code: agentdv1.FailureCode_FAILURE_CODE_INTERNAL, Message: "run is not currently active on this daemon",
		},
	}, nil
}
