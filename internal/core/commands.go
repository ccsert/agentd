package core

import (
	"context"
	"errors"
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

func (k *Kernel) CancelRun(ctx context.Context, runID, commandID, reason string, forceKill bool) (*agentdv1.CommandResult, error) {
	return k.cancelRun(ctx, runID, commandID, false, reason, forceKill, nil)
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

func (k *Kernel) cancelRun(ctx context.Context, runID, commandID string, remote bool, reason string, forceKill bool, delivery *CommandDelivery) (*agentdv1.CommandResult, error) {
	var target *activeRun
	res, err := k.executeTracked(ctx, runID, commandID, remote, delivery, sessionCommand(func(ctx context.Context, ar *activeRun) error {
		target = ar
		ar.requestStop(runStop{abort: !forceKill, cancelled: true, reason: reason, force: forceKill})
		return nil
	}))
	if err == nil && res.GetAccepted() && target != nil && target.stopReason().cancelled {
		err = waitForRun(ctx, target)
	}
	return res, err
}

// RedactedCommandResult sanitizes transient acknowledgments produced before
// a runtime session exists. Such notices cannot preempt final deduplication.
func (k *Kernel) RedactedCommandResult(result *agentdv1.CommandResult) *agentdv1.CommandResult {
	clean := proto.CloneOf(result)
	scrubHookMessage(k.workspaceRedactor(result.GetRunId()), clean.ProtoReflect())
	return clean
}

func (k *Kernel) ExecuteCommand(ctx context.Context, cmd *agentdv1.CommandEnvelope) (*agentdv1.CommandResult, error) {
	return k.ExecuteCommandWithDelivery(ctx, cmd, nil)
}

// CommandDelivery captures the callback binding at dispatch, before the
// driver can finish the run. It does not contain a URL or a credential.
type CommandDelivery struct {
	Target     string
	LeaseEpoch int64
	RetryAfter time.Duration
}

// ExecuteCommandWithDelivery atomically persists a remotely polled command
// result and its delivery reference. Local and streaming callers pass nil.
func (k *Kernel) ExecuteCommandWithDelivery(ctx context.Context, cmd *agentdv1.CommandEnvelope, delivery *CommandDelivery) (*agentdv1.CommandResult, error) {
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
		invoke = answerInteraction(commandID, cmd.GetSender(), payload.AnswerInteraction, interactionGuard{})
	case *agentdv1.CommandEnvelope_CancelRun:
		return k.cancelRun(ctx, runID, commandID, true, payload.CancelRun.GetReason(), payload.CancelRun.GetForceKill(), delivery)
	case *agentdv1.CommandEnvelope_Compact:
		invoke = compactRun(commandID, payload.Compact.GetInstructions())
	}
	return k.executeTracked(ctx, runID, commandID, true, delivery, invoke)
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
	return k.executeTracked(ctx, runID, commandID, remote, nil, invoke)
}

func (k *Kernel) executeTracked(ctx context.Context, runID, commandID string, remote bool, delivery *CommandDelivery, invoke runCommand) (*agentdv1.CommandResult, error) {
	ar := k.activeRun(runID)
	r := k.workspaceRedactor(runID)
	if ar != nil {
		r = ar.redactor
	}
	if commandID != "" {
		lock := identityLock{table: &k.cmdLocks, id: commandID}
		if err := lock.lockContext(ctx); err != nil {
			return nil, err
		}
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
		if delivery != nil {
			if err := k.store.SaveCommandResultForAck(persistCtx, res, commandID, delivery.Target, delivery.LeaseEpoch, time.Now().Add(delivery.RetryAfter)); err != nil {
				return nil, err
			}
		} else if err := k.store.SaveCommandResult(persistCtx, res, commandID); err != nil {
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
