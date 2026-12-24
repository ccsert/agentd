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
		// Reserve space before the driver can publish a whole turn, including
		// its end, synchronously. A rejected or injected input needs no turn.
		if rejected, err := k.reserveDelivery(ctx, ar, false); rejected != nil || err != nil {
			return rejected, err
		}
		return k.executeReservedDelivery(ctx, ar, commandID, sender, input, nil, func(ctx context.Context, mutated *agentdv1.DeliverInputCommand) (*agentdv1.CommandResult, error) {
			return ar.session.Deliver(ctx, commandID, sender, mutated)
		})
	}
}

func (k *Kernel) executeReservedDelivery(
	ctx context.Context,
	ar *activeRun,
	commandID string,
	sender *agentdv1.ActorRef,
	input *agentdv1.DeliverInputCommand,
	turnModel *agentdv1.TurnModelOptions,
	send func(context.Context, *agentdv1.DeliverInputCommand) (*agentdv1.CommandResult, error),
) (*agentdv1.CommandResult, error) {
	var scheduled bool
	defer func() {
		ar.stopMu.Lock()
		defer ar.stopMu.Unlock()
		ar.delivering = false
		if !scheduled && ar.pendingTurns > 0 {
			ar.pendingTurns--
		}
		ar.closeIfIdleLocked()
	}()
	input, failure := k.beforeDeliverInput(ctx, ar, commandID, sender, input)
	if failure != nil {
		return &agentdv1.CommandResult{DeliveryStatus: agentdv1.DeliveryStatus_DELIVERY_STATUS_FAILED, Failure: failure}, nil
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	var pending *pendingInput
	if record := inputWALRecord(input.GetInputId(), sender, input.GetContent(), input.GetParts()); record != nil {
		if turnModel != nil {
			record.GetSemanticEvent().TurnModel = proto.CloneOf(turnModel)
		}
		pending = ar.inputs.expect(record, input.GetContent() == "" || (input.GetInputId() != "" && len(input.GetParts()) > 0))
	}
	res, err := send(ctx, input)
	ar.inputs.resolveDelivery(pending, err == nil && res.GetAccepted(), res.GetDeliveryStatus())
	if err == nil && res.GetAccepted() {
		if pending != nil {
			// A driver waiting for approval may emit neither an input echo
			// nor another event. Wake the WAL pump as for an accepted answer.
			notifyWatchdog(ar.watchdog.resolved)
		}
		switch res.GetDeliveryStatus() {
		case agentdv1.DeliveryStatus_DELIVERY_STATUS_QUEUED_NATIVE,
			agentdv1.DeliveryStatus_DELIVERY_STATUS_QUEUED_LOCAL_WAL,
			agentdv1.DeliveryStatus_DELIVERY_STATUS_STARTED,
			agentdv1.DeliveryStatus_DELIVERY_STATUS_INTERRUPTED_AND_STARTED:
			scheduled = true
		}
	}
	return res, err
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
		if reporter, ok := ar.session.(spi.QueueReportingSession); ok {
			dropped, err := reporter.AbortWithQueueReport(ctx, reason)
			// The queue may have been cleared before the interrupt failed.
			ar.retireQueuedTurns(dropped)
			return err
		}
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
		// Assigned sessions keep their existing control-plane WAL contract.
		if ar.origin == originLocal && inputID != "" {
			ar.inputs.recordQueueChange(inputID, "withdraw", "")
			notifyWatchdog(ar.watchdog.resolved)
		}
		ar.retireQueuedTurns(1)
		return nil
	})
}

func (k *Kernel) CancelRun(ctx context.Context, runID, commandID, reason string, forceKill bool) (*agentdv1.CommandResult, error) {
	return k.cancelRun(ctx, runID, commandID, false, reason, forceKill, nil)
}

func (k *Kernel) CloseRun(ctx context.Context, runID, commandID, reason string) (*agentdv1.CommandResult, error) {
	return k.stopRun(ctx, runID, commandID, false, nil, runStop{reason: reason}, true)
}

func (k *Kernel) cancelRun(ctx context.Context, runID, commandID string, remote bool, reason string, forceKill bool, delivery *CommandDelivery) (*agentdv1.CommandResult, error) {
	return k.stopRun(ctx, runID, commandID, remote, delivery, runStop{abort: !forceKill, cancelled: true, reason: reason, force: forceKill}, false)
}

func (k *Kernel) stopRun(ctx context.Context, runID, commandID string, remote bool, delivery *CommandDelivery, intent runStop, completeIfIdle bool) (*agentdv1.CommandResult, error) {
	action := &commandAction{stop: &intent, completeIfIdle: completeIfIdle}
	res, err := k.executeTracked(ctx, runID, commandID, remote, delivery, action)
	if err == nil && action.target != nil {
		err = waitForRun(ctx, action.target)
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
	if prep, ok := cmd.GetCommand().(*agentdv1.CommandEnvelope_PrepareRuntime); ok {
		if commandID == "" {
			return nil, errors.New("command_id is required")
		}
		p := prep.PrepareRuntime
		resp := k.PrepareRuntimeSpec(ctx, &agentdv1.PrepareRuntimeRequest{
			RuntimeId: p.GetRuntimeId(), ContainerImage: p.GetContainerImage(),
			ContainerRuntime: p.GetContainerRuntime(), Count: p.GetCount(),
			TtlSeconds: p.GetTtlSeconds(), PullIfMissing: p.GetPullIfMissing(),
		})
		res := &agentdv1.CommandResult{
			CommandId: commandID, RunId: runID, Accepted: resp.GetAccepted(),
			ProcessedAt: timestamppb.Now(),
		}
		if !resp.GetAccepted() && resp.GetMessage() != "" {
			res.Failure = &agentdv1.FailureDetail{Code: agentdv1.FailureCode_FAILURE_CODE_POLICY_REJECTED, Message: resp.GetMessage()}
		}
		return res, nil
	}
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
	return k.executeTracked(ctx, runID, commandID, true, delivery, &commandAction{invoke: invoke})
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
	return k.executeTracked(ctx, runID, commandID, remote, nil, &commandAction{invoke: invoke})
}

func (k *Kernel) executeTracked(ctx context.Context, runID, commandID string, remote bool, delivery *CommandDelivery, action *commandAction) (*agentdv1.CommandResult, error) {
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
			if prev.GetQueueUpdateDigest() != action.queueDigest {
				return nil, ErrInvalidSessionRequest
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
	if res == nil && action.invoke == nil && action.stop == nil {
		res = &agentdv1.CommandResult{
			DeliveryStatus: agentdv1.DeliveryStatus_DELIVERY_STATUS_REJECTED_UNSUPPORTED,
			Failure: &agentdv1.FailureDetail{
				Code: agentdv1.FailureCode_FAILURE_CODE_UNSUPPORTED_OPTION, Message: "unsupported command",
			},
		}
	}
	var releaseGate func()
	release := func() {
		if releaseGate != nil {
			fn := releaseGate
			releaseGate = nil
			fn()
		}
	}
	defer release()
	if res == nil {
		var err error
		res, releaseGate, err = action.invokeActive(ctx, ar)
		if err != nil {
			return nil, scrubAgentOpenError(r, err)
		}
	}
	res = proto.CloneOf(res)
	res.CommandId, res.RunId = commandID, runID
	scrubHookMessage(r, res.ProtoReflect())
	res.QueueUpdateDigest = action.queueDigest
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
		} else if action.turnModel != nil {
			r.scrubTurnModel(action.turnModel)
			if action.tmStore == nil {
				return nil, errTurnModelStoreUnsupported
			}
			if err := action.tmStore.SaveCommandResultWithTurnModel(persistCtx, res, commandID, action.streamID, action.turnModel); err != nil {
				return nil, err
			}
		} else if err := k.store.SaveCommandResult(persistCtx, res, commandID); err != nil {
			return nil, err
		}
	}
	// Release the per-run command gate only after receipt persistence commits so
	// sequential commands (such as turn model switches) persist in execution order,
	// while avoiding holding the gate during event bus delivery.
	release()
	if k.bus != nil && ar != nil {
		k.bus.Publish(ctx, spi.Event{
			Kind: spi.EventCommandAcked, RunID: runID, SessionID: ar.sessionID,
			StreamID: ar.streamID, RuntimeID: ar.runtimeID,
		})
	}
	return res, nil
}

// Stop commands follow normal deduplication, authorization and receipt
// handling. Only an explicit cancellation can interrupt the current command.
type commandAction struct {
	queueDigest    string
	invoke         runCommand
	stop           *runStop
	completeIfIdle bool
	target         *activeRun
	streamID       string
	turnModel      *agentdv1.TurnModelOptions
	tmStore        spi.TurnModelCommandStore
}

func (action *commandAction) invokeActive(ctx context.Context, ar *activeRun) (*agentdv1.CommandResult, func(), error) {
	if ar == nil {
		res, err := inactiveCommand()
		return res, nil, err
	}
	var release func()
	if action.stop == nil || !action.stop.cancelled {
		select {
		case <-ctx.Done():
			return nil, nil, ctx.Err()
		case <-ar.stop:
			res, err := inactiveCommand()
			return res, nil, err
		case ar.commandGate <- struct{}{}:
			release = func() { <-ar.commandGate }
		}
	}
	if action.stop != nil {
		if action.completeIfIdle && ar.watchdog.hasActiveWork() {
			return nil, release, policyRejected("run is not idle")
		}
		ar.stopMu.Lock()
		defer ar.stopMu.Unlock()
		if err := ctx.Err(); err != nil {
			return nil, release, err
		}
		select {
		case <-ar.stop:
			res, err := inactiveCommand()
			return res, release, err
		default:
			if action.completeIfIdle && (ar.turn == turnOpening || ar.turn == turnGenerating || ar.pendingTurns > 0 || ar.delivering || len(ar.activeSubturns) > 0) {
				return nil, release, policyRejected("run is not idle")
			}
			ar.requestStopLocked(*action.stop)
			action.target = ar
			return &agentdv1.CommandResult{Accepted: true}, release, nil
		}
	}

	// A gate can become available at the same time as cancellation.
	if err := ctx.Err(); err != nil {
		return nil, release, err
	}
	commandCtx, done := ar.beginCommand(ctx)
	if done == nil {
		res, err := inactiveCommand()
		return res, release, err
	}
	defer done()
	res, err := action.invoke(commandCtx, ar)
	if err != nil {
		return nil, release, err
	}
	if res == nil {
		return nil, release, errors.New("runtime did not return a command receipt")
	}
	return res, release, nil
}

func inactiveCommand() (*agentdv1.CommandResult, error) {
	return &agentdv1.CommandResult{
		DeliveryStatus: agentdv1.DeliveryStatus_DELIVERY_STATUS_REJECTED_NO_ACTIVE_TURN,
		Failure: &agentdv1.FailureDetail{
			Code: agentdv1.FailureCode_FAILURE_CODE_INTERNAL, Message: "run is not currently active on this daemon",
		},
	}, nil
}
