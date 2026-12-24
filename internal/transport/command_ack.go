package transport

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"time"

	"agentd.dev/agentd/internal/core"
	"agentd.dev/agentd/internal/spi"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	"connectrpc.com/connect"
	"golang.org/x/sync/errgroup"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// A profile may be rebound to another machine or server between restarts.
// Don't replay an earlier server's receipts on the replacement connection.
func (t *TunnelClient) commandTarget(reg *registration) string {
	return fmt.Sprintf("%x", sha256.Sum256([]byte(t.cfg.ControlPlaneEndpoint+"\x00"+reg.machineID)))
}

var errReceiptBinding = errors.New("command belongs to another delivery binding")

// A repeated command is identified by its original, unredacted ID. The
// redacted result can only be returned to its original machine and Run.
func (t *TunnelClient) pollingReceipt(ctx context.Context, reg *registration, cmd *pb.CommandEnvelope) (*spi.CommandAck, error) {
	target, ack, found, err := t.store.GetCommandAck(ctx, spi.CommandReceiptKey(cmd.GetCommandId()))
	if err != nil || !found {
		return nil, err
	}
	if target != t.commandTarget(reg) || ack.Result.GetRunId() != cmd.GetRunId() {
		return nil, errReceiptBinding
	}
	return &ack, nil
}

// An accepted replacement claim can be ahead of the persisted Run while
// the new workspace and driver are opening. Inspect it without interrupting it.
func (t *TunnelClient) commandLease(ctx context.Context, reg *registration, cmd *pb.CommandEnvelope) (int64, error) {
	if cmd.GetRunId() == "" && cmd.GetPrepareRuntime() != nil {
		return 0, nil
	}
	if reg.claims != nil {
		if _, waiting, epoch := reg.claims.pendingCommandWithEpoch(cmd, false); waiting != nil {
			return epoch, nil
		}
	}
	run, err := t.store.GetRun(ctx, cmd.GetRunId())
	return run.LeaseEpoch, err
}

func (t *TunnelClient) rejectReceipt(cmd *pb.CommandEnvelope) *pb.CommandResult {
	return t.kernel.RedactedCommandResult(&pb.CommandResult{
		CommandId: cmd.GetCommandId(), RunId: cmd.GetRunId(), ProcessedAt: timestamppb.Now(),
		DeliveryStatus: pb.DeliveryStatus_DELIVERY_STATUS_FAILED,
		Failure:        &pb.FailureDetail{Code: pb.FailureCode_FAILURE_CODE_FENCING_REJECTED, Message: errReceiptBinding.Error()},
	})
}

// Provisional startup decisions and binding rejections are not new durable
// results. Never let their replies settle another command's pending delivery.
func (t *TunnelClient) sendTransientAck(ctx context.Context, reg *registration, res *pb.CommandResult, epoch int64) error {
	call, cancel := context.WithTimeout(ctx, rpcTimeout)
	defer cancel()
	_, err := reg.client.AckCommand(call, connect.NewRequest(&pb.AckCommandRequest{
		MachineId: reg.machineID, Result: res, LeaseEpoch: epoch,
	}))
	return err
}

func (t *TunnelClient) replayPolledCommand(ctx context.Context, reg *registration, cmd *pb.CommandEnvelope) (bool, error) {
	ack, err := t.pollingReceipt(ctx, reg, cmd)
	if errors.Is(err, errReceiptBinding) {
		// A collision must neither cross the binding nor interrupt delivery of
		// the next valid command for this Run if the peer rejects this notice.
		epoch, lookupErr := t.commandLease(ctx, reg, cmd)
		if lookupErr != nil && !errors.Is(lookupErr, spi.ErrRunNotFound) {
			return true, lookupErr
		}
		if err := t.sendTransientAck(ctx, reg, t.rejectReceipt(cmd), epoch); err != nil && ctx.Err() == nil && t.logger != nil {
			t.logger.Warn("command binding rejection not acknowledged", "code", connect.CodeOf(err).String())
		}
		return true, ctx.Err()
	}
	if err != nil || ack == nil {
		return false, err
	}
	return true, t.sendCommandAck(ctx, reg, t.commandTarget(reg), *ack)
}

func (t *TunnelClient) deliverPolledCommand(ctx context.Context, reg *registration, cmd *pb.CommandEnvelope) error {
	target := t.commandTarget(reg)
	ack := spi.CommandAck{Key: spi.CommandReceiptKey(cmd.GetCommandId())}
	if cmd.GetRunId() != "" {
		run, err := t.store.GetRun(ctx, cmd.GetRunId())
		if err != nil && !errors.Is(err, spi.ErrRunNotFound) {
			return err
		}
		ack.LeaseEpoch = run.LeaseEpoch
	}
	timeout := commandExecutionTimeout(cmd)
	call, cancel := context.WithTimeout(ctx, timeout)
	result, err := t.kernel.ExecuteCommandWithDelivery(call, cmd, &core.CommandDelivery{
		Target: target, LeaseEpoch: ack.LeaseEpoch, RetryAfter: timeout + time.Second,
	})
	cancel()
	if err != nil {
		// Per-Run batching serializes ordinary retries. If two different Runs
		// raced on the same ID, the kernel's command lock picked a winner.
		if ctx.Err() == nil {
			if replayed, replayErr := t.replayPolledCommand(ctx, reg, cmd); replayed || replayErr != nil {
				return replayErr
			}
		}
		return err
	}
	ack.Result = result
	return t.sendCommandAck(ctx, reg, target, ack)
}

// The RPC is independent of event uploads. A slow peer may wait for the
// terminal WAL before acknowledging a command that ended the final turn.
func (t *TunnelClient) sendCommandAck(ctx context.Context, reg *registration, target string, ack spi.CommandAck) error {
	call, cancel := context.WithTimeout(ctx, rpcTimeout)
	resp, err := reg.client.AckCommand(call, connect.NewRequest(&pb.AckCommandRequest{MachineId: reg.machineID, Result: ack.Result, LeaseEpoch: ack.LeaseEpoch}))
	cancel()

	persist, done := context.WithTimeout(context.WithoutCancel(ctx), rpcTimeout)
	defer done()
	if err == nil && (resp.Msg.GetAccepted() || resp.Msg.GetDuplicate() || resp.Msg.GetFenced()) {
		return t.store.RemoveCommandAck(persist, target, ack.Key, ack.LeaseEpoch)
	}
	if err != nil && (permanentRejection(err, 0) || connect.CodeOf(err) == connect.CodeInvalidArgument) {
		return t.store.RemoveCommandAck(persist, target, ack.Key, ack.LeaseEpoch)
	}
	delay := tunnelBackoff(250*time.Millisecond, 30*time.Second)
	for range min(ack.Failures, 8) {
		delay.NextBackOff()
	}
	persistErr := t.store.RetryCommandAck(persist, target, ack.Key, ack.LeaseEpoch, time.Now().Add(delay.NextBackOff()))
	return errors.Join(err, persistErr)
}

// Reconnects may choose either transport. Polling receipts remain unary on
// both and are discoverable even if there are no active runs left.
func (t *TunnelClient) resumeCommandAcks(ctx context.Context, reg *registration) error {
	target := t.commandTarget(reg)
	return runPeriodic(ctx, time.Second, func(ctx context.Context) error {
		acks, err := t.store.ListCommandAcks(ctx, target, time.Now(), 32)
		if err != nil {
			if ctx.Err() == nil {
				t.logger.Warn("could not load pending command receipts")
			}
			return ctx.Err()
		}
		var group errgroup.Group
		group.SetLimit(pollCommandConcurrency)
		for _, ack := range acks {
			if ctx.Err() != nil {
				break
			}
			group.Go(func() error { return t.sendCommandAck(ctx, reg, target, ack) })
		}
		// A transient delivery failure has already been scheduled with
		// backoff. Keep healthy event uploads and command polling alive.
		if err := group.Wait(); err != nil && ctx.Err() == nil {
			t.logger.Warn("command receipt retry deferred", "code", connect.CodeOf(err).String())
		}
		return ctx.Err()
	})
}
