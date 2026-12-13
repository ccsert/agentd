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
)

// A profile may be rebound to another machine or server between restarts.
// Don't replay an earlier server's receipts on the replacement connection.
func (t *TunnelClient) commandTarget(reg *registration) string {
	return fmt.Sprintf("%x", sha256.Sum256([]byte(t.cfg.ControlPlaneEndpoint+"\x00"+reg.machineID)))
}

func (t *TunnelClient) deliverPolledCommand(ctx context.Context, reg *registration, cmd *pb.CommandEnvelope) error {
	target := t.commandTarget(reg)
	ack := spi.CommandAck{Key: spi.CommandReceiptKey(cmd.GetCommandId())}
	run, err := t.store.GetRun(ctx, cmd.GetRunId())
	if err != nil && !errors.Is(err, spi.ErrRunNotFound) {
		return err
	}
	ack.LeaseEpoch = run.LeaseEpoch
	call, cancel := context.WithTimeout(ctx, rpcTimeout)
	result, err := t.kernel.ExecuteCommandWithDelivery(call, cmd, &core.CommandDelivery{
		Target: target, LeaseEpoch: ack.LeaseEpoch, RetryAfter: rpcTimeout + time.Second,
	})
	cancel()
	if err != nil {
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
