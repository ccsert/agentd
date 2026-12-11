package transport

import (
	"context"
	"errors"
	"strconv"
	"time"

	"agentd.dev/agentd/internal/config"
	agentdv1 "agentd.dev/agentd/sdk/go/agentd/v1"
	"connectrpc.com/connect"
	"github.com/google/uuid"
	"golang.org/x/sync/errgroup"
)

func (t *TunnelClient) servePolling(ctx context.Context, reg *registration, until time.Time) error {
	defer t.setConnected(ctx, false)
	if !until.IsZero() {
		var cancel context.CancelFunc
		ctx, cancel = context.WithDeadline(ctx, until)
		defer cancel()
	}
	group, pollCtx := errgroup.WithContext(ctx)
	reg.claims = t.startClaimPool(pollCtx, reg)
	defer reg.claims.wg.Wait()
	stopSync := t.startSyncWorkers(group, pollCtx, reg, nil)
	defer stopSync()
	group.Go(func() error {
		return runPeriodic(pollCtx, reg.heartbeat, func(ctx context.Context) error {
			hb, err := t.heartbeat(ctx, reg)
			if err != nil {
				return err
			}
			ctx, cancel := context.WithTimeout(ctx, rpcTimeout)
			defer cancel()
			resp, err := reg.client.Heartbeat(ctx, connect.NewRequest(hb))
			if err != nil {
				return err
			}
			if err := t.applyHeartbeat(reg, resp.Msg); err != nil {
				return err
			}
			t.setConnected(ctx, true)
			return nil
		})
	})
	group.Go(func() error {
		return runPeriodic(pollCtx, syncInterval, func(ctx context.Context) error { return t.claimRuns(ctx, reg) })
	})
	group.Go(func() error {
		return runPeriodic(pollCtx, syncInterval, func(ctx context.Context) error { return t.pollCommands(ctx, reg) })
	})
	err := group.Wait()
	if !until.IsZero() && errors.Is(ctx.Err(), context.DeadlineExceeded) {
		return nil
	}
	return err
}

func (t *TunnelClient) claimRuns(ctx context.Context, reg *registration) error {
	if reg.draining.Load() {
		return nil
	}
	remoteLimit := t.cfg.EffectiveMaxRemoteConcurrentRuns()
	held, active, remote, err := t.runOccupancy(ctx, reg.claims, remoteLimit)
	if err != nil {
		return err
	}
	available := 0
	if t.cfg.EffectiveRemoteDispatchMode() != config.RemoteDispatchModeDisabled {
		available = max(0, min(t.cfg.MaxConcurrentRuns-active, remoteLimit-remote))
	}
	req := &agentdv1.ClaimRunsRequest{
		MachineId: reg.machineID, ClaimRequestId: uuid.NewString(), MaxClaims: int32(available), HeldRunIds: held,
	}
	if available > 0 {
		req.WaitSeconds = 5
	}
	rpcCtx, cancel := context.WithTimeout(ctx, rpcTimeout)
	resp, err := reg.client.ClaimRuns(rpcCtx, connect.NewRequest(req))
	cancel()
	if err != nil {
		return err
	}
	for _, runID := range resp.Msg.GetReleaseRunIds() {
		reg.claims.release(runID)
	}
	for _, runID := range resp.Msg.GetReleaseRunIds() {
		unlock := t.lockRun(runID, true)
		err := t.fenceRun(ctx, runID)
		unlock()
		if err != nil {
			return err
		}
	}
	runs := resp.Msg.GetRuns()
	for _, claimed := range runs[:min(available, len(runs))] {
		if err := t.enqueueClaim(ctx, reg, reg.claims, claimed); err != nil {
			return err
		}
	}
	return nil
}

func (t *TunnelClient) executeCommand(ctx context.Context, cmd *agentdv1.CommandEnvelope) (*agentdv1.CommandResult, error) {
	ctx, cancel := context.WithTimeout(ctx, rpcTimeout)
	defer cancel()
	return t.kernel.ExecuteCommand(ctx, cmd)
}

func (t *TunnelClient) pollCommands(ctx context.Context, reg *registration) error {
	ids, err := t.commandRunIDs(ctx, reg.claims)
	if err != nil || len(ids) == 0 {
		return err
	}
	rpcCtx, cancel := context.WithTimeout(ctx, rpcTimeout)
	resp, err := reg.client.PollCommands(rpcCtx, connect.NewRequest(&agentdv1.PollCommandsRequest{
		MachineId: reg.machineID, ActiveRunIds: ids, WaitSeconds: 5,
	}))
	cancel()
	if err != nil {
		return err
	}
	commands := resp.Msg.GetCommands()
	type pendingCommand struct {
		result   *agentdv1.CommandResult
		starting bool
	}
	pending := make([]pendingCommand, len(commands))
	for i, cmd := range commands {
		result, wait := reg.claims.pendingCommand(cmd, true)
		pending[i] = pendingCommand{result: result, starting: wait != nil}
	}
	for i, cmd := range commands {
		result := pending[i].result
		if pending[i].starting {
			// Unacknowledged commands can be delivered on the next poll.
			continue
		}
		if result == nil {
			result, err = t.executeCommand(ctx, cmd)
			if err != nil {
				return err
			}
		}
		rpcCtx, cancel := context.WithTimeout(ctx, rpcTimeout)
		_, err = reg.client.AckCommand(rpcCtx, connect.NewRequest(&agentdv1.AckCommandRequest{
			MachineId: reg.machineID, Result: result,
		}))
		cancel()
		if err != nil {
			return err
		}
	}
	return nil
}

// Fixed labels keep remote error text and credentials out of the local outbox.
func rpcFailure(err error, status int) string {
	if status >= 400 {
		return "HTTP " + strconv.Itoa(status) + " (" + connect.CodeOf(err).String() + ")"
	}
	return connect.CodeOf(err).String()
}
