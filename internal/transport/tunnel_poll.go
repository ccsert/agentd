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
	// Keep inventory connections on an explicit allowlist. Disabling claims
	// alone would still start command, lease and WAL workers.
	if t.cfg.HeartbeatOnly {
		if reg.syncBundle {
			group.Go(func() error { return t.runBundleSync(pollCtx, reg) })
		}
	} else {
		reg.claims = t.startClaimPool(pollCtx, reg)
		defer reg.claims.wg.Wait()
		stopSync := t.startSyncWorkers(group, pollCtx, reg, nil)
		defer stopSync()
		group.Go(func() error {
			return runPeriodic(pollCtx, syncInterval, func(ctx context.Context) error { return t.claimRuns(ctx, reg) })
		})
		group.Go(func() error { return t.pollCommands(pollCtx, reg) })
	}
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
		if acked, ackErr := t.store.IsTerminalAcked(ctx, runID); ackErr == nil && acked {
			t.leases.Delete(runID)
			unlock()
			continue
		}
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

const prepareCommandTimeout = 2 * time.Minute

func commandExecutionTimeout(cmd *agentdv1.CommandEnvelope) time.Duration {
	if cmd.GetPrepareRuntime() != nil {
		return prepareCommandTimeout
	}
	return rpcTimeout
}

func (t *TunnelClient) executeCommand(ctx context.Context, cmd *agentdv1.CommandEnvelope) (*agentdv1.CommandResult, error) {
	ctx, cancel := context.WithTimeout(ctx, commandExecutionTimeout(cmd))
	defer cancel()
	return t.kernel.ExecuteCommand(ctx, cmd)
}

// Fixed labels keep remote error text and credentials out of the local outbox.
func rpcFailure(err error, status int) string {
	if status >= 400 {
		return "HTTP " + strconv.Itoa(status) + " (" + connect.CodeOf(err).String() + ")"
	}
	return connect.CodeOf(err).String()
}
