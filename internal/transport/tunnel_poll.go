package transport

import (
	"context"
	"errors"
	"strconv"
	"time"

	agentdv1 "agentd.dev/agentd/sdk/go/agentd/v1"
	"connectrpc.com/connect"
	"github.com/google/uuid"
	"golang.org/x/sync/errgroup"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func (t *TunnelClient) servePolling(ctx context.Context, reg *registration, until time.Time) error {
	if !until.IsZero() {
		var cancel context.CancelFunc
		ctx, cancel = context.WithDeadline(ctx, until)
		defer cancel()
	}
	group, pollCtx := errgroup.WithContext(ctx)
	t.startSyncWorkers(group, pollCtx, reg, nil)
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
			return applyHeartbeat(reg, resp.Msg)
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
	held, err := t.kernel.HeldRunIDs(ctx)
	if err != nil {
		return err
	}
	available := max(0, t.cfg.MaxConcurrentRuns-t.kernel.ActiveRunCount())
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
		lock := t.runLock(runID)
		lock.Lock()
		err := t.fenceRun(ctx, runID)
		lock.Unlock()
		if err != nil {
			return err
		}
	}
	for _, claimed := range resp.Msg.GetRuns() {
		if !reg.draining.Load() {
			t.startClaim(ctx, reg, claimed)
		}
	}
	return nil
}

func (t *TunnelClient) startClaim(ctx context.Context, reg *registration, claimed *agentdv1.ClaimedRun) {
	spec, lease := claimed.GetSpec(), claimed.GetLease()
	runID := spec.GetRunId()
	if runID == "" || lease.GetLeaseEpoch() <= 0 || (lease.GetRunId() != "" && lease.GetRunId() != runID) {
		t.logger.Warn("control plane returned an invalid assignment", "run_id", runID)
		return
	}
	lock := t.runLock(runID)
	lock.Lock()
	defer lock.Unlock()
	expires := time.Now().Add(reg.leaseTTL)
	if lease.GetExpiresAt() != nil {
		expires = lease.GetExpiresAt().AsTime()
	}
	if !expires.After(time.Now()) {
		t.logger.Warn("control plane assigned an expired lease", "run_id", runID, "epoch", lease.GetLeaseEpoch())
		return
	}
	startCtx, cancel := context.WithDeadline(ctx, expires)
	defer cancel()
	started, err := t.kernel.StartRun(startCtx, spec, lease.GetLeaseEpoch())
	if err != nil {
		t.logger.Warn("could not start assigned run", "run_id", runID, "epoch", lease.GetLeaseEpoch())
		return
	}
	if started.GetState() == agentdv1.RunState_RUN_STATE_RUNNING {
		t.rememberLease(runID, lease.GetLeaseEpoch(), timestamppb.New(expires), reg.leaseTTL)
	}
}

func (t *TunnelClient) executeCommand(ctx context.Context, cmd *agentdv1.CommandEnvelope) (*agentdv1.CommandResult, error) {
	ctx, cancel := context.WithTimeout(ctx, rpcTimeout)
	defer cancel()
	return t.kernel.ExecuteCommand(ctx, cmd)
}

func (t *TunnelClient) pollCommands(ctx context.Context, reg *registration) error {
	ids, err := t.kernel.HeldRunIDs(ctx)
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
	for _, cmd := range resp.Msg.GetCommands() {
		result, err := t.executeCommand(ctx, cmd)
		if err != nil {
			return err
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
