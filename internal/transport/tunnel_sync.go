package transport

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"sync/atomic"
	"time"

	"agentd.dev/agentd/internal/spi"
	agentdv1 "agentd.dev/agentd/sdk/go/agentd/v1"
	"connectrpc.com/connect"
	"golang.org/x/sync/errgroup"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func (t *TunnelClient) startSyncWorkers(group *errgroup.Group, ctx context.Context, reg *registration, ready <-chan struct{}) {
	start := func(interval time.Duration, refresh <-chan struct{}, operation func(context.Context, *registration) error) {
		group.Go(func() error {
			if ready != nil {
				select {
				case <-ready:
				case <-ctx.Done():
					return ctx.Err()
				}
			}
			retry := tunnelBackoff(interval, max(interval, 2*time.Second))
			for ctx.Err() == nil {
				delay := interval
				err := operation(ctx, reg)
				if errors.Is(err, errHybridRPCUnsupported) {
					return nil
				}
				if err != nil && ctx.Err() == nil {
					t.logger.Warn("control-plane sync deferred", "err", err)
					delay = retry.NextBackOff()
				} else {
					retry.Reset()
				}
				if err := waitFor(ctx, delay, refresh); err != nil {
					return err
				}
			}
			return ctx.Err()
		})
	}
	start(syncInterval, nil, t.uploadWAL)
	start(syncInterval, nil, t.flushTerminals)
	start(min(reg.leaseTTL/3, 5*time.Second), nil, t.renewLeases)
	start(30*time.Second, reg.capRefresh, t.syncCapabilities)
	start(syncInterval, nil, t.syncLocalRuns)
	start(syncInterval, nil, t.uploadLocalWAL)
}

func (t *TunnelClient) uploadWAL(ctx context.Context, reg *registration) error {
	streams, err := t.store.ListUnackedEventStreams(ctx, 64)
	if err != nil {
		return err
	}
	var batchErr error
	for _, stream := range streams {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if err := t.uploadStream(ctx, reg, stream); err != nil {
			batchErr = errors.Join(batchErr, fmt.Errorf("push stream %s: %w", stream.StreamID, err))
		}
	}
	return batchErr
}

func (t *TunnelClient) uploadStream(ctx context.Context, reg *registration, stream spi.UnackedStream) error {
	lock := t.runLock(stream.RunID)
	lock.Lock()
	defer lock.Unlock()
	run, err := t.store.GetRun(ctx, stream.RunID)
	if err != nil || run.LeaseEpoch != stream.LeaseEpoch {
		return err
	}
	latest, acked, err := t.store.GetStreamCursor(ctx, stream.StreamID)
	if err != nil || latest <= acked {
		return err
	}
	records, err := t.store.ListRecordsAfter(ctx, stream.StreamID, acked, 100)
	if err != nil || len(records) == 0 {
		return err
	}
	var rpcCtx context.Context
	var cancel context.CancelFunc
	if run.CompletedAt == nil {
		rpcCtx, cancel = t.leaseRPCContext(ctx, stream.RunID, rpcTimeout)
	} else {
		rpcCtx, cancel = context.WithTimeout(ctx, rpcTimeout)
	}
	resp, err := reg.client.PushEvents(rpcCtx, connect.NewRequest(&agentdv1.PushEventsRequest{
		MachineId: reg.machineID, RunId: stream.RunID, LeaseEpoch: stream.LeaseEpoch,
		StreamId: stream.StreamID, Records: records,
	}))
	cancel()
	if err != nil {
		// Move this stream behind other streams without acknowledging any data.
		return errors.Join(errors.New(rpcFailure(err, 0)), t.store.AdvanceAckedSeq(ctx, stream.StreamID, acked))
	}
	if resp.Msg.GetFenced() {
		return t.fenceRun(ctx, stream.RunID, stream.LeaseEpoch)
	}
	if resp.Msg.GetAckedSeq() > records[len(records)-1].GetSeq() {
		return errors.New("acknowledgment exceeds the last sequence sent")
	}
	return t.store.AdvanceAckedSeq(ctx, stream.StreamID, resp.Msg.GetAckedSeq())
}

func (t *TunnelClient) flushTerminals(ctx context.Context, reg *registration) error {
	attempts, err := t.store.ListReadyTerminalAttempts(ctx, 32)
	if err != nil {
		return err
	}
	var batchErr error
	for _, attempt := range attempts {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if err := t.completeRun(ctx, reg, attempt); err != nil {
			batchErr = errors.Join(batchErr, fmt.Errorf("complete run %s: %w", attempt.Request.GetRunId(), err))
		}
	}
	return batchErr
}

func (t *TunnelClient) completeRun(ctx context.Context, reg *registration, attempt spi.TerminalAttempt) error {
	req := attempt.Request
	runID := req.GetRunId()
	lock := t.runLock(runID)
	lock.Lock()
	defer lock.Unlock()
	run, err := t.store.GetRun(ctx, runID)
	if err != nil && !errors.Is(err, spi.ErrRunNotFound) {
		return err
	}
	if err == nil {
		if run.LeaseEpoch != req.GetLeaseEpoch() {
			return nil
		}
		if run.State == agentdv1.RunState_RUN_STATE_FAILED {
			current, err := t.kernel.GetRun(ctx, runID)
			if err != nil || current.GetFailure().GetCode() == agentdv1.FailureCode_FAILURE_CODE_FENCING_REJECTED {
				return err
			}
		}
	}
	req.MachineId = reg.machineID

	var status atomic.Int32
	rpcCtx, cancel := context.WithTimeout(context.WithValue(ctx, statusKey{}, &status), rpcTimeout)
	resp, err := reg.client.CompleteRun(rpcCtx, connect.NewRequest(req))
	cancel()
	// Persist the response even when the worker is disconnected concurrently.
	persistCtx, stop := context.WithTimeout(context.WithoutCancel(ctx), rpcTimeout)
	defer stop()

	if err != nil {
		if ctx.Err() != nil && status.Load() == 0 {
			return ctx.Err()
		}
		code := int(status.Load())
		permanent := permanentRejection(err, code)
		if permanent {
			return t.store.RecordTerminalFailure(persistCtx, runID, rpcFailure(err, code), true, 0)
		}
		return t.retryTerminal(persistCtx, attempt, rpcFailure(err, code))
	}
	if resp.Msg.GetFenced() {
		recordErr := t.store.RecordTerminalFailure(persistCtx, runID, "control plane fenced completion", true, 0)
		return errors.Join(recordErr, t.fenceRun(persistCtx, runID, req.GetLeaseEpoch()))
	}
	if resp.Msg.GetAccepted() {
		return t.store.MarkTerminalAcked(persistCtx, runID)
	}
	return t.retryTerminal(persistCtx, attempt, "control plane did not accept completion")
}

func (t *TunnelClient) retryTerminal(ctx context.Context, attempt spi.TerminalAttempt, reason string) error {
	retry := tunnelBackoff(250*time.Millisecond, 30*time.Second)
	for range min(attempt.Failures, 8) {
		retry.NextBackOff()
	}
	return t.store.RecordTerminalFailure(ctx, attempt.Request.GetRunId(), reason, false, retry.NextBackOff())
}

func permanentRejection(err error, status int) bool {
	if status == http.StatusConflict || status == http.StatusGone {
		return true
	}
	switch connect.CodeOf(err) {
	case connect.CodeAlreadyExists, connect.CodeFailedPrecondition, connect.CodeAborted, connect.CodeNotFound:
		return true
	default:
		return false
	}
}

func (t *TunnelClient) renewLeases(ctx context.Context, reg *registration) error {
	runs, err := t.store.ListLeasedRuns(ctx, 256)
	if err != nil {
		return err
	}
	var renewErr error
	for _, run := range runs {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if err := t.renewLease(ctx, reg, run); err != nil {
			renewErr = errors.Join(renewErr, fmt.Errorf("renew lease for %s: %w", run.RunID, err))
		}
	}
	return renewErr
}

func (t *TunnelClient) renewLease(ctx context.Context, reg *registration, lease spi.LeasedRun) error {
	lock := t.runLock(lease.RunID)
	lock.Lock()
	defer lock.Unlock()
	run, err := t.store.GetRun(ctx, lease.RunID)
	if err != nil || run.CompletedAt != nil || run.LeaseEpoch != lease.LeaseEpoch {
		return err
	}
	rpcCtx, cancel := t.leaseRPCContext(ctx, lease.RunID, min(rpcTimeout, reg.leaseTTL/3))
	resp, err := reg.client.RenewLease(rpcCtx, connect.NewRequest(&agentdv1.RenewLeaseRequest{
		MachineId: reg.machineID, RunId: lease.RunID, LeaseEpoch: lease.LeaseEpoch,
	}))
	cancel()
	if err != nil {
		if permanentRejection(err, 0) {
			return t.fenceRun(ctx, lease.RunID, lease.LeaseEpoch)
		}
		return errors.New(rpcFailure(err, 0))
	}
	if resp.Msg.GetFenced() {
		return t.fenceRun(ctx, lease.RunID, lease.LeaseEpoch)
	}
	renewed := resp.Msg.GetLease()
	if renewed.GetLeaseEpoch() < lease.LeaseEpoch || (renewed.GetRunId() != "" && renewed.GetRunId() != lease.RunID) {
		return errors.New("invalid lease renewal response")
	}
	persistCtx, stop := context.WithTimeout(context.WithoutCancel(ctx), rpcTimeout)
	defer stop()
	if err := t.kernel.UpdateLeaseEpoch(persistCtx, lease.RunID, lease.LeaseEpoch, renewed.GetLeaseEpoch()); err != nil {
		return err
	}
	t.rememberLease(lease.RunID, renewed.GetLeaseEpoch(), renewed.GetExpiresAt(), reg.leaseTTL)
	return nil
}

func (t *TunnelClient) rememberLease(runID string, epoch int64, expires *timestamppb.Timestamp, ttl time.Duration) {
	if expires == nil {
		expires = timestamppb.New(time.Now().Add(ttl))
	}
	t.leases.Store(runID, &agentdv1.LeaseRef{RunId: runID, LeaseEpoch: epoch, ExpiresAt: expires})
}

func (t *TunnelClient) leaseRPCContext(ctx context.Context, runID string, timeout time.Duration) (context.Context, context.CancelFunc) {
	deadline := time.Now().Add(timeout)
	if current, ok := t.leases.Load(runID); ok {
		expires := current.(*agentdv1.LeaseRef).GetExpiresAt().AsTime()
		if expires.Before(deadline) {
			deadline = expires
		}
	}
	return context.WithDeadline(ctx, deadline)
}

func (t *TunnelClient) expireLeases(ctx context.Context) error {
	t.leases.Range(func(key, value any) bool {
		runID, lease := key.(string), value.(*agentdv1.LeaseRef)
		if time.Now().Before(lease.GetExpiresAt().AsTime()) {
			return ctx.Err() == nil
		}
		lock := t.runLock(runID)
		// Retry on the next tick if a lease RPC for this run is still in flight.
		if !lock.TryLock() {
			return ctx.Err() == nil
		}
		defer lock.Unlock()
		if current, ok := t.leases.Load(runID); !ok || current != lease {
			return ctx.Err() == nil
		}
		run, err := t.store.GetRun(ctx, runID)
		if err == nil {
			if run.CompletedAt != nil || run.LeaseEpoch != lease.GetLeaseEpoch() {
				t.leases.Delete(runID)
			} else if err := t.fenceRun(ctx, runID, lease.GetLeaseEpoch()); err != nil {
				t.logger.Warn("could not retire expired lease", "run_id", runID, "err", err)
			}
		}
		return ctx.Err() == nil
	})
	return ctx.Err()
}

func (t *TunnelClient) fenceRun(ctx context.Context, runID string, epoch ...int64) error {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), rpcTimeout)
	defer cancel()
	if err := t.kernel.FenceRun(ctx, runID, epoch...); err != nil {
		return err
	}
	if current, ok := t.leases.Load(runID); ok && (len(epoch) == 0 || current.(*agentdv1.LeaseRef).GetLeaseEpoch() == epoch[0]) {
		t.leases.Delete(runID)
	}
	return nil
}
