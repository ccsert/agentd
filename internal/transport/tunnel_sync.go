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
	"google.golang.org/protobuf/types/known/timestamppb"
)

func (t *TunnelClient) uploadWAL(ctx context.Context, reg *registration, interval time.Duration, wake *syncWakeups) error {
	return t.runSyncUploads(ctx, interval, wake.wal, wake.terminal, func(ctx context.Context, limit int64) ([]syncUploadJob, error) {
		streams, err := t.store.ListUnackedEventStreams(ctx, limit)
		if err != nil {
			return nil, err
		}
		jobs := make([]syncUploadJob, 0, len(streams))
		for _, stream := range streams {
			jobs = append(jobs, syncUploadJob{runID: stream.RunID, retryKey: stream.StreamID, withRunLock: true, upload: func(ctx context.Context) (bool, error) {
				return t.uploadStreamLocked(ctx, reg, stream)
			}})
		}
		return jobs, nil
	})
}

func (t *TunnelClient) uploadStreamLocked(ctx context.Context, reg *registration, stream spi.UnackedStream) (bool, error) {
	run, err := t.store.GetRun(ctx, stream.RunID)
	if err != nil || run.LeaseEpoch != stream.LeaseEpoch {
		return false, err
	}
	latest, acked, err := t.store.GetStreamCursor(ctx, stream.StreamID)
	if err != nil || latest <= acked {
		return false, err
	}
	records, err := t.store.ListRecordsAfter(ctx, stream.StreamID, acked, walRecordLimit)
	if err != nil || len(records) == 0 {
		return false, err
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
		return false, errors.Join(errors.New(rpcFailure(err, 0)), t.store.AdvanceAckedSeq(ctx, stream.StreamID, acked))
	}
	if resp.Msg.GetFenced() {
		err := t.fenceRun(ctx, stream.RunID, stream.LeaseEpoch)
		return err == nil, err
	}
	next := resp.Msg.GetAckedSeq()
	if next > records[len(records)-1].GetSeq() {
		return false, errors.Join(errors.New("acknowledgment exceeds the last sequence sent"),
			t.store.AdvanceAckedSeq(ctx, stream.StreamID, acked))
	}
	err = t.store.AdvanceAckedSeq(ctx, stream.StreamID, next)
	return next > acked && err == nil, err
}

func (t *TunnelClient) runTerminals(ctx context.Context, reg *registration, interval time.Duration, wake chan struct{}) error {
	defer t.runLocks.detach(wake)
	return t.runSyncBatches(ctx, interval, syncInterval, wake, func(ctx context.Context) (syncBatch, error) {
		return t.flushTerminals(ctx, reg, wake)
	})
}

func (t *TunnelClient) flushTerminals(ctx context.Context, reg *registration, wake chan<- struct{}) (syncBatch, error) {
	// terminal_outbox has one row per run. Look past a full prefix of busy
	// runs, while keeping the number of RPCs in a single batch bounded.
	const batchSize = 32
	attempts, err := t.store.ListReadyTerminalAttempts(ctx, int64(batchSize+t.runLocks.count()))
	if err != nil {
		return syncBatch{}, err
	}
	var batch syncBatch
	var batchErr error
	remaining := batchSize
	for _, attempt := range attempts {
		if ctx.Err() != nil {
			return batch, ctx.Err()
		}
		runID := attempt.Request.GetRunId()
		unlock := t.acquireRunLock(ctx, runID, false, wake)
		if unlock == nil {
			continue
		}
		result, err := t.completeRunLocked(ctx, reg, attempt)
		unlock()
		batch.progress = batch.progress || result.progress
		batch.retryAt = earlierRetry(batch.retryAt, result.retryAt)
		if err != nil {
			batchErr = errors.Join(batchErr, fmt.Errorf("complete run %s: %w", runID, err))
		}
		remaining--
		if remaining == 0 {
			break
		}
	}
	return batch, batchErr
}

func (t *TunnelClient) completeRunLocked(ctx context.Context, reg *registration, attempt spi.TerminalAttempt) (syncBatch, error) {
	req := attempt.Request
	runID := req.GetRunId()
	run, err := t.store.GetRun(ctx, runID)
	if err != nil && !errors.Is(err, spi.ErrRunNotFound) {
		return syncBatch{}, err
	}
	if err == nil {
		if run.LeaseEpoch != req.GetLeaseEpoch() {
			return syncBatch{}, nil
		}
		if run.State == agentdv1.RunState_RUN_STATE_FAILED {
			current, err := t.kernel.GetRun(ctx, runID)
			if err != nil || current.GetFailure().GetCode() == agentdv1.FailureCode_FAILURE_CODE_FENCING_REJECTED {
				return syncBatch{}, err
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
			return syncBatch{}, ctx.Err()
		}
		code := int(status.Load())
		permanent := permanentRejection(err, code)
		if permanent {
			err := t.store.RecordTerminalFailure(persistCtx, runID, rpcFailure(err, code), true, 0)
			return syncBatch{progress: err == nil}, err
		}
		return t.retryTerminal(persistCtx, attempt, rpcFailure(err, code))
	}
	if resp.Msg.GetFenced() {
		recordErr := t.store.RecordTerminalFailure(persistCtx, runID, "control plane fenced completion", true, 0)
		return syncBatch{progress: recordErr == nil}, errors.Join(recordErr, t.fenceRun(persistCtx, runID, req.GetLeaseEpoch()))
	}
	if resp.Msg.GetAccepted() {
		err := t.store.MarkTerminalAcked(persistCtx, runID)
		return syncBatch{progress: err == nil}, err
	}
	return t.retryTerminal(persistCtx, attempt, "control plane did not accept completion")
}

func (t *TunnelClient) retryTerminal(ctx context.Context, attempt spi.TerminalAttempt, reason string) (syncBatch, error) {
	retry := tunnelBackoff(250*time.Millisecond, 30*time.Second)
	for range min(attempt.Failures, 8) {
		retry.NextBackOff()
	}
	delay := retry.NextBackOff()
	err := t.store.RecordTerminalFailure(ctx, attempt.Request.GetRunId(), reason, false, delay)
	return syncBatch{progress: err == nil, retryAt: time.Now().Add(delay)}, err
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

func (t *TunnelClient) renewLeaseLocked(ctx context.Context, reg *registration, lease spi.LeasedRun) error {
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
		// Retry on the next tick if a lease RPC for this run is still in flight.
		unlock := t.lockRun(runID, false)
		if unlock == nil {
			return ctx.Err() == nil
		}
		defer unlock()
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
