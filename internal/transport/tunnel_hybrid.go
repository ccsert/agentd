package transport

import (
	"context"
	"errors"
	"fmt"
	"time"

	"agentd.dev/agentd/internal/spi"
	agentdv1 "agentd.dev/agentd/sdk/go/agentd/v1"
	"connectrpc.com/connect"
)

var errHybridRPCUnsupported = errors.New("control plane does not support hybrid RPC")

// WithEventBus configures connection notifications and sync wakeups before RunLoop.
func (t *TunnelClient) WithEventBus(bus spi.EventBus) *TunnelClient {
	t.bus = bus
	t.syncEvents = &tunnelSyncEvents{}
	return t
}

func (t *TunnelClient) setConnected(ctx context.Context, connected bool) {
	if t.connected.Swap(connected) != connected && t.bus != nil {
		t.bus.Publish(context.WithoutCancel(ctx), spi.Event{
			Kind: spi.EventControlPlaneStateChanged, ConnectedToControlPlane: connected,
		})
	}
}

func (t *TunnelClient) syncCapabilities(ctx context.Context, reg *registration) error {
	rpcCtx, cancel := context.WithTimeout(ctx, rpcTimeout)
	defer cancel()
	resp, err := reg.client.SyncCapabilityBundle(rpcCtx, connect.NewRequest(&agentdv1.SyncCapabilityBundleRequest{
		MachineId: reg.machineID, CurrentVersion: t.kernel.CapabilityBundleVersion(),
	}))
	if err != nil {
		return hybridRPCFailure(err)
	}
	if resp.Msg.GetChanged() && resp.Msg.GetBundle() != nil {
		return t.kernel.ApplyCapabilityBundle(ctx, resp.Msg.GetBundle())
	}
	return nil
}

func (t *TunnelClient) syncLocalRuns(ctx context.Context, reg *registration) (syncBatch, error) {
	items, err := t.store.ListPendingLocalRunSyncs(ctx, 32)
	if err != nil {
		return syncBatch{}, err
	}
	var batch syncBatch
	var batchErr error
	for _, item := range items {
		if ctx.Err() != nil {
			return batch, ctx.Err()
		}
		switch item.Run.GetLocalSyncMode() {
		case agentdv1.LocalSyncMode_LOCAL_SYNC_MODE_METADATA_USAGE, agentdv1.LocalSyncMode_LOCAL_SYNC_MODE_FULL_REDACTED:
		default:
			continue
		}
		run := item.Run
		if summary, summaryErr := t.kernel.GetRunSummary(ctx, run.GetRunId()); summaryErr == nil && summary != nil {
			// Populate terminal usage and failure from WAL while keeping item.SyncRevision
			// as the acknowledgement watermark so concurrent updates are never skipped.
			run.Usage = summary.GetUsage()
			run.Failure = summary.GetFailure()
		}
		rpcCtx, cancel := context.WithTimeout(ctx, rpcTimeout)
		resp, err := reg.client.SyncLocalRun(rpcCtx, connect.NewRequest(&agentdv1.SyncLocalRunRequest{
			MachineId: reg.machineID, Run: run, FinalSummary: item.FinalSummary,
		}))
		cancel()
		if err != nil {
			err = hybridRPCFailure(err)
			if errors.Is(err, errHybridRPCUnsupported) {
				return batch, err
			}
		} else if resp.Msg.GetAccepted() {
			err = t.store.MarkLocalRunSyncAcked(ctx, item.Run.GetRunId(), item.SyncRevision)
			batch.progress = batch.progress || err == nil
		} else {
			batch.retryAt = earlierRetry(batch.retryAt, time.Now().Add(syncInterval))
		}
		if err != nil {
			batchErr = errors.Join(batchErr, fmt.Errorf("sync local run %s: %w", item.Run.GetRunId(), err))
		}
	}
	return batch, batchErr
}

func (t *TunnelClient) uploadLocalWAL(ctx context.Context, reg *registration, interval time.Duration, wake <-chan struct{}) error {
	return t.runWALUploads(ctx, interval, wake, nil, func(ctx context.Context) ([]walJob, error) {
		return t.localWALJobs(ctx, reg)
	})
}

func (t *TunnelClient) localWALJobs(ctx context.Context, reg *registration) ([]walJob, error) {
	streams, err := t.store.ListUnackedLocalEventStreams(ctx, walScanLimit)
	if err != nil {
		return nil, err
	}
	jobs := make([]walJob, 0, len(streams))
	for _, stream := range streams {
		jobs = append(jobs, walJob{runID: stream.RunID, streamID: stream.StreamID, upload: func(ctx context.Context) (bool, error) {
			return t.uploadLocalStream(ctx, reg, stream)
		}})
	}
	return jobs, nil
}

func (t *TunnelClient) uploadLocalStream(ctx context.Context, reg *registration, stream spi.LocalUnackedStream) (bool, error) {
	unlock := t.lockRun(stream.RunID, true)
	defer unlock()
	latest, acked, err := t.store.GetStreamCursor(ctx, stream.StreamID)
	if err != nil || latest <= acked {
		return false, err
	}
	records, err := t.store.ListRecordsAfter(ctx, stream.StreamID, acked, walRecordLimit)
	if err != nil || len(records) == 0 {
		return false, err
	}
	rpcCtx, cancel := context.WithTimeout(ctx, rpcTimeout)
	defer cancel()
	bundleVersion := t.kernel.CapabilityBundleVersion()
	resp, err := reg.client.PushLocalEvents(rpcCtx, connect.NewRequest(&agentdv1.PushLocalEventsRequest{
		MachineId: reg.machineID, RunId: stream.RunID, StreamId: stream.StreamID, Records: records,
	}))
	if err != nil {
		code := connect.CodeOf(err)
		if code == connect.CodePermissionDenied || (code == connect.CodeNotFound && stream.Terminal) {
			var changed bool
			var storeErr error
			if code == connect.CodePermissionDenied {
				changed, storeErr = t.kernel.RejectLocalUpload(ctx, stream.StreamID, bundleVersion)
			} else {
				changed, storeErr = t.store.RejectLocalEventStream(ctx, stream.StreamID, spi.LocalUploadRejectNotFound)
			}
			if changed {
				t.logger.Warn("disabled upload for rejected local stream", "stream_id", stream.StreamID, "code", code.String())
			}
			return changed, storeErr
		}
		err = hybridRPCFailure(err)
		if errors.Is(err, errHybridRPCUnsupported) {
			return false, err
		}
		// Rotate this stream behind other pending streams without acknowledging data.
		return false, errors.Join(err, t.store.AdvanceAckedSeq(ctx, stream.StreamID, acked))
	}
	next := resp.Msg.GetAckedSeq()
	if next > records[len(records)-1].GetSeq() {
		return false, errors.Join(errors.New("local acknowledgment exceeds the last sequence sent"),
			t.store.AdvanceAckedSeq(ctx, stream.StreamID, acked))
	}
	err = t.store.AdvanceAckedSeq(ctx, stream.StreamID, next)
	return next > acked && err == nil, err
}

func hybridRPCFailure(err error) error {
	if connect.CodeOf(err) == connect.CodeUnimplemented {
		return errHybridRPCUnsupported
	}
	return errors.New(rpcFailure(err, 0))
}

func (t *TunnelClient) commandRunIDs(ctx context.Context, claims *claimPool) ([]string, error) {
	ids, _, _, err := t.runOccupancy(ctx, claims, 0)
	if err != nil {
		return nil, err
	}
	filter := spi.RunListFilter{
		Origin: agentdv1.RunOrigin_RUN_ORIGIN_LOCAL, Limit: 256,
		States: []agentdv1.RunState{agentdv1.RunState_RUN_STATE_CLAIMED, agentdv1.RunState_RUN_STATE_RUNNING, agentdv1.RunState_RUN_STATE_WAITING_INTERACTION},
	}
	for {
		runs, err := t.store.ListRuns(ctx, filter)
		if err != nil {
			return nil, err
		}
		for _, run := range runs {
			if run.GetCollaborationMode() == agentdv1.CollaborationMode_COLLABORATION_MODE_SHARED {
				ids = append(ids, run.GetRunId())
			}
		}
		if len(runs) < int(filter.Limit) {
			return ids, nil
		}
		last := runs[len(runs)-1]
		filter.After = &spi.RunListCursor{StartedAt: last.GetStartedAt().AsTime(), RunID: last.GetRunId()}
	}
}
