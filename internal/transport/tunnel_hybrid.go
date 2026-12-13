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

func (t *TunnelClient) localSnapshotJobs(ctx context.Context, reg *registration, limit int64) ([]syncUploadJob, error) {
	// Each row contains a full snapshot. Only decode a small window per slot.
	items, err := t.store.ListPendingLocalRunSyncs(ctx, min(limit, 2*walUploadConcurrency))
	if err != nil {
		return nil, err
	}
	jobs := make([]syncUploadJob, 0, len(items))
	for _, item := range items {
		switch item.Run.GetLocalSyncMode() {
		case agentdv1.LocalSyncMode_LOCAL_SYNC_MODE_METADATA_USAGE, agentdv1.LocalSyncMode_LOCAL_SYNC_MODE_FULL_REDACTED:
		default:
			continue
		}
		id := item.Run.GetRunId()
		jobs = append(jobs, syncUploadJob{runID: id, retryKey: fmt.Sprintf("%s:%d", id, item.SyncRevision), retryAt: item.RetryAt, upload: func(ctx context.Context) (bool, error) {
			return t.syncLocalSnapshot(ctx, reg, item)
		}})
	}
	return jobs, nil
}

func (t *TunnelClient) syncLocalSnapshot(ctx context.Context, reg *registration, item spi.PendingLocalRunSync) (bool, error) {
	run := item.Run
	// Only the revision captured by the listing can be acknowledged.
	if summary, err := t.kernel.GetRunSummary(ctx, run.GetRunId()); err == nil && summary != nil {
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
		if errors.Is(err, errHybridRPCUnsupported) || ctx.Err() != nil {
			return false, err
		}
	} else if resp.Msg.GetAccepted() {
		err = t.store.MarkLocalRunSyncAcked(ctx, run.GetRunId(), item.SyncRevision)
		return err == nil, err
	}
	delay := min(syncInterval<<min(max(item.Failures, 0), 8), 30*time.Second)
	return false, errors.Join(err, t.store.DeferLocalRunSync(ctx, run.GetRunId(), item.SyncRevision, time.Now().Add(delay)))
}

func (t *TunnelClient) uploadLocalWAL(ctx context.Context, reg *registration, interval time.Duration, wake <-chan struct{}) error {
	return t.runSyncUploads(ctx, interval, wake, nil, func(ctx context.Context, limit int64) ([]syncUploadJob, error) {
		return t.localWALJobs(ctx, reg, limit)
	})
}

func (t *TunnelClient) localWALJobs(ctx context.Context, reg *registration, limit int64) ([]syncUploadJob, error) {
	streams, err := t.store.ListUnackedLocalEventStreams(ctx, limit)
	if err != nil {
		return nil, err
	}
	jobs := make([]syncUploadJob, 0, len(streams))
	for _, stream := range streams {
		jobs = append(jobs, syncUploadJob{runID: stream.RunID, retryKey: stream.StreamID, withRunLock: true, upload: func(ctx context.Context) (bool, error) {
			return t.uploadLocalStreamLocked(ctx, reg, stream)
		}})
	}
	return jobs, nil
}

func (t *TunnelClient) uploadLocalStreamLocked(ctx context.Context, reg *registration, stream spi.LocalUnackedStream) (bool, error) {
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
