package transport

import (
	"context"
	"errors"
	"fmt"

	"agentd.dev/agentd/internal/spi"
	agentdv1 "agentd.dev/agentd/sdk/go/agentd/v1"
	"connectrpc.com/connect"
)

var errHybridRPCUnsupported = errors.New("control plane does not support hybrid RPC")

// WithEventBus configures connection lifecycle notifications before RunLoop.
func (t *TunnelClient) WithEventBus(bus spi.EventBus) *TunnelClient {
	t.bus = bus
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

func (t *TunnelClient) syncLocalRuns(ctx context.Context, reg *registration) error {
	items, err := t.store.ListPendingLocalRunSyncs(ctx, 32)
	if err != nil {
		return err
	}
	var batchErr error
	for _, item := range items {
		if ctx.Err() != nil {
			return ctx.Err()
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
				return err
			}
		} else if resp.Msg.GetAccepted() {
			err = t.store.MarkLocalRunSyncAcked(ctx, item.Run.GetRunId(), item.SyncRevision)
		}
		if err != nil {
			batchErr = errors.Join(batchErr, fmt.Errorf("sync local run %s: %w", item.Run.GetRunId(), err))
		}
	}
	return batchErr
}

func (t *TunnelClient) uploadLocalWAL(ctx context.Context, reg *registration) error {
	streams, err := t.store.ListUnackedLocalEventStreams(ctx, 64)
	if err != nil {
		return err
	}
	var batchErr error
	for _, stream := range streams {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		err := t.uploadLocalStream(ctx, reg, stream)
		if errors.Is(err, errHybridRPCUnsupported) {
			return err
		}
		if err != nil {
			batchErr = errors.Join(batchErr, fmt.Errorf("upload local stream %s: %w", stream.StreamID, err))
		}
	}
	return batchErr
}

func (t *TunnelClient) uploadLocalStream(ctx context.Context, reg *registration, stream spi.LocalUnackedStream) error {
	records, err := t.store.ListRecordsAfter(ctx, stream.StreamID, stream.AckedSeq, 100)
	if err != nil || len(records) == 0 {
		return err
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
				changed, storeErr = t.store.RejectLocalEventStream(ctx, stream.StreamID)
			}
			if changed {
				t.logger.Warn("disabled upload for rejected local stream", "stream_id", stream.StreamID, "code", code.String())
			}
			return storeErr
		}
		err = hybridRPCFailure(err)
		if errors.Is(err, errHybridRPCUnsupported) {
			return err
		}
		// Rotate this stream behind other pending streams without acknowledging data.
		return errors.Join(err, t.store.AdvanceAckedSeq(ctx, stream.StreamID, stream.AckedSeq))
	}
	acked := resp.Msg.GetAckedSeq()
	if acked > records[len(records)-1].GetSeq() {
		return errors.Join(errors.New("local acknowledgment exceeds the last sequence sent"),
			t.store.AdvanceAckedSeq(ctx, stream.StreamID, stream.AckedSeq))
	}
	return t.store.AdvanceAckedSeq(ctx, stream.StreamID, acked)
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
