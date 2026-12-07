package core

import (
	"context"
	"time"

	"agentd.dev/agentd/internal/spi"
	agentdv1 "agentd.dev/agentd/sdk/go/agentd/v1"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// Subscribe replays persisted WAL records after afterSeq and optionally follows
// live RecordEnvelope events for a stream.
func (k *Kernel) Subscribe(ctx context.Context, streamID string, afterSeq uint64, follow bool, emit func(*agentdv1.RecordEnvelope) error) error {
	var liveCh chan *agentdv1.RecordEnvelope
	if follow {
		liveCh = make(chan *agentdv1.RecordEnvelope, 128)
		k.mu.Lock()
		if k.subscribers[streamID] == nil {
			k.subscribers[streamID] = make(map[chan *agentdv1.RecordEnvelope]struct{})
		}
		k.subscribers[streamID][liveCh] = struct{}{}
		k.mu.Unlock()
		defer func() {
			k.mu.Lock()
			delete(k.subscribers[streamID], liveCh)
			if len(k.subscribers[streamID]) == 0 {
				delete(k.subscribers, streamID)
			}
			k.mu.Unlock()
		}()
	}

	lastSent := afterSeq
	for {
		batch, err := k.store.ListRecordsAfter(ctx, streamID, lastSent, 200)
		if err != nil {
			return err
		}
		for _, rec := range batch {
			if err := emit(rec); err != nil {
				return err
			}
			lastSent = rec.GetSeq()
		}
		if len(batch) < 200 {
			break
		}
	}
	if !follow {
		return nil
	}

	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case rec, ok := <-liveCh:
			if !ok {
				return nil
			}
			if rec.GetSeq() <= lastSent {
				continue
			}
			if err := emit(rec); err != nil {
				return err
			}
			lastSent = rec.GetSeq()
		}
	}
}

func (k *Kernel) consumeSession(ar *activeRun) {
	defer k.wg.Done()

	bg := context.Background()
	var seq uint64
	for rec := range ar.session.Events() {
		seq++
		rec.StreamId = ar.streamID
		rec.RunId = ar.runID
		rec.SessionId = ar.sessionID
		if rec.GetSeq() == 0 {
			rec.Seq = seq
		} else {
			seq = rec.GetSeq()
		}
		if rec.GetObservedAt() == nil {
			rec.ObservedAt = timestamppb.Now()
		}
		// Mandatory first hook: kernel security redactor cannot be bypassed.
		_ = ar.redactor.Process(bg, rec)
		for _, hook := range k.hooks {
			_ = hook.Process(bg, rec)
		}
		_ = k.store.AppendRecord(bg, rec)
		k.broadcast(ar.streamID, rec)

		if k.bus != nil {
			k.bus.Publish(bg, spi.Event{
				Kind:      spi.EventRecordAppended,
				RunID:     ar.runID,
				SessionID: ar.sessionID,
				StreamID:  ar.streamID,
				RuntimeID: ar.runtimeID,
				Seq:       rec.GetSeq(),
			})
		}
	}

	cleanup := ar.session.Close(bg, false)
	now := time.Now().UTC()
	_ = k.store.UpsertRun(bg, spi.RunRecord{
		RunID:               ar.runID,
		SessionID:           ar.sessionID,
		RuntimeID:           ar.runtimeID,
		StreamID:            ar.streamID,
		LeaseEpoch:          ar.leaseEpoch,
		State:               agentdv1.RunState_RUN_STATE_SUCCEEDED,
		CleanupState:        cleanup,
		NativeSessionHandle: ar.session.NativeSessionHandle(),
		StartedAt:           now,
		UpdatedAt:           now,
		CompletedAt:         &now,
	})

	k.mu.Lock()
	delete(k.activeRuns, ar.runID)
	k.mu.Unlock()

	if k.bus != nil {
		k.bus.Publish(bg, spi.Event{
			Kind:      spi.EventRunCompleted,
			RunID:     ar.runID,
			SessionID: ar.sessionID,
			StreamID:  ar.streamID,
			RuntimeID: ar.runtimeID,
			State:     agentdv1.RunState_RUN_STATE_SUCCEEDED,
		})
	}
}

func (k *Kernel) broadcast(streamID string, rec *agentdv1.RecordEnvelope) {
	k.mu.RLock()
	subs := k.subscribers[streamID]
	for ch := range subs {
		select {
		case ch <- rec:
		default:
			// Slow subscribers recover from durable WAL cursor on reconnect.
		}
	}
	k.mu.RUnlock()
}
