package core

import (
	"context"

	agentdv1 "agentd.dev/agentd/sdk/go/agentd/v1"
	"google.golang.org/protobuf/proto"
)

const streamSubscriberBuffer = 128

type streamSubscriber struct {
	records  chan *agentdv1.RecordEnvelope
	overflow chan struct{}
}

// Subscribe replays persisted WAL records after afterSeq and optionally follows
// live RecordEnvelope events for a stream until the run terminates or ctx ends.
func (k *Kernel) Subscribe(ctx context.Context, streamID string, afterSeq uint64, follow bool, emit func(*agentdv1.RecordEnvelope) error) error {
	return k.subscribe(ctx, streamID, afterSeq, follow, nil, emit)
}

// SubscribeScoped ties an authorized stream to the lifetime of the caller's token.
func (k *Kernel) SubscribeScoped(ctx context.Context, token, runID, streamID string, afterSeq uint64, follow bool, emit func(*agentdv1.RecordEnvelope) error) error {
	scope := k.lookupScopedToken(token)
	if scope.revoked == nil {
		return policyRejected("run token has expired")
	}
	streamID, err := k.ScopedStream(ctx, scope.principal, runID, streamID)
	if err != nil {
		return err
	}
	owner, err := k.store.GetStreamRunID(ctx, streamID)
	if err != nil {
		return err
	}
	return k.subscribe(ctx, streamID, afterSeq, follow, scope.revoked, func(rec *agentdv1.RecordEnvelope) error {
		if rec.GetRunId() != owner {
			return policyRejected("record is outside the caller's scope")
		}
		return emit(rec)
	})
}

func (k *Kernel) subscribe(ctx context.Context, streamID string, afterSeq uint64, follow bool, revoked <-chan struct{}, emit func(*agentdv1.RecordEnvelope) error) error {
	send := func(rec *agentdv1.RecordEnvelope) error {
		select {
		case <-revoked:
			return policyRejected("run token has expired")
		default:
			return emit(rec)
		}
	}

	var live *streamSubscriber
	if follow {
		k.mu.Lock()
		if k.streamActiveLocked(streamID) {
			live = &streamSubscriber{
				records:  make(chan *agentdv1.RecordEnvelope, streamSubscriberBuffer),
				overflow: make(chan struct{}, 1),
			}
			if k.subscribers[streamID] == nil {
				k.subscribers[streamID] = make(map[*streamSubscriber]struct{})
			}
			k.subscribers[streamID][live] = struct{}{}
		}
		k.mu.Unlock()
		if live != nil {
			defer func() {
				k.mu.Lock()
				delete(k.subscribers[streamID], live)
				if len(k.subscribers[streamID]) == 0 {
					delete(k.subscribers, streamID)
				}
				k.mu.Unlock()
			}()
		}
	}

	lastSent := afterSeq
	emitNext := func(rec *agentdv1.RecordEnvelope) error {
		seq := rec.GetSeq()
		if seq <= lastSent {
			return nil
		}
		if err := send(rec); err != nil {
			return err
		}
		lastSent = seq
		return nil
	}
	replay := func() error {
		for {
			batch, err := k.store.ListRecordsAfter(ctx, streamID, lastSent, 200)
			if err != nil {
				return err
			}
			for _, rec := range batch {
				if err := emitNext(rec); err != nil {
					return err
				}
			}
			if len(batch) < 200 {
				return nil
			}
		}
	}
	if err := replay(); err != nil {
		return err
	}
	if live == nil {
		return nil
	}

	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-revoked:
			return policyRejected("run token has expired")
		case <-live.overflow:
			if err := replay(); err != nil {
				return err
			}
		case rec, ok := <-live.records:
			if !ok {
				return replay()
			}
			if rec.GetSeq() > lastSent && rec.GetSeq()-lastSent > 1 {
				if err := replay(); err != nil {
					return err
				}
				continue
			}
			if rec.GetSeq() > lastSent {
				// Subscribers own the delivered message and may modify it.
				if err := emitNext(proto.CloneOf(rec)); err != nil {
					return err
				}
			}
		}
	}
}

func (k *Kernel) streamActiveLocked(streamID string) bool {
	for ar := range k.pumps {
		if ar.streamID == streamID {
			return true
		}
	}
	return false
}

func (k *Kernel) closeSubscribersLocked(streamID string) {
	subs := k.subscribers[streamID]
	for sub := range subs {
		close(sub.records)
	}
	delete(k.subscribers, streamID)
}

// broadcast queues committed records without waiting for subscribers.
// A separate wakeup covers drops even if the record queue drains immediately.
func (k *Kernel) broadcast(rec *agentdv1.RecordEnvelope) {
	k.mu.RLock()
	defer k.mu.RUnlock()
	for sub := range k.subscribers[rec.GetStreamId()] {
		select {
		case sub.records <- rec:
		default:
			select {
			case sub.overflow <- struct{}{}:
			default:
			}
		}
	}
}
