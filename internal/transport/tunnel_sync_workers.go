package transport

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"time"

	"agentd.dev/agentd/internal/spi"
	"golang.org/x/sync/errgroup"
)

const idleSyncInterval = 5 * time.Second

type syncWakeups struct {
	wal, terminal, localRun, localWAL chan struct{}
}

type tunnelSyncEvents struct {
	once   sync.Once
	active atomic.Pointer[syncWakeups]
}

func (s *tunnelSyncEvents) listen(bus spi.EventBus, wake *syncWakeups) func() {
	if bus == nil {
		return func() {}
	}
	// EventBus has no unsubscribe operation. Keep one relay for the bus
	// lifetime and detach the session's channels on every exit.
	s.active.Store(wake)
	s.once.Do(func() { bus.Subscribe(s.handle) })
	return func() { s.active.CompareAndSwap(wake, nil) }
}

func (s *tunnelSyncEvents) handle(_ context.Context, event spi.Event) {
	wake := s.active.Load()
	if wake == nil {
		return
	}
	switch event.Kind {
	case spi.EventRecordAppended:
		signalSync(wake.wal)
		signalSync(wake.localWAL)
	case spi.EventRunStarted, spi.EventRunCompleted:
		signalSync(wake.wal)
		signalSync(wake.terminal)
		signalSync(wake.localRun)
		signalSync(wake.localWAL)
	case spi.EventCollaborationUpdated:
		signalSync(wake.localRun)
	case spi.EventCapabilityBundleUpdated:
		signalSync(wake.localWAL)
	}
}

func signalSync(ch chan<- struct{}) {
	select {
	case ch <- struct{}{}:
	default:
	}
}

func (t *TunnelClient) startSyncWorkers(group *errgroup.Group, ctx context.Context, reg *registration, ready <-chan struct{}) func() {
	wake := &syncWakeups{
		wal: make(chan struct{}, 1), terminal: make(chan struct{}, 1),
		localRun: make(chan struct{}, 1), localWAL: make(chan struct{}, 1),
	}
	stop := t.syncEvents.listen(t.bus, wake)
	interval := syncInterval
	if t.bus != nil {
		interval = idleSyncInterval
	}

	start := func(operation func(context.Context) error) {
		group.Go(func() error {
			if ready != nil {
				select {
				case <-ready:
				case <-ctx.Done():
					return ctx.Err()
				}
			}
			return operation(ctx)
		})
	}
	start(func(ctx context.Context) error { return t.resumeCommandAcks(ctx, reg) })
	start(func(ctx context.Context) error { return t.uploadWAL(ctx, reg, interval, wake) })
	start(func(ctx context.Context) error { return t.uploadLocalWAL(ctx, reg, interval, wake.localWAL) })
	start(func(ctx context.Context) error {
		return t.runSyncBatches(ctx, interval, syncInterval, wake.terminal, func(ctx context.Context) (syncBatch, error) {
			return t.flushTerminals(ctx, reg)
		})
	})
	start(func(ctx context.Context) error {
		return t.runSyncBatches(ctx, interval, syncInterval, wake.localRun, func(ctx context.Context) (syncBatch, error) {
			batch, err := t.syncLocalRuns(ctx, reg)
			if batch.progress {
				signalSync(wake.localWAL)
			}
			return batch, err
		})
	})
	start(func(ctx context.Context) error {
		interval := min(reg.leaseTTL/3, 5*time.Second)
		return t.runSyncBatches(ctx, interval, interval, nil, func(ctx context.Context) (syncBatch, error) {
			return syncBatch{}, t.renewLeases(ctx, reg)
		})
	})
	start(func(ctx context.Context) error {
		return t.runSyncBatches(ctx, 30*time.Second, 30*time.Second, reg.capRefresh, func(ctx context.Context) (syncBatch, error) {
			return syncBatch{}, t.syncCapabilities(ctx, reg)
		})
	})
	return stop
}

type syncBatch struct {
	progress bool
	retryAt  time.Time
}

func earlierRetry(current, next time.Time) time.Time {
	if current.IsZero() || (!next.IsZero() && next.Before(current)) {
		return next
	}
	return current
}

func (t *TunnelClient) runSyncBatches(ctx context.Context, interval, retryInterval time.Duration, wake <-chan struct{}, operation func(context.Context) (syncBatch, error)) error {
	retry := tunnelBackoff(retryInterval, max(retryInterval, 2*time.Second))
	var nextRetry time.Time
	for ctx.Err() == nil {
		if !nextRetry.After(time.Now()) {
			nextRetry = time.Time{}
		}
		batch, err := operation(ctx)
		if errors.Is(err, errHybridRPCUnsupported) {
			return nil
		}
		nextRetry = earlierRetry(nextRetry, batch.retryAt)
		delay := interval
		if err != nil && ctx.Err() == nil {
			t.logger.Warn("control-plane sync deferred", "err", err)
			delay = retry.NextBackOff()
		} else {
			retry.Reset()
		}
		if batch.progress {
			continue
		}
		if !nextRetry.IsZero() {
			delay = min(delay, time.Until(nextRetry))
		}
		if err := waitFor(ctx, delay, wake); err != nil {
			return err
		}
	}
	return ctx.Err()
}
