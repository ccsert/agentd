package transport

import (
	"context"
	"sync"
	"time"

	"agentd.dev/agentd/internal/spi"
)

const leaseRenewalConcurrency = 8

// Keep a fixed cadence even when one RPC or a WAL upload holds a run lock.
// A queued run stays in its original position across scans. Independent runs
// continue renewing while a slow one waits for its own previous operation.
func (t *TunnelClient) runLeaseRenewals(ctx context.Context, reg *registration) error {
	interval := min(reg.leaseTTL/3, 5*time.Second)
	if interval <= 0 {
		interval = syncInterval
	}
	tick := time.NewTicker(interval)
	defer tick.Stop()

	var workers sync.WaitGroup
	defer workers.Wait()
	done := make(chan string, leaseRenewalConcurrency)
	scheduled := make(map[string]bool)
	wake := make(chan struct{}, 1)
	defer t.runLocks.detach(wake)
	var pending, blocked []spi.LeasedRun
	inFlight := 0
	scan := func() {
		// A configured node may legitimately hold more than the default WAL page.
		limit := int64(max(256, t.cfg.EffectiveMaxRemoteConcurrentRuns()))
		runs, err := t.store.ListLeasedRuns(ctx, limit)
		if err != nil {
			if ctx.Err() == nil {
				t.logger.Warn("could not list leases for renewal", "err", err)
			}
			return
		}
		for _, run := range runs {
			if !scheduled[run.RunID] {
				scheduled[run.RunID] = true
				pending = append(pending, run)
			}
		}
	}
	scan()
	for ctx.Err() == nil {
		for len(pending) > 0 && inFlight < leaseRenewalConcurrency && ctx.Err() == nil {
			run := pending[0]
			pending = pending[1:]
			unlock := t.acquireRunLock(ctx, run.RunID, false, wake)
			if unlock == nil {
				blocked = append(blocked, run)
				continue
			}
			inFlight++
			workers.Go(func() {
				err := t.renewLeaseLocked(ctx, reg, run)
				unlock()
				if err != nil && ctx.Err() == nil {
					t.logger.Warn("lease renewal deferred", "run_id", run.RunID, "err", err)
				}
				// At most one result per slot, so cancellation cannot strand a sender.
				done <- run.RunID
			})
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case id := <-done:
			inFlight--
			delete(scheduled, id)
		case <-wake:
			// A single release may unblock multiple queued runs. Retry older
			// entries first, then continue scanning untried leases.
			pending = append(blocked, pending...)
			blocked = nil
		case <-tick.C:
			scan()
		}
	}
	return ctx.Err()
}
