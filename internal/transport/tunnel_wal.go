package transport

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"
)

const (
	walUploadConcurrency = 4
	walScanLimit         = 64
	walRecordLimit       = 100
)

type syncUploadJob struct {
	runID, retryKey string
	withRunLock     bool
	retryAt         time.Time
	upload          func(context.Context) (bool, error)
}

type syncUploadResult struct {
	job      syncUploadJob
	progress bool
	err      error
}

// runSyncUploads keeps scanning on new work even while individual streams have
// RPCs in flight. A completed slot can immediately serve an unrelated run.
func (t *TunnelClient) runSyncUploads(
	ctx context.Context, interval time.Duration, wake <-chan struct{}, nextWake chan<- struct{},
	list func(context.Context, int64) ([]syncUploadJob, error),
) error {
	ctx, cancel := context.WithCancel(ctx)
	var workers sync.WaitGroup
	defer func() {
		cancel()
		workers.Wait()
	}()
	results := make(chan syncUploadResult, walUploadConcurrency)
	inFlight := make(map[string]struct{}, walUploadConcurrency)
	deferred := make(map[string]struct{})
	unblocked := make(chan struct{}, 1)
	defer t.runLocks.detach(unblocked)
	patrol := time.NewTicker(interval)
	defer patrol.Stop()
	retry := tunnelBackoff(syncInterval, 2*time.Second)
	retryTimer := time.NewTimer(syncInterval)
	retryTimer.Stop()
	defer retryTimer.Stop()
	var retryC <-chan time.Time
	startRetry := func() {
		if retryC == nil {
			retryTimer.Reset(retry.NextBackOff())
			retryC = retryTimer.C
		}
	}

	// Snapshot deadlines survive process restarts. Respect them even on a
	// fresh connection or when unrelated events wake the scheduler.
	due := time.NewTimer(time.Hour)
	due.Stop()
	defer due.Stop()
	var deadline time.Time
	dispatch := func() {
		// Look beyond busy and cooling streams. A run can have more than
		// one stream, so a saturated prefix may require a larger scan.
		limit := int64(walScanLimit + len(deferred) + t.runLocks.count())
		for ctx.Err() == nil {
			jobs, err := list(ctx, limit)
			if err != nil {
				if ctx.Err() == nil {
					t.logger.Warn("could not list pending uploads", "err", err)
					startRetry()
				}
				return
			}
			for _, job := range jobs {
				if ctx.Err() != nil || len(inFlight) == walUploadConcurrency {
					return
				}
				if _, busy := inFlight[job.runID]; busy {
					continue
				}
				if !job.retryAt.IsZero() && job.retryAt.After(time.Now()) {
					if deadline.IsZero() || job.retryAt.Before(deadline) {
						deadline = job.retryAt
						due.Reset(time.Until(deadline))
					}
					continue
				}
				if _, coolingDown := deferred[job.retryKey]; coolingDown {
					continue
				}
				var unlock func()
				if job.withRunLock {
					unlock = t.acquireRunLock(ctx, job.runID, false, unblocked)
					if unlock == nil {
						continue
					}
				}
				inFlight[job.runID] = struct{}{}
				workers.Go(func() {
					progress, err := job.upload(ctx)
					if unlock != nil {
						unlock()
					}
					results <- syncUploadResult{job: job, progress: progress, err: err}
				})
			}
			if int64(len(jobs)) < limit || len(inFlight) == walUploadConcurrency {
				return
			}
			limit *= 2
		}
	}
	for ctx.Err() == nil {
		if len(inFlight) < walUploadConcurrency {
			dispatch()
		}

		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-due.C:
			deadline = time.Time{}
		case <-patrol.C:
		case <-wake:
		case <-unblocked:
		case <-retryC:
			retryC = nil
			clear(deferred)
		case result := <-results:
			delete(inFlight, result.job.runID)
			if errors.Is(result.err, errHybridRPCUnsupported) {
				return nil
			}
			if result.err != nil && ctx.Err() == nil {
				t.logger.Warn("control-plane sync deferred", "err", fmt.Errorf("upload %s: %w", result.job.retryKey, result.err))
			}
			if result.progress {
				retry.Reset()
				signalSync(nextWake)
			} else {
				// No progress includes a valid reply that repeats the old cursor.
				// Rotate/retry without busy-looping on that stream.
				deferred[result.job.retryKey] = struct{}{}
				startRetry()
			}
		}
	}
	return ctx.Err()
}
