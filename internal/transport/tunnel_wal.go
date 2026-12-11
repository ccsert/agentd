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

type walJob struct {
	runID, streamID string
	upload          func(context.Context) (bool, error)
}

type walResult struct {
	job      walJob
	progress bool
	err      error
}

// runWALUploads keeps scanning on new work even while individual streams have
// RPCs in flight. A completed slot can immediately serve an unrelated run.
func (t *TunnelClient) runWALUploads(
	ctx context.Context, interval time.Duration, wake <-chan struct{}, terminalWake chan<- struct{},
	list func(context.Context) ([]walJob, error),
) error {
	ctx, cancel := context.WithCancel(ctx)
	var workers sync.WaitGroup
	defer func() {
		cancel()
		workers.Wait()
	}()
	results := make(chan walResult, walUploadConcurrency)
	inFlight := make(map[string]struct{}, walUploadConcurrency)
	deferred := make(map[string]struct{})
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

	scan := true
	for ctx.Err() == nil {
		if scan && len(inFlight) < walUploadConcurrency {
			scan = false
			jobs, err := list(ctx)
			if err != nil {
				if ctx.Err() != nil {
					return ctx.Err()
				}
				t.logger.Warn("could not list streams for WAL upload", "err", err)
				startRetry()
			}
			for _, job := range jobs {
				if _, busy := inFlight[job.runID]; busy {
					continue
				}
				if _, coolingDown := deferred[job.streamID]; coolingDown {
					continue
				}
				if len(inFlight) == walUploadConcurrency {
					scan = true
					break
				}
				inFlight[job.runID] = struct{}{}
				workers.Go(func() {
					progress, err := job.upload(ctx)
					results <- walResult{job: job, progress: progress, err: err}
				})
			}
		}

		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-patrol.C:
			scan = true
		case <-wake:
			scan = true
		case <-retryC:
			retryC = nil
			clear(deferred)
			scan = true
		case result := <-results:
			delete(inFlight, result.job.runID)
			if errors.Is(result.err, errHybridRPCUnsupported) {
				return nil
			}
			if result.err != nil && ctx.Err() == nil {
				t.logger.Warn("control-plane sync deferred", "err", fmt.Errorf("push stream %s: %w", result.job.streamID, result.err))
			}
			if result.progress {
				retry.Reset()
				signalSync(terminalWake)
			} else {
				// No progress includes a valid reply that repeats the old cursor.
				// Rotate/retry without busy-looping on that stream.
				deferred[result.job.streamID] = struct{}{}
				startRetry()
			}
			scan = true
		}
	}
	return ctx.Err()
}
