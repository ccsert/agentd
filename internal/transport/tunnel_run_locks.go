package transport

import (
	"context"
	"sync"

	"golang.org/x/sync/semaphore"
)

type tunnelRunLock struct {
	gate    *semaphore.Weighted
	refs    int
	waiters map[chan<- struct{}]struct{}
}

type tunnelRunLocks struct {
	mu   sync.Mutex
	runs map[string]*tunnelRunLock
}

// lockRun serializes lease and WAL operations by run ID. Unrelated runs never
// share a lock, and entries live only while a caller holds or waits for one.
func (t *TunnelClient) lockRun(runID string, wait bool) func() {
	return t.acquireRunLock(context.Background(), runID, wait, nil)
}

// Non-blocking schedulers can wait for the same run independently. Register
// each wakeup under the same lock that releases the last user.
func (t *TunnelClient) acquireRunLock(ctx context.Context, runID string, wait bool, wake chan<- struct{}) func() {
	locks := &t.runLocks
	locks.mu.Lock()
	if locks.runs == nil {
		locks.runs = make(map[string]*tunnelRunLock)
	}
	lock := locks.runs[runID]
	if lock == nil {
		lock = &tunnelRunLock{gate: semaphore.NewWeighted(1)}
		locks.runs[runID] = lock
	}
	if !wait && !lock.gate.TryAcquire(1) {
		if wake != nil {
			if lock.waiters == nil {
				lock.waiters = make(map[chan<- struct{}]struct{})
			}
			lock.waiters[wake] = struct{}{}
		}
		locks.mu.Unlock()
		return nil
	}
	lock.refs++
	locks.mu.Unlock()

	release := func() {
		locks.mu.Lock()
		lock.refs--
		if lock.refs == 0 {
			delete(locks.runs, runID)
			for waiter := range lock.waiters {
				signalSync(waiter)
			}
		}
		locks.mu.Unlock()
	}
	if wait {
		if err := lock.gate.Acquire(ctx, 1); err != nil {
			release()
			return nil
		}
	}
	return func() {
		lock.gate.Release(1)
		release()
	}
}

// A run lock can outlive a connection. Keep no references to its old workers.
func (locks *tunnelRunLocks) detach(wake chan<- struct{}) {
	locks.mu.Lock()
	defer locks.mu.Unlock()
	for _, lock := range locks.runs {
		delete(lock.waiters, wake)
	}
}

func (locks *tunnelRunLocks) count() int {
	locks.mu.Lock()
	defer locks.mu.Unlock()
	return len(locks.runs)
}
