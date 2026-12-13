package transport

import (
	"context"
	"sync"

	"golang.org/x/sync/semaphore"
)

type tunnelRunLock struct {
	gate        *semaphore.Weighted
	refs        int
	renewalWake chan<- struct{}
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

// A busy renewal waits in the scheduler queue, without taking up an RPC
// slot. Register the wakeup under the same lock that releases the last user.
func (t *TunnelClient) acquireRunLock(ctx context.Context, runID string, wait bool, renewalWake chan<- struct{}) func() {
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
		if renewalWake != nil {
			lock.renewalWake = renewalWake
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
			signalSync(lock.renewalWake)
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
