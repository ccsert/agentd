package transport

import "sync"

type tunnelRunLock struct {
	mu   sync.Mutex
	refs int
}

type tunnelRunLocks struct {
	mu   sync.Mutex
	runs map[string]*tunnelRunLock
}

// lockRun serializes lease and WAL operations by run ID. Unrelated runs never
// share a lock, and entries live only while a caller holds or waits for one.
func (t *TunnelClient) lockRun(runID string, wait bool) func() {
	locks := &t.runLocks
	locks.mu.Lock()
	if locks.runs == nil {
		locks.runs = make(map[string]*tunnelRunLock)
	}
	lock := locks.runs[runID]
	if lock == nil {
		lock = &tunnelRunLock{}
		locks.runs[runID] = lock
	}
	lock.refs++
	locks.mu.Unlock()

	release := func() {
		locks.mu.Lock()
		lock.refs--
		if lock.refs == 0 {
			delete(locks.runs, runID)
		}
		locks.mu.Unlock()
	}
	if wait {
		lock.mu.Lock()
	} else if !lock.mu.TryLock() {
		release()
		return nil
	}
	return func() {
		lock.mu.Unlock()
		release()
	}
}
