package core

import (
	"context"
	"sync"

	"golang.org/x/sync/semaphore"
)

// identityLocks holds one gate per busy identity. Holders and queued callers
// pin the same entry, so a new arrival cannot replace a gate in use.
type identityLocks struct {
	mu     sync.Mutex
	active map[string]*identityGate
}

type identityGate struct {
	gate *semaphore.Weighted
	refs int
}

// A handle is only a key. In particular a StartRun waiting for a workspace
// can drop and reacquire its run lock without retaining a stale gate.
type identityLock struct {
	table *identityLocks
	id    string
}

func (k *Kernel) runLock(id string) identityLock {
	return identityLock{table: &k.runLocks, id: id}
}

func (l identityLock) Lock() {
	// Background has no deadline or cancellation.
	_ = l.lockContext(context.Background())
}

func (l identityLock) lockContext(ctx context.Context) error {
	m := l.table
	m.mu.Lock()
	if m.active == nil {
		m.active = make(map[string]*identityGate)
	}
	entry := m.active[l.id]
	if entry == nil {
		entry = &identityGate{gate: semaphore.NewWeighted(1)}
		m.active[l.id] = entry
	}
	entry.refs++
	m.mu.Unlock()

	if err := entry.gate.Acquire(ctx, 1); err != nil {
		l.drop(false)
		return err
	}
	return nil
}

func (l identityLock) Unlock() { l.drop(true) }

func (l identityLock) drop(held bool) {
	m := l.table
	m.mu.Lock()
	defer m.mu.Unlock()
	entry := m.active[l.id]
	if held {
		entry.gate.Release(1)
	}
	entry.refs--
	if entry.refs == 0 {
		delete(m.active, l.id)
	}
}
