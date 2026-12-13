package core

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"
)

// Hold 65 distinct runs at once. A fixed table of 64 mutexes is guaranteed
// to block one of these independent operations regardless of the hash seed.
func TestIndependentRunIDsDoNotShareLifecycleLock(t *testing.T) {
	k := NewKernel(nil, nil, nil, nil)
	const jobs = 65
	arrived := make(chan struct{}, jobs)
	release := make(chan struct{})
	var group sync.WaitGroup
	defer func() { close(release); group.Wait() }()
	for id := range jobs {
		group.Go(func() {
			lock := k.runLock(fmt.Sprintf("run-%d", id))
			lock.Lock()
			defer lock.Unlock()
			arrived <- struct{}{}
			<-release
		})
	}
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	for i := range jobs {
		select {
		case <-arrived:
		case <-ctx.Done():
			t.Fatalf("only %d/%d independent runs entered their critical sections", i, jobs)
		}
	}
}

func TestIdentityLocksReleaseCancelledWaitersAndIdleKeys(t *testing.T) {
	k := NewKernel(nil, nil, nil, nil)
	for _, table := range []*identityLocks{&k.runLocks, &k.cmdLocks} {
		handle := identityLock{table: table, id: "shared"}
		handle.Lock()
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		if err := handle.lockContext(ctx); err != context.Canceled {
			t.Fatalf("cancelled waiter = %v", err)
		}
		if got := table.active["shared"].refs; got != 1 {
			t.Fatalf("stale gate references: %d", got)
		}
		handle.Unlock()
		if len(table.active) != 0 {
			t.Fatal("idle lock was retained")
		}
		// Reuse the same handle after its old gate has been removed, including
		// during concurrent release, contention and cancellation.
		var group sync.WaitGroup
		var n int
		for worker := range 16 {
			group.Go(func() {
				for i := range 100 {
					if (worker+i)%4 == 0 {
						if err := handle.lockContext(ctx); err != context.Canceled {
							t.Errorf("cancelled acquisition returned %v", err)
							return
						}
					} else {
						handle.Lock()
						n++
						handle.Unlock()
					}
				}
			})
		}
		group.Wait()
		if n != 1200 || len(table.active) != 0 {
			t.Fatalf("serialized operations=%d, remaining locks=%d", n, len(table.active))
		}
	}
}
