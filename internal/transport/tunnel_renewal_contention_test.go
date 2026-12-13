package transport

import (
	"context"
	"fmt"
	"testing"
	"time"
)

// WAL RPCs may be stalled on four runs while the control plane is slow
// renewing another four. None of those eight should hold back the ninth.
func TestLeaseRenewalsDoNotSpendRPCSlotsWaitingForUploads(t *testing.T) {
	const jobs = leaseRenewalConcurrency + 1
	waiting := make(chan string, jobs)
	release := make(chan struct{})
	defer close(release)
	tunnel, start, stop := renewalFixture(t, jobs, 30*time.Second, func(ctx context.Context, id string) error {
		select {
		case waiting <- id:
		case <-ctx.Done():
			return ctx.Err()
		}
		select {
		case <-release:
		case <-ctx.Done():
			return ctx.Err()
		}
		return nil
	})
	// Hold the exact locks used by uploadStream, without relying on network timing.
	var uploads []func()
	for i := range walUploadConcurrency {
		unlock := tunnel.lockRun(fmt.Sprintf("lease-%03d", i), true)
		uploads = append(uploads, unlock)
	}
	defer func() {
		for _, unlock := range uploads {
			unlock()
		}
	}()
	defer stop()
	start()

	await := func(want map[string]bool) {
		t.Helper()
		deadline := time.NewTimer(2 * time.Second)
		defer deadline.Stop()
		for len(want) > 0 {
			select {
			case id := <-waiting:
				if !want[id] {
					t.Fatalf("unexpected or overlapping renewal for %s", id)
				}
				delete(want, id)
			case <-deadline.C:
				t.Fatalf("unblocked leases still waiting while RPC slots were available: %v", want)
			}
		}
	}
	want := make(map[string]bool)
	for i := walUploadConcurrency; i < jobs; i++ {
		want[fmt.Sprintf("lease-%03d", i)] = true
	}
	await(want)
	// When a WAL lock is released, retry promptly rather than losing an
	// entire renewal interval (five seconds here).
	uploads[0]()
	uploads = uploads[1:]
	await(map[string]bool{"lease-000": true})
}
