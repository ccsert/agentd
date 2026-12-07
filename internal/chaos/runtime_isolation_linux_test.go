package chaos_test

import (
	"errors"
	"runtime"
	"sync"
	"testing"
	"time"
	"unsafe"

	"golang.org/x/sys/unix"
)

func chaosTreeReaper(t *testing.T) func(int) {
	t.Helper()
	// Container PID 1 may leave killed descendants as zombies. Adopt only
	// this test's grandchild and wait for its specific PID.
	var previous int32
	var pin runtime.Pinner
	pin.Pin(&previous)
	defer pin.Unpin()
	if err := unix.Prctl(unix.PR_GET_CHILD_SUBREAPER, uintptr(unsafe.Pointer(&previous)), 0, 0, 0); err != nil {
		t.Fatal(err)
	}
	if err := unix.Prctl(unix.PR_SET_CHILD_SUBREAPER, 1, 0, 0, 0); err != nil {
		t.Fatal(err)
	}

	stop := make(chan struct{})
	var wg sync.WaitGroup
	t.Cleanup(func() {
		close(stop)
		wg.Wait()
		if err := unix.Prctl(unix.PR_SET_CHILD_SUBREAPER, uintptr(previous), 0, 0, 0); err != nil {
			t.Errorf("restore child subreaper: %v", err)
		}
	})
	return func(pid int) {
		wg.Go(func() {
			ticker := time.NewTicker(5 * time.Millisecond)
			defer ticker.Stop()
			for {
				waited, err := unix.Wait4(pid, nil, unix.WNOHANG, nil)
				if waited == pid {
					return
				}
				if err != nil && !errors.Is(err, unix.ECHILD) && !errors.Is(err, unix.EINTR) {
					t.Errorf("reap grandchild PID %d: %v", pid, err)
					return
				}
				select {
				case <-stop:
					return
				case <-ticker.C:
				}
			}
		})
	}
}
