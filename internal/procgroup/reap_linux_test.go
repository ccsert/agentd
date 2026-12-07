package procgroup

import (
	"runtime"
	"testing"
	"time"
	"unsafe"

	"golang.org/x/sys/unix"
)

// Some container PID 1 processes do not reap orphans. Let the test process
// adopt and reap only the grandchild it started so Kill(pid, 0) reaches ESRCH.
func enableSubreaper(t *testing.T) {
	t.Helper()
	var previous int32
	var pin runtime.Pinner
	pin.Pin(&previous)
	defer pin.Unpin()
	if err := unix.Prctl(unix.PR_GET_CHILD_SUBREAPER, uintptr(unsafe.Pointer(&previous)), 0, 0, 0); err != nil {
		t.Fatalf("read child subreaper setting: %v", err)
	}
	if err := unix.Prctl(unix.PR_SET_CHILD_SUBREAPER, 1, 0, 0, 0); err != nil {
		t.Fatalf("enable child subreaper: %v", err)
	}
	t.Cleanup(func() {
		if err := unix.Prctl(unix.PR_SET_CHILD_SUBREAPER, uintptr(previous), 0, 0, 0); err != nil {
			t.Errorf("restore child subreaper setting: %v", err)
		}
	})
}

func reapOrphan(t *testing.T, tree *processTree) {
	t.Helper()
	stop := make(chan struct{})
	done := make(chan struct{})
	go func() {
		defer close(done)
		ticker := time.NewTicker(5 * time.Millisecond)
		defer ticker.Stop()
		for {
			pid, _ := unix.Wait4(tree.grandchildPID, nil, unix.WNOHANG, nil)
			if pid == tree.grandchildPID {
				return
			}
			select {
			case <-stop:
				return
			case <-ticker.C:
			}
		}
	}()
	t.Cleanup(func() {
		Terminate(tree.leader, 0)
		close(stop)
		<-done
	})
}
