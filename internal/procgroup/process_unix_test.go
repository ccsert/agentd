//go:build !windows

package procgroup

import (
	"errors"
	"os"
	"os/exec"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	agentdv1 "agentd.dev/agentd/sdk/go/agentd/v1"
)

func TestTerminateReapedLeaderConfirmsCleanup(t *testing.T) {
	cmd := exec.Command(os.Args[0], "-test.run=^TestProcgroupHelperExit$")
	cmd.Env = append(os.Environ(), "AGENTD_PROCGROUP_HELPER=1")
	Configure(cmd)
	if err := cmd.Start(); err != nil {
		t.Fatalf("start helper: %v", err)
	}
	if err := cmd.Wait(); err != nil {
		t.Fatalf("wait helper: %v", err)
	}
	if got := Terminate(cmd, 200*time.Millisecond); got != agentdv1.CleanupState_CLEANUP_STATE_CONFIRMED {
		t.Fatalf("expected CLEANUP_STATE_CONFIRMED after reaped leader, got %v", got)
	}
}

func TestConfirmAfterWaitRequiresEmptyGroup(t *testing.T) {
	enableSubreaper(t)
	tree := startProcessTree(t, true)
	reapOrphan(t, tree)
	if err := tree.wait(t); err != nil {
		t.Fatal(err)
	}
	unknown := agentdv1.CleanupState_CLEANUP_STATE_UNKNOWN
	timeout := agentdv1.CleanupState_CLEANUP_STATE_TIMEOUT
	confirmed := agentdv1.CleanupState_CLEANUP_STATE_CONFIRMED
	for _, prior := range []agentdv1.CleanupState{unknown, timeout} {
		if got := ConfirmAfterWait(tree.leader, prior); got != prior {
			t.Fatalf("surviving descendant: got %v, want %v", got, prior)
		}
		assertProcessAlive(t, tree.grandchildPID)
	}
	if err := syscall.Kill(tree.grandchildPID, syscall.SIGKILL); err != nil {
		t.Fatal(err)
	}
	// Sending a signal does not synchronously reap the orphan. Establish
	// the empty-group precondition independently of the production deadline.
	deadline := time.Now().Add(3 * time.Second)
	for !errors.Is(syscall.Kill(tree.grandchildPID, 0), syscall.ESRCH) && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	assertProcessGone(t, tree.grandchildPID)
	if got := ConfirmAfterWait(tree.leader, unknown); got != confirmed {
		t.Fatalf("group gone after initial unknown result: %v", got)
	}
	if got := ConfirmAfterWait(tree.leader, timeout); got != confirmed {
		t.Fatalf("group gone after timeout: %v", got)
	}
}

func TestGroupExitNeedsExplicitAbsence(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		unknown := agentdv1.CleanupState_CLEANUP_STATE_UNKNOWN
		observations := []error{syscall.EPERM, syscall.EINTR, nil, syscall.ESRCH}
		got := confirmGroupExit(unknown, func() error {
			err := observations[0]
			observations = observations[1:]
			return err
		})
		if got != agentdv1.CleanupState_CLEANUP_STATE_CONFIRMED || len(observations) != 0 {
			t.Fatalf("expected confirmation only on ESRCH, got %v", got)
		}
		for _, prior := range []agentdv1.CleanupState{unknown, agentdv1.CleanupState_CLEANUP_STATE_TIMEOUT} {
			start := time.Now()
			got := confirmGroupExit(prior, func() error { return syscall.EPERM })
			if got != prior || time.Since(start) != 150*time.Millisecond {
				t.Fatalf("persistent EPERM: got %v after %v, want %v at deadline", got, time.Since(start), prior)
			}
		}
	})
}

func TestConfirmAfterWaitRejectsUnverifiedGroup(t *testing.T) {
	cmd := exec.Command(os.Args[0], "-test.run=^TestProcgroupHelperExit$")
	cmd.Env = append(os.Environ(), "AGENTD_PROCGROUP_HELPER=1", "GORACE=atexit_sleep_ms=0")
	if err := cmd.Run(); err != nil {
		t.Fatal(err)
	}
	timeout := agentdv1.CleanupState_CLEANUP_STATE_TIMEOUT
	if got := ConfirmAfterWait(cmd, timeout); got != timeout {
		t.Fatalf("ordinary process without an isolated group: %v", got)
	}
}

func TestTerminateReapsSurvivingGrandchild(t *testing.T) {
	enableSubreaper(t)
	tree := startProcessTree(t, false)
	reapOrphan(t, tree)
	assertProcessAlive(t, tree.leader.Process.Pid)
	assertProcessAlive(t, tree.grandchildPID)

	if got := Terminate(tree.leader, 300*time.Millisecond); got != agentdv1.CleanupState_CLEANUP_STATE_CONFIRMED {
		t.Errorf("terminate live leader and grandchild: %v", got)
	}
	_ = tree.wait(t)
	assertProcessGone(t, tree.leader.Process.Pid)
	assertProcessGone(t, tree.grandchildPID)
}

func TestTerminateReapedLeaderWithLiveGrandchild(t *testing.T) {
	enableSubreaper(t)
	tree := startProcessTree(t, true)
	reapOrphan(t, tree)
	if err := tree.wait(t); err != nil {
		t.Fatalf("reap leader before termination: %v", err)
	}
	assertProcessGone(t, tree.leader.Process.Pid)
	assertProcessAlive(t, tree.grandchildPID)

	if got := Terminate(tree.leader, 300*time.Millisecond); got != agentdv1.CleanupState_CLEANUP_STATE_CONFIRMED {
		t.Errorf("terminate grandchild after leader was reaped: %v", got)
	}
	assertProcessGone(t, tree.grandchildPID)
}

func assertProcessAlive(t *testing.T, pid int) {
	t.Helper()
	if err := syscall.Kill(pid, 0); err != nil {
		t.Fatalf("PID %d should be alive: %v", pid, err)
	}
}

func assertProcessGone(t *testing.T, pid int) {
	t.Helper()
	if err := syscall.Kill(pid, 0); !errors.Is(err, syscall.ESRCH) {
		t.Errorf("PID %d should be gone (ESRCH), got %v", pid, err)
	}
}

func TestProcgroupHelperExit(t *testing.T) {
	if os.Getenv("AGENTD_PROCGROUP_HELPER") != "1" {
		return
	}
	os.Exit(0)
}

func TestObserveExitKeepsLeaderPIDReserved(t *testing.T) {
	cmd := exec.Command(os.Args[0], "-test.run=^TestProcgroupHelperExit$")
	cmd.Env = append(os.Environ(), "AGENTD_PROCGROUP_HELPER=1", "GORACE=atexit_sleep_ms=0")
	Configure(cmd)
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	defer cmd.Wait()
	if err := ObserveExit(cmd); err != nil {
		t.Fatal(err)
	}
	assertProcessAlive(t, cmd.Process.Pid)
	Terminate(cmd, 0)
}
