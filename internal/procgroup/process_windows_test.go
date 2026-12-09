//go:build windows

package procgroup

import (
	"testing"
	"time"

	agentdv1 "agentd.dev/agentd/sdk/go/agentd/v1"
	"golang.org/x/sys/windows"
)

func TestTerminateReapsWindowsJob(t *testing.T) {
	for _, scenario := range []struct {
		name        string
		leaderExits bool
	}{
		{name: "live leader"},
		{name: "reaped leader", leaderExits: true},
	} {
		t.Run(scenario.name, func(t *testing.T) {
			tree := startProcessTree(t, scenario.leaderExits)
			grandchild := observeLiveProcess(t, tree.grandchildPID)
			if scenario.leaderExits {
				if err := tree.wait(t); err != nil {
					t.Fatalf("reap leader before termination: %v", err)
				}
			}

			// Force the job path without CTRL+BREAK so a console signal cannot
			// satisfy the test by terminating the grandchild independently.
			for range 2 {
				if got := Terminate(tree.leader, 0); got != agentdv1.CleanupState_CLEANUP_STATE_CONFIRMED {
					t.Fatalf("terminate Windows job: %v", got)
				}
			}
			_ = tree.wait(t)
			if got := waitProcess(grandchild, 3*time.Second); got != agentdv1.CleanupState_CLEANUP_STATE_CONFIRMED {
				t.Errorf("grandchild still active after job cleanup: %v", got)
			}
		})
	}
}

func TestReleaseKillsWindowsJobOnClose(t *testing.T) {
	tree := startProcessTree(t, false)
	grandchild := observeLiveProcess(t, tree.grandchildPID)
	Release(tree.leader)
	Release(tree.leader)
	if got := waitProcess(grandchild, 3*time.Second); got != agentdv1.CleanupState_CLEANUP_STATE_CONFIRMED {
		t.Errorf("grandchild still active after last job handle closed: %v", got)
	}
	_ = tree.wait(t)
}

func TestTerminateWindowsWithoutJob(t *testing.T) {
	cmd := treeHelper(t.Context(), "grandchild")
	Configure(cmd)
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() {
		if cmd.ProcessState == nil {
			_ = cmd.Process.Kill()
			_ = cmd.Wait()
		}
	}()
	leader := observeLiveProcess(t, cmd.Process.Pid)
	if got := Terminate(cmd, 0); got != agentdv1.CleanupState_CLEANUP_STATE_CONFIRMED {
		t.Fatalf("terminate Windows process without a job: %v", got)
	}
	_ = cmd.Wait()
	if got := Terminate(cmd, 0); got != agentdv1.CleanupState_CLEANUP_STATE_CONFIRMED {
		t.Errorf("terminate reaped Windows process without a job: %v", got)
	}
	if got := waitProcess(leader, 3*time.Second); got != agentdv1.CleanupState_CLEANUP_STATE_CONFIRMED {
		t.Errorf("untracked process still active: %v", got)
	}
	if err := Assign(cmd); err != nil {
		t.Errorf("assign reaped Windows process: %v", err)
	}
}

func observeLiveProcess(t *testing.T, pid int) windows.Handle {
	t.Helper()
	handle, err := windows.OpenProcess(windows.SYNCHRONIZE|windows.PROCESS_TERMINATE, false, uint32(pid))
	if err != nil {
		t.Fatalf("open PID %d: %v", pid, err)
	}
	t.Cleanup(func() {
		// The exact process handle also bounds leaks if job cleanup fails.
		if waitProcess(handle, 0) != agentdv1.CleanupState_CLEANUP_STATE_CONFIRMED {
			_ = windows.TerminateProcess(handle, 1)
		}
		windows.CloseHandle(handle)
	})
	if got := waitProcess(handle, 0); got != agentdv1.CleanupState_CLEANUP_STATE_TIMEOUT {
		t.Fatalf("PID %d should be alive: %v", pid, got)
	}
	return handle
}
