//go:build !windows

package procgroup

import (
	"errors"
	"os"
	"os/exec"
	"syscall"
	"time"

	agentdv1 "agentd.dev/agentd/sdk/go/agentd/v1"
)

// Configure places a spawned subprocess into its own Unix process group so
// termination cleanly reaps descendant shell and tool processes.
func Configure(cmd *exec.Cmd) {
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
}

// Assign is a no-op because Configure already isolates the process group.
func Assign(_ *exec.Cmd) error { return nil }

// Release is a no-op because Unix process groups have no handle to close.
func Release(_ *exec.Cmd) {}

// Terminate sends SIGTERM to the entire process group, waits up to grace, and
// escalates to SIGKILL if any descendant survives.
// Keep the leader unreaped until this method returns to reserve the group ID.
func Terminate(cmd *exec.Cmd, grace time.Duration) agentdv1.CleanupState {
	return TerminateOnExit(cmd, grace, nil)
}

// TerminateOnExit ends the grace period when the unreaped leader exits.
func TerminateOnExit(cmd *exec.Cmd, grace time.Duration, exited <-chan struct{}) agentdv1.CleanupState {
	if cmd == nil || cmd.Process == nil {
		return agentdv1.CleanupState_CLEANUP_STATE_CONFIRMED
	}
	if cmd.SysProcAttr == nil || !cmd.SysProcAttr.Setpgid || cmd.SysProcAttr.Pgid != 0 {
		return agentdv1.CleanupState_CLEANUP_STATE_UNKNOWN
	}
	pgid := cmd.Process.Pid

	if err := syscall.Kill(-pgid, syscall.SIGTERM); err != nil {
		if errors.Is(err, syscall.ESRCH) {
			return agentdv1.CleanupState_CLEANUP_STATE_CONFIRMED
		}
		return agentdv1.CleanupState_CLEANUP_STATE_UNKNOWN
	}
	deadline := time.Now().Add(grace)
	for time.Now().Before(deadline) {
		if errors.Is(syscall.Kill(-pgid, 0), syscall.ESRCH) {
			return agentdv1.CleanupState_CLEANUP_STATE_CONFIRMED
		}
		timer := time.NewTimer(min(25*time.Millisecond, time.Until(deadline)))
		select {
		case <-exited:
			timer.Stop()
			deadline = time.Now()
		case <-timer.C:
		}
	}

	_ = syscall.Kill(-pgid, syscall.SIGKILL)
	time.Sleep(50 * time.Millisecond)
	if errors.Is(syscall.Kill(-pgid, 0), syscall.ESRCH) {
		return agentdv1.CleanupState_CLEANUP_STATE_CONFIRMED
	}
	return agentdv1.CleanupState_CLEANUP_STATE_TIMEOUT
}

func openExecutable(path string) (*os.File, error) {
	return os.OpenFile(path, os.O_RDONLY|syscall.O_NONBLOCK, 0)
}

// ConfirmAfterWait checks whether reaping the leader removed the remaining
// group entry. Signal zero only probes existence, even if the ID was reused.
func ConfirmAfterWait(cmd *exec.Cmd, cleanup agentdv1.CleanupState) agentdv1.CleanupState {
	if cleanup == agentdv1.CleanupState_CLEANUP_STATE_TIMEOUT &&
		errors.Is(syscall.Kill(-cmd.Process.Pid, 0), syscall.ESRCH) {
		return agentdv1.CleanupState_CLEANUP_STATE_CONFIRMED
	}
	return cleanup
}
