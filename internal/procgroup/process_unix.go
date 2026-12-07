//go:build !windows

package procgroup

import (
	"errors"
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
func Terminate(cmd *exec.Cmd, grace time.Duration) agentdv1.CleanupState {
	if cmd == nil || cmd.Process == nil {
		return agentdv1.CleanupState_CLEANUP_STATE_CONFIRMED
	}
	pgid, err := syscall.Getpgid(cmd.Process.Pid)
	if err != nil {
		// If the group leader was already reaped (ESRCH), Setpgid guarantees its
		// PID is still the process group ID for any surviving descendants.
		if !errors.Is(err, syscall.ESRCH) {
			_ = cmd.Process.Kill()
			return agentdv1.CleanupState_CLEANUP_STATE_UNKNOWN
		}
		pgid = cmd.Process.Pid
	}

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
		time.Sleep(25 * time.Millisecond)
	}

	_ = syscall.Kill(-pgid, syscall.SIGKILL)
	time.Sleep(50 * time.Millisecond)
	if errors.Is(syscall.Kill(-pgid, 0), syscall.ESRCH) {
		return agentdv1.CleanupState_CLEANUP_STATE_CONFIRMED
	}
	return agentdv1.CleanupState_CLEANUP_STATE_TIMEOUT
}
