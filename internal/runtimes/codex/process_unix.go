//go:build !windows

package codex

import (
	"errors"
	"os/exec"
	"syscall"
	"time"

	agentdv1 "agentd.dev/agentd/sdk/go/agentd/v1"
)

func confirmGroupCleanup(cmd *exec.Cmd, state agentdv1.CleanupState, grace time.Duration) agentdv1.CleanupState {
	if cmd.Process.Pid <= 0 {
		return state
	}
	// Configure gave the leader its own group. If Wait already reaped it,
	// Getpgid cannot find the leader, but the group can still have members.
	group := -cmd.Process.Pid
	err := syscall.Kill(group, 0)
	if errors.Is(err, syscall.ESRCH) {
		return agentdv1.CleanupState_CLEANUP_STATE_CONFIRMED
	}
	if state == agentdv1.CleanupState_CLEANUP_STATE_UNKNOWN {
		_ = syscall.Kill(group, syscall.SIGTERM)
	}
	deadline := time.Now().Add(max(grace, 50*time.Millisecond))
	for time.Now().Before(deadline) {
		if errors.Is(syscall.Kill(group, 0), syscall.ESRCH) {
			return agentdv1.CleanupState_CLEANUP_STATE_CONFIRMED
		}
		time.Sleep(25 * time.Millisecond)
	}
	if err := syscall.Kill(group, syscall.SIGKILL); err != nil && !errors.Is(err, syscall.ESRCH) {
		return state
	}
	killDeadline := time.Now().Add(250 * time.Millisecond)
	for time.Now().Before(killDeadline) {
		if errors.Is(syscall.Kill(group, 0), syscall.ESRCH) {
			return agentdv1.CleanupState_CLEANUP_STATE_CONFIRMED
		}
		time.Sleep(25 * time.Millisecond)
	}
	return agentdv1.CleanupState_CLEANUP_STATE_TIMEOUT
}
