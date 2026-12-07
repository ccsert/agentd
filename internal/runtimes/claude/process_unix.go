//go:build !windows

package claude

import (
	"errors"
	"os/exec"
	"syscall"
	"time"

	"agentd.dev/agentd/internal/procgroup"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
)

func terminateClaudeGroup(cmd *exec.Cmd, grace time.Duration) pb.CleanupState {
	state := procgroup.Terminate(cmd, grace)
	if state != pb.CleanupState_CLEANUP_STATE_UNKNOWN {
		return state
	}
	// Wait can reap the group leader before cleanup. Setpgid makes its PID
	// the group ID, which remains valid while any descendants survive.
	group := -cmd.Process.Pid
	if err := syscall.Kill(group, syscall.SIGTERM); err != nil {
		if errors.Is(err, syscall.ESRCH) {
			return pb.CleanupState_CLEANUP_STATE_CONFIRMED
		}
		return pb.CleanupState_CLEANUP_STATE_UNKNOWN
	}
	deadline := time.Now().Add(grace)
	for time.Now().Before(deadline) {
		if errors.Is(syscall.Kill(group, 0), syscall.ESRCH) {
			return pb.CleanupState_CLEANUP_STATE_CONFIRMED
		}
		time.Sleep(25 * time.Millisecond)
	}
	_ = syscall.Kill(group, syscall.SIGKILL)
	time.Sleep(50 * time.Millisecond)
	if errors.Is(syscall.Kill(group, 0), syscall.ESRCH) {
		return pb.CleanupState_CLEANUP_STATE_CONFIRMED
	}
	return pb.CleanupState_CLEANUP_STATE_TIMEOUT
}
