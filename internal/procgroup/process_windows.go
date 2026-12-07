//go:build windows

package procgroup

import (
	"os/exec"
	"syscall"
	"time"

	agentdv1 "agentd.dev/agentd/sdk/go/agentd/v1"
)

// Configure isolates the spawned process on Windows.
func Configure(cmd *exec.Cmd) {
	cmd.SysProcAttr = &syscall.SysProcAttr{CreationFlags: syscall.CREATE_NEW_PROCESS_GROUP}
}

// Terminate stops the spawned Windows process.
func Terminate(cmd *exec.Cmd, _ time.Duration) agentdv1.CleanupState {
	if cmd == nil || cmd.Process == nil {
		return agentdv1.CleanupState_CLEANUP_STATE_CONFIRMED
	}
	if err := cmd.Process.Kill(); err != nil {
		return agentdv1.CleanupState_CLEANUP_STATE_UNKNOWN
	}
	return agentdv1.CleanupState_CLEANUP_STATE_CONFIRMED
}
