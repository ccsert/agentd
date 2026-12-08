//go:build windows

package procgroup

import (
	"errors"
	"os"
	"os/exec"
	"syscall"
	"time"

	agentdv1 "agentd.dev/agentd/sdk/go/agentd/v1"
	"golang.org/x/sys/windows"
)

const minimumExitWait = 200 * time.Millisecond

// Configure creates a new console process group for best-effort CTRL+BREAK.
// Call Assign immediately after Start to track the process tree.
func Configure(cmd *exec.Cmd) {
	cmd.SysProcAttr = &syscall.SysProcAttr{CreationFlags: syscall.CREATE_NEW_PROCESS_GROUP}
}

// Terminate stops and verifies the job's processes, or just the leader when
// there is no tracked job.
func Terminate(cmd *exec.Cmd, grace time.Duration) agentdv1.CleanupState {
	if cmd == nil || cmd.Process == nil {
		return agentdv1.CleanupState_CLEANUP_STATE_CONFIRMED
	}
	if job := takeJob(cmd.Process); job.handle != 0 {
		defer job.close()
		return terminateJob(job.handle, uint32(cmd.Process.Pid), grace)
	}
	return terminateProcess(cmd.Process, max(grace, minimumExitWait))
}

func terminateJob(job windows.Handle, pid uint32, grace time.Duration) agentdv1.CleanupState {
	state := waitJob(job, 0)
	if state != agentdv1.CleanupState_CLEANUP_STATE_TIMEOUT {
		return state
	}
	if grace > 0 && windows.GenerateConsoleCtrlEvent(windows.CTRL_BREAK_EVENT, pid) == nil {
		state = waitJob(job, grace)
		if state != agentdv1.CleanupState_CLEANUP_STATE_TIMEOUT {
			return state
		}
	}
	if err := windows.TerminateJobObject(job, 1); err != nil {
		return agentdv1.CleanupState_CLEANUP_STATE_UNKNOWN
	}
	return waitJob(job, max(grace, minimumExitWait))
}

func terminateProcess(process *os.Process, timeout time.Duration) agentdv1.CleanupState {
	var state agentdv1.CleanupState
	err := process.WithHandle(func(handle uintptr) {
		killErr := process.Kill()
		state = waitProcess(windows.Handle(handle), timeout)
		if killErr != nil && state != agentdv1.CleanupState_CLEANUP_STATE_CONFIRMED {
			state = agentdv1.CleanupState_CLEANUP_STATE_UNKNOWN
		}
	})
	if err == nil {
		return state
	}
	if errors.Is(err, os.ErrProcessDone) {
		return agentdv1.CleanupState_CLEANUP_STATE_CONFIRMED
	}
	// Go's Wait releases the handle. A PID lookup can still confirm exit,
	// but using it to kill could affect an unrelated process after PID reuse.
	if processHasExited(process.Pid) {
		return agentdv1.CleanupState_CLEANUP_STATE_CONFIRMED
	}
	return agentdv1.CleanupState_CLEANUP_STATE_UNKNOWN
}

func processHasExited(pid int) bool {
	handle, err := windows.OpenProcess(windows.SYNCHRONIZE, false, uint32(pid))
	if err != nil {
		return errors.Is(err, windows.ERROR_INVALID_PARAMETER)
	}
	defer windows.CloseHandle(handle)
	return waitProcess(handle, 0) == agentdv1.CleanupState_CLEANUP_STATE_CONFIRMED
}

func waitProcess(handle windows.Handle, timeout time.Duration) agentdv1.CleanupState {
	const maxFiniteWait = time.Duration(windows.INFINITE-1) * time.Millisecond
	ms := uint32((min(timeout, maxFiniteWait) + time.Millisecond - 1) / time.Millisecond)
	event, err := windows.WaitForSingleObject(handle, ms)
	if err == nil {
		switch event {
		case windows.WAIT_OBJECT_0:
			return agentdv1.CleanupState_CLEANUP_STATE_CONFIRMED
		case uint32(windows.WAIT_TIMEOUT):
			return agentdv1.CleanupState_CLEANUP_STATE_TIMEOUT
		}
	}
	return agentdv1.CleanupState_CLEANUP_STATE_UNKNOWN
}

func openExecutable(path string) (*os.File, error) { return os.Open(path) }

// ConfirmAfterWait preserves the cleanup result obtained from the job handle.
func ConfirmAfterWait(_ *exec.Cmd, cleanup agentdv1.CleanupState) agentdv1.CleanupState {
	return cleanup
}

// TerminateOnExit uses job accounting to wait for the Windows process tree.
func TerminateOnExit(cmd *exec.Cmd, grace time.Duration, _ <-chan struct{}) agentdv1.CleanupState {
	return Terminate(cmd, grace)
}
