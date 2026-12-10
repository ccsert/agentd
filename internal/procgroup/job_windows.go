package procgroup

import (
	"errors"
	"fmt"
	"os"
	"os/exec"
	"runtime"
	"sync"
	"time"
	"unsafe"

	agentdv1 "agentd.dev/agentd/sdk/go/agentd/v1"
	"golang.org/x/sys/windows"
)

var (
	jobsMu sync.Mutex
	jobs   = make(map[int]trackedJob)
)

type trackedJob struct {
	handle  windows.Handle
	leader  windows.Handle // Keep the PID reserved until the job is cleaned up.
	process *os.Process    // Distinguish an old Cmd from one that reused its PID.
}

func (job trackedJob) close() {
	windows.CloseHandle(job.handle)
	windows.CloseHandle(job.leader)
}

// Assign puts the started process in a job that terminates its members when
// the last job handle closes. Call it immediately after Start, before Wait.
func Assign(cmd *exec.Cmd) error {
	if cmd == nil || cmd.Process == nil {
		return errors.New("assign Windows job: command has not started")
	}
	if cmd.ProcessState != nil {
		return nil
	}
	process := cmd.Process
	pid := process.Pid
	jobsMu.Lock()
	defer jobsMu.Unlock()
	if jobs[pid].process == process {
		return nil
	}

	var assignErr error
	// Keep the original process handle alive across OpenProcess to prevent a
	// concurrent Wait from releasing the PID before the lookup.
	err := process.WithHandle(func(handle uintptr) {
		assignErr = assignJob(process, windows.Handle(handle))
	})
	if errors.Is(err, os.ErrProcessDone) || (err != nil && processHasExited(pid)) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("assign Windows job to PID %d: %w", pid, err)
	}
	return assignErr
}

// assignJob requires jobsMu.
func assignJob(process *os.Process, original windows.Handle) error {
	pid := process.Pid
	if waitProcess(original, 0) == agentdv1.CleanupState_CLEANUP_STATE_CONFIRMED {
		return nil
	}
	const access = windows.PROCESS_SET_QUOTA | windows.PROCESS_TERMINATE |
		windows.SYNCHRONIZE | windows.PROCESS_QUERY_LIMITED_INFORMATION
	child, err := windows.OpenProcess(access, false, uint32(pid))
	if err != nil {
		if waitProcess(original, 0) == agentdv1.CleanupState_CLEANUP_STATE_CONFIRMED {
			return nil
		}
		return fmt.Errorf("open PID %d for Windows job assignment: %w", pid, err)
	}
	defer windows.CloseHandle(child)

	job, err := newJob()
	if err != nil {
		return err
	}
	current := windows.CurrentProcess()
	var leader windows.Handle
	if err := windows.DuplicateHandle(current, child, current, &leader, windows.SYNCHRONIZE, false, 0); err != nil {
		windows.CloseHandle(job)
		return fmt.Errorf("retain Windows process handle for PID %d: %w", pid, err)
	}
	tracked := trackedJob{handle: job, leader: leader, process: process}
	if err := windows.AssignProcessToJobObject(job, child); err != nil {
		tracked.close()
		if waitProcess(child, 0) == agentdv1.CleanupState_CLEANUP_STATE_CONFIRMED {
			return nil
		}
		return fmt.Errorf("assign PID %d to Windows job (the parent job may restrict nesting): %w", pid, err)
	}
	jobs[pid] = tracked
	return nil
}

func newJob() (windows.Handle, error) {
	job, err := windows.CreateJobObject(nil, nil)
	if err != nil {
		return 0, fmt.Errorf("create Windows job: %w", err)
	}
	var limits windows.JOBOBJECT_EXTENDED_LIMIT_INFORMATION
	limits.BasicLimitInformation.LimitFlags = windows.JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE
	// These x/sys wrappers take uintptr buffers. Pin them across the calls.
	var pin runtime.Pinner
	pin.Pin(&limits)
	defer pin.Unpin()
	if _, err := windows.SetInformationJobObject(job, windows.JobObjectExtendedLimitInformation,
		uintptr(unsafe.Pointer(&limits)), uint32(unsafe.Sizeof(limits))); err != nil {
		windows.CloseHandle(job)
		return 0, fmt.Errorf("set Windows job kill-on-close: %w", err)
	}
	return job, nil
}

// Release closes the job without waiting for its processes to exit. Use
// Terminate when the caller needs a verified cleanup state.
func Release(cmd *exec.Cmd) {
	if cmd != nil && cmd.Process != nil {
		if job := takeJob(cmd.Process); job.handle != 0 {
			job.close()
		}
	}
}

func takeJob(process *os.Process) trackedJob {
	jobsMu.Lock()
	defer jobsMu.Unlock()
	job := jobs[process.Pid]
	if job.process != process {
		return trackedJob{}
	}
	delete(jobs, process.Pid)
	return job
}

// Matches the Win32 JOBOBJECT_BASIC_ACCOUNTING_INFORMATION layout.
type jobAccounting struct {
	totalUserTime, totalKernelTime   int64
	periodUserTime, periodKernelTime int64
	pageFaults, totalProcesses       uint32
	activeProcesses, terminated      uint32
}

func waitJob(job windows.Handle, timeout time.Duration) agentdv1.CleanupState {
	var accounting jobAccounting
	var pin runtime.Pinner
	pin.Pin(&accounting)
	defer pin.Unpin()
	deadline := time.Now().Add(timeout)
	for {
		if err := windows.QueryInformationJobObject(job, windows.JobObjectBasicAccountingInformation,
			uintptr(unsafe.Pointer(&accounting)), uint32(unsafe.Sizeof(accounting)), nil); err != nil {
			return agentdv1.CleanupState_CLEANUP_STATE_UNKNOWN
		}
		if accounting.activeProcesses == 0 {
			return agentdv1.CleanupState_CLEANUP_STATE_CONFIRMED
		}
		remaining := time.Until(deadline)
		if remaining <= 0 {
			return agentdv1.CleanupState_CLEANUP_STATE_TIMEOUT
		}
		time.Sleep(min(10*time.Millisecond, remaining))
	}
}
