package hooks

import (
	"context"
	"errors"
	"fmt"
	"os/exec"
	"testing"
	"time"

	"agentd.dev/agentd/internal/procgroup"
	"golang.org/x/sys/windows"
)

func waitHookProcessExit(pid uint32, timeout time.Duration) error {
	// The caller validates the PID. A reaped process can already be gone
	// when the hook returns. Any other lookup failure is inconclusive.
	handle, err := windows.OpenProcess(windows.SYNCHRONIZE, false, pid)
	if errors.Is(err, windows.ERROR_INVALID_PARAMETER) {
		return nil
	}
	if err != nil {
		return err
	}
	defer windows.CloseHandle(handle)
	ms := uint32(min(max(timeout.Milliseconds(), 0), int64(windows.INFINITE)-1))
	status, err := windows.WaitForSingleObject(handle, ms)
	switch {
	case err != nil:
		return err
	case status == windows.WAIT_OBJECT_0:
		return nil
	case status == uint32(windows.WAIT_TIMEOUT):
		return context.DeadlineExceeded
	default:
		return fmt.Errorf("unexpected process wait status %d", status)
	}
}

func TestStdioWindowsWaitRequiresExit(t *testing.T) {
	m := stdioManifest(t, "child", "")
	cmd := exec.CommandContext(t.Context(), m.Spec.Executable, m.Spec.Args...)
	procgroup.Configure(cmd)
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() {
		procgroup.Terminate(cmd, 0)
		_ = cmd.Wait()
	}()
	if err := procgroup.Assign(cmd); err != nil {
		t.Fatal(err)
	}
	pid := uint32(cmd.Process.Pid)
	if err := waitHookProcessExit(pid, 50*time.Millisecond); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("wait for live child = %v, want deadline exceeded", err)
	}
	procgroup.Terminate(cmd, 0)
	// cmd.Wait has not released the process handle yet. The PID remains
	// reserved and a second lookup must observe a signaled process.
	if err := waitHookProcessExit(pid, 3*time.Second); err != nil {
		t.Fatalf("wait for terminated child: %v", err)
	}
}
