//go:build !windows

package claude

import (
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"os/signal"
	"strconv"
	"syscall"
	"testing"
	"time"

	pb "agentd.dev/agentd/sdk/go/agentd/v1"
)

func TestClaudeCloseTerminatesDescendant(t *testing.T) {
	s := openFake(t, "process-tree", &pb.RunSpec{Prompt: "initial"}, nil, "")
	native := waitNative(t, s, "child_ready")
	var frame struct{ PID int }
	if err := json.Unmarshal([]byte(native.GetRawJson()), &frame); err != nil || frame.PID <= 0 {
		t.Fatalf("invalid child PID: %v, %v", frame, err)
	}
	pgid, err := syscall.Getpgid(frame.PID)
	if err != nil || pgid != s.cmd.Process.Pid {
		t.Fatalf("child is outside Claude's process group: %d, %v", pgid, err)
	}
	assertClosed(t, s, true, pb.RunState_RUN_STATE_CANCELLED, pb.FailureCode_FAILURE_CODE_CANCELLED)
	if err := syscall.Kill(frame.PID, 0); err != syscall.ESRCH {
		t.Fatalf("Claude child survived Close: %v", err)
	}
}

func TestClaudeFakeChild(t *testing.T) {
	if os.Getenv("AGENTD_FAKE_CLAUDE_CHILD") != "1" {
		return
	}
	time.Sleep(30 * time.Second)
}

func (c fakeCLI) processTree() error {
	signals := make(chan os.Signal, 1)
	signal.Notify(signals, syscall.SIGTERM)
	defer signal.Stop(signals)
	child := exec.Command(os.Args[0], "-test.run=^TestClaudeFakeChild$")
	child.Env = append(os.Environ(), "AGENTD_FAKE_CLAUDE_CHILD=1")
	if err := child.Start(); err != nil {
		return err
	}
	c.emit(`{"type":"child_ready","pid":` + strconv.Itoa(child.Process.Pid) + `}`)
	select {
	case <-signals:
		// Reap the child here so the fixture also works without an init reaper.
		if err := child.Wait(); err == nil {
			return fmt.Errorf("child exited without a process-group signal")
		}
	case <-time.After(10 * time.Second):
		_ = child.Process.Kill()
		_ = child.Wait()
		return fmt.Errorf("Claude process group was not signalled")
	}
	return nil
}
