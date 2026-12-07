//go:build !windows

package pi

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"os/signal"
	"syscall"
	"testing"
	"time"

	pb "agentd.dev/agentd/sdk/go/agentd/v1"
)

func TestCloseReapsPiProcessTree(t *testing.T) {
	s := openFake(t, "tree", &pb.RunSpec{Prompt: "hold"})
	for rec := range drain(t, s.Events()) {
		native := rec.GetNativeFrame()
		if native.GetFrameType() != "child_ready" {
			continue
		}
		var frame struct{ PID int }
		if err := json.Unmarshal([]byte(native.GetRawJson()), &frame); err != nil || frame.PID <= 0 {
			t.Fatalf("invalid descendant frame: %v, %v", frame, err)
		}
		if state := s.Close(context.Background(), false); state != pb.CleanupState_CLEANUP_STATE_CONFIRMED {
			t.Fatalf("cleanup = %v", state)
		}
		if err := syscall.Kill(frame.PID, 0); !errors.Is(err, syscall.ESRCH) {
			t.Fatalf("Pi descendant survived: %v", err)
		}
		return
	}
	t.Fatal("Pi helper did not start a descendant")
}

func runTreeFixture() {
	signals := make(chan os.Signal, 1)
	signal.Notify(signals, syscall.SIGTERM)
	defer signal.Stop(signals)
	child := exec.Command(os.Args[0], "-test.run=^TestPiDescendantProcess$")
	child.Env = append(os.Environ(), "AGENTD_PI_TEST_DESCENDANT=1")
	if child.Start() != nil {
		os.Exit(20)
	}
	fmt.Printf("{\"type\":\"child_ready\",\"pid\":%d}\n", child.Process.Pid)
	select {
	case <-signals:
		// Reap here so the fixture also works without an init reaper.
		_ = child.Wait()
	case <-time.After(10 * time.Second):
		_ = child.Process.Kill()
		_ = child.Wait()
	}
}

func TestPiDescendantProcess(t *testing.T) {
	if os.Getenv("AGENTD_PI_TEST_DESCENDANT") == "1" {
		time.Sleep(20 * time.Second)
	}
}
