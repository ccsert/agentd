package acp

import (
	"fmt"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"

	pb "agentd.dev/agentd/sdk/go/agentd/v1"
)

func TestACPStreamDiagnosticHelper(t *testing.T) {
	switch os.Getenv("AGENTD_TEST_ACP_BAD_FRAME") {
	case "oversized":
		fmt.Print(strings.Repeat("x", 11*1024*1024))
	case "malformed":
		fmt.Println("{private-payload")
	default:
		return
	}
	os.Exit(0)
}

func TestACPStreamFailureDiagnostics(t *testing.T) {
	for _, tc := range []struct{ mode, diagnostic string }{
		{"oversized", "exceeds the SDK scanner limit"},
		{"malformed", "invalid JSON-RPC frame"},
	} {
		t.Run(tc.mode, func(t *testing.T) {
			cmd := exec.Command(os.Args[0], "-test.run=^TestACPStreamDiagnosticHelper$")
			cmd.Env = append(os.Environ(), "AGENTD_TEST_ACP_BAD_FRAME="+tc.mode, "GORACE=atexit_sleep_ms=0")
			session, _, err := startSession(cmd, "", false, "", nil)
			if err != nil {
				t.Fatal(err)
			}
			timer := time.NewTimer(10 * time.Second)
			defer timer.Stop()
			for {
				select {
				case record, ok := <-session.Events():
					if !ok {
						t.Fatal("missing terminal event")
					}
					control := record.GetControlEvent()
					if control.GetKind() == pb.ControlEventKind_CONTROL_EVENT_KIND_RUN_TERMINAL {
						message := control.GetFailure().GetMessage()
						if !strings.Contains(message, tc.diagnostic) || strings.Contains(message, "private-payload") {
							t.Fatalf("unexpected diagnostic: %q", message)
						}
						return
					}
				case <-timer.C:
					t.Fatal("timed out waiting for terminal event")
				}
			}
		})
	}
}
