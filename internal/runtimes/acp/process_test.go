package acp

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"

	pb "agentd.dev/agentd/sdk/go/agentd/v1"
)

func TestACPCloseDrainsBeforeReturning(t *testing.T) {
	s, reader := openFake(t, "queue", false, &pb.RunSpec{}, nil)
	reader.control(opened)
	// Keep both terminal records behind a full Events channel. Simulate the
	// kernel, which drains ready records without blocking once Close returns.
	n := cap(reader.events)
	for range n {
		s.records.append(&pb.RecordEnvelope{})
	}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	result := make(chan pb.CleanupState, 1)
	go func() { result <- s.Close(ctx, true) }()
	var total uint64
	for {
		s.records.mu.Lock()
		finished := s.records.finished
		total = s.records.seq
		s.records.mu.Unlock()
		if finished {
			break
		}
		select {
		case state := <-result:
			t.Fatalf("Close returned before pending records could be delivered: %s", state)
		case <-time.After(time.Millisecond):
		}
	}
	// Leave exactly enough space for all records, including any capability
	// updates from the handshake and the two tail records.
	for reader.seq+uint64(n) < total {
		if _, ok := reader.next(); !ok {
			t.Fatalf("stream closed after %d/%d records", reader.seq, total)
		}
	}
	if state := <-result; state != pb.CleanupState_CLEANUP_STATE_CONFIRMED {
		t.Fatalf("close with resumed consumer: %s", state)
	}
	for i := range n + 1 {
		select {
		case record, ok := <-reader.events:
			if ok != (i < n) {
				t.Fatalf("unexpected EOF position %d/%d", i, n)
			}
			if i == n-2 && record.GetControlEvent().GetKind() != terminal ||
				i == n-1 && record.GetControlEvent().GetKind() != closed {
				t.Fatalf("unexpected tail record %d: %v", i, record)
			}
		default:
			t.Fatalf("Close returned before record %d/%d or EOF was ready", i, n)
		}
	}
}

func TestACPCloseDeadlineStopsAbandonedForwarder(t *testing.T) {
	s, reader := openFake(t, "queue", false, &pb.RunSpec{}, nil)
	reader.control(opened)
	for range cap(reader.events) + 1 {
		s.records.append(&pb.RecordEnvelope{})
	}
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	if state := s.Close(ctx, true); state != pb.CleanupState_CLEANUP_STATE_TIMEOUT {
		t.Fatalf("unread records should prevent successful cleanup, got %s", state)
	}
	select {
	case <-s.finished:
	case <-time.After(3 * time.Second):
		t.Fatal("forwarder did not terminate after Close deadline")
	}
	if state := s.Close(t.Context(), true); state != pb.CleanupState_CLEANUP_STATE_TIMEOUT {
		t.Fatalf("second Close hid a drain timeout: %s", state)
	}
}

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
