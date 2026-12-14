package qoder

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"agentd.dev/agentd/internal/spi"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	"github.com/google/uuid"
)

func TestQoderProcess(t *testing.T) {
	mode := os.Getenv("AGENTD_QODER_FIXTURE")
	if mode == "" {
		return
	}
	if os.Args[len(os.Args)-1] == "--version" {
		fmt.Println("1.1.111")
		os.Exit(0)
	}
	input := bufio.NewScanner(os.Stdin)
	var id string
	output := json.NewEncoder(os.Stdout)
	emit := func(m object) {
		if id != "" {
			m["session_id"] = id
		}
		if err := output.Encode(m); err != nil {
			os.Exit(4)
		}
	}
	for input.Scan() {
		var f struct {
			Type    string
			ID      string `json:"session_id"`
			RID     string `json:"request_id"`
			Request struct {
				Type string
				Args []string `json:"worker_args"`
			}
			Response struct{ Response struct{ Behavior string } }
		}
		if json.Unmarshal(input.Bytes(), &f) != nil || f.ID != id {
			os.Exit(5)
		}
		var body object
		switch f.Type {
		case "control_request":
			switch f.Request.Type {
			case "daemon.initialize":
				body = object{"daemon_protocol_version": 2, "capabilities": []string{"multi_session_v2", "daemon_queries_v1"}}
				if mode == "wrongVersion" {
					body["daemon_protocol_version"] = 1
				}
			case "daemon.open_session":
				id = uuid.NewString()
				for i, arg := range f.Request.Args {
					if arg == "--resume" && mode != "mismatch" {
						id = f.Request.Args[i+1]
					}
				}
			case "initialize":
				body = object{"permissionMode": "default", "account": "private-fixture"}
				if mode == "permission" {
					body["permissionMode"] = "unexpected"
				}
			case "get_settings":
				body = object{"settings": "private-fixture"}
			case "interrupt":
				emit(object{"type": "result", "subtype": "error", "is_error": true})
				continue
			default:
				os.Exit(6)
			}
			emit(object{"type": "control_response", "response": object{"subtype": "success", "request_id": f.RID, "response": body}})
		case "user":
			if mode == "block" {
				continue
			}
			emit(object{"type": "control_request", "request_id": "repeat", "request": object{"subtype": "can_use_tool", "tool_name": "read", "input": object{"file": "example"}}})
		case "control_response":
			emit(object{"type": "result", "subtype": "success", "parent_tool_use_id": "child"})
			emit(object{"type": "assistant", "message": object{"content": []object{{"type": "text", "text": f.Response.Response.Behavior}, {"type": "tool_use", "name": "read", "id": "r1", "input": object{}}}}})
			emit(object{"type": "user", "message": object{"content": []object{{"type": "tool_result", "tool_use_id": "r1", "content": "receipt"}}}})
			emit(object{"type": "result", "subtype": "success"})
		}
	}
	os.Exit(0)
}
func fixture(t *testing.T, mode string) (*Driver, spi.OpenRequest) {
	t.Helper()
	d := New(os.Args[0])
	d.prefix = []string{"-test.run=^TestQoderProcess$", "--"}
	d.env = append(os.Environ(), "AGENTD_QODER_FIXTURE="+mode)
	req := spi.OpenRequest{ResolvedWorkdir: t.TempDir(), Spec: &pb.RunSpec{Prompt: "test", RunId: "run", SessionId: "session", ApprovalMode: "ask"}}
	return d, req
}
func TestQoderSession(t *testing.T) {
	for _, mode := range []string{"ask", "auto", "unattended"} {
		t.Run(mode, func(t *testing.T) {
			d, req := fixture(t, "ok")
			req.Spec.ApprovalMode = mode
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			s, err := d.OpenSession(ctx, req)
			if err != nil {
				t.Fatal(err)
			}
			defer s.Close(context.Background(), true)
			var previous string
			for round := 0; round < 2; round++ {
				if round > 0 {
					r, err := s.Deliver(ctx, "cmd", nil, &pb.DeliverInputCommand{InputId: "next", Content: "more"})
					if err != nil || !r.GetAccepted() {
						t.Fatal(r, err)
					}
				}
				gotText, receipt := "", ""
				for {
					select {
					case <-ctx.Done():
						t.Fatal(ctx.Err())
					case e, ok := <-s.Events():
						if !ok || strings.Contains(e.String(), "private-fixture") {
							t.Fatal("unexpected close or leaked private frame")
						}
						if a := e.GetSemanticEvent(); a != nil {
							if a.Kind == pb.SemanticEventKind_SEMANTIC_EVENT_KIND_ASSISTANT_TEXT_DELTA {
								gotText += a.Text
							}
							if a.ToolCallId == "r1" {
								receipt = a.ResultJson
							}
						}
						c := e.GetControlEvent()
						switch c.GetKind() {
						case pb.ControlEventKind_CONTROL_EVENT_KIND_INTERACTION_REQUESTED:
							id := c.Interaction.RequestId
							if mode != "ask" || id == previous {
								t.Fatal("unexpected approval")
							}
							previous = id
							answer := &pb.AnswerInteractionCommand{RequestId: id, Approved: true}
							if err := s.AnswerInteraction(ctx, answer); err != nil {
								t.Fatal(err)
							}
							if s.AnswerInteraction(ctx, answer) == nil {
								t.Fatal("accepted stale approval")
							}
						case pb.ControlEventKind_CONTROL_EVENT_KIND_TURN_ENDED:
							want := "allow"
							if mode == "unattended" {
								want = "deny"
							}
							if gotText != want || receipt != `"receipt"` || c.RunState != pb.RunState_RUN_STATE_SUCCEEDED {
								t.Fatal(gotText, receipt, c)
							}
							goto next
						}
					}
				}
			next:
			}
			if state := s.Close(ctx, false); state != pb.CleanupState_CLEANUP_STATE_CONFIRMED {
				t.Fatal(state)
			}
			req.Spec.NativeSessionHandle = s.NativeSessionHandle()
			req.Spec.Prompt = ""
			resumed, err := d.OpenSession(ctx, req)
			if err != nil {
				t.Fatal(err)
			}
			defer resumed.Close(context.Background(), true)
			if resumed.NativeSessionHandle() != s.NativeSessionHandle() {
				t.Fatal("wrong handle")
			}
		})
	}
}
func TestQoderCancel(t *testing.T) {
	d, req := fixture(t, "block")
	ctx, cancel := context.WithTimeout(t.Context(), 6*time.Second)
	defer cancel()
	s, err := d.OpenSession(ctx, req)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close(context.Background(), true)
	if err := s.Abort(ctx, "test"); err != nil {
		t.Fatal(err)
	}
	for {
		select {
		case e, ok := <-s.Events():
			if !ok {
				t.Fatal("early close")
			}
			if c := e.GetControlEvent(); c.GetKind() == pb.ControlEventKind_CONTROL_EVENT_KIND_TURN_ENDED {
				if c.RunState != pb.RunState_RUN_STATE_CANCELLED {
					t.Fatal(c)
				}
				return
			}
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
}
func TestFailedHandshake(t *testing.T) {
	for _, mode := range []string{"permission", "wrongVersion", "mismatch"} {
		d, req := fixture(t, mode)
		req.Spec.NativeSessionHandle = uuid.NewString()
		if s, err := d.OpenSession(t.Context(), req); err == nil {
			s.Close(t.Context(), true)
			t.Fatal(mode)
		}
	}
	for _, v := range []string{"1.1.80", "1.2.1-beta", "2.0.0", "1.2.-1", ""} {
		if compatible(v) {
			t.Fatal(v)
		}
	}
}
func TestNativeQoderSignedOut(t *testing.T) {
	exe := os.Getenv("AGENTD_TEST_QODER")
	if exe == "" {
		t.Skip("set AGENTD_TEST_QODER for isolated CLI check")
	}
	d := New(exe)
	home := t.TempDir()
	d.env = []string{"PATH=" + os.Getenv("PATH"), "HOME=" + home, "USERPROFILE=" + home, "CI=true", "HTTP_PROXY=http://127.0.0.1:1", "HTTPS_PROXY=http://127.0.0.1:1"}
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	s, err := d.OpenSession(ctx, spi.OpenRequest{ResolvedWorkdir: t.TempDir(), Spec: &pb.RunSpec{}})
	if err == nil {
		s.Close(ctx, true)
		t.Fatal("signed-out test requires an isolated CLI with no account")
	}
	var e *spi.StartupError
	if !errors.As(err, &e) || e.Code != pb.FailureCode_FAILURE_CODE_AUTH_EXPIRED {
		t.Fatalf("expected login refusal after opening the daemon: %v", err)
	}
}
