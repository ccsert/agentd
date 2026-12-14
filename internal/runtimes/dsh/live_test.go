package dsh

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"agentd.dev/agentd/internal/spi"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
)

func TestSDKLoopback(t *testing.T) {
	exe := os.Getenv("AGENTD_TEST_DSH_EXECUTABLE")
	if exe == "" {
		t.Skip("set AGENTD_TEST_DSH_EXECUTABLE for isolated DSH SDK integration")
	}
	var calls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/messages" {
			t.Errorf("unexpected request %s", r.URL.Path)
			w.WriteHeader(400)
			return
		}
		w.Header().Set("Content-Type", "text/event-stream")
		emit := func(kind, body string) { fmt.Fprintf(w, "event: %s\ndata: {\"type\":%q,%s}\n\n", kind, kind, body) }
		emit("message_start", `"message":{"type":"message","id":"msg_test","role":"assistant","content":[],"model":"deepseek-flash","usage":{"input_tokens":9,"output_tokens":0}}`)
		reason := "end_turn"
		if calls.Add(1) == 1 {
			reason = "tool_use"
			emit("content_block_start", `"index":0,"content_block":{"type":"tool_use","id":"call_1","name":"subagent","input":{}}`)
			emit("content_block_delta", `"index":0,"delta":{"type":"input_json_delta","partial_json":"{\"description\":\"check sample text\",\"prompt\":\"say hello\"}"}`)
		} else {
			emit("content_block_start", `"index":0,"content_block":{"type":"text","text":""}`)
			emit("content_block_delta", `"index":0,"delta":{"type":"text_delta","text":"hello"}`)
		}
		emit("content_block_stop", `"index":0`)
		emit("message_delta", `"delta":{"stop_reason":"`+reason+`","stop_sequence":null},"usage":{"output_tokens":4}`)
		emit("message_stop", `"ok":true`)
	}))
	defer server.Close()
	t.Setenv("HOME", t.TempDir())
	t.Setenv("DEEPSEEK_API_KEY", "local-fixture")
	t.Setenv("DEEPSEEK_BASE_URL", server.URL)
	req := spi.OpenRequest{Spec: &pb.RunSpec{Prompt: "delegate", ApprovalMode: "unattended"}, ResolvedWorkdir: t.TempDir(), SessionStoreDir: t.TempDir()}
	for round := 0; round < 2; round++ {
		ctx, cancel := context.WithTimeout(t.Context(), 25*time.Second)
		session, err := New(exe).OpenSession(ctx, req)
		if err != nil {
			cancel()
			t.Fatal(err)
		}
		defer session.Close(context.Background(), true)
		var linked, child, text, tool, usage bool
		for {
			select {
			case <-ctx.Done():
				cancel()
				t.Fatal("DSH did not finish")
			case rec, ok := <-session.Events():
				if !ok {
					cancel()
					t.Fatal("early termination")
				}
				ev := rec.GetSemanticEvent()
				linked = linked || ev.GetChildSessionId() != ""
				child = child || ev.GetText() == "hello" && len(rec.AgentPath) > 0
				text = text || ev.GetText() == "hello" && len(rec.AgentPath) == 0
				tool = tool || ev.GetToolCallId() == "call_1" && strings.Contains(ev.GetResultJson(), "subagent")
				ctl := rec.GetControlEvent()
				usage = usage || ctl.GetUsage().GetInputTokens() >= 9
				if ctl.GetKind() == pb.ControlEventKind_CONTROL_EVENT_KIND_TURN_ENDED {
					if ctl.RunState != pb.RunState_RUN_STATE_SUCCEEDED || !text || !usage || round == 0 && (!child || !linked || !tool) {
						cancel()
						t.Fatalf("round=%d state=%v linked=%t child=%t text=%t tool=%t usage=%t calls=%d", round, ctl.RunState, linked, child, text, tool, usage, calls.Load())
					}
					goto complete
				}
			}
		}
	complete:
		req.Spec.NativeSessionHandle = session.NativeSessionHandle()
		if session.Close(ctx, false) != pb.CleanupState_CLEANUP_STATE_CONFIRMED {
			cancel()
			t.Fatal("cleanup unconfirmed")
		}
		cancel()
	}
}
