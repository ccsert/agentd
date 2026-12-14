package qwen

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"agentd.dev/agentd/internal/spi"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	"github.com/google/uuid"
)

func turn(t *testing.T, s spi.RuntimeSession, want string) string {
	t.Helper()
	timer := time.NewTimer(12 * time.Second)
	defer timer.Stop()
	var output strings.Builder
	discovered, called, completed, approved := false, false, false, false
	var callID string
	for {
		select {
		case <-timer.C:
			t.Fatal("Qwen SDK result timeout")
		case ev, ok := <-s.Events():
			if !ok {
				t.Fatal("closed before result")
			}
			if f := ev.GetNativeFrame(); f != nil {
				if strings.Contains(f.RawJson, "fixture-token") {
					t.Fatal("MCP credential in record")
				}
				if f.FrameType == "system" && strings.Contains(f.RawJson, "mcp__stdio__stdio_echo") && strings.Contains(f.RawJson, "mcp__http__http_echo") && strings.Count(f.RawJson, `"status":"connected"`) >= 2 {
					discovered = true
				}
			}
			if e := ev.GetSemanticEvent(); e != nil {
				switch e.Kind {
				case pb.SemanticEventKind_SEMANTIC_EVENT_KIND_TOOL_CALL_STARTED:
					t.Logf("tool start %q", e.ToolName)
					called = e.ToolName == "mcp__"+want+"__"+want+"_echo"
					callID = e.ToolCallId
				case pb.SemanticEventKind_SEMANTIC_EVENT_KIND_TOOL_CALL_COMPLETED:
					t.Logf("tool result %.200s", e.ResultJson)
					completed = !e.IsError && callID != "" && callID == e.ToolCallId && strings.Contains(e.ResultJson, "fixture-receipt-"+want+"_echo")
				}
			}
			if i := ev.GetControlEvent().GetInteraction(); i != nil && ev.GetControlEvent().Kind == pb.ControlEventKind_CONTROL_EVENT_KIND_INTERACTION_REQUESTED {
				t.Logf("permission %q", i.Prompt)
				approved = true
				if i.Prompt != "mcp__"+want+"__"+want+"_echo {}" {
					t.Fatal("unexpected request")
				}
				if err := s.AnswerInteraction(t.Context(), &pb.AnswerInteractionCommand{RequestId: i.RequestId, Approved: true}); err != nil {
					t.Fatal(err)
				}
			}
			if ev.GetSemanticEvent().GetKind() == pb.SemanticEventKind_SEMANTIC_EVENT_KIND_ASSISTANT_TEXT_DELTA {
				output.WriteString(ev.GetSemanticEvent().Text)
			}
			if c := ev.GetControlEvent(); c.GetKind() == pb.ControlEventKind_CONTROL_EVENT_KIND_TURN_ENDED {
				if c.RunState != pb.RunState_RUN_STATE_SUCCEEDED {
					t.Fatalf("unexpected outcome: %v", c)
				}
				if !called || !completed || !approved {
					t.Fatalf("missing tool call or receipt: %v, %v", called, completed)
				}
				if !discovered {
					t.Fatal("missing MCP tools in Qwen system/init")
				}
				return output.String()
			}
		}
	}
}

func TestNativeQwen(t *testing.T) {
	path := os.Getenv("AGENTD_TEST_NATIVE_QWEN")
	if path == "" {
		t.Skip("set AGENTD_TEST_NATIVE_QWEN to Qwen Code 0.28.0 executable")
	}
	slow := make(chan struct{}, 1)
	endpoint := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Tools    json.RawMessage
			Stream   bool
			Messages []struct {
				Role    string
				Content json.RawMessage
			}
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil || len(req.Messages) == 0 {
			http.Error(w, "missing messages", 400)
			return
		}
		answer := "ok"
		for _, m := range req.Messages {
			if m.Role == "user" && strings.Contains(string(m.Content), "marker-alpha") {
				answer = "history-ok"
			}
		}
		last := req.Messages[len(req.Messages)-1]
		if req.Stream && (strings.Contains(string(req.Tools), "tool_search") || strings.Contains(string(req.Tools), "mcp__http__http_echo")) {
			if last.Role == "user" {
				if strings.Contains(string(last.Content), "marker-slow") {
					select {
					case slow <- struct{}{}:
					default:
					}
					select {
					case <-r.Context().Done():
					case <-time.After(6 * time.Second):
					}
					return
				}
				name := "mcp__http__http_echo"
				if strings.Contains(string(last.Content), "marker-beta") {
					name = "mcp__stdio__stdio_echo"
				}
				w.Header().Set("Content-Type", "text/event-stream")
				fmt.Fprintf(w, `data: {"id":"abc","object":"chat.completion.chunk","model":"gpt-5.1","choices":[{"index":0,"delta":{"role":"assistant","tool_calls":[{"index":0,"id":"call_%s","type":"function","function":{"name":"%s","arguments":"{}"}}]},"finish_reason":null}]}

data: {"id":"abc","object":"chat.completion.chunk","model":"gpt-5.1","choices":[{"index":0,"delta":{},"finish_reason":"tool_calls"}]}

data: [DONE]

`, uuid.NewString(), name)
				return
			}
			if last.Role != "tool" || !strings.Contains(string(last.Content), "fixture-receipt") {
				t.Errorf("missing receipt: %q %.200s", last.Role, last.Content)
			}
		}
		if !req.Stream {
			w.Header().Set("Content-Type", "application/json")
			fmt.Fprintf(w, `{"id":"abc","object":"chat.completion","model":"gpt-5.1","choices":[{"index":0,"message":{"role":"assistant","content":"%s"},"finish_reason":"stop"}]}`, answer)
			return
		}
		w.Header().Set("Content-Type", "text/event-stream")
		fmt.Fprintf(w, `data: {"id":"abc","object":"chat.completion.chunk","model":"gpt-5.1","choices":[{"index":0,"delta":{"role":"assistant","content":"%s"},"finish_reason":null}]}

data: {"id":"abc","object":"chat.completion.chunk","model":"gpt-5.1","choices":[{"index":0,"delta":{},"finish_reason":"stop"}],"usage":{"prompt_tokens":50,"completion_tokens":10,"total_tokens":60}}

data: [DONE]

`, answer)
	}))
	defer endpoint.Close()
	home := t.TempDir()
	d := New(path)
	d.environment = []string{"PATH=" + os.Getenv("PATH"), "HOME=" + home, "USERPROFILE=" + home, "XDG_CONFIG_HOME=" + home, "OPENAI_API_KEY=fixture", "OPENAI_BASE_URL=" + endpoint.URL + "/v1", "OPENAI_MODEL=gpt-5.1", "NO_COLOR=1", "NO_PROXY=*"}
	req := spi.OpenRequest{ResolvedWorkdir: t.TempDir(), Spec: &pb.RunSpec{Prompt: "marker-alpha", Model: "gpt-5.1", ApprovalMode: "ask"}}
	mcp := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer fixture-token" {
			w.WriteHeader(401)
			return
		}
		if r.Method != "POST" {
			w.WriteHeader(405)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		fixtureRPC(r.Body, w, "http_echo")
	}))
	defer mcp.Close()
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	req.Spec.McpServers = []*pb.McpServerSpec{{Name: "stdio", Transport: "stdio", Command: exe, Args: []string{"-test.run=^TestStdioFixture$"}, Env: map[string]string{"QWEN_STDIO_FIXTURE": "yes"}}, {Name: "http", Transport: "http", Endpoint: mcp.URL, BearerToken: "fixture-token"}}
	for n := 0; n < 2; n++ {
		s, err := d.OpenSession(t.Context(), req)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { s.Close(context.Background(), true) })
		if got := turn(t, s, "http"); got != "history-ok" {
			t.Fatalf("open %d missing history: %q", n, got)
		}
		r, err := s.Deliver(t.Context(), "second", nil, &pb.DeliverInputCommand{Mode: pb.DeliveryMode_DELIVERY_MODE_AFTER_TURN, Content: "marker-beta"})
		if err != nil || !r.Accepted {
			t.Fatalf("delivery %v %v", r, err)
		}
		if got := turn(t, s, "stdio"); got != "history-ok" {
			t.Fatal(got)
		}
		if n == 1 {
			r, err = s.Deliver(t.Context(), "cancel-me", nil, &pb.DeliverInputCommand{Mode: pb.DeliveryMode_DELIVERY_MODE_WHEN_IDLE, Content: "marker-slow"})
			if err != nil || !r.Accepted {
				t.Fatalf("slow delivery: %v %v", r, err)
			}
			select {
			case <-slow:
			case <-time.After(5 * time.Second):
				t.Fatal("slow turn did not reach the model")
			}
			if err := s.Abort(t.Context(), "test"); err != nil {
				t.Fatal(err)
			}
			deadline := time.After(7 * time.Second)
			var interrupted bool
			for !interrupted {
				select {
				case <-deadline:
					t.Fatal("interrupt did not end the turn")
				case ev, ok := <-s.Events():
					if !ok {
						t.Fatal("session closed on interrupt")
					}
					if c := ev.GetControlEvent(); c.GetKind() == pb.ControlEventKind_CONTROL_EVENT_KIND_TURN_ENDED {
						if c.RunState != pb.RunState_RUN_STATE_CANCELLED {
							t.Fatalf("expected cancellation: %v", c)
						}
						interrupted = true
					}
				}
			}
		}
		req.Spec.Prompt = "marker-resume"
		req.Spec.NativeSessionHandle = s.NativeSessionHandle()
		if state := s.Close(t.Context(), false); state != pb.CleanupState_CLEANUP_STATE_CONFIRMED {
			t.Fatal(state)
		}
	}
}

func fixtureRPC(r io.Reader, w io.Writer, name string) bool {
	var req struct {
		ID     json.RawMessage
		Method string
	}
	if json.NewDecoder(r).Decode(&req) != nil {
		return false
	}
	if req.ID == nil {
		return true
	}
	result := map[string]any{}
	switch req.Method {
	case "initialize":
		result = map[string]any{"protocolVersion": "2025-03-26", "capabilities": map[string]any{"tools": map[string]any{}}, "serverInfo": map[string]any{"name": name, "version": "1.0.0"}}
	case "tools/call":
		result["content"] = []any{map[string]string{"type": "text", "text": "fixture-receipt-" + name}}
	case "tools/list":
		result["tools"] = []any{map[string]any{"name": name, "description": "Local fixture", "inputSchema": map[string]any{"type": "object", "properties": map[string]any{}}}}
	}
	return json.NewEncoder(w).Encode(map[string]any{"jsonrpc": "2.0", "id": req.ID, "result": result}) == nil
}
func TestStdioFixture(t *testing.T) {
	if os.Getenv("QWEN_STDIO_FIXTURE") == "" {
		return
	}
	sc := bufio.NewScanner(os.Stdin)
	for sc.Scan() {
		if !fixtureRPC(strings.NewReader(sc.Text()), os.Stdout, "stdio_echo") {
			os.Exit(1)
		}
	}
	os.Exit(0)
}
