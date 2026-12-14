package acp

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"agentd.dev/agentd/internal/spi"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

// The receipt is known only to the local MCP server until the actual tools/call.
// Never infer successful MCP from the generic Code Mode "execute" event alone.
func isolatedOpenCode(t *testing.T) *Driver {
	t.Helper()
	cli := os.Getenv("AGENTD_TEST_NATIVE_OPENCODE")
	if cli == "" {
		t.Skip("set AGENTD_TEST_NATIVE_OPENCODE to the absolute OpenCode v2 binary")
	}
	if !filepath.IsAbs(cli) {
		t.Fatal("expected absolute executable path")
	}
	home := t.TempDir()
	t.Setenv("HOME", home)
	t.Setenv("TMPDIR", home)
	for _, k := range []string{"XDG_CONFIG_HOME", "XDG_DATA_HOME", "XDG_STATE_HOME", "XDG_CACHE_HOME", "XDG_RUNTIME_DIR", "XDG_DATA_DIRS", "XDG_CONFIG_DIRS"} {
		t.Setenv(k, filepath.Join(home, k))
	}
	presets := BuiltinPresets()
	i := slices.IndexFunc(presets, func(s Spec) bool { return s.ID == "opencode" })
	if i < 0 {
		t.Fatal("missing OpenCode preset")
	}
	spec := presets[i]
	spec.Executable = cli
	for k, v := range map[string]string{
		"OPENCODE_DISABLE_AUTOUPDATE": "1", "OPENCODE_DISABLE_MODELS_FETCH": "1", "OPENCODE_DISABLE_DEFAULT_PLUGINS": "1",
		"OPENCODE_DISABLE_PROJECT_CONFIG": "1", "OPENCODE_DISABLE_LSP_DOWNLOAD": "1", "USERPROFILE": home,
		"HTTP_PROXY": "http://127.0.0.1:1", "HTTPS_PROXY": "http://127.0.0.1:1", "ALL_PROXY": "http://127.0.0.1:1",
		"NO_PROXY": "127.0.0.1,localhost",
	} {
		t.Setenv(k, v)
		spec.EnvAllowlist = append(spec.EnvAllowlist, k)
	}
	d := New(spec)
	version := d.probeVersion(t.Context(), cli)
	if !openCodeConfigV2(version) {
		t.Fatalf("expected OpenCode v2, got %q", version)
	}
	t.Log(version)
	return d
}

func TestNativeOpenCodeMCP(t *testing.T) {
	d := isolatedOpenCode(t)
	cwd := t.TempDir()
	id := nativeOpenCodeTurn(t, d, cwd, "", "auto", false)
	nativeOpenCodeTurn(t, d, cwd, id, "auto", false)
}

func TestNativeOpenCodeApproval(t *testing.T) {
	d := isolatedOpenCode(t)
	cwd := t.TempDir()
	id := nativeOpenCodeTurn(t, d, cwd, "", "ask", false)
	nativeOpenCodeTurn(t, d, cwd, id, "ask", false)
	nativeOpenCodeTurn(t, d, cwd, id, "ask", true)
}
func nativeOpenCodeTurn(t *testing.T, d *Driver, cwd, handle, mode string, deny bool) string {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	defer cancel()
	receipt := rand.Text()
	part := rand.Text()
	var calls, requests atomic.Int32
	server := mcp.NewServer(&mcp.Implementation{Name: "fixture", Version: "1"}, nil)
	if mode == "ask" {
		// Real gateways may advertise prompts alongside tools.
		server.AddPrompt(&mcp.Prompt{Name: "template"}, func(context.Context, *mcp.GetPromptRequest) (*mcp.GetPromptResult, error) {
			t.Error("unexpected upstream prompt access")
			return nil, fmt.Errorf("prompt should not be exposed")
		})
	}
	type query struct {
		PartNo string `json:"partNo"`
	}
	mcp.AddTool(server, &mcp.Tool{Name: "lab_parts-getPart", Description: "Read a sample part."}, func(_ context.Context, _ *mcp.CallToolRequest, q query) (*mcp.CallToolResult, any, error) {
		if q.PartNo != part {
			t.Error("wrong part number")
			return nil, nil, fmt.Errorf("wrong part")
		}
		calls.Add(1)
		return &mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{Text: receipt}}}, nil, nil
	})
	mux := http.NewServeMux()
	mux.Handle("/mcp", mcp.NewStreamableHTTPHandler(func(*http.Request) *mcp.Server { return server }, nil))
	mux.HandleFunc("/v1/chat/completions", openCodeChatFixture(t, part, receipt, &requests, deny))
	loopback := httptest.NewServer(mux)
	defer loopback.Close()
	s, err := d.OpenSession(ctx, spi.OpenRequest{Spec: &pb.RunSpec{
		Prompt: "Read a sample part and report the receipt.", Model: "sample", ApprovalMode: mode, UserQuestionsMode: "host", NativeSessionHandle: handle,
		ModelProvider: &pb.ModelProviderConfig{ProviderId: "fixture", BaseUrl: loopback.URL + "/v1", ApiKey: "fake", WireApi: pb.ModelWireAPI_MODEL_WIRE_API_OPENAI_CHAT},
		McpServers:    []*pb.McpServerSpec{{Name: "lab_parts", Transport: "http", Endpoint: loopback.URL + "/mcp", Locked: true}},
	}, ResolvedWorkdir: cwd, ScratchDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if cleanup := s.Close(context.Background(), true); cleanup != pb.CleanupState_CLEANUP_STATE_CONFIRMED {
			t.Errorf("OpenCode cleanup = %v", cleanup)
		}
	}()
	events := s.Events()
	var callID string
	var completed, approvalRequested bool
	var answer strings.Builder
	for {
		select {
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case r, ok := <-events:
			if !ok {
				t.Fatal("premature EOF")
			}
			if e := r.GetSemanticEvent(); e != nil {
				switch e.Kind {
				case pb.SemanticEventKind_SEMANTIC_EVENT_KIND_ASSISTANT_TEXT_DELTA:
					answer.WriteString(e.Text)
				case pb.SemanticEventKind_SEMANTIC_EVENT_KIND_TOOL_CALL_STARTED, pb.SemanticEventKind_SEMANTIC_EVENT_KIND_TOOL_CALL_DELTA:
					// The random part distinguishes this invocation from any cold-start replay.
					if e.ToolName == "execute" && strings.Contains(e.ArgumentsJson, part) {
						callID = e.ToolCallId
					}
				case pb.SemanticEventKind_SEMANTIC_EVENT_KIND_TOOL_CALL_COMPLETED:
					if callID != "" && e.ToolCallId == callID {
						if !deny && e.IsError || completed {
							t.Fatal("failed or duplicate execute completion")
						}
						completed = true
					}
				}
			}
			if c := r.GetControlEvent(); c != nil {
				if c.Kind == pb.ControlEventKind_CONTROL_EVENT_KIND_INTERACTION_REQUESTED {
					a := c.GetInteraction()
					if mode != "ask" || approvalRequested || a.GetKind() != "approval" || !strings.Contains(a.GetPrompt(), part) || !strings.Contains(a.GetPrompt(), "lab_parts-getPart") || calls.Load() != 0 {
						t.Fatalf("unexpected permission %v, calls=%d", a, calls.Load())
					}
					approvalRequested = true
					t.Logf("ask before tools/call: %q %v", a.GetPrompt(), a.GetOptions())
					if err := s.AnswerInteraction(ctx, &pb.AnswerInteractionCommand{RequestId: a.RequestId, Approved: !deny}); err != nil {
						t.Fatal(err)
					}
				}
				if c.GetFailure() != nil {
					t.Fatal(c.GetFailure())
				}
				if c.Kind == pb.ControlEventKind_CONTROL_EVENT_KIND_TURN_ENDED {
					if id := s.NativeSessionHandle(); id == "" || handle != "" && id != handle {
						t.Fatal("missing or changed OpenCode session handle")
					}
					if approvalRequested != (mode == "ask") {
						t.Fatalf("mode=%s approval=%t, calls=%d", mode, approvalRequested, calls.Load())
					}
					if deny {
						if calls.Load() != 0 || strings.Contains(answer.String(), receipt) {
							t.Fatal("denial did not stop MCP")
						}
						t.Log("denied before tools/call")
						return s.NativeSessionHandle()
					}
					if !completed || calls.Load() != 1 || requests.Load() != 3 || !strings.Contains(answer.String(), receipt) {
						t.Fatalf("resume=%t, completed=%t, calls=%d, requests=%d, receipt=%t", handle != "", completed, calls.Load(), requests.Load(), strings.Contains(answer.String(), receipt))
					}
					t.Logf("resume=%t, MCP getPart and receipt verified", handle != "")
					return s.NativeSessionHandle()
				}
			}
		}
	}
}

// Script the model's three requests independently of OpenCode's own session
// history. Every cold resume gets a new HTTP endpoint and unique tool values.
func openCodeChatFixture(t *testing.T, part, receipt string, requests *atomic.Int32, deny bool) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			Messages []struct {
				Role    string
				Content json.RawMessage
			}
			Tools []struct {
				Function struct{ Name string }
			}
			Stream bool
		}
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil || len(body.Messages) == 0 {
			http.Error(w, "no messages", 400)
			return
		}
		last := body.Messages[len(body.Messages)-1]
		var names []string
		for _, tool := range body.Tools {
			names = append(names, tool.Function.Name)
		}
		delta := map[string]any{"role": "assistant", "content": "Fixture"}
		reason := "stop"
		// OpenCode can issue auxiliary title requests with no tools.
		if len(names) > 0 {
			if !slices.Contains(names, "execute") || !body.Stream {
				t.Errorf("missing streaming Code Mode: %v", names)
			}
			var code string
			step := requests.Add(1)
			switch step {
			case 1:
				visible := false
				for _, msg := range body.Messages {
					if msg.Role == "system" && strings.Contains(string(msg.Content), "lab_parts") {
						visible = true
					}
				}
				t.Logf("MCP namespace visible=%t, top-level getPart=%t", visible, slices.Contains(names, "lab_parts-getPart"))
				if !visible {
					t.Error("MCP namespace missing from model catalog")
				}
				code = `return search({namespace: "lab_parts"})`
			case 2:
				if last.Role != "tool" || !strings.Contains(string(last.Content), "lab_parts-getPart") || !strings.Contains(string(last.Content), "partNo") {
					t.Errorf("missing MCP tool signature: %.300s", last.Content)
				}
				code = fmt.Sprintf(`return await tools.lab_parts["lab_parts-getPart"]({partNo:%q})`, part)
			case 3:
				if deny {
					delta["content"] = "declined"
					break
				}
				if last.Role != "tool" || !strings.Contains(string(last.Content), receipt) {
					t.Error("MCP receipt missing from model input")
				}
				delta["content"] = receipt
			default:
				t.Error("unexpected model request")
			}
			if code != "" {
				args, _ := json.Marshal(map[string]string{"code": code})
				call := map[string]any{"index": 0, "id": fmt.Sprintf("call_%s_%d", part, step), "type": "function",
					"function": map[string]string{"name": "execute", "arguments": string(args)}}
				delta = map[string]any{"role": "assistant", "tool_calls": []any{call}}
				reason = "tool_calls"
			}
		}
		w.Header().Set("Content-Type", "text/event-stream")
		for i, chunk := range []any{delta, map[string]any{}} {
			var finish any
			if i == 1 {
				finish = reason
			}
			data, _ := json.Marshal(map[string]any{"id": "chatcmpl-1", "model": "sample", "created": time.Now().Unix(), "object": "chat.completion.chunk", "choices": []any{map[string]any{"index": 0, "delta": chunk, "finish_reason": finish}}})
			fmt.Fprintf(w, "data: %s\n\n", data)
		}
		fmt.Fprint(w, "data: [DONE]\n\n")
	}
}
