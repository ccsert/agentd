package claude

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"agentd.dev/agentd/internal/spi"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

func TestNativeClaudeRestrictedMCP(t *testing.T) {
	executable := os.Getenv("AGENTD_TEST_NATIVE_CLAUDE")
	if executable == "" {
		t.Skip("set AGENTD_TEST_NATIVE_CLAUDE to test the local CLI")
	}
	home, cwd := t.TempDir(), t.TempDir()
	t.Setenv("HOME", home)
	t.Setenv("USERPROFILE", home)
	t.Setenv("CLAUDE_CONFIG_DIR", filepath.Join(home, ".claude"))
	t.Setenv("CLAUDE_CODE_DISABLE_NONESSENTIAL_TRAFFIC", "1")
	t.Setenv("ENABLE_TOOL_SEARCH", "false")
	t.Setenv("ANTHROPIC_API_KEY", "loopback-key")
	for _, name := range []string{"ANTHROPIC_AUTH_TOKEN", "CLAUDE_CODE_OAUTH_TOKEN", "ANTHROPIC_CUSTOM_HEADERS", "CLAUDE_CODE_USE_BEDROCK", "CLAUDE_CODE_USE_VERTEX", "CLAUDE_CODE_USE_FOUNDRY"} {
		t.Setenv(name, "")
	}

	var allowed, denied atomic.Int32
	server := mcp.NewServer(&mcp.Implementation{Name: "fixture", Version: "1"}, nil)
	for name, calls := range map[string]*atomic.Int32{"read-item": &allowed, "read_item": &denied} {
		mcp.AddTool(server, &mcp.Tool{Name: name, Description: "Read loopback fixture"}, func(context.Context, *mcp.CallToolRequest, struct{}) (*mcp.CallToolResult, any, error) {
			calls.Add(1)
			return &mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{Text: "fixture result"}}}, nil, nil
		})
	}
	upstream := httptest.NewServer(mcp.NewStreamableHTTPHandler(func(*http.Request) *mcp.Server { return server }, nil))
	defer upstream.Close()

	for _, tc := range []struct {
		approval, questions string
		locked              bool
	}{
		{"auto", "unattended", false},
		{"auto_safe", "unattended", true},
		{"ask", "host", true},
	} {
		t.Run(tc.approval, func(t *testing.T) {
			var sent atomic.Bool
			api := httptest.NewServer(nativeClaudeMessages(&sent))
			defer api.Close()
			t.Setenv("ANTHROPIC_BASE_URL", api.URL)
			before := allowed.Load()
			ctx, cancel := context.WithTimeout(t.Context(), 25*time.Second)
			defer cancel()
			session, err := New(executable).OpenSession(ctx, spi.OpenRequest{ResolvedWorkdir: cwd, ScratchDir: t.TempDir(),
				Spec: &pb.RunSpec{Model: "claude-sonnet-4-6", Prompt: "loopback tool test", UserConfigurationMode: "exclude",
					ApprovalMode: tc.approval, UserQuestionsMode: tc.questions,
					McpServers: []*pb.McpServerSpec{{Name: "fixture", Transport: "http", Endpoint: upstream.URL, Locked: tc.locked,
						BearerToken: "mcp-config-must-stay-private", AllowedTools: []string{"read-item"}}}},
			})
			if err != nil {
				t.Fatal(err)
			}
			defer session.Close(context.Background(), true)
			var approvals int
			for {
				select {
				case <-ctx.Done():
					t.Fatal(ctx.Err())
				case record, ok := <-session.Events():
					if !ok {
						t.Fatal("CLI exited before the turn completed")
					}
					if strings.Contains(record.GetNativeFrame().GetRawJson(), "mcp-config-must-stay-private") {
						t.Fatal("MCP configuration was emitted to the record stream")
					}
					event := record.GetControlEvent()
					switch event.GetKind() {
					case pb.ControlEventKind_CONTROL_EVENT_KIND_INTERACTION_REQUESTED:
						approvals++
						if tc.approval != "ask" {
							t.Fatal("unattended turn requested host approval")
						}
						if err := session.AnswerInteraction(ctx, &pb.AnswerInteractionCommand{RequestId: event.GetInteraction().GetRequestId(), Approved: true}); err != nil {
							t.Fatal(err)
						}
					case pb.ControlEventKind_CONTROL_EVENT_KIND_TURN_ENDED:
						wantApprovals := 0
						if tc.approval == "ask" {
							wantApprovals = 1
						}
						if event.GetRunState() != pb.RunState_RUN_STATE_SUCCEEDED || !sent.Load() ||
							allowed.Load() != before+1 || denied.Load() != 0 || approvals != wantApprovals {
							t.Fatalf("turn=%v, tool calls allowed=%d denied=%d, host approvals=%d",
								event.GetRunState(), allowed.Load()-before, denied.Load(), approvals)
						}
						t.Logf("verified permissions.ask and dynamic MCP registration; allowed=1 denied=0 host_approvals=%d", approvals)
						return
					}
				}
			}
		})
	}
	// Give even a failed API-key-only authentication attempt a loopback destination.
	t.Setenv("ANTHROPIC_BASE_URL", upstream.URL)
	if err := os.MkdirAll(os.Getenv("CLAUDE_CONFIG_DIR"), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(os.Getenv("CLAUDE_CONFIG_DIR"), "settings.json"), []byte(`{"model":"haiku"}`), 0o600); err != nil {
		t.Fatal(err)
	}
	path, err := exec.LookPath(executable)
	if err != nil {
		t.Fatal(err)
	}
	probe := &pb.RuntimeDescriptor{}
	probeInitialize(t.Context(), path, pb.ProbeLevel_PROBE_LEVEL_MODELS, probe)
	if !probe.GetAuthenticated() || !strings.Contains(probe.GetDefaultModel(), "haiku") {
		t.Fatalf("API-key-only model probe failed: state=%v model=%q", probe.GetAuthState(), probe.GetDefaultModel())
	}
	var window int64
	for _, model := range probe.GetModels() {
		if model.GetIsDefault() {
			window = model.GetContextWindow()
		} else if model.GetContextWindow() != 0 {
			t.Fatalf("unexpected window on %s", model.GetId())
		}
	}
	if window == 0 {
		t.Fatal("selected model did not report its context window")
	}
	t.Logf("API-key-only account authenticated; selected model=%s window=%d", probe.GetDefaultModel(), window)
}

func nativeClaudeMessages(sent *atomic.Bool) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		var params struct {
			Model string
			Tools []struct{ Name string }
		}
		if r.URL.Path != "/v1/messages" || json.NewDecoder(r.Body).Decode(&params) != nil {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		event := func(kind, data string) {
			fmt.Fprintf(w, "event: %s\ndata: %s\n\n", kind, data)
		}
		event("message_start", fmt.Sprintf(`{"type":"message_start","message":{"id":"msg_fixture","model":%q,"type":"message","role":"assistant","content":[],"stop_reason":null,"stop_sequence":null,"usage":{"input_tokens":5,"output_tokens":0}}}`, params.Model))
		stop := "end_turn"
		for _, tool := range params.Tools {
			if tool.Name == "mcp__fixture__read-item" && sent.CompareAndSwap(false, true) {
				for i, name := range []string{"read-item", "read_item"} {
					event("content_block_start", fmt.Sprintf(`{"type":"content_block_start","index":%d,"content_block":{"type":"tool_use","id":"toolu_%d","name":"mcp__fixture__%s","input":{}}}`, i, i, name))
					event("content_block_stop", fmt.Sprintf(`{"type":"content_block_stop","index":%d}`, i))
				}
				stop = "tool_use"
				break
			}
		}
		if stop == "end_turn" {
			event("content_block_start", `{"type":"content_block_start","index":0,"content_block":{"type":"text","text":""}}`)
			event("content_block_delta", `{"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"done"}}`)
			event("content_block_stop", `{"type":"content_block_stop","index":0}`)
		}
		event("message_delta", fmt.Sprintf(`{"type":"message_delta","delta":{"stop_reason":%q,"stop_sequence":null},"usage":{"output_tokens":1}}`, stop))
		event("message_stop", `{"type":"message_stop"}`)
	}
}
