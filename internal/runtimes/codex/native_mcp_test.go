package codex

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"agentd.dev/agentd/internal/spi"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

// Exercise the CLI's actual Responses -> MCP -> Responses path. A completed
// turn, a registered server or a model-supplied tool name alone is insufficient.
func TestNativeCodexManagedMCP(t *testing.T) {
	executable, _ := isolateNativeCodex(t)
	for _, mode := range []string{"auto_safe", "auto"} {
		t.Run(mode, func(t *testing.T) { runManagedMCP(t, executable, mode) })
	}
}

type managedMCPInput struct {
	Code string `json:"code"`
}

func runManagedMCP(t *testing.T, executable, mode string) {
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	receipt := rand.Text()
	var calls, requests atomic.Int32
	var delivered, refused atomic.Bool
	server := mcp.NewServer(&mcp.Implementation{Name: "loopback", Version: "1"}, nil)
	mcp.AddTool(server, &mcp.Tool{Name: "lookup", Description: "Find the fixture receipt by code"}, func(_ context.Context, _ *mcp.CallToolRequest, in managedMCPInput) (*mcp.CallToolResult, any, error) {
		calls.Add(1)
		if in.Code != "item-7" {
			t.Errorf("wrong MCP input: %q", in.Code)
		}
		return &mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{Text: receipt}}}, nil, nil
	})
	mux := http.NewServeMux()
	mux.Handle("/mcp", mcp.NewStreamableHTTPHandler(func(*http.Request) *mcp.Server { return server }, nil))
	mux.HandleFunc("POST /v1/responses", func(w http.ResponseWriter, r *http.Request) {
		var request managedMCPRequest
		if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
			t.Error(err)
			http.Error(w, "invalid request", 400)
			return
		}
		if requests.Add(1) == 1 {
			if call := request.lookupCall(); call != "" {
				writeMCPResponse(w, "resp_call", call)
				return
			}
			t.Error("no lookup function with the expected schema in the managed model request")
		} else {
			for _, in := range request.Input {
				if in.Type != "function_call_output" || in.CallID != "call_1" {
					continue
				}
				if strings.Contains(string(in.Output), receipt) {
					delivered.Store(true)
				}
				if strings.Contains(string(in.Output), "approval policy is never") {
					refused.Store(true)
				}
			}
		}
		writeMCPResponse(w, "resp_final", `{"id":"msg_final","type":"message","role":"assistant","content":[{"type":"output_text","text":"fixture complete"}]}`)
	})
	loopback := httptest.NewServer(mux)
	defer loopback.Close()
	driver := NewWithSessionStore(executable, t.TempDir())
	result, err := driver.OpenSession(ctx, spi.OpenRequest{ResolvedWorkdir: t.TempDir(), Spec: &pb.RunSpec{
		ApprovalMode: mode, Prompt: "Look up the fixture receipt.", Model: "example",
		ModelProvider: &pb.ModelProviderConfig{ProviderId: "fixture", BaseUrl: loopback.URL + "/v1", ApiKey: "fixture", WireApi: pb.ModelWireAPI_MODEL_WIRE_API_OPENAI_RESPONSES},
		McpServers:    []*pb.McpServerSpec{{Name: "loopback", Endpoint: loopback.URL + "/mcp", Transport: "http", Locked: true}},
	}})
	if err != nil {
		t.Fatal(err)
	}
	defer result.Close(context.Background(), true)
	failure := awaitManagedMCP(t, ctx, result.Events(), receipt)
	if requests.Load() != 2 {
		t.Fatalf("model requests=%d, want 2", requests.Load())
	}
	if mode == "auto" && refused.Load() {
		// Codex 0.177.1 can report a policy refusal as function output without
		// starting an MCP call. Never count that as successful tool execution.
		if calls.Load() != 0 || delivered.Load() || !strings.Contains(failure, "approval policy is never") {
			t.Fatal("policy refusal did not agree with MCP server and tool event")
		}
		t.Log("native policy refused approval; no MCP execution")
		return
	}
	if calls.Load() != 1 || !delivered.Load() || failure != "" || refused.Load() {
		t.Fatalf("server calls=%d, model receipt=%t, semantic failure=%t, refused=%t", calls.Load(), delivered.Load(), failure != "", refused.Load())
	}
	t.Log("verified model declaration, one MCP call, argument, model receipt and semantic receipt")
}

type managedMCPTool struct {
	Name, Type string
	Tools      []managedMCPTool
	Parameters struct {
		Properties map[string]struct{ Type string }
	}
}

type managedMCPRequest struct {
	Tools []managedMCPTool
	Input []struct {
		Type   string
		CallID string `json:"call_id"`
		Output json.RawMessage
	}
}

// Use the exact declaration sent to the model. Codex releases can expose
// tool functions either in a namespace or with a fully qualified name.
func (r managedMCPRequest) lookupCall() string {
	for _, decl := range r.Tools {
		namespace, name, tools := "", "mcp__loopback__lookup", []managedMCPTool{decl}
		if decl.Type == "namespace" && decl.Name == "mcp__loopback" {
			namespace, name, tools = decl.Name, "lookup", decl.Tools
		}
		for _, tool := range tools {
			if tool.Type != "function" || tool.Name != name || tool.Parameters.Properties["code"].Type != "string" {
				continue
			}
			call := map[string]string{"type": "function_call", "name": name, "call_id": "call_1", "id": "fc_1", "arguments": `{"code":"item-7"}`}
			if namespace != "" {
				call["namespace"] = namespace
			}
			data, _ := json.Marshal(call)
			return string(data)
		}
	}
	return ""
}

func writeMCPResponse(w http.ResponseWriter, id, item string) {
	w.Header().Set("Content-Type", "text/event-stream")
	fmt.Fprintf(w, "data: {\"type\":\"response.created\",\"response\":{\"id\":%q}}\n\n", id)
	fmt.Fprintf(w, "data: {\"type\":\"response.output_item.done\",\"item\":%s}\n\n", item)
	fmt.Fprintf(w, "data: {\"type\":\"response.completed\",\"response\":{\"id\":%q,\"usage\":{\"input_tokens\":1,\"output_tokens\":1,\"total_tokens\":2}}}\n\n", id)
}

func awaitManagedMCP(t *testing.T, ctx context.Context, events <-chan *pb.RecordEnvelope, receipt string) string {
	t.Helper()
	var completion *pb.SemanticEvent
	for {
		select {
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case record, ok := <-events:
			if !ok {
				t.Fatal("stream closed before turn ended")
			}
			if e := record.GetSemanticEvent(); e.GetKind() == pb.SemanticEventKind_SEMANTIC_EVENT_KIND_TOOL_CALL_COMPLETED && e.GetToolName() == "loopback/lookup" {
				if completion != nil {
					t.Fatal("duplicate lookup completion")
				}
				completion = e
			}
			switch e := record.GetControlEvent(); e.GetKind() {
			case pb.ControlEventKind_CONTROL_EVENT_KIND_INTERACTION_REQUESTED:
				t.Fatal("unexpected host prompt")
			case pb.ControlEventKind_CONTROL_EVENT_KIND_TURN_ENDED:
				if e.GetRunState() != pb.RunState_RUN_STATE_SUCCEEDED {
					t.Fatalf("loopback turn failed: %v", e.GetFailure())
				}
				if completion == nil {
					t.Fatal("no lookup completion")
				}
				if completion.GetIsError() {
					if completion.GetResultJson() == "" {
						t.Fatal("missing MCP error detail")
					}
					return completion.GetResultJson()
				}
				var input managedMCPInput
				if json.Unmarshal([]byte(completion.GetArgumentsJson()), &input) != nil || input.Code != "item-7" || !strings.Contains(completion.GetResultJson(), receipt) {
					t.Fatal("missing MCP arguments or receipt in semantic completion")
				}
				return ""
			}
		}
	}
}
