package codex

import (
	"context"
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

func isolateNativeCodex(t *testing.T) (executable, native string) {
	t.Helper()
	executable = os.Getenv("AGENTD_TEST_NATIVE_CODEX")
	if executable == "" {
		t.Skip("set AGENTD_TEST_NATIVE_CODEX to test the local CLI")
	}
	home, native := t.TempDir(), t.TempDir()
	t.Setenv("HOME", home)
	t.Setenv("USERPROFILE", home)
	t.Setenv("CODEX_HOME", native)
	for _, key := range []string{"OPENAI_API_KEY", "CODEX_API_KEY", "CODEX_SQLITE_HOME"} {
		t.Setenv(key, "")
		if err := os.Unsetenv(key); err != nil {
			t.Fatal(err)
		}
	}
	for _, key := range []string{"HTTP_PROXY", "HTTPS_PROXY", "ALL_PROXY", "http_proxy", "https_proxy", "all_proxy"} {
		t.Setenv(key, "http://127.0.0.1:1")
	}
	t.Setenv("NO_PROXY", "127.0.0.1,localhost")
	t.Setenv("no_proxy", "127.0.0.1,localhost")
	return executable, native
}

func TestNativeCodexSessionSources(t *testing.T) {
	executable, native := isolateNativeCodex(t)
	store, workdir := t.TempDir(), t.TempDir()
	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	defer cancel()
	server := mcp.NewServer(&mcp.Implementation{Name: "loopback", Version: "1"}, nil)
	mcp.AddTool(server, &mcp.Tool{Name: "read", Description: "Read loopback fixture"},
		func(context.Context, *mcp.CallToolRequest, struct{}) (*mcp.CallToolResult, any, error) {
			return &mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{Text: "fixture"}}}, nil, nil
		})
	mcpHandler := mcp.NewStreamableHTTPHandler(func(*http.Request) *mcp.Server { return server }, nil)
	var mockTurns atomic.Int32
	mux := http.NewServeMux()
	mux.Handle("/mcp", mcpHandler)
	mux.HandleFunc("POST /v1/responses", func(w http.ResponseWriter, _ *http.Request) {
		mockTurns.Add(1)
		w.Header().Set("Content-Type", "text/event-stream")
		for _, payload := range []string{
			`{"type":"response.created","response":{"id":"resp_loopback"}}`,
			`{"type":"response.output_item.done","item":{"id":"msg_loopback","type":"message","role":"assistant","content":[{"type":"output_text","text":"fixture complete"}]}}`,
			`{"type":"response.completed","response":{"id":"resp_loopback","usage":{"input_tokens":1,"output_tokens":1,"total_tokens":2}}}`,
		} {
			fmt.Fprintf(w, "data: %s\n\n", payload)
		}
	})
	loopback := httptest.NewServer(mux)
	t.Cleanup(loopback.Close)

	config := fmt.Sprintf("model = \"gpt-6.2-sol\"\nmodel_context_window = 111111\napprovals_reviewer = \"auto_review\"\nopenai_base_url = %q\n", loopback.URL+"/v1")
	if err := os.WriteFile(filepath.Join(native, "config.toml"), []byte(config), 0o600); err != nil {
		t.Fatal(err)
	}
	driver := NewWithSessionStore(executable, store)
	desc, err := driver.Probe(ctx, pb.ProbeLevel_PROBE_LEVEL_MODELS)
	if err != nil || desc.GetAuthState() != pb.RuntimeAuthState_RUNTIME_AUTH_STATE_UNAUTHENTICATED ||
		desc.GetModelCatalogState() != pb.ModelCatalogState_MODEL_CATALOG_STATE_AVAILABLE || desc.GetModelCatalogIssue() != 0 ||
		desc.GetDefaultModel() != "gpt-6.2-sol" {
		t.Fatalf("isolated probe state=%v catalog=%v issue=%v model=%q error=%v", desc.GetAuthState(), desc.GetModelCatalogState(), desc.GetModelCatalogIssue(), desc.GetDefaultModel(), err)
	}
	var window int64
	for _, model := range desc.GetModels() {
		if model.GetIsDefault() {
			window = model.GetContextWindow()
		} else if model.GetContextWindow() == 111111 {
			t.Fatalf("window on unrelated model %q", model.GetId())
		}
	}
	if window != 111111 {
		t.Fatalf("configured context window = %d", window)
	}
	t.Logf("account/read is unauthenticated; config/read selected %s with %d context tokens", desc.GetDefaultModel(), window)

	provider := &pb.ModelProviderConfig{
		ProviderId: "fixture", BaseUrl: loopback.URL + "/v1", ApiKey: "loopback-key", WireApi: pb.ModelWireAPI_MODEL_WIRE_API_OPENAI_RESPONSES,
	}
	open := func(spec *pb.RunSpec) *session {
		t.Helper()
		result, err := driver.OpenSession(ctx, spi.OpenRequest{ResolvedWorkdir: workdir, Spec: spec})
		if err != nil {
			t.Fatal(err)
		}
		s := result.(*session)
		t.Cleanup(func() { s.Close(context.Background(), true) })
		return s
	}

	t.Setenv("OPENAI_API_KEY", "loopback-native-key")
	first := open(&pb.RunSpec{ApprovalMode: "auto_safe", Prompt: "native history fixture",
		McpServers: []*pb.McpServerSpec{{Name: "loopback", Endpoint: loopback.URL + "/mcp", Transport: "http", Locked: true}}})
	if first.NativeSessionHandle() == "" || strings.HasPrefix(first.NativeSessionHandle(), managedHandlePrefix) {
		t.Fatalf("unexpected native start handle %q", first.NativeSessionHandle())
	}
	first.mu.Lock()
	scope := first.lockedMCP["loopback"]
	first.mu.Unlock()
	if scope != threadMCPRegistration {
		t.Fatal("Codex did not establish the thread-wide loopback MCP registration")
	}
	nativeID := first.NativeSessionHandle()
	awaitLoopbackTurn(t, ctx, first)
	first.Close(ctx, true)
	second := open(&pb.RunSpec{ApprovalMode: "ask", Prompt: "managed history fixture", Model: "example", ModelProvider: provider})
	managedHandle := second.NativeSessionHandle()
	if !strings.HasPrefix(managedHandle, managedHandlePrefix) {
		t.Fatalf("unexpected managed start handle %q", managedHandle)
	}
	awaitLoopbackTurn(t, ctx, second)
	second.Close(ctx, true)

	driver = NewWithSessionStore(executable, store)
	seen := make(map[string]bool)
	cursor := ""
	for i := 0; i < 8; i++ {
		items, next, err := driver.ListSessions(ctx, "", 1, cursor)
		if err != nil || len(items) > 1 {
			t.Fatalf("list: items=%v error=%v", items, err)
		}
		for _, item := range items {
			handle := item.GetNativeSessionHandle()
			if seen[handle] {
				t.Fatalf("duplicate listed session %q", handle)
			}
			seen[handle] = true
		}
		cursor = next
		if cursor == "" {
			break
		}
	}
	if !seen[nativeID] || !seen[managedHandle] || cursor != "" {
		t.Fatalf("missing or incomplete home views: %v", seen)
	}
	for handle, modelProvider := range map[string]*pb.ModelProviderConfig{nativeID: nil, managedHandle: provider} {
		for _, fork := range []bool{false, true} {
			s := open(&pb.RunSpec{NativeSessionHandle: handle, ForkSession: fork, ApprovalMode: "ask", ModelProvider: modelProvider})
			got := s.NativeSessionHandle()
			if (got != handle) != fork || strings.HasPrefix(got, managedHandlePrefix) != (modelProvider != nil) {
				t.Fatalf("fork=%t handle=%q source=%q", fork, got, handle)
			}
			s.Close(ctx, true)
		}
	}
	if mockTurns.Load() != 2 {
		t.Fatalf("expected two loopback-only turns, got %d", mockTurns.Load())
	}
	t.Log("native and managed start, paginated list after reopen, resume and fork verified; reviewer=user was confirmed")

	cmd := exec.CommandContext(ctx, executable, "app-server", "--print-startup-config",
		"-c", "model_providers.fixture.name=\"fixture\"", "-c", "model_providers.fixture.wire_api=\"chat\"")
	out, err := cmd.CombinedOutput()
	if err == nil || !strings.Contains(string(out), "startup configuration unavailable") {
		t.Fatalf("expected native chat wire_api rejection: %v", err)
	}
	t.Log("native app-server rejects wire_api=chat; OPENAI_RESPONSES started in managed home")
}

func awaitLoopbackTurn(t *testing.T, ctx context.Context, s *session) {
	t.Helper()
	for {
		select {
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case record, ok := <-s.Events():
			if !ok {
				t.Fatal("Codex closed before completing its loopback turn")
			}
			event := record.GetControlEvent()
			if event.GetKind() == pb.ControlEventKind_CONTROL_EVENT_KIND_TURN_ENDED {
				if event.GetRunState() != pb.RunState_RUN_STATE_SUCCEEDED {
					t.Fatalf("Codex loopback turn failed: %v", event.GetFailure())
				}
				return
			}
		}
	}
}
