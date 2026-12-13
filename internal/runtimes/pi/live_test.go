package pi

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"agentd.dev/agentd/internal/spi"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

const (
	piTestLiteral = "!agentd-test-literal${PI_TEST_UNSET}"
	piTestBearer  = "!agentd-test-bearer${PI_TEST_UNSET}"
)

func TestPiLiveManaged(t *testing.T) {
	executable := os.Getenv("AGENTD_TEST_PI_EXECUTABLE")
	if executable == "" {
		t.Skip("set AGENTD_TEST_PI_EXECUTABLE to run the isolated Pi integration")
	}
	home := t.TempDir()
	t.Setenv("HOME", home)
	t.Setenv("USERPROFILE", home)
	t.Setenv("PI_OFFLINE", "1")
	t.Setenv("GORACE", "atexit_sleep_ms=0")
	agentDir := filepath.Join(home, ".pi", "agent")
	t.Setenv("PI_CODING_AGENT_DIR", agentDir)
	writeFixture(t, filepath.Join(agentDir, "auth.json"), `{"openai":{"type":"api_key","key":"synthetic-host-auth"}}`)
	writeFixture(t, filepath.Join(agentDir, "extensions", "must-not-load.ts"), `import {writeFileSync} from "node:fs";
		export default function(_pi) { writeFileSync(process.cwd() + "/unexpected-extension", "host"); }`)

	workdir := t.TempDir()
	store, scratch := t.TempDir(), t.TempDir()
	driver := NewWithSessionStore(executable, store)
	ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
	defer cancel()

	var httpAllowed, httpHidden atomic.Int32
	httpServer := newTestMCP(func(name string) string {
		if name == "echo" {
			httpAllowed.Add(1)
		} else {
			httpHidden.Add(1)
		}
		return "loopback-http-result"
	})
	mcpHTTP := mcp.NewStreamableHTTPHandler(func(*http.Request) *mcp.Server { return httpServer }, nil)
	endpoint := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer "+piTestBearer {
			http.Error(w, "fixture missing literal bearer header", http.StatusUnauthorized)
			t.Errorf("Pi HTTP MCP did not preserve the literal bearer token (%s)", r.Method)
			return
		}
		mcpHTTP.ServeHTTP(w, r)
	}))
	defer endpoint.Close()

	var source string
	for _, tc := range []struct {
		name, mode, questions, tool, result string
		approval                            *bool
		wantWarnings                        int
		wantHTTP                            int32
	}{
		{name: "stdio", mode: "auto", tool: "mcp__local_stdio__echo", result: "loopback-stdio-result"},
		{name: "http-ask-approve", mode: "ask", tool: "mcp__loopback__echo", result: "loopback-http-result", approval: boolAnswer(true), wantHTTP: 1},
		{name: "http-ask-deny", mode: "ask", tool: "mcp__loopback__echo", result: "Host did not approve", approval: boolAnswer(false), wantHTTP: 1},
		{name: "http-ask-timeout", mode: "ask", tool: "mcp__loopback__echo", result: "Host did not approve", wantWarnings: 1, wantHTTP: 1},
		{name: "http-auto-safe-locked", mode: "auto_safe", questions: "unattended", tool: "mcp__loopback__echo", result: "loopback-http-result", wantHTTP: 2},
		{name: "auto-safe-unlocked", mode: "auto_safe", questions: "unattended", tool: "mcp__local_stdio__echo", result: "requires host approval", wantWarnings: 1, wantHTTP: 2},
		{name: "unattended-locked", mode: "unattended", questions: "host", tool: "mcp__loopback__echo", result: "denied in unattended", wantWarnings: 1, wantHTTP: 2},
		{name: "ask-explicit-unattended", mode: "ask", questions: "unattended", tool: "mcp__loopback__echo", result: "requires host approval", wantWarnings: 1, wantHTTP: 2},
		{name: "hidden", mode: "auto", tool: "mcp__loopback__hidden", result: "tool", wantHTTP: 2},
		{name: "nested-hidden", mode: "auto", tool: "codemode-hidden", result: "mcp__loopback__hidden", wantHTTP: 2},
		{name: "nested-allowed", mode: "auto", tool: "codemode-allowed", result: "loopback-http-result", wantHTTP: 3},
		{name: "host-question", mode: "auto", questions: "host", tool: "agentd_ask_user", result: "chosen", wantHTTP: 3},
	} {
		if !t.Run(tc.name, func(t *testing.T) {
			model := testModel(t, tc.tool, func(first modelRequest) {
				if !slices.Contains(first.ToolNames(), "mcp__loopback__echo") ||
					!slices.Contains(first.ToolNames(), "mcp__local_stdio__echo") ||
					slices.Contains(first.ToolNames(), "mcp__loopback__hidden") {
					t.Errorf("unexpected declarations: %v", first.ToolNames())
				}
			})
			defer model.Close()
			spec := &pb.RunSpec{
				RunId: tc.name, Prompt: "Run the prescribed fixture tool.", Model: "fixture/fixture-model",
				ModelProvider: testProvider(model.URL), UserConfigurationMode: "exclude",
				ApprovalMode: tc.mode, UserQuestionsMode: tc.questions, InteractionTimeoutSeconds: 1,
				McpServers: []*pb.McpServerSpec{
					{Name: "local-stdio", Transport: "stdio", Command: os.Args[0],
						Args: []string{"-test.run=^TestPiStdioMCPHelper$"}, Env: map[string]string{"AGENTD_PI_TEST_STDIO": piTestLiteral},
						AllowedTools: []string{"echo"}},
					{Name: "loopback", Transport: "http", Endpoint: endpoint.URL, BearerToken: piTestBearer,
						Locked: true, AllowedTools: []string{"echo"}},
				},
			}
			if strings.HasPrefix(tc.name, "nested-") {
				// An unrestricted server makes codemode available and exercises
				// the same nested route as whitelisted tools.
				spec.McpServers = append(spec.McpServers, &pb.McpServerSpec{
					Name: "discovery", Transport: "stdio", Command: os.Args[0],
					Args: []string{"-test.run=^TestPiStdioMCPHelper$"}, Env: map[string]string{"AGENTD_PI_TEST_STDIO": piTestLiteral},
				})
			}
			session, err := driver.OpenSession(ctx, spi.OpenRequest{Spec: spec, ScratchDir: scratch, ResolvedWorkdir: workdir})
			if err != nil {
				t.Fatal(err)
			}
			defer session.Close(context.Background(), true)
			got := consumeTestTurn(t, ctx, session, func(req *pb.InteractionRequest) {
				cmd := &pb.AnswerInteractionCommand{RequestId: req.GetRequestId()}
				switch {
				case tc.approval != nil && req.GetKind() == "approval":
					cmd.Approved = *tc.approval
				case tc.name == "host-question" && req.GetKind() == "question":
					cmd.SelectedOptions = []string{"chosen"}
				case tc.name == "http-ask-timeout" && req.GetKind() == "approval":
					return
				default:
					t.Errorf("unexpected host dialog %v", req)
				}
				if err := session.AnswerInteraction(ctx, cmd); err != nil {
					t.Errorf("answer dialog: %v", err)
				}
			})
			if !strings.Contains(strings.ToLower(got.result), strings.ToLower(tc.result)) ||
				got.warnings != tc.wantWarnings || httpAllowed.Load() != tc.wantHTTP || httpHidden.Load() != 0 {
				t.Fatalf("result=%q warnings=%d HTTP allowed=%d hidden=%d", got.result, got.warnings, httpAllowed.Load(), httpHidden.Load())
			}
			if tc.approval != nil || tc.name == "host-question" || tc.name == "http-ask-timeout" {
				if got.requests != 1 || got.resolved != 1 {
					t.Fatalf("requests=%d resolved=%d", got.requests, got.resolved)
				}
			} else if got.requests != 0 || got.resolved != tc.wantWarnings {
				t.Fatalf("requests=%d resolved=%d", got.requests, got.resolved)
			}
			if source == "" {
				source = session.NativeSessionHandle()
			}
		}) {
			t.FailNow()
		}
	}

	t.Run("fork-resume-list", func(t *testing.T) {
		original, err := os.ReadFile(source)
		if err != nil {
			t.Fatal(err)
		}
		model := testModel(t, "", nil)
		defer model.Close()
		spec := &pb.RunSpec{Prompt: "Return fixture text.", Model: "fixture/fixture-model", ModelProvider: testProvider(model.URL),
			UserConfigurationMode: "exclude", NativeSessionHandle: source, ForkSession: true}
		fork, err := driver.OpenSession(ctx, spi.OpenRequest{Spec: spec, ScratchDir: scratch, ResolvedWorkdir: workdir})
		if err != nil {
			t.Fatal(err)
		}
		defer fork.Close(context.Background(), true)
		consumeTestTurn(t, ctx, fork, nil)
		forkHandle := fork.NativeSessionHandle()
		fork.Close(ctx, false)
		if forkHandle == source || forkHandle == "" {
			t.Fatalf("fork handle %q equals source %q", forkHandle, source)
		}
		if readBack, err := os.ReadFile(source); err != nil || !bytes.Equal(original, readBack) {
			t.Fatalf("fork changed the source: %v", err)
		}
		spec.Prompt, spec.NativeSessionHandle, spec.ForkSession = "", forkHandle, false
		resume, err := driver.OpenSession(ctx, spi.OpenRequest{Spec: spec, ScratchDir: scratch, ResolvedWorkdir: workdir})
		if err != nil {
			t.Fatal(err)
		}
		defer resume.Close(context.Background(), true)
		if resume.NativeSessionHandle() != forkHandle {
			t.Fatal("ordinary resume did not reuse the fork file")
		}
		page, cursor, err := driver.ListSessions(ctx, workdir, 1, "")
		if err != nil || cursor == "" || len(page) != 1 || page[0].GetNativeSessionHandle() != forkHandle {
			t.Fatalf("list sessions: %v, %q, %v", page, cursor, err)
		}
		other, _, err := driver.ListSessions(ctx, workdir, 32, cursor)
		if err != nil || !slices.ContainsFunc(other, func(info *pb.RuntimeSessionInfo) bool {
			return info.GetNativeSessionHandle() == source
		}) {
			t.Fatalf("source missing from following pages: %v, %v", other, err)
		}
	})

	if _, err := os.Stat(filepath.Join(workdir, "unexpected-extension")); !os.IsNotExist(err) {
		t.Fatalf("excluded host extension ran: %v", err)
	}
	if auth, err := os.ReadFile(filepath.Join(agentDir, "auth.json")); err != nil || string(auth) != `{"openai":{"type":"api_key","key":"synthetic-host-auth"}}` {
		t.Fatalf("isolated runs changed host credentials: %v", err)
	}
	if files, err := os.ReadDir(filepath.Join(scratch, "runtime-cfg")); err != nil || len(files) != 0 {
		t.Fatalf("private configuration was not reclaimed: %v, %v", files, err)
	}
}

func TestPiLiveAuth(t *testing.T) {
	executable := os.Getenv("AGENTD_TEST_PI_EXECUTABLE")
	if executable == "" {
		t.Skip("set AGENTD_TEST_PI_EXECUTABLE to run the isolated Pi integration")
	}
	home := t.TempDir()
	t.Setenv("HOME", home)
	t.Setenv("USERPROFILE", home)
	t.Setenv("OPENAI_API_KEY", "")
	dir := filepath.Join(home, ".pi", "agent")
	t.Setenv("PI_CODING_AGENT_DIR", dir)
	t.Setenv("PI_OFFLINE", "1")
	// Compare to the executable under test, independent of the driver's own probe.
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	raw, err := exec.CommandContext(ctx, executable, "--version").Output()
	version := strings.TrimSpace(string(raw))
	if err != nil || !regexp.MustCompile(`^[0-9]+\.[0-9]+\.[0-9]+(?:[-+][0-9A-Za-z.+-]+)?$`).MatchString(version) {
		t.Fatalf("invalid Pi --version response: %v", err)
	}
	t.Logf("checking Pi %s with isolated account fixtures", version)
	d := New(executable)
	auth := filepath.Join(dir, "auth.json")
	for _, tc := range []struct {
		provider, key string
		want          pb.RuntimeAuthState
	}{
		{"openai", "", pb.RuntimeAuthState_RUNTIME_AUTH_STATE_UNAUTHENTICATED},
		{"openai", "synthetic-offline-openai-key", pb.RuntimeAuthState_RUNTIME_AUTH_STATE_AUTHENTICATED},
		{"agentd-fixture-unknown-provider", "", pb.RuntimeAuthState_RUNTIME_AUTH_STATE_UNKNOWN},
	} {
		saved := "{}"
		if tc.key != "" {
			saved = fmt.Sprintf(`{"openai":{"type":"api_key","key":%q}}`, tc.key)
		}
		writeFixture(t, auth, saved)
		writeFixture(t, filepath.Join(dir, "settings.json"), fmt.Sprintf(`{"defaultProvider":%q}`, tc.provider))
		desc, err := d.Probe(t.Context(), pb.ProbeLevel_PROBE_LEVEL_ACCOUNT)
		if err != nil || desc.GetAuthState() != tc.want || desc.GetAccountLabel() != "" || desc.GetVersion() != version ||
			desc.GetAuthenticated() != (tc.want == pb.RuntimeAuthState_RUNTIME_AUTH_STATE_AUTHENTICATED) {
			t.Fatalf("provider %s: state=%s, want %s, authenticated=%v, version=%q, err=%v", tc.provider, desc.GetAuthState(), tc.want, desc.GetAuthenticated(), desc.GetVersion(), err)
		}
		if bytes, err := os.ReadFile(auth); err != nil || string(bytes) != saved {
			t.Fatalf("auth check changed file: %v", err)
		}
	}
}

func writeFixture(t *testing.T, path, contents string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte(contents), 0o600); err != nil {
		t.Fatal(err)
	}
}

func boolAnswer(value bool) *bool { return &value }

func TestPiStdioMCPHelper(t *testing.T) {
	value := os.Getenv("AGENTD_PI_TEST_STDIO")
	if value == "" {
		return
	}
	if value != piTestLiteral || os.Getenv("AGENTD_PI_MCP_2_1") != "" || os.Getenv("AGENTD_PI_API_KEY") != "" {
		os.Exit(1)
	}
	server := newTestMCP(func(_ string) string { return "loopback-stdio-result" })
	if err := server.Run(t.Context(), &mcp.StdioTransport{}); err != nil {
		os.Exit(2)
	}
	os.Exit(0)
}

func newTestMCP(call func(string) string) *mcp.Server {
	server := mcp.NewServer(&mcp.Implementation{Name: "pi-fixture", Version: "1"}, nil)
	for _, name := range []string{"echo", "hidden"} {
		mcp.AddTool(server, &mcp.Tool{Name: name, Description: "Return benign fixture data"},
			func(_ context.Context, _ *mcp.CallToolRequest, _ struct{}) (*mcp.CallToolResult, any, error) {
				return &mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{Text: call(name)}}}, nil, nil
			})
	}
	return server
}

func testProvider(baseURL string) *pb.ModelProviderConfig {
	return &pb.ModelProviderConfig{ProviderId: "fixture", BaseUrl: baseURL + "/v1", ApiKey: "synthetic-model-secret"}
}

type modelRequest struct {
	Tools []struct {
		Function struct{ Name string }
	}
}

func (r modelRequest) ToolNames() []string {
	var names []string
	for _, tool := range r.Tools {
		names = append(names, tool.Function.Name)
	}
	return names
}

func testModel(t *testing.T, tool string, inspect func(modelRequest)) *httptest.Server {
	t.Helper()
	var requests atomic.Int32
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/chat/completions" || r.Header.Get("Authorization") != "Bearer synthetic-model-secret" {
			t.Errorf("unexpected synthetic model request at %s", r.URL.Path)
			http.Error(w, "invalid fixture request", http.StatusBadRequest)
			return
		}
		var input modelRequest
		if err := json.NewDecoder(r.Body).Decode(&input); err != nil {
			t.Errorf("decode fixture request: %v", err)
			w.WriteHeader(400)
			return
		}
		first := requests.Add(1) == 1
		if first && inspect != nil {
			inspect(input)
		}
		w.Header().Set("Content-Type", "text/event-stream")
		delta, finish := `{"role":"assistant","content":"fixture done"}`, "stop"
		if first && tool != "" {
			args := "{}"
			if tool == "agentd_ask_user" {
				args = `{"question":"Choose one","options":["chosen","other"]}`
			}
			name := tool
			switch tool {
			case "codemode-hidden":
				name, args = "codemode", `{"code":"return await tools.mcp__loopback__hidden({});"}`
			case "codemode-allowed":
				name, args = "codemode", `{"code":"return await tools.mcp__loopback__echo({});"}`
			}
			delta = fmt.Sprintf(`{"role":"assistant","tool_calls":[{"index":0,"id":"call_fixture","type":"function","function":{"name":%q,"arguments":%q}}]}`, name, args)
			finish = "tool_calls"
		}
		fmt.Fprintf(w, "data: {\"id\":\"chatcmpl-fixture\",\"object\":\"chat.completion.chunk\",\"created\":1,\"model\":\"fixture-model\",\"choices\":[{\"index\":0,\"delta\":%s,\"finish_reason\":null}]}\n\n", delta)
		fmt.Fprintf(w, "data: {\"id\":\"chatcmpl-fixture\",\"object\":\"chat.completion.chunk\",\"created\":1,\"model\":\"fixture-model\",\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":%q}],\"usage\":{\"prompt_tokens\":5,\"completion_tokens\":3,\"total_tokens\":8}}\n\n", finish)
		fmt.Fprint(w, "data: [DONE]\n\n")
	}))
}

type testTurn struct {
	result                       string
	requests, warnings, resolved int
}

func consumeTestTurn(t *testing.T, ctx context.Context, session spi.RuntimeSession, answer func(*pb.InteractionRequest)) testTurn {
	t.Helper()
	var turn testTurn
	for {
		select {
		case record, ok := <-session.Events():
			if !ok {
				t.Fatal("Pi closed before settling the turn")
			}
			if event := record.GetSemanticEvent(); event.GetKind() == pb.SemanticEventKind_SEMANTIC_EVENT_KIND_TOOL_CALL_COMPLETED {
				turn.result += event.GetAttributes()["output"] + event.GetText()
			}
			if frame := record.GetNativeFrame(); frame.GetFrameType() == "tool_execution_end" {
				turn.result += frame.GetRawJson()
			}
			control := record.GetControlEvent()
			switch control.GetKind() {
			case pb.ControlEventKind_CONTROL_EVENT_KIND_WARNING:
				turn.warnings++
			case pb.ControlEventKind_CONTROL_EVENT_KIND_INTERACTION_REQUESTED:
				turn.requests++
				if answer == nil {
					t.Fatalf("unexpected interaction: %v", control)
				}
				answer(control.GetInteraction())
			case pb.ControlEventKind_CONTROL_EVENT_KIND_INTERACTION_RESOLVED:
				turn.resolved++
			case pb.ControlEventKind_CONTROL_EVENT_KIND_TURN_ENDED:
				if control.GetRunState() != pb.RunState_RUN_STATE_SUCCEEDED {
					t.Fatalf("Pi turn failed: %v", control)
				}
				return turn
			case pb.ControlEventKind_CONTROL_EVENT_KIND_RUN_TERMINAL:
				t.Fatalf("Pi terminated before turn settled: %v", control)
			}
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
}
