package runtimes_test

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"agentd.dev/agentd/internal/runtimes"
	"agentd.dev/agentd/internal/runtimes/acp"
	"agentd.dev/agentd/internal/runtimes/bottega"
	"agentd.dev/agentd/internal/runtimes/claude"
	"agentd.dev/agentd/internal/runtimes/codex"
	"agentd.dev/agentd/internal/runtimes/cursor"
	"agentd.dev/agentd/internal/runtimes/droid"
	"agentd.dev/agentd/internal/runtimes/dsh"
	"agentd.dev/agentd/internal/runtimes/kimi"
	"agentd.dev/agentd/internal/runtimes/muse"
	"agentd.dev/agentd/internal/runtimes/pi"
	"agentd.dev/agentd/internal/runtimes/qoder"
	"agentd.dev/agentd/internal/runtimes/qwen"
	"agentd.dev/agentd/internal/spi"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
)

type pipeManagedProcess struct {
	stdinW  *io.PipeWriter
	stdoutR *io.PipeReader
	stderrR *io.PipeReader
	done    chan struct{}
	once    sync.Once
}

func (p *pipeManagedProcess) Stdin() io.WriteCloser { return p.stdinW }
func (p *pipeManagedProcess) Stdout() io.ReadCloser { return p.stdoutR }
func (p *pipeManagedProcess) Stderr() io.ReadCloser { return p.stderrR }
func (p *pipeManagedProcess) Wait() error {
	<-p.done
	return nil
}
func (p *pipeManagedProcess) Terminate(time.Duration) pb.CleanupState {
	_ = p.stdinW.Close()
	p.once.Do(func() { close(p.done) })
	return pb.CleanupState_CLEANUP_STATE_CONFIRMED
}

type mockSandboxExecutor struct {
	root    string
	handler func(spec spi.SandboxProcessSpec, in io.Reader, out io.Writer)
	mu      sync.Mutex
	seen    []spi.SandboxProcessSpec
}

func newMockSandbox(t *testing.T, handler func(spi.SandboxProcessSpec, io.Reader, io.Writer)) *mockSandboxExecutor {
	t.Helper()
	root := t.TempDir()
	for _, sub := range []string{"cfg", "skills", "session", "tmp"} {
		if err := os.MkdirAll(filepath.Join(root, sub), 0o700); err != nil {
			t.Fatal(err)
		}
	}
	return &mockSandboxExecutor{root: root, handler: handler}
}

func (*mockSandboxExecutor) Workdir() string { return "/workspace" }

func (m *mockSandboxExecutor) ResolveStaging(kind spi.SandboxStagingKind) (string, string, error) {
	switch kind {
	case spi.SandboxStagingConfig:
		return filepath.Join(m.root, "cfg"), "/run/agentd/cfg", nil
	case spi.SandboxStagingSkills:
		return filepath.Join(m.root, "skills"), "/run/agentd/skills", nil
	case spi.SandboxStagingSession:
		return filepath.Join(m.root, "session"), "/run/agentd/session", nil
	case spi.SandboxStagingTmp:
		return filepath.Join(m.root, "tmp"), "/run/agentd/tmp", nil
	default:
		return "", "", errors.New("unknown staging kind")
	}
}

func (m *mockSandboxExecutor) StartProcess(_ context.Context, spec spi.SandboxProcessSpec) (spi.ManagedProcess, error) {
	m.mu.Lock()
	m.seen = append(m.seen, spec)
	m.mu.Unlock()
	stdinR, stdinW := io.Pipe()
	stdoutR, stdoutW := io.Pipe()
	stderrR, stderrW := io.Pipe()
	proc := &pipeManagedProcess{stdinW: stdinW, stdoutR: stdoutR, stderrR: stderrR, done: make(chan struct{})}
	go func() {
		defer func() {
			_ = stdoutW.Close()
			_ = stderrW.Close()
			_ = stdinR.Close()
			proc.once.Do(func() { close(proc.done) })
		}()
		if m.handler != nil {
			m.handler(spec, stdinR, stdoutW)
		}
	}()
	return proc, nil
}

func TestSandboxSupportMatrix(t *testing.T) {
	supported := []spi.RuntimeDriver{
		codex.New("codex"),
		claude.New("claude"),
		dsh.New("dsh"),
		pi.New("pi"),
		acp.New(acp.BuiltinPresets()[0]),
	}
	for _, drv := range supported {
		if !spi.SupportsSandbox(drv) {
			t.Errorf("expected %q to support sandbox execution", drv.ID())
		}
	}
	unsupported := []spi.RuntimeDriver{
		cursor.New("cursor"),
		bottega.New("bottega"),
		droid.New("droid"),
		kimi.New("kimi"),
		muse.New("muse"),
		qoder.New("qodercli"),
		qwen.New("qwen"),
	}
	for _, drv := range unsupported {
		if spi.SupportsSandbox(drv) {
			t.Errorf("expected unadapted driver %q to fail closed for sandbox execution", drv.ID())
		}
	}
}

func TestSandboxCodexExecutionAndPathMapping(t *testing.T) {
	sb := newMockSandbox(t, func(_ spi.SandboxProcessSpec, in io.Reader, out io.Writer) {
		sc := bufio.NewScanner(in)
		for sc.Scan() {
			var req struct {
				ID     any            `json:"id"`
				Method string         `json:"method"`
				Params map[string]any `json:"params"`
			}
			if json.Unmarshal(sc.Bytes(), &req) != nil {
				continue
			}
			switch req.Method {
			case "initialize":
				fmt.Fprintf(out, `{"jsonrpc":"2.0","id":%v,"result":{"userAgent":"codex-test"}}`+"\n", req.ID)
			case "thread/start":
				if req.Params["cwd"] != "/workspace" {
					t.Errorf("codex thread/start cwd = %v, want /workspace", req.Params["cwd"])
				}
				if req.Params["sandbox"] != "danger-full-access" {
					t.Errorf("codex thread/start sandbox = %v, want danger-full-access", req.Params["sandbox"])
				}
				fmt.Fprintf(out, `{"jsonrpc":"2.0","id":%v,"result":{"thread":{"id":"th-1"}}}`+"\n", req.ID)
			case "turn/start":
				fmt.Fprintf(out, `{"jsonrpc":"2.0","id":%v,"result":{"turn":{"id":"turn-1"}}}`+"\n", req.ID)
				fmt.Fprintln(out, `{"jsonrpc":"2.0","method":"item/agentMessage/delta","params":{"delta":"ok"}}`)
				fmt.Fprintln(out, `{"jsonrpc":"2.0","method":"turn/completed","params":{"turn":{"id":"turn-1","status":"completed"}}}`)
			}
		}
	})
	skillsDir, _, _ := sb.ResolveStaging(spi.SandboxStagingSkills)
	skills, err := spi.MaterializeSkillsWithOptions([]*pb.SkillSpec{{Name: "s1", Content: "body"}}, spi.SkillMaterializeOptions{OutputDir: skillsDir})
	if err != nil {
		t.Fatal(err)
	}
	cfgHost, _, _ := sb.ResolveStaging(spi.SandboxStagingConfig)
	sessHost, _, _ := sb.ResolveStaging(spi.SandboxStagingSession)

	drv := codex.New("codex-in-container")
	sess, err := drv.OpenSession(t.Context(), spi.OpenRequest{
		Spec: &pb.RunSpec{
			RunId: "r-codex", SessionId: "s-codex", RuntimeId: "codex", Prompt: "hi",
			ModelProvider: &pb.ModelProviderConfig{BaseUrl: "https://gw.internal/v1", ApiKey: "sk-test", WireApi: pb.ModelWireAPI_MODEL_WIRE_API_OPENAI_RESPONSES},
		},
		ResolvedWorkdir: t.TempDir(),
		ScratchDir:      cfgHost,
		SessionStoreDir: sessHost,
		Sandbox:         sb,
		Skills:          skills,
	})
	if err != nil {
		t.Fatalf("codex OpenSession in sandbox: %v", err)
	}
	defer sess.Close(context.Background(), true)

	if len(sb.seen) != 1 || sb.seen[0].Binary != "codex-in-container" || sb.seen[0].Dir != "/workspace" {
		t.Fatalf("unexpected codex sandbox launch: %+v", sb.seen)
	}
	if sb.seen[0].Env["CODEX_HOME"] != "/run/agentd/session/codex" || sb.seen[0].Env["CODEX_SQLITE_HOME"] != "/run/agentd/session/codex" {
		t.Fatalf("expected isolated container CODEX_HOME, got %+v", sb.seen[0].Env)
	}
}

func TestSandboxClaudeExecutionAndPathMapping(t *testing.T) {
	sb := newMockSandbox(t, func(_ spi.SandboxProcessSpec, in io.Reader, out io.Writer) {
		sc := bufio.NewScanner(in)
		for sc.Scan() {
			var frame map[string]any
			if json.Unmarshal(sc.Bytes(), &frame) != nil {
				continue
			}
			if frame["type"] == "control_request" {
				reqID, _ := frame["request_id"].(string)
				fmt.Fprintf(out, `{"type":"control_response","response":{"subtype":"success","request_id":%q,"response":{}}}`+"\n", reqID)
			} else if frame["type"] == "user" {
				fmt.Fprintln(out, `{"type":"system","subtype":"init","session_id":"cl-sess-1"}`)
				fmt.Fprintln(out, `{"type":"result","subtype":"success","is_error":false,"result":"done","session_id":"cl-sess-1"}`)
			}
		}
	})
	cfgHost, _, _ := sb.ResolveStaging(spi.SandboxStagingConfig)
	sessHost, _, _ := sb.ResolveStaging(spi.SandboxStagingSession)
	skillsDir, _, _ := sb.ResolveStaging(spi.SandboxStagingSkills)
	skills, err := spi.MaterializeSkillsWithOptions([]*pb.SkillSpec{{Name: "s1", Content: "body"}}, spi.SkillMaterializeOptions{OutputDir: skillsDir})
	if err != nil {
		t.Fatal(err)
	}

	drv := claude.New("claude-in-container")
	sess, err := drv.OpenSession(t.Context(), spi.OpenRequest{
		Spec: &pb.RunSpec{
			RunId: "r-claude", SessionId: "s-claude", RuntimeId: "claude", Prompt: "hi",
			McpServers: []*pb.McpServerSpec{{Name: "tools", Transport: "http", Endpoint: "https://gw.internal/mcp"}},
		},
		ResolvedWorkdir: t.TempDir(),
		ScratchDir:      cfgHost,
		SessionStoreDir: sessHost,
		Sandbox:         sb,
		Skills:          skills,
	})
	if err != nil {
		t.Fatalf("claude OpenSession in sandbox: %v", err)
	}
	defer sess.Close(context.Background(), true)

	if len(sb.seen) != 1 || sb.seen[0].Dir != "/workspace" {
		t.Fatalf("unexpected claude sandbox launch: %+v", sb.seen)
	}
	if sb.seen[0].Env["CLAUDE_CONFIG_DIR"] != "/run/agentd/session/claude" || sb.seen[0].Env["TMPDIR"] != "/run/agentd/tmp" {
		t.Fatalf("unexpected claude sandbox env: %+v", sb.seen[0].Env)
	}
	joinedArgs := strings.Join(sb.seen[0].Args, " ")
	if !strings.Contains(joinedArgs, "--mcp-config /run/agentd/cfg/") || !strings.Contains(joinedArgs, "/run/agentd/skills/s1/SKILL.md") {
		t.Fatalf("expected mapped container paths in claude args: %s", joinedArgs)
	}
}

func TestSandboxDSHExecutionAndPathMapping(t *testing.T) {
	sb := newMockSandbox(t, func(_ spi.SandboxProcessSpec, in io.Reader, out io.Writer) {
		sc := bufio.NewScanner(in)
		for sc.Scan() {
			var req struct {
				ID     string `json:"id"`
				Method string `json:"method"`
			}
			if json.Unmarshal(sc.Bytes(), &req) != nil {
				continue
			}
			switch req.Method {
			case "initialize":
				fmt.Fprintf(out, `{"jsonrpc":"2.0","id":%q,"result":{"serverInfo":{"name":"deepseek-harness-sdk-runtime"}}}`+"\n", req.ID)
			case "session/working-directory/get":
				fmt.Fprintf(out, `{"jsonrpc":"2.0","id":%q,"result":{"cwd":"/workspace"}}`+"\n", req.ID)
			case "session/prompt":
				fmt.Fprintf(out, `{"jsonrpc":"2.0","id":%q,"result":{"messageId":"m-1"}}`+"\n", req.ID)
			case "session/wait":
				fmt.Fprintf(out, `{"jsonrpc":"2.0","id":%q,"result":{}}`+"\n", req.ID)
			}
		}
	})
	sessHost, _, _ := sb.ResolveStaging(spi.SandboxStagingSession)
	drv := dsh.New("dsh-in-container")
	sess, err := drv.OpenSession(t.Context(), spi.OpenRequest{
		Spec: &pb.RunSpec{
			RunId: "r-dsh", SessionId: "s-dsh", RuntimeId: "dsh-native", Prompt: "hello",
			ApprovalMode: "unattended", RunCredentials: map[string]string{"DEEPSEEK_API_KEY": "sk-dsh"},
		},
		ResolvedWorkdir: t.TempDir(),
		SessionStoreDir: sessHost,
		Sandbox:         sb,
	})
	if err != nil {
		t.Fatalf("dsh OpenSession in sandbox: %v", err)
	}
	defer sess.Close(context.Background(), true)

	if len(sb.seen) != 1 || sb.seen[0].Dir != "/workspace" || !strings.HasPrefix(sb.seen[0].Env["DSH_HOME"], "/run/agentd/session/dsh-native/") {
		t.Fatalf("unexpected dsh sandbox launch: %+v", sb.seen)
	}
}

func TestSandboxPiExecutionAndPathMapping(t *testing.T) {
	sb := newMockSandbox(t, func(_ spi.SandboxProcessSpec, in io.Reader, out io.Writer) {
		sc := bufio.NewScanner(in)
		for sc.Scan() {
			var req map[string]any
			if json.Unmarshal(sc.Bytes(), &req) != nil {
				continue
			}
			id, _ := req["id"].(string)
			switch req["type"] {
			case "get_state":
				fmt.Fprintf(out, `{"type":"response","id":%q,"command":"get_state","success":true,"data":{"sessionId":"pi-1"}}`+"\n", id)
			case "prompt":
				fmt.Fprintf(out, `{"type":"response","id":%q,"command":"prompt","success":true}`+"\n", id)
				fmt.Fprintln(out, `{"type":"agent_end"}`)
			}
		}
	})
	cfgHost, _, _ := sb.ResolveStaging(spi.SandboxStagingConfig)
	sessHost, _, _ := sb.ResolveStaging(spi.SandboxStagingSession)
	skillsDir, _, _ := sb.ResolveStaging(spi.SandboxStagingSkills)
	skills, err := spi.MaterializeSkillsWithOptions([]*pb.SkillSpec{{Name: "s1", Content: "body"}}, spi.SkillMaterializeOptions{OutputDir: skillsDir})
	if err != nil {
		t.Fatal(err)
	}

	drv := pi.New("pi-in-container")
	sess, err := drv.OpenSession(t.Context(), spi.OpenRequest{
		Spec: &pb.RunSpec{
			RunId: "r-pi", SessionId: "s-pi", RuntimeId: "pi", Prompt: "hello",
			ModelProvider: &pb.ModelProviderConfig{BaseUrl: "https://gw.internal/v1", ApiKey: "sk-pi", DefaultModel: "m1"},
		},
		ResolvedWorkdir: t.TempDir(),
		ScratchDir:      cfgHost,
		SessionStoreDir: sessHost,
		Sandbox:         sb,
		Skills:          skills,
	})
	if err != nil {
		t.Fatalf("pi OpenSession in sandbox: %v", err)
	}
	defer sess.Close(context.Background(), true)

	if len(sb.seen) != 1 || sb.seen[0].Dir != "/workspace" {
		t.Fatalf("unexpected pi sandbox launch: %+v", sb.seen)
	}
	if !strings.HasPrefix(sb.seen[0].Env["PI_CODING_AGENT_DIR"], "/run/agentd/cfg/") {
		t.Fatalf("expected mapped PI_CODING_AGENT_DIR, got %+v", sb.seen[0].Env)
	}
	if !slices.Contains(sb.seen[0].Args, "/run/agentd/session/pi") || !slices.Contains(sb.seen[0].Args, "/run/agentd/skills/s1") {
		t.Fatalf("expected mapped session-dir and skill args, got %v", sb.seen[0].Args)
	}

	// Verify cross-container cold resume accepts a container-relative Pi JSONL handle.
	piSessionFile := filepath.Join(sessHost, "pi", "2026-12-24_test.jsonl")
	if err := os.WriteFile(piSessionFile, []byte(`{"type":"session","id":"pi-1","cwd":"/workspace"}`+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	sess2, err := drv.OpenSession(t.Context(), spi.OpenRequest{
		Spec: &pb.RunSpec{
			RunId: "r-pi-resume", SessionId: "s-pi", RuntimeId: "pi", Prompt: "resume",
			NativeSessionHandle: "/run/agentd/session/pi/2026-12-24_test.jsonl",
			ModelProvider:       &pb.ModelProviderConfig{BaseUrl: "https://gw.internal/v1", ApiKey: "sk-pi", DefaultModel: "m1"},
		},
		ResolvedWorkdir: t.TempDir(),
		ScratchDir:      cfgHost,
		SessionStoreDir: sessHost,
		Sandbox:         sb,
	})
	if err != nil {
		t.Fatalf("pi cold resume in sandbox: %v", err)
	}
	defer sess2.Close(context.Background(), true)
	if !slices.Contains(sb.seen[1].Args, "/run/agentd/session/pi/2026-12-24_test.jsonl") {
		t.Fatalf("expected mapped --session handle arg, got %v", sb.seen[1].Args)
	}
}

func TestSandboxACPExecutionAndPathMapping(t *testing.T) {
	sb := newMockSandbox(t, func(_ spi.SandboxProcessSpec, in io.Reader, out io.Writer) {
		sc := bufio.NewScanner(in)
		for sc.Scan() {
			var req struct {
				ID     any            `json:"id"`
				Method string         `json:"method"`
				Params map[string]any `json:"params"`
			}
			if json.Unmarshal(sc.Bytes(), &req) != nil {
				continue
			}
			switch req.Method {
			case "initialize":
				fmt.Fprintf(out, `{"jsonrpc":"2.0","id":%v,"result":{"protocolVersion":1,"agentCapabilities":{"loadSession":true}}}`+"\n", req.ID)
			case "session/new":
				if req.Params["cwd"] != "/workspace" {
					t.Errorf("acp session/new cwd = %v, want /workspace", req.Params["cwd"])
				}
				fmt.Fprintf(out, `{"jsonrpc":"2.0","id":%v,"result":{"sessionId":"acp-1"}}`+"\n", req.ID)
			case "session/set_config_option":
				fmt.Fprintf(out, `{"jsonrpc":"2.0","id":%v,"result":{"configOptions":[]}}`+"\n", req.ID)
			case "session/prompt":
				fmt.Fprintf(out, `{"jsonrpc":"2.0","id":%v,"result":{"stopReason":"end_turn"}}`+"\n", req.ID)
			}
		}
	})
	cfgHost, _, _ := sb.ResolveStaging(spi.SandboxStagingConfig)
	sessHost, _, _ := sb.ResolveStaging(spi.SandboxStagingSession)
	var opencodePreset acp.Spec
	for _, p := range acp.BuiltinPresets() {
		if p.ID == "opencode" {
			opencodePreset = p
			break
		}
	}
	opencodePreset.Executable = "opencode-in-container"
	drv := acp.New(opencodePreset)
	sess, err := drv.OpenSession(t.Context(), spi.OpenRequest{
		Spec: &pb.RunSpec{
			RunId: "r-acp", SessionId: "s-acp", RuntimeId: "opencode", Prompt: "hello",
			ModelProvider: &pb.ModelProviderConfig{BaseUrl: "https://gw.internal/v1", ApiKey: "sk-oc"},
		},
		ResolvedWorkdir: t.TempDir(),
		ScratchDir:      cfgHost,
		SessionStoreDir: sessHost,
		Sandbox:         sb,
	})
	if err != nil {
		t.Fatalf("acp OpenSession in sandbox: %v", err)
	}
	defer sess.Close(context.Background(), true)

	if len(sb.seen) != 1 || sb.seen[0].Binary != "opencode-in-container" || sb.seen[0].Dir != "/workspace" {
		t.Fatalf("unexpected acp sandbox launch: %+v", sb.seen)
	}
	if sb.seen[0].Env["HOME"] != "/run/agentd/session/acp" || !strings.HasPrefix(sb.seen[0].Env["OPENCODE_CONFIG"], "/run/agentd/cfg/") {
		t.Fatalf("expected mapped ACP session/config env, got %+v", sb.seen[0].Env)
	}
	_ = runtimes.EnvSliceToSandboxMap
}

func TestNormalizeOpenAIGatewayURL(t *testing.T) {
	cases := []struct {
		in   string
		wire pb.ModelWireAPI
		want string
	}{
		{"http://host.docker.internal:3425", pb.ModelWireAPI_MODEL_WIRE_API_UNSPECIFIED, "http://host.docker.internal:3425/v1"},
		{"https://gw.example.com/", pb.ModelWireAPI_MODEL_WIRE_API_UNSPECIFIED, "https://gw.example.com/v1"},
		{"https://gw.example.com/v1", pb.ModelWireAPI_MODEL_WIRE_API_UNSPECIFIED, "https://gw.example.com/v1"},
		{"https://gw.example.com/openai-proxy", pb.ModelWireAPI_MODEL_WIRE_API_UNSPECIFIED, "https://gw.example.com/openai-proxy"},
		{"http://host.docker.internal:3425", pb.ModelWireAPI_MODEL_WIRE_API_OPENAI_CHAT, "http://host.docker.internal:3425"},
		{"http://host.docker.internal:3425", pb.ModelWireAPI_MODEL_WIRE_API_OPENAI_RESPONSES, "http://host.docker.internal:3425"},
		{"", pb.ModelWireAPI_MODEL_WIRE_API_UNSPECIFIED, ""},
	}
	for _, tc := range cases {
		if got := runtimes.NormalizeOpenAIGatewayURL(tc.in, tc.wire); got != tc.want {
			t.Errorf("NormalizeOpenAIGatewayURL(%q, %s) = %q, want %q", tc.in, tc.wire, got, tc.want)
		}
	}
}

func TestSandboxCodexApprovalPolicyUntrusted(t *testing.T) {
	var gotPolicy, gotSandbox, gotReviewer any
	sb := newMockSandbox(t, func(_ spi.SandboxProcessSpec, in io.Reader, out io.Writer) {
		sc := bufio.NewScanner(in)
		for sc.Scan() {
			var req struct {
				ID     any            `json:"id"`
				Method string         `json:"method"`
				Params map[string]any `json:"params"`
			}
			if json.Unmarshal(sc.Bytes(), &req) != nil {
				continue
			}
			switch req.Method {
			case "initialize":
				fmt.Fprintf(out, `{"jsonrpc":"2.0","id":%v,"result":{"userAgent":"codex-test"}}`+"\n", req.ID)
			case "thread/start":
				gotPolicy = req.Params["approvalPolicy"]
				gotSandbox = req.Params["sandbox"]
				gotReviewer = req.Params["approvalsReviewer"]
				fmt.Fprintf(out, `{"jsonrpc":"2.0","id":%v,"result":{"thread":{"id":"th-ask"},"approvalsReviewer":"user"}}`+"\n", req.ID)
			case "turn/start":
				fmt.Fprintf(out, `{"jsonrpc":"2.0","id":%v,"result":{"turn":{"id":"turn-1"}}}`+"\n", req.ID)
				fmt.Fprintln(out, `{"jsonrpc":"2.0","method":"turn/completed","params":{"turn":{"id":"turn-1","status":"completed"}}}`)
			}
		}
	})
	cfgHost, _, _ := sb.ResolveStaging(spi.SandboxStagingConfig)
	sessHost, _, _ := sb.ResolveStaging(spi.SandboxStagingSession)
	sess, err := codex.New("codex-in-container").OpenSession(t.Context(), spi.OpenRequest{
		Spec: &pb.RunSpec{
			RunId: "r-codex-ask", SessionId: "s-codex-ask", RuntimeId: "codex",
			ApprovalMode: "ask", UserQuestionsMode: "host", Prompt: "hi",
		},
		ResolvedWorkdir: t.TempDir(),
		ScratchDir:      cfgHost,
		SessionStoreDir: sessHost,
		Sandbox:         sb,
	})
	if err != nil {
		t.Fatalf("codex OpenSession ask in sandbox: %v", err)
	}
	defer sess.Close(context.Background(), true)
	if gotSandbox != "danger-full-access" || gotPolicy != "untrusted" || gotReviewer != "user" {
		t.Fatalf("sandbox codex ask params: sandbox=%v policy=%v reviewer=%v", gotSandbox, gotPolicy, gotReviewer)
	}
}
