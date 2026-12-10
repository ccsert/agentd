package cli

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	agentdv1 "agentd.dev/agentd/sdk/go/agentd/v1"
	"agentd.dev/agentd/sdk/go/agentd/v1/agentdv1connect"
)

func invokeUI(t *testing.T, in io.Reader, args ...string) (stdout, stderr string, err error) {
	t.Helper()
	root := NewRootCmd()
	var out, diagnostics bytes.Buffer
	root.SetArgs(args)
	root.SetIn(in)
	root.SetOut(&out)
	root.SetErr(&diagnostics)
	err = root.ExecuteContext(t.Context())
	return out.String(), diagnostics.String(), err
}

func TestLanguageAndHelp(t *testing.T) {
	for _, tc := range []struct {
		name string
		env  map[string]string
		args []string
		want string
	}{
		{"explicit Chinese", map[string]string{"AGENTD_LANG": "en"}, []string{"--lang", "zh", "--help"}, "守护进程与接入"},
		{"explicit English", map[string]string{"AGENTD_LANG": "zh"}, []string{"--lang", "en", "--help"}, "Daemon & Enrollment"},
		{"environment override", map[string]string{"AGENTD_LANG": "zh", "LANG": "en_US.UTF-8"}, []string{"--help"}, "任务与交互会话"},
		{"auto Chinese", map[string]string{"AGENTD_LANG": "en", "LANG": "zh_CN.UTF-8"}, []string{"--lang", "auto", "--help"}, "诊断与版本"},
		{"auto English", map[string]string{"LANG": "en_US.UTF-8"}, []string{"--lang", "auto", "--help"}, "Diagnostics"},
		{"locale from environment", map[string]string{"LANG": "zh_CN.UTF-8"}, []string{"--help"}, "运行时、插件与密钥"},
		{"LC_MESSAGES", map[string]string{"LC_MESSAGES": "zh_TW.UTF-8", "LANG": "en_US.UTF-8"}, []string{"chat", "--help"}, "全局标志"},
		{"LC_ALL", map[string]string{"LC_ALL": "en_US.UTF-8", "LC_MESSAGES": "zh_CN.UTF-8"}, []string{"chat", "--help"}, "Global Flags"},
		{"child help", map[string]string{}, []string{"--lang", "zh", "help", "runtime", "list"}, "探测深度"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for _, key := range []string{"AGENTD_LANG", "LC_ALL", "LC_MESSAGES", "LANG"} {
				t.Setenv(key, tc.env[key])
			}
			stdout, stderr, err := invokeUI(t, nil, tc.args...)
			if err != nil || stderr != "" || !strings.Contains(stdout, tc.want) || strings.Contains(stdout, "\x1b") {
				t.Fatalf("stdout=%q stderr=%q error=%v, want %q in stdout", stdout, stderr, err, tc.want)
			}
		})
	}
}

func TestPresentationFlagSyntaxErrors(t *testing.T) {
	for _, flag := range []string{"--lang=fr", "--color=sometimes"} {
		out, stderr, err := invokeUI(t, nil, "daemon", "run", "--lang=zh", flag, "--help")
		if err == nil || out != "" || strings.Count(stderr, "错误:") != 1 || !strings.Contains(stderr, "用法:") {
			t.Fatalf("%s: stdout=%q stderr=%q err=%v", flag, out, stderr, err)
		}
	}
	out, stderr, err := invokeUI(t, nil, "watch", "--json", "--nonexistent")
	if err == nil || out != "" || strings.Contains(stderr, "Usage:") {
		t.Fatalf("JSON syntax error: stdout=%q stderr=%q err=%v", out, stderr, err)
	}
}

func TestColorPolicy(t *testing.T) {
	for _, tc := range []struct {
		name, flag, mode string
		explicit, tty    bool
		json, want       bool
		env              map[string]string
	}{
		{"auto terminal", "auto", "auto", true, true, false, true, nil},
		{"auto pipe", "auto", "auto", true, false, false, false, nil},
		{"always terminal", "always", "always", true, true, false, true, nil},
		{"always pipe", "always", "always", true, false, false, true, nil},
		{"never overrides force", "never", "never", true, true, false, false, map[string]string{"CLICOLOR_FORCE": "1"}},
		{"NO_COLOR", "", "never", false, true, false, false, map[string]string{"NO_COLOR": "1", "CLICOLOR_FORCE": "1"}},
		{"explicit always overrides NO_COLOR", "always", "always", true, true, false, true, map[string]string{"NO_COLOR": "1"}},
		{"force on pipe", "", "always", false, false, false, true, map[string]string{"CLICOLOR_FORCE": "1"}},
		{"force zero", "", "auto", false, true, false, true, map[string]string{"CLICOLOR_FORCE": "0"}},
		{"dumb terminal auto", "auto", "auto", true, true, false, false, map[string]string{"TERM": "dumb"}},
		{"machine output", "always", "always", true, true, true, false, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			get := func(key string) string { return tc.env[key] }
			mode := colorMode(tc.flag, tc.explicit, get)
			if got := terminalColor(mode, tc.tty, tc.json, get); mode != tc.mode || got != tc.want {
				t.Fatalf("mode=%q, ANSI=%t; want mode=%q, ANSI=%t", mode, got, tc.mode, tc.want)
			}
		})
	}
}

func TestProbeFailedStatus(t *testing.T) {
	for _, tc := range []struct {
		lang  language
		label string
	}{
		{chinese, "探测失败"},
		{english, "probe_failed"},
	} {
		ui := terminalUI{language: tc.lang, color: true}
		if got, want := ui.status("probe_failed"), "\x1b[31m✖ "+tc.label+"\x1b[0m"; got != want {
			t.Errorf("status in %s = %q, want %q", tc.lang, got, want)
		}
	}
}

func TestTableAlignsCJKAndANSI(t *testing.T) {
	ui := terminalUI{language: chinese, color: true}
	table := uiTable{ui: ui}
	table.header("运行时", "认证状态", "版本")
	table.row("本地Ａ", ui.status("not_probed"), "v1")
	table.row("e\u0301cho", ui.status("authenticated"), "v2")
	var output bytes.Buffer
	if err := table.writeTo(&output); err != nil {
		t.Fatal(err)
	}
	lines := strings.Split(strings.TrimSuffix(output.String(), "\n"), "\n")
	for i, suffix := range []string{"版本", "v1", "v2"} {
		before, _, found := strings.Cut(lines[i], suffix)
		if !found || displayWidth(before) != 18 {
			t.Fatalf("column alignment: line %q, start=%d", lines[i], displayWidth(before))
		}
	}
	if got := textCell("\x1b]8;;https://example.invalid\x1b\\链接\x1b]8;;\x07\x1b[31m！\x1b[0m"); got != "链接！" {
		t.Fatalf("unexpected escape rendering: %q", got)
	}
}

func TestBilingualErrorHints(t *testing.T) {
	missing := filepath.Join(t.TempDir(), "missing.yaml")
	f := globalFlags{configPath: missing}
	for _, tc := range []struct {
		err, en, zh, command string
	}{
		{"dial unix /tmp/agentd.sock: connect: no such file or directory", "Start the local daemon", "启动本地守护进程", "agentd daemon run --local"},
		{"open profile daemon.token: no such file or directory", "Start the local daemon", "启动本地守护进程", "agentd daemon status"},
		{"daemon is already running: profile lock is held", "separate profile", "独立配置档", "--profile <name>"},
		{"workspace write lease is held", "holding the lease", "写租约", "agentd cancel <run_id> --complete-if-idle"},
		{`invalid content-type: "text/html"`, "target returned HTML", "目标返回了 HTML", "Connect/gRPC"},
		{"FAILURE_CODE_AUTH_EXPIRED (401)", "runtime account", "运行时账号", "agentd runtime list --level account"},
		{"HTTP status 402", "gateway quota", "网关的配额", ""},
		{"FAILURE_CODE_BUDGET_EXCEEDED", "gateway quota", "网关的配额", ""},
		{"FAILURE_CODE_RUNTIME_NOT_INSTALLED", "which runtimes", "运行时及其安装情况", "agentd doctor"},
		{"local_auth is required for a non-loopback TCP listener", "Require local authentication", "启用本地认证", "--local-auth=true"},
		{"unresolved model provider credential placeholder", "agentd-hook-secret-vault", "启用 agentd-hook-secret-vault", "agentd secret policy"},
		{"stat config file " + missing + ": no such file", "omit --config", "省略 --config", ""},
	} {
		t.Run(tc.en+"/"+tc.err, func(t *testing.T) {
			for _, lang := range []language{english, chinese} {
				var output bytes.Buffer
				ui := terminalUI{language: lang, color: lang == chinese}
				if err := f.writeError(&output, ui, errors.New(tc.err)); err != nil {
					t.Fatal(err)
				}
				got := plainTerminalText(output.String())
				assertUIContains(t, got, lang.text("Error:", "✖ 错误:"), lang.text("Hint:", "💡 提示:"),
					lang.text(tc.en, tc.zh), tc.command)
				if strings.Count(got, lang.text("Error:", "错误:")) != 1 || strings.Contains(output.String(), "\x1b") != ui.color {
					t.Fatalf("unexpected error rendering: %q", output.String())
				}
			}
		})
	}

	out, stderr, err := invokeUI(t, nil, "--lang", "zh", "--color", "always", "doctor", "--json", "--config", missing)
	if err == nil || !json.Valid([]byte(out)) || !strings.Contains(out, `"status": "FAIL"`) ||
		strings.Contains(out+stderr, "\x1b") || strings.Contains(stderr, "用法:") {
		t.Fatalf("stdout=%q stderr=%q err=%v", out, stderr, err)
	}
}

func TestChatHelpIsLocalAndPipeHasNoPrompt(t *testing.T) {
	for _, lang := range []language{chinese, english} {
		t.Run(string(lang), func(t *testing.T) {
			t.Setenv("CLICOLOR_FORCE", "")
			t.Setenv("NO_COLOR", "")
			t.Setenv("HOME", t.TempDir())
			daemon := &chatUTF8Daemon{}
			path, handler := agentdv1connect.NewDaemonServiceHandler(daemon)
			mux := http.NewServeMux()
			mux.Handle(path, handler)
			server := httptest.NewServer(mux)
			defer server.Close()

			out, stderr, err := invokeUI(t, strings.NewReader("/help\n/quit\n"), "chat", "--addr", server.URL,
				"--runtime", "codex", "--lang", string(lang), "--color", "auto")
			if err != nil || out != "" || len(daemon.delivered) != 0 || daemon.cancelCalls != 1 {
				t.Fatalf("stdout=%q stderr=%q delivered=%q cancelled=%d err=%v", out, stderr, daemon.delivered, daemon.cancelCalls, err)
			}
			assertUIContains(t, stderr, lang.text("Chat commands", "聊天命令"), "/steer", "/interrupt", "/abort", "/answer", "/detach", "/help", "/quit", "/exit")
			if strings.ContainsAny(stderr, "›\x1b") {
				t.Fatalf("prompt or color leaked into pipe: %q", stderr)
			}
		})
	}
}

func TestChatAndWatchRecordStyles(t *testing.T) {
	var output bytes.Buffer
	r := recordRenderer{out: &output, ui: terminalUI{language: chinese, color: true, interactive: true}}
	for _, event := range []*agentdv1.SemanticEvent{
		{Kind: agentdv1.SemanticEventKind_SEMANTIC_EVENT_KIND_REASONING_DELTA, Text: "推理"},
		{Kind: agentdv1.SemanticEventKind_SEMANTIC_EVENT_KIND_REASONING_DELTA, Text: "中"},
		{Kind: agentdv1.SemanticEventKind_SEMANTIC_EVENT_KIND_ASSISTANT_TEXT_DELTA, Text: "\x1b[31m回答"},
		{Kind: agentdv1.SemanticEventKind_SEMANTIC_EVENT_KIND_TOOL_CALL_STARTED, ToolName: "读取"},
		{Kind: agentdv1.SemanticEventKind_SEMANTIC_EVENT_KIND_TOOL_CALL_COMPLETED, ToolName: "读取"},
		{Kind: agentdv1.SemanticEventKind_SEMANTIC_EVENT_KIND_TOOL_CALL_COMPLETED, ToolName: "读取", IsError: true},
	} {
		if err := r.semantic(event); err != nil {
			t.Fatal(err)
		}
	}
	for _, event := range []*agentdv1.ControlEvent{
		{Kind: agentdv1.ControlEventKind_CONTROL_EVENT_KIND_INTERACTION_REQUESTED, Interaction: &agentdv1.InteractionRequest{RequestId: "req-42", Prompt: "继续执行？"}},
		{Kind: agentdv1.ControlEventKind_CONTROL_EVENT_KIND_USAGE_REPORTED, Usage: &agentdv1.UsageMetrics{
			InputTokens: 5, OutputTokens: 3, ContextUsedTokens: 76000, ContextWindowTokens: 80000,
		}},
		{Kind: agentdv1.ControlEventKind_CONTROL_EVENT_KIND_TURN_ENDED, RunState: agentdv1.RunState_RUN_STATE_SUCCEEDED},
	} {
		if err := r.control(event, "turn-42"); err != nil {
			t.Fatal(err)
		}
	}
	assertUIContains(t, output.String(), "\x1b[2m💭 思考  推理\x1b[0m\x1b[2m中\x1b[0m\n回答",
		"\x1b[36m▸ 工具已启动", "\x1b[32m✓ 工具已完成", "\x1b[31m✖ 工具失败", "\x1b[33m◆ 等待交互",
		"/answer req-42 approve", "/answer req-42 deny", "输入 5 · 输出 3",
		"上下文 \x1b[31m76k/80k (95%)", "turn-42", "\x1b[32m✓ 已成功")
	if strings.Count(output.String(), "💭 思考") != 1 {
		t.Fatalf("thinking label repeated: %q", output.String())
	}

	output.Reset()
	r.jsonOut = true
	rec := &agentdv1.RecordEnvelope{TurnId: "turn-42", Payload: &agentdv1.RecordEnvelope_ControlEvent{
		ControlEvent: &agentdv1.ControlEvent{Kind: agentdv1.ControlEventKind_CONTROL_EVENT_KIND_TURN_ENDED,
			RunState: agentdv1.RunState_RUN_STATE_SUCCEEDED},
	}}
	if err := r.record(rec); err != nil || !json.Valid(output.Bytes()) || strings.Contains(output.String(), "\x1b") {
		t.Fatalf("JSON record=%q err=%v", output.String(), err)
	}
	assertUIContains(t, strings.ReplaceAll(output.String(), " ", ""), `"turn_id":"turn-42"`, `"run_state":"RUN_STATE_SUCCEEDED"`)
}

func TestContextOccupancy(t *testing.T) {
	for _, tc := range []struct {
		used, window int64
		ui           terminalUI
		want         string
	}{
		{77700, 475000, terminalUI{}, "77.7k / 475k (16%)"},
		{800, 1000, terminalUI{color: true}, "\x1b[33m800 / 1k (80%)\x1b[0m"},
		{810, 900, terminalUI{}, "810 / 900 (90%)"},
		{0, 1000, terminalUI{language: chinese}, "上限 1k"},
		{77, 0, terminalUI{}, "77 used"},
		{0, 0, terminalUI{}, ""},
	} {
		usage := &agentdv1.UsageMetrics{ContextUsedTokens: tc.used, ContextWindowTokens: tc.window}
		if got := tc.ui.contextOccupancy(usage, " / "); got != tc.want {
			t.Errorf("contextOccupancy(%d, %d) = %q, want %q", tc.used, tc.window, got, tc.want)
		}
	}
}

func TestPipedTTYDetection(t *testing.T) {
	t.Setenv("CLICOLOR_FORCE", "")
	t.Setenv("NO_COLOR", "")
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	defer w.Close()
	autoFlags := globalFlags{color: "auto", colorSet: true}
	if ui := autoFlags.ui(w); ui.color || ui.interactive || isTerminal(r) {
		t.Fatalf("auto pipe was treated as a terminal: %+v", ui)
	}
	alwaysFlags := globalFlags{color: "always", colorSet: true}
	if ui := alwaysFlags.ui(w); !ui.color || ui.interactive {
		t.Fatalf("explicit --color always on pipe: got %+v, want color=true interactive=false", ui)
	}
}

func assertUIContains(t *testing.T, got string, want ...string) {
	t.Helper()
	for _, fragment := range want {
		if !strings.Contains(got, fragment) {
			t.Errorf("output %q does not contain %q", got, fragment)
		}
	}
}
