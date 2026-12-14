package claude

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"testing"
	"time"

	"agentd.dev/agentd/internal/spi"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
)

const (
	fakeSession   = "native-claude"
	initFrame     = `{"type":"system","subtype":"init","session_id":"native-claude"}`
	resultFrame   = `{"type":"result","subtype":"success","is_error":false,"session_id":"native-claude","usage":{"input_tokens":11,"output_tokens":7,"cache_read_input_tokens":3,"cache_creation_input_tokens":5},"total_cost_usd":0.125}`
	approvalFrame = `{"type":"control_request","request_id":"approval-1","request":{"subtype":"can_use_tool","tool_name":"Write","input":{"file_path":"example.txt"}}}`
	questionFrame = `{"type":"control_request","request_id":"question-1","request":{"subtype":"can_use_tool","tool_name":"AskUserQuestion","input":{"questions":[{"question":"Pick a format","options":[{"label":"Summary"},{"label":"Full"}],"multiSelect":false}]}}}`
)

func TestClaudeStreamProjection(t *testing.T) {
	s := openFake(t, "stream", &pb.RunSpec{Prompt: "initial", InputId: "initial-id"}, nil, "")
	var text, reasoning, child string
	var calls, completions, links, rawFrames, opened int
	var lastSeq uint64
	for {
		rec := nextRecord(t, s)
		if rec.GetSeq() != lastSeq+1 || rec.GetStreamId() != s.StreamID() || rec.GetSessionId() != "logical-session" || rec.GetRunId() != "logical-run" {
			t.Fatalf("invalid sequence or identity in %v", rec)
		}
		lastSeq = rec.GetSeq()
		if n := rec.GetNativeFrame(); n != nil {
			rawFrames++
			if n.GetProtocolFamily() != pb.ProtocolFamily_PROTOCOL_FAMILY_CLAUDE || n.GetDirection() != pb.FrameDirection_FRAME_DIRECTION_INBOUND || !json.Valid([]byte(n.GetRawJson())) {
				t.Fatalf("invalid native frame %v", n)
			}
			if strings.Contains(n.GetRawJson(), "child reply") && !slices.Equal(rec.GetAgentPath(), []string{"tool-task"}) {
				t.Fatalf("child native path %v", rec.GetAgentPath())
			}
		}
		switch e := rec.GetSemanticEvent(); e.GetKind() {
		case pb.SemanticEventKind_SEMANTIC_EVENT_KIND_ASSISTANT_TEXT_DELTA:
			if len(rec.GetAgentPath()) == 0 {
				text += e.GetText()
			} else {
				if !slices.Equal(rec.GetAgentPath(), []string{"tool-task"}) {
					t.Fatalf("child semantic path %v", rec.GetAgentPath())
				}
				child += e.GetText()
			}
		case pb.SemanticEventKind_SEMANTIC_EVENT_KIND_REASONING_DELTA:
			reasoning += e.GetText()
		case pb.SemanticEventKind_SEMANTIC_EVENT_KIND_TOOL_CALL_STARTED:
			calls++
			if e.GetToolCallId() != "tool-task" || e.GetToolName() != "Agent" || e.GetArgumentsJson() != `{"prompt":"child"}` {
				t.Fatalf("wrong tool call %v", e)
			}
		case pb.SemanticEventKind_SEMANTIC_EVENT_KIND_TOOL_CALL_COMPLETED:
			completions++
			if e.GetToolCallId() != "tool-task" || e.GetResultJson() != `[{"type":"text","text":"done"}]` || !e.GetIsError() {
				t.Fatalf("wrong tool result %v", e)
			}
		case pb.SemanticEventKind_SEMANTIC_EVENT_KIND_SUBAGENT_LINKED:
			links++
			if e.GetToolCallId() != "tool-task" {
				t.Fatalf("wrong subagent link %v", e)
			}
		}
		switch e := rec.GetControlEvent(); e.GetKind() {
		case pb.ControlEventKind_CONTROL_EVENT_KIND_SESSION_OPENED:
			opened++
		case pb.ControlEventKind_CONTROL_EVENT_KIND_USAGE_REPORTED:
			u := e.GetUsage()
			if u.GetInputTokens() != 11 || u.GetOutputTokens() != 7 || u.GetCacheReadTokens() != 3 ||
				u.GetCacheWriteTokens() != 5 || u.GetEstimatedCostUsd() != 0.125 {
				t.Fatalf("wrong usage %v", u)
			}
		case pb.ControlEventKind_CONTROL_EVENT_KIND_TURN_ENDED:
			if text != "hello world" || reasoning != "think" || child != "child reply" ||
				calls != 1 || completions != 1 || links != 1 || opened != 1 || rawFrames != 12 {
				t.Fatalf("text=%q reasoning=%q child=%q calls=%d completions=%d links=%d opens=%d frames=%d",
					text, reasoning, child, calls, completions, links, opened, rawFrames)
			}
			if s.NativeSessionHandle() != fakeSession || rec.GetNativeSessionId() != fakeSession || e.GetInputId() != "initial-id" || rec.GetTurnId() == "" {
				t.Fatalf("missing native session or turn identity %v", rec)
			}
			assertClosed(t, s, false, pb.RunState_RUN_STATE_SUCCEEDED, pb.FailureCode_FAILURE_CODE_UNSPECIFIED)
			return
		}
	}
}

func TestClaudeCLIOptionsAndResumeFailure(t *testing.T) {
	dir := t.TempDir()
	host := &testHost{}
	s := openFake(t, "resume", &pb.RunSpec{
		NativeSessionHandle: "missing-session", Model: "sonnet", SystemInstructions: "-custom prompt",
		McpServers: []*pb.McpServerSpec{
			{Name: "remote", Transport: "http", Endpoint: "https://example.test/mcp", BearerToken: "sensitive-fixture"},
			{Name: "local", Transport: "stdio", Command: "example", Args: []string{"--stdio"}},
		},
	}, host, dir)
	if !slices.Equal(host.secrets, []string{"sensitive-fixture"}) {
		t.Fatalf("registered secrets %v", host.secrets)
	}
	if s.NativeSessionHandle() != "missing-session" {
		t.Fatalf("resume handle %q", s.NativeSessionHandle())
	}
	rec := until(t, s, func(rec *pb.RecordEnvelope) bool { return rec.GetNativeFrame().GetFrameType() == "options_checked" })
	var options struct{ Config string }
	_ = json.Unmarshal([]byte(rec.GetNativeFrame().GetRawJson()), &options)
	if filepath.Dir(options.Config) != filepath.Join(dir, "runtime-cfg") {
		t.Fatalf("MCP config was not placed under ScratchDir: %q", options.Config)
	}
	ended := waitControl(t, s, pb.ControlEventKind_CONTROL_EVENT_KIND_TURN_ENDED)
	if ended.GetFailure().GetCode() != pb.FailureCode_FAILURE_CODE_RESUME_REJECTED {
		t.Fatalf("wrong resume turn failure %v", ended)
	}
	terminal := awaitTerminal(t, s)
	if terminal.GetFailure().GetCode() != pb.FailureCode_FAILURE_CODE_RESUME_REJECTED ||
		!strings.Contains(terminal.GetFailure().GetEvidence(), "No conversation found") {
		t.Fatalf("wrong resume failure %v", terminal)
	}
	s.Close(context.Background(), false)
	if _, err := os.Stat(options.Config); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("MCP config survived shutdown: %v", err)
	}
}

func TestClaudeRejectsMCPAllowedToolsWithUserConfig(t *testing.T) {
	d := New("claude")
	d.newCommand = func(context.Context, string, ...string) *exec.Cmd {
		t.Fatal("Claude started with an unenforceable tool allowlist")
		return nil
	}
	s, err := d.OpenSession(t.Context(), spi.OpenRequest{Spec: &pb.RunSpec{
		McpServers: []*pb.McpServerSpec{{Name: "tools", Transport: "stdio", Command: "tools", AllowedTools: []string{"read"}}},
	}})
	if s != nil || err == nil || !strings.Contains(err.Error(), "user_configuration_mode=exclude is required") {
		t.Fatalf("open = %v, %v", s, err)
	}
}

func TestClaudeReportsHistoryListingUnavailable(t *testing.T) {
	driver := New("claude")
	capabilities := defaultCapabilities()
	if _, supported := any(driver).(spi.SessionLister); supported || capabilities.GetSupportsSessionList() ||
		!strings.Contains(capabilities.GetRefusedOptions()["list_sessions"], "current Claude driver") {
		t.Fatalf("unexpected Claude history listing contract: %v", capabilities)
	}
}

func TestClaudeIdleCloseDeadlineAndTerminalState(t *testing.T) {
	for _, scenario := range []string{"idle-hang", "idle-failed-hang"} {
		t.Run(scenario, func(t *testing.T) {
			s := openFake(t, scenario, &pb.RunSpec{Prompt: "initial"}, nil, t.TempDir())
			want := waitControl(t, s, pb.ControlEventKind_CONTROL_EVENT_KIND_TURN_ENDED)
			ctx, cancel := context.WithTimeout(t.Context(), 30*time.Millisecond)
			defer cancel()
			if got := s.Close(ctx, false); got != pb.CleanupState_CLEANUP_STATE_TIMEOUT {
				t.Fatalf("deadline close = %s", got)
			}
			assertClosed(t, s, false, want.GetRunState(), want.GetFailure().GetCode())
		})
	}
}

func TestClaudeForkSession(t *testing.T) {
	s := openFake(t, "fork", &pb.RunSpec{
		NativeSessionHandle: "source", ForkSession: true, Prompt: "initial",
	}, nil, t.TempDir())
	waitControl(t, s, pb.ControlEventKind_CONTROL_EVENT_KIND_SESSION_OPENED)
	// Initialization can be acknowledged before the fork announces its new ID.
	if s.NativeSessionHandle() == "" {
		waitNative(t, s, "system")
	}
	if got := s.NativeSessionHandle(); got != "native-claude" {
		t.Fatalf("native handle = %q, want native-claude", got)
	}
	caps := s.EffectiveCapabilities()
	if !caps.GetSupportsFork() || !caps.GetSupportsImageInput() || caps.GetSupportsSessionList() {
		t.Fatalf("unexpected capabilities: %v", caps)
	}
}

func TestClaudeForkRequiresHandleBeforeSpawning(t *testing.T) {
	d := New("claude")
	d.newCommand = func(context.Context, string, ...string) *exec.Cmd {
		t.Fatal("fork without a source should not spawn")
		return nil
	}
	s, err := d.OpenSession(t.Context(), spi.OpenRequest{Spec: &pb.RunSpec{ForkSession: true}})
	if s != nil || err == nil || !strings.Contains(err.Error(), "native_session_handle is required") {
		t.Fatalf("session %v, error %v", s, err)
	}
}

func TestClaudeDeliveryModes(t *testing.T) {
	s := openFake(t, "delivery", &pb.RunSpec{Prompt: "initial"}, nil, "")
	status(t, s, pb.DeliveryMode_DELIVERY_MODE_NOW, "steer", pb.DeliveryStatus_DELIVERY_STATUS_INJECTED)
	status(t, s, pb.DeliveryMode_DELIVERY_MODE_WHEN_IDLE, "busy", pb.DeliveryStatus_DELIVERY_STATUS_REJECTED_BUSY)
	status(t, s, pb.DeliveryMode_DELIVERY_MODE_AFTER_TURN, "withdraw", pb.DeliveryStatus_DELIVERY_STATUS_QUEUED_LOCAL_WAL)
	status(t, s, pb.DeliveryMode_DELIVERY_MODE_UNSPECIFIED, "queued", pb.DeliveryStatus_DELIVERY_STATUS_QUEUED_LOCAL_WAL)
	if err := s.Withdraw(t.Context(), "withdraw"); err != nil {
		t.Fatal(err)
	}
	waitNative(t, s, "steer_received")
	status(t, s, pb.DeliveryMode_DELIVERY_MODE_INTERRUPT, "replacement", pb.DeliveryStatus_DELIVERY_STATUS_INTERRUPTED_AND_STARTED)
	waitNative(t, s, "replacement_received")
	waitNative(t, s, "queued_received")
	waitControl(t, s, pb.ControlEventKind_CONTROL_EVENT_KIND_TURN_ENDED)
	if err := s.Withdraw(t.Context(), "queued"); err == nil {
		t.Fatal("withdraw succeeded after input was dispatched")
	}
	status(t, s, pb.DeliveryMode_DELIVERY_MODE_NOW, "no-active", pb.DeliveryStatus_DELIVERY_STATUS_REJECTED_NO_ACTIVE_TURN)
	status(t, s, pb.DeliveryMode_DELIVERY_MODE_WHEN_IDLE, "idle", pb.DeliveryStatus_DELIVERY_STATUS_STARTED)
	waitNative(t, s, "idle_received")
	if err := s.Abort(t.Context(), "stop"); err != nil {
		t.Fatal(err)
	}
	waitNative(t, s, "abort_received")
	waitControl(t, s, pb.ControlEventKind_CONTROL_EVENT_KIND_TURN_ENDED)
	assertClosed(t, s, false, pb.RunState_RUN_STATE_SUCCEEDED, pb.FailureCode_FAILURE_CODE_UNSPECIFIED)
}

func TestClaudeInterruptTimeoutDoesNotDispatchReplacement(t *testing.T) {
	s := openFake(t, "interrupt-timeout", &pb.RunSpec{Prompt: "initial"}, nil, "")
	ctx, cancel := context.WithTimeout(t.Context(), 150*time.Millisecond)
	defer cancel()
	out, err := s.Deliver(ctx, "interrupt", nil, &pb.DeliverInputCommand{
		InputId: "replacement", Content: "replacement", Mode: pb.DeliveryMode_DELIVERY_MODE_INTERRUPT,
	})
	if err != nil || out.GetDeliveryStatus() != pb.DeliveryStatus_DELIVERY_STATUS_ABORT_PENDING {
		t.Fatalf("interrupt result %v, %v", out, err)
	}
	status(t, s, pb.DeliveryMode_DELIVERY_MODE_AFTER_TURN, "queued", pb.DeliveryStatus_DELIVERY_STATUS_QUEUED_LOCAL_WAL)
	waitNative(t, s, "queued_received")
	waitControl(t, s, pb.ControlEventKind_CONTROL_EVENT_KIND_TURN_ENDED)
	assertClosed(t, s, false, pb.RunState_RUN_STATE_SUCCEEDED, pb.FailureCode_FAILURE_CODE_UNSPECIFIED)
}

func TestClaudeInteraction(t *testing.T) {
	for _, mode := range []string{"host", "unattended", "close-pending"} {
		t.Run(mode, func(t *testing.T) {
			questionsMode := mode
			if mode == "close-pending" {
				questionsMode = "host"
			}
			s := openFake(t, mode, &pb.RunSpec{Prompt: "initial", UserQuestionsMode: questionsMode}, nil, "")
			if s.EffectiveCapabilities().GetSupportsUserQuestions() != (questionsMode == "host") {
				t.Fatal("effective interaction capability does not match mode")
			}
			if questionsMode == "host" {
				req := waitControl(t, s, pb.ControlEventKind_CONTROL_EVENT_KIND_INTERACTION_REQUESTED).GetInteraction()
				if req.GetRequestId() != "approval-1" || req.GetKind() != "approval" {
					t.Fatalf("wrong approval %v", req)
				}
				if mode == "close-pending" {
					assertClosed(t, s, false, pb.RunState_RUN_STATE_CANCELLED, pb.FailureCode_FAILURE_CODE_CANCELLED)
					return
				}
				if err := s.AnswerInteraction(t.Context(), &pb.AnswerInteractionCommand{RequestId: "invalid", Approved: true}); err == nil {
					t.Fatal("accepted unknown interaction")
				}
				if err := s.AnswerInteraction(t.Context(), &pb.AnswerInteractionCommand{RequestId: "approval-1", Approved: true}); err != nil {
					t.Fatal(err)
				}
				waitControl(t, s, pb.ControlEventKind_CONTROL_EVENT_KIND_INTERACTION_RESOLVED)
				req = waitControl(t, s, pb.ControlEventKind_CONTROL_EVENT_KIND_INTERACTION_REQUESTED).GetInteraction()
				if req.GetRequestId() != "question-1" || req.GetKind() != "question" || req.GetPrompt() != "Pick a format" ||
					!slices.Equal(req.GetOptions(), []string{"Summary", "Full"}) {
					t.Fatalf("wrong question %v", req)
				}
				if err := s.AnswerInteraction(t.Context(), &pb.AnswerInteractionCommand{RequestId: "question-1", SelectedOptions: []string{"Full"}}); err != nil {
					t.Fatal(err)
				}
			} else {
				for _, id := range []string{"approval-1", "question-1"} {
					waitControl(t, s, pb.ControlEventKind_CONTROL_EVENT_KIND_WARNING)
					resolved := waitControl(t, s, pb.ControlEventKind_CONTROL_EVENT_KIND_INTERACTION_RESOLVED)
					if resolved.GetInteraction().GetRequestId() != id {
						t.Fatalf("resolved %v, want %s", resolved, id)
					}
				}
			}
			waitNative(t, s, "responses_checked")
			waitControl(t, s, pb.ControlEventKind_CONTROL_EVENT_KIND_TURN_ENDED)
			assertClosed(t, s, false, pb.RunState_RUN_STATE_SUCCEEDED, pb.FailureCode_FAILURE_CODE_UNSPECIFIED)
		})
	}
}

func TestClaudeLargeFrames(t *testing.T) {
	s := openFake(t, "large", &pb.RunSpec{Prompt: "initial"}, nil, "")
	first := waitNative(t, s, "assistant")
	if !first.GetTruncated() || len(first.GetRawJson()) != maxRawFrame {
		t.Fatalf("normal oversized frame had %d raw bytes, truncated=%v", len(first.GetRawJson()), first.GetTruncated())
	}
	record := until(t, s, func(rec *pb.RecordEnvelope) bool {
		return rec.GetSemanticEvent().GetKind() == pb.SemanticEventKind_SEMANTIC_EVENT_KIND_ASSISTANT_TEXT_DELTA
	})
	if got := len(record.GetSemanticEvent().GetText()); got != 200*1024 {
		t.Fatalf("text projection has %d bytes", got)
	}
	second := waitNative(t, s, "super_large")
	if !second.GetTruncated() || len(second.GetRawJson()) != maxRawFrame {
		t.Fatal("frame over decode budget was not recorded as truncated")
	}
	waitControl(t, s, pb.ControlEventKind_CONTROL_EVENT_KIND_TURN_ENDED)
	assertClosed(t, s, false, pb.RunState_RUN_STATE_SUCCEEDED, pb.FailureCode_FAILURE_CODE_UNSPECIFIED)
}

func TestClaudeProcessFailureAndCleanup(t *testing.T) {
	for _, tt := range []struct {
		scenario string
		code     pb.FailureCode
		evidence string
	}{
		{"crash", pb.FailureCode_FAILURE_CODE_PROCESS_CRASHED, "fixture crash"},
		{"auth", pb.FailureCode_FAILURE_CODE_AUTH_EXPIRED, "API Error: 401"},
		{"rate", pb.FailureCode_FAILURE_CODE_RATE_LIMITED, "rate_limit"},
	} {
		t.Run(tt.scenario, func(t *testing.T) {
			s := openFake(t, tt.scenario, &pb.RunSpec{Prompt: "initial", RunCredentials: map[string]string{"fixture": "temporary-fixture-secret"}}, nil, "")
			terminal := awaitTerminal(t, s)
			if terminal.GetRunState() != pb.RunState_RUN_STATE_FAILED || terminal.GetFailure().GetCode() != tt.code ||
				!strings.Contains(terminal.GetFailure().GetEvidence(), tt.evidence) {
				t.Fatalf("wrong terminal event %v", terminal)
			}
			if containsAny(terminal.GetFailure().GetEvidence(), "temporary-fixture-secret", "extra-secret-token") {
				t.Fatal("structured failure evidence leaked a credential")
			}
			got := s.Close(t.Context(), false)
			if !expectedCleanup(got) {
				t.Fatalf("cleanup %v", got)
			}
		})
	}
	t.Run("forced", func(t *testing.T) {
		s := openFake(t, "hang", &pb.RunSpec{Prompt: "initial"}, nil, "")
		waitNative(t, s, "stuck")
		assertClosed(t, s, true, pb.RunState_RUN_STATE_CANCELLED, pb.FailureCode_FAILURE_CODE_CANCELLED)
	})
	t.Run("backpressure", func(t *testing.T) {
		s := openFake(t, "flood", &pb.RunSpec{Prompt: "initial"}, nil, "")
		deadline := time.Now().Add(3 * time.Second)
		for len(s.events) < cap(s.events) && time.Now().Before(deadline) {
			time.Sleep(time.Millisecond)
		}
		if len(s.events) != cap(s.events) {
			t.Fatal("fake CLI did not fill the event buffer")
		}
		assertClosed(t, s, true, pb.RunState_RUN_STATE_CANCELLED, pb.FailureCode_FAILURE_CODE_CANCELLED)
	})
}

type testHost struct{ secrets []string }

func (h *testHost) RegisterSecret(s string)               { h.secrets = append(h.secrets, s) }
func (*testHost) PublishEvent(context.Context, spi.Event) {}

func openFake(t *testing.T, scenario string, spec *pb.RunSpec, host spi.HostRuntime, dir string) *session {
	t.Helper()
	d := New("claude")
	executable, err := filepath.Abs(os.Args[0])
	if err != nil {
		t.Fatal(err)
	}
	d.newCommand = func(ctx context.Context, _ string, args ...string) *exec.Cmd {
		cmd := exec.CommandContext(ctx, executable, append([]string{"-test.run=^TestClaudeFakeCLI$", "--"}, args...)...)
		cmd.Env = append(os.Environ(), "AGENTD_FAKE_CLAUDE="+scenario, "AGENTD_FAKE_DIR="+dir, "GORACE=atexit_sleep_ms=0")
		return cmd
	}
	spec.SessionId, spec.RunId = "logical-session", "logical-run"
	runtime, err := d.OpenSession(t.Context(), spi.OpenRequest{Spec: spec, Host: host, ResolvedWorkdir: dir, ScratchDir: dir})
	if err != nil {
		t.Fatal(err)
	}
	s := runtime.(*session)
	t.Cleanup(func() { s.Close(context.Background(), true) })
	return s
}

func status(t *testing.T, s *session, mode pb.DeliveryMode, id string, want pb.DeliveryStatus) {
	t.Helper()
	out, err := s.Deliver(t.Context(), id+"-command", &pb.ActorRef{ActorId: "tester"},
		&pb.DeliverInputCommand{Mode: mode, InputId: id, Content: id})
	if err != nil || out.GetDeliveryStatus() != want || out.GetCommandId() != id+"-command" {
		t.Fatalf("%s: got %v, %v; want %v", id, out, err, want)
	}
}

func nextRecord(t *testing.T, s *session) *pb.RecordEnvelope {
	t.Helper()
	select {
	case rec, ok := <-s.Events():
		if !ok {
			t.Fatal("Claude event stream closed before expected event")
		}
		if term := rec.GetControlEvent(); term.GetKind() == pb.ControlEventKind_CONTROL_EVENT_KIND_RUN_TERMINAL && strings.Contains(term.GetFailure().GetEvidence(), "fake CLI:") {
			t.Fatalf("fake CLI failed: %v", term.GetFailure())
		}
		return rec
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for Claude record")
		return nil
	}
}

func until(t *testing.T, s *session, match func(*pb.RecordEnvelope) bool) *pb.RecordEnvelope {
	t.Helper()
	for {
		rec := nextRecord(t, s)
		if match(rec) {
			return rec
		}
	}
}

func waitNative(t *testing.T, s *session, frameType string) *pb.NativeFrame {
	t.Helper()
	return until(t, s, func(rec *pb.RecordEnvelope) bool { return rec.GetNativeFrame().GetFrameType() == frameType }).GetNativeFrame()
}

func waitControl(t *testing.T, s *session, kind pb.ControlEventKind) *pb.ControlEvent {
	t.Helper()
	return until(t, s, func(rec *pb.RecordEnvelope) bool { return rec.GetControlEvent().GetKind() == kind }).GetControlEvent()
}

func awaitTerminal(t *testing.T, s *session) *pb.ControlEvent {
	t.Helper()
	terminal := waitControl(t, s, pb.ControlEventKind_CONTROL_EVENT_KIND_RUN_TERMINAL)
	waitControl(t, s, pb.ControlEventKind_CONTROL_EVENT_KIND_SESSION_CLOSED)
	if _, ok := <-s.Events(); ok {
		t.Fatal("received a frame after session closed")
	}
	return terminal
}

func assertClosed(t *testing.T, s *session, force bool, state pb.RunState, failure pb.FailureCode) {
	t.Helper()
	got := s.Close(t.Context(), force)
	if !expectedCleanup(got) {
		t.Fatalf("cleanup %v", got)
	}
	terminal := awaitTerminal(t, s)
	if terminal.GetRunState() != state || terminal.GetFailure().GetCode() != failure || terminal.GetCleanupState() != got {
		t.Fatalf("terminal event %v", terminal)
	}
}

func expectedCleanup(state pb.CleanupState) bool {
	return state == pb.CleanupState_CLEANUP_STATE_CONFIRMED ||
		runtime.GOOS == "windows" && state == pb.CleanupState_CLEANUP_STATE_UNKNOWN
}

type fakeCLI struct {
	d *json.Decoder
}

func TestClaudeFakeCLI(t *testing.T) {
	scenario := os.Getenv("AGENTD_FAKE_CLAUDE")
	if scenario == "" {
		return
	}
	cli := fakeCLI{d: json.NewDecoder(bufio.NewReader(os.Stdin))}
	if err := cli.run(scenario); err != nil {
		fmt.Fprintln(os.Stderr, "fake CLI:", err)
		os.Exit(91)
	}
	os.Exit(0)
}

func (c fakeCLI) run(scenario string) error {
	flags := os.Args[slices.Index(os.Args, "--")+1:]
	for _, expected := range []string{"-p", "--output-format stream-json", "--input-format stream-json", "--verbose", "--include-partial-messages", "--forward-subagent-text"} {
		if !strings.Contains(strings.Join(flags, " "), expected) {
			return fmt.Errorf("no %q flag", expected)
		}
	}
	if scenario == "provider" && !checkClaudeProvider(flags) {
		return errors.New("incorrect provider environment or instructions")
	}
	init, err := c.request("initialize")
	if err != nil {
		return err
	}
	if mcpScenario, ok := strings.CutPrefix(scenario, "mcp-policy-"); ok {
		return c.restrictedMCP(init, mcpScenario, flags)
	}
	if scenario == "resume" {
		return c.resume(flags)
	}
	if scenario == "fork" || scenario == "fork-anchor" {
		if scenario == "fork-anchor" {
			j := slices.Index(flags, "--resume-session-at")
			if j < 0 || j+1 >= len(flags) || flags[j+1] != anchorFixture {
				return fmt.Errorf("missing anchor in %q", flags)
			}
		} else if slices.Contains(flags, "--resume-session-at") {
			return fmt.Errorf("unexpected anchor in %q", flags)
		}
		i := slices.Index(flags, "--resume")
		if i < 0 || i+2 >= len(flags) || !slices.Equal(flags[i:i+3], []string{"--resume", "source", "--fork-session"}) {
			return fmt.Errorf("unexpected fork flags: %q", flags)
		}
	}
	c.emit(fmt.Sprintf(`{"type":"control_response","response":{"request_id":%q,"subtype":"success","response":{}}}`, init))
	initial := `"initial"`
	if scenario == "input-multimodal" {
		initial = claudeInitialBlocks
	}
	if err := c.expectUserContent(initial); err != nil {
		return err
	}
	c.emit(initFrame)
	switch scenario {
	case "fork", "fork-anchor", "provider":
		c.emit(resultFrame)
	case "stream":
		c.stream()
	case "input-text", "input-multimodal":
		c.emit(resultFrame)
		follow := `"follow-up"`
		if scenario == "input-multimodal" {
			follow = claudeFollowBlocks
		}
		if err := c.expectUserContent(follow); err != nil {
			return err
		}
	case "compact", "compact-focused", "compact-busy":
		if err := c.compact(scenario); err != nil {
			return err
		}
	case "delivery":
		if err := c.delivery(); err != nil {
			return err
		}
	case "interrupt-timeout":
		if _, err := c.request("interrupt"); err != nil {
			return err
		}
		time.Sleep(350 * time.Millisecond)
		c.emit(resultFrame)
		if err := c.user("queued"); err != nil {
			return err
		}
		c.emit(`{"type":"queued_received"}`)
		c.emit(resultFrame)
	case "host", "unattended", "close-pending":
		if err := c.interact(scenario, flags); err != nil || scenario == "close-pending" {
			return err
		}
	case "large":
		c.emit(`{"type":"assistant","message":{"content":[{"type":"text","text":"` + strings.Repeat("X", 200*1024) + `"}]}}`)
		c.emit(`{"type":"super_large","data":"` + strings.Repeat("X", maxLine) + `"}`)
	case "crash":
		fmt.Fprint(os.Stderr, strings.Repeat("z", 12*1024)+"\nfixture crash temporary-fixture-secret Authorization: Bearer extra-secret-token")
		os.Exit(17)
	case "auth":
		fmt.Fprintln(os.Stderr, "API Error: 401")
		os.Exit(18)
	case "auth-retry":
		c.emit(`{"type":"system","subtype":"api_retry","error":"authentication_failed","attempt":1,"max_retries":10,"retry_delay_ms":600}`)
		c.emit(`{"type":"system","subtype":"api_retry","error":"authentication_failed","attempt":2,"max_retries":10,"retry_delay_ms":1200}`)
		c.emit(resultFrame) // A buffered frame must not emit a second turn end.
		time.Sleep(30 * time.Second)
	case "budget-result":
		c.emit(`{"type":"result","subtype":"success","is_error":true,"result":"API Error: 402 budget exceeded"}`)
		return nil
	case "rate-recovery":
		c.emit(`{"type":"system","subtype":"api_retry","error":"rate_limit_error","status_code":429,"attempt":1}`)
		c.emit(`{"type":"system","subtype":"api_retry","error":"overloaded_error","status_code":503,"attempt":2}`)
		c.emit(resultFrame)
		if err := c.user("follow-up"); err != nil {
			return err
		}
	case "rate":
		c.emit(`{"type":"result","subtype":"error_during_execution","is_error":true,"errors":["rate_limit"]}`)
		return nil
	case "process-tree":
		return c.processTree()
	case "hang":
		c.emit(`{"type":"stuck"}`)
		time.Sleep(30 * time.Second)
	case "idle-hang", "idle-failed-hang":
		if scenario == "idle-failed-hang" {
			c.emit(`{"type":"result","subtype":"error_during_execution","is_error":true,"errors":["rate_limit"]}`)
		} else {
			c.emit(resultFrame)
		}
		time.Sleep(30 * time.Second)
	case "flood":
		for range 1000 {
			c.emit(`{"type":"spam"}`)
		}
		time.Sleep(30 * time.Second)
	}
	c.emit(resultFrame)
	var extra json.RawMessage
	if err := c.d.Decode(&extra); !errors.Is(err, io.EOF) {
		return fmt.Errorf("expected stdin EOF, got %s (%v)", extra, err)
	}
	return nil
}

func (c fakeCLI) resume(flags []string) error {
	for _, expected := range []string{"--resume missing-session", "--model sonnet", "--append-system-prompt=-custom prompt", "--permission-prompts none"} {
		if !strings.Contains(strings.Join(flags, " "), expected) {
			return fmt.Errorf("missing option %q", expected)
		}
	}
	cwd, err := os.Getwd()
	if err != nil {
		return err
	}
	expected, err := filepath.EvalSymlinks(os.Getenv("AGENTD_FAKE_DIR"))
	if err != nil || cwd != expected {
		return fmt.Errorf("wrong working directory %q; want %q", cwd, expected)
	}
	i := slices.Index(flags, "--mcp-config")
	if i < 0 || i == len(flags)-1 {
		return fmt.Errorf("missing MCP config")
	}
	path := flags[i+1]
	raw, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	var config struct {
		Servers map[string]claudeMCPServer `json:"mcpServers"`
	}
	if err := json.Unmarshal(raw, &config); err != nil ||
		config.Servers["remote"].Headers["Authorization"] != "Bearer sensitive-fixture" ||
		config.Servers["remote"].URL != "https://example.test/mcp" || config.Servers["local"].Command != "example" {
		return fmt.Errorf("wrong MCP config")
	}
	c.emit(fmt.Sprintf(`{"type":"options_checked","config":%q}`, path))
	c.emit(`{"type":"result","subtype":"error_during_execution","is_error":true,"errors":["No conversation found with session ID missing-session"]}`)
	fmt.Fprintln(os.Stderr, "No conversation found with session ID missing-session")
	os.Exit(1)
	return nil
}

func (c fakeCLI) stream() {
	for _, f := range []string{
		`{"type":"stream_event","event":{"type":"message_start","message":{"id":"msg-root"}}}`,
		`{"type":"stream_event","event":{"type":"content_block_delta","index":0,"delta":{"type":"thinking_delta","thinking":"think"}}}`,
		`{"type":"stream_event","event":{"type":"content_block_delta","index":1,"delta":{"type":"text_delta","text":"hello "}}}`,
		`{"type":"stream_event","event":{"type":"content_block_start","index":2,"content_block":{"type":"tool_use","name":"Agent","id":"tool-task","input":{}}}}`,
		`{"type":"stream_event","event":{"type":"content_block_delta","index":2,"delta":{"type":"input_json_delta","partial_json":"{\"prompt\":\"child\"}"}}}`,
		`{"type":"stream_event","event":{"type":"content_block_stop","index":2}}`,
		`{"type":"assistant","message":{"id":"msg-root","content":[{"type":"thinking","thinking":"think"},{"type":"text","text":"hello world"},{"type":"tool_use","name":"Agent","id":"tool-task","input":{"prompt":"child"}}]}}`,
		`{"type":"assistant","parent_tool_use_id":"tool-task","session_id":"different-child-handle","message":{"content":[{"type":"text","text":"child reply"}]}}`,
		`{"type":"user","message":{"content":[{"type":"tool_result","tool_use_id":"tool-task","is_error":true,"content":[{"type":"text","text":"done"}]}]}}`,
	} {
		c.emit(f)
	}
}

func (c fakeCLI) delivery() error {
	if err := c.user("steer"); err != nil {
		return err
	}
	c.emit(`{"type":"steer_received"}`)
	id, err := c.request("interrupt")
	if err != nil {
		return err
	}
	c.emit(fmt.Sprintf(`{"type":"control_response","response":{"subtype":"success","request_id":%q}}`, id))
	c.emit(resultFrame)
	for _, input := range []string{"replacement", "queued", "idle"} {
		if err := c.user(input); err != nil {
			return err
		}
		c.emit(fmt.Sprintf(`{"type":"%s_received"}`, input))
		if input != "idle" {
			c.emit(resultFrame)
		}
	}
	if _, err := c.request("interrupt"); err != nil {
		return err
	}
	c.emit(`{"type":"abort_received"}`)
	return nil
}

func (c fakeCLI) interact(scenario string, flags []string) error {
	mode, behavior := "host", "allow"
	if scenario == "unattended" {
		mode, behavior = "none", "deny"
	}
	if scenario == "close-pending" {
		behavior = "deny"
	}
	if !strings.Contains(strings.Join(flags, " "), "--permission-prompts "+mode) {
		return fmt.Errorf("wrong permission prompts setting")
	}
	c.emit(approvalFrame)
	out, err := c.response("approval-1", behavior)
	if err != nil {
		return err
	}
	if scenario == "close-pending" {
		return nil
	}
	if behavior == "allow" && string(out.UpdatedInput) != `{"file_path":"example.txt"}` {
		return fmt.Errorf("approval changed original input")
	}
	c.emit(questionFrame)
	out, err = c.response("question-1", behavior)
	if err != nil {
		return err
	}
	if behavior == "allow" && !strings.Contains(string(out.UpdatedInput), `"answers":{"Pick a format":"Full"}`) {
		return fmt.Errorf("no answer in updatedInput: %s", out.UpdatedInput)
	}
	c.emit(`{"type":"responses_checked"}`)
	return nil
}

func (c fakeCLI) user(expected string) error {
	var in struct {
		Type    string
		Message struct{ Role, Content string }
	}
	if err := c.d.Decode(&in); err != nil {
		return err
	}
	if in.Type != "user" || in.Message.Role != "user" || in.Message.Content != expected {
		return fmt.Errorf("wanted user input %q, got %+v", expected, in)
	}
	return nil
}

func (c fakeCLI) request(expected string) (string, error) {
	var in wireRequest
	err := c.d.Decode(&in)
	if err == nil && (in.Type != "control_request" || in.Request.Subtype != expected || in.RequestID == "") {
		err = fmt.Errorf("wanted control request %q, got %+v", expected, in)
	}
	return in.RequestID, err
}

func (c fakeCLI) response(id, behavior string) (*permissionResponse, error) {
	var in wireResponse
	if err := c.d.Decode(&in); err != nil {
		return nil, err
	}
	if in.Type != "control_response" || in.Response.Subtype != "success" || in.Response.RequestID != id ||
		in.Response.Payload == nil || in.Response.Payload.Behavior != behavior {
		return nil, fmt.Errorf("wanted response %s/%s, got %+v", id, behavior, in)
	}
	return in.Response.Payload, nil
}

func (fakeCLI) emit(frame string) { fmt.Fprintln(os.Stdout, frame) }

const anchorFixture = "a527b66c-385d-4023-97ad-18fdb063fdd4"

func TestClaudeForkAnchor(t *testing.T) {
	s := openFake(t, "fork-anchor", &pb.RunSpec{NativeSessionHandle: "source", ForkSession: true, ForkAnchor: anchorFixture, Prompt: "initial"}, nil, t.TempDir())
	if !s.EffectiveCapabilities().GetSupportsForkAnchor() {
		t.Fatal("not advertised")
	}
	waitControl(t, s, pb.ControlEventKind_CONTROL_EVENT_KIND_TURN_ENDED)
	for _, bad := range []*pb.RunSpec{{ForkAnchor: anchorFixture}, {ForkSession: true, NativeSessionHandle: "source", ForkAnchor: "--foo"}} {
		if sess, err := New("missing-claude").OpenSession(t.Context(), spi.OpenRequest{Spec: bad}); sess != nil || err == nil || !strings.Contains(err.Error(), "fork_anchor") {
			t.Fatalf("invalid anchor: %v", err)
		}
	}
}
func TestClaudeForkAnchorUsesOnlyLatestRootAssistant(t *testing.T) {
	s := &session{events: make(chan *pb.RecordEnvelope, 32)}
	for _, frame := range []string{
		`{"type":"assistant","uuid":"` + anchorFixture + `","message":{"content":[]}}`,
		`{"type":"assistant","uuid":"d883c42d-8ebe-4502-bdd0-fa23d449cba6","parent_tool_use_id":"top","message":{"content":[]}}`,
		`{"type":"result","parent_tool_use_id":"top","subtype":"success"}`,
		`{"type":"result","uuid":"e40cd566-14ac-4c19-a18f-a4d13c1d3a90","subtype":"success"}`,
		`{"type":"result","subtype":"success"}`,
	} {
		if err := s.handleFrame([]byte(frame), false); err != nil {
			t.Fatal(err)
		}
	}
	var got []string
	for len(s.events) > 0 {
		if e := (<-s.events).GetControlEvent(); e.GetKind() == pb.ControlEventKind_CONTROL_EVENT_KIND_TURN_ENDED {
			got = append(got, e.GetForkAnchor())
		}
	}
	if !slices.Equal(got, []string{"", anchorFixture, ""}) {
		t.Fatalf("anchors: %v", got)
	}
}
