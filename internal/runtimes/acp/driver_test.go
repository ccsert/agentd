package acp

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"slices"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"agentd.dev/agentd/internal/spi"
	agentdv1 "agentd.dev/agentd/sdk/go/agentd/v1"
	acpsdk "github.com/coder/acp-go-sdk"
)

func TestACPFakeAgent(t *testing.T) {
	scenario := os.Getenv(fakeAgentEnv)
	if scenario == "" {
		return
	}
	if strings.HasPrefix(scenario, "legacy-model-") {
		runLegacyModelAgent(scenario)
		os.Exit(0)
	}
	agent := &fakeAgent{scenario: scenario, ready: make(chan struct{})}
	agent.conn = acpsdk.NewAgentSideConnection(agent, os.Stdout, os.Stdin)
	close(agent.ready)
	<-agent.conn.Done()
	os.Exit(0)
}

type captureHost struct {
	secrets []string
}

func (h *captureHost) RegisterSecret(value string)             { h.secrets = append(h.secrets, value) }
func (h *captureHost) PublishEvent(context.Context, spi.Event) {}

func mcpRunSpec() *agentdv1.RunSpec {
	return &agentdv1.RunSpec{
		McpServers: []*agentdv1.McpServerSpec{
			{Name: "http-tools", Transport: "http", Endpoint: "https://example.invalid/mcp", BearerToken: "test-mcp-token"},
			{Name: "stdio-tools", Transport: "stdio", Command: "/tools/test-mcp", Args: []string{"--stdio"}, Env: map[string]string{"LOG_LEVEL": "warn"}},
		},
		RunCredentials: map[string]string{"tool": "test-run-credential"},
	}
}

func fakeDriver(t *testing.T, scenario string, steerDefault bool) *Driver {
	t.Helper()
	t.Setenv(fakeAgentEnv, scenario)
	return New(Spec{
		ID: "fake-acp", Executable: os.Args[0], Args: []string{"-test.run=^TestACPFakeAgent$"},
		SupportsSteer: steerDefault, Attribution: agentdv1.AttributionTier_ATTRIBUTION_TIER_NESTED,
	})
}

func openFake(t *testing.T, scenario string, steerDefault bool, spec *agentdv1.RunSpec, host spi.HostRuntime) (*acpSession, *recordReader) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
	defer cancel()
	session, err := fakeDriver(t, scenario, steerDefault).OpenSession(ctx, spi.OpenRequest{
		Spec: spec, Host: host, ResolvedWorkdir: t.TempDir(),
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
		defer cancel()
		session.Close(ctx, true)
		for range session.Events() {
		}
		session.(*acpSession).records.wg.Wait()
	})
	return session.(*acpSession), &recordReader{t: t, events: session.Events(), streamID: session.StreamID()}
}

type recordReader struct {
	t        *testing.T
	events   <-chan *agentdv1.RecordEnvelope
	streamID string
	seq      uint64
	log      []*agentdv1.RecordEnvelope
}

func (r *recordReader) next() (*agentdv1.RecordEnvelope, bool) {
	r.t.Helper()
	select {
	case record, ok := <-r.events:
		if ok {
			r.seq++
			if record.GetSeq() != r.seq || record.GetStreamId() != r.streamID || record.GetObservedAt() == nil {
				r.t.Fatalf("bad envelope sequence or identity at %d: %v", r.seq, record)
			}
			r.log = append(r.log, record)
		}
		return record, ok
	case <-time.After(8 * time.Second):
		r.t.Fatalf("timed out waiting for ACP record after sequence %d", r.seq)
		return nil, false
	}
}

func (r *recordReader) waitFor(match func(*agentdv1.RecordEnvelope) bool) *agentdv1.RecordEnvelope {
	r.t.Helper()
	for {
		record, ok := r.next()
		if !ok {
			r.t.Fatal("ACP event stream closed before expected record")
		}
		if match(record) {
			return record
		}
	}
}

func (r *recordReader) control(kind agentdv1.ControlEventKind) *agentdv1.ControlEvent {
	r.t.Helper()
	return r.waitFor(func(record *agentdv1.RecordEnvelope) bool { return record.GetControlEvent().GetKind() == kind }).GetControlEvent()
}

func (r *recordReader) text(text string) *agentdv1.RecordEnvelope {
	r.t.Helper()
	return r.waitFor(func(record *agentdv1.RecordEnvelope) bool {
		se := record.GetSemanticEvent()
		return se.GetKind() == agentdv1.SemanticEventKind_SEMANTIC_EVENT_KIND_ASSISTANT_TEXT_DELTA && se.GetText() == text
	})
}

func (r *recordReader) drain() {
	r.t.Helper()
	for {
		if _, ok := r.next(); !ok {
			return
		}
	}
}

const (
	opened      = agentdv1.ControlEventKind_CONTROL_EVENT_KIND_SESSION_OPENED
	capsUpdated = agentdv1.ControlEventKind_CONTROL_EVENT_KIND_CAPABILITIES_UPDATED
	turnStarted = agentdv1.ControlEventKind_CONTROL_EVENT_KIND_TURN_STARTED
	turnEnded   = agentdv1.ControlEventKind_CONTROL_EVENT_KIND_TURN_ENDED
	terminal    = agentdv1.ControlEventKind_CONTROL_EVENT_KIND_RUN_TERMINAL
	closed      = agentdv1.ControlEventKind_CONTROL_EVENT_KIND_SESSION_CLOSED
	now         = agentdv1.DeliveryMode_DELIVERY_MODE_NOW
	afterTurn   = agentdv1.DeliveryMode_DELIVERY_MODE_AFTER_TURN
	whenIdle    = agentdv1.DeliveryMode_DELIVERY_MODE_WHEN_IDLE
	interrupt   = agentdv1.DeliveryMode_DELIVERY_MODE_INTERRUPT
)

func send(t *testing.T, s *acpSession, ctx context.Context, id, text string, mode agentdv1.DeliveryMode, want agentdv1.DeliveryStatus) *agentdv1.CommandResult {
	t.Helper()
	reply, err := s.Deliver(ctx, "cmd-"+id, &agentdv1.ActorRef{ActorId: "sender"}, &agentdv1.DeliverInputCommand{
		InputId: id, Content: text, Mode: mode,
	})
	if err != nil {
		t.Fatal(err)
	}
	accepted := want >= agentdv1.DeliveryStatus_DELIVERY_STATUS_STARTED && want <= agentdv1.DeliveryStatus_DELIVERY_STATUS_INTERRUPTED_AND_STARTED
	if reply.GetDeliveryStatus() != want || reply.GetAccepted() != accepted || reply.GetCommandId() != "cmd-"+id ||
		reply.GetProcessedAt() == nil || (reply.GetFailure() == nil) != accepted {
		t.Fatalf("deliver %s: got %v, want %s", id, reply, want)
	}
	return reply
}

func release(t *testing.T, s *acpSession) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 4*time.Second)
	defer cancel()
	if _, err := s.conn.CallExtension(ctx, "_test/release", nil); err != nil {
		t.Fatal(err)
	}
}

func assertClose(t *testing.T, s *acpSession, records *recordReader) {
	t.Helper()
	if cleanup := s.Close(t.Context(), false); cleanup != agentdv1.CleanupState_CLEANUP_STATE_CONFIRMED {
		t.Fatalf("close cleanup = %v", cleanup)
	}
	if ev := records.control(terminal); ev.GetCleanupState() != agentdv1.CleanupState_CLEANUP_STATE_CONFIRMED {
		t.Fatalf("terminal = %v", ev)
	}
	if ev := records.control(closed); ev.GetCleanupState() != agentdv1.CleanupState_CLEANUP_STATE_CONFIRMED {
		t.Fatalf("session closed = %v", ev)
	}
	if _, ok := records.next(); ok {
		t.Fatal("record arrived after SESSION_CLOSED")
	}
	if cleanup := s.Close(t.Context(), true); cleanup != agentdv1.CleanupState_CLEANUP_STATE_CONFIRMED {
		t.Fatalf("second close cleanup = %v", cleanup)
	}
}

func TestACPSkipsOptionalHTTPMCPWhenUnavailable(t *testing.T) {
	spec := mcpRunSpec()
	spec.McpServers = spec.McpServers[:1]
	spec.McpServers[0].Optional = true
	session, records := openFake(t, "unsupported", false, spec, nil)
	records.control(opened)
	assertClose(t, session, records)

	spec.McpServers[0].Optional = false
	_, err := fakeDriver(t, "unsupported", false).OpenSession(t.Context(), spi.OpenRequest{Spec: spec})
	if err == nil || !strings.Contains(err.Error(), "did not advertise HTTP MCP servers") {
		t.Fatalf("required MCP server error: %v", err)
	}
}

func TestACPNewSessionMCPAndProjection(t *testing.T) {
	spec := mcpRunSpec()
	spec.Prompt, spec.InputId = "records", "initial"
	host := &captureHost{}
	s, records := openFake(t, "mcp-new", true, spec, host)
	if !slices.Contains(host.secrets, "test-mcp-token") || !slices.Contains(host.secrets, "test-run-credential") {
		t.Fatal("configured secrets were not registered")
	}
	caps := records.control(opened).GetCapabilities()
	if !caps.GetSupportsMcpHttp() || !caps.GetSupportsMcpStdio() || caps.GetSupportsSteer() || caps.GetSupportsResume() {
		t.Fatalf("incorrect negotiated capabilities: %v", caps)
	}
	records.control(capsUpdated)
	if ev := records.control(turnEnded); ev.GetInputId() != "initial" || ev.GetFailure() != nil {
		t.Fatalf("initial prompt failed: %v", ev)
	}
	var thought, taskStarted, taskCompleted, taskFailed, truncated, rootFrame bool
	links := map[string]string{}
	for _, record := range records.log {
		if f := record.GetNativeFrame(); f != nil {
			if f.GetFrameType() != "session/update" || f.GetDirection() != agentdv1.FrameDirection_FRAME_DIRECTION_INBOUND ||
				f.GetProtocolFamily() != agentdv1.ProtocolFamily_PROTOCOL_FAMILY_ACP {
				t.Fatalf("wrong native frame: %v", f)
			}
			if f.GetTruncated() {
				truncated = len(f.GetRawJson()) <= maxNativeFrameBytes && utf8.ValidString(f.GetRawJson())
			} else if !json.Valid([]byte(f.GetRawJson())) {
				t.Fatalf("malformed native frame: %q", f.GetRawJson())
			} else if strings.Contains(f.GetRawJson(), openCodeChildSessionKey) && record.GetNativeSessionId() == "child" {
				rootFrame = strings.Contains(f.GetRawJson(), `"sessionId":"root"`) && slices.Equal(record.GetAgentPath(), []string{"call-task"})
			}
		}
		se := record.GetSemanticEvent()
		switch se.GetKind() {
		case agentdv1.SemanticEventKind_SEMANTIC_EVENT_KIND_REASONING_DELTA:
			thought = se.GetText() == "reasoning"
		case agentdv1.SemanticEventKind_SEMANTIC_EVENT_KIND_TOOL_CALL_STARTED:
			taskStarted = se.GetToolCallId() == "call-task" && se.GetToolName() == "task" && strings.Contains(se.GetArgumentsJson(), "look up a symbol")
		case agentdv1.SemanticEventKind_SEMANTIC_EVENT_KIND_TOOL_CALL_COMPLETED:
			switch se.GetToolCallId() {
			case "call-task":
				taskCompleted = !se.GetIsError() && strings.Contains(se.GetResultJson(), `"sessionId":"child"`)
			case "child:call-failed":
				taskFailed = se.GetIsError() && strings.Contains(se.GetResultJson(), "bad command") && slices.Equal(record.GetAgentPath(), []string{"call-task"})
			}
		case agentdv1.SemanticEventKind_SEMANTIC_EVENT_KIND_SUBAGENT_LINKED:
			if _, seen := links[se.GetChildSessionId()]; seen {
				t.Fatalf("duplicate child link: %v", se)
			}
			links[se.GetChildSessionId()] = se.GetToolCallId()
		case agentdv1.SemanticEventKind_SEMANTIC_EVENT_KIND_ASSISTANT_TEXT_DELTA:
			var want []string
			switch se.GetText() {
			case "child output":
				want = []string{"call-task"}
			case "grandchild output":
				want = []string{"call-task", "call-child"}
			case "explicit path":
				want = []string{"explicit-call"}
			}
			if !slices.Equal(record.GetAgentPath(), want) {
				t.Fatalf("text %q: got path %v, want %v", se.GetText(), record.GetAgentPath(), want)
			}
		}
	}
	if !thought || !taskStarted || !taskCompleted || !taskFailed || !truncated || !rootFrame ||
		links["child"] != "call-task" || links["grandchild"] != "call-child" || len(links) != 3 {
		t.Fatalf("projections thought=%v start=%v complete=%v failed=%v trunc=%v native-child=%v links=%v",
			thought, taskStarted, taskCompleted, taskFailed, truncated, rootFrame, links)
	}
	assertClose(t, s, records)
}

func TestACPResumeAndLoad(t *testing.T) {
	for _, scenario := range []string{"mcp-resume", "mcp-load", "mcp-fallback"} {
		t.Run(scenario, func(t *testing.T) {
			spec := mcpRunSpec()
			spec.NativeSessionHandle = "retained"
			s, records := openFake(t, scenario, false, spec, nil)
			if !s.EffectiveCapabilities().GetSupportsResume() || s.NativeSessionHandle() != "retained" {
				t.Fatalf("wrong resumed session: handle=%s caps=%v", s.NativeSessionHandle(), s.EffectiveCapabilities())
			}
			if scenario == "mcp-resume" {
				records.text("resumed:retained")
			} else {
				for i := range 150 {
					records.text(fmt.Sprintf("replay:%d", i))
				}
			}
			records.control(opened)
			assertClose(t, s, records)
		})
	}
	t.Run("resume-rejection-is-authoritative", func(t *testing.T) {
		spec := mcpRunSpec()
		spec.NativeSessionHandle = "retained"
		_, err := fakeDriver(t, "mcp-resume-rejected", false).OpenSession(t.Context(), spi.OpenRequest{Spec: spec})
		if !rpcErrorCode(err, -32602) || strings.Contains(err.Error(), "test-mcp-token") {
			t.Fatalf("expected original resume error, got %v", err)
		}
	})
	t.Run("resume-not-advertised", func(t *testing.T) {
		_, err := fakeDriver(t, "unsupported", false).OpenSession(t.Context(), spi.OpenRequest{
			Spec: &agentdv1.RunSpec{NativeSessionHandle: "retained"},
		})
		if err == nil || !strings.Contains(err.Error(), "did not advertise session/resume or session/load") {
			t.Fatalf("expected unsupported resume, got %v", err)
		}
	})
}

func TestACPSteer(t *testing.T) {
	for _, scenario := range []string{"steer", "unsupported", "stale-steer", "steer-idle"} {
		t.Run(scenario, func(t *testing.T) {
			s, records := openFake(t, scenario, scenario == "unsupported", &agentdv1.RunSpec{}, nil)
			caps := records.control(opened).GetCapabilities()
			if caps.GetSupportsSteer() != (scenario != "unsupported") {
				t.Fatalf("wrong initial steering capability: %v", caps)
			}
			records.control(capsUpdated)
			if caps.GetSupportsSteer() {
				send(t, s, t.Context(), "idle", "ignore", now, agentdv1.DeliveryStatus_DELIVERY_STATUS_REJECTED_NO_ACTIVE_TURN)
			}
			send(t, s, t.Context(), "original", "hold", whenIdle, agentdv1.DeliveryStatus_DELIVERY_STATUS_STARTED)
			records.text("prompt:hold")
			switch scenario {
			case "steer":
				send(t, s, t.Context(), "inject", "correct course", now, agentdv1.DeliveryStatus_DELIVERY_STATUS_INJECTED)
				records.text("steered:correct course")
			case "steer-idle":
				send(t, s, t.Context(), "reject", "ignore", now, agentdv1.DeliveryStatus_DELIVERY_STATUS_REJECTED_NO_ACTIVE_TURN)
			default:
				reply := send(t, s, t.Context(), "reject", "ignore", now, agentdv1.DeliveryStatus_DELIVERY_STATUS_REJECTED_UNSUPPORTED)
				want := "handshake did not advertise steering"
				if scenario == "stale-steer" {
					want = "returned -32601"
					if records.control(capsUpdated).GetCapabilities().GetSupportsSteer() {
						t.Fatal("method-not-found did not downgrade steering")
					}
				}
				if !strings.Contains(reply.GetFailure().GetMessage(), want) {
					t.Fatalf("wrong steering rejection: %v", reply.GetFailure())
				}
			}
			release(t, s)
			if ev := records.control(turnEnded); ev.GetInputId() != "original" || ev.GetFailure() != nil {
				t.Fatalf("unexpected prompt completion: %v", ev)
			}
			assertClose(t, s, records)
			var started int
			for _, r := range records.log {
				if r.GetControlEvent().GetKind() == turnStarted {
					started++
				}
			}
			if started != 1 {
				t.Fatalf("steering created %d turns, want exactly 1", started)
			}
		})
	}
}

func TestACPBufferedReplayDrainsAfterClose(t *testing.T) {
	spec := mcpRunSpec()
	spec.NativeSessionHandle = "retained"
	s, records := openFake(t, "mcp-load", false, spec, nil)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	if cleanup := s.Close(ctx, false); cleanup != agentdv1.CleanupState_CLEANUP_STATE_CONFIRMED {
		t.Fatalf("close while replay was buffered: %s", cleanup)
	}
	for i := range 150 {
		records.text(fmt.Sprintf("replay:%d", i))
	}
	records.control(terminal)
	records.control(closed)
	records.drain()
}

func TestACPQueueWithdrawAndInterrupt(t *testing.T) {
	s, records := openFake(t, "queue", false, &agentdv1.RunSpec{}, nil)
	ctx := t.Context()
	send(t, s, ctx, "original", "hold", whenIdle, agentdv1.DeliveryStatus_DELIVERY_STATUS_STARTED)
	send(t, s, ctx, "busy", "ignore", whenIdle, agentdv1.DeliveryStatus_DELIVERY_STATUS_REJECTED_BUSY)
	send(t, s, ctx, "first", "first", afterTurn, agentdv1.DeliveryStatus_DELIVERY_STATUS_QUEUED_LOCAL_WAL)
	send(t, s, ctx, "drop", "discard", afterTurn, agentdv1.DeliveryStatus_DELIVERY_STATUS_QUEUED_LOCAL_WAL)
	send(t, s, ctx, "second", "second", afterTurn, agentdv1.DeliveryStatus_DELIVERY_STATUS_QUEUED_LOCAL_WAL)
	if err := s.Withdraw(ctx, "drop"); err != nil {
		t.Fatal(err)
	}
	for _, id := range []string{"drop", "original", "unknown"} {
		if err := s.Withdraw(ctx, id); err == nil {
			t.Fatalf("withdraw unexpectedly accepted %q", id)
		}
	}

	// Interrupt immediately after delivery and while queued work exists.
	send(t, s, ctx, "replacement", "replacement", interrupt, agentdv1.DeliveryStatus_DELIVERY_STATUS_INTERRUPTED_AND_STARTED)
	if ev := records.control(turnEnded); ev.GetInputId() != "original" || ev.GetFailure().GetCode() != agentdv1.FailureCode_FAILURE_CODE_CANCELLED {
		t.Fatalf("original turn did not cancel before replacement: %v", ev)
	}
	for _, id := range []string{"replacement", "first", "second"} {
		if ev := records.control(turnStarted); ev.GetInputId() != id || ev.GetSender().GetActorId() != "sender" {
			t.Fatalf("next turn = %v, want %s", ev, id)
		}
		records.text("prompt:" + id)
		if ev := records.control(turnEnded); ev.GetInputId() != id || ev.GetFailure() != nil {
			t.Fatalf("unexpected turn completion: %v", ev)
		}
	}
	assertClose(t, s, records)
}

func TestACPInterruptTimeout(t *testing.T) {
	s, records := openFake(t, "queue", false, &agentdv1.RunSpec{}, nil)
	send(t, s, t.Context(), "uncancellable", "ignore-cancel", whenIdle, agentdv1.DeliveryStatus_DELIVERY_STATUS_STARTED)
	records.text("prompt:ignore-cancel")
	ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
	defer cancel()
	send(t, s, ctx, "never-started", "ignore", interrupt, agentdv1.DeliveryStatus_DELIVERY_STATUS_ABORT_PENDING)
	send(t, s, t.Context(), "busy", "ignore", whenIdle, agentdv1.DeliveryStatus_DELIVERY_STATUS_REJECTED_BUSY)
	release(t, s)
	if ev := records.control(turnEnded); ev.GetInputId() != "uncancellable" || ev.GetFailure() != nil {
		t.Fatalf("unexpected turn completion: %v", ev)
	}
	assertClose(t, s, records)
}

func TestACPInteractions(t *testing.T) {
	const requested = agentdv1.ControlEventKind_CONTROL_EVENT_KIND_INTERACTION_REQUESTED
	const resolved = agentdv1.ControlEventKind_CONTROL_EVENT_KIND_INTERACTION_RESOLVED
	const warning = agentdv1.ControlEventKind_CONTROL_EVENT_KIND_WARNING
	t.Run("host-permission-and-elicitation", func(t *testing.T) {
		s, records := openFake(t, "host", false, &agentdv1.RunSpec{UserQuestionsMode: "host", Prompt: "interaction"}, nil)
		if !s.EffectiveCapabilities().GetSupportsUserQuestions() {
			t.Fatal("missing host questions capability")
		}
		approval := records.control(requested).GetInteraction()
		if approval.GetKind() != "approval" || approval.GetPrompt() != "Run the test tool?" || !slices.Equal(approval.GetOptions(), []string{"allow-once", "deny"}) {
			t.Fatalf("bad approval request: %v", approval)
		}
		bad := &agentdv1.AnswerInteractionCommand{RequestId: approval.GetRequestId(), Approved: true, SelectedOptions: []string{"missing-option"}}
		if err := s.AnswerInteraction(t.Context(), bad); err == nil {
			t.Fatal("unknown permission option was accepted")
		}
		approve := &agentdv1.AnswerInteractionCommand{RequestId: approval.GetRequestId(), Approved: true}
		if err := s.AnswerInteraction(t.Context(), approve); err != nil {
			t.Fatal(err)
		}
		if ev := records.control(resolved); ev.GetInteraction().GetRequestId() != approval.GetRequestId() || ev.GetMessage() != "answered" {
			t.Fatalf("wrong approval resolution: %v", ev)
		}
		if err := s.AnswerInteraction(t.Context(), approve); err == nil {
			t.Fatal("duplicate permission answer was accepted")
		}

		question := records.control(requested).GetInteraction()
		if question.GetKind() != "question" || question.GetPrompt() != "Which package manager?" || !slices.Equal(question.GetOptions(), []string{"bun", "npm"}) {
			t.Fatalf("bad elicitation request: %v", question)
		}
		if err := s.AnswerInteraction(t.Context(), &agentdv1.AnswerInteractionCommand{
			RequestId: question.GetRequestId(), SelectedOptions: []string{"bun"},
		}); err != nil {
			t.Fatal(err)
		}
		if ev := records.control(resolved); ev.GetInteraction().GetRequestId() != question.GetRequestId() || ev.GetMessage() != "answered" {
			t.Fatalf("wrong elicitation resolution: %v", ev)
		}
		if ev := records.control(turnEnded); ev.GetFailure() != nil {
			t.Fatalf("peer rejected interaction result: %v", ev)
		}
		assertClose(t, s, records)
	})
	t.Run("unattended-fails-closed", func(t *testing.T) {
		s, records := openFake(t, "unattended", false, &agentdv1.RunSpec{Prompt: "interaction"}, nil)
		if s.EffectiveCapabilities().GetSupportsUserQuestions() {
			t.Fatal("unattended session advertised host questions")
		}
		for _, kind := range []string{"approval", "question"} {
			if ev := records.control(warning); !strings.Contains(ev.GetMessage(), kind) {
				t.Fatalf("wrong warning: %v", ev)
			}
		}
		if ev := records.control(turnEnded); ev.GetFailure() != nil {
			t.Fatalf("peer rejected unattended response: %v", ev)
		}
		assertClose(t, s, records)
	})
	t.Run("close-resolves-outstanding-interaction", func(t *testing.T) {
		s, records := openFake(t, "host", false, &agentdv1.RunSpec{UserQuestionsMode: "host", Prompt: "interaction"}, nil)
		request := records.control(requested).GetInteraction()
		if cleanup := s.Close(t.Context(), false); cleanup != agentdv1.CleanupState_CLEANUP_STATE_CONFIRMED {
			t.Fatalf("cleanup = %v", cleanup)
		}
		if ev := records.control(resolved); ev.GetInteraction().GetRequestId() != request.GetRequestId() || ev.GetMessage() != "cancelled" {
			t.Fatalf("pending request did not cancel: %v", ev)
		}
		if ev := records.control(terminal); ev.GetRunState() != agentdv1.RunState_RUN_STATE_CANCELLED {
			t.Fatalf("closing active turn gave wrong terminal state: %v", ev)
		}
		records.drain()
	})
}

func TestACPUnexpectedExit(t *testing.T) {
	s, records := openFake(t, "crash", false, &agentdv1.RunSpec{Prompt: "crash", InputId: "crash"}, nil)
	records.text("last frame before crash")
	ev := records.control(terminal)
	if ev.GetRunState() != agentdv1.RunState_RUN_STATE_FAILED || ev.GetFailure().GetCode() != agentdv1.FailureCode_FAILURE_CODE_PROCESS_CRASHED ||
		!strings.Contains(ev.GetFailure().GetMessage(), "27") {
		t.Fatalf("wrong terminal status: %v", ev)
	}
	records.control(closed)
	if _, ok := records.next(); ok {
		t.Fatal("record arrived after crash terminal and SESSION_CLOSED")
	}
	if state := s.Close(t.Context(), false); state != ev.GetCleanupState() {
		t.Fatalf("cleanup after crash = %s, terminal state = %s", state, ev.GetCleanupState())
	}
}

func TestACPInterruptTurnRetainsQueuedPrompt(t *testing.T) {
	s, records := openFake(t, "queue", false, &agentdv1.RunSpec{}, nil)
	ctx := t.Context()
	send(t, s, ctx, "one", "hold", whenIdle, agentdv1.DeliveryStatus_DELIVERY_STATUS_STARTED)
	start := records.waitFor(func(r *agentdv1.RecordEnvelope) bool { return r.GetControlEvent().GetKind() == turnStarted })
	records.text("prompt:hold")
	send(t, s, ctx, "two", "next", afterTurn, agentdv1.DeliveryStatus_DELIVERY_STATUS_QUEUED_LOCAL_WAL)
	var target spi.TurnInterruptSession = s
	if err := target.InterruptTurn(ctx, "unrelated"); err != nil {
		t.Fatal(err)
	}
	if err := target.InterruptTurn(ctx, start.TurnId); err != nil {
		t.Fatal(err)
	}
	end := records.waitFor(func(r *agentdv1.RecordEnvelope) bool { return r.GetControlEvent().GetKind() == turnEnded })
	if start.TurnId == "" || end.TurnId != start.TurnId || end.GetControlEvent().RunState != agentdv1.RunState_RUN_STATE_CANCELLED {
		t.Fatalf("wrong turn interrupted: %v -> %v", start, end)
	}
	if next := records.control(turnStarted); next.InputId != "two" {
		t.Fatalf("lost queued prompt: %v", next)
	}
	records.text("prompt:next")
	records.control(turnEnded)
	assertClose(t, s, records)
}
