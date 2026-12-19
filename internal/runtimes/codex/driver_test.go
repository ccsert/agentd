package codex

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"agentd.dev/agentd/internal/spi"
	v1 "agentd.dev/agentd/sdk/go/agentd/v1"
)

func fakeDriver(t *testing.T, scenario string) *Driver {
	t.Helper()
	t.Setenv("AGENTD_CODEX_FAKE_APP_SERVER", scenario)
	t.Setenv("GORACE", "atexit_sleep_ms=0")
	driver := New(os.Args[0])
	driver.prefixArgs = []string{"-test.run=^TestCodexFakeAppServer$", "--"}
	return driver
}

type testHost struct {
	mu      sync.Mutex
	secrets []string
}

func (h *testHost) PublishEvent(context.Context, spi.Event) {}
func (h *testHost) RegisterSecret(value string) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.secrets = append(h.secrets, value)
}
func (h *testHost) registered(value string) bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	return slices.Contains(h.secrets, value)
}

func openFake(t *testing.T, driver *Driver, spec *v1.RunSpec, host spi.HostRuntime) spi.RuntimeSession {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	s, err := driver.OpenSession(ctx, spi.OpenRequest{Spec: spec, ResolvedWorkdir: t.TempDir(), Host: host})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { closeSession(t, s) })
	return s
}

func closeSession(t *testing.T, session spi.RuntimeSession) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if cleanup := session.Close(ctx, false); cleanup != v1.CleanupState_CLEANUP_STATE_CONFIRMED {
		t.Errorf("cleanup = %s", cleanup)
	}
}

type eventReader struct {
	t       *testing.T
	ch      <-chan *v1.RecordEnvelope
	records []*v1.RecordEnvelope
}

func (r *eventReader) find(predicate func(*v1.RecordEnvelope) bool) *v1.RecordEnvelope {
	r.t.Helper()
	for _, record := range r.records {
		if predicate(record) {
			return record
		}
	}
	timeout := time.NewTimer(5 * time.Second)
	defer timeout.Stop()
	for {
		select {
		case record, ok := <-r.ch:
			if !ok {
				r.t.Fatal("events closed before the expected record")
			}
			r.records = append(r.records, record)
			if predicate(record) {
				return record
			}
		case <-timeout.C:
			r.t.Fatal("timed out waiting for record")
		}
	}
}

func (r *eventReader) control(kind v1.ControlEventKind, turn string) *v1.RecordEnvelope {
	r.t.Helper()
	return r.find(func(record *v1.RecordEnvelope) bool {
		return record.GetControlEvent().GetKind() == kind && (turn == "" || record.GetTurnId() == turn)
	})
}

func (r *eventReader) semantic(kind v1.SemanticEventKind, text string) *v1.RecordEnvelope {
	r.t.Helper()
	return r.find(func(record *v1.RecordEnvelope) bool {
		event := record.GetSemanticEvent()
		return event.GetKind() == kind && (text == "" || event.GetText() == text)
	})
}

func (r *eventReader) drain() {
	r.t.Helper()
	timeout := time.NewTimer(5 * time.Second)
	defer timeout.Stop()
	for {
		select {
		case frame, ok := <-r.ch:
			if !ok {
				return
			}
			r.records = append(r.records, frame)
		case <-timeout.C:
			r.t.Fatal("events did not close")
		}
	}
}

func TestCodexStreamingAndClose(t *testing.T) {
	host := &testHost{}
	s := openFake(t, fakeDriver(t, "stream"), &v1.RunSpec{
		RunId: "run", SessionId: "session", InputId: "input", Model: "fake-model",
		ReasoningEffort: "high", ServiceTier: "priority", Prompt: "initial", SystemInstructions: "test instructions",
		RunCredentials: map[string]string{"MODEL_CREDENTIAL": "test-run-key"},
		McpServers: []*v1.McpServerSpec{
			{Name: "remote", Transport: "http", Endpoint: "http://127.0.0.1:4321/mcp", BearerToken: "test-bearer", AllowedTools: []string{"read"}},
			{Name: "local", Transport: "stdio", Command: "mcp-example", Args: []string{"argument with spaces"}, Env: map[string]string{"SERVICE_SECRET": "test-mcp-env"}},
		},
	}, host)
	r := &eventReader{t: t, ch: s.Events()}
	opened := r.control(v1.ControlEventKind_CONTROL_EVENT_KIND_SESSION_OPENED, "")
	if opened.GetNativeSessionId() != "root" || s.NativeSessionHandle() != "root" ||
		opened.GetControlEvent().GetCapabilities().GetAttributionTier() != v1.AttributionTier_ATTRIBUTION_TIER_NESTED ||
		opened.GetControlEvent().GetCapabilities().GetDurableNativeQueue() {
		t.Fatalf("unexpected opened record: %v", opened)
	}
	for _, secret := range []string{"test-run-key", "test-bearer", "test-mcp-env"} {
		if !host.registered(secret) {
			t.Errorf("secret was not registered: %q", secret)
		}
	}
	r.control(v1.ControlEventKind_CONTROL_EVENT_KIND_TURN_STARTED, "turn-1")
	r.semantic(v1.SemanticEventKind_SEMANTIC_EVENT_KIND_ASSISTANT_TEXT_DELTA, "hello")
	r.semantic(v1.SemanticEventKind_SEMANTIC_EVENT_KIND_REASONING_DELTA, "thinking")
	r.semantic(v1.SemanticEventKind_SEMANTIC_EVENT_KIND_TOOL_CALL_STARTED, "")
	r.semantic(v1.SemanticEventKind_SEMANTIC_EVENT_KIND_TOOL_CALL_DELTA, "clean")
	if record := r.semantic(v1.SemanticEventKind_SEMANTIC_EVENT_KIND_TOOL_CALL_COMPLETED, "clean"); record.GetSpanId() != "command" {
		t.Fatalf("tool span ID: %v", record)
	}
	usage := r.control(v1.ControlEventKind_CONTROL_EVENT_KIND_USAGE_REPORTED, "turn-1").GetControlEvent().GetUsage()
	if usage.GetInputTokens() != 9 || usage.GetOutputTokens() != 4 || usage.GetCacheReadTokens() != 2 || usage.GetCacheWriteTokens() != 1 {
		t.Fatalf("unexpected usage: %v", usage)
	}
	r.control(v1.ControlEventKind_CONTROL_EVENT_KIND_TURN_ENDED, "turn-1")
	native := r.find(func(record *v1.RecordEnvelope) bool {
		return record.GetNativeFrame().GetFrameType() == "item/agentMessage/delta"
	}).GetNativeFrame()
	if native.GetProtocolFamily() != v1.ProtocolFamily_PROTOCOL_FAMILY_CODEX ||
		native.GetDirection() != v1.FrameDirection_FRAME_DIRECTION_INBOUND ||
		native.GetTruncated() || !json.Valid([]byte(native.GetRawJson())) || !strings.Contains(native.GetRawJson(), `"delta":"hello"`) {
		t.Fatalf("unexpected native frame: %v", native)
	}
	deliver(t, s, v1.DeliveryMode_DELIVERY_MODE_NOW, "idle", v1.DeliveryStatus_DELIVERY_STATUS_REJECTED_NO_ACTIVE_TURN)
	closeSession(t, s)
	r.drain()
	var terminals int
	for i, record := range r.records {
		if record.GetSeq() != uint64(i+1) || record.GetStreamId() != s.StreamID() ||
			record.GetRunId() != "run" || record.GetSessionId() != "session" || record.GetObservedAt() == nil {
			t.Errorf("record order and identifiers: %v", record)
		}
		if control := record.GetControlEvent(); control.GetKind() == v1.ControlEventKind_CONTROL_EVENT_KIND_RUN_TERMINAL {
			terminals++
			if control.GetRunState() != v1.RunState_RUN_STATE_SUCCEEDED || control.GetCleanupState() != v1.CleanupState_CLEANUP_STATE_CONFIRMED {
				t.Errorf("unexpected terminal: %v", control)
			}
		}
	}
	if terminals != 1 || r.records[len(r.records)-1].GetControlEvent().GetKind() != v1.ControlEventKind_CONTROL_EVENT_KIND_SESSION_CLOSED {
		t.Fatal("expected exactly one terminal and a final session-close record")
	}
}

func TestCodexResumeAndRefusals(t *testing.T) {
	t.Run("resume", func(t *testing.T) {
		s := openFake(t, fakeDriver(t, "resume"), &v1.RunSpec{NativeSessionHandle: "previous"}, nil)
		if s.NativeSessionHandle() != "previous" {
			t.Fatalf("resume handle=%q", s.NativeSessionHandle())
		}
	})
	t.Run("resume-rejected", func(t *testing.T) {
		driver := fakeDriver(t, "resume-rejected")
		s, err := driver.OpenSession(t.Context(), spi.OpenRequest{Spec: &v1.RunSpec{NativeSessionHandle: "previous"}})
		if s != nil || err == nil || !strings.Contains(err.Error(), "FAILURE_CODE_RESUME_REJECTED") || !strings.Contains(err.Error(), "thread could not be resumed") {
			t.Fatalf("resume rejection: %v, %v", s, err)
		}
	})
	t.Run("unsupported-before-spawn", func(t *testing.T) {
		s, err := New("agentd-codex-test-binary-does-not-exist").OpenSession(t.Context(), spi.OpenRequest{
			Spec: &v1.RunSpec{UserConfigurationMode: "exclude"},
		})
		if s != nil || err == nil || !strings.Contains(err.Error(), "disables all user configuration sources while preserving the same session storage view") {
			t.Fatalf("unsupported configuration: %v, %v", s, err)
		}
	})
}

func deliver(t *testing.T, s spi.RuntimeSession, mode v1.DeliveryMode, id string, wanted v1.DeliveryStatus) {
	t.Helper()
	result, err := s.Deliver(t.Context(), "command-"+id, &v1.ActorRef{ActorId: "sender"},
		&v1.DeliverInputCommand{InputId: id, Content: id, Mode: mode})
	if err != nil || result.GetDeliveryStatus() != wanted || result.GetCommandId() != "command-"+id ||
		result.GetAccepted() != accepted(wanted) {
		t.Fatalf("deliver %s/%s: got %v (%v), want %s", id, mode, result, err, wanted)
	}
	if wanted == v1.DeliveryStatus_DELIVERY_STATUS_REJECTED_NO_ACTIVE_TURN {
		if f := result.GetFailure(); f.GetCode() != v1.FailureCode_FAILURE_CODE_UNSUPPORTED_OPTION ||
			f.GetMessage() != "No active turn to steer. Send a new turn or queue the input." {
			t.Fatalf("unhelpful steering rejection: %v", f)
		}
	}
}

func TestCodexDeliveryModes(t *testing.T) {
	s := openFake(t, fakeDriver(t, "delivery"), &v1.RunSpec{Prompt: "initial"}, nil)
	r := &eventReader{t: t, ch: s.Events()}
	deliver(t, s, v1.DeliveryMode_DELIVERY_MODE_NOW, "steer", v1.DeliveryStatus_DELIVERY_STATUS_INJECTED)
	deliver(t, s, v1.DeliveryMode_DELIVERY_MODE_NOW, "stale", v1.DeliveryStatus_DELIVERY_STATUS_REJECTED_NO_ACTIVE_TURN)
	ack := r.find(func(record *v1.RecordEnvelope) bool {
		event := record.GetControlEvent()
		return event.GetKind() == v1.ControlEventKind_CONTROL_EVENT_KIND_DELIVERY_ACK && event.GetInputId() == "stale"
	}).GetControlEvent()
	if ack.GetDeliveryStatus() != v1.DeliveryStatus_DELIVERY_STATUS_REJECTED_NO_ACTIVE_TURN ||
		ack.GetFailure().GetCode() != v1.FailureCode_FAILURE_CODE_UNSUPPORTED_OPTION {
		t.Fatalf("unexpected stale-turn acknowledgement: %v", ack)
	}
	deliver(t, s, v1.DeliveryMode_DELIVERY_MODE_WHEN_IDLE, "busy", v1.DeliveryStatus_DELIVERY_STATUS_REJECTED_BUSY)
	deliver(t, s, v1.DeliveryMode_DELIVERY_MODE_AFTER_TURN, "next", v1.DeliveryStatus_DELIVERY_STATUS_QUEUED_LOCAL_WAL)
	deliver(t, s, v1.DeliveryMode_DELIVERY_MODE_UNSPECIFIED, "withdraw-me", v1.DeliveryStatus_DELIVERY_STATUS_QUEUED_LOCAL_WAL)
	if err := s.Withdraw(t.Context(), "withdraw-me"); err != nil {
		t.Fatal(err)
	}
	if err := s.Withdraw(t.Context(), "withdraw-me"); err == nil {
		t.Fatal("withdrawn input remained queued")
	}
	deliver(t, s, v1.DeliveryMode_DELIVERY_MODE_NOW, "finish", v1.DeliveryStatus_DELIVERY_STATUS_INJECTED)
	for _, status := range []v1.DeliveryStatus{v1.DeliveryStatus_DELIVERY_STATUS_QUEUED_LOCAL_WAL, v1.DeliveryStatus_DELIVERY_STATUS_STARTED} {
		r.find(func(record *v1.RecordEnvelope) bool {
			e := record.GetControlEvent()
			return e.GetKind() == v1.ControlEventKind_CONTROL_EVENT_KIND_DELIVERY_ACK && e.GetInputId() == "next" &&
				e.GetDeliveryStatus() == status && e.GetSender().GetActorId() == "sender"
		})
	}
	queued := r.semantic(v1.SemanticEventKind_SEMANTIC_EVENT_KIND_USER_INPUT, "next")
	if queued.GetTurnId() != "turn-2" || queued.GetSemanticEvent().GetAttributes()["input_id"] != "next" {
		t.Fatal("queue input was not delivered to the next turn")
	}
	deliver(t, s, v1.DeliveryMode_DELIVERY_MODE_INTERRUPT, "replacement", v1.DeliveryStatus_DELIVERY_STATUS_INTERRUPTED_AND_STARTED)
	ended := r.control(v1.ControlEventKind_CONTROL_EVENT_KIND_TURN_ENDED, "turn-2")
	started := r.control(v1.ControlEventKind_CONTROL_EVENT_KIND_TURN_STARTED, "turn-3")
	if ended.GetSeq() >= started.GetSeq() || ended.GetControlEvent().GetRunState() != v1.RunState_RUN_STATE_CANCELLED {
		t.Fatalf("interrupt ordering: %v -> %v", ended, started)
	}
	deliver(t, s, v1.DeliveryMode_DELIVERY_MODE_AFTER_TURN, "cancel-queue", v1.DeliveryStatus_DELIVERY_STATUS_QUEUED_LOCAL_WAL)
	if err := s.Abort(t.Context(), "stop"); err != nil {
		t.Fatal(err)
	}
	r.control(v1.ControlEventKind_CONTROL_EVENT_KIND_TURN_ENDED, "turn-3")
	if err := s.Withdraw(t.Context(), "cancel-queue"); err == nil {
		t.Fatal("abort retained queued input")
	}
	deliver(t, s, v1.DeliveryMode_DELIVERY_MODE_WHEN_IDLE, "new-turn", v1.DeliveryStatus_DELIVERY_STATUS_STARTED)
}

func TestCodexAbortReportsDroppedQueue(t *testing.T) {
	for _, scenario := range []string{"delivery", "interrupt-rejected"} {
		t.Run(scenario, func(t *testing.T) {
			s := openFake(t, fakeDriver(t, scenario), &v1.RunSpec{Prompt: "initial"}, nil)
			reporter, ok := s.(spi.QueueReportingSession)
			if !ok {
				t.Fatal("Codex does not report queued inputs dropped by abort")
			}
			for _, id := range []string{"next", "drop", "last"} {
				deliver(t, s, v1.DeliveryMode_DELIVERY_MODE_AFTER_TURN, id, v1.DeliveryStatus_DELIVERY_STATUS_QUEUED_LOCAL_WAL)
			}
			cancelled, cancel := context.WithCancel(t.Context())
			cancel()
			if n, err := reporter.AbortWithQueueReport(cancelled, "expired"); n != 0 || err != context.Canceled {
				t.Fatalf("cancelled request dropped %d: %v", n, err)
			}
			if err := s.Withdraw(t.Context(), "drop"); err != nil {
				t.Fatal(err)
			}
			n, err := reporter.AbortWithQueueReport(t.Context(), "interrupt")
			if n != 2 || (err != nil) != (scenario == "interrupt-rejected") {
				t.Fatalf("abort dropped %d: %v", n, err)
			}
			if s.Withdraw(t.Context(), "next") == nil || s.Withdraw(t.Context(), "last") == nil {
				t.Fatal("aborted inputs still queued")
			}
		})
	}
}

func TestCodexInterruptRequiresCompletion(t *testing.T) {
	s := openFake(t, fakeDriver(t, "interrupt-timeout"), &v1.RunSpec{Prompt: "initial"}, nil)
	ctx, cancel := context.WithTimeout(t.Context(), 250*time.Millisecond)
	defer cancel()
	result, err := s.Deliver(ctx, "interrupt", nil, &v1.DeliverInputCommand{
		InputId: "replacement", Content: "replace", Mode: v1.DeliveryMode_DELIVERY_MODE_INTERRUPT,
	})
	if err != nil || result.GetDeliveryStatus() != v1.DeliveryStatus_DELIVERY_STATUS_ABORT_PENDING ||
		result.GetFailure().GetCode() != v1.FailureCode_FAILURE_CODE_TIMEOUT {
		t.Fatalf("interrupt timeout: %v, %v", result, err)
	}
	deliver(t, s, v1.DeliveryMode_DELIVERY_MODE_WHEN_IDLE, "busy", v1.DeliveryStatus_DELIVERY_STATUS_REJECTED_BUSY)
}

func TestCodexNestedAttribution(t *testing.T) {
	s := openFake(t, fakeDriver(t, "nested"), &v1.RunSpec{Prompt: "initial"}, nil)
	r := &eventReader{t: t, ch: s.Events()}
	for _, child := range []string{"child", "grandchild"} {
		r.find(func(record *v1.RecordEnvelope) bool {
			event := record.GetSemanticEvent()
			return event.GetKind() == v1.SemanticEventKind_SEMANTIC_EVENT_KIND_SUBAGENT_LINKED &&
				event.GetChildSessionId() == child && record.GetNativeSessionId() == child
		})
	}
	record := r.semantic(v1.SemanticEventKind_SEMANTIC_EVENT_KIND_ASSISTANT_TEXT_DELTA, "nested text")
	if !slices.Equal(record.GetAgentPath(), []string{"child", "spawn-tool"}) || record.GetTurnId() != "grandchild-turn" {
		t.Fatalf("nested attribution: %v", record)
	}
	if end := r.control(v1.ControlEventKind_CONTROL_EVENT_KIND_TURN_ENDED, "child-turn"); end.GetControlEvent().GetForkAnchor() != "" {
		t.Fatal("child turn offered a root fork anchor")
	}
	deliver(t, s, v1.DeliveryMode_DELIVERY_MODE_NOW, "root-steer", v1.DeliveryStatus_DELIVERY_STATUS_INJECTED)
}

func TestCodexInteractions(t *testing.T) {
	for _, mode := range []string{"host", "unattended"} {
		t.Run(mode, func(t *testing.T) {
			host := &testHost{}
			s := openFake(t, fakeDriver(t, mode), &v1.RunSpec{Prompt: "initial", UserQuestionsMode: mode}, host)
			r := &eventReader{t: t, ch: s.Events()}
			if s.EffectiveCapabilities().GetSupportsUserQuestions() != (mode == "host") {
				t.Fatal("incorrect effective question capability")
			}
			for i, id := range []string{"approval-1", "71:1", "71:2"} {
				if mode == "host" {
					req := r.find(func(record *v1.RecordEnvelope) bool {
						e := record.GetControlEvent()
						return e.GetKind() == v1.ControlEventKind_CONTROL_EVENT_KIND_INTERACTION_REQUESTED &&
							e.GetRunState() == v1.RunState_RUN_STATE_WAITING_INTERACTION && e.GetInteraction().GetRequestId() == id
					}).GetControlEvent().GetInteraction()
					if want := []string{"approval", "question", "secret"}[i]; req.GetKind() != want {
						t.Fatalf("%s: got %q, want %q", id, req.GetKind(), want)
					}
					answer := &v1.AnswerInteractionCommand{RequestId: id}
					switch i {
					case 0:
						answer.Approved = true
					case 1:
						answer.SelectedOptions = []string{"one"}
					case 2:
						answer.AnswerText = "test-answer-secret"
					}
					if err := s.AnswerInteraction(t.Context(), answer); err != nil {
						t.Fatal(err)
					}
				}
			}
			r.control(v1.ControlEventKind_CONTROL_EVENT_KIND_TURN_ENDED, "turn-1")
			for _, id := range []string{"approval-1", "71:1", "71:2"} {
				rec := r.find(func(record *v1.RecordEnvelope) bool {
					e := record.GetControlEvent()
					return e.GetKind() == v1.ControlEventKind_CONTROL_EVENT_KIND_INTERACTION_RESOLVED && e.GetInteraction().GetRequestId() == id
				})
				if id == "71:2" && rec.GetControlEvent().GetInteraction().GetKind() != "secret" {
					t.Fatal("secret resolution lost its kind")
				}
				if strings.Contains(rec.String(), "test-answer-secret") {
					t.Fatal("resolution exposed a secret answer")
				}
			}
			if mode == "unattended" {
				for _, rec := range r.records {
					if rec.GetControlEvent().GetKind() == v1.ControlEventKind_CONTROL_EVENT_KIND_INTERACTION_REQUESTED {
						t.Fatalf("unattended interaction hung waiting for an answer: %v", rec)
					}
				}
			}
			if mode == "host" && !host.registered("test-answer-secret") {
				t.Fatal("secret answer was not registered")
			}
			if err := s.AnswerInteraction(t.Context(), &v1.AnswerInteractionCommand{RequestId: "approval-1"}); err == nil {
				t.Fatal("resolved request accepted a duplicate answer")
			}
		})
	}
}

func TestCodexOversizedFrame(t *testing.T) {
	s := openFake(t, fakeDriver(t, "oversized"), &v1.RunSpec{Prompt: "initial"}, nil)
	r := &eventReader{t: t, ch: s.Events()}
	for _, method := range []string{"item/reasoning/textDelta", "item/agentMessage/delta"} {
		record := r.find(func(record *v1.RecordEnvelope) bool {
			return record.GetNativeFrame().GetFrameType() == method && record.GetNativeFrame().GetTruncated()
		})
		data := record.GetNativeFrame().GetRawJson()
		if len(data) > maxNativeBytes || !json.Valid([]byte(data)) {
			t.Fatalf("invalid truncated raw JSON: %q", data)
		}
	}
	r.semantic(v1.SemanticEventKind_SEMANTIC_EVENT_KIND_REASONING_DELTA, strings.Repeat("x", maxNativeBytes))
	r.semantic(v1.SemanticEventKind_SEMANTIC_EVENT_KIND_ASSISTANT_TEXT_DELTA, "next frame")
	r.control(v1.ControlEventKind_CONTROL_EVENT_KIND_TURN_ENDED, "turn-1")
}

func TestCodexProcessExit(t *testing.T) {
	for _, scenario := range []string{"crash", "closed"} {
		t.Run(scenario, func(t *testing.T) {
			spec := &v1.RunSpec{}
			if scenario == "crash" {
				spec.Prompt = "initial"
			}
			s := openFake(t, fakeDriver(t, scenario), spec, nil)
			r := &eventReader{t: t, ch: s.Events()}
			terminal := r.control(v1.ControlEventKind_CONTROL_EVENT_KIND_RUN_TERMINAL, "").GetControlEvent()
			if scenario == "crash" {
				if terminal.GetRunState() != v1.RunState_RUN_STATE_FAILED || terminal.GetFailure().GetCode() != v1.FailureCode_FAILURE_CODE_PROCESS_CRASHED ||
					!strings.Contains(terminal.GetFailure().GetEvidence(), "17") {
					t.Fatalf("unexpected crash terminal: %v", terminal)
				}
			} else if terminal.GetRunState() != v1.RunState_RUN_STATE_SUCCEEDED || terminal.GetFailure() != nil {
				t.Fatalf("thread/closed should finish cleanly: %v", terminal)
			}
			r.control(v1.ControlEventKind_CONTROL_EVENT_KIND_SESSION_CLOSED, "")
			r.drain()
		})
	}
}

func TestCodexProbe(t *testing.T) {
	for _, scenario := range []string{"online", "offline", "configured-default"} {
		for _, level := range []v1.ProbeLevel{v1.ProbeLevel_PROBE_LEVEL_LOCAL, v1.ProbeLevel_PROBE_LEVEL_ACCOUNT, v1.ProbeLevel_PROBE_LEVEL_MODELS} {
			t.Run(fmt.Sprintf("%s/%s", scenario, level), func(t *testing.T) {
				desc, err := fakeDriver(t, scenario).Probe(t.Context(), level)
				if err != nil || !desc.GetInstalled() || desc.GetVersion() != "codex-cli fake" {
					t.Fatalf("probe: %v, %v", desc, err)
				}
				account := scenario != "offline" && level != v1.ProbeLevel_PROBE_LEVEL_LOCAL
				want := v1.RuntimeAuthState_RUNTIME_AUTH_STATE_NOT_PROBED
				if account {
					want = v1.RuntimeAuthState_RUNTIME_AUTH_STATE_AUTHENTICATED
				} else if level != v1.ProbeLevel_PROBE_LEVEL_LOCAL {
					want = v1.RuntimeAuthState_RUNTIME_AUTH_STATE_PROBE_FAILED
				}
				if desc.GetAuthenticated() != account || desc.GetAuthState() != want || !desc.GetProbedAt().IsValid() ||
					(desc.GetProbeError() != "") != (want == v1.RuntimeAuthState_RUNTIME_AUTH_STATE_PROBE_FAILED) ||
					strings.Contains(desc.GetProbeError(), "raw-secret") || len(desc.GetQuotaWindows()) != 0 {
					t.Fatalf("probe auth: %v", desc)
				}
				if scenario != "offline" && level == v1.ProbeLevel_PROBE_LEVEL_MODELS {
					models := desc.GetModels()
					if len(models) != 2 || models[0].GetId() != "model" || !reflect.DeepEqual(models[0].GetReasoningEfforts(), []string{"high"}) ||
						models[0].GetContextWindow() != 12345 || models[1].GetId() != "second" {
						t.Fatalf("probe models: %v", models)
					}
					wantDefault := "model"
					var wantWindow int64
					if scenario == "configured-default" {
						wantDefault, wantWindow = "second", 23456
					}
					if desc.GetDefaultModel() != wantDefault || models[1].GetContextWindow() != wantWindow ||
						models[0].GetIsDefault() != (wantDefault == "model") ||
						models[1].GetIsDefault() != (wantDefault == "second") {
						t.Fatalf("unexpected default model: %v", desc)
					}
				} else if len(desc.GetModels()) != 0 || desc.GetDefaultModel() != "" {
					t.Fatalf("unexpected probe models: %v", desc)
				}
			})
		}
	}
}

func TestCodexModelsProbeIsolatesFollowUpTimeouts(t *testing.T) {
	for _, tc := range []struct {
		scenario    string
		wantModels  int
		wantWindows int
	}{
		{"quota-unresponsive", 2, 0},
		{"models-unresponsive", 0, 1},
	} {
		t.Run(tc.scenario, func(t *testing.T) {
			desc, err := fakeDriver(t, tc.scenario).Probe(t.Context(), v1.ProbeLevel_PROBE_LEVEL_MODELS)
			if err != nil || desc.GetAuthState() != v1.RuntimeAuthState_RUNTIME_AUTH_STATE_AUTHENTICATED ||
				!desc.GetAuthenticated() || desc.GetProbeError() != "" ||
				len(desc.GetModels()) != tc.wantModels || len(desc.GetQuotaWindows()) != tc.wantWindows {
				t.Fatalf("unexpected probe result: %v, %v", desc, err)
			}
		})
	}
}

func TestCodexAccountReadinessAndQuota(t *testing.T) {
	for _, tc := range []struct {
		scenario string
		want     v1.RuntimeAuthState
	}{
		{"unauthenticated", v1.RuntimeAuthState_RUNTIME_AUTH_STATE_UNAUTHENTICATED},
		{"initialize-error", v1.RuntimeAuthState_RUNTIME_AUTH_STATE_PROBE_FAILED},
		{"quota-object", v1.RuntimeAuthState_RUNTIME_AUTH_STATE_AUTHENTICATED},
		{"quota-array", v1.RuntimeAuthState_RUNTIME_AUTH_STATE_AUTHENTICATED},
		{"quota-rpc", v1.RuntimeAuthState_RUNTIME_AUTH_STATE_AUTHENTICATED},
		{"quota-rpc-buckets", v1.RuntimeAuthState_RUNTIME_AUTH_STATE_AUTHENTICATED},
	} {
		t.Run(tc.scenario, func(t *testing.T) {
			desc, err := fakeDriver(t, tc.scenario).Probe(t.Context(), v1.ProbeLevel_PROBE_LEVEL_ACCOUNT)
			if err != nil || desc.GetAuthState() != tc.want || !desc.GetProbedAt().IsValid() ||
				desc.GetAuthenticated() != (tc.want == v1.RuntimeAuthState_RUNTIME_AUTH_STATE_AUTHENTICATED) ||
				(desc.GetProbeError() != "") != (tc.want == v1.RuntimeAuthState_RUNTIME_AUTH_STATE_PROBE_FAILED) ||
				strings.Contains(desc.GetProbeError(), "raw-secret") {
				t.Fatalf("unexpected account descriptor %v, %v", desc, err)
			}
			windows := desc.GetQuotaWindows()
			switch tc.scenario {
			case "quota-rpc":
				if len(windows) != 1 || windows[0].WindowId != "primary" || windows[0].UsedPercent != 15 ||
					windows[0].ResetsAt.GetSeconds() != 1780000000 {
					t.Fatalf("unexpected quota windows %v", windows)
				}
			case "quota-rpc-buckets":
				if len(windows) != 3 || windows[0].WindowId != "codex/primary" || windows[0].UsedPercent != 15 ||
					windows[1].WindowId != "codex/secondary" || windows[1].UsedPercent != 0 ||
					windows[2].WindowId != "extra/primary" || windows[2].UsedPercent != 30 {
					t.Fatalf("unexpected quota windows %v", windows)
				}
			case "quota-object":
				if len(windows) != 2 || windows[0].WindowId != "primary" || windows[0].UsedPercent != 0 ||
					windows[0].Label != "300 min" || windows[0].ResetsAt.GetSeconds() != 1780000000 ||
					windows[1].WindowId != "secondary" || windows[1].UsedPercent != 97.5 || windows[1].Label != "10080 min" {
					t.Fatalf("unexpected quota windows %v", windows)
				}
			case "quota-array":
				if len(windows) != 1 || windows[0].WindowId != "weekly" || windows[0].Label != "Weekly" ||
					windows[0].UsedPercent != 50 || windows[0].Remaining != 10 || windows[0].Limit != 20 ||
					windows[0].Unit != "requests" || !windows[0].ResetsAt.IsValid() ||
					windows[0].ResetsAt.AsTime().Format(time.RFC3339) != "2026-06-01T00:00:00Z" {
					t.Fatalf("unexpected quota windows %v", windows)
				}
			default:
				if len(windows) != 0 {
					t.Fatalf("unexpected quota windows %v", windows)
				}
			}
		})
	}
}

func TestCodexNativeLoginSurvivesAccountRPCError(t *testing.T) {
	desc, err := fakeDriver(t, "account-rpc-error").Probe(t.Context(), v1.ProbeLevel_PROBE_LEVEL_MODELS)
	if err != nil || desc.GetAuthState() != v1.RuntimeAuthState_RUNTIME_AUTH_STATE_AUTHENTICATED ||
		!desc.GetAuthenticated() || desc.GetAccountLabel() != "" || desc.GetProbeError() != "" || len(desc.GetModels()) != 2 {
		t.Fatalf("unexpected probe result: %v, %v", desc, err)
	}
}

func TestCodexMixedQuestionsCanDeclineSecret(t *testing.T) {
	s := newSession(spi.OpenRequest{Spec: &v1.RunSpec{UserQuestionsMode: "host"}})
	raw := []byte(`{"id":"group","method":"item/tool/requestUserInput","params":{"questions":[
		{"id":"private","question":"Private prompt","isSecret":true},
		{"id":"public","question":"Ordinary prompt","isSecret":false}
	]}}`)
	if !s.handleFrame(raw, len(raw)) {
		t.Fatal("failed to handle mixed questions")
	}
	r := &eventReader{t: t, ch: s.events}
	if frame := r.find(func(rec *v1.RecordEnvelope) bool { return rec.GetNativeFrame() != nil }); strings.Contains(frame.String(), "Private prompt") {
		t.Fatal("untyped frame duplicated a private question")
	}
	for i, kind := range []string{"secret", "question"} {
		id := fmt.Sprintf("group:%d", i+1)
		req := r.find(func(rec *v1.RecordEnvelope) bool {
			return rec.GetControlEvent().GetInteraction().GetRequestId() == id
		}).GetControlEvent().GetInteraction()
		if req.GetKind() != kind || !req.GetAllowFreeText() {
			t.Fatalf("wrong question type or input mode for %s", id)
		}
	}
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	decline := &v1.AnswerInteractionCommand{RequestId: "group:1"}
	if err := s.AnswerInteraction(ctx, decline); err != nil {
		t.Fatal(err)
	}
	if err := s.AnswerInteraction(ctx, decline); err == nil {
		t.Fatal("duplicate answer accepted")
	}
	wire := make(chan []byte, 1)
	go func() {
		select {
		case w := <-s.writes:
			wire <- w.data
			w.done <- nil
		case <-ctx.Done():
		}
	}()
	if err := s.AnswerInteraction(ctx, &v1.AnswerInteractionCommand{RequestId: "group:2", AnswerText: "public"}); err != nil {
		t.Fatal(err)
	}
	var reply struct {
		Result struct{ Answers map[string]questionAnswer }
	}
	if err := json.Unmarshal(<-wire, &reply); err != nil {
		t.Fatal(err)
	}
	if answers := reply.Result.Answers; len(answers) != 2 || answers["private"].Answers == nil || len(answers["private"].Answers) != 0 ||
		!slices.Equal(answers["public"].Answers, []string{"public"}) {
		t.Fatal("expected an empty secret answer and an unaffected ordinary answer")
	}
	if err := s.AnswerInteraction(ctx, decline); err == nil {
		t.Fatal("late answer accepted")
	}
}

func TestCodexModelProbePreservesCatalogWithShortDeadline(t *testing.T) {
	// quota-rpc would provide a window if a separate lookup were issued.
	for _, tc := range []struct {
		scenario, selected string
		windows            int
	}{
		{"quota-rpc", "model", 0},
		{"quota-unresponsive", "model", 0},
		{"configured-default", "second", 0},
		{"quota-object", "model", 2},
	} {
		t.Run(tc.scenario, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 3500*time.Millisecond)
			defer cancel()
			d, err := fakeDriver(t, tc.scenario).Probe(ctx, v1.ProbeLevel_PROBE_LEVEL_MODELS)
			if err != nil || ctx.Err() != nil || !d.GetAuthenticated() || len(d.GetModels()) != 2 ||
				d.GetDefaultModel() != tc.selected || len(d.GetQuotaWindows()) != tc.windows {
				t.Fatalf("short probe: %v, deadline %v, selected %q, models %d, windows %d", err, ctx.Err(), d.GetDefaultModel(), len(d.GetModels()), len(d.GetQuotaWindows()))
			}
		})
	}
}

func TestInterruptTurnPreservesQueueAndRejectsStaleTarget(t *testing.T) {
	s := openFake(t, fakeDriver(t, "delivery"), &v1.RunSpec{Prompt: "initial"}, nil)
	r := &eventReader{t: t, ch: s.Events()}
	target := s.(spi.TurnInterruptSession)
	deliver(t, s, v1.DeliveryMode_DELIVERY_MODE_AFTER_TURN, "next", v1.DeliveryStatus_DELIVERY_STATUS_QUEUED_LOCAL_WAL)
	if err := target.InterruptTurn(t.Context(), "turn-1"); err != nil {
		t.Fatal(err)
	}
	r.control(v1.ControlEventKind_CONTROL_EVENT_KIND_TURN_ENDED, "turn-1")
	if start := r.control(v1.ControlEventKind_CONTROL_EVENT_KIND_TURN_STARTED, "turn-2"); start.GetControlEvent().GetInputId() != "next" {
		t.Fatalf("queued turn lost input id: %v", start)
	}
	if rec := r.semantic(v1.SemanticEventKind_SEMANTIC_EVENT_KIND_USER_INPUT, "next"); rec.TurnId != "turn-2" {
		t.Fatalf("lost queued input: %v", rec)
	}
	if err := target.InterruptTurn(t.Context(), "turn-1"); err != nil {
		t.Fatal(err)
	}
	deliver(t, s, v1.DeliveryMode_DELIVERY_MODE_NOW, "steer", v1.DeliveryStatus_DELIVERY_STATUS_INJECTED)
}
