package core_test

import (
	"context"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"agentd.dev/agentd/internal/core"
	"agentd.dev/agentd/internal/events"
	"agentd.dev/agentd/internal/mcpbroker"
	"agentd.dev/agentd/internal/spi"
	"agentd.dev/agentd/internal/store/sqlite"
	"agentd.dev/agentd/internal/workspaces/localdir"
	agentdv1 "agentd.dev/agentd/sdk/go/agentd/v1"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func TestRedactorScrubsPatternsAndDynamicSecrets(t *testing.T) {
	r := core.NewRedactor("super-secret-run-token-9999")
	in := "Authorization: Bearer abc123XYZ and ghp_0123456789abcdefghijkl and super-secret-run-token-9999"
	out, changed := r.Scrub(in)
	if !changed {
		t.Fatal("expected redaction to trigger")
	}
	for _, leaked := range []string{"abc123XYZ", "ghp_0123456789abcdefghijkl", "super-secret-run-token-9999"} {
		if strings.Contains(out, leaked) {
			t.Fatalf("secret %q leaked in output: %s", leaked, out)
		}
	}
}

func TestMCPBrokerEnforcesAuthAndOrigin(t *testing.T) {
	broker, err := mcpbroker.Start("agentd-test", "0.1.0", nil)
	if err != nil {
		t.Fatalf("start mcp broker: %v", err)
	}
	defer func() { _ = broker.Close(context.Background()) }()

	resp, err := http.Get(broker.Endpoint())
	if err != nil {
		t.Fatalf("get mcp endpoint: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("expected 401 without bearer token, got %d", resp.StatusCode)
	}

	req, _ := http.NewRequest(http.MethodPost, broker.Endpoint(), nil)
	req.Header.Set("Origin", "https://evil.example.com")
	req.Header.Set("Authorization", "Bearer "+broker.BearerToken())
	resp, err = http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("cross-origin request: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusForbidden {
		t.Fatalf("expected 403 for untrusted origin, got %d", resp.StatusCode)
	}
}

type fakeDriver struct {
	deliverCalls atomic.Int32
}

func (f *fakeDriver) ID() string { return "fake" }
func (f *fakeDriver) Family() agentdv1.ProtocolFamily {
	return agentdv1.ProtocolFamily_PROTOCOL_FAMILY_ACP
}
func (f *fakeDriver) Source() string { return "builtin" }
func (f *fakeDriver) Probe(_ context.Context, _ agentdv1.ProbeLevel) (*agentdv1.RuntimeDescriptor, error) {
	return &agentdv1.RuntimeDescriptor{RuntimeId: "fake", Installed: true}, nil
}
func (f *fakeDriver) OpenSession(_ context.Context, req spi.OpenRequest) (spi.RuntimeSession, error) {
	if req.Host != nil {
		req.Host.RegisterSecret("host-registered-secret-8888")
	}
	ch := make(chan *agentdv1.RecordEnvelope, 8)
	ch <- &agentdv1.RecordEnvelope{
		Payload: &agentdv1.RecordEnvelope_SemanticEvent{
			SemanticEvent: &agentdv1.SemanticEvent{
				Kind: agentdv1.SemanticEventKind_SEMANTIC_EVENT_KIND_ASSISTANT_TEXT_DELTA,
				Text: "hello Bearer leaked_token_12345 and host-registered-secret-8888",
			},
		},
	}
	return &fakeSession{events: ch, deliverCalls: &f.deliverCalls}, nil
}

type fakeSession struct {
	events        chan *agentdv1.RecordEnvelope
	deliverCalls  *atomic.Int32
	closed        atomic.Bool
	withdrawCalls atomic.Int32
	answerCalls   atomic.Int32
	closeCalls    atomic.Int32
	forced        atomic.Bool
}

func (s *fakeSession) StreamID() string            { return "fake-stream-1" }
func (s *fakeSession) NativeSessionHandle() string { return "native-1" }
func (s *fakeSession) EffectiveCapabilities() *agentdv1.RuntimeCapabilities {
	return &agentdv1.RuntimeCapabilities{SupportsSteer: true}
}
func (s *fakeSession) Events() <-chan *agentdv1.RecordEnvelope { return s.events }
func (s *fakeSession) Deliver(_ context.Context, commandID string, _ *agentdv1.ActorRef, _ *agentdv1.DeliverInputCommand) (*agentdv1.CommandResult, error) {
	s.deliverCalls.Add(1)
	return &agentdv1.CommandResult{
		CommandId:      commandID,
		Accepted:       true,
		DeliveryStatus: agentdv1.DeliveryStatus_DELIVERY_STATUS_INJECTED,
		ProcessedAt:    timestamppb.Now(),
	}, nil
}
func (s *fakeSession) Abort(_ context.Context, _ string) error {
	if s.closed.CompareAndSwap(false, true) {
		close(s.events)
	}
	return nil
}
func (s *fakeSession) Withdraw(_ context.Context, _ string) error {
	s.withdrawCalls.Add(1)
	return nil
}
func (s *fakeSession) AnswerInteraction(_ context.Context, _ *agentdv1.AnswerInteractionCommand) error {
	s.answerCalls.Add(1)
	return nil
}
func (s *fakeSession) Close(_ context.Context, force bool) agentdv1.CleanupState {
	s.closeCalls.Add(1)
	s.forced.Store(force)
	_ = s.Abort(context.Background(), "")
	return agentdv1.CleanupState_CLEANUP_STATE_CONFIRMED
}

type countingHook struct {
	count atomic.Int32
}

func (h *countingHook) Name() string { return "test.counter" }
func (h *countingHook) Process(_ context.Context, _ *agentdv1.RecordEnvelope) error {
	h.count.Add(1)
	return nil
}

func TestKernelMicrokernelDispatchHooksBusAndGracefulShutdown(t *testing.T) {
	ctx := context.Background()
	tmp := t.TempDir()
	workDir := filepath.Join(tmp, "project")
	if err := os.MkdirAll(workDir, 0o755); err != nil {
		t.Fatal(err)
	}

	st, err := sqlite.Open(ctx, filepath.Join(tmp, "state.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = st.Close() }()

	rtReg := spi.NewRuntimeRegistry()
	fd := &fakeDriver{}
	rtReg.MustRegister(fd)

	wsReg := spi.NewWorkspaceRegistry(agentdv1.WorkspaceMode_WORKSPACE_MODE_LOCAL_DIR)
	wsReg.MustRegister(localdir.New([]string{tmp}))

	bus := events.NewBus()
	var busEvents atomic.Int32
	bus.Subscribe(func(_ context.Context, _ spi.Event) {
		busEvents.Add(1)
	})

	hook := &countingHook{}
	kernel := core.NewKernel(rtReg, wsReg, st, bus, hook)

	started, err := kernel.StartRun(ctx, &agentdv1.RunSpec{
		RunId:     "run-42",
		SessionId: "sess-42",
		RuntimeId: "fake",
		Prompt:    "hi Bearer prompt_token_12345",
		Workspace: &agentdv1.WorkspaceSpec{
			Mode:      agentdv1.WorkspaceMode_WORKSPACE_MODE_LOCAL_DIR,
			LocalPath: workDir,
		},
	}, 1)
	if err != nil {
		t.Fatalf("start run: %v", err)
	}
	waitForAssistantText(t, kernel, started.GetStreamId(), "hello [REDACTED] and [REDACTED]")

	// Idempotent command_id delivery executes only once.
	for range 2 {
		res, err := kernel.DeliverInput(ctx, started.GetRunId(), "cmd-dedup-1", &agentdv1.ActorRef{ActorId: "member-B"}, &agentdv1.DeliverInputCommand{
			InputId: "inp-1",
			Content: "steer from colleague B",
			Mode:    agentdv1.DeliveryMode_DELIVERY_MODE_NOW,
		})
		if err != nil || !res.GetAccepted() {
			t.Fatalf("deliver failed: res=%v err=%v", res, err)
		}
	}
	if got := fd.deliverCalls.Load(); got != 1 {
		t.Fatalf("expected command_id dedup to invoke driver once, got %d", got)
	}

	// Verify mandatory kernel redactor + extra hook + EventBus all executed.
	// Delivery wakes the asynchronous writer even if the driver is silent.
	waitWaveRecord(t, kernel, started, func(record *agentdv1.RecordEnvelope) bool {
		return record.GetSemanticEvent().GetAttributes()["input_id"] == "inp-1"
	})
	var records []*agentdv1.RecordEnvelope
	if err := kernel.Subscribe(ctx, started.GetStreamId(), 0, false, func(rec *agentdv1.RecordEnvelope) error {
		records = append(records, rec)
		return nil
	}); err != nil {
		t.Fatalf("subscribe replay: %v", err)
	}
	if len(records) != 3 || records[0].GetSemanticEvent().GetKind() != agentdv1.SemanticEventKind_SEMANTIC_EVENT_KIND_USER_INPUT ||
		records[0].GetSemanticEvent().GetText() != "hi [REDACTED]" || !records[0].GetRedacted() || !records[1].GetRedacted() {
		t.Fatalf("expected redacted prompt before assistant output, got %+v", records)
	}
	text := records[1].GetSemanticEvent().GetText()
	if strings.Contains(text, "leaked_token_12345") || strings.Contains(text, "host-registered-secret-8888") {
		t.Fatalf("secret leaked past kernel redactor: %s", text)
	}
	steer := records[2].GetSemanticEvent()
	if steer.GetKind() != agentdv1.SemanticEventKind_SEMANTIC_EVENT_KIND_USER_INPUT || steer.GetText() != "steer from colleague B" ||
		steer.GetSender().GetActorId() != "member-B" || steer.GetAttributes()["input_id"] != "inp-1" {
		t.Fatalf("unexpected steering input: %v", steer)
	}
	if hook.count.Load() != 3 {
		t.Fatalf("expected extra RecordHook to see prompt, assistant output and one steering input, got %d", hook.count.Load())
	}

	// Phased Shutdown drains WaitGroup cleanly.
	shutCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	if err := kernel.Shutdown(shutCtx); err != nil {
		t.Fatalf("kernel graceful shutdown failed: %v", err)
	}
	if kernel.ActiveRunCount() != 0 {
		t.Fatalf("expected 0 active runs after shutdown, got %d", kernel.ActiveRunCount())
	}
	if busEvents.Load() < 3 {
		t.Fatalf("expected >=3 EventBus notifications (started, command, record, completed), got %d", busEvents.Load())
	}
}

type sessionDriver struct {
	fakeDriver
	session spi.RuntimeSession
}

func (d *sessionDriver) OpenSession(context.Context, spi.OpenRequest) (spi.RuntimeSession, error) {
	return d.session, nil
}

func openTestRun(t *testing.T, epoch int64) (*core.Kernel, *sqlite.Store, *fakeSession) {
	t.Helper()
	st, err := sqlite.Open(t.Context(), filepath.Join(t.TempDir(), "state.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })
	session := &fakeSession{events: make(chan *agentdv1.RecordEnvelope, 8), deliverCalls: &atomic.Int32{}}
	rt := spi.NewRuntimeRegistry()
	rt.MustRegister(&sessionDriver{session: session})
	k := core.NewKernel(rt, nil, st, nil)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		if err := k.Shutdown(ctx); err != nil {
			t.Error(err)
		}
	})
	_, err = k.StartRun(t.Context(), &agentdv1.RunSpec{
		RunId: "run", RuntimeId: "fake", RunCredentials: map[string]string{"key": "test-secret-credential"},
	}, epoch)
	if err != nil {
		t.Fatal(err)
	}
	return k, st, session
}

func TestKernelCommandEnvelopeDedupAndForcedCancel(t *testing.T) {
	ctx := t.Context()
	k, st, session := openTestRun(t, 7)
	session.events <- interactionRecord(requested, &agentdv1.InteractionRequest{RequestId: "question"})
	waitWaveRecord(t, k, &agentdv1.StartRunResponse{StreamId: session.StreamID()}, func(r *agentdv1.RecordEnvelope) bool { return r.GetControlEvent().GetKind() == requested })
	commands := []*agentdv1.CommandEnvelope{
		{CommandId: "deliver", RunId: "run", Command: &agentdv1.CommandEnvelope_DeliverInput{
			DeliverInput: &agentdv1.DeliverInputCommand{InputId: "input"},
		}},
		{CommandId: "withdraw", RunId: "run", Command: &agentdv1.CommandEnvelope_Withdraw{
			Withdraw: &agentdv1.WithdrawCommand{InputId: "input"},
		}},
		{CommandId: "answer", RunId: "run", Sender: &agentdv1.ActorRef{ActorId: "user"}, Command: &agentdv1.CommandEnvelope_AnswerInteraction{
			AnswerInteraction: &agentdv1.AnswerInteractionCommand{RequestId: "question", Approved: true},
		}},
		{CommandId: "cancel", RunId: "run", Command: &agentdv1.CommandEnvelope_CancelRun{
			CancelRun: &agentdv1.CancelRunCommand{Reason: "cancel test-secret-credential", ForceKill: true},
		}},
	}
	for _, cmd := range commands {
		var group sync.WaitGroup
		for range 4 {
			group.Go(func() {
				res, err := k.ExecuteCommand(ctx, cmd)
				if err != nil || !res.GetAccepted() || res.GetRunId() != cmd.GetRunId() || res.GetCommandId() != cmd.GetCommandId() {
					t.Errorf("command %s: %v, %v", cmd.GetCommandId(), res, err)
				}
			})
		}
		group.Wait()
	}
	if session.deliverCalls.Load() != 1 || session.withdrawCalls.Load() != 1 || session.answerCalls.Load() != 1 ||
		session.closeCalls.Load() != 1 || !session.forced.Load() {
		t.Fatal("expected one dispatch of each command and one forced close")
	}
	run, err := k.GetRun(ctx, "run")
	if err != nil || run.GetState() != agentdv1.RunState_RUN_STATE_CANCELLED ||
		run.GetFailure().GetCode() != agentdv1.FailureCode_FAILURE_CODE_CANCELLED ||
		strings.Contains(run.GetFailure().GetMessage(), "test-secret-credential") {
		t.Fatalf("cancelled run: %v, %v", run, err)
	}
	outbox, err := st.ListPendingTerminals(ctx, 32)
	if err != nil || len(outbox) != 1 || outbox[0].GetLeaseEpoch() != 7 ||
		outbox[0].GetTerminalState() != agentdv1.RunState_RUN_STATE_CANCELLED {
		t.Fatalf("cancelled report: %v, %v", outbox, err)
	}
}

func TestKernelTerminalOutcomeAndOutbox(t *testing.T) {
	for _, tc := range []struct {
		name  string
		epoch int64
		state agentdv1.RunState
	}{
		{"leased failure", 9, agentdv1.RunState_RUN_STATE_FAILED},
		{"local success", 0, agentdv1.RunState_RUN_STATE_SUCCEEDED},
	} {
		t.Run(tc.name, func(t *testing.T) {
			k, st, session := openTestRun(t, tc.epoch)
			control := func(event *agentdv1.ControlEvent) {
				session.events <- &agentdv1.RecordEnvelope{Payload: &agentdv1.RecordEnvelope_ControlEvent{ControlEvent: event}}
			}
			for _, chunk := range []string{"finished ", "test-secret-", "credential"} {
				session.events <- &agentdv1.RecordEnvelope{Payload: &agentdv1.RecordEnvelope_SemanticEvent{SemanticEvent: &agentdv1.SemanticEvent{
					Kind: agentdv1.SemanticEventKind_SEMANTIC_EVENT_KIND_ASSISTANT_TEXT_DELTA, Text: chunk,
				}}}
			}
			control(&agentdv1.ControlEvent{Kind: agentdv1.ControlEventKind_CONTROL_EVENT_KIND_USAGE_REPORTED,
				Usage: &agentdv1.UsageMetrics{InputTokens: 12, OutputTokens: 34},
			})
			if tc.epoch > 0 {
				control(&agentdv1.ControlEvent{Kind: agentdv1.ControlEventKind_CONTROL_EVENT_KIND_TURN_ENDED,
					Failure: &agentdv1.FailureDetail{Code: agentdv1.FailureCode_FAILURE_CODE_RATE_LIMITED, Evidence: "test-secret-credential"},
				})
				// The driver closes after a failed turn without a separate run event.
				_ = session.Abort(t.Context(), "")
			} else {
				control(&agentdv1.ControlEvent{Kind: agentdv1.ControlEventKind_CONTROL_EVENT_KIND_RUN_TERMINAL,
					RunState: agentdv1.RunState_RUN_STATE_SUCCEEDED,
				})
			}
			deadline := time.Now().Add(3 * time.Second)
			for k.ActiveRunCount() != 0 && time.Now().Before(deadline) {
				time.Sleep(5 * time.Millisecond)
			}
			run, err := k.GetRun(t.Context(), "run")
			if err != nil || run.GetState() != tc.state || run.GetUsage().GetOutputTokens() != 34 ||
				run.GetCleanupState() != agentdv1.CleanupState_CLEANUP_STATE_CONFIRMED {
				t.Fatalf("terminal run: %v, %v", run, err)
			}
			outbox, err := st.ListPendingTerminals(t.Context(), 32)
			if err != nil {
				t.Fatal(err)
			}
			if tc.epoch == 0 {
				if len(outbox) != 0 {
					t.Fatalf("local run has a terminal report: %v", outbox)
				}
				return
			}
			if len(outbox) != 1 {
				t.Fatalf("expected one pending report: %v", outbox)
			}
			report := outbox[0]
			if report.GetNativeSessionHandle() != "native-1" || report.GetCompletedAt() == nil ||
				report.GetFailure().GetCode() != agentdv1.FailureCode_FAILURE_CODE_RATE_LIMITED ||
				report.GetFailure().GetEvidence() != "[REDACTED]" || report.GetFinalSummary() != "finished [REDACTED]" {
				t.Fatalf("terminal report: %v", report)
			}
		})
	}
}

func TestKernelFenceIgnoresSupersededEpochAndRetiresWAL(t *testing.T) {
	k, st, session := openTestRun(t, 8)
	ctx := t.Context()
	if err := k.UpdateLeaseEpoch(ctx, "run", 8, 9); err != nil {
		t.Fatal(err)
	}
	if err := k.FenceRun(ctx, "run", 8); err != nil || k.ActiveRunCount() != 1 {
		t.Fatalf("stale fence affected renewed run: %v", err)
	}
	if err := k.FenceRun(ctx, "run", 9); err != nil {
		t.Fatal(err)
	}
	run, err := k.GetRun(ctx, "run")
	if err != nil || run.GetFailure().GetCode() != agentdv1.FailureCode_FAILURE_CODE_FENCING_REJECTED ||
		run.GetState() != agentdv1.RunState_RUN_STATE_FAILED || !session.forced.Load() {
		t.Fatalf("fenced run: %v, %v", run, err)
	}
	if held, err := k.HeldRunIDs(ctx); err != nil || len(held) != 0 {
		t.Fatalf("held runs after fencing: %v, %v", held, err)
	}
	if pending, err := st.ListPendingTerminals(ctx, 32); err != nil || len(pending) != 0 {
		t.Fatalf("pending terminal reports after fencing: %v, %v", pending, err)
	}
	if streams, err := st.ListUnackedEventStreams(ctx, 64); err != nil || len(streams) != 0 {
		t.Fatalf("pending streams after fencing: %v, %v", streams, err)
	}
}

func TestKernelExecuteCommandAbortDedup(t *testing.T) {
	k, _, session := openTestRun(t, 1)
	command := &agentdv1.CommandEnvelope{
		RunId: "run", CommandId: "abort",
		Command: &agentdv1.CommandEnvelope_Abort{Abort: &agentdv1.AbortCommand{Reason: "turn interrupted"}},
	}
	for range 2 {
		result, err := k.ExecuteCommand(t.Context(), command)
		if err != nil || !result.GetAccepted() || result.GetCommandId() != "abort" {
			t.Fatalf("abort receipt: %v, %v", result, err)
		}
	}
	if !session.closed.Load() {
		t.Fatal("abort was not dispatched to the runtime")
	}
}

func TestKernelSubscribeFollowCompletesOnRunTerminal(t *testing.T) {
	k, _, session := openTestRun(t, 0)
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()

	run, err := k.GetRun(ctx, "run")
	if err != nil {
		t.Fatal(err)
	}

	var got []*agentdv1.RecordEnvelope
	done := make(chan error, 1)
	go func() {
		done <- k.Subscribe(ctx, run.GetStreamId(), 0, true, func(rec *agentdv1.RecordEnvelope) error {
			got = append(got, rec)
			return nil
		})
	}()

	session.events <- &agentdv1.RecordEnvelope{
		Payload: &agentdv1.RecordEnvelope_SemanticEvent{SemanticEvent: &agentdv1.SemanticEvent{
			Kind: agentdv1.SemanticEventKind_SEMANTIC_EVENT_KIND_ASSISTANT_TEXT_DELTA, Text: "done",
		}},
	}
	session.events <- &agentdv1.RecordEnvelope{
		Payload: &agentdv1.RecordEnvelope_ControlEvent{ControlEvent: &agentdv1.ControlEvent{
			Kind: agentdv1.ControlEventKind_CONTROL_EVENT_KIND_RUN_TERMINAL, RunState: agentdv1.RunState_RUN_STATE_SUCCEEDED,
		}},
	}

	if err := <-done; err != nil {
		t.Fatalf("live follow subscribe returned error: %v", err)
	}
	if len(got) < 2 || got[len(got)-1].GetControlEvent().GetKind() != agentdv1.ControlEventKind_CONTROL_EVENT_KIND_RUN_TERMINAL {
		t.Fatalf("expected final RUN_TERMINAL record from follow stream, got %d records", len(got))
	}

	// Following an already-terminated stream should replay and return immediately.
	var replayed []*agentdv1.RecordEnvelope
	if err := k.Subscribe(ctx, run.GetStreamId(), 0, true, func(rec *agentdv1.RecordEnvelope) error {
		replayed = append(replayed, rec)
		return nil
	}); err != nil {
		t.Fatalf("post-terminal follow subscribe returned error: %v", err)
	}
	if len(replayed) != len(got) {
		t.Fatalf("expected %d replayed records, got %d", len(got), len(replayed))
	}
}
