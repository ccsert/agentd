package core_test

import (
	"context"
	"net/http"
	"os"
	"path/filepath"
	"strings"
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
	in := "Authorization: Bearer abc123XYZ and dfg_1a2b_secret999 and super-secret-run-token-9999"
	out, changed := r.Scrub(in)
	if !changed {
		t.Fatal("expected redaction to trigger")
	}
	for _, leaked := range []string{"abc123XYZ", "dfg_1a2b_secret999", "super-secret-run-token-9999"} {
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

func (f *fakeDriver) ID() string                     { return "fake" }
func (f *fakeDriver) Family() agentdv1.ProtocolFamily { return agentdv1.ProtocolFamily_PROTOCOL_FAMILY_ACP }
func (f *fakeDriver) Source() string                 { return "builtin" }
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
	events       chan *agentdv1.RecordEnvelope
	deliverCalls *atomic.Int32
	closed       atomic.Bool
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
func (s *fakeSession) Withdraw(_ context.Context, _ string) error                                     { return nil }
func (s *fakeSession) AnswerInteraction(_ context.Context, _ *agentdv1.AnswerInteractionCommand) error { return nil }
func (s *fakeSession) Close(_ context.Context, _ bool) agentdv1.CleanupState {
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
		Prompt:    "hi",
		Workspace: &agentdv1.WorkspaceSpec{
			Mode:      agentdv1.WorkspaceMode_WORKSPACE_MODE_LOCAL_DIR,
			LocalPath: workDir,
		},
	}, 1)
	if err != nil {
		t.Fatalf("start run: %v", err)
	}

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

	time.Sleep(100 * time.Millisecond)

	// Verify mandatory kernel redactor + extra hook + EventBus all executed.
	var records []*agentdv1.RecordEnvelope
	if err := kernel.Subscribe(ctx, started.GetStreamId(), 0, false, func(rec *agentdv1.RecordEnvelope) error {
		records = append(records, rec)
		return nil
	}); err != nil {
		t.Fatalf("subscribe replay: %v", err)
	}
	if len(records) != 1 || !records[0].GetRedacted() {
		t.Fatalf("expected 1 redacted WAL event, got %+v", records)
	}
	text := records[0].GetSemanticEvent().GetText()
	if strings.Contains(text, "leaked_token_12345") || strings.Contains(text, "host-registered-secret-8888") {
		t.Fatalf("secret leaked past kernel redactor: %s", text)
	}
	if hook.count.Load() != 1 {
		t.Fatalf("expected extra RecordHook to run once, got %d", hook.count.Load())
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
