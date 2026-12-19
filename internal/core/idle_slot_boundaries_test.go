package core_test

import (
	"context"
	"errors"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"agentd.dev/agentd/internal/core"
	"agentd.dev/agentd/internal/events"
	"agentd.dev/agentd/internal/spi"
	"agentd.dev/agentd/internal/store/sqlite"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
)

type slotAuditDriver struct {
	mu       sync.Mutex
	sessions map[string]*slotAuditSession
}

func (d *slotAuditDriver) ID() string              { return "slot-audit-driver" }
func (d *slotAuditDriver) Family() pb.ProtocolFamily { return pb.ProtocolFamily_PROTOCOL_FAMILY_ACP }
func (d *slotAuditDriver) Source() string          { return "test" }
func (d *slotAuditDriver) Probe(_ context.Context, _ pb.ProbeLevel) (*pb.RuntimeDescriptor, error) {
	return &pb.RuntimeDescriptor{
		RuntimeId: d.ID(), Installed: true,
		Capabilities: &pb.RuntimeCapabilities{SupportsResume: true, SupportsSteer: true},
	}, nil
}

func (d *slotAuditDriver) OpenSession(_ context.Context, req spi.OpenRequest) (spi.RuntimeSession, error) {
	runID := req.Spec.GetRunId()
	s := &slotAuditSession{
		runID:    runID,
		streamID: "stream-" + runID,
		handle:   "native-" + runID,
		events:   make(chan *pb.RecordEnvelope, 64),
		closed:   make(chan struct{}),
	}
	d.mu.Lock()
	if d.sessions == nil {
		d.sessions = make(map[string]*slotAuditSession)
	}
	d.sessions[runID] = s
	d.mu.Unlock()
	return s, nil
}

func (d *slotAuditDriver) session(runID string) *slotAuditSession {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.sessions[runID]
}

type slotAuditSession struct {
	runID        string
	streamID     string
	handle       string
	events       chan *pb.RecordEnvelope
	closed       chan struct{}
	deliverCalls atomic.Int32
	modelCalls   atomic.Int32
}

func (s *slotAuditSession) StreamID() string            { return s.streamID }
func (s *slotAuditSession) NativeSessionHandle() string { return s.handle }
func (s *slotAuditSession) EffectiveCapabilities() *pb.RuntimeCapabilities {
	return &pb.RuntimeCapabilities{SupportsResume: true, SupportsSteer: true}
}
func (s *slotAuditSession) Events() <-chan *pb.RecordEnvelope       { return s.events }
func (s *slotAuditSession) Abort(context.Context, string) error     { return nil }
func (s *slotAuditSession) Withdraw(context.Context, string) error  { return nil }
func (s *slotAuditSession) AnswerInteraction(context.Context, *pb.AnswerInteractionCommand) error {
	return nil
}

func (s *slotAuditSession) Deliver(_ context.Context, _ string, _ *pb.ActorRef, cmd *pb.DeliverInputCommand) (*pb.CommandResult, error) {
	s.deliverCalls.Add(1)
	status := pb.DeliveryStatus_DELIVERY_STATUS_STARTED
	if cmd.GetMode() == pb.DeliveryMode_DELIVERY_MODE_AFTER_TURN {
		status = pb.DeliveryStatus_DELIVERY_STATUS_QUEUED_NATIVE
	}
	return &pb.CommandResult{Accepted: true, DeliveryStatus: status}, nil
}

func (s *slotAuditSession) DeliverModelInput(_ context.Context, _ string, _ *pb.ActorRef, _ *pb.DeliverInputCommand, _ *pb.TurnModelOptions) (*pb.CommandResult, error) {
	s.modelCalls.Add(1)
	return &pb.CommandResult{Accepted: true, DeliveryStatus: pb.DeliveryStatus_DELIVERY_STATUS_STARTED}, nil
}

func (s *slotAuditSession) Close(context.Context, bool) pb.CleanupState {
	select {
	case <-s.closed:
	default:
		close(s.closed)
		close(s.events)
	}
	return pb.CleanupState_CLEANUP_STATE_CONFIRMED
}

func (s *slotAuditSession) emitTurn(turnID string, kind pb.ControlEventKind, state pb.RunState) {
	s.events <- &pb.RecordEnvelope{
		TurnId: turnID,
		Payload: &pb.RecordEnvelope_ControlEvent{ControlEvent: &pb.ControlEvent{
			Kind: kind, RunState: state,
		}},
	}
}

func newSlotAuditKernel(t *testing.T, dbPath string, drv *slotAuditDriver, policy core.HybridPolicy) (*core.Kernel, *sqlite.Store) {
	t.Helper()
	st, err := sqlite.Open(t.Context(), dbPath)
	if err != nil {
		t.Fatalf("open sqlite: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })
	runtimes := spi.NewRuntimeRegistry()
	runtimes.MustRegister(drv)
	k := core.NewKernel(runtimes, nil, st, events.NewBus())
	k.SetHybridPolicy(policy)
	t.Cleanup(func() {
		shutCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		_ = k.Shutdown(shutCtx)
	})
	return k, st
}

func awaitSlotCondition(t *testing.T, desc string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", desc)
}

func assertPolicyCapacityError(t *testing.T, err error) {
	t.Helper()
	var pe *core.PolicyError
	if !errors.As(err, &pe) || pe.Code != pb.FailureCode_FAILURE_CODE_POLICY_REJECTED {
		t.Fatalf("expected PolicyError(POLICY_REJECTED), got %v", err)
	}
}

// Reproduces P0 finding #2:
// 1. A remote leased run (leaseEpoch > 0) owns a control-plane lease and must
//    remain counted against both total and remote concurrency limits until the
//    lease terminates/fences (even when promptless or between turns).
// 2. A promptless local run (turnEmpty) that has never completed a turn yet
//    must not immediately drop ActiveRunCount to 0 on startup.
func TestIdleSlotBoundary_RemoteLeaseAndPromptlessRunStayOccupied(t *testing.T) {
	t.Run("remote_leased_run_retains_slot_when_idle", func(t *testing.T) {
		ctx := t.Context()
		drv := &slotAuditDriver{}
		k, _ := newSlotAuditKernel(t, filepath.Join(t.TempDir(), "state.db"), drv, core.HybridPolicy{
			MaxConcurrentRuns:       1,
			MaxRemoteConcurrentRuns: 1,
		})

		if _, err := k.StartRun(ctx, &pb.RunSpec{
			RunId: "remote-1", SessionId: "remote-sess-1", RuntimeId: drv.ID(), Prompt: "remote work",
		}, 1); err != nil {
			t.Fatalf("start remote-1: %v", err)
		}
		s := drv.session("remote-1")
		s.emitTurn("t1", pb.ControlEventKind_CONTROL_EVENT_KIND_TURN_STARTED, pb.RunState_RUN_STATE_RUNNING)
		s.emitTurn("t1", pb.ControlEventKind_CONTROL_EVENT_KIND_TURN_ENDED, pb.RunState_RUN_STATE_SUCCEEDED)
		awaitSlotCondition(t, "remote-1 idle phase", func() bool {
			info, err := k.GetRun(ctx, "remote-1")
			return err == nil && info.GetActivity().GetPhase() == pb.SessionPhase_SESSION_PHASE_IDLE
		})

		if got := k.ActiveRunCount(); got != 1 {
			t.Fatalf("leased remote run dropped ActiveRunCount to %d while lease is still held; want 1", got)
		}
		_, err := k.StartRun(ctx, &pb.RunSpec{
			RunId: "remote-2", SessionId: "remote-sess-2", RuntimeId: drv.ID(), Prompt: "remote overflow",
		}, 1)
		assertPolicyCapacityError(t, err)
	})

	t.Run("promptless_local_run_keeps_slot_until_closed_or_turn_ended", func(t *testing.T) {
		ctx := t.Context()
		drv := &slotAuditDriver{}
		k, _ := newSlotAuditKernel(t, filepath.Join(t.TempDir(), "state.db"), drv, core.HybridPolicy{
			MaxConcurrentRuns: 1,
		})

		if _, err := k.StartRun(ctx, &pb.RunSpec{
			RunId: "promptless-1", SessionId: "sess-p1", RuntimeId: drv.ID(),
		}, 0); err != nil {
			t.Fatalf("start promptless-1: %v", err)
		}
		if got := k.ActiveRunCount(); got != 1 {
			t.Fatalf("fresh promptless run (turnEmpty) dropped ActiveRunCount to %d; want 1", got)
		}
	})
}

// Reproduces P0 finding #1 and the command_id idempotency poisoning trap:
// Under MaxConcurrentRuns = 1, once idle run-1 frees its slot and run-2 takes
// the sole slot, waking idle run-1 via DeliverInput must NOT bypass the limit
// (cannot push ActiveRunCount to 2/1), AND the transient rejection must NOT
// persist a failure receipt under command_id so retrying the same command_id
// after run-2 becomes idle succeeds cleanly.
func TestIdleSlotBoundary_IdleWakeupEnforcesLimitWithoutPoisoningCommandID(t *testing.T) {
	ctx := t.Context()
	drv := &slotAuditDriver{}
	k, _ := newSlotAuditKernel(t, filepath.Join(t.TempDir(), "state.db"), drv, core.HybridPolicy{
		MaxConcurrentRuns: 1,
	})

	if _, err := k.StartRun(ctx, &pb.RunSpec{
		RunId: "run-a", SessionId: "sess-a", RuntimeId: drv.ID(), Prompt: "turn 1",
	}, 0); err != nil {
		t.Fatalf("start run-a: %v", err)
	}
	sa := drv.session("run-a")
	sa.emitTurn("t1", pb.ControlEventKind_CONTROL_EVENT_KIND_TURN_STARTED, pb.RunState_RUN_STATE_RUNNING)
	sa.emitTurn("t1", pb.ControlEventKind_CONTROL_EVENT_KIND_TURN_ENDED, pb.RunState_RUN_STATE_SUCCEEDED)
	awaitSlotCondition(t, "run-a idle", func() bool { return k.ActiveRunCount() == 0 })

	if _, err := k.StartRun(ctx, &pb.RunSpec{
		RunId: "run-b", SessionId: "sess-b", RuntimeId: drv.ID(), Prompt: "occupy sole slot",
	}, 0); err != nil {
		t.Fatalf("start run-b: %v", err)
	}
	sb := drv.session("run-b")
	sb.emitTurn("t1", pb.ControlEventKind_CONTROL_EVENT_KIND_TURN_STARTED, pb.RunState_RUN_STATE_RUNNING)
	awaitSlotCondition(t, "run-b generating", func() bool {
		info, err := k.GetRun(ctx, "run-b")
		return err == nil && info.GetActivity().GetPhase() == pb.SessionPhase_SESSION_PHASE_GENERATING && k.ActiveRunCount() == 1
	})

	const retryCmdID = "mesh-report-child-1"
	res, err := k.DeliverInput(ctx, "run-a", retryCmdID, nil, &pb.DeliverInputCommand{
		InputId: retryCmdID, Content: "wake up while run-b holds the sole slot", Mode: pb.DeliveryMode_DELIVERY_MODE_AFTER_TURN,
	})
	if err == nil {
		t.Fatalf("DeliverInput woke idle run-a while MaxConcurrentRuns=1 was full (res=%v, active=%d, driverCalls=%d); want capacity rejection error",
			res, k.ActiveRunCount(), sa.deliverCalls.Load())
	}
	assertPolicyCapacityError(t, err)
	if sa.deliverCalls.Load() != 0 {
		t.Fatalf("driver received Deliver call despite concurrency rejection: calls=%d", sa.deliverCalls.Load())
	}
	if got := k.ActiveRunCount(); got != 1 {
		t.Fatalf("ActiveRunCount = %d after rejected wakeup; want 1", got)
	}

	// Free the slot on run-b; retrying the exact same deterministic commandID
	// (as StartChildReports and UI retry do) must now succeed.
	sb.emitTurn("t1", pb.ControlEventKind_CONTROL_EVENT_KIND_TURN_ENDED, pb.RunState_RUN_STATE_SUCCEEDED)
	awaitSlotCondition(t, "run-b idle", func() bool { return k.ActiveRunCount() == 0 })

	res, err = k.DeliverInput(ctx, "run-a", retryCmdID, nil, &pb.DeliverInputCommand{
		InputId: retryCmdID, Content: "wake up while run-b holds the sole slot", Mode: pb.DeliveryMode_DELIVERY_MODE_AFTER_TURN,
	})
	if err != nil || !res.GetAccepted() {
		t.Fatalf("retry with same command_id after slot freed failed (receipt poisoned?): res=%v err=%v", res, err)
	}
	if sa.deliverCalls.Load() != 1 {
		t.Fatalf("driver deliver calls = %d; want 1", sa.deliverCalls.Load())
	}
}

// Verifies DeliverModelInput on an idle resident run also obeys MaxConcurrentRuns
// and does not poison its command_id on capacity rejection.
func TestIdleSlotBoundary_DeliverModelInputOnIdleEnforcesLimit(t *testing.T) {
	ctx := t.Context()
	drv := &slotAuditDriver{}
	k, _ := newSlotAuditKernel(t, filepath.Join(t.TempDir(), "state.db"), drv, core.HybridPolicy{
		MaxConcurrentRuns: 1,
	})

	if _, err := k.StartRun(ctx, &pb.RunSpec{
		RunId: "run-model-a", SessionId: "sess-ma", RuntimeId: drv.ID(), Prompt: "turn 1",
	}, 0); err != nil {
		t.Fatalf("start run-model-a: %v", err)
	}
	sa := drv.session("run-model-a")
	sa.emitTurn("t1", pb.ControlEventKind_CONTROL_EVENT_KIND_TURN_STARTED, pb.RunState_RUN_STATE_RUNNING)
	sa.emitTurn("t1", pb.ControlEventKind_CONTROL_EVENT_KIND_TURN_ENDED, pb.RunState_RUN_STATE_SUCCEEDED)
	awaitSlotCondition(t, "run-model-a idle", func() bool { return k.ActiveRunCount() == 0 })

	if _, err := k.StartRun(ctx, &pb.RunSpec{
		RunId: "run-model-b", SessionId: "sess-mb", RuntimeId: drv.ID(), Prompt: "occupy slot",
	}, 0); err != nil {
		t.Fatalf("start run-model-b: %v", err)
	}
	sb := drv.session("run-model-b")
	sb.emitTurn("t1", pb.ControlEventKind_CONTROL_EVENT_KIND_TURN_STARTED, pb.RunState_RUN_STATE_RUNNING)
	awaitSlotCondition(t, "run-model-b generating", func() bool { return k.ActiveRunCount() == 1 })

	res, err := k.DeliverModelInput(ctx, "run-model-a", "cmd-model-switch", nil,
		&pb.DeliverInputCommand{InputId: "cmd-model-switch", Content: "next turn", Mode: pb.DeliveryMode_DELIVERY_MODE_WHEN_IDLE},
		&pb.TurnModelOptions{Model: "model-next"},
	)
	if err == nil {
		t.Fatalf("DeliverModelInput bypassed MaxConcurrentRuns=1 (res=%v, active=%d, modelCalls=%d)",
			res, k.ActiveRunCount(), sa.modelCalls.Load())
	}
	assertPolicyCapacityError(t, err)

	sb.emitTurn("t1", pb.ControlEventKind_CONTROL_EVENT_KIND_TURN_ENDED, pb.RunState_RUN_STATE_SUCCEEDED)
	awaitSlotCondition(t, "run-model-b idle", func() bool { return k.ActiveRunCount() == 0 })

	res, err = k.DeliverModelInput(ctx, "run-model-a", "cmd-model-switch", nil,
		&pb.DeliverInputCommand{InputId: "cmd-model-switch", Content: "next turn", Mode: pb.DeliveryMode_DELIVERY_MODE_WHEN_IDLE},
		&pb.TurnModelOptions{Model: "model-next"},
	)
	if err != nil || !res.GetAccepted() {
		t.Fatalf("retry DeliverModelInput after slot freed failed: res=%v err=%v", res, err)
	}
}

// Verifies withdrawing the only queued turn while the prior turn has already
// ended releases the slot cleanly without leaking pendingTurns.
func TestIdleSlotBoundary_QueueWithdrawReleasesSlotWhenIdle(t *testing.T) {
	ctx := t.Context()
	drv := &slotAuditDriver{}
	k, _ := newSlotAuditKernel(t, filepath.Join(t.TempDir(), "state.db"), drv, core.HybridPolicy{
		MaxConcurrentRuns: 1,
	})

	if _, err := k.StartRun(ctx, &pb.RunSpec{
		RunId: "run-qw", SessionId: "sess-qw", RuntimeId: drv.ID(), Prompt: "first",
	}, 0); err != nil {
		t.Fatalf("start run-qw: %v", err)
	}
	s := drv.session("run-qw")
	s.emitTurn("t1", pb.ControlEventKind_CONTROL_EVENT_KIND_TURN_STARTED, pb.RunState_RUN_STATE_RUNNING)
	awaitSlotCondition(t, "run-qw generating", func() bool {
		info, err := k.GetRun(ctx, "run-qw")
		return err == nil && info.GetActivity().GetPhase() == pb.SessionPhase_SESSION_PHASE_GENERATING
	})

	if res, err := k.DeliverInput(ctx, "run-qw", "cmd-q", nil, &pb.DeliverInputCommand{
		InputId: "in-q", Content: "queued turn", Mode: pb.DeliveryMode_DELIVERY_MODE_AFTER_TURN,
	}); err != nil || !res.GetAccepted() {
		t.Fatalf("queue follow-up: res=%v err=%v", res, err)
	}
	s.emitTurn("t1", pb.ControlEventKind_CONTROL_EVENT_KIND_TURN_ENDED, pb.RunState_RUN_STATE_SUCCEEDED)
	time.Sleep(30 * time.Millisecond)
	if got := k.ActiveRunCount(); got != 1 {
		t.Fatalf("queued turn did not keep slot occupied: got %d, want 1", got)
	}

	if res, err := k.WithdrawInput(ctx, "run-qw", "cmd-withdraw", "in-q"); err != nil || !res.GetAccepted() {
		t.Fatalf("withdraw queued input: res=%v err=%v", res, err)
	}
	awaitSlotCondition(t, "slot released after withdraw", func() bool {
		info, err := k.GetRun(ctx, "run-qw")
		return err == nil && info.GetActivity().GetPhase() == pb.SessionPhase_SESSION_PHASE_IDLE && k.ActiveRunCount() == 0
	})

	if _, err := k.StartRun(ctx, &pb.RunSpec{
		RunId: "run-next", SessionId: "sess-next", RuntimeId: drv.ID(), Prompt: "admitted after withdraw",
	}, 0); err != nil {
		t.Fatalf("start run-next after withdraw released slot: %v", err)
	}
}

// Reproduces P1 finding #5:
// CloseRun (backing CancelRunRequest{CompleteIfIdle: true}) must reject closing
// an actively generating turn rather than terminating Turn 2 mid-flight and
// reporting RUN_STATE_SUCCEEDED from Turn 1's lastTurn.
func TestIdleSlotBoundary_CloseRunRejectsActiveGeneratingTurn(t *testing.T) {
	ctx := t.Context()
	drv := &slotAuditDriver{}
	k, _ := newSlotAuditKernel(t, filepath.Join(t.TempDir(), "state.db"), drv, core.HybridPolicy{
		MaxConcurrentRuns: 2,
	})

	if _, err := k.StartRun(ctx, &pb.RunSpec{
		RunId: "run-close-guard", SessionId: "sess-cg", RuntimeId: drv.ID(), Prompt: "turn 1",
	}, 0); err != nil {
		t.Fatalf("start run-close-guard: %v", err)
	}
	s := drv.session("run-close-guard")
	s.emitTurn("t1", pb.ControlEventKind_CONTROL_EVENT_KIND_TURN_STARTED, pb.RunState_RUN_STATE_RUNNING)
	s.emitTurn("t1", pb.ControlEventKind_CONTROL_EVENT_KIND_TURN_ENDED, pb.RunState_RUN_STATE_SUCCEEDED)
	awaitSlotCondition(t, "turn 1 idle", func() bool {
		info, err := k.GetRun(ctx, "run-close-guard")
		return err == nil && info.GetActivity().GetPhase() == pb.SessionPhase_SESSION_PHASE_IDLE
	})

	// Start Turn 2; while Turn 2 is actively generating, CloseRun (CompleteIfIdle) must NOT kill it.
	if res, err := k.DeliverInput(ctx, "run-close-guard", "cmd-t2", nil, &pb.DeliverInputCommand{
		InputId: "in-t2", Content: "turn 2", Mode: pb.DeliveryMode_DELIVERY_MODE_WHEN_IDLE,
	}); err != nil || !res.GetAccepted() {
		t.Fatalf("deliver turn 2: res=%v err=%v", res, err)
	}
	s.emitTurn("t2", pb.ControlEventKind_CONTROL_EVENT_KIND_TURN_STARTED, pb.RunState_RUN_STATE_RUNNING)
	awaitSlotCondition(t, "turn 2 generating", func() bool {
		info, err := k.GetRun(ctx, "run-close-guard")
		return err == nil && info.GetActivity().GetPhase() == pb.SessionPhase_SESSION_PHASE_GENERATING
	})

	res, err := k.CloseRun(ctx, "run-close-guard", "cmd-close-busy", "idle close")
	if err == nil && res.GetAccepted() {
		info, _ := k.GetRun(ctx, "run-close-guard")
		t.Fatalf("CloseRun accepted and terminated actively generating turn 2 (resulting state=%s); must reject non-idle run", info.GetState())
	}
}

// Reproduces P1 finding #4 (graceful shutdown side):
// A cleanly completed idle resident run (Turn 1 SUCCEEDED, turnIdle, no pending
// turns or interactions) should close as RUN_STATE_SUCCEEDED on daemon Shutdown,
// not RUN_STATE_CANCELLED (which blocks child follow-up eligibility after restart).
func TestIdleSlotBoundary_ShutdownPreservesCompletedStateForIdleRun(t *testing.T) {
	ctx := t.Context()
	dbPath := filepath.Join(t.TempDir(), "state.db")
	drv := &slotAuditDriver{}
	st, err := sqlite.Open(ctx, dbPath)
	if err != nil {
		t.Fatalf("open sqlite: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })
	runtimes := spi.NewRuntimeRegistry()
	runtimes.MustRegister(drv)
	k := core.NewKernel(runtimes, nil, st, events.NewBus())
	k.SetHybridPolicy(core.HybridPolicy{MaxConcurrentRuns: 2})

	if _, err := k.StartRun(ctx, &pb.RunSpec{
		RunId: "run-idle-shutdown", SessionId: "sess-is", RuntimeId: drv.ID(), Prompt: "finish cleanly",
	}, 0); err != nil {
		t.Fatalf("start run: %v", err)
	}
	s := drv.session("run-idle-shutdown")
	s.emitTurn("t1", pb.ControlEventKind_CONTROL_EVENT_KIND_TURN_STARTED, pb.RunState_RUN_STATE_RUNNING)
	s.emitTurn("t1", pb.ControlEventKind_CONTROL_EVENT_KIND_TURN_ENDED, pb.RunState_RUN_STATE_SUCCEEDED)
	awaitSlotCondition(t, "run idle before shutdown", func() bool { return k.ActiveRunCount() == 0 })

	shutCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	if err := k.Shutdown(shutCtx); err != nil {
		t.Fatalf("shutdown: %v", err)
	}

	info, err := k.GetRun(ctx, "run-idle-shutdown")
	if err != nil {
		t.Fatalf("GetRun after shutdown: %v", err)
	}
	if info.GetState() != pb.RunState_RUN_STATE_SUCCEEDED {
		t.Fatalf("graceful shutdown persisted idle completed run as %s (failure=%v); want RUN_STATE_SUCCEEDED",
			info.GetState(), info.GetFailure())
	}
	if info.GetNativeSessionHandle() != "native-run-idle-shutdown" {
		t.Fatalf("native handle lost on shutdown: %q", info.GetNativeSessionHandle())
	}
}

// Verifies crash-restart recovery boundary:
// After ReconcileInterruptedRuns on a fresh Kernel opening the same SQLite DB,
// ActiveRunCount starts at 0, a new run can immediately be admitted under
// MaxConcurrentRuns = 1, and reconciled runs retain their native handle.
func TestIdleSlotBoundary_RestartReconciliationClearsSlotsAndAdmitsNewRun(t *testing.T) {
	ctx := t.Context()
	dbPath := filepath.Join(t.TempDir(), "state.db")

	// Simulate a previous daemon process leaving a RUNNING row with completed Turn 1 in SQLite.
	st1, err := sqlite.Open(ctx, dbPath)
	if err != nil {
		t.Fatalf("open sqlite #1: %v", err)
	}
	now := time.Now().UTC()
	if err := st1.CreateEventStream(ctx, "stream-crashed-idle", "", "run-crashed-idle", "sess-crashed-idle"); err != nil {
		t.Fatalf("create stream: %v", err)
	}
	if err := st1.UpsertRun(ctx, spi.RunRecord{
		RunID: "run-crashed-idle", SessionID: "sess-crashed-idle", RuntimeID: "slot-audit-driver",
		StreamID: "stream-crashed-idle", State: pb.RunState_RUN_STATE_RUNNING,
		NativeSessionHandle: "native-crashed-idle", StartedAt: now, UpdatedAt: now,
	}); err != nil {
		t.Fatalf("upsert run: %v", err)
	}
	if err := st1.AppendRecord(ctx, &pb.RecordEnvelope{
		RunId: "run-crashed-idle", SessionId: "sess-crashed-idle", StreamId: "stream-crashed-idle", Seq: 1,
		Payload: &pb.RecordEnvelope_ControlEvent{ControlEvent: &pb.ControlEvent{
			Kind: pb.ControlEventKind_CONTROL_EVENT_KIND_TURN_STARTED,
		}},
	}); err != nil {
		t.Fatalf("append turn started: %v", err)
	}
	if err := st1.AppendRecord(ctx, &pb.RecordEnvelope{
		RunId: "run-crashed-idle", SessionId: "sess-crashed-idle", StreamId: "stream-crashed-idle", Seq: 2,
		Payload: &pb.RecordEnvelope_ControlEvent{ControlEvent: &pb.ControlEvent{
			Kind: pb.ControlEventKind_CONTROL_EVENT_KIND_TURN_ENDED, RunState: pb.RunState_RUN_STATE_SUCCEEDED,
		}},
	}); err != nil {
		t.Fatalf("append turn ended: %v", err)
	}
	if err := st1.Close(); err != nil {
		t.Fatalf("close sqlite #1: %v", err)
	}

	drv := &slotAuditDriver{}
	k2, _ := newSlotAuditKernel(t, dbPath, drv, core.HybridPolicy{MaxConcurrentRuns: 1})
	reconciled, err := k2.ReconcileInterruptedRuns(ctx)
	if err != nil || reconciled != 1 {
		t.Fatalf("ReconcileInterruptedRuns = %d, %v; want 1, nil", reconciled, err)
	}
	if got := k2.ActiveRunCount(); got != 0 {
		t.Fatalf("ActiveRunCount after reconciliation = %d; want 0", got)
	}
	recRun, err := k2.GetRun(ctx, "run-crashed-idle")
	if err != nil {
		t.Fatalf("GetRun reconciled: %v", err)
	}
	if recRun.GetNativeSessionHandle() != "native-crashed-idle" {
		t.Fatalf("reconciled native handle = %q; want native-crashed-idle", recRun.GetNativeSessionHandle())
	}
	if recRun.GetRecoveryHandoff().GetClassification() != pb.RecoveryClassification_RECOVERY_CLASSIFICATION_RESUMABLE_SESSION {
		t.Fatalf("reconciled classification = %s; want RESUMABLE_SESSION", recRun.GetRecoveryHandoff().GetClassification())
	}

	// New run must be immediately admitted under MaxConcurrentRuns = 1.
	if _, err := k2.StartRun(ctx, &pb.RunSpec{
		RunId: "run-after-restart", SessionId: "sess-after-restart", RuntimeId: drv.ID(), Prompt: "fresh run",
	}, 0); err != nil {
		t.Fatalf("StartRun after restart reconciliation failed: %v", err)
	}
	if got := k2.ActiveRunCount(); got != 1 {
		t.Fatalf("ActiveRunCount after starting fresh run = %d; want 1", got)
	}
}
