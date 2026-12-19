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

type idleSlotDriver struct {
	mu       sync.Mutex
	sessions map[string]*idleSlotSession
	onClose  func(runID string)
}

func (d *idleSlotDriver) ID() string                { return "idle-slot-test" }
func (d *idleSlotDriver) Family() pb.ProtocolFamily { return pb.ProtocolFamily_PROTOCOL_FAMILY_ACP }
func (d *idleSlotDriver) Source() string            { return "test" }
func (d *idleSlotDriver) Probe(_ context.Context, _ pb.ProbeLevel) (*pb.RuntimeDescriptor, error) {
	return &pb.RuntimeDescriptor{
		RuntimeId: d.ID(), Installed: true,
		Capabilities: &pb.RuntimeCapabilities{SupportsResume: true, SupportsSteer: true},
	}, nil
}

func (d *idleSlotDriver) OpenSession(_ context.Context, req spi.OpenRequest) (spi.RuntimeSession, error) {
	runID := req.Spec.GetRunId()
	s := &idleSlotSession{
		runID:    runID,
		streamID: "stream-" + runID,
		handle:   "native-" + runID,
		events:   make(chan *pb.RecordEnvelope, 64),
		closed:   make(chan struct{}),
		onClose:  d.onClose,
	}
	d.mu.Lock()
	if d.sessions == nil {
		d.sessions = make(map[string]*idleSlotSession)
	}
	d.sessions[runID] = s
	d.mu.Unlock()
	return s, nil
}

func (d *idleSlotDriver) session(runID string) *idleSlotSession {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.sessions[runID]
}

type idleSlotSession struct {
	runID         string
	streamID      string
	handle        string
	events        chan *pb.RecordEnvelope
	closed        chan struct{}
	onClose       func(runID string)
	deliverCalls  atomic.Int32
	modelCalls    atomic.Int32
	deliverStatus pb.DeliveryStatus
}

func (s *idleSlotSession) StreamID() string            { return s.streamID }
func (s *idleSlotSession) NativeSessionHandle() string { return s.handle }
func (s *idleSlotSession) EffectiveCapabilities() *pb.RuntimeCapabilities {
	return &pb.RuntimeCapabilities{SupportsResume: true, SupportsSteer: true}
}
func (s *idleSlotSession) Events() <-chan *pb.RecordEnvelope      { return s.events }
func (s *idleSlotSession) Abort(context.Context, string) error    { return nil }
func (s *idleSlotSession) Withdraw(context.Context, string) error { return nil }
func (s *idleSlotSession) AnswerInteraction(context.Context, *pb.AnswerInteractionCommand) error {
	return nil
}

func (s *idleSlotSession) Deliver(_ context.Context, _ string, _ *pb.ActorRef, cmd *pb.DeliverInputCommand) (*pb.CommandResult, error) {
	s.deliverCalls.Add(1)
	status := s.deliverStatus
	if status == pb.DeliveryStatus_DELIVERY_STATUS_UNSPECIFIED {
		status = pb.DeliveryStatus_DELIVERY_STATUS_STARTED
		if cmd.GetMode() == pb.DeliveryMode_DELIVERY_MODE_AFTER_TURN {
			status = pb.DeliveryStatus_DELIVERY_STATUS_QUEUED_NATIVE
		}
	}
	return &pb.CommandResult{Accepted: true, DeliveryStatus: status}, nil
}

func (s *idleSlotSession) DeliverModelInput(_ context.Context, _ string, _ *pb.ActorRef, _ *pb.DeliverInputCommand, _ *pb.TurnModelOptions) (*pb.CommandResult, error) {
	s.modelCalls.Add(1)
	return &pb.CommandResult{Accepted: true, DeliveryStatus: pb.DeliveryStatus_DELIVERY_STATUS_STARTED}, nil
}

func (s *idleSlotSession) Close(context.Context, bool) pb.CleanupState {
	if s.onClose != nil {
		s.onClose(s.runID)
	}
	select {
	case <-s.closed:
	default:
		close(s.closed)
		close(s.events)
	}
	return pb.CleanupState_CLEANUP_STATE_CONFIRMED
}

func (s *idleSlotSession) emitTurnStart(turnID string) {
	s.events <- &pb.RecordEnvelope{
		TurnId: turnID,
		Payload: &pb.RecordEnvelope_ControlEvent{ControlEvent: &pb.ControlEvent{
			Kind: pb.ControlEventKind_CONTROL_EVENT_KIND_TURN_STARTED,
		}},
	}
}

func (s *idleSlotSession) emitTurnEnd(turnID string, state pb.RunState) {
	s.events <- &pb.RecordEnvelope{
		TurnId: turnID,
		Payload: &pb.RecordEnvelope_ControlEvent{ControlEvent: &pb.ControlEvent{
			Kind: pb.ControlEventKind_CONTROL_EVENT_KIND_TURN_ENDED, RunState: state,
		}},
	}
}

func openIdleSlotKernel(t *testing.T, drv *idleSlotDriver, maxConcurrent int) *core.Kernel {
	t.Helper()
	st, err := sqlite.Open(t.Context(), filepath.Join(t.TempDir(), "state.db"))
	if err != nil {
		t.Fatalf("open sqlite: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })
	runtimes := spi.NewRuntimeRegistry()
	runtimes.MustRegister(drv)
	k := core.NewKernel(runtimes, nil, st, events.NewBus())
	k.SetHybridPolicy(core.HybridPolicy{MaxConcurrentRuns: maxConcurrent})
	t.Cleanup(func() {
		shutCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		_ = k.Shutdown(shutCtx)
	})
	return k
}

func waitUntil(t *testing.T, desc string, cond func() bool) {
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

func requireMaxConcurrentRejected(t *testing.T, err error) {
	t.Helper()
	var pe *core.PolicyError
	if !errors.As(err, &pe) || pe.Code != pb.FailureCode_FAILURE_CODE_POLICY_REJECTED {
		t.Fatalf("expected policy rejection, got %v", err)
	}
}

func TestIdleSessionSlotReleaseFollowUpAndIdempotencyRace(t *testing.T) {
	ctx := t.Context()
	drv := &idleSlotDriver{}
	k := openIdleSlotKernel(t, drv, 1)

	if _, err := k.StartRun(ctx, &pb.RunSpec{
		RunId: "run-1", SessionId: "sess-1", RuntimeId: drv.ID(), Prompt: "first turn",
	}, 0); err != nil {
		t.Fatalf("start run-1: %v", err)
	}
	s1 := drv.session("run-1")
	if got := k.ActiveRunCount(); got != 1 {
		t.Fatalf("opening turn active count = %d, want 1", got)
	}
	_, err := k.StartRun(ctx, &pb.RunSpec{RunId: "blocked-open", RuntimeId: drv.ID(), Prompt: "x"}, 0)
	requireMaxConcurrentRejected(t, err)

	s1.emitTurnStart("t1")
	waitUntil(t, "run-1 generating", func() bool {
		info, err := k.GetRun(ctx, "run-1")
		return err == nil && info.GetActivity().GetPhase() == pb.SessionPhase_SESSION_PHASE_GENERATING
	})
	_, err = k.StartRun(ctx, &pb.RunSpec{RunId: "blocked-gen", RuntimeId: drv.ID(), Prompt: "x"}, 0)
	requireMaxConcurrentRejected(t, err)

	s1.emitTurnEnd("t1", pb.RunState_RUN_STATE_SUCCEEDED)
	waitUntil(t, "run-1 idle and slot released", func() bool {
		info, err := k.GetRun(ctx, "run-1")
		return err == nil && info.GetActivity().GetPhase() == pb.SessionPhase_SESSION_PHASE_IDLE && k.ActiveRunCount() == 0
	})

	// Admitting run-2 while run-1 is idle must succeed without erasing run-1.
	if _, err := k.StartRun(ctx, &pb.RunSpec{
		RunId: "run-2", SessionId: "sess-2", RuntimeId: drv.ID(), Prompt: "second session",
	}, 0); err != nil {
		t.Fatalf("start run-2 while run-1 idle: %v", err)
	}
	s2 := drv.session("run-2")
	if got := k.ActiveRunCount(); got != 1 {
		t.Fatalf("active count with run-1 idle and run-2 opening = %d, want 1", got)
	}

	// Waking idle run-1 while run-2 holds the sole slot (MaxConcurrentRuns=1)
	// must fail with PolicyError without calling the driver or poisoning command_id.
	s1.deliverStatus = pb.DeliveryStatus_DELIVERY_STATUS_STARTED
	if res, deliverErr := k.DeliverInput(ctx, "run-1", "cmd-followup-1", nil, &pb.DeliverInputCommand{
		InputId: "in-followup-1", Content: "continue run-1", Mode: pb.DeliveryMode_DELIVERY_MODE_WHEN_IDLE,
	}); deliverErr == nil || res != nil {
		t.Fatalf("expected capacity rejection waking run-1 while run-2 active, got res=%v err=%v", res, deliverErr)
	} else {
		requireMaxConcurrentRejected(t, deliverErr)
	}
	if calls := s1.deliverCalls.Load(); calls != 0 {
		t.Fatalf("driver called despite capacity rejection: %d", calls)
	}
	if got := k.ActiveRunCount(); got != 1 {
		t.Fatalf("active count after rejected wakeup = %d, want 1", got)
	}

	// Finish run-2 so the slot frees up, then race concurrent readers and
	// duplicate follow-up retries with the exact same command_id.
	s2.emitTurnStart("t1")
	s2.emitTurnEnd("t1", pb.RunState_RUN_STATE_SUCCEEDED)
	waitUntil(t, "run-2 idle and slot free", func() bool { return k.ActiveRunCount() == 0 })

	var wg sync.WaitGroup
	stopReaders := make(chan struct{})
	for range 4 {
		wg.Go(func() {
			for {
				select {
				case <-stopReaders:
					return
				default:
					_ = k.ActiveRunCount()
					_, _ = k.GetRun(ctx, "run-1")
					_, _ = k.GetRun(ctx, "run-2")
				}
			}
		})
	}

	results := make(chan *pb.CommandResult, 4)
	errs := make(chan error, 4)
	for range 4 {
		wg.Go(func() {
			res, deliverErr := k.DeliverInput(ctx, "run-1", "cmd-followup-1", nil, &pb.DeliverInputCommand{
				InputId: "in-followup-1", Content: "continue run-1", Mode: pb.DeliveryMode_DELIVERY_MODE_WHEN_IDLE,
			})
			results <- res
			errs <- deliverErr
		})
	}
	for range 4 {
		if deliverErr := <-errs; deliverErr != nil {
			t.Fatalf("concurrent DeliverInput retry err: %v", deliverErr)
		}
		if res := <-results; !res.GetAccepted() {
			t.Fatalf("concurrent DeliverInput not accepted: %v", res)
		}
	}
	if calls := s1.deliverCalls.Load(); calls != 1 {
		t.Fatalf("idempotent follow-up called driver %d times, want 1", calls)
	}
	if got := k.ActiveRunCount(); got != 1 {
		t.Fatalf("active count after waking run-1 = %d, want 1", got)
	}
	// Replaying the already-persisted command_id while full must return the
	// cached receipt without triggering admission rejection.
	if res, replayErr := k.DeliverInput(ctx, "run-1", "cmd-followup-1", nil, &pb.DeliverInputCommand{
		InputId: "in-followup-1", Content: "continue run-1", Mode: pb.DeliveryMode_DELIVERY_MODE_WHEN_IDLE,
	}); replayErr != nil || !res.GetAccepted() {
		t.Fatalf("idempotent replay while full failed: res=%v err=%v", res, replayErr)
	}
	if calls := s1.deliverCalls.Load(); calls != 1 {
		t.Fatalf("idempotent replay called driver again: %d", calls)
	}

	// Finish run-1's follow-up turn and ensure slot count returns to 0.
	s1.emitTurnStart("t2")
	s1.emitTurnEnd("t2", pb.RunState_RUN_STATE_SUCCEEDED)
	waitUntil(t, "both idle", func() bool { return k.ActiveRunCount() == 0 })

	close(stopReaders)
	wg.Wait()

	info, err := k.GetRun(ctx, "run-1")
	if err != nil || info.GetNativeSessionHandle() != "native-run-1" || info.GetState() != pb.RunState_RUN_STATE_RUNNING {
		t.Fatalf("run-1 state corrupted: %v, %v", info, err)
	}
	if _, err := k.CloseRun(ctx, "run-1", "cmd-close-1", "done"); err != nil {
		t.Fatalf("close run-1: %v", err)
	}
	if _, err := k.CloseRun(ctx, "run-2", "cmd-close-2", "done"); err != nil {
		t.Fatalf("close run-2: %v", err)
	}
	waitUntil(t, "run-1 terminal", func() bool {
		got, err := k.GetRun(ctx, "run-1")
		return err == nil && got.GetState() == pb.RunState_RUN_STATE_SUCCEEDED && got.GetNativeSessionHandle() == "native-run-1"
	})
}

func TestWaitingInteractionQueuedInputAndStoppingKeepSlotOccupied(t *testing.T) {
	t.Run("waiting_interaction", func(t *testing.T) {
		ctx := t.Context()
		drv := &idleSlotDriver{}
		k := openIdleSlotKernel(t, drv, 1)

		if _, err := k.StartRun(ctx, &pb.RunSpec{
			RunId: "run-wait", SessionId: "sess-wait", RuntimeId: drv.ID(), Prompt: "ask",
		}, 0); err != nil {
			t.Fatal(err)
		}
		s := drv.session("run-wait")
		s.emitTurnStart("t1")
		s.events <- &pb.RecordEnvelope{
			TurnId: "t1",
			Payload: &pb.RecordEnvelope_ControlEvent{ControlEvent: &pb.ControlEvent{
				Kind:        pb.ControlEventKind_CONTROL_EVENT_KIND_INTERACTION_REQUESTED,
				Interaction: &pb.InteractionRequest{RequestId: "req-1", Kind: "approval", Prompt: "ok?"},
			}},
		}
		waitUntil(t, "waiting approval", func() bool {
			info, err := k.GetRun(ctx, "run-wait")
			return err == nil && info.GetActivity().GetPhase() == pb.SessionPhase_SESSION_PHASE_WAITING_APPROVAL
		})
		// Even if TURN_ENDED races before interaction resolution, slot must stay occupied.
		s.emitTurnEnd("t1", pb.RunState_RUN_STATE_SUCCEEDED)
		time.Sleep(30 * time.Millisecond)
		if got := k.ActiveRunCount(); got != 1 {
			t.Fatalf("waiting interaction active count = %d, want 1", got)
		}
		_, err := k.StartRun(ctx, &pb.RunSpec{RunId: "blocked-wait", RuntimeId: drv.ID(), Prompt: "x"}, 0)
		requireMaxConcurrentRejected(t, err)

		res, err := k.AnswerInteraction(ctx, "run-wait", "cmd-ans-1", nil, &pb.AnswerInteractionCommand{
			RequestId: "req-1", Approved: true,
		})
		if err != nil || !res.GetAccepted() {
			t.Fatalf("answer interaction: %v, %v", res, err)
		}
		waitUntil(t, "slot released after resolution", func() bool { return k.ActiveRunCount() == 0 })
	})

	t.Run("queued_input", func(t *testing.T) {
		ctx := t.Context()
		drv := &idleSlotDriver{}
		k := openIdleSlotKernel(t, drv, 1)

		if _, err := k.StartRun(ctx, &pb.RunSpec{
			RunId: "run-q", SessionId: "sess-q", RuntimeId: drv.ID(), Prompt: "first",
		}, 0); err != nil {
			t.Fatal(err)
		}
		s := drv.session("run-q")
		s.emitTurnStart("t1")
		waitUntil(t, "generating", func() bool {
			info, err := k.GetRun(ctx, "run-q")
			return err == nil && info.GetActivity().GetPhase() == pb.SessionPhase_SESSION_PHASE_GENERATING
		})
		res, err := k.DeliverInput(ctx, "run-q", "cmd-q1", nil, &pb.DeliverInputCommand{
			InputId: "in-q1", Content: "queued follow-up", Mode: pb.DeliveryMode_DELIVERY_MODE_AFTER_TURN,
		})
		if err != nil || !res.GetAccepted() {
			t.Fatalf("queue follow-up: %v, %v", res, err)
		}
		s.emitTurnEnd("t1", pb.RunState_RUN_STATE_SUCCEEDED)
		time.Sleep(30 * time.Millisecond)
		if got := k.ActiveRunCount(); got != 1 {
			t.Fatalf("queued turn active count = %d, want 1", got)
		}
		_, err = k.StartRun(ctx, &pb.RunSpec{RunId: "blocked-q", RuntimeId: drv.ID(), Prompt: "x"}, 0)
		requireMaxConcurrentRejected(t, err)

		s.emitTurnStart("t2")
		s.emitTurnEnd("t2", pb.RunState_RUN_STATE_SUCCEEDED)
		waitUntil(t, "slot released after queued turn", func() bool { return k.ActiveRunCount() == 0 })
	})

	t.Run("stopping_run", func(t *testing.T) {
		ctx := t.Context()
		enteredClose := make(chan struct{})
		releaseClose := make(chan struct{})
		drv := &idleSlotDriver{onClose: func(runID string) {
			if runID == "run-stop" {
				close(enteredClose)
				<-releaseClose
			}
		}}
		k := openIdleSlotKernel(t, drv, 1)

		if _, err := k.StartRun(ctx, &pb.RunSpec{
			RunId: "run-stop", SessionId: "sess-stop", RuntimeId: drv.ID(), Prompt: "first",
		}, 0); err != nil {
			t.Fatal(err)
		}
		s := drv.session("run-stop")
		s.emitTurnStart("t1")
		s.emitTurnEnd("t1", pb.RunState_RUN_STATE_SUCCEEDED)
		waitUntil(t, "idle before close", func() bool { return k.ActiveRunCount() == 0 })

		closeDone := make(chan error, 1)
		go func() {
			_, err := k.CloseRun(ctx, "run-stop", "cmd-stop", "graceful close")
			closeDone <- err
		}()
		select {
		case <-enteredClose:
		case <-time.After(3 * time.Second):
			t.Fatal("driver Close was not entered")
		}
		if got := k.ActiveRunCount(); got != 1 {
			t.Fatalf("stopping run active count = %d, want 1", got)
		}
		_, err := k.StartRun(ctx, &pb.RunSpec{RunId: "blocked-stop", RuntimeId: drv.ID(), Prompt: "x"}, 0)
		requireMaxConcurrentRejected(t, err)

		close(releaseClose)
		if err := <-closeDone; err != nil {
			t.Fatalf("CloseRun: %v", err)
		}
		if got := k.ActiveRunCount(); got != 0 {
			t.Fatalf("active count after close = %d, want 0", got)
		}
	})
}

func TestRemoteLeaseTurnEmptyOpenToolsAndSubagentsKeepSlotOccupiedRace(t *testing.T) {
	t.Run("remote_leased_run_with_concurrent_lease_renewal", func(t *testing.T) {
		ctx := t.Context()
		drv := &idleSlotDriver{}
		k := openIdleSlotKernel(t, drv, 1)
		k.SetHybridPolicy(core.HybridPolicy{MaxConcurrentRuns: 1, MaxRemoteConcurrentRuns: 1})

		if _, err := k.StartRun(ctx, &pb.RunSpec{
			RunId: "remote-1", SessionId: "remote-sess-1", RuntimeId: drv.ID(), Prompt: "remote task",
		}, 1); err != nil {
			t.Fatalf("start remote-1: %v", err)
		}
		s := drv.session("remote-1")
		s.emitTurnStart("t1")
		s.emitTurnEnd("t1", pb.RunState_RUN_STATE_SUCCEEDED)
		waitUntil(t, "remote-1 idle phase", func() bool {
			info, err := k.GetRun(ctx, "remote-1")
			return err == nil && info.GetActivity().GetPhase() == pb.SessionPhase_SESSION_PHASE_IDLE
		})

		// Race concurrent lease epoch renewals against slot count queries and admission probes.
		stop := make(chan struct{})
		var wg sync.WaitGroup
		wg.Go(func() {
			for epoch := int64(1); ; epoch++ {
				select {
				case <-stop:
					return
				default:
					_ = k.UpdateLeaseEpoch(ctx, "remote-1", epoch, epoch+1)
				}
			}
		})
		for range 3 {
			wg.Go(func() {
				held := map[string]struct{}{"remote-1": {}}
				for {
					select {
					case <-stop:
						return
					default:
						if got := k.ActiveRunCount(); got != 1 {
							t.Errorf("leased remote run ActiveRunCount = %d, want 1", got)
							return
						}
						if got := k.ActiveRunCountIncluding(held); got != 1 {
							t.Errorf("leased remote run ActiveRunCountIncluding = %d, want 1", got)
							return
						}
					}
				}
			})
		}

		for i := range 5 {
			_, localErr := k.StartRun(ctx, &pb.RunSpec{RunId: "blocked-local", RuntimeId: drv.ID(), Prompt: "x"}, 0)
			requireMaxConcurrentRejected(t, localErr)
			_, remoteErr := k.StartRun(ctx, &pb.RunSpec{RunId: "blocked-remote", RuntimeId: drv.ID(), Prompt: "x"}, int64(i+1))
			requireMaxConcurrentRejected(t, remoteErr)
		}
		close(stop)
		wg.Wait()

		if err := k.FenceRun(ctx, "remote-1"); err != nil {
			t.Fatalf("fence remote-1: %v", err)
		}
		if got := k.ActiveRunCount(); got != 0 {
			t.Fatalf("active count after fence = %d, want 0", got)
		}
		if _, err := k.StartRun(ctx, &pb.RunSpec{
			RunId: "after-fence", SessionId: "sess-after", RuntimeId: drv.ID(), Prompt: "ok",
		}, 0); err != nil {
			t.Fatalf("start run after remote fence: %v", err)
		}
	})

	t.Run("turnEmpty_occupies_slot_until_first_turn_completes", func(t *testing.T) {
		ctx := t.Context()
		drv := &idleSlotDriver{}
		k := openIdleSlotKernel(t, drv, 1)

		if _, err := k.StartRun(ctx, &pb.RunSpec{
			RunId: "run-empty", SessionId: "sess-empty", RuntimeId: drv.ID(),
		}, 0); err != nil {
			t.Fatalf("start empty run: %v", err)
		}
		if got := k.ActiveRunCount(); got != 1 {
			t.Fatalf("turnEmpty active count = %d, want 1", got)
		}
		_, err := k.StartRun(ctx, &pb.RunSpec{RunId: "blocked-empty", RuntimeId: drv.ID(), Prompt: "x"}, 0)
		requireMaxConcurrentRejected(t, err)

		res, err := k.DeliverInput(ctx, "run-empty", "cmd-first", nil, &pb.DeliverInputCommand{
			InputId: "in-first", Content: "first turn", Mode: pb.DeliveryMode_DELIVERY_MODE_WHEN_IDLE,
		})
		if err != nil || !res.GetAccepted() {
			t.Fatalf("deliver first turn: %v, %v", res, err)
		}
		s := drv.session("run-empty")
		s.emitTurnStart("t1")
		s.emitTurnEnd("t1", pb.RunState_RUN_STATE_SUCCEEDED)
		waitUntil(t, "slot released after first turn", func() bool { return k.ActiveRunCount() == 0 })

		if _, err := k.StartRun(ctx, &pb.RunSpec{
			RunId: "admitted-after-first-turn", SessionId: "sess-next", RuntimeId: drv.ID(), Prompt: "next",
		}, 0); err != nil {
			t.Fatalf("admit run after first turn completed: %v", err)
		}
	})

	t.Run("open_tool_calls_keep_slot_occupied_across_turn_end", func(t *testing.T) {
		ctx := t.Context()
		drv := &idleSlotDriver{}
		k := openIdleSlotKernel(t, drv, 1)

		if _, err := k.StartRun(ctx, &pb.RunSpec{
			RunId: "run-tool", SessionId: "sess-tool", RuntimeId: drv.ID(), Prompt: "use tool",
		}, 0); err != nil {
			t.Fatalf("start run-tool: %v", err)
		}
		s := drv.session("run-tool")
		s.emitTurnStart("t1")
		s.events <- &pb.RecordEnvelope{
			TurnId: "t1",
			Payload: &pb.RecordEnvelope_SemanticEvent{SemanticEvent: &pb.SemanticEvent{
				Kind: pb.SemanticEventKind_SEMANTIC_EVENT_KIND_TOOL_CALL_STARTED, ToolCallId: "tc-1",
			}},
		}
		s.events <- &pb.RecordEnvelope{
			TurnId: "t1",
			Payload: &pb.RecordEnvelope_SemanticEvent{SemanticEvent: &pb.SemanticEvent{
				Kind: pb.SemanticEventKind_SEMANTIC_EVENT_KIND_TOOL_CALL_STARTED,
			}},
		}
		s.emitTurnEnd("t1", pb.RunState_RUN_STATE_SUCCEEDED)
		waitUntil(t, "run-tool turn idle", func() bool {
			info, err := k.GetRun(ctx, "run-tool")
			return err == nil && info.GetActivity().GetPhase() == pb.SessionPhase_SESSION_PHASE_IDLE
		})
		if got := k.ActiveRunCount(); got != 1 {
			t.Fatalf("open tool calls active count = %d, want 1", got)
		}
		_, err := k.StartRun(ctx, &pb.RunSpec{RunId: "blocked-tool", RuntimeId: drv.ID(), Prompt: "x"}, 0)
		requireMaxConcurrentRejected(t, err)

		// Closing only one tool leaves the anonymous tool open.
		s.events <- &pb.RecordEnvelope{
			TurnId: "t1",
			Payload: &pb.RecordEnvelope_SemanticEvent{SemanticEvent: &pb.SemanticEvent{
				Kind: pb.SemanticEventKind_SEMANTIC_EVENT_KIND_TOOL_CALL_COMPLETED, ToolCallId: "tc-1",
			}},
		}
		time.Sleep(30 * time.Millisecond)
		if got := k.ActiveRunCount(); got != 1 {
			t.Fatalf("anonymous open tool active count = %d, want 1", got)
		}

		s.events <- &pb.RecordEnvelope{
			TurnId: "t1",
			Payload: &pb.RecordEnvelope_SemanticEvent{SemanticEvent: &pb.SemanticEvent{
				Kind: pb.SemanticEventKind_SEMANTIC_EVENT_KIND_TOOL_CALL_COMPLETED,
			}},
		}
		waitUntil(t, "slot released after all tools completed", func() bool { return k.ActiveRunCount() == 0 })
	})

	t.Run("active_subagent_turn_keeps_slot_occupied_across_root_turn_end", func(t *testing.T) {
		ctx := t.Context()
		drv := &idleSlotDriver{}
		k := openIdleSlotKernel(t, drv, 1)

		if _, err := k.StartRun(ctx, &pb.RunSpec{
			RunId: "run-sub", SessionId: "sess-sub", RuntimeId: drv.ID(), Prompt: "spawn child",
		}, 0); err != nil {
			t.Fatalf("start run-sub: %v", err)
		}
		s := drv.session("run-sub")
		s.emitTurnStart("t1")
		s.events <- &pb.RecordEnvelope{
			TurnId:    "child-t1",
			AgentPath: []string{"child-1"},
			Payload: &pb.RecordEnvelope_ControlEvent{ControlEvent: &pb.ControlEvent{
				Kind: pb.ControlEventKind_CONTROL_EVENT_KIND_TURN_STARTED,
			}},
		}
		s.events <- &pb.RecordEnvelope{
			TurnId:    "grandchild-t1",
			AgentPath: []string{"child-2", "leaf"},
			Payload: &pb.RecordEnvelope_ControlEvent{ControlEvent: &pb.ControlEvent{
				Kind: pb.ControlEventKind_CONTROL_EVENT_KIND_TURN_STARTED,
			}},
		}
		s.emitTurnEnd("t1", pb.RunState_RUN_STATE_SUCCEEDED)
		waitUntil(t, "run-sub root turn idle", func() bool {
			info, err := k.GetRun(ctx, "run-sub")
			return err == nil && info.GetActivity().GetPhase() == pb.SessionPhase_SESSION_PHASE_IDLE
		})
		if got := k.ActiveRunCount(); got != 1 {
			t.Fatalf("active subagents active count = %d, want 1", got)
		}
		_, err := k.StartRun(ctx, &pb.RunSpec{RunId: "blocked-sub", RuntimeId: drv.ID(), Prompt: "x"}, 0)
		requireMaxConcurrentRejected(t, err)

		// Finish first subagent; nested child-2/leaf still occupies the slot.
		s.events <- &pb.RecordEnvelope{
			TurnId:    "child-t1",
			AgentPath: []string{"child-1"},
			Payload: &pb.RecordEnvelope_ControlEvent{ControlEvent: &pb.ControlEvent{
				Kind: pb.ControlEventKind_CONTROL_EVENT_KIND_TURN_ENDED, RunState: pb.RunState_RUN_STATE_SUCCEEDED,
			}},
		}
		time.Sleep(30 * time.Millisecond)
		if got := k.ActiveRunCount(); got != 1 {
			t.Fatalf("remaining nested subagent active count = %d, want 1", got)
		}

		// Ancestor child-2 RUNTIME_ENDED clears descendant child-2/leaf as well.
		s.events <- &pb.RecordEnvelope{
			AgentPath: []string{"child-2"},
			Payload: &pb.RecordEnvelope_ControlEvent{ControlEvent: &pb.ControlEvent{
				Kind: pb.ControlEventKind_CONTROL_EVENT_KIND_RUNTIME_ENDED, RunState: pb.RunState_RUN_STATE_SUCCEEDED,
			}},
		}
		waitUntil(t, "slot released after subagents finished", func() bool { return k.ActiveRunCount() == 0 })
	})
}

func TestSharedAdmissionRaceBetweenStartRunDeliverInputAndDeliverModelInput(t *testing.T) {
	ctx := t.Context()
	drv := &idleSlotDriver{}
	k := openIdleSlotKernel(t, drv, 2)

	// Bring two local runs to turnIdle so both are ready to wake up.
	for _, id := range []string{"idle-deliver", "idle-model"} {
		if _, err := k.StartRun(ctx, &pb.RunSpec{
			RunId: id, SessionId: "sess-" + id, RuntimeId: drv.ID(), Prompt: "turn 1",
		}, 0); err != nil {
			t.Fatalf("start %s: %v", id, err)
		}
		s := drv.session(id)
		s.emitTurnStart("t1")
		s.emitTurnEnd("t1", pb.RunState_RUN_STATE_SUCCEEDED)
	}
	waitUntil(t, "both runs idle", func() bool { return k.ActiveRunCount() == 0 })

	// Enforce a single shared slot and race StartRun, DeliverInput, and DeliverModelInput.
	k.SetMaxConcurrentRuns(1)
	startGate := make(chan struct{})
	type raceOutcome struct {
		kind string
		err  error
	}
	outcomes := make(chan raceOutcome, 3)
	var wg sync.WaitGroup
	wg.Go(func() {
		<-startGate
		_, err := k.StartRun(ctx, &pb.RunSpec{
			RunId: "race-start", SessionId: "sess-race-start", RuntimeId: drv.ID(), Prompt: "new run",
		}, 0)
		outcomes <- raceOutcome{kind: "start", err: err}
	})
	wg.Go(func() {
		<-startGate
		_, err := k.DeliverInput(ctx, "idle-deliver", "cmd-race-deliver", nil, &pb.DeliverInputCommand{
			InputId: "in-race-deliver", Content: "wake deliver", Mode: pb.DeliveryMode_DELIVERY_MODE_WHEN_IDLE,
		})
		outcomes <- raceOutcome{kind: "deliver", err: err}
	})
	wg.Go(func() {
		<-startGate
		_, err := k.DeliverModelInput(ctx, "idle-model", "cmd-race-model", nil,
			&pb.DeliverInputCommand{InputId: "in-race-model", Content: "wake model", Mode: pb.DeliveryMode_DELIVERY_MODE_WHEN_IDLE},
			&pb.TurnModelOptions{Model: "model-next"},
		)
		outcomes <- raceOutcome{kind: "model", err: err}
	})
	close(startGate)
	wg.Wait()
	close(outcomes)

	var winner string
	var losers []string
	for o := range outcomes {
		if o.err == nil {
			if winner != "" {
				t.Fatalf("multiple admission winners under MaxConcurrentRuns=1: %s and %s", winner, o.kind)
			}
			winner = o.kind
		} else {
			requireMaxConcurrentRejected(t, o.err)
			losers = append(losers, o.kind)
		}
	}
	if winner == "" || len(losers) != 2 {
		t.Fatalf("expected 1 winner and 2 policy rejections, got winner=%q losers=%v", winner, losers)
	}
	if got := k.ActiveRunCount(); got != 1 {
		t.Fatalf("ActiveRunCount after single winner = %d, want 1", got)
	}

	// Complete whichever winner took the slot, then verify both rejected
	// command_ids can be retried cleanly without receipt poisoning.
	finishWinner := func(runID, turnID string) {
		s := drv.session(runID)
		s.emitTurnStart(turnID)
		s.emitTurnEnd(turnID, pb.RunState_RUN_STATE_SUCCEEDED)
		waitUntil(t, runID+" idle", func() bool { return k.ActiveRunCount() == 0 })
	}
	switch winner {
	case "start":
		finishWinner("race-start", "t1")
	case "deliver":
		finishWinner("idle-deliver", "t2")
	case "model":
		finishWinner("idle-model", "t2")
	}

	for _, loser := range losers {
		switch loser {
		case "deliver":
			if drv.session("idle-deliver").deliverCalls.Load() != 0 {
				t.Fatalf("rejected DeliverInput invoked driver")
			}
			res, err := k.DeliverInput(ctx, "idle-deliver", "cmd-race-deliver", nil, &pb.DeliverInputCommand{
				InputId: "in-race-deliver", Content: "wake deliver", Mode: pb.DeliveryMode_DELIVERY_MODE_WHEN_IDLE,
			})
			if err != nil || !res.GetAccepted() {
				t.Fatalf("retry rejected DeliverInput with same command_id failed: res=%v err=%v", res, err)
			}
			finishWinner("idle-deliver", "t2")
		case "model":
			if drv.session("idle-model").modelCalls.Load() != 0 {
				t.Fatalf("rejected DeliverModelInput invoked driver")
			}
			res, err := k.DeliverModelInput(ctx, "idle-model", "cmd-race-model", nil,
				&pb.DeliverInputCommand{InputId: "in-race-model", Content: "wake model", Mode: pb.DeliveryMode_DELIVERY_MODE_WHEN_IDLE},
				&pb.TurnModelOptions{Model: "model-next"},
			)
			if err != nil || !res.GetAccepted() {
				t.Fatalf("retry rejected DeliverModelInput with same command_id failed: res=%v err=%v", res, err)
			}
			finishWinner("idle-model", "t2")
		}
	}
}

func TestCloseRunBusyGuardNoReceiptPoisoningAndShutdownStatePreservation(t *testing.T) {
	ctx := t.Context()
	drv := &idleSlotDriver{}
	k := openIdleSlotKernel(t, drv, 2)

	if _, err := k.StartRun(ctx, &pb.RunSpec{
		RunId: "run-close-retry", SessionId: "sess-cr", RuntimeId: drv.ID(), Prompt: "turn 1",
	}, 0); err != nil {
		t.Fatalf("start run-close-retry: %v", err)
	}
	s := drv.session("run-close-retry")
	s.emitTurnStart("t1")
	s.emitTurnEnd("t1", pb.RunState_RUN_STATE_SUCCEEDED)
	waitUntil(t, "run-close-retry idle", func() bool { return k.ActiveRunCount() == 0 })

	if res, err := k.DeliverInput(ctx, "run-close-retry", "cmd-t2", nil, &pb.DeliverInputCommand{
		InputId: "in-t2", Content: "turn 2", Mode: pb.DeliveryMode_DELIVERY_MODE_WHEN_IDLE,
	}); err != nil || !res.GetAccepted() {
		t.Fatalf("deliver turn 2: res=%v err=%v", res, err)
	}
	s.emitTurnStart("t2")
	waitUntil(t, "turn 2 generating", func() bool {
		info, err := k.GetRun(ctx, "run-close-retry")
		return err == nil && info.GetActivity().GetPhase() == pb.SessionPhase_SESSION_PHASE_GENERATING
	})

	// CloseRun must reject while generating and must not poison cmd-close-once.
	if res, err := k.CloseRun(ctx, "run-close-retry", "cmd-close-once", "idle close"); err == nil || res != nil {
		t.Fatalf("CloseRun succeeded while generating: res=%v err=%v", res, err)
	} else {
		requireMaxConcurrentRejected(t, err)
	}

	// Queue turn 3 before turn 2 finishes; even after turn 2 ends, pendingTurns > 0
	// must still block CloseRun without poisoning cmd-close-once.
	if res, err := k.DeliverInput(ctx, "run-close-retry", "cmd-t3-queued", nil, &pb.DeliverInputCommand{
		InputId: "in-t3-queued", Content: "turn 3 queued", Mode: pb.DeliveryMode_DELIVERY_MODE_AFTER_TURN,
	}); err != nil || !res.GetAccepted() {
		t.Fatalf("queue turn 3: res=%v err=%v", res, err)
	}
	s.emitTurnEnd("t2", pb.RunState_RUN_STATE_SUCCEEDED)
	waitUntil(t, "turn 2 ended with turn 3 still queued", func() bool {
		info, err := k.GetRun(ctx, "run-close-retry")
		return err == nil && info.GetActivity().GetPhase() == pb.SessionPhase_SESSION_PHASE_STARTING && k.ActiveRunCount() == 1
	})
	if res, err := k.CloseRun(ctx, "run-close-retry", "cmd-close-once", "idle close"); err == nil || res != nil {
		t.Fatalf("CloseRun succeeded with pending queued turn: res=%v err=%v", res, err)
	} else {
		requireMaxConcurrentRejected(t, err)
	}

	s.emitTurnStart("t3")
	s.emitTurnEnd("t3", pb.RunState_RUN_STATE_SUCCEEDED)
	waitUntil(t, "turn 3 idle", func() bool { return k.ActiveRunCount() == 0 })

	// Retry CloseRun with the exact same command_id now that all queued turns are idle.
	if res, err := k.CloseRun(ctx, "run-close-retry", "cmd-close-once", "idle close"); err != nil || !res.GetAccepted() {
		t.Fatalf("CloseRun retry after idle failed (receipt poisoned?): res=%v err=%v", res, err)
	}
	info, err := k.GetRun(ctx, "run-close-retry")
	if err != nil || info.GetState() != pb.RunState_RUN_STATE_SUCCEEDED {
		t.Fatalf("closed run state = %v, %v; want SUCCEEDED", info, err)
	}

	// Verify Shutdown preserves SUCCEEDED on an idle completed local run while
	// still cancelling an actively generating run.
	if _, err := k.StartRun(ctx, &pb.RunSpec{
		RunId: "run-shutdown-idle", SessionId: "sess-si", RuntimeId: drv.ID(), Prompt: "done",
	}, 0); err != nil {
		t.Fatal(err)
	}
	sIdle := drv.session("run-shutdown-idle")
	sIdle.emitTurnStart("t1")
	sIdle.emitTurnEnd("t1", pb.RunState_RUN_STATE_SUCCEEDED)
	waitUntil(t, "run-shutdown-idle idle", func() bool { return k.ActiveRunCount() == 0 })

	if _, err := k.StartRun(ctx, &pb.RunSpec{
		RunId: "run-shutdown-busy", SessionId: "sess-sb", RuntimeId: drv.ID(), Prompt: "working",
	}, 0); err != nil {
		t.Fatal(err)
	}
	drv.session("run-shutdown-busy").emitTurnStart("t1")
	waitUntil(t, "run-shutdown-busy generating", func() bool { return k.ActiveRunCount() == 1 })

	shutCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	if err := k.Shutdown(shutCtx); err != nil {
		t.Fatalf("Shutdown: %v", err)
	}
	gotIdle, err := k.GetRun(ctx, "run-shutdown-idle")
	if err != nil || gotIdle.GetState() != pb.RunState_RUN_STATE_SUCCEEDED || gotIdle.GetNativeSessionHandle() != "native-run-shutdown-idle" {
		t.Fatalf("idle run after Shutdown = %v, %v; want SUCCEEDED with native handle", gotIdle, err)
	}
	gotBusy, err := k.GetRun(ctx, "run-shutdown-busy")
	if err != nil || gotBusy.GetState() != pb.RunState_RUN_STATE_CANCELLED {
		t.Fatalf("busy run after Shutdown = %v, %v; want CANCELLED", gotBusy, err)
	}
}
