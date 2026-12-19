package core_test

import (
	"context"
	"errors"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"agentd.dev/agentd/internal/core"
	"agentd.dev/agentd/internal/spi"
	"agentd.dev/agentd/internal/store/sqlite"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

type modelInputCall struct {
	commandID string
	input     *pb.DeliverInputCommand
	turnModel *pb.TurnModelOptions
}

type modelInputSession struct {
	*fakeSession
	mu     sync.Mutex
	calls  []modelInputCall
	handle func(ctx context.Context, commandID string, sender *pb.ActorRef, input *pb.DeliverInputCommand, turnModel *pb.TurnModelOptions) (*pb.CommandResult, error)
}

func (s *modelInputSession) DeliverModelInput(ctx context.Context, commandID string, sender *pb.ActorRef, input *pb.DeliverInputCommand, turnModel *pb.TurnModelOptions) (*pb.CommandResult, error) {
	s.mu.Lock()
	s.calls = append(s.calls, modelInputCall{
		commandID: commandID,
		input:     proto.CloneOf(input),
		turnModel: proto.CloneOf(turnModel),
	})
	fn := s.handle
	s.mu.Unlock()
	if fn != nil {
		return fn(ctx, commandID, sender, input, turnModel)
	}
	return &pb.CommandResult{
		CommandId:      commandID,
		Accepted:       true,
		DeliveryStatus: pb.DeliveryStatus_DELIVERY_STATUS_STARTED,
		ProcessedAt:    timestamppb.Now(),
	}, nil
}

func (s *modelInputSession) callCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.calls)
}

type priorityDriver struct {
	sessionDriver
	supportsPriority bool
	warm             bool
	probeErr         error
	probeFn          func() (*pb.RuntimeDescriptor, error)
}

func (d *priorityDriver) Probe(_ context.Context, _ pb.ProbeLevel) (*pb.RuntimeDescriptor, error) {
	if d.probeFn != nil {
		return d.probeFn()
	}
	if d.probeErr != nil {
		return nil, d.probeErr
	}
	return &pb.RuntimeDescriptor{
		RuntimeId: "fake",
		Installed: true,
		Capabilities: &pb.RuntimeCapabilities{
			SupportsPriority: d.supportsPriority,
		},
	}, nil
}

func (d *priorityDriver) SupportsWarmReuse() bool { return d.warm }

type warmModelSession struct {
	*modelInputSession
}

func (s *warmModelSession) ParkForReuse() bool                       { return false }
func (s *warmModelSession) ResumeWarm(context.Context, spi.OpenRequest) error { return nil }

type mutateModeHook struct {
	deny         bool
	mode         pb.DeliveryMode
	namedSecrets map[string]string
}

func (h mutateModeHook) Name() string                         { return "mutate-mode-hook" }
func (h mutateModeHook) Priority() int                        { return 10 }
func (h mutateModeHook) Timeout() time.Duration               { return time.Second }
func (h mutateModeHook) FailurePolicy() pb.HookFailurePolicy  { return pb.HookFailurePolicy_HOOK_FAILURE_POLICY_FAIL_CLOSED }
func (h mutateModeHook) Points() []pb.HookPoint               { return []pb.HookPoint{pb.HookPoint_HOOK_POINT_BEFORE_DELIVER_INPUT} }
func (h mutateModeHook) BeforeStartRun(context.Context, *pb.BeforeStartRunRequest) (*pb.BeforeStartRunResponse, error) {
	return &pb.BeforeStartRunResponse{Allow: true}, nil
}
func (h mutateModeHook) AfterWorkspacePrepare(context.Context, *pb.AfterWorkspacePrepareRequest) (*pb.AfterWorkspacePrepareResponse, error) {
	return &pb.AfterWorkspacePrepareResponse{Allow: true}, nil
}
func (h mutateModeHook) BeforeDeliverInput(_ context.Context, r *pb.BeforeDeliverInputRequest) (*pb.BeforeDeliverInputResponse, error) {
	if h.deny {
		return &pb.BeforeDeliverInputResponse{Allow: false, DenyReason: "blocked by hook"}, nil
	}
	res := &pb.BeforeDeliverInputResponse{Allow: true, NamedRedactions: h.namedSecrets}
	if h.mode != pb.DeliveryMode_DELIVERY_MODE_UNSPECIFIED {
		mutated := proto.CloneOf(r.GetInput())
		mutated.Mode = h.mode
		res.MutatedInput = mutated
	}
	return res, nil
}
func (h mutateModeHook) EvaluateInteraction(context.Context, *pb.EvaluateInteractionRequest) (*pb.EvaluateInteractionResponse, error) {
	return &pb.EvaluateInteractionResponse{Action: pb.InteractionHookAction_INTERACTION_HOOK_ACTION_PASS_THROUGH}, nil
}
func (h mutateModeHook) AfterRunCompleted(context.Context, *pb.AfterRunCompletedRequest) (*pb.AfterRunCompletedResponse, error) {
	return &pb.AfterRunCompletedResponse{}, nil
}

func idleInput(id, text string) *pb.DeliverInputCommand {
	return &pb.DeliverInputCommand{InputId: id, Content: text, Mode: pb.DeliveryMode_DELIVERY_MODE_WHEN_IDLE}
}

func waitForRunPhase(t *testing.T, k *core.Kernel, runID string, want pb.SessionPhase) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		got, err := k.GetRun(t.Context(), runID)
		if err == nil && got.GetActivity().GetPhase() == want {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	got, _ := k.GetRun(t.Context(), runID)
	t.Fatalf("run %q phase = %v, want %v", runID, got.GetActivity().GetPhase(), want)
}

func waitForRecords(t *testing.T, st *sqlite.Store, streamID string, want func([]*pb.RecordEnvelope) bool) []*pb.RecordEnvelope {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		recs, err := st.ListRecordsAfter(t.Context(), streamID, 0, 100)
		if err == nil && want(recs) {
			return recs
		}
		time.Sleep(10 * time.Millisecond)
	}
	recs, _ := st.ListRecordsAfter(t.Context(), streamID, 0, 100)
	t.Fatalf("timed out waiting for expected records in %q; got %d", streamID, len(recs))
	return nil
}

func emitTurnCycle(ch chan *pb.RecordEnvelope, turnID string) {
	ch <- &pb.RecordEnvelope{
		TurnId: turnID,
		Payload: &pb.RecordEnvelope_ControlEvent{
			ControlEvent: &pb.ControlEvent{Kind: pb.ControlEventKind_CONTROL_EVENT_KIND_TURN_STARTED},
		},
	}
	ch <- &pb.RecordEnvelope{
		TurnId: turnID,
		Payload: &pb.RecordEnvelope_ControlEvent{
			ControlEvent: &pb.ControlEvent{
				Kind:     pb.ControlEventKind_CONTROL_EVENT_KIND_TURN_ENDED,
				RunState: pb.RunState_RUN_STATE_SUCCEEDED,
			},
		},
	}
}

func TestDeliverModelInputValidationAndRejections(t *testing.T) {
	ctx := t.Context()

	t.Run("static request validation", func(t *testing.T) {
		st := openRecoveryStore(t, filepath.Join(t.TempDir(), "state.db"))
		sess := &modelInputSession{fakeSession: &fakeSession{events: make(chan *pb.RecordEnvelope, 8), deliverCalls: &atomic.Int32{}}}
		k := newHybridKernel(t, st, nil, &priorityDriver{sessionDriver: sessionDriver{session: sess}, supportsPriority: true})
		if _, err := k.StartRun(ctx, &pb.RunSpec{RunId: "run", RuntimeId: "fake", Model: "initial"}, 0); err != nil {
			t.Fatal(err)
		}
		badCases := []struct {
			name string
			run  string
			cmd  string
			in   *pb.DeliverInputCommand
			tm   *pb.TurnModelOptions
		}{
			{"empty run_id", "", "c1", idleInput("i1", "hi"), &pb.TurnModelOptions{Model: "m2"}},
			{"empty command_id", "run", "", idleInput("i1", "hi"), &pb.TurnModelOptions{Model: "m2"}},
			{"nil input", "run", "c1", nil, &pb.TurnModelOptions{Model: "m2"}},
			{"unspecified mode", "run", "c1", &pb.DeliverInputCommand{InputId: "i1", Content: "hi"}, &pb.TurnModelOptions{Model: "m2"}},
			{"after_turn mode", "run", "c1", &pb.DeliverInputCommand{InputId: "i1", Content: "hi", Mode: pb.DeliveryMode_DELIVERY_MODE_AFTER_TURN}, &pb.TurnModelOptions{Model: "m2"}},
			{"now mode", "run", "c1", &pb.DeliverInputCommand{InputId: "i1", Content: "hi", Mode: pb.DeliveryMode_DELIVERY_MODE_NOW}, &pb.TurnModelOptions{Model: "m2"}},
			{"nil turn_model", "run", "c1", idleInput("i1", "hi"), nil},
			{"empty model", "run", "c1", idleInput("i1", "hi"), &pb.TurnModelOptions{}},
			{"whitespace model", "run", "c1", idleInput("i1", "hi"), &pb.TurnModelOptions{Model: " m2 "}},
			{"invalid service tier", "run", "c1", idleInput("i1", "hi"), &pb.TurnModelOptions{Model: "m2", ServiceTier: "turbo"}},
			{"whitespace effort", "run", "c1", idleInput("i1", "hi"), &pb.TurnModelOptions{Model: "m2", ReasoningEffort: " high "}},
		}
		for _, tc := range badCases {
			t.Run(tc.name, func(t *testing.T) {
				if _, err := k.DeliverModelInput(ctx, tc.run, tc.cmd, nil, tc.in, tc.tm); !errors.Is(err, core.ErrInvalidSessionRequest) {
					t.Fatalf("got err = %v, want ErrInvalidSessionRequest", err)
				}
			})
		}
		if sess.callCount() != 0 {
			t.Fatalf("driver called %d times on invalid requests", sess.callCount())
		}
	})

	t.Run("rejects remote, warm, BYO provider, locked provider, allowed_models, unsupported driver, and unsupported priority", func(t *testing.T) {
		// Remote run (leaseEpoch > 0)
		stRemote := openRecoveryStore(t, filepath.Join(t.TempDir(), "remote.db"))
		sessRemote := &modelInputSession{fakeSession: &fakeSession{events: make(chan *pb.RecordEnvelope, 8), deliverCalls: &atomic.Int32{}}}
		kRemote := newHybridKernel(t, stRemote, nil, &priorityDriver{sessionDriver: sessionDriver{session: sessRemote}, supportsPriority: true})
		if _, err := kRemote.StartRun(ctx, &pb.RunSpec{RunId: "remote", RuntimeId: "fake", Model: "m1"}, 1); err != nil {
			t.Fatal(err)
		}
		res, err := kRemote.DeliverModelInput(ctx, "remote", "c-remote", nil, idleInput("i1", "hi"), &pb.TurnModelOptions{Model: "m2"})
		if err != nil || res.GetAccepted() || res.GetDeliveryStatus() != pb.DeliveryStatus_DELIVERY_STATUS_FAILED || res.GetFailure().GetCode() != pb.FailureCode_FAILURE_CODE_POLICY_REJECTED || sessRemote.callCount() != 0 {
			t.Fatalf("remote rejection = (%v, %v, calls=%d)", res, err, sessRemote.callCount())
		}

		// Warm-reusable / close_after_turn session
		stWarm := openRecoveryStore(t, filepath.Join(t.TempDir(), "warm.db"))
		sessWarm := &warmModelSession{modelInputSession: &modelInputSession{fakeSession: &fakeSession{events: make(chan *pb.RecordEnvelope, 8), deliverCalls: &atomic.Int32{}}}}
		kWarm := newHybridKernel(t, stWarm, nil, &priorityDriver{sessionDriver: sessionDriver{session: sessWarm}, warm: true, supportsPriority: true})
		if _, err := kWarm.StartRun(ctx, &pb.RunSpec{
			RunId: "warm", RuntimeId: "fake", Model: "m1", CloseAfterTurn: true, WarmIdleSeconds: 60,
			Workspace: &pb.WorkspaceSpec{Mode: pb.WorkspaceMode_WORKSPACE_MODE_LOCAL_DIR, LocalPath: t.TempDir()},
		}, 0); err != nil {
			t.Fatal(err)
		}
		res, err = kWarm.DeliverModelInput(ctx, "warm", "c-warm", nil, idleInput("i1", "hi"), &pb.TurnModelOptions{Model: "m2"})
		if err != nil || res.GetAccepted() || res.GetDeliveryStatus() != pb.DeliveryStatus_DELIVERY_STATUS_REJECTED_UNSUPPORTED || sessWarm.callCount() != 0 {
			t.Fatalf("warm rejection = (%v, %v, calls=%d)", res, err, sessWarm.callCount())
		}

		// BYO ModelProvider bound to session
		stBYO := openRecoveryStore(t, filepath.Join(t.TempDir(), "byo.db"))
		sessBYO := &modelInputSession{fakeSession: &fakeSession{events: make(chan *pb.RecordEnvelope, 8), deliverCalls: &atomic.Int32{}}}
		kBYO := newHybridKernel(t, stBYO, nil, &priorityDriver{sessionDriver: sessionDriver{session: sessBYO}, supportsPriority: true})
		if _, err := kBYO.StartRun(ctx, &pb.RunSpec{
			RunId: "byo", RuntimeId: "fake", Model: "m1",
			ModelProvider: &pb.ModelProviderConfig{ProviderId: "custom", BaseUrl: "https://example.invalid/v1", DefaultModel: "m1"},
		}, 0); err != nil {
			t.Fatal(err)
		}
		res, err = kBYO.DeliverModelInput(ctx, "byo", "c-byo", nil, idleInput("i1", "hi"), &pb.TurnModelOptions{Model: "m2"})
		if err != nil || res.GetAccepted() || res.GetDeliveryStatus() != pb.DeliveryStatus_DELIVERY_STATUS_FAILED || res.GetFailure().GetCode() != pb.FailureCode_FAILURE_CODE_POLICY_REJECTED || sessBYO.callCount() != 0 {
			t.Fatalf("BYO rejection = (%v, %v, calls=%d)", res, err, sessBYO.callCount())
		}

		// Driver without spi.ModelInputSession
		stNoCap := openRecoveryStore(t, filepath.Join(t.TempDir(), "nocap.db"))
		sessNoCap := &fakeSession{events: make(chan *pb.RecordEnvelope, 8), deliverCalls: &atomic.Int32{}}
		kNoCap := newHybridKernel(t, stNoCap, nil, &sessionDriver{session: sessNoCap})
		if _, err := kNoCap.StartRun(ctx, &pb.RunSpec{RunId: "nocap", RuntimeId: "fake", Model: "m1"}, 0); err != nil {
			t.Fatal(err)
		}
		res, err = kNoCap.DeliverModelInput(ctx, "nocap", "c-nocap", nil, idleInput("i1", "hi"), &pb.TurnModelOptions{Model: "m2"})
		if err != nil || res.GetAccepted() || res.GetDeliveryStatus() != pb.DeliveryStatus_DELIVERY_STATUS_REJECTED_UNSUPPORTED || sessNoCap.deliverCalls.Load() != 0 {
			t.Fatalf("unsupported driver rejection = (%v, %v, deliver=%d)", res, err, sessNoCap.deliverCalls.Load())
		}

		// Policy allowed_models, locked platform provider, and priority unsupported
		stPol := openRecoveryStore(t, filepath.Join(t.TempDir(), "pol.db"))
		sessPol := &modelInputSession{fakeSession: &fakeSession{events: make(chan *pb.RecordEnvelope, 8), deliverCalls: &atomic.Int32{}}}
		kPol := newHybridKernel(t, stPol, nil, &priorityDriver{sessionDriver: sessionDriver{session: sessPol}, supportsPriority: false})
		if _, err := kPol.StartRun(ctx, &pb.RunSpec{RunId: "pol", RuntimeId: "fake", Model: "m1"}, 0); err != nil {
			t.Fatal(err)
		}
		res, err = kPol.DeliverModelInput(ctx, "pol", "c-tier", nil, idleInput("i1", "hi"), &pb.TurnModelOptions{Model: "m2", ServiceTier: "priority"})
		if err != nil || res.GetAccepted() || res.GetDeliveryStatus() != pb.DeliveryStatus_DELIVERY_STATUS_REJECTED_UNSUPPORTED || sessPol.callCount() != 0 {
			t.Fatalf("priority rejection = (%v, %v, calls=%d)", res, err, sessPol.callCount())
		}
		if err := kPol.ApplyCapabilityBundle(ctx, &pb.CapabilityBundle{
			BundleVersion: "v1",
			Policy:        &pb.PolicyGuardrails{AllowedModels: []string{"m1"}},
		}); err != nil {
			t.Fatal(err)
		}
		res, err = kPol.DeliverModelInput(ctx, "pol", "c-allow", nil, idleInput("i2", "hi"), &pb.TurnModelOptions{Model: "m2"})
		if err != nil || res.GetAccepted() || res.GetDeliveryStatus() != pb.DeliveryStatus_DELIVERY_STATUS_FAILED || res.GetFailure().GetCode() != pb.FailureCode_FAILURE_CODE_POLICY_REJECTED || sessPol.callCount() != 0 {
			t.Fatalf("allowed_models rejection = (%v, %v, calls=%d)", res, err, sessPol.callCount())
		}
		if err := kPol.ApplyCapabilityBundle(ctx, &pb.CapabilityBundle{
			BundleVersion:  "v2",
			ModelProviders: []*pb.ModelProviderConfig{{ProviderId: "corp", Locked: true}},
		}); err != nil {
			t.Fatal(err)
		}
		res, err = kPol.DeliverModelInput(ctx, "pol", "c-lock", nil, idleInput("i3", "hi"), &pb.TurnModelOptions{Model: "m2"})
		if err != nil || res.GetAccepted() || res.GetDeliveryStatus() != pb.DeliveryStatus_DELIVERY_STATUS_FAILED || res.GetFailure().GetCode() != pb.FailureCode_FAILURE_CODE_POLICY_REJECTED || sessPol.callCount() != 0 {
			t.Fatalf("locked provider rejection = (%v, %v, calls=%d)", res, err, sessPol.callCount())
		}
	})

	t.Run("rejects busy, pending interaction, and hook mutations; driver send error is not unsupported", func(t *testing.T) {
		st := openRecoveryStore(t, filepath.Join(t.TempDir(), "busy.db"))
		ch := make(chan *pb.RecordEnvelope, 16)
		sess := &modelInputSession{fakeSession: &fakeSession{events: ch, deliverCalls: &atomic.Int32{}}}
		k := newHybridKernel(t, st, nil, &priorityDriver{sessionDriver: sessionDriver{session: sess}, supportsPriority: true})
		if _, err := k.StartRun(ctx, &pb.RunSpec{RunId: "busy", RuntimeId: "fake", Model: "m1", Prompt: "first"}, 0); err != nil {
			t.Fatal(err)
		}
		// Initial prompt means turnOpening -> busy.
		res, err := k.DeliverModelInput(ctx, "busy", "c-opening", nil, idleInput("i1", "hi"), &pb.TurnModelOptions{Model: "m2"})
		if err != nil || res.GetAccepted() || res.GetDeliveryStatus() != pb.DeliveryStatus_DELIVERY_STATUS_REJECTED_BUSY || sess.callCount() != 0 {
			t.Fatalf("opening rejection = (%v, %v, calls=%d)", res, err, sess.callCount())
		}
		// Move to generating -> still busy.
		ch <- &pb.RecordEnvelope{TurnId: "t1", Payload: &pb.RecordEnvelope_ControlEvent{ControlEvent: &pb.ControlEvent{Kind: pb.ControlEventKind_CONTROL_EVENT_KIND_TURN_STARTED}}}
		waitForRunPhase(t, k, "busy", pb.SessionPhase_SESSION_PHASE_GENERATING)
		res, err = k.DeliverModelInput(ctx, "busy", "c-gen", nil, idleInput("i2", "hi"), &pb.TurnModelOptions{Model: "m2"})
		if err != nil || res.GetAccepted() || res.GetDeliveryStatus() != pb.DeliveryStatus_DELIVERY_STATUS_REJECTED_BUSY || sess.callCount() != 0 {
			t.Fatalf("generating rejection = (%v, %v, calls=%d)", res, err, sess.callCount())
		}
		// Complete turn, then raise pending interaction -> busy.
		ch <- &pb.RecordEnvelope{TurnId: "t1", Payload: &pb.RecordEnvelope_ControlEvent{ControlEvent: &pb.ControlEvent{Kind: pb.ControlEventKind_CONTROL_EVENT_KIND_TURN_ENDED, RunState: pb.RunState_RUN_STATE_SUCCEEDED}}}
		ch <- &pb.RecordEnvelope{Payload: &pb.RecordEnvelope_ControlEvent{ControlEvent: &pb.ControlEvent{
			Kind: pb.ControlEventKind_CONTROL_EVENT_KIND_INTERACTION_REQUESTED,
			Interaction: &pb.InteractionRequest{RequestId: "req-1", Kind: "approval"},
		}}}
		waitForRunPhase(t, k, "busy", pb.SessionPhase_SESSION_PHASE_WAITING_APPROVAL)
		res, err = k.DeliverModelInput(ctx, "busy", "c-int", nil, idleInput("i3", "hi"), &pb.TurnModelOptions{Model: "m2"})
		if err != nil || res.GetAccepted() || res.GetDeliveryStatus() != pb.DeliveryStatus_DELIVERY_STATUS_REJECTED_BUSY || sess.callCount() != 0 {
			t.Fatalf("interaction rejection = (%v, %v, calls=%d)", res, err, sess.callCount())
		}
		// Resolve interaction -> idle.
		ch <- &pb.RecordEnvelope{Payload: &pb.RecordEnvelope_ControlEvent{ControlEvent: &pb.ControlEvent{
			Kind: pb.ControlEventKind_CONTROL_EVENT_KIND_INTERACTION_RESOLVED,
			Interaction: &pb.InteractionRequest{RequestId: "req-1"},
		}}}
		waitForRunPhase(t, k, "busy", pb.SessionPhase_SESSION_PHASE_IDLE)

		// Hook mutating mode away from WHEN_IDLE must fail before calling driver.
		k.ReplaceLifecycleHooks([]spi.LifecycleHook{mutateModeHook{mode: pb.DeliveryMode_DELIVERY_MODE_NOW}})
		res, err = k.DeliverModelInput(ctx, "busy", "c-hook", nil, idleInput("i4", "hi"), &pb.TurnModelOptions{Model: "m2"})
		if err != nil || res.GetAccepted() || res.GetDeliveryStatus() != pb.DeliveryStatus_DELIVERY_STATUS_FAILED || sess.callCount() != 0 {
			t.Fatalf("hook mode mutation = (%v, %v, calls=%d)", res, err, sess.callCount())
		}
		k.ReplaceLifecycleHooks(nil)

		// Driver explicitly returning REJECTED_UNSUPPORTED must not write USER_INPUT or turn_model.
		sess.handle = func(context.Context, string, *pb.ActorRef, *pb.DeliverInputCommand, *pb.TurnModelOptions) (*pb.CommandResult, error) {
			return &pb.CommandResult{DeliveryStatus: pb.DeliveryStatus_DELIVERY_STATUS_REJECTED_UNSUPPORTED}, nil
		}
		res, err = k.DeliverModelInput(ctx, "busy", "c-drv-unsup", nil, idleInput("i5", "never-sent"), &pb.TurnModelOptions{Model: "m2"})
		if err != nil || res.GetAccepted() || res.GetDeliveryStatus() != pb.DeliveryStatus_DELIVERY_STATUS_REJECTED_UNSUPPORTED {
			t.Fatalf("driver unsupported = (%v, %v)", res, err)
		}
		got, err := k.GetRun(ctx, "busy")
		if err != nil || got.GetInteractionPolicy().GetTurnModel() != nil {
			t.Fatalf("turn_model changed after unsupported rejection: %v (%v)", got.GetInteractionPolicy(), err)
		}

		// Driver returning an error after attempting send must NOT return unsupported.
		sess.handle = func(context.Context, string, *pb.ActorRef, *pb.DeliverInputCommand, *pb.TurnModelOptions) (*pb.CommandResult, error) {
			return nil, errors.New("socket broken after send")
		}
		res, err = k.DeliverModelInput(ctx, "busy", "c-drv-err", nil, idleInput("i6", "maybe-sent"), &pb.TurnModelOptions{Model: "m2"})
		if err == nil || !strings.Contains(err.Error(), "socket broken") || res.GetDeliveryStatus() == pb.DeliveryStatus_DELIVERY_STATUS_REJECTED_UNSUPPORTED {
			t.Fatalf("driver error after send = (%v, %v)", res, err)
		}
	})
}

func TestDeliverModelInputSuccessEchoReplayAndRestart(t *testing.T) {
	ctx := t.Context()
	dbPath := filepath.Join(t.TempDir(), "state.db")
	st, err := sqlite.Open(ctx, dbPath)
	if err != nil {
		t.Fatal(err)
	}
	ch := make(chan *pb.RecordEnvelope, 16)
	sess := &modelInputSession{fakeSession: &fakeSession{events: ch, deliverCalls: &atomic.Int32{}}}
	drv := &priorityDriver{sessionDriver: sessionDriver{session: sess}, supportsPriority: true}
	rt := spi.NewRuntimeRegistry()
	rt.MustRegister(drv)
	k := core.NewKernel(rt, nil, st, nil)

	start, err := k.StartRun(ctx, &pb.RunSpec{
		RunId:                 "run-switch",
		SessionId:             "sess-switch",
		RuntimeId:             "fake",
		Model:                 "model-initial",
		ApprovalMode:          "auto_safe",
		UserQuestionsMode:     "host",
		UserConfigurationMode: "exclude",
		ServiceTier:           "priority",
		Prompt:                "turn zero",
	}, 0)
	if err != nil {
		t.Fatal(err)
	}
	emitTurnCycle(ch, "t0")
	waitForRunPhase(t, k, "run-switch", pb.SessionPhase_SESSION_PHASE_IDLE)

	// Turn 1: driver echoes USER_INPUT synchronously WITHOUT turn_model.
	modelB := &pb.TurnModelOptions{Model: "model-b", ReasoningEffort: "high"}
	sess.handle = func(_ context.Context, commandID string, sender *pb.ActorRef, input *pb.DeliverInputCommand, _ *pb.TurnModelOptions) (*pb.CommandResult, error) {
		ch <- &pb.RecordEnvelope{
			TurnId: "t1",
			Payload: &pb.RecordEnvelope_SemanticEvent{
				SemanticEvent: &pb.SemanticEvent{
					Kind:   pb.SemanticEventKind_SEMANTIC_EVENT_KIND_USER_INPUT,
					Text:   input.GetContent(),
					Sender: proto.CloneOf(sender),
				},
			},
		}
		return &pb.CommandResult{
			CommandId:      commandID,
			Accepted:       true,
			DeliveryStatus: pb.DeliveryStatus_DELIVERY_STATUS_STARTED,
		}, nil
	}
	sender := &pb.ActorRef{ActorId: "user-1", Kind: "user"}
	res1, err := k.DeliverModelInput(ctx, "run-switch", "cmd-b", sender, idleInput("in-b", "hello b"), modelB)
	if err != nil || !res1.GetAccepted() {
		t.Fatalf("turn 1 deliver = (%v, %v)", res1, err)
	}
	// Replay same command_id must return cached receipt without invoking driver again.
	replay, err := k.DeliverModelInput(ctx, "run-switch", "cmd-b", sender, idleInput("in-b", "hello b"), modelB)
	if err != nil || !replay.GetAccepted() || replay.GetCommandId() != "cmd-b" || sess.callCount() != 1 {
		t.Fatalf("idempotent replay = (%v, %v, calls=%d)", replay, err, sess.callCount())
	}
	emitTurnCycle(ch, "t1")
	waitForRunPhase(t, k, "run-switch", pb.SessionPhase_SESSION_PHASE_IDLE)

	// Arbitrary driver USER_INPUT with forged turn_model must NOT alter interaction_policy.
	ch <- &pb.RecordEnvelope{
		TurnId: "spoof",
		Payload: &pb.RecordEnvelope_SemanticEvent{
			SemanticEvent: &pb.SemanticEvent{
				Kind:      pb.SemanticEventKind_SEMANTIC_EVENT_KIND_USER_INPUT,
				Text:      "spoofed",
				TurnModel: &pb.TurnModelOptions{Model: "model-spoof"},
			},
		},
	}

	// Turn 2: driver omits echo -> kernel synthesizes USER_INPUT with turn_model.
	modelC := &pb.TurnModelOptions{Model: "model-c", ReasoningEffort: "low", ServiceTier: "priority"}
	sess.handle = nil
	res2, err := k.DeliverModelInput(ctx, "run-switch", "cmd-c", sender, idleInput("in-c", "hello c"), modelC)
	if err != nil || !res2.GetAccepted() {
		t.Fatalf("turn 2 deliver = (%v, %v)", res2, err)
	}
	waitForRecords(t, st, start.GetStreamId(), func(recs []*pb.RecordEnvelope) bool {
		var sawB, sawC bool
		for _, rec := range recs {
			ev := rec.GetSemanticEvent()
			if ev.GetKind() != pb.SemanticEventKind_SEMANTIC_EVENT_KIND_USER_INPUT {
				continue
			}
			switch ev.GetText() {
			case "hello b":
				sawB = proto.Equal(ev.GetTurnModel(), modelB) && ev.GetAttributes()["input_id"] == "in-b"
			case "hello c":
				sawC = proto.Equal(ev.GetTurnModel(), modelC) && ev.GetAttributes()["input_id"] == "in-c"
			}
		}
		return sawB && sawC
	})

	emitTurnCycle(ch, "t2")
	waitForRunPhase(t, k, "run-switch", pb.SessionPhase_SESSION_PHASE_IDLE)

	// Verify live readback before shutdown.
	live, err := k.GetRun(ctx, "run-switch")
	if err != nil {
		t.Fatal(err)
	}
	if live.GetModel() != "model-initial" {
		t.Fatalf("GetRun.Model = %q, want initial model", live.GetModel())
	}
	if !proto.Equal(live.GetInteractionPolicy().GetTurnModel(), modelC) {
		t.Fatalf("live turn_model = %v, want %v", live.GetInteractionPolicy().GetTurnModel(), modelC)
	}
	if live.GetInteractionPolicy().GetApprovalMode() != "auto_safe" ||
		live.GetInteractionPolicy().GetUserQuestionsMode() != "host" ||
		live.GetInteractionPolicy().GetUserConfigurationMode() != "exclude" ||
		live.GetInteractionPolicy().GetServiceTier() != "priority" {
		t.Fatalf("non-model policy fields altered: %v", live.GetInteractionPolicy())
	}

	// Shut down kernel cleanly (commits FinishRun) and reopen SQLite to simulate restart.
	if err := k.Shutdown(ctx); err != nil {
		t.Fatal(err)
	}
	if err := st.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := sqlite.Open(ctx, dbPath)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	k2 := core.NewKernel(spi.NewRuntimeRegistry(), nil, reopened, nil)
	after, err := k2.GetRun(ctx, "run-switch")
	if err != nil {
		t.Fatal(err)
	}
	if after.GetModel() != "model-initial" {
		t.Fatalf("after restart GetRun.Model = %q, want initial model", after.GetModel())
	}
	if !proto.Equal(after.GetInteractionPolicy().GetTurnModel(), modelC) {
		t.Fatalf("after restart turn_model = %v, want %v", after.GetInteractionPolicy().GetTurnModel(), modelC)
	}
	if after.GetInteractionPolicy().GetApprovalMode() != "auto_safe" ||
		after.GetInteractionPolicy().GetUserQuestionsMode() != "host" ||
		after.GetInteractionPolicy().GetUserConfigurationMode() != "exclude" ||
		after.GetInteractionPolicy().GetServiceTier() != "priority" {
		t.Fatalf("after restart policy altered: %v", after.GetInteractionPolicy())
	}
	summary, err := k2.GetRunSummary(ctx, "run-switch")
	if err != nil || summary.GetModel() != "model-initial" {
		t.Fatalf("RunSummary.Model = %q, err = %v", summary.GetModel(), err)
	}
}

type storeWithoutTurnModel struct {
	spi.Store
}

type blockingTurnModelStore struct {
	*sqlite.Store
	onSave func(ctx context.Context, commandID string, turnModel *pb.TurnModelOptions)
}

func (s *blockingTurnModelStore) SaveCommandResultWithTurnModel(ctx context.Context, res *pb.CommandResult, key, streamID string, turnModel *pb.TurnModelOptions) error {
	if s.onSave != nil {
		s.onSave(ctx, key, proto.CloneOf(turnModel))
	}
	return s.Store.SaveCommandResultWithTurnModel(ctx, res, key, streamID, turnModel)
}

func TestDeliverModelInputMissingStoreAndIndeterminateProbe(t *testing.T) {
	ctx := t.Context()

	t.Run("missing TurnModelCommandStore fails before invoking driver", func(t *testing.T) {
		raw := openRecoveryStore(t, filepath.Join(t.TempDir(), "state.db"))
		st := storeWithoutTurnModel{Store: raw}
		sess := &modelInputSession{fakeSession: &fakeSession{events: make(chan *pb.RecordEnvelope, 8), deliverCalls: &atomic.Int32{}}}
		k := newHybridKernel(t, st, nil, &priorityDriver{sessionDriver: sessionDriver{session: sess}, supportsPriority: true})
		if _, err := k.StartRun(ctx, &pb.RunSpec{RunId: "run-nostore", RuntimeId: "fake", Model: "m1"}, 0); err != nil {
			t.Fatal(err)
		}
		res, err := k.DeliverModelInput(ctx, "run-nostore", "cmd-nostore", nil, idleInput("in-1", "hi"), &pb.TurnModelOptions{Model: "m2"})
		if err == nil || !strings.Contains(err.Error(), "turn model persistence") || res != nil {
			t.Fatalf("got (%v, %v), want store error", res, err)
		}
		if sess.callCount() != 0 {
			t.Fatalf("driver called %d times without TurnModelCommandStore", sess.callCount())
		}
		if _, found, err := raw.GetCommandResult(ctx, "cmd-nostore"); err != nil || found {
			t.Fatalf("receipt persisted without TurnModelCommandStore: found=%v err=%v", found, err)
		}
	})

	t.Run("indeterminate priority probes and unregistered runtime return FAILED", func(t *testing.T) {
		cases := []struct {
			name string
			fn   func() (*pb.RuntimeDescriptor, error)
		}{
			{"probe error", func() (*pb.RuntimeDescriptor, error) { return nil, errors.New("probe boom") }},
			{"nil descriptor", func() (*pb.RuntimeDescriptor, error) { return nil, nil }},
			{"not installed", func() (*pb.RuntimeDescriptor, error) {
				return &pb.RuntimeDescriptor{RuntimeId: "fake", Installed: false, Capabilities: &pb.RuntimeCapabilities{SupportsPriority: false}}, nil
			}},
			{"probe error field", func() (*pb.RuntimeDescriptor, error) {
				return &pb.RuntimeDescriptor{RuntimeId: "fake", Installed: true, ProbeError: "timeout", Capabilities: &pb.RuntimeCapabilities{SupportsPriority: false}}, nil
			}},
			{"nil capabilities", func() (*pb.RuntimeDescriptor, error) {
				return &pb.RuntimeDescriptor{RuntimeId: "fake", Installed: true}, nil
			}},
		}
		for i, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				st := openRecoveryStore(t, filepath.Join(t.TempDir(), "state.db"))
				sess := &modelInputSession{fakeSession: &fakeSession{events: make(chan *pb.RecordEnvelope, 8), deliverCalls: &atomic.Int32{}}}
				drv := &priorityDriver{sessionDriver: sessionDriver{session: sess}, probeFn: tc.fn}
				k := newHybridKernel(t, st, nil, drv)
				if _, err := k.StartRun(ctx, &pb.RunSpec{RunId: "run-probe", RuntimeId: "fake", Model: "m1"}, 0); err != nil {
					t.Fatal(err)
				}
				res, err := k.DeliverModelInput(ctx, "run-probe", "cmd-probe-"+string(rune('a'+i)), nil, idleInput("i1", "hi"), &pb.TurnModelOptions{Model: "m2", ServiceTier: "priority"})
				if err != nil || res.GetAccepted() || res.GetDeliveryStatus() != pb.DeliveryStatus_DELIVERY_STATUS_FAILED || res.GetFailure().GetCode() != pb.FailureCode_FAILURE_CODE_INTERNAL || sess.callCount() != 0 {
					t.Fatalf("indeterminate probe = (%v, %v, calls=%d)", res, err, sess.callCount())
				}
			})
		}

		// Unregistered runtime after run start must also return FAILED.
		st := openRecoveryStore(t, filepath.Join(t.TempDir(), "unreg.db"))
		sess := &modelInputSession{fakeSession: &fakeSession{events: make(chan *pb.RecordEnvelope, 8), deliverCalls: &atomic.Int32{}}}
		drv := &priorityDriver{sessionDriver: sessionDriver{session: sess}, supportsPriority: true}
		rt := spi.NewRuntimeRegistry()
		rt.MustRegister(drv)
		k := core.NewKernel(rt, nil, st, nil)
		if _, err := k.StartRun(ctx, &pb.RunSpec{RunId: "run-unreg", RuntimeId: "fake", Model: "m1"}, 0); err != nil {
			t.Fatal(err)
		}
		rt.Unregister("fake")
		res, err := k.DeliverModelInput(ctx, "run-unreg", "cmd-unreg", nil, idleInput("i1", "hi"), &pb.TurnModelOptions{Model: "m2", ServiceTier: "priority"})
		if err != nil || res.GetAccepted() || res.GetDeliveryStatus() != pb.DeliveryStatus_DELIVERY_STATUS_FAILED || res.GetFailure().GetCode() != pb.FailureCode_FAILURE_CODE_INTERNAL || sess.callCount() != 0 {
			t.Fatalf("unregistered runtime = (%v, %v, calls=%d)", res, err, sess.callCount())
		}
	})
}

func TestDeliverModelInputRejectsRedactedModelWithoutLeaking(t *testing.T) {
	ctx := t.Context()
	st := openRecoveryStore(t, filepath.Join(t.TempDir(), "state.db"))
	sess := &modelInputSession{fakeSession: &fakeSession{events: make(chan *pb.RecordEnvelope, 8), deliverCalls: &atomic.Int32{}}}
	k := newHybridKernel(t, st, nil, &priorityDriver{sessionDriver: sessionDriver{session: sess}, supportsPriority: true})
	const secretModel = "super-secret-model-value"
	const hookSecretModel = "hook-registered-secret-model"
	k.RegisterGlobalSecrets(secretModel)
	if _, err := k.StartRun(ctx, &pb.RunSpec{RunId: "run-redact", RuntimeId: "fake", Model: "m1"}, 0); err != nil {
		t.Fatal(err)
	}

	cases := []struct {
		name      string
		cmdID     string
		turnModel *pb.TurnModelOptions
		secret    string
	}{
		{"global secret in model", "c-global", &pb.TurnModelOptions{Model: secretModel}, secretModel},
		{"global secret in effort", "c-effort", &pb.TurnModelOptions{Model: "m2", ReasoningEffort: secretModel}, secretModel},
		{"token pattern in model", "c-pattern", &pb.TurnModelOptions{Model: "sk-proj-1234567890abcdefghijklmnop"}, "sk-proj-1234567890abcdefghijklmnop"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			res, err := k.DeliverModelInput(ctx, "run-redact", tc.cmdID, nil, idleInput("i-"+tc.cmdID, "hi"), tc.turnModel)
			if err != nil || res.GetAccepted() || res.GetDeliveryStatus() != pb.DeliveryStatus_DELIVERY_STATUS_FAILED || res.GetFailure().GetCode() != pb.FailureCode_FAILURE_CODE_POLICY_REJECTED {
				t.Fatalf("got (%v, %v), want FAILED/POLICY_REJECTED", res, err)
			}
			if strings.Contains(res.GetFailure().GetMessage(), tc.secret) {
				t.Fatalf("failure message leaked secret: %q", res.GetFailure().GetMessage())
			}
			if sess.callCount() != 0 {
				t.Fatalf("driver called with redacted model")
			}
		})
	}

	// Secret introduced dynamically by BeforeDeliverInput hook must still block driver call.
	k.ReplaceLifecycleHooks([]spi.LifecycleHook{mutateModeHook{
		namedSecrets: map[string]string{"{{secret:model}}": hookSecretModel},
	}})
	res, err := k.DeliverModelInput(ctx, "run-redact", "c-hook-secret", nil, idleInput("i-hook-secret", "hi"), &pb.TurnModelOptions{Model: hookSecretModel})
	if err != nil || res.GetAccepted() || res.GetDeliveryStatus() != pb.DeliveryStatus_DELIVERY_STATUS_FAILED || res.GetFailure().GetCode() != pb.FailureCode_FAILURE_CODE_POLICY_REJECTED {
		t.Fatalf("hook secret got (%v, %v), want FAILED/POLICY_REJECTED", res, err)
	}
	if strings.Contains(res.GetFailure().GetMessage(), hookSecretModel) {
		t.Fatalf("failure message leaked hook secret: %q", res.GetFailure().GetMessage())
	}
	if sess.callCount() != 0 {
		t.Fatalf("driver called with hook-redacted model")
	}
	got, err := k.GetRun(ctx, "run-redact")
	if err != nil || got.GetInteractionPolicy().GetTurnModel() != nil {
		t.Fatalf("turn_model changed after redaction rejection: %v (%v)", got.GetInteractionPolicy(), err)
	}
}

func TestDeliverModelInputSerializesReceiptPersistenceAndPreservesPolicyOnShutdown(t *testing.T) {
	ctx := t.Context()
	dbPath := filepath.Join(t.TempDir(), "state.db")
	raw, err := sqlite.Open(ctx, dbPath)
	if err != nil {
		t.Fatal(err)
	}
	firstEntered := make(chan struct{})
	releaseFirst := make(chan struct{})
	var orderMu sync.Mutex
	var order []string
	st := &blockingTurnModelStore{
		Store: raw,
		onSave: func(_ context.Context, commandID string, _ *pb.TurnModelOptions) {
			orderMu.Lock()
			order = append(order, commandID)
			orderMu.Unlock()
			if commandID == "cmd-1" {
				close(firstEntered)
				<-releaseFirst
			}
		},
	}

	ch := make(chan *pb.RecordEnvelope, 16)
	sess := &modelInputSession{fakeSession: &fakeSession{events: ch, deliverCalls: &atomic.Int32{}}}
	rt := spi.NewRuntimeRegistry()
	rt.MustRegister(&priorityDriver{sessionDriver: sessionDriver{session: sess}, supportsPriority: true})
	k := core.NewKernel(rt, nil, st, nil)

	if _, err := k.StartRun(ctx, &pb.RunSpec{
		RunId:                 "run-order",
		SessionId:             "sess-order",
		RuntimeId:             "fake",
		Model:                 "model-initial",
		ApprovalMode:          "auto_safe",
		UserQuestionsMode:     "host",
		UserConfigurationMode: "exclude",
		ServiceTier:           "priority",
	}, 0); err != nil {
		t.Fatal(err)
	}

	modelB := &pb.TurnModelOptions{Model: "model-b", ReasoningEffort: "high"}
	modelC := &pb.TurnModelOptions{Model: "model-c", ReasoningEffort: "low", ServiceTier: "priority"}
	sess.handle = func(_ context.Context, commandID string, _ *pb.ActorRef, _ *pb.DeliverInputCommand, _ *pb.TurnModelOptions) (*pb.CommandResult, error) {
		emitTurnCycle(ch, "t-"+commandID)
		return &pb.CommandResult{CommandId: commandID, Accepted: true, DeliveryStatus: pb.DeliveryStatus_DELIVERY_STATUS_STARTED}, nil
	}

	errCh1 := make(chan error, 1)
	go func() {
		res, err := k.DeliverModelInput(ctx, "run-order", "cmd-1", nil, idleInput("in-1", "first"), modelB)
		if err == nil && !res.GetAccepted() {
			err = errors.New("cmd-1 not accepted")
		}
		errCh1 <- err
	}()
	<-firstEntered
	waitForRunPhase(t, k, "run-order", pb.SessionPhase_SESSION_PHASE_IDLE)

	errCh2 := make(chan error, 1)
	go func() {
		res, err := k.DeliverModelInput(ctx, "run-order", "cmd-2", nil, idleInput("in-2", "second"), modelC)
		if err == nil && !res.GetAccepted() {
			err = errors.New("cmd-2 not accepted")
		}
		errCh2 <- err
	}()

	// cmd-2 must stay blocked on commandGate until cmd-1 finishes persisting its receipt.
	time.Sleep(50 * time.Millisecond)
	if sess.callCount() != 1 {
		close(releaseFirst)
		t.Fatalf("cmd-2 entered driver before cmd-1 finished persisting (calls=%d)", sess.callCount())
	}

	close(releaseFirst)
	if err := <-errCh1; err != nil {
		t.Fatalf("cmd-1 failed: %v", err)
	}
	if err := <-errCh2; err != nil {
		t.Fatalf("cmd-2 failed: %v", err)
	}

	orderMu.Lock()
	gotOrder := strings.Join(order, ",")
	orderMu.Unlock()
	if gotOrder != "cmd-1,cmd-2" {
		t.Fatalf("persist order = %q, want cmd-1,cmd-2", gotOrder)
	}

	// Shutdown finishes the run with immutable ar.record; committed turn_model must survive.
	if err := k.Shutdown(ctx); err != nil {
		t.Fatal(err)
	}
	if err := raw.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := sqlite.Open(ctx, dbPath)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	inspected, err := reopened.InspectRun(ctx, "run-order")
	if err != nil {
		t.Fatal(err)
	}
	if !proto.Equal(inspected.InteractionPolicy.GetTurnModel(), modelC) {
		t.Fatalf("after shutdown turn_model = %v, want %v", inspected.InteractionPolicy.GetTurnModel(), modelC)
	}
	if inspected.InteractionPolicy.GetApprovalMode() != "auto_safe" ||
		inspected.InteractionPolicy.GetUserQuestionsMode() != "host" ||
		inspected.InteractionPolicy.GetUserConfigurationMode() != "exclude" ||
		inspected.InteractionPolicy.GetServiceTier() != "priority" {
		t.Fatalf("non-model policy fields changed: %v", inspected.InteractionPolicy)
	}
}
