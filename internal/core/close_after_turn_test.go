package core_test

import (
	"context"
	"path/filepath"
	"testing"
	"time"

	"agentd.dev/agentd/internal/core"
	"agentd.dev/agentd/internal/events"
	"agentd.dev/agentd/internal/spi"
	"agentd.dev/agentd/internal/store/sqlite"
	agentdv1 "agentd.dev/agentd/sdk/go/agentd/v1"
)

type persistentTurnDriver struct {
	session *persistentTurnSession
}

func (d *persistentTurnDriver) ID() string                          { return "persistent-turn" }
func (d *persistentTurnDriver) Family() agentdv1.ProtocolFamily     { return agentdv1.ProtocolFamily_PROTOCOL_FAMILY_CODEX }
func (d *persistentTurnDriver) Source() string                      { return "test" }
func (d *persistentTurnDriver) Probe(_ context.Context, _ agentdv1.ProbeLevel) (*agentdv1.RuntimeDescriptor, error) {
	return &agentdv1.RuntimeDescriptor{RuntimeId: d.ID(), Installed: true}, nil
}
func (d *persistentTurnDriver) OpenSession(_ context.Context, req spi.OpenRequest) (spi.RuntimeSession, error) {
	s := &persistentTurnSession{
		streamID: "stream-" + req.Spec.GetRunId(),
		events:   make(chan *agentdv1.RecordEnvelope, 32),
		closed:   make(chan struct{}),
	}
	d.session = s
	return s, nil
}

type persistentTurnSession struct {
	streamID string
	events   chan *agentdv1.RecordEnvelope
	closed   chan struct{}
}

func (s *persistentTurnSession) StreamID() string                                        { return s.streamID }
func (s *persistentTurnSession) NativeSessionHandle() string                             { return "native-thread-1" }
func (s *persistentTurnSession) EffectiveCapabilities() *agentdv1.RuntimeCapabilities    { return &agentdv1.RuntimeCapabilities{SupportsSteer: true} }
func (s *persistentTurnSession) Events() <-chan *agentdv1.RecordEnvelope                 { return s.events }
func (s *persistentTurnSession) Abort(context.Context, string) error                     { return nil }
func (s *persistentTurnSession) Withdraw(context.Context, string) error                  { return nil }
func (s *persistentTurnSession) AnswerInteraction(context.Context, *agentdv1.AnswerInteractionCommand) error { return nil }
func (s *persistentTurnSession) Deliver(context.Context, string, *agentdv1.ActorRef, *agentdv1.DeliverInputCommand) (*agentdv1.CommandResult, error) {
	return &agentdv1.CommandResult{Accepted: true, DeliveryStatus: agentdv1.DeliveryStatus_DELIVERY_STATUS_QUEUED_NATIVE}, nil
}
func (s *persistentTurnSession) Close(context.Context, bool) agentdv1.CleanupState {
	select {
	case <-s.closed:
	default:
		close(s.closed)
		close(s.events)
	}
	return agentdv1.CleanupState_CLEANUP_STATE_CONFIRMED
}

func TestKernelCloseAfterTurnCompletesIdleInteractiveRun(t *testing.T) {
	ctx := t.Context()
	store, err := sqlite.Open(ctx, filepath.Join(t.TempDir(), "state.db"))
	if err != nil {
		t.Fatalf("open sqlite: %v", err)
	}
	t.Cleanup(func() { _ = store.Close() })

	runtimes := spi.NewRuntimeRegistry()
	drv := &persistentTurnDriver{}
	runtimes.MustRegister(drv)
	k := core.NewKernel(runtimes, nil, store, events.NewBus())
	t.Cleanup(func() {
		shutCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = k.Shutdown(shutCtx)
	})

	started, err := k.StartRun(ctx, &agentdv1.RunSpec{
		RunId: "run-auto-close", SessionId: "sess-1", RuntimeId: drv.ID(),
		Prompt: "hello", CloseAfterTurn: true,
	}, 1)
	if err != nil || started.GetState() != agentdv1.RunState_RUN_STATE_RUNNING {
		t.Fatalf("start run: started=%v err=%v", started, err)
	}

	drv.session.events <- &agentdv1.RecordEnvelope{
		TurnId: "turn-1",
		Payload: &agentdv1.RecordEnvelope_ControlEvent{ControlEvent: &agentdv1.ControlEvent{
			Kind: agentdv1.ControlEventKind_CONTROL_EVENT_KIND_TURN_STARTED,
		}},
	}
	drv.session.events <- &agentdv1.RecordEnvelope{
		TurnId: "turn-1",
		Payload: &agentdv1.RecordEnvelope_SemanticEvent{SemanticEvent: &agentdv1.SemanticEvent{
			Kind: agentdv1.SemanticEventKind_SEMANTIC_EVENT_KIND_ASSISTANT_TEXT_DELTA,
			Text: "done answer",
		}},
	}
	// Queue a follow-up turn before Turn 1 finishes to ensure premature close does not happen.
	res, err := k.DeliverInput(ctx, "run-auto-close", "cmd-followup", nil, &agentdv1.DeliverInputCommand{
		InputId: "in-2", Content: "follow up", Mode: agentdv1.DeliveryMode_DELIVERY_MODE_AFTER_TURN,
	})
	if err != nil || !res.GetAccepted() {
		t.Fatalf("deliver follow-up: res=%v err=%v", res, err)
	}
	drv.session.events <- &agentdv1.RecordEnvelope{
		TurnId: "turn-1",
		Payload: &agentdv1.RecordEnvelope_ControlEvent{ControlEvent: &agentdv1.ControlEvent{
			Kind: agentdv1.ControlEventKind_CONTROL_EVENT_KIND_TURN_ENDED, RunState: agentdv1.RunState_RUN_STATE_SUCCEEDED,
		}},
	}
	select {
	case <-drv.session.closed:
		t.Fatal("session closed before queued follow-up turn ran")
	case <-time.After(80 * time.Millisecond):
	}

	// Now run Turn 2 and end it; the run should close gracefully and succeed.
	drv.session.events <- &agentdv1.RecordEnvelope{
		TurnId: "turn-2",
		Payload: &agentdv1.RecordEnvelope_ControlEvent{ControlEvent: &agentdv1.ControlEvent{
			Kind: agentdv1.ControlEventKind_CONTROL_EVENT_KIND_TURN_STARTED,
		}},
	}
	drv.session.events <- &agentdv1.RecordEnvelope{
		TurnId: "turn-2",
		Payload: &agentdv1.RecordEnvelope_ControlEvent{ControlEvent: &agentdv1.ControlEvent{
			Kind: agentdv1.ControlEventKind_CONTROL_EVENT_KIND_TURN_ENDED, RunState: agentdv1.RunState_RUN_STATE_SUCCEEDED,
		}},
	}

	select {
	case <-drv.session.closed:
	case <-time.After(3 * time.Second):
		t.Fatal("expected run to close gracefully after final turn ended")
	}

	deadline := time.Now().Add(3 * time.Second)
	for {
		info, err := k.GetRun(ctx, "run-auto-close")
		if err == nil && info.GetState() == agentdv1.RunState_RUN_STATE_SUCCEEDED {
			if info.GetCleanupState() != agentdv1.CleanupState_CLEANUP_STATE_CONFIRMED {
				t.Fatalf("cleanup = %s", info.GetCleanupState())
			}
			if info.GetNativeSessionHandle() != "native-thread-1" {
				t.Fatalf("native handle = %q", info.GetNativeSessionHandle())
			}
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("run did not reach SUCCEEDED: info=%v err=%v", info, err)
		}
		time.Sleep(20 * time.Millisecond)
	}
}
