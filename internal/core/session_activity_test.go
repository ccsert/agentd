package core

import (
	"testing"

	pb "agentd.dev/agentd/sdk/go/agentd/v1"
)

func TestSessionActivityTracksRootTurn(t *testing.T) {
	ar := &activeRun{streamID: "stream", stop: make(chan struct{})}
	k := &Kernel{activeRuns: map[string]*activeRun{"run": ar}}
	run := &pb.RunSummary{RunId: "run", StreamId: "stream", State: pb.RunState_RUN_STATE_RUNNING}
	expect := func(want pb.SessionPhase) {
		t.Helper()
		a := k.sessionActivity(run)
		generating := want == pb.SessionPhase_SESSION_PHASE_GENERATING
		if a.Phase != want || a.CanSend != (want == pb.SessionPhase_SESSION_PHASE_IDLE) || a.CanInterrupt != generating || a.IsGenerating != generating {
			t.Fatalf("want %v, got %v", want, a)
		}
	}
	emit := func(kind pb.ControlEventKind, child ...string) {
		ar.observeTurn(&pb.RecordEnvelope{AgentPath: child, Payload: &pb.RecordEnvelope_ControlEvent{ControlEvent: &pb.ControlEvent{Kind: kind, RunState: pb.RunState_RUN_STATE_SUCCEEDED}}})
	}
	expect(pb.SessionPhase_SESSION_PHASE_IDLE)
	ar.turn = turnOpening
	expect(pb.SessionPhase_SESSION_PHASE_STARTING)
	emit(pb.ControlEventKind_CONTROL_EVENT_KIND_TURN_STARTED)
	expect(pb.SessionPhase_SESSION_PHASE_GENERATING)
	emit(pb.ControlEventKind_CONTROL_EVENT_KIND_TURN_ENDED, "child")
	expect(pb.SessionPhase_SESSION_PHASE_GENERATING)
	ar.watchdog.pending = map[string]*interactionDeadline{"tool": {kind: "approval"}}
	run.State = pb.RunState_RUN_STATE_WAITING_INTERACTION
	expect(pb.SessionPhase_SESSION_PHASE_WAITING_APPROVAL)
	ar.watchdog.pending["ask"] = &interactionDeadline{kind: "question"}
	expect(pb.SessionPhase_SESSION_PHASE_WAITING_INPUT)
	ar.watchdog.pending = nil
	run.State = pb.RunState_RUN_STATE_RUNNING
	emit(pb.ControlEventKind_CONTROL_EVENT_KIND_TURN_ENDED)
	expect(pb.SessionPhase_SESSION_PHASE_IDLE)
	ar.pendingTurns = 2
	expect(pb.SessionPhase_SESSION_PHASE_STARTING)
	emit(pb.ControlEventKind_CONTROL_EVENT_KIND_TURN_STARTED)
	expect(pb.SessionPhase_SESSION_PHASE_GENERATING)
	emit(pb.ControlEventKind_CONTROL_EVENT_KIND_TURN_ENDED)
	expect(pb.SessionPhase_SESSION_PHASE_STARTING)
	emit(pb.ControlEventKind_CONTROL_EVENT_KIND_TURN_STARTED)
	ar.closeAfterTurn = true
	emit(pb.ControlEventKind_CONTROL_EVENT_KIND_TURN_ENDED)
	expect(pb.SessionPhase_SESSION_PHASE_STOPPING)
	run.State = pb.RunState_RUN_STATE_SUCCEEDED
	expect(pb.SessionPhase_SESSION_PHASE_CLOSED)
	run.State = pb.RunState_RUN_STATE_FAILED
	expect(pb.SessionPhase_SESSION_PHASE_FAILED)
	run.State = pb.RunState_RUN_STATE_RUNNING
	run.StreamId = "old"
	expect(pb.SessionPhase_SESSION_PHASE_RECOVERING)
}
