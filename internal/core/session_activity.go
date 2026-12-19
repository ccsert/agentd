package core

import (
	"strings"

	pb "agentd.dev/agentd/sdk/go/agentd/v1"
)

// The zero value is an empty session. Distinguish it from the end of a
// completed turn so close_after_turn cannot trigger before the first input.
type turnProgress uint8

const (
	turnEmpty turnProgress = iota
	turnOpening
	turnGenerating
	turnIdle
)

func subagentKey(path []string) string {
	return strings.Join(path, "\x00")
}

// observeTurn runs after persistence and before live subscribers are notified.
func (ar *activeRun) observeTurn(rec *pb.RecordEnvelope) {
	ctl := rec.GetControlEvent()
	if ctl == nil {
		return
	}
	if path := rec.GetAgentPath(); len(path) != 0 {
		ar.observeChildTurn(path, ctl.Kind)
		return
	}
	switch ctl.Kind {
	case pb.ControlEventKind_CONTROL_EVENT_KIND_TURN_STARTED:
		ar.stopMu.Lock()
		// The initial prompt is the only turn outside the delivery queue.
		if ar.turn != turnOpening && ar.pendingTurns > 0 {
			ar.pendingTurns--
		}
		ar.turn = turnGenerating
		ar.turnStartSeq, ar.turnID = rec.Seq, rec.TurnId
		ar.stopMu.Unlock()
	case pb.ControlEventKind_CONTROL_EVENT_KIND_TURN_ENDED:
		ar.stopMu.Lock()
		ar.turn = turnIdle
		ar.turnStartSeq, ar.turnID = 0, ""
		ar.warmTurn = ctl.GetRunState() == pb.RunState_RUN_STATE_SUCCEEDED
		ar.closeIfIdleLocked()
		ar.stopMu.Unlock()
	case pb.ControlEventKind_CONTROL_EVENT_KIND_RUNTIME_ENDED:
		if runtimeTerminalState(ctl.GetRunState()) {
			ar.requestStop(runStop{})
		}
	}
}

func (ar *activeRun) observeChildTurn(path []string, kind pb.ControlEventKind) {
	key := subagentKey(path)
	switch kind {
	case pb.ControlEventKind_CONTROL_EVENT_KIND_TURN_STARTED:
		ar.stopMu.Lock()
		if ar.activeSubturns == nil {
			ar.activeSubturns = make(map[string]struct{})
		}
		ar.activeSubturns[key] = struct{}{}
		ar.stopMu.Unlock()
	case pb.ControlEventKind_CONTROL_EVENT_KIND_TURN_ENDED:
		ar.stopMu.Lock()
		delete(ar.activeSubturns, key)
		ar.stopMu.Unlock()
	case pb.ControlEventKind_CONTROL_EVENT_KIND_RUNTIME_ENDED:
		ar.stopMu.Lock()
		delete(ar.activeSubturns, key)
		prefix := key + "\x00"
		for active := range ar.activeSubturns {
			if strings.HasPrefix(active, prefix) {
				delete(ar.activeSubturns, active)
			}
		}
		ar.stopMu.Unlock()
	}
}

func (k *Kernel) sessionActivity(run *pb.RunSummary) *pb.SessionActivity {
	phase := k.sessionPhase(run)
	generating := phase == pb.SessionPhase_SESSION_PHASE_GENERATING
	return &pb.SessionActivity{
		Phase:        phase,
		CanSend:      phase == pb.SessionPhase_SESSION_PHASE_IDLE,
		IsGenerating: generating,
		CanInterrupt: generating,
	}
}

func (k *Kernel) sessionPhase(run *pb.RunSummary) pb.SessionPhase {
	switch run.State {
	case pb.RunState_RUN_STATE_SUCCEEDED, pb.RunState_RUN_STATE_CANCELLED:
		return pb.SessionPhase_SESSION_PHASE_CLOSED
	case pb.RunState_RUN_STATE_FAILED:
		return pb.SessionPhase_SESSION_PHASE_FAILED
	case pb.RunState_RUN_STATE_CLAIMED, pb.RunState_RUN_STATE_QUEUED:
		return pb.SessionPhase_SESSION_PHASE_STARTING
	case pb.RunState_RUN_STATE_RUNNING, pb.RunState_RUN_STATE_WAITING_INTERACTION:
	default:
		return pb.SessionPhase_SESSION_PHASE_RECOVERING
	}
	ar := k.activeRun(run.RunId)
	if ar == nil || ar.streamID != run.StreamId {
		return pb.SessionPhase_SESSION_PHASE_RECOVERING
	}
	waiting := ar.watchdog.waitingPhase()
	ar.stopMu.Lock()
	defer ar.stopMu.Unlock()
	select {
	case <-ar.stop:
		return pb.SessionPhase_SESSION_PHASE_STOPPING
	default:
	}
	switch {
	case waiting != pb.SessionPhase_SESSION_PHASE_UNSPECIFIED:
		return waiting
	case ar.turn == turnGenerating:
		return pb.SessionPhase_SESSION_PHASE_GENERATING
	case ar.turn == turnOpening || ar.pendingTurns > 0 || ar.delivering:
		return pb.SessionPhase_SESSION_PHASE_STARTING
	default:
		return pb.SessionPhase_SESSION_PHASE_IDLE
	}
}

func (w *runWatchdog) waitingPhase() pb.SessionPhase {
	w.mu.Lock()
	defer w.mu.Unlock()
	if len(w.pending) == 0 {
		return pb.SessionPhase_SESSION_PHASE_UNSPECIFIED
	}
	for _, item := range w.pending {
		if item.kind != "approval" {
			return pb.SessionPhase_SESSION_PHASE_WAITING_INPUT
		}
	}
	return pb.SessionPhase_SESSION_PHASE_WAITING_APPROVAL
}
