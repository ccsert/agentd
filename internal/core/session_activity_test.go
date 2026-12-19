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

func TestActiveUsageIsIsolatedByStreamAndCursor(t *testing.T) {
	ar := &activeRun{streamID: "stream", stop: make(chan struct{}), usageSeq: 5, usageSnapshot: &pb.UsageMetrics{ContextUsedTokens: 233, ContextWindowTokens: 1024}}
	k := &Kernel{activeRuns: map[string]*activeRun{"run": ar}}
	for _, tc := range []struct {
		stream string
		seq    uint64
		want   int64
	}{{"stream", 5, 233}, {"stream", 6, 233}, {"old", 6, 0}, {"stream", 4, 0}} {
		run := &pb.RunSummary{RunId: "run", StreamId: tc.stream, LatestSeq: tc.seq, State: pb.RunState_RUN_STATE_RUNNING}
		if err := k.populateTerminalSummary(t.Context(), run); err != nil || run.GetUsage().GetContextUsedTokens() != tc.want {
			t.Fatalf("snapshot %v %v", run, err)
		}
		if run.Usage != nil {
			run.Usage.ContextUsedTokens = 1
		}
	}
}

func TestIdleResidentRunsDoNotConsumeExecutionSlots(t *testing.T) {
	idle := &activeRun{runID: "idle", origin: originLocal, stop: make(chan struct{}), turn: turnIdle}
	empty := &activeRun{runID: "empty", origin: originLocal, stop: make(chan struct{}), turn: turnEmpty}
	busy := &activeRun{runID: "busy", origin: originLocal, stop: make(chan struct{}), turn: turnGenerating}
	waiting := &activeRun{
		runID: "waiting", origin: originLocal, stop: make(chan struct{}), turn: turnIdle,
		watchdog: runWatchdog{pending: map[string]*interactionDeadline{"question": {kind: "question"}}},
	}
	openTool := &activeRun{
		runID: "open-tool", origin: originLocal, stop: make(chan struct{}), turn: turnIdle,
		watchdog: runWatchdog{tools: openToolCalls{ids: map[string]struct{}{"tc-1": {}}}},
	}
	subagent := &activeRun{
		runID: "subagent", origin: originLocal, stop: make(chan struct{}), turn: turnIdle,
		activeSubturns: map[string]struct{}{subagentKey([]string{"child"}): {}},
	}
	pendingInput := &activeRun{
		runID: "pending-input", origin: originLocal, stop: make(chan struct{}), turn: turnIdle,
		inputs: inputQueue{pending: []*pendingInput{{accepted: true}}},
	}
	remoteIdle := &activeRun{runID: "remote-idle", origin: originRemote, leaseEpoch: 1, stop: make(chan struct{}), turn: turnIdle}
	leasedIdle := &activeRun{runID: "leased-idle", leaseEpoch: 2, stop: make(chan struct{}), turn: turnIdle}

	k := &Kernel{
		activeRuns: map[string]*activeRun{
			"idle":          idle,
			"empty":         empty,
			"busy":          busy,
			"waiting":       waiting,
			"open-tool":     openTool,
			"subagent":      subagent,
			"pending-input": pendingInput,
			"remote-idle":   remoteIdle,
			"leased-idle":   leasedIdle,
		},
		openingRuns: map[string]pb.RunOrigin{"opening": pb.RunOrigin_RUN_ORIGIN_LOCAL},
	}
	if got := k.ActiveRunCount(); got != 9 {
		t.Fatalf("slot occupancy mismatch: got %d, want 9", got)
	}
	// ActiveRunCountIncluding must not count an existing idle resident run as
	// an extra slot and must not double-count opening or occupied runs.
	extra := map[string]struct{}{
		"opening":     {},
		"remote-idle": {},
		"idle":        {},
		"untracked":   {},
	}
	if got := k.ActiveRunCountIncluding(extra); got != 10 {
		t.Fatalf("ActiveRunCountIncluding mismatch: got %d, want 10", got)
	}
	if idle.occupiesSlot() {
		t.Fatal("idle local resident run should not occupy a slot")
	}
	for name, ar := range map[string]*activeRun{
		"empty":         empty,
		"busy":          busy,
		"waiting":       waiting,
		"open-tool":     openTool,
		"subagent":      subagent,
		"pending-input": pendingInput,
		"remote-idle":   remoteIdle,
		"leased-idle":   leasedIdle,
	} {
		if !ar.occupiesSlot() {
			t.Fatalf("%s run must occupy a slot", name)
		}
	}
}

func TestAdmissionAllowsNewRunWhenOnlyIdleResidentRunsRemain(t *testing.T) {
	idle := &activeRun{runID: "idle", origin: originLocal, stop: make(chan struct{}), turn: turnIdle}
	k := &Kernel{
		activeRuns:  map[string]*activeRun{"idle": idle},
		openingRuns: make(map[string]pb.RunOrigin),
	}
	k.SetHybridPolicy(HybridPolicy{MaxConcurrentRuns: 1})
	if err := k.reserveRun(t.Context(), "next", pb.RunOrigin_RUN_ORIGIN_LOCAL); err != nil {
		t.Fatalf("idle resident run blocked admission: %v", err)
	}
}

func TestAdmissionBlocksWhenRemoteOrEmptyRunIsResident(t *testing.T) {
	t.Run("remote_idle_blocks_total_and_remote_quota", func(t *testing.T) {
		remoteIdle := &activeRun{runID: "remote", origin: originRemote, leaseEpoch: 1, stop: make(chan struct{}), turn: turnIdle}
		k := &Kernel{
			activeRuns:  map[string]*activeRun{"remote": remoteIdle},
			openingRuns: make(map[string]pb.RunOrigin),
		}
		k.SetHybridPolicy(HybridPolicy{MaxConcurrentRuns: 2, MaxRemoteConcurrentRuns: 1})
		if err := k.reserveRun(t.Context(), "remote-2", pb.RunOrigin_RUN_ORIGIN_CONTROL_PLANE); err == nil {
			t.Fatal("idle remote run must still consume remote quota")
		}
		k.SetHybridPolicy(HybridPolicy{MaxConcurrentRuns: 1, MaxRemoteConcurrentRuns: 1})
		if err := k.reserveRun(t.Context(), "local-2", pb.RunOrigin_RUN_ORIGIN_LOCAL); err == nil {
			t.Fatal("idle remote run must still consume total quota")
		}
	})

	t.Run("turnEmpty_blocks_admission", func(t *testing.T) {
		empty := &activeRun{runID: "empty", origin: originLocal, stop: make(chan struct{}), turn: turnEmpty}
		k := &Kernel{
			activeRuns:  map[string]*activeRun{"empty": empty},
			openingRuns: make(map[string]pb.RunOrigin),
		}
		k.SetHybridPolicy(HybridPolicy{MaxConcurrentRuns: 1})
		if err := k.reserveRun(t.Context(), "local-2", pb.RunOrigin_RUN_ORIGIN_LOCAL); err == nil {
			t.Fatal("turnEmpty run before first turn must still consume a slot")
		}
	})
}
