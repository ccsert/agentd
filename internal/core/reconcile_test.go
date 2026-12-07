package core_test

import (
	"context"
	"fmt"
	"path/filepath"
	"reflect"
	"testing"
	"time"

	"agentd.dev/agentd/internal/core"
	"agentd.dev/agentd/internal/events"
	"agentd.dev/agentd/internal/spi"
	"agentd.dev/agentd/internal/store/sqlite"
	agentdv1 "agentd.dev/agentd/sdk/go/agentd/v1"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func TestKernelReconcileInterruptedRuns(t *testing.T) {
	ctx := t.Context()
	dbPath := filepath.Join(t.TempDir(), "state.db")
	before := openRecoveryStore(t, dbPath)
	now := time.Now().UTC()
	leased := spi.RunRecord{
		RunID: "leased", SessionID: "shared-session", RuntimeID: "fake", StreamID: "leased-stream",
		LeaseEpoch: 3, State: agentdv1.RunState_RUN_STATE_RUNNING, NativeSessionHandle: "native-leased", StartedAt: now,
	}
	local := spi.RunRecord{
		RunID: "local", SessionID: "local-session", RuntimeID: "fake", StreamID: "local-stream",
		State: agentdv1.RunState_RUN_STATE_RUNNING, NativeSessionHandle: "native-local", StartedAt: now,
	}
	finished := spi.RunRecord{
		RunID: "finished", SessionID: "finished-session", RuntimeID: "fake", StreamID: "finished-stream",
		LeaseEpoch: 5, State: agentdv1.RunState_RUN_STATE_SUCCEEDED, NativeSessionHandle: "native-finished",
		CleanupState: agentdv1.CleanupState_CLEANUP_STATE_CONFIRMED, StartedAt: now, CompletedAt: &now,
	}
	for _, run := range []spi.RunRecord{leased, local, finished} {
		if err := before.CreateEventStream(ctx, run.StreamID, "", run.RunID, run.SessionID); err != nil {
			t.Fatal(err)
		}
	}
	for _, run := range []spi.RunRecord{leased, local} {
		if err := before.UpsertRun(ctx, run); err != nil {
			t.Fatal(err)
		}
	}
	preCrash := []*agentdv1.RecordEnvelope{recoveryRecord(leased, 1), recoveryRecord(leased, 2)}
	for _, record := range preCrash {
		if err := before.AppendRecord(ctx, record); err != nil {
			t.Fatal(err)
		}
	}
	if err := before.AdvanceAckedSeq(ctx, leased.StreamID, 1); err != nil {
		t.Fatal(err)
	}
	finishedReport := &agentdv1.CompleteRunRequest{
		RunId: finished.RunID, LeaseEpoch: 5, TerminalState: finished.State, CleanupState: finished.CleanupState,
		NativeSessionHandle: finished.NativeSessionHandle, FinalSummary: "already finished", CompletedAt: timestamppb.New(now),
	}
	finishedTerminal := &agentdv1.RecordEnvelope{
		RunId: finished.RunID, SessionId: finished.SessionID, StreamId: finished.StreamID, Seq: 1,
		ObservedAt: finishedReport.GetCompletedAt(),
		Payload: &agentdv1.RecordEnvelope_ControlEvent{ControlEvent: &agentdv1.ControlEvent{
			Kind: agentdv1.ControlEventKind_CONTROL_EVENT_KIND_RUN_TERMINAL, RunState: finished.State, CleanupState: finished.CleanupState,
		}},
	}
	if err := before.FinishRun(ctx, finished, finishedTerminal, finishedReport, false); err != nil {
		t.Fatal(err)
	}
	if err := before.AdvanceAckedSeq(ctx, finished.StreamID, 1); err != nil {
		t.Fatal(err)
	}
	finishedBefore, err := before.GetRun(ctx, finished.RunID)
	if err != nil {
		t.Fatal(err)
	}
	// Reopen the durable crash snapshot without gracefully finishing the active runs.
	if err := before.Close(); err != nil {
		t.Fatal(err)
	}
	st := openRecoveryStore(t, dbPath)
	bus := events.NewBus()
	var completed []spi.Event
	bus.Subscribe(func(_ context.Context, event spi.Event) {
		if event.Kind == spi.EventRunCompleted && event.State == agentdv1.RunState_RUN_STATE_UNKNOWN_RECONCILING {
			completed = append(completed, event)
		}
	})
	k := openRecoveryKernel(t, st, bus)
	if held, err := k.HeldRunIDs(ctx); err != nil || len(held) != 1 || held[0] != leased.RunID {
		t.Fatalf("held runs before reconciliation: %v, %v", held, err)
	}
	if count, err := k.ReconcileInterruptedRuns(ctx); err != nil || count != 2 {
		t.Fatalf("reconcile interrupted runs: count=%d, %v", count, err)
	}
	if len(completed) != 2 || completed[0].RunID != leased.RunID || completed[0].Seq != 3 || completed[1].RunID != local.RunID {
		t.Fatalf("reconciliation completion events: %+v", completed)
	}
	if held, err := k.HeldRunIDs(ctx); err != nil || len(held) != 0 {
		t.Fatalf("held runs after reconciliation: %v, %v", held, err)
	}
	if leases, err := st.ListLeasedRuns(ctx, 10); err != nil || len(leases) != 0 {
		t.Fatalf("renewable leases after reconciliation: %v, %v", leases, err)
	}

	for _, fixture := range []struct {
		run spi.RunRecord
		seq uint64
	}{{leased, 3}, {local, 1}} {
		run, err := k.GetRun(ctx, fixture.run.RunID)
		if err != nil || run.GetState() != agentdv1.RunState_RUN_STATE_UNKNOWN_RECONCILING ||
			run.GetCleanupState() != agentdv1.CleanupState_CLEANUP_STATE_UNKNOWN ||
			run.GetFailure().GetCode() != agentdv1.FailureCode_FAILURE_CODE_RESUME_UNSAFE || run.GetFailure().GetRetryable() ||
			run.GetNativeSessionHandle() != fixture.run.NativeSessionHandle || run.GetLatestSeq() != fixture.seq {
			t.Fatalf("reconciled run %s: %v, %v", fixture.run.RunID, run, err)
		}
	}
	var replayed []*agentdv1.RecordEnvelope
	if err := k.Subscribe(ctx, leased.StreamID, 0, true, func(record *agentdv1.RecordEnvelope) error {
		replayed = append(replayed, record)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if len(replayed) != 3 || !proto.Equal(replayed[0], preCrash[0]) || !proto.Equal(replayed[1], preCrash[1]) ||
		replayed[2].GetSeq() != 3 || replayed[2].GetControlEvent().GetKind() != agentdv1.ControlEventKind_CONTROL_EVENT_KIND_RUN_TERMINAL ||
		replayed[2].GetControlEvent().GetFailure().GetCode() != agentdv1.FailureCode_FAILURE_CODE_RESUME_UNSAFE {
		t.Fatalf("replayed WAL: %v", replayed)
	}
	if current, err := st.GetRun(ctx, finished.RunID); err != nil || !reflect.DeepEqual(current, finishedBefore) {
		t.Fatalf("finished run changed: %+v, %v", current, err)
	}
	if records, err := st.ListRecordsAfter(ctx, finished.StreamID, 0, 10); err != nil ||
		len(records) != 1 || !proto.Equal(records[0], finishedTerminal) {
		t.Fatalf("finished run WAL changed: %v, %v", records, err)
	}

	pending, err := st.ListPendingTerminals(ctx, 10)
	if err != nil || len(pending) != 2 {
		t.Fatalf("pending terminals: %v, %v", pending, err)
	}
	byID := make(map[string]*agentdv1.CompleteRunRequest, len(pending))
	for _, report := range pending {
		byID[report.GetRunId()] = report
	}
	if !proto.Equal(byID[finished.RunID], finishedReport) {
		t.Fatalf("original completion report changed: %v", byID[finished.RunID])
	}
	if report := byID[leased.RunID]; report.GetLeaseEpoch() != 3 ||
		report.GetTerminalState() != agentdv1.RunState_RUN_STATE_UNKNOWN_RECONCILING ||
		report.GetCleanupState() != agentdv1.CleanupState_CLEANUP_STATE_UNKNOWN ||
		report.GetNativeSessionHandle() != leased.NativeSessionHandle ||
		!proto.Equal(report.GetCompletedAt(), replayed[2].GetObservedAt()) ||
		!proto.Equal(report.GetFailure(), replayed[2].GetControlEvent().GetFailure()) {
		t.Fatalf("reconciliation completion report: %v", report)
	}
	streams, err := st.ListUnackedEventStreams(ctx, 10)
	if err != nil || len(streams) != 1 || streams[0].StreamID != leased.StreamID ||
		streams[0].LatestSeq != 3 || streams[0].AckedSeq != 1 || streams[0].LeaseEpoch != 3 {
		t.Fatalf("WAL upload cursors: %+v, %v", streams, err)
	}
	if err := st.AdvanceAckedSeq(ctx, leased.StreamID, 2); err != nil {
		t.Fatal(err)
	}
	ready, err := st.ListReadyTerminalAttempts(ctx, 10)
	if err != nil || len(ready) != 1 || !proto.Equal(ready[0].Request, finishedReport) {
		t.Fatalf("ready terminals with unacknowledged terminal event: %+v, %v", ready, err)
	}
	if err := st.AdvanceAckedSeq(ctx, leased.StreamID, 3); err != nil {
		t.Fatal(err)
	}
	ready, err = st.ListReadyTerminalAttempts(ctx, 10)
	if err != nil || len(ready) != 2 || ready[0].Request.GetRunId() == ready[1].Request.GetRunId() {
		t.Fatalf("ready terminals after final WAL ACK: %+v, %v", ready, err)
	}
	for _, attempt := range ready {
		if !proto.Equal(attempt.Request, byID[attempt.Request.GetRunId()]) {
			t.Fatalf("unexpected report after final WAL ACK: %v", attempt.Request)
		}
	}

	if count, err := k.ReconcileInterruptedRuns(ctx); err != nil || count != 0 {
		t.Fatalf("second reconciliation: count=%d, %v", count, err)
	}
	if _, err := k.StartRun(ctx, &agentdv1.RunSpec{RunId: "live", RuntimeId: "fake"}, 7); err != nil {
		t.Fatal(err)
	}
	if count, err := k.ReconcileInterruptedRuns(ctx); err != nil || count != 0 {
		t.Fatalf("reconciliation with active run: count=%d, %v", count, err)
	}
	if held, err := k.HeldRunIDs(ctx); err != nil || len(held) != 1 || held[0] != "live" || len(completed) != 2 {
		t.Fatalf("active lease or completion events changed: held=%v completed=%+v, %v", held, completed, err)
	}
}

func TestKernelReconcilePastFullPageOfActiveRuns(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	st := openRecoveryStore(t, filepath.Join(t.TempDir(), "state.db"))
	k := openRecoveryKernel(t, st, nil)
	for i := range 128 {
		if _, err := k.StartRun(ctx, &agentdv1.RunSpec{RunId: fmt.Sprintf("active-%03d", i), RuntimeId: "fake"}, 0); err != nil {
			t.Fatal(err)
		}
	}
	orphan := spi.RunRecord{
		RunID: "orphan", SessionID: "orphan-session", StreamID: "orphan-stream", RuntimeID: "fake",
		State: agentdv1.RunState_RUN_STATE_WAITING_INTERACTION, StartedAt: time.Now().Add(time.Hour),
	}
	if err := st.UpsertRun(ctx, orphan); err != nil {
		t.Fatal(err)
	}
	// An old WAL row survives even though the stream cursor row is missing.
	previous := recoveryRecord(orphan, 1)
	if err := st.AppendRecord(ctx, previous); err != nil {
		t.Fatal(err)
	}
	if count, err := k.ReconcileInterruptedRuns(ctx); err != nil || count != 1 || k.ActiveRunCount() != 128 {
		t.Fatalf("reconcile past active page: count=%d, active=%d, %v", count, k.ActiveRunCount(), err)
	}
	records, err := st.ListRecordsAfter(ctx, orphan.StreamID, 0, 10)
	if err != nil || len(records) != 2 || !proto.Equal(records[0], previous) || records[1].GetSeq() != 2 ||
		records[1].GetControlEvent().GetKind() != agentdv1.ControlEventKind_CONTROL_EVENT_KIND_RUN_TERMINAL {
		t.Fatalf("restored stream WAL: %v, %v", records, err)
	}
	if run, err := k.GetRun(ctx, orphan.RunID); err != nil || run.GetLatestSeq() != 2 ||
		run.GetFailure().GetCode() != agentdv1.FailureCode_FAILURE_CODE_RESUME_UNSAFE {
		t.Fatalf("restored stream cursor and failure: %v, %v", run, err)
	}
}

func openRecoveryStore(t *testing.T, path string) *sqlite.Store {
	t.Helper()
	st, err := sqlite.Open(t.Context(), path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })
	return st
}

func openRecoveryKernel(t *testing.T, st spi.Store, bus spi.EventBus) *core.Kernel {
	t.Helper()
	runtimes := spi.NewRuntimeRegistry()
	runtimes.MustRegister(&recoveryDriver{})
	k := core.NewKernel(runtimes, nil, st, bus)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := k.Shutdown(ctx); err != nil {
			t.Error(err)
		}
	})
	return k
}

func recoveryRecord(run spi.RunRecord, seq uint64) *agentdv1.RecordEnvelope {
	return &agentdv1.RecordEnvelope{
		StreamId: run.StreamID, SessionId: run.SessionID, RunId: run.RunID, Seq: seq, ObservedAt: timestamppb.Now(),
		Payload: &agentdv1.RecordEnvelope_SemanticEvent{SemanticEvent: &agentdv1.SemanticEvent{
			Kind: agentdv1.SemanticEventKind_SEMANTIC_EVENT_KIND_ASSISTANT_TEXT_DELTA, Text: fmt.Sprintf("chunk %d", seq),
		}},
	}
}

type recoveryDriver struct{ fakeDriver }

func (d *recoveryDriver) OpenSession(ctx context.Context, req spi.OpenRequest) (spi.RuntimeSession, error) {
	session, err := d.fakeDriver.OpenSession(ctx, req)
	return recoverySession{RuntimeSession: session, streamID: req.Spec.GetRunId() + "-stream"}, err
}

type recoverySession struct {
	spi.RuntimeSession
	streamID string
}

func (s recoverySession) StreamID() string { return s.streamID }
