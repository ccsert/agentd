package sqlite_test

import (
	"context"
	"path/filepath"
	"reflect"
	"testing"
	"time"

	"agentd.dev/agentd/internal/spi"
	"agentd.dev/agentd/internal/store/sqlite"
	agentdv1 "agentd.dev/agentd/sdk/go/agentd/v1"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func TestSQLiteStoreWALOutboxAndDedup(t *testing.T) {
	ctx := context.Background()
	st, err := sqlite.Open(ctx, filepath.Join(t.TempDir(), "state.db"))
	if err != nil {
		t.Fatalf("open sqlite store: %v", err)
	}
	defer func() { _ = st.Close() }()

	if err := st.UpsertMachineState(ctx, "default", "mach-1", "https://cp.example.com"); err != nil {
		t.Fatalf("upsert machine state: %v", err)
	}
	gotID, ok, err := st.GetMachineID(ctx, "default")
	if err != nil || !ok || gotID != "mach-1" {
		t.Fatalf("unexpected machine id: %q ok=%v err=%v", gotID, ok, err)
	}

	now := time.Now().UTC()
	if err := st.UpsertRun(ctx, spi.RunRecord{
		RunID:        "run-1",
		SessionID:    "sess-1",
		RuntimeID:    "opencode",
		StreamID:     "stream-1",
		LeaseEpoch:   3,
		State:        agentdv1.RunState_RUN_STATE_RUNNING,
		CleanupState: agentdv1.CleanupState_CLEANUP_STATE_UNSPECIFIED,
		StartedAt:    now,
		UpdatedAt:    now,
	}); err != nil {
		t.Fatalf("upsert run: %v", err)
	}

	held, err := st.ListHeldRunIDs(ctx, 10)
	if err != nil || len(held) != 1 || held[0] != "run-1" {
		t.Fatalf("unexpected held_run_ids: %v err=%v", held, err)
	}

	if err := st.CreateEventStream(ctx, "stream-1", "", "run-1", "sess-1"); err != nil {
		t.Fatalf("create event stream: %v", err)
	}

	for _, seq := range []uint64{1, 2, 1} {
		err := st.AppendRecord(ctx, &agentdv1.RecordEnvelope{
			StreamId:   "stream-1",
			Seq:        seq,
			RunId:      "run-1",
			SessionId:  "sess-1",
			ObservedAt: timestamppb.Now(),
			Payload: &agentdv1.RecordEnvelope_SemanticEvent{
				SemanticEvent: &agentdv1.SemanticEvent{
					Kind: agentdv1.SemanticEventKind_SEMANTIC_EVENT_KIND_ASSISTANT_TEXT_DELTA,
					Text: "chunk",
				},
			},
		})
		if err != nil {
			t.Fatalf("append record seq=%d: %v", seq, err)
		}
	}

	recs, err := st.ListRecordsAfter(ctx, "stream-1", 0, 10)
	if err != nil || len(recs) != 2 || recs[0].GetSeq() != 1 || recs[1].GetSeq() != 2 {
		t.Fatalf("unexpected WAL replay: len=%d err=%v", len(recs), err)
	}

	if err := st.AdvanceAckedSeq(ctx, "stream-1", 2); err != nil {
		t.Fatalf("advance acked seq: %v", err)
	}
	latest, acked, err := st.GetStreamCursor(ctx, "stream-1")
	if err != nil || latest != 2 || acked != 2 {
		t.Fatalf("unexpected stream cursor: latest=%d acked=%d err=%v", latest, acked, err)
	}

	if err := st.EnqueueTerminal(ctx, &agentdv1.CompleteRunRequest{
		MachineId:     "mach-1",
		RunId:         "run-1",
		LeaseEpoch:    3,
		TerminalState: agentdv1.RunState_RUN_STATE_SUCCEEDED,
		CleanupState:  agentdv1.CleanupState_CLEANUP_STATE_CONFIRMED,
	}); err != nil {
		t.Fatalf("enqueue terminal: %v", err)
	}
	pending, err := st.ListPendingTerminals(ctx, 10)
	if err != nil || len(pending) != 1 || pending[0].GetRunId() != "run-1" {
		t.Fatalf("unexpected pending terminals: %v err=%v", pending, err)
	}
	if err := st.MarkTerminalAcked(ctx, "run-1"); err != nil {
		t.Fatalf("mark terminal acked: %v", err)
	}
	pending, err = st.ListPendingTerminals(ctx, 10)
	if err != nil || len(pending) != 0 {
		t.Fatalf("expected 0 pending terminals after ack, got %d err=%v", len(pending), err)
	}

	res := &agentdv1.CommandResult{
		CommandId:      "cmd-1",
		RunId:          "run-1",
		Accepted:       true,
		DeliveryStatus: agentdv1.DeliveryStatus_DELIVERY_STATUS_INJECTED,
	}
	if err := st.SaveCommandResult(ctx, res); err != nil {
		t.Fatalf("save command result: %v", err)
	}
	gotRes, found, err := st.GetCommandResult(ctx, "cmd-1")
	if err != nil || !found || gotRes.GetDeliveryStatus() != agentdv1.DeliveryStatus_DELIVERY_STATUS_INJECTED {
		t.Fatalf("unexpected command dedup lookup: found=%v res=%v err=%v", found, gotRes, err)
	}
}

func TestListUnackedEventStreams(t *testing.T) {
	ctx := t.Context()
	st, err := sqlite.Open(ctx, filepath.Join(t.TempDir(), "state.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })

	for _, fixture := range []struct {
		id    string
		epoch int64
		acked uint64
	}{
		{id: "leased", epoch: 7, acked: 1},
		{id: "already-acked", epoch: 3, acked: 2},
		{id: "local", acked: 0},
	} {
		if err := st.UpsertRun(ctx, spi.RunRecord{
			RunID: fixture.id, SessionID: fixture.id, StreamID: fixture.id,
			RuntimeID: "fake", LeaseEpoch: fixture.epoch, State: agentdv1.RunState_RUN_STATE_RUNNING,
		}); err != nil {
			t.Fatal(err)
		}
		if err := st.CreateEventStream(ctx, fixture.id, "", fixture.id, fixture.id); err != nil {
			t.Fatal(err)
		}
		for _, seq := range []uint64{1, 2} {
			if err := st.AppendRecord(ctx, &agentdv1.RecordEnvelope{
				StreamId: fixture.id, RunId: fixture.id, SessionId: fixture.id, Seq: seq,
			}); err != nil {
				t.Fatal(err)
			}
		}
		if err := st.AdvanceAckedSeq(ctx, fixture.id, fixture.acked); err != nil {
			t.Fatal(err)
		}
	}
	streams, err := st.ListUnackedEventStreams(ctx, 1)
	if err != nil || len(streams) != 1 || streams[0] != (spi.UnackedStream{
		StreamID: "leased", RunID: "leased", SessionID: "leased", LatestSeq: 2, AckedSeq: 1, LeaseEpoch: 7,
	}) {
		t.Fatalf("list unacked streams: %+v, %v", streams, err)
	}
	if err := st.AdvanceAckedSeq(ctx, "leased", 200); err != nil {
		t.Fatal(err)
	}
	latest, acked, err := st.GetStreamCursor(ctx, "leased")
	if err != nil || latest != 2 || acked != 2 {
		t.Fatalf("ack was not clamped to the WAL: %d/%d, %v", acked, latest, err)
	}
	streams, err = st.ListUnackedEventStreams(ctx, 64)
	if err != nil || len(streams) != 0 {
		t.Fatalf("expected all leased streams to be caught up: %+v, %v", streams, err)
	}
}

func TestListInterruptedRuns(t *testing.T) {
	ctx := t.Context()
	st, err := sqlite.Open(ctx, filepath.Join(t.TempDir(), "state.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })

	earlier := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	later := earlier.Add(time.Second)
	for _, fixture := range []struct {
		id    string
		state agentdv1.RunState
		start time.Time
	}{
		{"waiting", agentdv1.RunState_RUN_STATE_WAITING_INTERACTION, earlier},
		{"claimed", agentdv1.RunState_RUN_STATE_CLAIMED, earlier},
		{"a-running", agentdv1.RunState_RUN_STATE_RUNNING, later},
		{"queued", agentdv1.RunState_RUN_STATE_QUEUED, earlier},
		{"succeeded", agentdv1.RunState_RUN_STATE_SUCCEEDED, earlier},
		{"failed", agentdv1.RunState_RUN_STATE_FAILED, earlier},
		{"cancelled", agentdv1.RunState_RUN_STATE_CANCELLED, earlier},
		{"unknown", agentdv1.RunState_RUN_STATE_UNKNOWN_RECONCILING, earlier},
	} {
		if err := st.UpsertRun(ctx, spi.RunRecord{
			RunID: fixture.id, StreamID: fixture.id + "-stream", SessionID: "session", RuntimeID: "fake",
			State: fixture.state, LeaseEpoch: 3, CleanupState: agentdv1.CleanupState_CLEANUP_STATE_UNKNOWN,
			NativeSessionHandle: "native", Workdir: t.TempDir(), StartedAt: fixture.start, UpdatedAt: later,
		}); err != nil {
			t.Fatal(err)
		}
	}

	assertPage := func(page []spi.RunRecord, err error, want ...string) {
		t.Helper()
		if err != nil || len(page) != len(want) {
			t.Fatalf("list interrupted runs: got %+v, %v, want %v", page, err, want)
		}
		for i, id := range want {
			run, err := st.GetRun(ctx, id)
			if err != nil || !reflect.DeepEqual(page[i], run) {
				t.Fatalf("run %d: got %+v, want %+v, %v", i, page[i], run, err)
			}
		}
	}
	all, err := st.ListInterruptedRuns(ctx, 10)
	assertPage(all, err, "claimed", "waiting", "a-running")
	first, err := st.ListInterruptedRuns(ctx, 1)
	assertPage(first, err, "claimed")
	rest, err := st.ListInterruptedRunsAfter(ctx, first[0], 2)
	assertPage(rest, err, "waiting", "a-running")
}

func TestRecordCursorRejectsSQLiteOverflow(t *testing.T) {
	st, err := sqlite.Open(t.Context(), filepath.Join(t.TempDir(), "state.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	if _, err := st.ListRecordsAfter(t.Context(), "stream", 1<<63-1, 1); err != nil {
		t.Fatalf("max signed cursor: %v", err)
	}
	if _, err := st.ListRecordsAfter(t.Context(), "stream", 1<<63, 1); err == nil {
		t.Fatal("accepted a cursor outside SQLite's integer range")
	}
}
