package sqlite_test

import (
	"path/filepath"
	"testing"
	"time"

	"agentd.dev/agentd/internal/spi"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
)

func TestLocalSyncRetryFollowsRevisionAcrossRestart(t *testing.T) {
	path := filepath.Join(t.TempDir(), "state.db")
	ctx := t.Context()
	st := openHybridStore(t, path)
	const id = "first"
	for _, runID := range []string{id, "second"} {
		requireHybridWrite(t, st.UpsertRun(ctx, spi.RunRecord{RunID: runID, SessionID: runID, RuntimeID: "fixture", StreamID: runID, State: pb.RunState_RUN_STATE_RUNNING}))
		requireHybridWrite(t, st.UpsertRunHybridMeta(ctx, spi.RunHybridMeta{RunID: runID, LocalSyncMode: pb.LocalSyncMode_LOCAL_SYNC_MODE_FULL_REDACTED}))
	}
	original, ok, err := st.GetRunHybridMeta(ctx, id)
	if !ok || err != nil {
		t.Fatalf("missing snapshot: %v", err)
	}
	later := time.Now().Add(20 * time.Second)
	requireHybridWrite(t, st.DeferLocalRunSync(ctx, id, 1, later))
	requireHybridWrite(t, st.Close())
	st = openHybridStore(t, path)
	first := func(want string) spi.PendingLocalRunSync {
		t.Helper()
		rows, err := st.ListPendingLocalRunSyncs(ctx, 1)
		if err != nil || len(rows) != 1 || rows[0].Run.GetRunId() != want {
			t.Fatalf("expected %s: %v %v", want, rows, err)
		}
		return rows[0]
	}
	first("second")
	requireHybridWrite(t, st.MarkLocalRunSyncAcked(ctx, "second", 1))
	row := first(id)
	if row.Failures != 1 || !row.RetryAt.Equal(later) || row.SyncRevision != 1 {
		t.Fatalf("lost retry schedule: %+v", row)
	}
	current, ok, err := st.GetRunHybridMeta(ctx, id)
	if !ok || err != nil || !current.UpdatedAt.Equal(original.UpdatedAt) || current.AckedSyncRevision != 0 {
		t.Fatalf("retry changed snapshot: %+v %v", current, err)
	}
	requireHybridWrite(t, st.UpdateRunCollaboration(ctx, id, pb.CollaborationMode_COLLABORATION_MODE_SHARED))
	requireHybridWrite(t, st.DeferLocalRunSync(ctx, id, 1, later))
	if row = first(id); row.SyncRevision != 2 || row.Failures != 0 || !row.RetryAt.IsZero() {
		t.Fatalf("late rejection delayed new revision: %+v", row)
	}
	requireHybridWrite(t, st.DeferLocalRunSync(ctx, id, 2, later))
	requireHybridWrite(t, st.MarkLocalRunSyncAcked(ctx, id, 1))
	if row = first(id); row.SyncRevision != 2 || row.Failures != 1 || !row.RetryAt.Equal(later) {
		t.Fatalf("late ACK cleared newer schedule: %+v", row)
	}
	requireHybridWrite(t, st.MarkLocalRunSyncAcked(ctx, id, 2))
	requireHybridWrite(t, st.DeferLocalRunSync(ctx, id, 2, later))
	rows, err := st.ListPendingLocalRunSyncs(ctx, 1)
	if err != nil || len(rows) != 0 {
		t.Fatalf("late rejection revived accepted revision: %+v %v", rows, err)
	}
}
