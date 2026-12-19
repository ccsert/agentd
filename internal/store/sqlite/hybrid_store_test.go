package sqlite_test

import (
	"database/sql"
	"errors"
	"path/filepath"
	"reflect"
	"testing"
	"time"

	"agentd.dev/agentd/db"
	"agentd.dev/agentd/internal/spi"
	"agentd.dev/agentd/internal/store/sqlite"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func openHybridStore(t *testing.T, path string) *sqlite.Store {
	t.Helper()
	st, err := sqlite.Open(t.Context(), path)
	requireHybridWrite(t, err)
	t.Cleanup(func() { _ = st.Close() })
	return st
}

func requireHybridWrite(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func TestHybridMigrationUpgradesAndReopens(t *testing.T) {
	ctx := t.Context()
	path := filepath.Join(t.TempDir(), "state.db")
	old, err := sql.Open("sqlite", path)
	requireHybridWrite(t, err)
	defer func() { _ = old.Close() }()
	schema, err := db.MigrationsFS.ReadFile("migrations/0001_init.sql")
	requireHybridWrite(t, err)
	_, err = old.ExecContext(ctx, string(schema))
	requireHybridWrite(t, err)
	_, err = old.ExecContext(ctx, `
INSERT INTO runs (run_id, session_id, runtime_id, stream_id, lease_epoch, state, started_at, updated_at)
VALUES ('legacy', 'session', 'test', 'stream', 0, 'running', '2026-01-01T00:00:00Z', '2026-01-01T00:00:00Z');
`)
	requireHybridWrite(t, err)
	requireHybridWrite(t, old.Close())

	st := openHybridStore(t, path)
	if _, found, err := st.GetRunHybridMeta(ctx, "legacy"); err != nil || found {
		t.Fatalf("legacy metadata = found %v, err %v", found, err)
	}
	runs, err := st.ListRuns(ctx, spi.RunListFilter{})
	if err != nil || len(runs) != 1 || runs[0].GetRunId() != "legacy" ||
		runs[0].GetOrigin() != pb.RunOrigin_RUN_ORIGIN_LOCAL ||
		runs[0].GetLocalSyncMode() != pb.LocalSyncMode_LOCAL_SYNC_MODE_OFF ||
		runs[0].GetCollaborationMode() != pb.CollaborationMode_COLLABORATION_MODE_LOCAL_ONLY {
		t.Fatalf("legacy runs = %v, err %v", runs, err)
	}
	requireHybridWrite(t, st.UpsertRunHybridMeta(ctx, spi.RunHybridMeta{
		RunID: "legacy", LocalSyncMode: pb.LocalSyncMode_LOCAL_SYNC_MODE_METADATA_USAGE,
		WorkspaceSummary: &pb.WorkspaceSummary{}, FinalSummary: "done",
	}))
	requireHybridWrite(t, st.Close())

	reopened := openHybridStore(t, path)
	meta, found, err := reopened.GetRunHybridMeta(ctx, "legacy")
	if err != nil || !found || meta.SyncRevision != 1 || meta.FinalSummary != "done" || meta.WorkspaceSummary == nil {
		t.Fatalf("reopened metadata = %+v, found %v, err %v", meta, found, err)
	}
}

func TestLocalRunSyncRevisions(t *testing.T) {
	ctx := t.Context()
	st := openHybridStore(t, filepath.Join(t.TempDir(), "state.db"))
	requireHybridWrite(t, st.UpsertRun(ctx, spi.RunRecord{
		RunID: "run", SessionID: "session", RuntimeID: "runtime", StreamID: "stream",
		State: pb.RunState_RUN_STATE_RUNNING, NativeSessionHandle: "native",
	}))
	meta := spi.RunHybridMeta{
		RunID: "run", LocalSyncMode: pb.LocalSyncMode_LOCAL_SYNC_MODE_METADATA_USAGE, Model: "model",
		WorkspaceSummary: &pb.WorkspaceSummary{
			Mode: pb.WorkspaceMode_WORKSPACE_MODE_GIT_WORKTREE, RepoUrl: "https://example.invalid/repo",
			BaseRef: "main", CheckoutBranch: "topic", HeadSha: "abc", WorkspaceRef: "workspace",
		},
		CorrelationRef: map[string]string{"external_id": "external"},
		Metadata:       map[string]string{"label": "value"},
	}
	assertPending := func(want int64) spi.PendingLocalRunSync {
		t.Helper()
		rows, err := st.ListPendingLocalRunSyncs(ctx, 1)
		if err != nil {
			t.Fatal(err)
		}
		if want == 0 && len(rows) == 0 {
			return spi.PendingLocalRunSync{}
		}
		if len(rows) != 1 || rows[0].SyncRevision != want {
			t.Fatalf("pending = %+v, want revision %d", rows, want)
		}
		return rows[0]
	}
	requireHybridWrite(t, st.UpsertRunHybridMeta(ctx, meta))
	snapshot := assertPending(1).Run
	if snapshot.GetModel() != meta.Model || snapshot.GetNativeSessionHandle() != "native" ||
		snapshot.GetCollaborationMode() != pb.CollaborationMode_COLLABORATION_MODE_LOCAL_ONLY ||
		snapshot.GetLocalSyncMode() != meta.LocalSyncMode ||
		!proto.Equal(snapshot.GetWorkspaceSummary(), meta.WorkspaceSummary) ||
		!reflect.DeepEqual(snapshot.GetCorrelationRef(), meta.CorrelationRef) ||
		!reflect.DeepEqual(snapshot.GetMetadata(), meta.Metadata) {
		t.Fatalf("pending summary = %v", snapshot)
	}
	requireHybridWrite(t, st.UpdateRunCollaboration(ctx, "run", pb.CollaborationMode_COLLABORATION_MODE_SHARED))
	requireHybridWrite(t, st.MarkLocalRunSyncAcked(ctx, "run", 1))
	if got := assertPending(2).Run.GetCollaborationMode(); got != pb.CollaborationMode_COLLABORATION_MODE_SHARED {
		t.Fatalf("collaboration = %s", got)
	}
	requireHybridWrite(t, st.MarkLocalRunSyncAcked(ctx, "run", 500))
	requireHybridWrite(t, st.MarkLocalRunSyncAcked(ctx, "run", 1))
	assertPending(0)
	persisted, found, err := st.GetRunHybridMeta(ctx, meta.RunID)
	if err != nil || !found || persisted.AckedSyncRevision != 2 || persisted.SyncRevision != 2 || persisted.UpdatedAt.IsZero() {
		t.Fatalf("acked metadata = %+v, found %v, err %v", persisted, found, err)
	}
	persisted.FinalSummary = "done"
	requireHybridWrite(t, st.UpsertRunHybridMeta(ctx, persisted))
	if got := assertPending(3).FinalSummary; got != "done" {
		t.Fatalf("final summary = %q", got)
	}
	if err := st.UpdateRunCollaboration(ctx, "missing", pb.CollaborationMode_COLLABORATION_MODE_SHARED); !errors.Is(err, spi.ErrRunHybridMetaNotFound) {
		t.Fatalf("missing collaboration update = %v", err)
	}
	if err := st.MarkLocalRunSyncAcked(ctx, "missing", 1); !errors.Is(err, spi.ErrRunHybridMetaNotFound) {
		t.Fatalf("missing sync ACK = %v", err)
	}
}

func TestHybridSyncFiltersStreamsAndRuns(t *testing.T) {
	ctx := t.Context()
	st := openHybridStore(t, filepath.Join(t.TempDir(), "state.db"))
	for _, tc := range []struct {
		id    string
		mode  pb.LocalSyncMode
		epoch int64
	}{
		{"full", pb.LocalSyncMode_LOCAL_SYNC_MODE_FULL_REDACTED, 0},
		{"metadata", pb.LocalSyncMode_LOCAL_SYNC_MODE_METADATA_USAGE, 0},
		{"off", pb.LocalSyncMode_LOCAL_SYNC_MODE_OFF, 0},
		{"remote", pb.LocalSyncMode_LOCAL_SYNC_MODE_FULL_REDACTED, 7},
		{"legacy", pb.LocalSyncMode_LOCAL_SYNC_MODE_UNSPECIFIED, 0},
	} {
		ctx := t.Context()
		streamID := "stream-" + tc.id
		requireHybridWrite(t, st.UpsertRun(ctx, spi.RunRecord{
			RunID: tc.id, SessionID: "session", StreamID: streamID, LeaseEpoch: tc.epoch,
		}))
		if tc.mode != pb.LocalSyncMode_LOCAL_SYNC_MODE_UNSPECIFIED {
			meta := spi.RunHybridMeta{RunID: tc.id, LocalSyncMode: tc.mode}
			if tc.epoch > 0 {
				meta.Origin = pb.RunOrigin_RUN_ORIGIN_CONTROL_PLANE
			}
			requireHybridWrite(t, st.UpsertRunHybridMeta(ctx, meta))
		}
		requireHybridWrite(t, st.CreateEventStream(ctx, streamID, "", tc.id, "session"))
		for _, seq := range []uint64{1, 2} {
			requireHybridWrite(t, st.AppendRecord(ctx, &pb.RecordEnvelope{
				RunId: tc.id, StreamId: streamID, SessionId: "session", Seq: seq,
			}))
		}
		requireHybridWrite(t, st.AdvanceAckedSeq(ctx, streamID, 1))
	}
	streams, err := st.ListUnackedLocalEventStreams(ctx, 10)
	if err != nil || len(streams) != 0 {
		t.Fatalf("unacked streams before initial run sync ack = %+v, err %v", streams, err)
	}
	pending, err := st.ListPendingLocalRunSyncs(ctx, 10)
	if err != nil || len(pending) != 2 {
		t.Fatalf("pending = %+v, err %v", pending, err)
	}
	for _, entry := range pending {
		if id := entry.Run.GetRunId(); (id != "full" && id != "metadata") || entry.Run.GetLatestSeq() != 2 {
			t.Fatalf("unexpected pending summary %v", entry.Run)
		}
	}
	limited, err := st.ListPendingLocalRunSyncs(ctx, 1)
	if err != nil || len(limited) != 1 {
		t.Fatalf("limited pending = %v, err %v", limited, err)
	}
	requireHybridWrite(t, st.MarkLocalRunSyncAcked(ctx, "full", 1))
	streams, err = st.ListUnackedLocalEventStreams(ctx, 10)
	wantStreams := []spi.LocalUnackedStream{{StreamID: "stream-full", RunID: "full", SessionID: "session", LatestSeq: 2, AckedSeq: 1}}
	if err != nil || !reflect.DeepEqual(streams, wantStreams) {
		t.Fatalf("unacked streams = %+v, err %v", streams, err)
	}
	requireHybridWrite(t, st.AdvanceAckedSeq(ctx, "stream-full", 2))
	streams, err = st.ListUnackedLocalEventStreams(ctx, 10)
	if err != nil || len(streams) != 0 {
		t.Fatalf("after ACK streams = %v, err %v", streams, err)
	}
}

func TestMarkLocalRunSyncAckedRecoversRejectedTerminalStream(t *testing.T) {
	ctx := t.Context()
	st := openHybridStore(t, filepath.Join(t.TempDir(), "state.db"))
	completed := time.Now().UTC().Add(-time.Hour)
	for _, tc := range []struct {
		id     string
		reason string
	}{
		{"offline-term", spi.LocalUploadRejectNotFound},
		{"policy-denied", spi.LocalUploadRejectPermissionDenied},
	} {
		streamID := "stream-" + tc.id
		requireHybridWrite(t, st.UpsertRun(ctx, spi.RunRecord{
			RunID: tc.id, SessionID: "session", StreamID: streamID,
			State: pb.RunState_RUN_STATE_SUCCEEDED, CompletedAt: &completed,
		}))
		requireHybridWrite(t, st.UpsertRunHybridMeta(ctx, spi.RunHybridMeta{
			RunID: tc.id, Origin: pb.RunOrigin_RUN_ORIGIN_LOCAL,
			LocalSyncMode: pb.LocalSyncMode_LOCAL_SYNC_MODE_FULL_REDACTED,
		}))
		requireHybridWrite(t, st.CreateEventStream(ctx, streamID, "", tc.id, "session"))
		requireHybridWrite(t, st.AppendRecord(ctx, &pb.RecordEnvelope{
			RunId: tc.id, StreamId: streamID, SessionId: "session", Seq: 1,
		}))
		changed, err := st.RejectLocalEventStream(ctx, streamID, tc.reason)
		if err != nil || !changed {
			t.Fatalf("reject %s: changed=%v err=%v", tc.id, changed, err)
		}
		requireHybridWrite(t, st.MarkLocalRunSyncAcked(ctx, tc.id, 1))
	}
	streams, err := st.ListUnackedLocalEventStreams(ctx, 10)
	want := []spi.LocalUnackedStream{{
		StreamID: "stream-offline-term", RunID: "offline-term", SessionID: "session",
		LatestSeq: 1, AckedSeq: 0, Terminal: true,
	}}
	if err != nil || !reflect.DeepEqual(streams, want) {
		t.Fatalf("recovered streams = %+v, err %v", streams, err)
	}
}

func TestMigration0009PreservesLegacyRejectedStreams(t *testing.T) {
	ctx := t.Context()
	path := filepath.Join(t.TempDir(), "legacy-rejected.db")
	old, err := sql.Open("sqlite", path)
	requireHybridWrite(t, err)
	defer old.Close()
	_, err = old.ExecContext(ctx, `CREATE TABLE schema_migrations (name TEXT PRIMARY KEY)`)
	requireHybridWrite(t, err)
	for _, name := range []string{
		"0001_init.sql",
		"0002_hybrid_sync_and_capabilities.sql",
		"0003_workspace_group_and_visibility.sql",
		"0004_operation_idempotency.sql",
		"0005_managed_artifacts_and_snapshots.sql",
		"0006_run_extras_and_recovery.sql",
		"0007_local_stream_rejection.sql",
		"0008_run_interactions.sql",
	} {
		schema, err := db.MigrationsFS.ReadFile("migrations/" + name)
		requireHybridWrite(t, err)
		_, err = old.ExecContext(ctx, string(schema))
		requireHybridWrite(t, err)
		_, err = old.ExecContext(ctx, `INSERT INTO schema_migrations (name) VALUES (?)`, name)
		requireHybridWrite(t, err)
	}
	expired := time.Now().UTC().Add(-48 * time.Hour)
	at := expired.Format(time.RFC3339Nano)
	var records []*pb.RecordEnvelope
	for _, tc := range []struct {
		id          string
		state       string
		completedAt *string
		ackedRev    int64
	}{
		{id: "legacy-acked", state: "succeeded", completedAt: &at, ackedRev: 1},
		{id: "legacy-unregistered", state: "succeeded", completedAt: &at},
		{id: "legacy-active", state: "running", ackedRev: 1},
	} {
		streamID := "stream-" + tc.id
		_, err = old.ExecContext(ctx, `
INSERT INTO runs (run_id, session_id, runtime_id, stream_id, lease_epoch, state, started_at, updated_at, completed_at)
VALUES (?, 'session', 'test', ?, 0, ?, ?, ?, ?);
`, tc.id, streamID, tc.state, at, at, tc.completedAt)
		requireHybridWrite(t, err)
		_, err = old.ExecContext(ctx, `
INSERT INTO run_hybrid_meta (run_id, origin, local_sync_mode, sync_revision, acked_sync_revision, updated_at)
VALUES (?, 'local', 'full_redacted', 1, ?, ?);
`, tc.id, tc.ackedRev, at)
		requireHybridWrite(t, err)
		_, err = old.ExecContext(ctx, `
INSERT INTO event_streams (stream_id, run_id, session_id, latest_seq, acked_seq, created_at, updated_at, local_upload_rejected)
VALUES (?, ?, 'session', 2, 1, ?, ?, 1);
`, streamID, tc.id, at, at)
		requireHybridWrite(t, err)
		record := &pb.RecordEnvelope{
			RunId: tc.id, SessionId: "session", StreamId: streamID, Seq: 2, ObservedAt: timestamppb.New(expired),
			Payload: &pb.RecordEnvelope_SemanticEvent{SemanticEvent: &pb.SemanticEvent{
				Kind: pb.SemanticEventKind_SEMANTIC_EVENT_KIND_ASSISTANT_TEXT_DELTA, Text: "legacy record",
			}},
		}
		payload, err := proto.Marshal(record)
		requireHybridWrite(t, err)
		_, err = old.ExecContext(ctx, `
INSERT INTO event_wal (stream_id, seq, run_id, session_id, observed_at, payload_proto)
VALUES (?, 2, ?, 'session', ?, ?);
`, streamID, tc.id, at, payload)
		requireHybridWrite(t, err)
		records = append(records, record)
	}
	requireHybridWrite(t, old.Close())

	st := openHybridStore(t, path)
	requireHybridWrite(t, st.MarkLocalRunSyncAcked(ctx, "legacy-unregistered", 1))
	requireHybridWrite(t, st.UpsertCapabilityBundle(ctx, "test", &pb.CapabilityBundle{BundleVersion: "updated"}, true))
	streams, err := st.ListUnackedLocalEventStreams(ctx, 10)
	if err != nil || len(streams) != 0 {
		t.Fatalf("legacy rejected streams became eligible for upload: %+v, err %v", streams, err)
	}

	cutoff := time.Now().UTC().Add(-24 * time.Hour)
	deletedRuns, deletedRecords, err := st.PruneExpiredTerminalRuns(ctx, cutoff, false, 100)
	if err != nil || deletedRuns != 0 || deletedRecords != 0 {
		t.Fatalf("GC pruned legacy rejected run: runs=%d records=%d err=%v", deletedRuns, deletedRecords, err)
	}
	for _, record := range records {
		latest, acked, err := st.GetStreamCursor(ctx, record.GetStreamId())
		if err != nil || latest != 2 || acked != 1 {
			t.Fatalf("legacy cursor for %s = %d/%d, err %v", record.GetStreamId(), acked, latest, err)
		}
		got, err := st.ListRecordsAfter(ctx, record.GetStreamId(), acked, 10)
		if err != nil || len(got) != 1 || !proto.Equal(got[0], record) {
			t.Fatalf("local replay for %s = %v, err %v", record.GetStreamId(), got, err)
		}
	}
}

func TestGCProtectsUnackedLocalFullRedactedWAL(t *testing.T) {
	ctx := t.Context()
	st := openHybridStore(t, filepath.Join(t.TempDir(), "state.db"))
	expired := time.Now().UTC().Add(-48 * time.Hour)
	cutoff := time.Now().UTC().Add(-24 * time.Hour)

	seedExpired := func(id string, mode pb.LocalSyncMode, ackMeta bool, ackWAL uint64, rejectReason string) {
		t.Helper()
		streamID := "stream-" + id
		requireHybridWrite(t, st.UpsertRun(ctx, spi.RunRecord{
			RunID: id, SessionID: "session", StreamID: streamID,
			State: pb.RunState_RUN_STATE_SUCCEEDED, CompletedAt: &expired,
		}))
		requireHybridWrite(t, st.UpsertRunHybridMeta(ctx, spi.RunHybridMeta{
			RunID: id, Origin: pb.RunOrigin_RUN_ORIGIN_LOCAL, LocalSyncMode: mode,
		}))
		if ackMeta {
			requireHybridWrite(t, st.MarkLocalRunSyncAcked(ctx, id, 1))
		}
		requireHybridWrite(t, st.CreateEventStream(ctx, streamID, "", id, "session"))
		requireHybridWrite(t, st.AppendRecord(ctx, &pb.RecordEnvelope{
			RunId: id, StreamId: streamID, SessionId: "session", Seq: 1,
		}))
		if ackWAL > 0 {
			requireHybridWrite(t, st.AdvanceAckedSeq(ctx, streamID, ackWAL))
		}
		if rejectReason != "" {
			if _, err := st.RejectLocalEventStream(ctx, streamID, rejectReason); err != nil {
				t.Fatal(err)
			}
		}
	}

	seedExpired("full-pending-wal", pb.LocalSyncMode_LOCAL_SYNC_MODE_FULL_REDACTED, true, 0, "")
	seedExpired("full-acked", pb.LocalSyncMode_LOCAL_SYNC_MODE_FULL_REDACTED, true, 1, "")
	seedExpired("full-rejected", pb.LocalSyncMode_LOCAL_SYNC_MODE_FULL_REDACTED, true, 0, spi.LocalUploadRejectPermissionDenied)
	seedExpired("meta-only", pb.LocalSyncMode_LOCAL_SYNC_MODE_METADATA_USAGE, true, 0, "")

	deletedRuns, deletedRecords, err := st.PruneExpiredTerminalRuns(ctx, cutoff, false, 100)
	if err != nil {
		t.Fatal(err)
	}
	if deletedRuns != 3 || deletedRecords != 3 {
		t.Fatalf("pruned %d runs / %d records, want 3 / 3", deletedRuns, deletedRecords)
	}
	if _, err := st.GetRun(ctx, "full-pending-wal"); err != nil {
		t.Fatalf("GC deleted local full_redacted run with unacked WAL: %v", err)
	}
	if recs, err := st.ListRecordsAfter(ctx, "stream-full-pending-wal", 0, 10); err != nil || len(recs) != 1 {
		t.Fatalf("GC deleted unacked local WAL records: len=%d err=%v", len(recs), err)
	}
	// Once WAL is acknowledged, GC can prune the expired run.
	requireHybridWrite(t, st.AdvanceAckedSeq(ctx, "stream-full-pending-wal", 1))
	deletedRuns, deletedRecords, err = st.PruneExpiredTerminalRuns(ctx, cutoff, false, 100)
	if err != nil || deletedRuns != 1 || deletedRecords != 1 {
		t.Fatalf("after WAL ack pruned %d runs / %d records, err=%v", deletedRuns, deletedRecords, err)
	}
}

func TestHybridListRunsPagesAndFilters(t *testing.T) {
	ctx := t.Context()
	st := openHybridStore(t, filepath.Join(t.TempDir(), "state.db"))
	base := time.Date(2026, 12, 1, 2, 3, 4, 0, time.UTC)
	for _, rec := range []spi.RunRecord{
		{RunID: "a", SessionID: "same", StartedAt: base.Add(100 * time.Millisecond), State: pb.RunState_RUN_STATE_RUNNING},
		{RunID: "b", SessionID: "same", StartedAt: base.Add(110 * time.Millisecond), State: pb.RunState_RUN_STATE_SUCCEEDED},
		{RunID: "c", SessionID: "same", StartedAt: base.Add(110 * time.Millisecond), State: pb.RunState_RUN_STATE_RUNNING},
		{RunID: "failed", SessionID: "same", StartedAt: base.Add(time.Second), State: pb.RunState_RUN_STATE_FAILED},
		{RunID: "remote", SessionID: "same", StartedAt: base.Add(time.Second), State: pb.RunState_RUN_STATE_RUNNING, LeaseEpoch: 2},
		{RunID: "other", SessionID: "other", StartedAt: base.Add(time.Second), State: pb.RunState_RUN_STATE_RUNNING},
		{RunID: "whole", SessionID: "same", StartedAt: base, State: pb.RunState_RUN_STATE_RUNNING},
	} {
		requireHybridWrite(t, st.UpsertRun(ctx, rec))
	}
	requireHybridWrite(t, st.UpsertRunHybridMeta(ctx, spi.RunHybridMeta{
		RunID: "b", Model: "model", WorkspaceSummary: &pb.WorkspaceSummary{HeadSha: "abc"},
	}))
	filter := spi.RunListFilter{
		Limit: 2, Origin: pb.RunOrigin_RUN_ORIGIN_LOCAL, SessionID: "same",
		States: []pb.RunState{pb.RunState_RUN_STATE_RUNNING, pb.RunState_RUN_STATE_SUCCEEDED},
	}
	first, err := st.ListRuns(ctx, filter)
	if err != nil || len(first) != 2 || first[0].GetRunId() != "c" || first[1].GetRunId() != "b" ||
		first[1].GetModel() != "model" || first[1].GetWorkspaceSummary().GetHeadSha() != "abc" {
		t.Fatalf("first page = %v, err %v", first, err)
	}
	filter.After = &spi.RunListCursor{StartedAt: first[1].GetStartedAt().AsTime(), RunID: first[1].GetRunId()}
	next, err := st.ListRuns(ctx, filter)
	if err != nil || len(next) != 2 || next[0].GetRunId() != "a" || next[1].GetRunId() != "whole" ||
		next[1].GetWorkspaceSummary() != nil {
		t.Fatalf("second page = %v, err %v", next, err)
	}
	filter.After = &spi.RunListCursor{StartedAt: next[1].GetStartedAt().AsTime(), RunID: next[1].GetRunId()}
	end, err := st.ListRuns(ctx, filter)
	if err != nil || len(end) != 0 {
		t.Fatalf("final page = %v, err %v", end, err)
	}
	remote, err := st.ListRuns(ctx, spi.RunListFilter{Origin: pb.RunOrigin_RUN_ORIGIN_CONTROL_PLANE})
	if err != nil || len(remote) != 1 || remote[0].GetRunId() != "remote" ||
		remote[0].GetOrigin() != pb.RunOrigin_RUN_ORIGIN_CONTROL_PLANE {
		t.Fatalf("remote page = %v, err %v", remote, err)
	}
}

func TestCapabilityBundlePersistence(t *testing.T) {
	ctx := t.Context()
	path := filepath.Join(t.TempDir(), "state.db")
	st := openHybridStore(t, path)
	if bundle, found, err := st.GetCapabilityBundle(ctx, "profile"); err != nil || found || bundle != nil {
		t.Fatalf("missing bundle = %v, found %v, err %v", bundle, found, err)
	}
	bundle := &pb.CapabilityBundle{
		BundleVersion: "v1",
		UpdatedAt:     timestamppb.Now(),
		McpServers:    []*pb.McpServerSpec{{Name: "tools", Locked: true}},
		InstructionLayers: []*pb.InstructionLayer{
			{Id: "instructions", Scope: "profile", Priority: 10, Content: "instructions", Locked: true},
		},
		Policy: &pb.PolicyGuardrails{
			AllowedRuntimes: []string{"runtime"}, AllowedWorkspaceModes: []pb.WorkspaceMode{pb.WorkspaceMode_WORKSPACE_MODE_DOCKER},
			RequireIsolatedRemoteWorkspace: true, MaxLocalSyncMode: pb.LocalSyncMode_LOCAL_SYNC_MODE_FULL_REDACTED,
		},
		EnvDefaults: map[string]string{"SETTING": "on"},
		Metadata:    map[string]string{"channel": "stable"},
	}
	requireHybridWrite(t, st.UpsertCapabilityBundle(ctx, "profile", bundle, false))
	requireHybridWrite(t, st.UpsertCapabilityBundle(ctx, "other", &pb.CapabilityBundle{}, false))
	bundle.BundleVersion = "v2"
	bundle.Policy.MaxDurationSeconds = 42
	requireHybridWrite(t, st.UpsertCapabilityBundle(ctx, "profile", bundle, false))
	requireHybridWrite(t, st.Close())

	reopened := openHybridStore(t, path)
	got, found, err := reopened.GetCapabilityBundle(ctx, "profile")
	if err != nil || !found || !proto.Equal(got, bundle) {
		t.Fatalf("reopened bundle = %v, found %v, err %v", got, found, err)
	}
	other, found, err := reopened.GetCapabilityBundle(ctx, "other")
	if err != nil || !found || !proto.Equal(other, &pb.CapabilityBundle{}) {
		t.Fatalf("other bundle = %v, found %v, err %v", other, found, err)
	}
}

func TestWorkspaceGroupMigrationAndQueries(t *testing.T) {
	ctx := t.Context()
	path := filepath.Join(t.TempDir(), "migration.db")
	old, err := sql.Open("sqlite", path)
	requireHybridWrite(t, err)
	for _, name := range []string{"0001_init.sql", "0002_hybrid_sync_and_capabilities.sql"} {
		schema, err := db.MigrationsFS.ReadFile("migrations/" + name)
		requireHybridWrite(t, err)
		_, err = old.ExecContext(ctx, string(schema))
		requireHybridWrite(t, err)
	}
	_, err = old.ExecContext(ctx, `
 INSERT INTO runs (run_id, session_id, runtime_id, stream_id, lease_epoch, state, started_at, updated_at)
 VALUES ('legacy', 'session', 'test', 'stream', 0, 'running', '2026-01-01T00:00:00Z', '2026-01-01T00:00:00Z');
 INSERT INTO run_hybrid_meta (run_id, updated_at) VALUES ('legacy', '2026-01-01T00:00:00Z');
 `)
	requireHybridWrite(t, err)
	requireHybridWrite(t, old.Close())
	st := openHybridStore(t, path)
	meta, found, err := st.GetRunHybridMeta(ctx, "legacy")
	if err != nil || !found || meta.AgentVisibility != pb.AgentVisibility_AGENT_VISIBILITY_OFF || meta.WorkspaceGroup != "" {
		t.Fatalf("legacy metadata: %+v, %v, %v", meta, found, err)
	}
	for _, id := range []string{"self", "peer", "external"} {
		group := "group"
		if id == "external" {
			group = "other"
		}
		requireHybridWrite(t, st.UpsertRun(ctx, spi.RunRecord{RunID: id, SessionID: "session", RuntimeID: "test", StreamID: id, State: pb.RunState_RUN_STATE_RUNNING}))
		requireHybridWrite(t, st.UpsertRunHybridMeta(ctx, spi.RunHybridMeta{
			RunID: id, WorkspaceGroup: group, AgentVisibility: pb.AgentVisibility_AGENT_VISIBILITY_SIBLINGS_READONLY,
			WorkspaceSummary: &pb.WorkspaceSummary{ShadowGit: true, BaseSha: "base"}, FinalSummary: "done",
		}))
	}
	requireHybridWrite(t, st.Close())
	st = openHybridStore(t, path)
	runs, err := st.ListRuns(ctx, spi.RunListFilter{WorkspaceGroup: "group", Limit: 2})
	if err != nil || len(runs) != 2 || runs[0].GetAgentVisibility() != pb.AgentVisibility_AGENT_VISIBILITY_SIBLINGS_READONLY {
		t.Fatalf("grouped runs: %v / %v", runs, err)
	}
	siblings, err := st.ListRunsByWorkspaceGroup(ctx, "group", "self", 1)
	if err != nil || len(siblings) != 1 || siblings[0].GetRunId() != "peer" || siblings[0].GetBaseSha() != "base" || siblings[0].GetFinalSummary() != "done" {
		t.Fatalf("siblings: %v / %v", siblings, err)
	}
}

func TestRunListDetectsOnlyOwnedRemovedWorkspace(t *testing.T) {
	ctx := t.Context()
	st := openHybridStore(t, filepath.Join(t.TempDir(), "state.db"))
	requireHybridWrite(t, st.UpsertRun(ctx, spi.RunRecord{RunID: "a", SessionID: "one", Workdir: "/work", StartedAt: time.Now(), State: pb.RunState_RUN_STATE_SUCCEEDED}))
	requireHybridWrite(t, st.UpsertRunHybridMeta(ctx, spi.RunHybridMeta{RunID: "a", WorkspaceSummary: &pb.WorkspaceSummary{ManagedWorktree: true}}))
	rec := spi.ManagedArtifactRecord{ArtifactID: "artifact", Kind: pb.ManagedArtifactKind_MANAGED_ARTIFACT_KIND_WORKTREE, Status: pb.ManagedArtifactStatus_MANAGED_ARTIFACT_STATUS_CLEANED, Path: "/work", Managed: true, RunID: "a", SessionID: "other", CreatedAt: time.Now(), UpdatedAt: time.Now()}
	for _, own := range []bool{false, true} {
		if own {
			rec.SessionID = "one"
		}
		requireHybridWrite(t, st.UpsertManagedArtifact(ctx, rec))
		rows, err := st.ListRuns(ctx, spi.RunListFilter{Limit: 2})
		if err != nil || len(rows) != 1 || rows[0].GetWorkspaceSummary().GetRemoved() != own {
			t.Fatalf("own=%v rows=%v err=%v", own, rows, err)
		}
	}
}
