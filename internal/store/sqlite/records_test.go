package sqlite

import (
	"context"
	"database/sql"
	"fmt"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"agentd.dev/agentd/internal/spi"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
)

const (
	runningRun = pb.RunState_RUN_STATE_RUNNING
	waitingRun = pb.RunState_RUN_STATE_WAITING_INTERACTION
)

func openRecordStore(t *testing.T, path string) *Store {
	t.Helper()
	s, err := Open(t.Context(), path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := s.Close(); err != nil {
			t.Error(err)
		}
	})
	return s
}

func createRecordRun(t *testing.T, s *Store, id string) spi.RunRecord {
	t.Helper()
	run := spi.RunRecord{RunID: id, StreamID: id + "-stream", SessionID: id + "-session", State: runningRun}
	if err := s.UpsertRun(t.Context(), run); err != nil {
		t.Fatal(err)
	}
	if err := s.CreateEventStream(t.Context(), run.StreamID, "", run.RunID, run.SessionID); err != nil {
		t.Fatal(err)
	}
	return run
}

func outputRecord(run spi.RunRecord, seq uint64) *pb.RecordEnvelope {
	return &pb.RecordEnvelope{RunId: run.RunID, SessionId: run.SessionID, StreamId: run.StreamID, Seq: seq}
}

func projectedRecord(run spi.RunRecord, seq uint64, id string, kind pb.ControlEventKind) *pb.RecordEnvelope {
	r := outputRecord(run, seq)
	r.Payload = &pb.RecordEnvelope_ControlEvent{ControlEvent: &pb.ControlEvent{
		Kind: kind, Interaction: &pb.InteractionRequest{RequestId: id, Kind: "approval"},
	}}
	return r
}

func TestAppendRecordsProjectsInteractionsAndAdvancesEachStream(t *testing.T) {
	ctx := t.Context()
	s := openRecordStore(t, filepath.Join(t.TempDir(), "state.db"))
	a := createRecordRun(t, s, "a")
	b := createRecordRun(t, s, "b")
	const request = pb.ControlEventKind_CONTROL_EVENT_KIND_INTERACTION_REQUESTED
	const resolve = pb.ControlEventKind_CONTROL_EVENT_KIND_INTERACTION_RESOLVED

	if err := s.AppendRecords(ctx, nil); err != nil {
		t.Fatal(err)
	}
	if err := s.AppendRecords(ctx, []*pb.RecordEnvelope{
		projectedRecord(a, 1, "first", request),
		outputRecord(b, 4),
		projectedRecord(a, 2, "second", request),
		outputRecord(b, 2),
		projectedRecord(a, 3, "first", resolve),
		projectedRecord(a, 2, "second", resolve), // Existing WAL key must skip projection.
	}); err != nil {
		t.Fatal(err)
	}
	inspection, err := s.InspectRun(ctx, a.RunID)
	if err != nil || inspection.State != waitingRun || len(inspection.PendingInteractions) != 1 ||
		inspection.PendingInteractions[0].GetRequestId() != "second" {
		t.Fatalf("inspection = %+v, err = %v", inspection, err)
	}
	for stream, want := range map[string]uint64{a.StreamID: 3, b.StreamID: 4} {
		if seq, _, err := s.GetStreamCursor(ctx, stream); err != nil || seq != want {
			t.Fatalf("latest seq for %s = %d, err = %v, want %d", stream, seq, err, want)
		}
	}
	if records, err := s.ListRecordsAfter(ctx, b.StreamID, 0, 10); err != nil || len(records) != 2 ||
		records[0].GetSeq() != 2 || records[1].GetSeq() != 4 {
		t.Fatalf("records = %v, err = %v", records, err)
	}
	if err := s.AppendRecords(ctx, []*pb.RecordEnvelope{projectedRecord(a, 4, "second", resolve)}); err != nil {
		t.Fatal(err)
	}
	if got, err := s.InspectRun(ctx, a.RunID); err != nil || got.State != runningRun || len(got.PendingInteractions) != 0 {
		t.Fatalf("inspection after resolve = %+v, err = %v", got, err)
	}
}

func TestAppendRecordsRollsBackWALCursorAndProjection(t *testing.T) {
	ctx := t.Context()
	s := openRecordStore(t, filepath.Join(t.TempDir(), "state.db"))
	run := createRecordRun(t, s, "run")
	if err := s.AppendRecord(ctx, outputRecord(run, 1)); err != nil {
		t.Fatal(err)
	}
	event := projectedRecord(run, 2, "request", pb.ControlEventKind_CONTROL_EVENT_KIND_INTERACTION_REQUESTED)
	bad := outputRecord(run, 3)
	bad.SessionId = "\xff" // Protobuf serialization fails after the interaction was written.
	if err := s.AppendRecords(ctx, []*pb.RecordEnvelope{event, bad}); err == nil {
		t.Fatal("invalid batch succeeded")
	}
	if records, err := s.ListRecordsAfter(ctx, run.StreamID, 1, 10); err != nil || len(records) != 0 {
		t.Fatalf("rolled-back WAL records = %v, err = %v", records, err)
	}
	if latest, _, err := s.GetStreamCursor(ctx, run.StreamID); err != nil || latest != 1 {
		t.Fatalf("latest seq = %d, err = %v, want 1", latest, err)
	}
	if got, err := s.InspectRun(ctx, run.RunID); err != nil || got.State != runningRun || len(got.PendingInteractions) != 0 {
		t.Fatalf("inspection after rollback = %+v, err = %v", got, err)
	}
	if err := s.AppendRecords(ctx, []*pb.RecordEnvelope{event}); err != nil {
		t.Fatal(err)
	}
	if got, err := s.InspectRun(ctx, run.RunID); err != nil || got.State != waitingRun || len(got.PendingInteractions) != 1 {
		t.Fatalf("inspection after retry = %+v, err = %v", got, err)
	}
}

func TestWALReaderPoolUsesCommittedSnapshotWhileWriterIsBusy(t *testing.T) {
	s := openRecordStore(t, filepath.Join(t.TempDir(), "state #%25.db"))
	run := createRecordRun(t, s, "run")
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	if s.readDB == s.writeDB || s.readDB.Stats().MaxOpenConnections != readPoolSize ||
		s.writeDB.Stats().MaxOpenConnections != 1 {
		t.Fatalf("unexpected pool setup: reader %v, writer %v", s.readDB.Stats(), s.writeDB.Stats())
	}
	writer, err := s.writeDB.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer writer.Rollback()
	if err := appendRecord(ctx, s.writeQueries.WithTx(writer), outputRecord(run, 1)); err != nil {
		t.Fatal(err)
	}
	readers := make([]*sql.Tx, 0, readPoolSize)
	for range readPoolSize {
		reader, err := s.readDB.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
		if err != nil {
			t.Fatal(err)
		}
		defer reader.Rollback()
		for pragma, want := range map[string]int{"PRAGMA query_only": 1, "PRAGMA busy_timeout": 5000} {
			var got int
			if err := reader.QueryRowContext(ctx, pragma).Scan(&got); err != nil || got != want {
				t.Fatalf("%s = %d, err = %v, want %d", pragma, got, err, want)
			}
		}
		var journal string
		if err := reader.QueryRowContext(ctx, "PRAGMA journal_mode").Scan(&journal); err != nil || journal != "wal" {
			t.Fatalf("journal mode = %q, err = %v", journal, err)
		}
		seq, err := s.readQueries.WithTx(reader).GetEventStream(ctx, run.StreamID)
		if err != nil || seq.LatestSeq != 0 {
			t.Fatalf("uncommitted seq = %d, err = %v", seq.LatestSeq, err)
		}
		readers = append(readers, reader)
	}
	if err := writer.Commit(); err != nil {
		t.Fatal(err)
	}
	for _, reader := range readers {
		seq, err := s.readQueries.WithTx(reader).GetEventStream(ctx, run.StreamID)
		if err != nil || seq.LatestSeq != 0 {
			t.Fatalf("snapshot advanced to %d after writer commit, err = %v", seq.LatestSeq, err)
		}
		if err := reader.Rollback(); err != nil {
			t.Fatal(err)
		}
	}
	if latest, _, err := s.GetStreamCursor(ctx, run.StreamID); err != nil || latest != 1 {
		t.Fatalf("committed seq = %d, err = %v", latest, err)
	}
	if _, err := s.readDB.ExecContext(ctx, "DELETE FROM schema_migrations WHERE 0"); err == nil {
		t.Fatal("read pool accepted a write")
	}
}

func TestWALConcurrentReadersAndWriters(t *testing.T) {
	s := openRecordStore(t, filepath.Join(t.TempDir(), "state.db"))
	const writers, readers, batches, batchSize = 4, 8, 32, 8
	var runs [writers]spi.RunRecord
	for i := range runs {
		runs[i] = createRecordRun(t, s, fmt.Sprintf("run-%d", i))
	}
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	start := make(chan struct{})
	var group sync.WaitGroup
	for _, run := range runs {
		group.Go(func() {
			<-start
			for batch := range batches {
				var records [batchSize]*pb.RecordEnvelope
				for i := range records {
					records[i] = outputRecord(run, uint64(batch*batchSize+i+1))
				}
				if err := s.AppendRecords(ctx, records[:]); err != nil {
					t.Error(err)
					return
				}
			}
		})
	}
	for i := range readers {
		run := runs[i%writers]
		group.Go(func() {
			<-start
			for range batches * 2 {
				if got, err := s.GetRun(ctx, run.RunID); err != nil || got.StreamID != run.StreamID {
					t.Errorf("GetRun = %+v, err = %v", got, err)
					return
				}
				records, err := s.ListRecordsAfter(ctx, run.StreamID, 0, batchSize*batches)
				if err != nil {
					t.Error(err)
					return
				}
				for n, record := range records {
					if record.GetSeq() != uint64(n+1) {
						t.Errorf("WAL seq = %d, want %d", record.GetSeq(), n+1)
						return
					}
				}
			}
		})
	}
	close(start)
	group.Wait()
	for _, run := range runs {
		if latest, _, err := s.GetStreamCursor(ctx, run.StreamID); err != nil || latest != batches*batchSize {
			t.Fatalf("latest seq = %d, err = %v, want %d", latest, err, batches*batchSize)
		}
	}
}

func TestMemorySQLiteSharesReaderAndWriter(t *testing.T) {
	for _, dsn := range []string{":memory:", "file::memory:?cache=shared", "file:agentd-test?mode=memory", "file:"} {
		t.Run(dsn, func(t *testing.T) {
			s := openRecordStore(t, dsn)
			if s.readDB != s.writeDB {
				t.Fatal("in-memory SQLite has separate reader and writer")
			}
			run := createRecordRun(t, s, "run")
			if got, err := s.GetRun(t.Context(), run.RunID); err != nil || got.StreamID != run.StreamID {
				t.Fatalf("GetRun = %+v, err = %v", got, err)
			}
		})
	}
}
