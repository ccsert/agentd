package sqlite

import (
	"errors"
	"path/filepath"
	"testing"
	"time"

	"agentd.dev/agentd/internal/spi"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	"google.golang.org/protobuf/proto"
)

func TestPendingCommandOutlivesRunHistory(t *testing.T) {
	ctx := t.Context()
	file := filepath.Join(t.TempDir(), "state.db")
	s := openRecordStore(t, file)
	now := time.Now().UTC().Truncate(time.Second)
	run := createRecordRun(t, s, "done")
	stopped := now.Add(-72 * time.Hour)
	run.CompletedAt = &stopped
	run.State = pb.RunState_RUN_STATE_SUCCEEDED
	if err := s.FinishRun(ctx, run, outputRecord(run, 1), nil, false); err != nil {
		t.Fatal(err)
	}
	result := &pb.CommandResult{CommandId: "approval", RunId: run.RunID, Accepted: true}
	if err := s.SaveCommandResultForAck(ctx, result, "approval", "node", 7, now.Add(time.Hour)); err != nil {
		t.Fatal(err)
	}
	if err := s.SaveCommandResult(ctx, &pb.CommandResult{CommandId: "local", RunId: run.RunID}); err != nil {
		t.Fatal(err)
	}
	for _, dry := range []bool{true, false} {
		runs, records, err := s.PruneExpiredTerminalRuns(ctx, now, dry, 1)
		if err != nil || runs != 1 || records != 1 {
			t.Fatalf("GC(dry=%t) returned %d runs and %d events: %v", dry, runs, records, err)
		}
		if dry {
			if _, ok, err := s.GetCommandResult(ctx, "local"); err != nil || !ok {
				t.Fatal("dry run removed local result")
			}
		}
	}
	if _, err := s.GetRun(ctx, run.RunID); !errors.Is(err, spi.ErrRunNotFound) {
		t.Fatalf("run not pruned: %v", err)
	}
	if _, ok, err := s.GetCommandResult(ctx, "local"); err != nil || ok {
		t.Fatal("local receipt survived GC")
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	s = openRecordStore(t, file)
	key := spi.CommandReceiptKey("approval")
	if got := commandAcksAt(t, s, "node", now, 1); len(got) != 0 {
		t.Fatal("lost original backoff")
	}
	if err := s.RemoveCommandAck(ctx, "node", key, 8); err != nil {
		t.Fatal(err)
	}
	if err := s.RemoveCommandAck(ctx, "other", key, 7); err != nil {
		t.Fatal(err)
	}
	pending := commandAcksAt(t, s, "node", now.Add(time.Hour), 10)
	if len(pending) != 1 || pending[0].LeaseEpoch != 7 || !proto.Equal(pending[0].Result, result) {
		t.Fatalf("pending command did not survive retention and restart: %v", pending)
	}
	if err := s.RemoveCommandAck(ctx, "node", key, 7); err != nil {
		t.Fatal(err)
	}
	if _, ok, err := s.GetCommandResult(ctx, "approval"); err != nil || ok {
		t.Fatal("settled GC receipt was not released")
	}
	if got := commandAcksAt(t, s, "node", now.Add(time.Hour), 1); len(got) != 0 {
		t.Fatal("settled receipt was requeued")
	}
}
