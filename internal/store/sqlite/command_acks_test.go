package sqlite

import (
	"bytes"
	"crypto/sha256"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"agentd.dev/agentd/internal/spi"
	"agentd.dev/agentd/internal/store/sqlite/sqlcgen"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func commandAcksAt(t *testing.T, s *Store, target string, now time.Time, limit int64) []spi.CommandAck {
	t.Helper()
	acks, err := s.ListCommandAcks(t.Context(), target, now, limit)
	if err != nil {
		t.Fatal(err)
	}
	return acks
}

func TestCommandAckRestartAndRetry(t *testing.T) {
	ctx := t.Context()
	path := filepath.Join(t.TempDir(), "state.db")
	s := openRecordStore(t, path)
	due := time.Date(2026, 12, 9, 12, 0, 0, 0, time.UTC)
	const id = "private-command-identifier-do-not-persist"
	key := fmt.Sprintf("sha256:%x", sha256.Sum256([]byte(id)))
	res := &pb.CommandResult{
		CommandId: "[REDACTED]", RunId: "run", ProcessedAt: timestamppb.New(due.Add(-time.Second)),
		DeliveryStatus: pb.DeliveryStatus_DELIVERY_STATUS_FAILED,
		Failure:        &pb.FailureDetail{Code: pb.FailureCode_FAILURE_CODE_INTERNAL, Message: "redacted failure"},
	}
	if err := s.SaveCommandResultForAck(ctx, res, id, "first", 7, due); err != nil {
		t.Fatal(err)
	}
	if acks := commandAcksAt(t, s, "first", due.Add(-time.Millisecond), 10); len(acks) != 0 {
		t.Fatalf("premature acknowledgment: %v", acks)
	}
	acks := commandAcksAt(t, s, "first", due, 10)
	if len(acks) != 1 || acks[0].Key != key || acks[0].LeaseEpoch != 7 || acks[0].Failures != 0 || !proto.Equal(acks[0].Result, res) {
		t.Fatalf("first attempt: %+v", acks)
	}
	// The delayed attempt must survive both a duplicate delivery and restart.
	next := due.Add(125 * time.Millisecond)
	if err := s.RetryCommandAck(ctx, "first", acks[0].Key, 7, next); err != nil {
		t.Fatal(err)
	}
	duplicate := &pb.CommandResult{CommandId: "other", RunId: res.RunId, Accepted: true}
	for _, dest := range []struct {
		target string
		epoch  int64
	}{{"first", 7}, {"second", 7}, {"first", 8}} {
		if err := s.SaveCommandResultForAck(ctx, duplicate, id, dest.target, dest.epoch, due); err != nil {
			t.Fatal(err)
		}
	}
	duplicate.RunId = "elsewhere"
	if err := s.SaveCommandResultForAck(ctx, duplicate, id, "first", 7, due); err == nil || strings.Contains(err.Error(), id) {
		t.Fatalf("cross-run duplicate = %v", err)
	}
	for _, suffix := range []string{"", "-wal"} {
		data, err := os.ReadFile(path + suffix)
		if err != nil && suffix != "" && errors.Is(err, os.ErrNotExist) {
			continue
		}
		if err != nil || bytes.Contains(data, []byte(id)) {
			t.Fatalf("raw identifier in %s or read failed: %v", suffix, err)
		}
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	s = openRecordStore(t, path)
	if got, found, err := s.GetCommandResult(ctx, id); err != nil || !found || !proto.Equal(got, res) {
		t.Fatalf("restarted receipt = %v, %v, %v", got, found, err)
	}
	for _, wrong := range []struct {
		target, key string
		epoch       int64
	}{
		{"second", key, 7}, {"first", key, 8}, {"first", res.CommandId, 7}, {"first", id, 7},
	} {
		if err := s.RetryCommandAck(ctx, wrong.target, wrong.key, wrong.epoch, due); err != nil {
			t.Fatal(err)
		}
		if err := s.RemoveCommandAck(ctx, wrong.target, wrong.key, wrong.epoch); err != nil {
			t.Fatal(err)
		}
	}
	if len(commandAcksAt(t, s, "second", next, 10)) != 0 || len(commandAcksAt(t, s, "first", next.Add(-time.Millisecond), 10)) != 0 {
		t.Fatal("duplicate or mismatched attempt changed target or backoff")
	}
	acks = commandAcksAt(t, s, "first", next, 10)
	if len(acks) != 1 || acks[0].Key != key || acks[0].LeaseEpoch != 7 || acks[0].Failures != 1 || !proto.Equal(acks[0].Result, res) {
		t.Fatalf("retry after restart: %+v", acks)
	}
	if err := s.RemoveCommandAck(ctx, "first", acks[0].Key, acks[0].LeaseEpoch); err != nil {
		t.Fatal(err)
	}
	if err := s.SaveCommandResultForAck(ctx, res, id, "second", 8, next); err != nil {
		t.Fatal(err)
	}
	for _, target := range []string{"first", "second"} {
		if got := commandAcksAt(t, s, target, next, 10); len(got) != 0 {
			t.Fatalf("already delivered receipt for %s: %v", target, got)
		}
	}
}

func TestCommandAckAtomicEnqueue(t *testing.T) {
	ctx := t.Context()
	s := openRecordStore(t, filepath.Join(t.TempDir(), "state.db"))
	if _, err := s.writeDB.ExecContext(ctx, `CREATE TRIGGER reject_ack BEFORE INSERT ON command_ack_outbox
		BEGIN SELECT RAISE(ABORT, 'blocked acknowledgment'); END`); err != nil {
		t.Fatal(err)
	}
	res := &pb.CommandResult{CommandId: "command", RunId: "run", Accepted: true}
	now := time.Now()
	if err := s.SaveCommandResultForAck(ctx, res, res.CommandId, "target", 0, now); err == nil || !strings.Contains(err.Error(), "blocked acknowledgment") {
		t.Fatalf("enqueue failure = %v", err)
	}
	if _, found, err := s.GetCommandResult(ctx, res.CommandId); err != nil || found {
		t.Fatalf("dedup write escaped rollback: %v, %v", found, err)
	}
	if _, err := s.writeDB.ExecContext(ctx, "DROP TRIGGER reject_ack"); err != nil {
		t.Fatal(err)
	}
	if err := s.SaveCommandResultForAck(ctx, res, res.CommandId, "target", 0, now); err != nil {
		t.Fatal(err)
	}
	acks := commandAcksAt(t, s, "target", now, 1)
	if len(acks) != 1 || acks[0].LeaseEpoch != 0 || !proto.Equal(acks[0].Result, res) {
		t.Fatalf("retry after rollback: %+v", acks)
	}
}

func TestCommandAckRemoveWinsConcurrentRetries(t *testing.T) {
	ctx := t.Context()
	s := openRecordStore(t, filepath.Join(t.TempDir(), "state.db"))
	res := &pb.CommandResult{CommandId: "original", RunId: "run", Accepted: true}
	now := time.Now()
	key := spi.CommandReceiptKey(res.CommandId)
	save := func() error { return s.SaveCommandResultForAck(ctx, res, res.CommandId, "target", 4, now) }
	if err := save(); err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	start := make(chan struct{})
	for range 5 {
		for _, op := range []func() error{
			save,
			func() error { return s.RetryCommandAck(ctx, "target", key, 4, now.Add(time.Second)) },
			func() error { return s.RemoveCommandAck(ctx, "target", key, 4) },
		} {
			wg.Go(func() {
				<-start
				if err := op(); err != nil {
					t.Error(err)
				}
			})
		}
	}
	close(start)
	wg.Wait()
	if err := save(); err != nil {
		t.Fatal(err)
	}
	if got := commandAcksAt(t, s, "target", now.Add(time.Hour), 0); len(got) != 0 {
		t.Fatalf("resurrected acknowledgment: %v", got)
	}
	if got, found, err := s.GetCommandResult(ctx, res.CommandId); err != nil || !found || !proto.Equal(got, res) {
		t.Fatalf("dedup after delivery: %v, %v, %v", got, found, err)
	}
}

func TestCommandAckHistoricalResultsNeverQueued(t *testing.T) {
	ctx := t.Context()
	s := openRecordStore(t, filepath.Join(t.TempDir(), "state.db"))
	now := time.Now()
	for _, id := range []string{"hashed", "legacy"} {
		res := &pb.CommandResult{RunId: "run", CommandId: id, Accepted: true}
		if id == "hashed" {
			if err := s.SaveCommandResult(ctx, res); err != nil {
				t.Fatal(err)
			}
		} else {
			raw, err := proto.Marshal(res)
			if err != nil {
				t.Fatal(err)
			}
			if err := s.writeQueries.SaveCommandDedup(ctx, sqlcgen.SaveCommandDedupParams{
				CommandID: id, RunID: res.RunId, ResultProto: raw, ProcessedAt: now.UTC().Format(time.RFC3339Nano),
			}); err != nil {
				t.Fatal(err)
			}
		}
		if err := s.SaveCommandResultForAck(ctx, res, id, "target", 1, now); err != nil {
			t.Fatal(err)
		}
	}
	if got := commandAcksAt(t, s, "target", now, 10); len(got) != 0 {
		t.Fatalf("queued old receipts: %+v", got)
	}
}

func TestCommandAckDueOrderAndRunGC(t *testing.T) {
	ctx := t.Context()
	s := openRecordStore(t, filepath.Join(t.TempDir(), "state.db"))
	now := time.Now().UTC().Truncate(time.Second)
	for i, id := range []string{"later", "earlier"} {
		done := now.Add(-time.Hour)
		if err := s.UpsertRun(ctx, spi.RunRecord{
			RunID: id, StreamID: id, SessionID: id, State: pb.RunState_RUN_STATE_SUCCEEDED, CompletedAt: &done,
		}); err != nil {
			t.Fatal(err)
		}
		res := &pb.CommandResult{RunId: id, CommandId: id, Accepted: true}
		if err := s.SaveCommandResultForAck(ctx, res, id, "target", 1, now.Add(-time.Duration(i)*time.Millisecond)); err != nil {
			t.Fatal(err)
		}
	}
	if got := commandAcksAt(t, s, "target", now, 1); len(got) != 1 || got[0].Result.GetCommandId() != "earlier" {
		t.Fatalf("first page = %+v", got)
	}
	if count, _, err := s.PruneExpiredTerminalRuns(ctx, now, false, 10); err != nil || count != 2 {
		t.Fatalf("pruned %d, %v", count, err)
	}
	// The expired runs and their WAL can be removed before the receipts
	// settle. The queue must still drain in its original order.
	pending := commandAcksAt(t, s, "target", now, 10)
	if len(pending) != 2 || pending[0].Result.GetCommandId() != "earlier" || pending[1].Result.GetCommandId() != "later" {
		t.Fatalf("pending after GC: %+v", pending)
	}
	for _, ack := range pending {
		if err := s.RemoveCommandAck(ctx, "target", ack.Key, ack.LeaseEpoch); err != nil {
			t.Fatal(err)
		}
		if _, found, err := s.GetCommandResult(ctx, ack.Result.GetCommandId()); err != nil || found {
			t.Fatalf("settled receipt retained: %v", err)
		}
	}
	var remaining int
	if err := s.readDB.QueryRowContext(ctx, "SELECT COUNT(*) FROM command_ack_outbox").Scan(&remaining); err != nil || remaining != 0 {
		t.Fatalf("orphan acknowledgments = %d, %v", remaining, err)
	}
}
