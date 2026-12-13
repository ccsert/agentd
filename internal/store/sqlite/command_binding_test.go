package sqlite

import (
	"database/sql"
	"fmt"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"agentd.dev/agentd/db"
	"agentd.dev/agentd/internal/spi"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	"google.golang.org/protobuf/proto"
)

// Upgrade a real 0010 database with two differently scoped pending results
// and a third historical result whose original binding cannot be inferred.
func TestCommandBindingUpgrade(t *testing.T) {
	ctx := t.Context()
	path := filepath.Join(t.TempDir(), "state.db")
	old, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	defer old.Close()
	if _, err := old.ExecContext(ctx, "CREATE TABLE schema_migrations (name TEXT PRIMARY KEY)"); err != nil {
		t.Fatal(err)
	}
	entries, err := db.MigrationsFS.ReadDir("migrations")
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range entries {
		if e.Name() >= "0011_" {
			break
		}
		raw, err := db.MigrationsFS.ReadFile("migrations/" + e.Name())
		if err != nil {
			t.Fatal(err)
		}
		if err := applyMigration(ctx, old, e.Name(), raw); err != nil {
			t.Fatal(err)
		}
	}
	now := time.Now().UTC().Truncate(time.Second)
	for i, id := range []string{"remote", "shared", "historical"} {
		key := spi.CommandReceiptKey(id)
		raw, err := proto.Marshal(&pb.CommandResult{CommandId: "[REDACTED]", RunId: id, Accepted: true})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := old.ExecContext(ctx, "INSERT INTO command_dedup (command_id,run_id,result_proto,processed_at) VALUES (?,?,?,?)", key, id, raw, now.Format(time.RFC3339Nano)); err != nil {
			t.Fatal(err)
		}
		if i == 2 {
			continue
		}
		if _, err := old.ExecContext(ctx, "INSERT INTO command_ack_outbox(command_id,target,lease_epoch,failures,next_attempt_ms) VALUES(?,?,?,?,?)", key, "node-"+id, 31*(1-i), 3+i, now.Add(time.Hour).UnixMilli()); err != nil {
			t.Fatal(err)
		}
	}
	if err := old.Close(); err != nil {
		t.Fatal(err)
	}
	for restart := range 2 {
		s := openRecordStore(t, path)
		if _, _, found, err := s.GetCommandAck(ctx, spi.CommandReceiptKey("historical")); err != nil || found {
			t.Fatalf("assigned binding to history: %v", err)
		}
		if _, found, err := s.GetCommandResult(ctx, "historical"); err != nil || !found {
			t.Fatal("lost historical result")
		}
		for i, id := range []string{"remote", "shared"} {
			key := spi.CommandReceiptKey(id)
			target, ack, found, err := s.GetCommandAck(ctx, key)
			failures := int64(3 + i)
			if restart != 0 {
				failures = 0
			}
			if err != nil || !found || target != "node-"+id || ack.Key != key || ack.LeaseEpoch != int64(31*(1-i)) || ack.Failures != failures || ack.Result.GetRunId() != id || ack.Result.GetCommandId() != "[REDACTED]" || !ack.Result.GetAccepted() {
				t.Fatalf("binding after restart %d (%s) = %q %+v %v", restart, id, target, ack, err)
			}
			if _, _, found, err := s.GetCommandAck(ctx, id); err != nil || found {
				t.Fatal("raw ID matched a digest key")
			}
			if len(commandAcksAt(t, s, target, now, 10)) != 0 || len(commandAcksAt(t, s, target, now.Add(time.Hour), 10)) != 1-restart {
				t.Fatal("migration broke backoff or requeued an acknowledged result")
			}
			if err := s.RemoveCommandAck(ctx, target, key, ack.LeaseEpoch); err != nil {
				t.Fatal(err)
			}
		}
		if err := s.Close(); err != nil {
			t.Fatal(err)
		}
	}
}

func TestCommandGCRacesConfirmation(t *testing.T) {
	ctx := t.Context()
	s := openRecordStore(t, filepath.Join(t.TempDir(), "state.db"))
	now := time.Now().UTC()
	done := now.Add(-time.Hour)
	const size = 40
	for i := range size {
		id := fmt.Sprintf("run-%d", i)
		if err := s.UpsertRun(ctx, spi.RunRecord{RunID: id, SessionID: id, StreamID: id, CompletedAt: &done, State: pb.RunState_RUN_STATE_SUCCEEDED}); err != nil {
			t.Fatal(err)
		}
		if err := s.SaveCommandResultForAck(ctx, &pb.CommandResult{RunId: id, CommandId: id, Accepted: true}, id, "scope", int64(i), now); err != nil {
			t.Fatal(err)
		}
	}
	var group sync.WaitGroup
	start := make(chan struct{})
	group.Go(func() {
		<-start
		for i := 0; i < size; i += 4 {
			if n, _, err := s.PruneExpiredTerminalRuns(ctx, now, false, 4); err != nil || n != 4 {
				t.Errorf("GC = %d, %v", n, err)
				return
			}
		}
	})
	for w := range 4 {
		group.Go(func() {
			<-start
			for i := w; i < size; i += 4 {
				key := spi.CommandReceiptKey(fmt.Sprintf("run-%d", i))
				if err := s.RemoveCommandAck(ctx, "scope", key, int64(i)); err != nil {
					t.Error(err)
				}
				if err := s.RetryCommandAck(ctx, "scope", key, int64(i), now); err != nil {
					t.Error(err)
				}
			}
		})
	}
	close(start)
	group.Wait()
	var left int
	if err := s.readDB.QueryRowContext(ctx, "SELECT (SELECT count(*) FROM command_dedup) + (SELECT count(*) FROM command_ack_outbox)").Scan(&left); err != nil || left != 0 {
		t.Fatalf("left %d receipts: %v", left, err)
	}
}
