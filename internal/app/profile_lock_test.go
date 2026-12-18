package app

import (
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"agentd.dev/agentd/internal/config"
	"agentd.dev/agentd/internal/spi"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
)

func TestComposeRejectsDuplicateBeforeReconciliation(t *testing.T) {
	cfg := config.Config{Profile: "lock-test", DataDir: t.TempDir()}
	ctx := t.Context()
	first, err := Compose(ctx, cfg, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(first.Close)

	now := time.Now()
	active := spi.RunRecord{
		RunID: "active", RuntimeID: "fixture", SessionID: "session", StreamID: "stream",
		State: pb.RunState_RUN_STATE_RUNNING, StartedAt: now, UpdatedAt: now,
	}
	if err := first.Store.UpsertRun(ctx, active); err != nil {
		t.Fatal(err)
	}
	scratch := filepath.Join(cfg.EffectiveScratchDir(), "runtime-cfg", active.RunID)
	if err := os.MkdirAll(scratch, 0o700); err != nil {
		t.Fatal(err)
	}

	second, err := Compose(ctx, cfg, nil)
	if second != nil {
		second.Close()
	}
	if !errors.Is(err, errProfileLocked) {
		t.Fatalf("expected duplicate profile lock error, got %v", err)
	}
	run, err := first.Store.GetRun(ctx, active.RunID)
	if err != nil || run.State != active.State {
		t.Fatalf("active run after duplicate start: %v, %v", run.State, err)
	}
	if _, err := os.Stat(scratch); err != nil {
		t.Fatalf("active scratch after duplicate start: %v", err)
	}

	first.Close()
	restarted, err := Compose(ctx, cfg, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(restarted.Close)
	run, err = restarted.Store.GetRun(ctx, active.RunID)
	if err != nil || run.State != pb.RunState_RUN_STATE_UNKNOWN_RECONCILING {
		t.Fatalf("active run after actual restart: %v, %v", run.State, err)
	}
	if _, err := os.Stat(scratch); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("scratch after actual restart: %v", err)
	}
}

func TestComposeReleasesProfileLockOnSQLiteOpenFailure(t *testing.T) {
	cfg := config.Config{Profile: "lock-test", DataDir: t.TempDir()}
	if err := os.Mkdir(cfg.StateDBPath(), 0o700); err != nil {
		t.Fatal(err)
	}
	if application, err := Compose(t.Context(), cfg, nil); err == nil {
		application.Close()
		t.Fatal("expected SQLite open failure")
	}
	if err := os.Remove(cfg.StateDBPath()); err != nil {
		t.Fatal(err)
	}
	application, err := Compose(t.Context(), cfg, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(application.Close)
}

func TestWaitProfileLockDuringDrain(t *testing.T) {
	cfg := config.Config{Profile: "lock-test", DataDir: t.TempDir()}
	first, err := acquireProfileLock(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer first.Close()
	if _, err := waitProfileLock(t.Context(), cfg, 25*time.Millisecond); !errors.Is(err, errProfileLocked) {
		t.Fatalf("lost lock diagnostic %v", err)
	}
	timer := time.AfterFunc(60*time.Millisecond, func() { _ = first.Close() })
	defer timer.Stop()
	next, err := waitProfileLock(t.Context(), cfg, 2*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	next.Close()
}
