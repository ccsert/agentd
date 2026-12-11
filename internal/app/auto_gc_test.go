package app

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"agentd.dev/agentd/internal/config"
	"agentd.dev/agentd/internal/spi"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
)

func TestAutoGCSchedulerPeriodAndRetry(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const interval = time.Minute
		var logs bytes.Buffer
		var passes atomic.Int32
		scheduler := autoGCScheduler{
			config: config.Config{AutoGCRetentionDays: 14},
			logger: slog.New(slog.NewTextHandler(&logs, nil)),
			runGC: func(_ context.Context, req *pb.RunGCRequest) (*pb.RunGCResponse, error) {
				pass := passes.Add(1)
				if req.GetOlderThanSeconds() != 14*86400 || !req.GetPruneWorktrees() || req.GetDryRun() {
					t.Errorf("invalid retention request: %v", req)
				}
				if pass == 1 {
					return nil, errors.New("transient maintenance failure")
				}
				return &pb.RunGCResponse{}, nil
			},
		}
		stop := scheduler.start(t.Context(), interval)
		defer stop()
		synctest.Wait()
		time.Sleep(interval - time.Second)
		synctest.Wait()
		if got := passes.Load(); got != 0 {
			t.Fatalf("collection started early: %d passes", got)
		}
		time.Sleep(time.Second)
		synctest.Wait()
		if got := passes.Load(); got != 1 {
			t.Fatalf("want one collection pass, got %d", got)
		}
		time.Sleep(interval)
		synctest.Wait()
		if got := passes.Load(); got != 2 {
			t.Fatalf("scheduler did not retry: %d passes", got)
		}
		stop()
		if !strings.Contains(logs.String(), "automatic GC failed") || !strings.Contains(logs.String(), "automatic GC completed") {
			t.Fatalf("scheduler did not report failure and recovery: %s", &logs)
		}
		time.Sleep(interval * 3)
		synctest.Wait()
		if got := passes.Load(); got != 2 {
			t.Fatalf("collection ran after shutdown: %d passes", got)
		}
	})
}

func TestAutoGCSchedulerDrainsInFlightPass(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		for _, cancelParent := range []bool{false, true} {
			parent, cancel := context.WithCancel(t.Context())
			entered, exited := make(chan struct{}), make(chan struct{})
			scheduler := autoGCScheduler{
				logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
				runGC: func(ctx context.Context, _ *pb.RunGCRequest) (*pb.RunGCResponse, error) {
					close(entered)
					<-ctx.Done()
					close(exited)
					return nil, ctx.Err()
				},
			}
			stop := scheduler.start(parent, time.Minute)
			<-entered
			if cancelParent {
				cancel()
				<-exited
			}
			stop()
			cancel()
			select {
			case <-exited:
			default:
				t.Fatal("stop returned before the in-flight pass exited")
			}
		}
	})
}

func TestAutoGCCapacityUsesSafeKernelRetention(t *testing.T) {
	const day = 24 * time.Hour
	ctx := t.Context()
	cfg := config.Config{Profile: "gc", DataDir: t.TempDir(), AutoGCRetentionDays: 4, AutoGCMaxBytes: 32}
	application, err := Compose(ctx, cfg, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer application.Close()
	writeGCFile(t, filepath.Join(cfg.EffectiveArtifactsDir(), "capacity-fixture"), 64)
	old := time.Now().Add(-5 * day)
	pressure := time.Now().Add(-3 * day)
	recent := time.Now().Add(-12 * time.Hour)
	for id, completed := range map[string]*time.Time{
		"old": &old, "under-pressure": &pressure, "recent": &recent, "active": nil,
	} {
		state := pb.RunState_RUN_STATE_SUCCEEDED
		if completed == nil {
			state = pb.RunState_RUN_STATE_RUNNING
		}
		record := spi.RunRecord{
			RunID: id, SessionID: id, StreamID: id, RuntimeID: "fixture", State: state,
			Workdir: filepath.Join(cfg.WorktreesDir(), id), StartedAt: old, UpdatedAt: old, CompletedAt: completed,
		}
		if err := application.Store.UpsertRun(ctx, record); err != nil {
			t.Fatal(err)
		}
	}
	var logs bytes.Buffer
	scheduler := autoGCScheduler{config: cfg, runGC: application.Kernel.RunGC, logger: slog.New(slog.NewTextHandler(&logs, nil))}
	scheduler.collect(ctx)
	for id, deleted := range map[string]bool{"old": true, "under-pressure": true, "recent": false, "active": false} {
		_, err := application.Store.GetRun(ctx, id)
		if (deleted && !errors.Is(err, spi.ErrRunNotFound)) || (!deleted && err != nil) {
			t.Errorf("run %q, want deleted=%t, got %v", id, deleted, err)
		}
	}
	for _, want := range []string{"trigger=retention", "used_bytes=64", "max_bytes=32", "trigger=capacity", "retention_hours=48"} {
		if !strings.Contains(logs.String(), want) {
			t.Errorf("missing %q in %s", want, &logs)
		}
	}
}

func TestAutoGCPressureUsesFloorAndSkipsDisabledWatermark(t *testing.T) {
	for _, tc := range []struct {
		maxBytes int64
		days     int
		hours    []int64
	}{
		{maxBytes: 0, days: 14, hours: []int64{336}},
		{maxBytes: 2, days: 3, hours: []int64{72}},
		{maxBytes: 1, days: 2, hours: []int64{48, 24}},
		{maxBytes: 1, days: 1, hours: []int64{24}},
	} {
		cfg := config.Config{DataDir: t.TempDir(), AutoGCMaxBytes: tc.maxBytes, AutoGCRetentionDays: tc.days}
		writeGCFile(t, filepath.Join(cfg.EffectiveArtifactsDir(), "two-bytes"), 2)
		pass := 0
		scheduler := autoGCScheduler{config: cfg, logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
			runGC: func(_ context.Context, req *pb.RunGCRequest) (*pb.RunGCResponse, error) {
				if pass >= len(tc.hours) || req.GetOlderThanSeconds() != tc.hours[pass]*3600 {
					t.Errorf("max %d, days %d, unexpected pass %d: %v", tc.maxBytes, tc.days, pass, req)
				}
				pass++
				return &pb.RunGCResponse{}, nil
			},
		}
		scheduler.collect(t.Context())
		if pass != len(tc.hours) {
			t.Fatalf("max %d, days %d: got %d passes, want %d", tc.maxBytes, tc.days, pass, len(tc.hours))
		}
	}
}

func TestManagedDirectoryBytes(t *testing.T) {
	data := t.TempDir()
	cfg := config.Config{DataDir: data, ArtifactsDir: data, ScratchDir: filepath.Join(data, "scratch")}
	writeGCFile(t, filepath.Join(cfg.EffectiveScratchDir(), "file"), 11)
	writeGCFile(t, filepath.Join(cfg.WorktreesDir(), "file"), 13)
	writeGCFile(t, filepath.Join(cfg.RepoCacheDir(), "file"), 17)
	for _, suffix := range []string{"", "-wal", "-shm", "-journal"} {
		writeGCFile(t, cfg.StateDBPath()+suffix, 30)
	}
	outside := filepath.Join(t.TempDir(), "outside")
	writeGCFile(t, outside, 20)
	if err := os.Symlink(outside, filepath.Join(data, "symlink")); err != nil {
		t.Logf("symlink fixture unavailable: %v", err)
	}
	if got, err := managedDirectoryBytes(t.Context(), cfg); err != nil || got != 41 {
		t.Fatalf("wrong managed storage size: %d, %v", got, err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := managedDirectoryBytes(ctx, cfg); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled scan returned %v", err)
	}
}

func writeGCFile(t *testing.T, path string, size int) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, make([]byte, size), 0o600); err != nil {
		t.Fatal(err)
	}
}
