package core_test

import (
	"context"
	"errors"
	"path/filepath"
	"testing"
	"time"

	"agentd.dev/agentd/internal/core"
	"agentd.dev/agentd/internal/spi"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
)

type leaseWorkspace struct {
	hybridWorkspace
	onKey     func(*pb.WorkspaceSpec)
	onCleanup func(context.Context, string)
}

func (w *leaseWorkspace) WriteConflictKey(_ context.Context, spec *pb.WorkspaceSpec) (string, error) {
	if w.onKey != nil {
		w.onKey(spec)
	}
	return spec.GetLocalPath(), nil
}

func (*leaseWorkspace) Prepare(_ context.Context, _ string, spec *pb.WorkspaceSpec) (spi.PreparedWorkspace, error) {
	key := spec.GetWorktreePath()
	if key == "" {
		key = spec.GetLocalPath()
	}
	return spi.PreparedWorkspace{Path: "/workspace/" + key, WriteConflictKey: key}, nil
}

func (w *leaseWorkspace) Cleanup(ctx context.Context, sessionID string, _ spi.PreparedWorkspace) error {
	if w.onCleanup != nil {
		w.onCleanup(ctx, sessionID)
	}
	return nil
}

func leaseSpec(id, preKey, preparedKey string, wait int32) *pb.RunSpec {
	return &pb.RunSpec{RuntimeId: "fake", RunId: id, SessionId: id,
		Workspace: &pb.WorkspaceSpec{LocalPath: preKey, WorktreePath: preparedKey, WriteLockWaitSeconds: wait}}
}

func requireWorkspaceBusy(t *testing.T, err error) {
	t.Helper()
	var policy *core.PolicyError
	if !errors.Is(err, spi.ErrWorkspaceBusy) || !errors.As(err, &policy) ||
		policy.Code != pb.FailureCode_FAILURE_CODE_WORKSPACE_BUSY ||
		policy.Message != "workspace write lease is held by another active run" {
		t.Fatalf("expected workspace busy policy error, got %v", err)
	}
}

func awaitLeaseTest[T any](t *testing.T, ctx context.Context, ch <-chan T) T {
	t.Helper()
	select {
	case value := <-ch:
		return value
	case <-ctx.Done():
		t.Fatal(ctx.Err())
		var zero T
		return zero
	}
}

func TestWorkspaceLeaseWaitsThroughCleanupWithoutReservingSlot(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	k, _ := hybridFixture(t, &hybridDriver{}, nil)
	k.SetHybridPolicy(core.HybridPolicy{MaxConcurrentRuns: 2})
	waiterEntered := make(chan struct{}, 1)
	cleanupEntered := make(chan struct{})
	finishCleanup := make(chan struct{})
	w := &leaseWorkspace{hybridWorkspace: hybridWorkspace{mode: dir},
		onKey: func(spec *pb.WorkspaceSpec) {
			if spec.GetWriteLockWaitSeconds() > 0 {
				waiterEntered <- struct{}{}
			}
		},
		onCleanup: func(_ context.Context, sessionID string) {
			if sessionID == "holder" {
				close(cleanupEntered)
				select {
				case <-finishCleanup:
				case <-ctx.Done():
				}
			}
		},
	}
	if err := k.Workspaces().Upsert(w); err != nil {
		t.Fatal(err)
	}
	if _, err := k.StartRun(ctx, leaseSpec("holder", "target", "", 0), 0); err != nil {
		t.Fatal(err)
	}
	_, err := k.StartRun(ctx, leaseSpec("rejected", "target", "", 0), 0)
	requireWorkspaceBusy(t, err)

	waited := make(chan error, 1)
	go func() {
		_, err := k.StartRun(ctx, leaseSpec("waiter", "target", "", 4), 0)
		waited <- err
	}()
	awaitLeaseTest(t, ctx, waiterEntered)
	if _, err := k.StartRun(ctx, leaseSpec("independent", "other", "", 0), 0); err != nil {
		t.Fatalf("unrelated workspace could not reserve the remaining slot: %v", err)
	}
	stopped := make(chan error, 1)
	go func() {
		_, err := k.CancelRun(ctx, "holder", "cancel-holder", "test", true)
		stopped <- err
	}()
	awaitLeaseTest(t, ctx, cleanupEntered)
	_, err = k.StartRun(ctx, leaseSpec("during-cleanup", "target", "", 0), 0)
	requireWorkspaceBusy(t, err)
	select {
	case err := <-waited:
		t.Fatalf("waiter returned before cleanup completed: %v", err)
	default:
	}
	close(finishCleanup)
	if err := awaitLeaseTest(t, ctx, stopped); err != nil {
		t.Fatal(err)
	}
	if err := awaitLeaseTest(t, ctx, waited); err != nil {
		t.Fatalf("waiter did not acquire the released lease: %v", err)
	}
}

func TestWorkspaceLeaseWaitDeadlineAndCancellation(t *testing.T) {
	for _, action := range []string{"expire", "cancel", "shutdown"} {
		t.Run(action, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			k, _ := hybridFixture(t, &hybridDriver{}, nil)
			entered := make(chan struct{}, 1)
			if err := k.Workspaces().Upsert(&leaseWorkspace{hybridWorkspace: hybridWorkspace{mode: dir}, onKey: func(spec *pb.WorkspaceSpec) {
				if spec.GetWriteLockWaitSeconds() > 0 {
					entered <- struct{}{}
				}
			}}); err != nil {
				t.Fatal(err)
			}
			if _, err := k.StartRun(ctx, leaseSpec("holder", "target", "", 0), 0); err != nil {
				t.Fatal(err)
			}
			requestCtx, cancelRequest := context.WithCancel(ctx)
			defer cancelRequest()
			waited := make(chan error, 1)
			go func() {
				_, err := k.StartRun(requestCtx, leaseSpec("waiter", "target", "", 1), 0)
				waited <- err
			}()
			awaitLeaseTest(t, ctx, entered)
			var want error
			switch action {
			case "cancel":
				cancelRequest()
				want = context.Canceled
			case "shutdown":
				if err := k.Shutdown(ctx); err != nil {
					t.Fatal(err)
				}
				want = context.Canceled
			}
			err := awaitLeaseTest(t, ctx, waited)
			if want == nil {
				requireWorkspaceBusy(t, err)
			} else if !errors.Is(err, want) {
				t.Fatalf("wait returned %v, want %v", err, want)
			}
		})
	}
}

func TestWorkspaceLeaseConfirmsPreparedKeyAndReleasesOnStartupFailure(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	k, _ := hybridFixture(t, &hybridDriver{}, nil)
	cleaned := make(chan string, 4)
	if err := k.Workspaces().Upsert(&leaseWorkspace{hybridWorkspace: hybridWorkspace{mode: dir},
		onCleanup: func(_ context.Context, id string) { cleaned <- id },
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := k.StartRun(ctx, leaseSpec("holder", "", "target", 0), 0); err != nil {
		t.Fatal(err)
	}
	_, err := k.StartRun(ctx, leaseSpec("collision", "pre-key", "target", 1), 0)
	requireWorkspaceBusy(t, err)
	if got := awaitLeaseTest(t, ctx, cleaned); got != "collision" {
		t.Fatalf("startup rollback cleaned %q, want collision", got)
	}
	badRuntime := leaseSpec("failed-driver", "pre-key", "", 0)
	badRuntime.RuntimeId = "unregistered"
	if _, err := k.StartRun(ctx, badRuntime, 0); !errors.Is(err, core.ErrRuntimeNotRegistered) {
		t.Fatalf("preparation key was retained after conflict: %v", err)
	}
	if _, err := k.StartRun(ctx, leaseSpec("retry", "pre-key", "", 0), 0); err != nil {
		t.Fatalf("startup failure retained its write lease: %v", err)
	}
}

type keyedSnapshotWorkspace struct {
	*snapshotWorkspace
	preparing chan struct{}
}

func (*keyedSnapshotWorkspace) WriteConflictKey(_ context.Context, ws *pb.WorkspaceSpec) (string, error) {
	return ws.GetWorktreePath(), nil
}

func (w *keyedSnapshotWorkspace) Prepare(ctx context.Context, _ string, _ *pb.WorkspaceSpec) (spi.PreparedWorkspace, error) {
	close(w.preparing)
	<-ctx.Done()
	return spi.PreparedWorkspace{}, ctx.Err()
}

func TestWorkspaceSnapshotRestoreChecksOpeningRunLease(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	k, _, w, cfg := snapshotFixture(t, &hybridDriver{})
	snapshot, err := k.CreateWorkspaceSnapshot(ctx, &pb.CreateWorkspaceSnapshotRequest{RunId: sourceRunID})
	if err != nil {
		t.Fatal(err)
	}
	keyed := &keyedSnapshotWorkspace{snapshotWorkspace: w, preparing: make(chan struct{})}
	if err := k.Workspaces().Upsert(keyed); err != nil {
		t.Fatal(err)
	}
	root, err := filepath.EvalSymlinks(filepath.Dir(cfg.WorktreesDir))
	if err != nil {
		t.Fatal(err)
	}
	target := filepath.Join(root, filepath.Base(cfg.WorktreesDir), "requested")
	spec := leaseSpec("preparing", "", target, 0)
	spec.Workspace.PluginDriver = keyed.Name()
	done := make(chan error, 1)
	startCtx, cancelStart := context.WithCancel(ctx)
	defer cancelStart()
	go func() {
		_, err := k.StartRun(startCtx, spec, 0)
		done <- err
	}()
	awaitLeaseTest(t, ctx, keyed.preparing)
	req := &pb.RestoreWorkspaceSnapshotRequest{SnapshotId: snapshot.GetSnapshot().GetSnapshotId(), DestinationPath: target}
	_, err = k.RestoreWorkspaceSnapshot(ctx, req)
	requireWorkspaceBusy(t, err)
	cancelStart()
	if err := awaitLeaseTest(t, ctx, done); !errors.Is(err, context.Canceled) {
		t.Fatalf("startup returned %v when canceled", err)
	}
	if _, err := k.RestoreWorkspaceSnapshot(ctx, req); err != nil {
		t.Fatalf("snapshot restore did not acquire the released lease: %v", err)
	}
}
