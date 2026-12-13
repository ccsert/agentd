package core_test

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"agentd.dev/agentd/internal/core"
	"agentd.dev/agentd/internal/spi"
	"agentd.dev/agentd/internal/workspaces/ephemeral"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
)

func sessionWorkspaceSpec(id string) *pb.RunSpec {
	return &pb.RunSpec{RuntimeId: "fake", RunId: id, SessionId: "session", Workspace: &pb.WorkspaceSpec{
		Mode: pb.WorkspaceMode_WORKSPACE_MODE_EPHEMERAL, ReuseExistingWorktree: true,
	}}
}

func startSessionWorkspace(t *testing.T, k *core.Kernel, spec *pb.RunSpec) (*pb.StartRunResponse, string) {
	t.Helper()
	run, err := k.StartRun(t.Context(), spec, 1)
	if err != nil {
		t.Fatal(err)
	}
	info, err := k.GetRun(t.Context(), run.GetRunId())
	if err != nil || info.GetResolvedWorkdir() == "" {
		t.Fatalf("missing workspace: %v", err)
	}
	return run, info.GetResolvedWorkdir()
}

func TestSessionWorkspaceLifecycle(t *testing.T) {
	const onSuccess = pb.WorktreeCleanupPolicy_WORKTREE_CLEANUP_POLICY_ON_SUCCESS
	const always = pb.WorktreeCleanupPolicy_WORKTREE_CLEANUP_POLICY_ALWAYS
	for _, tc := range []struct {
		name   string
		policy pb.WorktreeCleanupPolicy
		state  pb.RunState
		keep   bool
	}{
		{"default", 0, succeededState, true},
		{"keep_cancel", pb.WorktreeCleanupPolicy_WORKTREE_CLEANUP_POLICY_KEEP, pb.RunState_RUN_STATE_CANCELLED, true},
		{"success", onSuccess, succeededState, false},
		{"failure", onSuccess, failed, true},
		{"always", always, failed, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var session *hybridSession
			k, _ := hybridFixture(t, &hybridDriver{open: func(_ spi.OpenRequest, s *hybridSession) { session = s }}, nil)
			spec := sessionWorkspaceSpec("first")
			spec.Workspace.CleanupPolicy = tc.policy
			run, path := startSessionWorkspace(t, k, spec)
			writeSnapshotFixture(t, path, "marker")
			finishCleanupTestRun(t, k, session, run, tc.state)
			_, err := os.Stat(path)
			if tc.keep && err != nil || !tc.keep && !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("keep=%v, stat=%v", tc.keep, err)
			}
		})
	}
}

func TestSessionWorkspaceWriteLease(t *testing.T) {
	for _, wait := range []bool{false, true} {
		name := "busy"
		if wait {
			name = "wait"
		}
		t.Run(name, func(t *testing.T) {
			k, _ := hybridFixture(t, &hybridDriver{}, nil)
			_, path := startSessionWorkspace(t, k, sessionWorkspaceSpec("first"))
			writeSnapshotFixture(t, path, "do not lose")
			other := sessionWorkspaceSpec("second")
			other.Workspace.CleanupPolicy = pb.WorktreeCleanupPolicy_WORKTREE_CLEANUP_POLICY_ALWAYS
			ctx, cancel := context.WithTimeout(t.Context(), 150*time.Millisecond)
			defer cancel()
			if wait {
				other.Workspace.WriteLockWaitSeconds = 5
			}
			_, err := k.StartRun(ctx, other, 1)
			if wait && !errors.Is(err, context.DeadlineExceeded) {
				t.Fatalf("lease waiter did not wait for cancellation: %v", err)
			}
			if !wait {
				requireWorkspaceBusy(t, err)
			}
			if data, err := os.ReadFile(filepath.Join(path, "content")); err != nil || string(data) != "do not lose" {
				t.Fatalf("rejected run damaged holder workspace: %v", err)
			}
		})
	}
}

func TestSessionWorkspaceRestart(t *testing.T) {
	ctx := t.Context()
	root := t.TempDir()
	scratch, db := filepath.Join(root, "scratch"), filepath.Join(root, "runs.db")
	cfg := core.StorageConfig{ScratchDir: scratch}
	provider := ephemeral.New(scratch)
	store := openRecoveryStore(t, db)
	first := newHybridKernel(t, store, nil, &hybridDriver{}).WithStorage(cfg)
	if err := first.Workspaces().Upsert(provider); err != nil {
		t.Fatal(err)
	}
	previous, retained := startSessionWorkspace(t, first, sessionWorkspaceSpec("before-restart"))
	writeSnapshotFixture(t, retained, "recover me")
	if _, err := first.CancelRun(ctx, previous.GetRunId(), "stop-before-restart", "test", true); err != nil {
		t.Fatal(err)
	}
	if err := first.Shutdown(ctx); err != nil {
		t.Fatal(err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}

	// Mimic a crash between preparing directories and opening a runtime.
	pending, err := provider.Prepare(ctx, "interrupted", sessionWorkspaceSpec("pending").Workspace)
	if err != nil {
		t.Fatal(err)
	}
	writeSnapshotFixture(t, pending.Path, "earlier turn")
	orphan, err := provider.PrepareRun(ctx, "stale", &pb.WorkspaceSpec{})
	if err != nil {
		t.Fatal(err)
	}
	k := newHybridKernel(t, openRecoveryStore(t, db), nil, &hybridDriver{}).WithStorage(cfg)
	if err := k.Workspaces().Upsert(ephemeral.New(scratch)); err != nil {
		t.Fatal(err)
	}
	if _, err := k.ReconcileInterruptedRuns(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := k.ReconcileScratch(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(orphan.Path); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("orphan not cleaned")
	}
	assertSnapshotContents(t, pending.Path, "earlier turn")
	info, err := k.GetRun(ctx, previous.GetRunId())
	if err != nil || info.GetResolvedWorkdir() != retained || !info.GetWorkspaceSummary().GetManagedWorktree() {
		t.Fatalf("workspace inventory not recovered: %v", err)
	}
	_, path := startSessionWorkspace(t, k, sessionWorkspaceSpec("after-restart"))
	if path != retained {
		t.Fatal("another directory selected after restart")
	}
	assertSnapshotContents(t, path, "recover me")
}

func TestSessionWorkspaceCleanupOwnership(t *testing.T) {
	k, _ := hybridFixture(t, &hybridDriver{}, nil)
	ctx := t.Context()
	first, _ := startSessionWorkspace(t, k, sessionWorkspaceSpec("first"))
	stop := func(id string) {
		t.Helper()
		if _, err := k.CancelRun(ctx, id, "stop-"+id, "finished", true); err != nil {
			t.Fatal(err)
		}
	}
	stop(first.GetRunId())
	spec := sessionWorkspaceSpec("second")
	spec.Workspace.WriteLockWaitSeconds = 3
	second, path := startSessionWorkspace(t, k, spec)
	writeSnapshotFixture(t, path, "current")
	refuseStale := func() {
		t.Helper()
		cleaned, _ := k.CleanupRunWorkspace(ctx, &pb.CleanupRunWorkspaceRequest{RunId: first.GetRunId(), Force: true})
		if _, err := os.Stat(filepath.Join(path, "content")); cleaned.GetCleaned() || err != nil {
			t.Fatalf("old run cleaned newer workspace: %v", err)
		}
	}
	refuseStale()
	stop(second.GetRunId())
	refuseStale()
	result, err := k.CleanupRunWorkspace(ctx, &pb.CleanupRunWorkspaceRequest{RunId: second.GetRunId()})
	if err != nil || !result.GetCleaned() {
		t.Fatalf("current owner cleanup failed: %v %v", result, err)
	}
}

func TestImplicitWorkspaceStaysRunScoped(t *testing.T) {
	for _, ws := range []*pb.WorkspaceSpec{
		{}, {Mode: dir}, {Mode: pb.WorkspaceMode_WORKSPACE_MODE_GIT_WORKTREE}, {PluginDriver: "ephemeral"},
	} {
		t.Run(ws.Mode.String()+ws.PluginDriver, func(t *testing.T) {
			k, _ := hybridFixture(t, &hybridDriver{}, nil)
			ws.ReuseExistingWorktree = true
			run, path := startSessionWorkspace(t, k, &pb.RunSpec{RuntimeId: "fake", SessionId: "implicit", RunId: "default-dispatch", Workspace: ws})
			if filepath.Base(path) != run.GetRunId() || filepath.Base(filepath.Dir(path)) != "ephemeral" {
				t.Fatalf("inferred mode reused a session path: %s", path)
			}
		})
	}
}

type watchedSessionProvider struct {
	*ephemeral.Provider
	waiting chan struct{}
}

func (p *watchedSessionProvider) SessionWriteConflictKey(ctx context.Context, id string, ws *pb.WorkspaceSpec) (string, error) {
	key, err := p.Provider.SessionWriteConflictKey(ctx, id, ws)
	if ws.GetWriteLockWaitSeconds() > 0 {
		select {
		case p.waiting <- struct{}{}:
		default:
		}
	}
	return key, err
}

func TestSessionWorkspaceWaitAndReuse(t *testing.T) {
	k, _ := hybridFixture(t, &hybridDriver{}, nil)
	k.SetHybridPolicy(core.HybridPolicy{MaxConcurrentRuns: 2})
	provider := &watchedSessionProvider{Provider: ephemeral.New(filepath.Join(t.TempDir(), "scratch")), waiting: make(chan struct{}, 1)}
	if err := k.Workspaces().Upsert(provider); err != nil {
		t.Fatal(err)
	}
	first, path := startSessionWorkspace(t, k, sessionWorkspaceSpec("first"))
	writeSnapshotFixture(t, path, "shared with next turn")
	var wg sync.WaitGroup
	defer wg.Wait()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	waiter := sessionWorkspaceSpec("next")
	waiter.Workspace.WriteLockWaitSeconds = 4
	result := make(chan error, 1)
	wg.Go(func() { _, err := k.StartRun(ctx, waiter, 1); result <- err })
	awaitLeaseTest(t, ctx, provider.waiting)
	separate := sessionWorkspaceSpec("other")
	separate.SessionId = "other"
	_, other := startSessionWorkspace(t, k, separate)
	if other == path {
		t.Fatal("different sessions share a workspace")
	}
	select {
	case err := <-result:
		t.Fatalf("waiter started before release: %v", err)
	default:
	}
	if _, err := k.CancelRun(ctx, first.GetRunId(), "stop-holder", "test", true); err != nil {
		t.Fatal(err)
	}
	if err := awaitLeaseTest(t, ctx, result); err != nil {
		t.Fatal(err)
	}
	got, err := k.GetRun(ctx, waiter.RunId)
	if err != nil || got.GetResolvedWorkdir() != path {
		t.Fatalf("waiter got a different directory: %v", err)
	}
	assertSnapshotContents(t, path, "shared with next turn")
}

func TestSessionWorkspaceStartupFailure(t *testing.T) {
	ctx := t.Context()
	scratch := filepath.Join(t.TempDir(), "scratch")
	provider := ephemeral.New(scratch)
	spec := sessionWorkspaceSpec("failed-open")
	spec.Workspace.CleanupPolicy = pb.WorktreeCleanupPolicy_WORKTREE_CLEANUP_POLICY_ON_SUCCESS
	prepared, err := provider.Prepare(ctx, spec.GetSessionId(), spec.Workspace)
	if err != nil {
		t.Fatal(err)
	}
	writeSnapshotFixture(t, prepared.Path, "earlier data")
	store := openRecoveryStore(t, filepath.Join(t.TempDir(), "state.db"))
	k := newHybridKernel(t, store, nil, &failingVisibilityDriver{})
	if err := k.Workspaces().Upsert(provider); err != nil {
		t.Fatal(err)
	}
	if _, err := k.StartRun(ctx, spec, 1); err == nil {
		t.Fatal("runtime should fail to open")
	}
	assertSnapshotContents(t, prepared.Path, "earlier data")
	rows, err := store.ListManagedArtifacts(ctx, spi.ManagedArtifactFilter{
		Status: pb.ManagedArtifactStatus_MANAGED_ARTIFACT_STATUS_ORPHAN, Limit: 10,
	})
	if err != nil || len(rows) != 1 || rows[0].Path != prepared.Path || rows[0].RunID != "" {
		t.Fatalf("untracked directory must remain collectible, rows=%d err=%v", len(rows), err)
	}
	rows[0].UpdatedAt = time.Now().Add(-time.Hour)
	if err := store.UpsertManagedArtifact(ctx, rows[0]); err != nil {
		t.Fatal(err)
	}
	gc, err := k.RunGC(ctx, &pb.RunGCRequest{PruneWorktrees: true, OlderThanSeconds: 60})
	if err != nil || gc.GetPrunedWorktrees() != 1 || len(gc.GetWarnings()) != 0 {
		t.Fatalf("GC after failed startup: %v %v", gc, err)
	}
	if _, err := os.Stat(prepared.Path); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("GC left orphan: %v", err)
	}
}

func TestSessionWorkspaceGC(t *testing.T) {
	ctx := t.Context()
	k, store := hybridFixture(t, &hybridDriver{}, nil)
	run, path := startSessionWorkspace(t, k, sessionWorkspaceSpec("retained"))
	writeSnapshotFixture(t, path, "active data")
	age := func() {
		t.Helper()
		rows, err := store.ListManagedArtifacts(ctx, spi.ManagedArtifactFilter{RunID: run.GetRunId(), Limit: 10})
		if err != nil || len(rows) != 1 || rows[0].Path != path {
			t.Fatalf("expected one tracked directory, got %d: %v", len(rows), err)
		}
		rows[0].UpdatedAt = time.Now().Add(-time.Hour)
		if err := store.UpsertManagedArtifact(ctx, rows[0]); err != nil {
			t.Fatal(err)
		}
	}
	gc := func(dry bool, want int64) {
		t.Helper()
		result, err := k.RunGC(ctx, &pb.RunGCRequest{PruneWorktrees: true, OlderThanSeconds: 60, DryRun: dry})
		if err != nil || int64(result.GetPrunedWorktrees()) != want || len(result.GetWarnings()) > 0 {
			t.Fatalf("GC dry=%v, wanted %d: %v %v", dry, want, result, err)
		}
	}
	age()
	gc(false, 0)
	assertSnapshotContents(t, path, "active data")
	if _, err := k.CancelRun(ctx, run.GetRunId(), "stop", "test", true); err != nil {
		t.Fatal(err)
	}
	age()
	gc(true, 1)
	assertSnapshotContents(t, path, "active data")
	gc(false, 1)
	if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("GC left workspace: %v", err)
	}
	gc(false, 0)
}

func TestFailedSessionHandoffKeepsRetainedOwner(t *testing.T) {
	for _, policy := range []pb.WorktreeCleanupPolicy{
		pb.WorktreeCleanupPolicy_WORKTREE_CLEANUP_POLICY_KEEP,
		pb.WorktreeCleanupPolicy_WORKTREE_CLEANUP_POLICY_ALWAYS,
	} {
		t.Run(policy.String(), func(t *testing.T) {
			ctx := t.Context()
			root := t.TempDir()
			db, scratch := filepath.Join(root, "state.db"), filepath.Join(root, "scratch")
			st := openRecoveryStore(t, db)
			first := newHybridKernel(t, st, nil, &hybridDriver{})
			if err := first.Workspaces().Upsert(ephemeral.New(scratch)); err != nil {
				t.Fatal(err)
			}
			old, path := startSessionWorkspace(t, first, sessionWorkspaceSpec("previous"))
			writeSnapshotFixture(t, path, "must survive")
			if _, err := first.CancelRun(ctx, old.GetRunId(), "stop", "test", true); err != nil {
				t.Fatal(err)
			}
			if err := first.Shutdown(ctx); err != nil {
				t.Fatal(err)
			}
			if err := st.Close(); err != nil {
				t.Fatal(err)
			}
			active := openRecoveryStore(t, db)
			k := newHybridKernel(t, active, nil, &failingVisibilityDriver{})
			if err := k.Workspaces().Upsert(ephemeral.New(scratch)); err != nil {
				t.Fatal(err)
			}
			if _, err := k.ReconcileInterruptedRuns(ctx); err != nil {
				t.Fatal(err)
			}
			next := sessionWorkspaceSpec("failed-open")
			next.Workspace.CleanupPolicy = policy
			if _, err := k.StartRun(ctx, next, 1); err == nil {
				t.Fatal("expected startup failure")
			}
			assertSnapshotContents(t, path, "must survive")
			rows, err := active.ListManagedArtifacts(ctx, spi.ManagedArtifactFilter{RunID: old.GetRunId(), Limit: 10})
			if err != nil || len(rows) != 1 || rows[0].Path != path {
				t.Fatalf("previous owner lost its retained workspace, rows=%d err=%v", len(rows), err)
			}
			res, err := k.CleanupRunWorkspace(ctx, &pb.CleanupRunWorkspaceRequest{RunId: old.GetRunId()})
			if err != nil || !res.GetCleaned() {
				t.Fatalf("previous owner could not clean after failed handoff: %v %v", res, err)
			}
		})
	}
}

type cancelPreparedSession struct {
	*ephemeral.Provider
	cancel context.CancelFunc
}

func (p *cancelPreparedSession) Prepare(ctx context.Context, sessionID string, spec *pb.WorkspaceSpec) (spi.PreparedWorkspace, error) {
	prepared, err := p.Provider.Prepare(ctx, sessionID, spec)
	if err == nil {
		p.cancel()
	}
	return prepared, err
}

func TestSessionWorkspaceCancelledAfterPrepare(t *testing.T) {
	request, cancel := context.WithCancel(t.Context())
	defer cancel()
	var opened bool
	k, store := hybridFixture(t, &hybridDriver{open: func(spi.OpenRequest, *hybridSession) { opened = true }}, nil)
	provider := &cancelPreparedSession{Provider: ephemeral.New(filepath.Join(t.TempDir(), "scratch")), cancel: cancel}
	if err := k.Workspaces().Upsert(provider); err != nil {
		t.Fatal(err)
	}
	if _, err := k.StartRun(request, sessionWorkspaceSpec("cancelled"), 1); !errors.Is(err, context.Canceled) || opened {
		t.Fatalf("cancelled prepare started runtime=%v err=%v", opened, err)
	}
	rows, err := store.ListManagedArtifacts(t.Context(), spi.ManagedArtifactFilter{
		Status: pb.ManagedArtifactStatus_MANAGED_ARTIFACT_STATUS_ORPHAN, Limit: 10,
	})
	if err != nil || len(rows) != 1 || rows[0].SessionID != "session" || rows[0].RunID != "" {
		t.Fatalf("cancelled prepare lost the directory inventory, rows=%d err=%v", len(rows), err)
	}
}
