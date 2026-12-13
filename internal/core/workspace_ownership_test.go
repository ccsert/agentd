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

const ownedCommit = "0123456789abcdef0123456789abcdef01234567"

// Like a managed repository, a provider can resolve an automatic worktree
// path only during Prepare. An explicit path can be locked in advance.
type ownedWorkspace struct {
	runCleanupWorkspace
	pushes int
}

func (w *ownedWorkspace) WriteConflictKey(_ context.Context, spec *pb.WorkspaceSpec) (string, error) {
	return spec.GetWorktreePath(), nil
}

func (w *ownedWorkspace) Prepare(_ context.Context, _ string, spec *pb.WorkspaceSpec) (spi.PreparedWorkspace, error) {
	return spi.PreparedWorkspace{
		Driver: w.Name(), Path: w.path, ManagedWT: true, WriteConflictKey: w.path,
		RepositoryBinding: "fixture-binding", HeadSHA: ownedCommit, CleanupPolicy: spec.GetCleanupPolicy(),
	}, nil
}

func (w *ownedWorkspace) Inspect(context.Context, string) (*pb.WorkspaceSummary, error) {
	return &pb.WorkspaceSummary{Mode: w.Mode(), HeadSha: ownedCommit}, nil
}

func (w *ownedWorkspace) PushWorkspace(_ context.Context, req spi.WorkspacePush) (string, error) {
	w.pushes++
	return req.HeadSHA, nil
}

func (w *ownedWorkspace) spec(id string) *pb.RunSpec {
	return &pb.RunSpec{RunId: id, SessionId: "session", RuntimeId: "fake", Workspace: &pb.WorkspaceSpec{PluginDriver: w.Name(), WorktreePath: w.path}}
}

func ownedFixture(t *testing.T) (*core.Kernel, *ownedWorkspace, func(string)) {
	t.Helper()
	var session *hybridSession
	k, _ := hybridFixture(t, &hybridDriver{open: func(_ spi.OpenRequest, s *hybridSession) { session = s }}, nil)
	w := &ownedWorkspace{runCleanupWorkspace: runCleanupWorkspace{
		hybridWorkspace: hybridWorkspace{mode: pb.WorkspaceMode_WORKSPACE_MODE_GIT_WORKTREE},
		path:            filepath.Join(t.TempDir(), "managed"),
	}}
	k.Workspaces().MustRegister(w)
	writeSnapshotFixture(t, w.path, "retained")
	start := func(id string) {
		t.Helper()
		run, err := k.StartRun(t.Context(), w.spec(id), 0)
		if err != nil {
			t.Fatal(err)
		}
		session.events <- &pb.RecordEnvelope{Payload: &pb.RecordEnvelope_ControlEvent{ControlEvent: &pb.ControlEvent{
			Kind: pb.ControlEventKind_CONTROL_EVENT_KIND_RUN_TERMINAL, RunState: succeededState,
		}}}
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		if err := k.Subscribe(ctx, run.GetStreamId(), 0, true, func(*pb.RecordEnvelope) error { return nil }); err != nil {
			t.Fatal(err)
		}
	}
	return k, w, start
}

func TestManagedWorkspaceCleanupAndPushRequireCurrentOwner(t *testing.T) {
	for _, active := range []bool{true, false} {
		name := "retained"
		if active {
			name = "active"
		}
		t.Run(name, func(t *testing.T) {
			k, w, finish := ownedFixture(t)
			finish("previous")
			if active {
				if _, err := k.StartRun(t.Context(), w.spec("current"), 0); err != nil {
					t.Fatal(err)
				}
			} else {
				finish("current")
			}
			push := &pb.PushRunWorkspaceRequest{RunId: "previous", ExpectedHeadSha: ownedCommit, TargetRef: "refs/heads/task", RepoCredentialsRef: "fixture"}
			_, err := k.PushRunWorkspace(t.Context(), push)
			if (!errors.Is(err, spi.ErrWorkspaceBusy) && !errors.Is(err, spi.ErrRepoPushSource)) || w.pushes != 0 {
				t.Fatalf("old owner push: %v", err)
			}
			stale := &pb.CleanupRunWorkspaceRequest{RunId: "previous", Force: true}
			if res, err := k.CleanupRunWorkspace(t.Context(), stale); err == nil || res.GetCleaned() || len(w.calls) != 0 {
				t.Fatalf("old owner cleaned another Run's worktree: %v %v", res, err)
			}
			assertSnapshotContents(t, w.path, "retained")
			if active {
				return
			}
			push.RunId = "current"
			if _, err := k.PushRunWorkspace(t.Context(), push); err != nil || w.pushes != 1 {
				t.Fatalf("current owner push: %v", err)
			}
			res, err := k.CleanupRunWorkspace(t.Context(), &pb.CleanupRunWorkspaceRequest{RunId: "current"})
			if err != nil || !res.GetCleaned() {
				t.Fatalf("current owner cleanup: %v %v", res, err)
			}
			writeSnapshotFixture(t, w.path, "replacement")
			res, err = k.CleanupRunWorkspace(t.Context(), &pb.CleanupRunWorkspaceRequest{RunId: "current", Force: true})
			if err != nil || res.GetCleaned() || len(w.calls) != 1 {
				t.Fatalf("repeated cleanup: %v %v", res, err)
			}
			assertSnapshotContents(t, w.path, "replacement")
		})
	}
}

func TestManagedWorkspaceLateConflictPreservesLeaseHolder(t *testing.T) {
	k, w, _ := ownedFixture(t)
	if _, err := k.StartRun(t.Context(), w.spec("holder"), 0); err != nil {
		t.Fatal(err)
	}
	other := w.spec("collision")
	other.Workspace.WorktreePath = ""
	other.Workspace.CleanupPolicy = pb.WorktreeCleanupPolicy_WORKTREE_CLEANUP_POLICY_ALWAYS
	_, err := k.StartRun(t.Context(), other, 0)
	requireWorkspaceBusy(t, err)
	if len(w.calls) != 0 {
		t.Fatal("a rejected startup cleaned the active writer's directory")
	}
	assertSnapshotContents(t, w.path, "retained")
}
