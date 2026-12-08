package core_test

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"agentd.dev/agentd/internal/core"
	"agentd.dev/agentd/internal/spi"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
)

type workspaceCleanupCall struct {
	sessionID string
	prepared  spi.PreparedWorkspace
	opts      spi.WorkspaceCleanupOptions
}

type runCleanupWorkspace struct {
	hybridWorkspace
	path  string
	calls []workspaceCleanupCall
}

func (w *runCleanupWorkspace) Name() string { return "run-cleanup-workspace" }

func (w *runCleanupWorkspace) Prepare(_ context.Context, _ string, spec *pb.WorkspaceSpec) (spi.PreparedWorkspace, error) {
	return spi.PreparedWorkspace{
		Driver: w.Name(), Path: w.path, Branch: "starting-branch", HeadSHA: "starting-head", BaseSHA: "base", ShadowGit: true,
		ManagedWT: !spec.GetReuseExistingWorktree(), CleanupPolicy: spec.GetCleanupPolicy(), DeleteBranch: spec.GetDeleteBranchOnCleanup(),
	}, nil
}

func (w *runCleanupWorkspace) Inspect(context.Context, string) (*pb.WorkspaceSummary, error) {
	return &pb.WorkspaceSummary{Mode: w.Mode(), CheckoutBranch: "final-branch", HeadSha: "final-head"}, nil
}

func (w *runCleanupWorkspace) CleanupRunWorkspace(_ context.Context, id string, prepared spi.PreparedWorkspace, opts spi.WorkspaceCleanupOptions) (spi.WorkspaceCleanupResult, error) {
	w.calls = append(w.calls, workspaceCleanupCall{id, prepared, opts})
	err := os.RemoveAll(prepared.Path)
	return spi.WorkspaceCleanupResult{Cleaned: err == nil, BranchDeleted: err == nil && opts.DeleteBranch, Message: "cleanup complete"}, err
}

func finishCleanupTestRun(t *testing.T, k *core.Kernel, s *hybridSession, run *pb.StartRunResponse, state pb.RunState) {
	t.Helper()
	s.events <- &pb.RecordEnvelope{Payload: &pb.RecordEnvelope_ControlEvent{ControlEvent: &pb.ControlEvent{
		Kind: pb.ControlEventKind_CONTROL_EVENT_KIND_RUN_TERMINAL, RunState: state,
	}}}
	awaitHookCondition(t, func() bool {
		result, err := k.GetRun(t.Context(), run.GetRunId())
		return err == nil && result.GetState() == state
	})
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	if err := k.Shutdown(ctx); err != nil {
		t.Fatal(err)
	}
}

func TestTerminalManagedWorkspaceCleanupPolicies(t *testing.T) {
	const (
		succeeded = pb.RunState_RUN_STATE_SUCCEEDED
		cancelled = pb.RunState_RUN_STATE_CANCELLED
		keep      = pb.WorktreeCleanupPolicy_WORKTREE_CLEANUP_POLICY_KEEP
		onSuccess = pb.WorktreeCleanupPolicy_WORKTREE_CLEANUP_POLICY_ON_SUCCESS
		always    = pb.WorktreeCleanupPolicy_WORKTREE_CLEANUP_POLICY_ALWAYS
	)
	for _, test := range []struct {
		name      string
		policy    pb.WorktreeCleanupPolicy
		state     pb.RunState
		unmanaged bool
		clean     bool
	}{
		{name: "unspecified", state: succeeded},
		{name: "keep", policy: keep, state: succeeded},
		{name: "on success", policy: onSuccess, state: succeeded, clean: true},
		{name: "on success failure", policy: onSuccess, state: failed},
		{name: "on success cancellation", policy: onSuccess, state: cancelled},
		{name: "always on failure", policy: always, state: failed, clean: true},
		{name: "always on cancellation", policy: always, state: cancelled, clean: true},
		{name: "unmanaged", policy: always, state: succeeded, unmanaged: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			var session *hybridSession
			k, _ := hybridFixture(t, &hybridDriver{open: func(_ spi.OpenRequest, s *hybridSession) { session = s }}, nil)
			w := &runCleanupWorkspace{hybridWorkspace: hybridWorkspace{mode: docker}, path: filepath.Join(t.TempDir(), "workspace")}
			if err := os.Mkdir(w.path, 0o700); err != nil {
				t.Fatal(err)
			}
			k.Workspaces().MustRegister(w)
			run, err := k.StartRun(t.Context(), &pb.RunSpec{
				RuntimeId: "fake", Workspace: &pb.WorkspaceSpec{
					PluginDriver: w.Name(), CleanupPolicy: test.policy,
					ReuseExistingWorktree: test.unmanaged, DeleteBranchOnCleanup: true,
				},
			}, 0)
			if err != nil {
				t.Fatal(err)
			}
			finishCleanupTestRun(t, k, session, run, test.state)
			info, err := k.GetRun(t.Context(), run.GetRunId())
			summary := info.GetWorkspaceSummary()
			if err != nil || info.GetResolvedWorkdir() != w.path || summary.GetManagedWorktree() == test.unmanaged || summary.GetCleanupPolicy() != test.policy {
				t.Fatalf("terminal workspace metadata = %v, %v", info, err)
			}
			_, statErr := os.Stat(w.path)
			if !test.clean {
				if len(w.calls) != 0 || statErr != nil {
					t.Fatalf("workspace should be kept, calls %v, stat %v", w.calls, statErr)
				}
				return
			}
			if len(w.calls) != 1 || !w.calls[0].opts.DeleteBranch || w.calls[0].opts.Force || !os.IsNotExist(statErr) {
				t.Fatalf("unexpected cleanup: calls %v, stat %v", w.calls, statErr)
			}
		})
	}
}

func TestExplicitRunWorkspaceCleanup(t *testing.T) {
	for _, managed := range []bool{true, false} {
		name := "unmanaged"
		if managed {
			name = "managed"
		}
		t.Run(name, func(t *testing.T) {
			var session *hybridSession
			k, _ := hybridFixture(t, &hybridDriver{open: func(_ spi.OpenRequest, s *hybridSession) { session = s }}, nil)
			w := &runCleanupWorkspace{hybridWorkspace: hybridWorkspace{mode: docker}, path: filepath.Join(t.TempDir(), "workspace")}
			if err := os.Mkdir(w.path, 0o700); err != nil {
				t.Fatal(err)
			}
			k.Workspaces().MustRegister(w)
			run, err := k.StartRun(t.Context(), &pb.RunSpec{
				RuntimeId: "fake", Workspace: &pb.WorkspaceSpec{PluginDriver: w.Name(), ReuseExistingWorktree: !managed},
			}, 0)
			if err != nil {
				t.Fatal(err)
			}
			req := &pb.CleanupRunWorkspaceRequest{RunId: run.GetRunId(), Force: true, DeleteBranch: true}
			if _, err := k.CleanupRunWorkspace(t.Context(), req); !errors.Is(err, core.ErrWorkspacePrecondition) {
				t.Fatalf("active run cleanup: %v", err)
			}
			finishCleanupTestRun(t, k, session, run, pb.RunState_RUN_STATE_SUCCEEDED)
			result, err := k.CleanupRunWorkspace(t.Context(), req)
			if err != nil {
				t.Fatal(err)
			}
			if !managed {
				if result.GetCleaned() || result.GetMessage() != "workspace is not managed by agentd" || len(w.calls) != 0 {
					t.Fatalf("unmanaged cleanup = %v, calls %v", result, w.calls)
				}
				if _, err := os.Stat(w.path); err != nil {
					t.Fatal(err)
				}
				return
			}
			if !result.GetCleaned() || !result.GetBranchDeleted() || result.GetMessage() != "cleanup complete" || len(w.calls) != 1 {
				t.Fatalf("managed cleanup = %v, calls %v", result, w.calls)
			}
			call := w.calls[0]
			want := spi.PreparedWorkspace{Driver: w.Name(), Path: w.path, Branch: "final-branch", HeadSHA: "final-head", BaseSHA: "base", ShadowGit: true, ManagedWT: true}
			if call.sessionID != run.GetSessionId() || !call.opts.Force || !call.opts.DeleteBranch || call.prepared != want {
				t.Fatalf("cleanup got %+v, want prepared %+v", call, want)
			}
		})
	}
}
