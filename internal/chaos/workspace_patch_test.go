package chaos_test

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"agentd.dev/agentd/internal/core"
	"agentd.dev/agentd/internal/spi"
	"agentd.dev/agentd/internal/workspaces/gitworktree"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
)

func TestTerminalWorkspacePatchPerRun(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	root := t.TempDir()
	repo := initChaosGitRepo(t, ctx, root)
	driver := &chaos15Driver{id: "patch-fixture", requests: make(chan spi.OpenRequest, 1), opened: make(chan *chaos15Session, 1)}
	k, st := newIsolationKernel(t, ctx, driver)
	k.Workspaces().MustRegister(gitworktree.New(filepath.Join(root, "cache"), filepath.Join(root, "trees")))
	const credential = "fixture-run-credential"
	k.SetHybridPolicy(core.HybridPolicy{LocalSyncMode: pb.LocalSyncMode_LOCAL_SYNC_MODE_METADATA_USAGE})
	remoteCount := 0
	for _, id := range []string{"requested", "default", "local", "sensitive"} {
		spec := &pb.RunSpec{
			RunId: id, SessionId: "same-session", RuntimeId: driver.id,
			IncludeWorkspacePatch: id != "default",
			RunCredentials:        map[string]string{"sample": credential},
			Metadata:              map[string]string{"include_workspace_patch": "true"},
			Workspace:             &pb.WorkspaceSpec{Mode: pb.WorkspaceMode_WORKSPACE_MODE_GIT_WORKTREE, RepoUrl: repo},
		}
		if id == "sensitive" {
			spec.Workspace.CleanupPolicy = pb.WorktreeCleanupPolicy_WORKTREE_CLEANUP_POLICY_ALWAYS
		}
		epoch := int64(1)
		if id == "local" {
			epoch = 0
			spec.LocalSyncMode = pb.LocalSyncMode_LOCAL_SYNC_MODE_METADATA_USAGE
		}
		start, err := k.StartRun(ctx, spec, epoch)
		if err != nil {
			t.Fatal(err)
		}
		req, session := <-driver.requests, <-driver.opened
		if err := os.WriteFile(filepath.Join(req.ResolvedWorkdir, "tracked.txt"), []byte("visible-change "+credential+"\n"), 0600); err != nil {
			t.Fatal(err)
		}
		if id == "sensitive" {
			if err := os.WriteFile(filepath.Join(req.ResolvedWorkdir, ".env.production"), []byte("confidential\n"), 0600); err != nil {
				t.Fatal(err)
			}
			// Automatic cleanup preserves dirty worktrees. Commit only in the disposable fixture.
			runProfileCommand(t, ctx, req.ResolvedWorkdir, "git", "add", "-f", "tracked.txt", ".env.production")
			runProfileCommand(t, ctx, req.ResolvedWorkdir, "git", "-c", "user.name=Test", "-c", "user.email=test@example.invalid", "commit", "-qm", "fixture")
		}
		session.emit(&pb.RecordEnvelope{Payload: &pb.RecordEnvelope_ControlEvent{ControlEvent: &pb.ControlEvent{
			Kind: pb.ControlEventKind_CONTROL_EVENT_KIND_RUN_TERMINAL, RunState: pb.RunState_RUN_STATE_SUCCEEDED,
		}}})
		if err := k.Subscribe(ctx, start.GetStreamId(), 0, true, func(record *pb.RecordEnvelope) error {
			if strings.Contains(record.String(), "visible-change") {
				t.Error("patch in event stream")
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		run, err := k.GetRun(ctx, id)
		if err != nil || run.GetWorkspaceSummary().GetPatchPreview() != "" || run.GetWorkspaceSummary().GetPatchTruncated() {
			t.Fatalf("%s: unexpected metadata: %v, %v", id, run, err)
		}
		if id == "local" {
			pending, err := st.ListPendingLocalRunSyncs(ctx, 10)
			if err != nil || len(pending) != 1 || pending[0].Run.GetWorkspaceSummary().GetPatchPreview() != "" ||
				pending[0].Run.GetWorkspaceSummary().GetPatchTruncated() || pending[0].Run.GetWorkspaceSummary().GetDiffStats().GetFilesChanged() != 1 {
				t.Fatalf("unexpected local metadata: %v, %v", pending, err)
			}
			continue
		}
		remoteCount++
		reports, err := st.ListPendingTerminals(ctx, 10)
		if err != nil || len(reports) != remoteCount {
			t.Fatalf("%s: completion count %d, %v", id, len(reports), err)
		}
		for _, report := range reports {
			ws := report.GetWorkspaceSummary()
			if !ws.GetManagedWorktree() || ws.GetDiffStats().GetFilesChanged() < 1 || report.GetTerminalState() != pb.RunState_RUN_STATE_SUCCEEDED {
				t.Fatalf("unexpected completion: %v", report)
			}
			patch := ws.GetPatchPreview()
			if report.GetRunId() == "requested" {
				if !strings.Contains(patch, "+visible-change [REDACTED]") || strings.Contains(patch, credential) || ws.GetPatchTruncated() {
					t.Fatalf("unexpected preview: %q", patch)
				}
			} else if patch != "" || ws.GetPatchTruncated() != (report.GetRunId() == "sensitive") {
				t.Fatalf("unexpected preview for %s", report.GetRunId())
			}
		}
		if id == "sensitive" {
			awaitIsolationCondition(t, ctx, "worktree cleanup", func() bool {
				_, err := os.Stat(req.ResolvedWorkdir)
				return os.IsNotExist(err)
			})
		}
	}
}
