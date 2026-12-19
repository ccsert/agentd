package gitworktree

import (
	"errors"
	"os"
	"path/filepath"
	"testing"

	"agentd.dev/agentd/internal/spi"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
)

func TestManagedResumeAndGuardedCleanup(t *testing.T) {
	p, source := controlsRepo(t)
	put(t, source, ".gitignore", "local.env\n")
	fixtureGit(t, source, "add", ".gitignore")
	fixtureGit(t, source, "commit", "-m", "ignore local settings")
	ctx := t.Context()
	ws := &pb.WorkspaceSpec{LocalPath: source, CleanupPolicy: pb.WorktreeCleanupPolicy_WORKTREE_CLEANUP_POLICY_KEEP}
	first, err := p.Prepare(ctx, "owner", ws)
	if err != nil {
		t.Fatal(err)
	}
	ws.WorktreePath, ws.ReuseExistingWorktree, ws.ResumeManagedWorktree = first.Path, true, true
	if _, err = p.Prepare(ctx, "other", ws); err == nil {
		t.Fatal("another session claimed the worktree")
	}
	resumed, err := p.Prepare(ctx, "owner", ws)
	if err != nil || !resumed.ManagedWT || resumed.BaseSHA != first.BaseSHA || resumed.Path != first.Path {
		t.Fatalf("resume: %+v %v", resumed, err)
	}
	guard := spi.WorkspaceCleanupOptions{RequireUnchanged: true}
	for _, file := range []string{"local.env", "extra", "data"} {
		put(t, first.Path, file, "preserve")
		result, err := p.CleanupRunWorkspace(ctx, "owner", resumed, guard)
		if err == nil || result.Cleaned {
			t.Fatalf("removed with %s", file)
		}
		if data, err := os.ReadFile(filepath.Join(first.Path, file)); err != nil || string(data) != "preserve" {
			t.Fatalf("lost %s", file)
		}
		if file == "data" {
			fixtureGit(t, first.Path, "restore", file)
		} else if err := os.Remove(filepath.Join(first.Path, file)); err != nil {
			t.Fatal(err)
		}
	}
	fixtureGit(t, first.Path, "update-index", "--assume-unchanged", "data")
	if _, err := p.CleanupRunWorkspace(ctx, "owner", resumed, guard); err == nil {
		t.Fatal("accepted hidden index entries")
	}
	fixtureGit(t, first.Path, "update-index", "--no-assume-unchanged", "data")
	for _, opts := range []spi.WorkspaceCleanupOptions{{RequireUnchanged: true, Force: true}, {RequireUnchanged: true, DeleteBranch: true}} {
		if _, err := p.CleanupRunWorkspace(ctx, "owner", resumed, opts); err == nil {
			t.Fatal("accepted unsafe options")
		}
	}
	result, err := p.CleanupRunWorkspace(ctx, "owner", resumed, guard)
	if err != nil || !result.Cleaned || result.BranchDeleted {
		t.Fatalf("remove: %+v %v", result, err)
	}
	if _, err = os.Stat(first.Path); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("directory still exists")
	}
	if got := fixtureGit(t, source, "rev-parse", first.Branch); got != first.BaseSHA {
		t.Fatal("branch lost")
	}
}

func TestGuardedCleanupPreservesCommittedWork(t *testing.T) {
	p, source := controlsRepo(t)
	ws, err := p.Prepare(t.Context(), "owner", &pb.WorkspaceSpec{LocalPath: source})
	if err != nil {
		t.Fatal(err)
	}
	put(t, ws.Path, "data", "new")
	fixtureGit(t, ws.Path, "commit", "-am", "new work")
	result, err := p.CleanupRunWorkspace(t.Context(), "owner", ws, spi.WorkspaceCleanupOptions{RequireUnchanged: true})
	if err == nil || result.Cleaned {
		t.Fatal("deleted new commit")
	}
}
