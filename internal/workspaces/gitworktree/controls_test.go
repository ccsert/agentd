package gitworktree

import (
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"agentd.dev/agentd/internal/spi"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
)

func controlsRepo(t *testing.T) (*Provider, string) {
	t.Helper()
	p, source := fixture(t)
	fixtureGit(t, source, "init", "-b", "main")
	put(t, source, "data", "initial")
	fixtureGit(t, source, "add", ".")
	fixtureGit(t, source, "commit", "-m", "initial")
	return p, source
}

func TestCustomWorktreeAllowedRoots(t *testing.T) {
	p, source := fixture(t)
	put(t, source, "data", "start")
	root, err := canonicalDir(filepath.Dir(source))
	if err != nil {
		t.Fatal(err)
	}
	outside := t.TempDir()
	p.WithAllowedRoots([]string{root})
	badPath := filepath.Join(outside, "worktree")
	link := filepath.Join(root, "escape")
	symlinkErr := os.Symlink(outside, link)
	unrelated := filepath.Join(root, "unrelated")
	if err := os.Mkdir(unrelated, 0o700); err != nil {
		t.Fatal(err)
	}
	existingFile := filepath.Join(root, "file")
	put(t, root, "file", "unchanged")
	for _, tc := range []struct {
		name, source, destination, wantError string
	}{
		{"local path outside roots", outside, "", "outside configured"},
		{"worktree path outside roots", source, badPath, "outside configured"},
		{"worktree symlink outside roots", source, filepath.Join(link, "missing", "child"), "outside configured"},
		{"source symlink outside roots", link, "", "outside configured"},
		{"inside shadow source", source, filepath.Join(source, "nested", "worktree"), "must be outside local_path"},
		{"existing directory", source, unrelated, "different Git repository"},
		{"existing file", source, existingFile, "not a directory"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if strings.Contains(tc.name, "symlink") && symlinkErr != nil {
				t.Skip(symlinkErr)
			}
			_, err := p.Prepare(t.Context(), tc.name, &pb.WorkspaceSpec{
				LocalPath: tc.source, WorktreePath: tc.destination, AllowShadowGit: true,
			})
			if err == nil || !strings.Contains(err.Error(), tc.wantError) {
				t.Fatalf("Prepare error = %v, want %q", err, tc.wantError)
			}
		})
	}
	path := filepath.Join(root, "nested", "custom")
	spec := &pb.WorkspaceSpec{LocalPath: source, WorktreePath: path, AllowShadowGit: true,
		CleanupPolicy: pb.WorktreeCleanupPolicy_WORKTREE_CLEANUP_POLICY_ON_SUCCESS, DeleteBranchOnCleanup: true}
	first, err := p.Prepare(t.Context(), "custom", spec)
	if err != nil || first.Path != path || !first.ManagedWT || !first.ShadowGit || !first.DeleteBranch ||
		first.BaseSHA == "" || first.CleanupPolicy != spec.GetCleanupPolicy() {
		t.Fatalf("Prepare custom = %+v, %v", first, err)
	}
	second, err := p.Prepare(t.Context(), "custom", spec)
	if err != nil || first != second {
		t.Fatalf("repeat Prepare = %+v, %v", second, err)
	}
	spec.CheckoutBranch = first.Branch
	if _, err := p.Prepare(t.Context(), "other-session", spec); err == nil {
		t.Fatal("a different session adopted the managed worktree")
	}
	summary, err := p.Inspect(t.Context(), path)
	if err != nil || !summary.GetManagedWorktree() || summary.GetCleanupPolicy() != first.CleanupPolicy {
		t.Fatalf("Inspect = %v, %v", summary, err)
	}
	result, err := p.CleanupRunWorkspace(t.Context(), "custom", first, spi.WorkspaceCleanupOptions{DeleteBranch: true})
	if err != nil || !result.Cleaned || !result.BranchDeleted {
		t.Fatalf("cleanup custom worktree = %+v, %v", result, err)
	}
}

func TestReuseOrchestratorWorktree(t *testing.T) {
	p, source := controlsRepo(t)
	root, err := canonicalDir(filepath.Dir(source))
	if err != nil {
		t.Fatal(err)
	}
	dir := filepath.Join(root, "orchestrator")
	fixtureGit(t, source, "worktree", "add", "-b", "orchestrator", dir)
	p.WithAllowedRoots([]string{root})
	spec := &pb.WorkspaceSpec{LocalPath: source, WorktreePath: dir,
		ReuseExistingWorktree: true, DetachHead: true, CheckoutBranch: "ignored",
		CleanupPolicy: pb.WorktreeCleanupPolicy_WORKTREE_CLEANUP_POLICY_ALWAYS, DeleteBranchOnCleanup: true}
	prepared, err := p.Prepare(t.Context(), "reused", spec)
	if err != nil || prepared.Path != dir || prepared.ManagedWT || prepared.BaseSHA != prepared.HeadSHA ||
		prepared.Branch != "orchestrator" || prepared.DeleteBranch || prepared.CleanupPolicy != pb.WorktreeCleanupPolicy_WORKTREE_CLEANUP_POLICY_KEEP {
		t.Fatalf("Prepare reused = %+v, %v", prepared, err)
	}
	if prepared, err := p.Prepare(t.Context(), "fallback", &pb.WorkspaceSpec{LocalPath: dir, ReuseExistingWorktree: true}); err != nil || prepared.Path != dir {
		t.Fatalf("reuse local_path = %+v, %v", prepared, err)
	}
	if _, err := p.Prepare(t.Context(), "remote", &pb.WorkspaceSpec{RepoUrl: source, ReuseExistingWorktree: true}); err == nil {
		t.Fatal("reuse accepted repo_url without a local worktree")
	}
	if _, err := p.Prepare(t.Context(), "not-git", &pb.WorkspaceSpec{LocalPath: root, ReuseExistingWorktree: true}); err == nil {
		t.Fatal("reuse accepted a non-Git directory")
	}
	put(t, dir, "data", "edited")
	diff, err := p.Diff(t.Context(), dir, true, 2048)
	if err != nil || !diff.GetDirty() || !strings.Contains(diff.GetPatch(), "+edited") || diff.GetBaseSha() != prepared.HeadSHA {
		t.Fatalf("Diff reused = %v, %v", diff, err)
	}
	merge, err := p.CheckMerge(t.Context(), []string{dir}, "", false)
	if err != nil || !merge.GetClean() || !reflect.DeepEqual(merge.GetChangedFiles(), []string{"data"}) {
		t.Fatalf("CheckMerge reused = %v, %v", merge, err)
	}
	for _, managed := range []bool{false, true} {
		prepared.ManagedWT = managed
		result, err := p.CleanupRunWorkspace(t.Context(), "reused", prepared, spi.WorkspaceCleanupOptions{Force: true, DeleteBranch: true})
		if err != nil || result.Cleaned || result.BranchDeleted || result.Message != "worktree is not managed by agentd" {
			t.Fatalf("cleanup reused worktree = %+v, %v", result, err)
		}
	}
	if head := fixtureGit(t, dir, "rev-parse", "--abbrev-ref", "HEAD"); head != "orchestrator" {
		t.Fatalf("orchestrator checkout changed to %s", head)
	}
}

func TestDetachedWorktreeAndRunCleanup(t *testing.T) {
	p, source := controlsRepo(t)
	branches := fixtureGit(t, source, "branch", "--format=%(refname)")
	spec := &pb.WorkspaceSpec{LocalPath: source, DetachHead: true, CheckoutBranch: "ignored"}
	first, err := p.Prepare(t.Context(), "detached", spec)
	if err != nil || !first.ManagedWT || first.Branch != "" || first.HeadSHA == "" {
		t.Fatalf("Prepare detached = %+v, %v", first, err)
	}
	second, err := p.Prepare(t.Context(), "detached", spec)
	if err != nil || first != second {
		t.Fatalf("repeat Prepare = %+v, %v", second, err)
	}
	summary, err := p.Inspect(t.Context(), first.Path)
	if err != nil || !summary.GetManagedWorktree() || summary.GetCheckoutBranch() != "" {
		t.Fatalf("Inspect detached = %v, %v", summary, err)
	}
	put(t, first.Path, "data", "dirty")
	opts := spi.WorkspaceCleanupOptions{DeleteBranch: true}
	if _, err := p.CleanupRunWorkspace(t.Context(), "detached", first, opts); err == nil || !strings.Contains(err.Error(), "force=true") {
		t.Fatalf("dirty cleanup error = %v", err)
	}
	opts.Force = true
	result, err := p.CleanupRunWorkspace(t.Context(), "detached", first, opts)
	if err != nil || !result.Cleaned || result.BranchDeleted {
		t.Fatalf("forced cleanup detached = %+v, %v", result, err)
	}
	result, err = p.CleanupRunWorkspace(t.Context(), "detached", first, opts)
	if err != nil || result.Cleaned || result.Message != "worktree already absent" {
		t.Fatalf("repeat cleanup = %+v, %v", result, err)
	}
	if _, err := os.Stat(first.Path); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("cleaned worktree is still present: %v", err)
	}
	if list := fixtureGit(t, source, "worktree", "list", "--porcelain"); strings.Count(list, "worktree ") != 1 {
		t.Fatalf("stale worktree registration: %s", list)
	}
	if got := fixtureGit(t, source, "branch", "--format=%(refname)"); got != branches {
		t.Fatalf("detached run changed branches: %q -> %q", branches, got)
	}
}

func TestPrunePreservesUnmanagedWorktreeUnderManagedRoot(t *testing.T) {
	p, source := controlsRepo(t)
	if err := os.MkdirAll(p.worktreesDir, 0o700); err != nil {
		t.Fatal(err)
	}
	dir := filepath.Join(p.worktreesDir, "wt-1234567890abcdef")
	fixtureGit(t, source, "worktree", "add", "-b", "orchestrator", dir)
	prepared, err := p.Prepare(t.Context(), "reuse", &pb.WorkspaceSpec{WorktreePath: dir, ReuseExistingWorktree: true})
	if err != nil || prepared.ManagedWT {
		t.Fatalf("reuse = %+v, %v", prepared, err)
	}
	n, _, warnings, err := p.PruneOrphans(t.Context(), nil, 0, false)
	if err != nil || len(warnings) > 0 || n != 0 {
		t.Fatalf("prune = %d, %v, %v", n, warnings, err)
	}
	if head := fixtureGit(t, dir, "rev-parse", "--abbrev-ref", "HEAD"); head != "orchestrator" {
		t.Fatalf("orchestrator checkout changed to %s", head)
	}
}

func TestCleanupProtectsBranchCheckedOutElsewhere(t *testing.T) {
	p, source := controlsRepo(t)
	ctx := t.Context()
	prepared, err := p.Prepare(ctx, "managed", &pb.WorkspaceSpec{LocalPath: source})
	if err != nil {
		t.Fatal(err)
	}
	fixtureGit(t, prepared.Path, "checkout", "--detach")
	elsewhere := filepath.Join(filepath.Dir(source), "other-checkout")
	fixtureGit(t, source, "worktree", "add", elsewhere, prepared.Branch)
	result, err := p.CleanupRunWorkspace(ctx, "managed", prepared, spi.WorkspaceCleanupOptions{DeleteBranch: true})
	if err == nil || !result.Cleaned || result.BranchDeleted {
		t.Fatalf("cleanup = %+v, %v", result, err)
	}
	if branch := fixtureGit(t, elsewhere, "rev-parse", "--abbrev-ref", "HEAD"); branch != prepared.Branch {
		t.Fatalf("branch checked out elsewhere disappeared: %q", branch)
	}
}

func TestApplyMergeReusedShadowWithoutWorktreeMetadata(t *testing.T) {
	p, source := fixture(t)
	put(t, source, "data", "initial")
	prepared, err := p.Prepare(t.Context(), "shadow", &pb.WorkspaceSpec{LocalPath: source, AllowShadowGit: true})
	if err != nil {
		t.Fatal(err)
	}
	dir := filepath.Join(filepath.Dir(source), "external-shadow")
	fixtureGit(t, prepared.Path, "worktree", "add", "--detach", dir, prepared.BaseSHA)
	reused, err := p.Prepare(t.Context(), "reuse", &pb.WorkspaceSpec{WorktreePath: dir, ReuseExistingWorktree: true})
	if err != nil || reused.ManagedWT {
		t.Fatalf("reuse = %+v, %v", reused, err)
	}
	put(t, dir, "data", "changed")
	dirs := []string{reused.Path}
	checked, err := p.CheckMerge(t.Context(), dirs, "", false)
	if err != nil || !checked.GetClean() {
		t.Fatalf("check merge = %v, %v", checked, err)
	}
	applied, err := p.ApplyMerge(t.Context(), dirs, checked.GetMergedTreeSha(), "")
	if err != nil || !applied.GetApplied() {
		t.Fatalf("apply merge = %v, %v", applied, err)
	}
	if got, err := os.ReadFile(filepath.Join(source, "data")); err != nil || string(got) != "changed" {
		t.Fatalf("merge did not update its shadow source: %q, %v", got, err)
	}
}
