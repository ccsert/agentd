package gitworktree

import (
	"errors"
	"net/http"
	"net/http/cgi"
	"net/http/httptest"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"agentd.dev/agentd/internal/spi"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
)

func TestRemoteBareRepoNonDefaultBranchLifecycle(t *testing.T) {
	if _, err := exec.LookPath("git"); err != nil {
		t.Skip("git is unavailable")
	}
	ctx := t.Context()
	root := t.TempDir()
	work := filepath.Join(root, "work")
	remote := filepath.Join(root, "remote.git")
	for _, dir := range []string{work, remote} {
		if err := os.Mkdir(dir, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	fixtureGit(t, remote, "init", "--bare", "-b", "main")
	fixtureGit(t, work, "init", "-b", "main")
	put(t, work, "hello.txt", "main-v1\n")
	fixtureGit(t, work, "add", ".")
	fixtureGit(t, work, "commit", "-m", "main initial")
	mainSHA := fixtureGit(t, work, "rev-parse", "HEAD")

	fixtureGit(t, work, "checkout", "-b", "feature/demo")
	put(t, work, "hello.txt", "demo-main\n")
	put(t, work, "feature.txt", "demo-v1\n")
	fixtureGit(t, work, "add", ".")
	fixtureGit(t, work, "commit", "-m", "feature demo initial")
	demoSHA := fixtureGit(t, work, "rev-parse", "HEAD")

	fixtureGit(t, work, "remote", "add", "origin", remote)
	fixtureGit(t, work, "push", "origin", "main", "feature/demo")

	provider := New(filepath.Join(root, "cache"), filepath.Join(root, "worktrees"))

	for _, tc := range []struct {
		name    string
		repoURL string
		baseRef string
		wantSHA string
		wantTxt string
	}{
		{"empty default", remote, "", mainSHA, "main-v1\n"},
		{"HEAD default", remote, "HEAD", mainSHA, "main-v1\n"},
		{"main branch", remote, "main", mainSHA, "main-v1\n"},
		{"non-default branch", remote, "feature/demo", demoSHA, "demo-main\n"},
		{"origin prefixed", remote, "origin/feature/demo", demoSHA, "demo-main\n"},
		{"full refs heads", remote, "refs/heads/feature/demo", demoSHA, "demo-main\n"},
		{
			"file url non-default",
			(&url.URL{Scheme: "file", Path: filepath.ToSlash(remote)}).String(),
			"feature/demo",
			demoSHA,
			"demo-main\n",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			sessionID := "remote-" + strings.ReplaceAll(tc.name, " ", "-")
			prepared, err := provider.Prepare(ctx, sessionID, &pb.WorkspaceSpec{
				Mode:                  pb.WorkspaceMode_WORKSPACE_MODE_GIT_WORKTREE,
				RepoUrl:               tc.repoURL,
				BaseRef:               tc.baseRef,
				ReuseExistingWorktree: false,
			})
			if err != nil {
				t.Fatalf("Prepare(%s): %v", tc.baseRef, err)
			}
			if !prepared.ManagedWT || prepared.ShadowGit {
				t.Fatalf("unexpected flags: %+v", prepared)
			}
			if prepared.BaseSHA != tc.wantSHA || prepared.HeadSHA != tc.wantSHA {
				t.Fatalf("SHA = (base=%s head=%s), want %s", prepared.BaseSHA, prepared.HeadSHA, tc.wantSHA)
			}
			if got := read(t, prepared.Path, "hello.txt"); got != tc.wantTxt {
				t.Fatalf("hello.txt = %q, want %q", got, tc.wantTxt)
			}
			if tc.wantSHA == demoSHA {
				put(t, prepared.Path, "feature.txt", "demo-v2\n")
				put(t, prepared.Path, "notes.txt", "new note\n")
			} else {
				put(t, prepared.Path, "hello.txt", "main-edited\n")
			}

			summary, err := provider.Inspect(ctx, prepared.Path)
			if err != nil {
				t.Fatalf("Inspect: %v", err)
			}
			if summary.GetMode() != pb.WorkspaceMode_WORKSPACE_MODE_GIT_WORKTREE ||
				summary.GetDriver() != "git_worktree" ||
				!summary.GetManagedWorktree() ||
				summary.GetShadowGit() ||
				summary.GetBaseSha() != tc.wantSHA ||
				summary.GetHeadSha() != tc.wantSHA ||
				summary.GetCheckoutBranch() != prepared.Branch {
				t.Fatalf("unexpected Inspect summary: %+v (prepared=%+v)", summary, prepared)
			}

			diff, err := provider.Diff(ctx, prepared.Path, true, 4096)
			if err != nil {
				t.Fatalf("Diff: %v", err)
			}
			if !diff.GetDirty() || diff.GetBaseSha() != tc.wantSHA || diff.GetHeadSha() != tc.wantSHA || diff.GetBranch() != prepared.Branch {
				t.Fatalf("unexpected Diff metadata: %+v", diff)
			}
			if tc.wantSHA == demoSHA {
				if len(diff.GetFiles()) != 2 || !strings.Contains(diff.GetPatch(), "+demo-v2") || !strings.Contains(diff.GetPatch(), "+new note") {
					t.Fatalf("unexpected feature Diff: files=%+v patch=%q", diff.GetFiles(), diff.GetPatch())
				}
			} else if len(diff.GetFiles()) != 1 || !strings.Contains(diff.GetPatch(), "+main-edited") {
				t.Fatalf("unexpected main Diff: files=%+v patch=%q", diff.GetFiles(), diff.GetPatch())
			}

			if _, err := provider.CleanupRunWorkspace(ctx, sessionID, prepared, spi.WorkspaceCleanupOptions{}); err == nil || !strings.Contains(err.Error(), "force=true") {
				t.Fatalf("expected dirty cleanup rejection, got %v", err)
			}
			res, err := provider.CleanupRunWorkspace(ctx, sessionID, prepared, spi.WorkspaceCleanupOptions{Force: true, DeleteBranch: true})
			if err != nil || !res.Cleaned || !res.BranchDeleted {
				t.Fatalf("CleanupRunWorkspace = %+v, %v", res, err)
			}
			if _, err := os.Stat(prepared.Path); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("worktree path still exists after cleanup: %v", err)
			}
		})
	}

	// Newly pushed branch and updated existing branch must be fetched into the bare cache.
	put(t, work, "feature.txt", "demo-updated\n")
	fixtureGit(t, work, "add", ".")
	fixtureGit(t, work, "commit", "-m", "feature demo update")
	demoUpdatedSHA := fixtureGit(t, work, "rev-parse", "HEAD")
	fixtureGit(t, work, "checkout", "-b", "feature/pushed-later")
	put(t, work, "later.txt", "later\n")
	fixtureGit(t, work, "add", ".")
	fixtureGit(t, work, "commit", "-m", "pushed later")
	laterSHA := fixtureGit(t, work, "rev-parse", "HEAD")
	fixtureGit(t, work, "push", "origin", "feature/demo", "feature/pushed-later")

	for _, tc := range []struct {
		name    string
		baseRef string
		wantSHA string
		file    string
		wantTxt string
	}{
		{"updated branch", "feature/demo", demoUpdatedSHA, "feature.txt", "demo-updated\n"},
		{"newly pushed branch", "feature/pushed-later", laterSHA, "later.txt", "later\n"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			sessionID := "remote-" + strings.ReplaceAll(tc.name, " ", "-")
			prepared, err := provider.Prepare(ctx, sessionID, &pb.WorkspaceSpec{
				Mode:                  pb.WorkspaceMode_WORKSPACE_MODE_GIT_WORKTREE,
				RepoUrl:               remote,
				BaseRef:               tc.baseRef,
				ReuseExistingWorktree: false,
			})
			if err != nil {
				t.Fatalf("Prepare(%s): %v", tc.baseRef, err)
			}
			if prepared.BaseSHA != tc.wantSHA || read(t, prepared.Path, tc.file) != tc.wantTxt {
				t.Fatalf("got base=%s %s=%q, want %s %q", prepared.BaseSHA, tc.file, read(t, prepared.Path, tc.file), tc.wantSHA, tc.wantTxt)
			}
			if res, err := provider.CleanupRunWorkspace(ctx, sessionID, prepared, spi.WorkspaceCleanupOptions{DeleteBranch: true}); err != nil || !res.Cleaned || !res.BranchDeleted {
				t.Fatalf("CleanupRunWorkspace = %+v, %v", res, err)
			}
		})
	}

	// Deleted branch that existed during initial bare clone must not resolve from stale refs/heads/*.
	fixtureGit(t, work, "push", "origin", "--delete", "feature/demo")
	if _, err := provider.Prepare(ctx, "remote-deleted-demo", &pb.WorkspaceSpec{
		Mode:    pb.WorkspaceMode_WORKSPACE_MODE_GIT_WORKTREE,
		RepoUrl: remote,
		BaseRef: "feature/demo",
	}); err == nil || !strings.Contains(err.Error(), "no longer exists") {
		t.Fatalf("expected deleted branch error, got %v", err)
	}

	// Deleted branch pushed after initial bare clone must also fail to resolve.
	fixtureGit(t, work, "push", "origin", "--delete", "feature/pushed-later")
	if _, err := provider.Prepare(ctx, "remote-deleted-later", &pb.WorkspaceSpec{
		Mode:    pb.WorkspaceMode_WORKSPACE_MODE_GIT_WORKTREE,
		RepoUrl: remote,
		BaseRef: "feature/pushed-later",
	}); err == nil {
		t.Fatalf("expected deleted newly-pushed branch to fail")
	}

	// Deleted branch referenced as refs/heads/<branch> must not fall back to stale refs/heads/*.
	if _, err := provider.Prepare(ctx, "remote-deleted-full", &pb.WorkspaceSpec{
		Mode:    pb.WorkspaceMode_WORKSPACE_MODE_GIT_WORKTREE,
		RepoUrl: remote,
		BaseRef: "refs/heads/feature/demo",
	}); err == nil {
		t.Fatalf("expected deleted refs/heads/ branch to fail")
	}

	cacheDir := filepath.Join(root, "cache", shortHash(remote)+".git")
	if list := fixtureGit(t, cacheDir, "worktree", "list", "--porcelain"); strings.Count(list, "worktree ") != 1 {
		t.Fatalf("stale worktree registration in bare cache: %s", list)
	}
}

func TestRemoteLoopbackHTTPNonDefaultBranch(t *testing.T) {
	git, err := exec.LookPath("git")
	if err != nil {
		t.Skip("git is unavailable")
	}
	ctx := t.Context()
	root := t.TempDir()
	work := filepath.Join(root, "work")
	remote := filepath.Join(root, "remote.git")
	for _, dir := range []string{work, remote} {
		if err := os.Mkdir(dir, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	fixtureGit(t, remote, "init", "--bare", "-b", "main")
	fixtureGit(t, work, "init", "-b", "main")
	put(t, work, "README.md", "main\n")
	fixtureGit(t, work, "add", ".")
	fixtureGit(t, work, "commit", "-m", "main")
	fixtureGit(t, work, "checkout", "-b", "feature/demo")
	put(t, work, "README.md", "demo\n")
	fixtureGit(t, work, "add", ".")
	fixtureGit(t, work, "commit", "-m", "demo")
	demoSHA := fixtureGit(t, work, "rev-parse", "HEAD")
	fixtureGit(t, work, "remote", "add", "origin", remote)
	fixtureGit(t, work, "push", "origin", "main", "feature/demo")

	backend := &cgi.Handler{
		Path: git,
		Args: []string{"http-backend"},
		Dir:  root,
		Env:  []string{"GIT_PROJECT_ROOT=" + root, "GIT_HTTP_EXPORT_ALL=1"},
	}
	server := httptest.NewServer(http.HandlerFunc(backend.ServeHTTP))
	defer server.Close()

	provider := New(filepath.Join(root, "cache"), filepath.Join(root, "worktrees"))
	provider.WithScratchDir(t.TempDir())
	repoURL := server.URL + "/remote.git"

	prepared, err := provider.Prepare(ctx, "http-demo", &pb.WorkspaceSpec{
		Mode:                  pb.WorkspaceMode_WORKSPACE_MODE_GIT_WORKTREE,
		RepoUrl:               repoURL,
		BaseRef:               "feature/demo",
		ReuseExistingWorktree: false,
	})
	if err != nil {
		t.Fatalf("Prepare http feature/demo: %v", err)
	}
	if prepared.BaseSHA != demoSHA || read(t, prepared.Path, "README.md") != "demo\n" {
		t.Fatalf("got base=%s README=%q, want %s", prepared.BaseSHA, read(t, prepared.Path, "README.md"), demoSHA)
	}
	put(t, prepared.Path, "README.md", "demo-http-edit\n")
	diff, err := provider.Diff(ctx, prepared.Path, true, 4096)
	if err != nil || !diff.GetDirty() || !strings.Contains(diff.GetPatch(), "+demo-http-edit") {
		t.Fatalf("Diff http = %+v, %v", diff, err)
	}
	res, err := provider.CleanupRunWorkspace(ctx, "http-demo", prepared, spi.WorkspaceCleanupOptions{Force: true, DeleteBranch: true})
	if err != nil || !res.Cleaned || !res.BranchDeleted {
		t.Fatalf("CleanupRunWorkspace http = %+v, %v", res, err)
	}
}
