package gitworktree

import (
	"context"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	agentdv1 "agentd.dev/agentd/sdk/go/agentd/v1"
)

func TestInspectPreparedWorktree(t *testing.T) {
	if _, err := exec.LookPath("git"); err != nil {
		t.Skip("git is unavailable")
	}
	ctx := t.Context()
	root := t.TempDir()
	repo := filepath.Join(root, "source repo")
	if err := os.Mkdir(repo, 0o755); err != nil {
		t.Fatal(err)
	}
	git := func(path string, args ...string) string {
		t.Helper()
		cmd := exec.CommandContext(ctx, "git", append([]string{"-C", path, "-c", "user.name=Agent Test",
			"-c", "user.email=agent@example.test", "-c", "commit.gpgSign=false"}, args...)...)
		out, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("git %v: %v: %s", args, err, out)
		}
		return strings.TrimSpace(string(out))
	}
	git(repo, "init", "-b", "main")
	git(repo, "commit", "--allow-empty", "-m", "initial")
	provider := New(filepath.Join(root, "cache"), filepath.Join(root, "worktrees"))
	prepared, err := provider.Prepare(ctx, "session", &agentdv1.WorkspaceSpec{
		RepoUrl: repo, BaseRef: "main", CheckoutBranch: "requested",
	})
	if err != nil {
		t.Fatal(err)
	}
	git(prepared.Path, "checkout", "-b", "final")
	git(prepared.Path, "commit", "--allow-empty", "-m", "final")
	head := git(prepared.Path, "rev-parse", "HEAD")
	summary, err := provider.Inspect(ctx, prepared.Path)
	if err != nil || head == prepared.HeadSHA || summary.GetMode() != agentdv1.WorkspaceMode_WORKSPACE_MODE_GIT_WORKTREE ||
		summary.GetCheckoutBranch() != "final" || summary.GetHeadSha() != head || summary.GetWorkspaceRef() != filepath.Base(prepared.Path) {
		t.Fatalf("Inspect = %v, %v, want final at %s", summary, err, head)
	}

	git(prepared.Path, "checkout", "--detach", head)
	summary, err = provider.Inspect(ctx, prepared.Path)
	if err != nil || summary.GetCheckoutBranch() != "HEAD" || summary.GetHeadSha() != head {
		t.Fatalf("Inspect detached HEAD = %v, %v", summary, err)
	}
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	if summary, err := provider.Inspect(canceled, prepared.Path); summary != nil || !errors.Is(err, context.Canceled) {
		t.Fatalf("Inspect canceled = %v, %v", summary, err)
	}
}
