package gitworktree

import (
	"os"
	"path/filepath"
	"testing"

	"agentd.dev/agentd/internal/spi"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
)

func TestApplyLinkedWorktrees(t *testing.T) {
	for _, scenario := range []string{"clean", "conflict", "stale", "dirty", "staged", "branch", "revoked", "collision", "partial", "unbound"} {
		t.Run(scenario, func(t *testing.T) {
			p, src := fixture(t)
			ctx := t.Context()
			git := func(args ...string) {
				t.Helper()
				if err := runGit(ctx, src, append([]string{"-c", "user.name=Test", "-c", "user.email=test@local", "-c", "commit.gpgSign=false"}, args...)...); err != nil {
					t.Fatal(err)
				}
			}
			git("init")
			put(t, src, "a", "base\n")
			put(t, src, ".gitignore", "ignored\n")
			git("add", ".")
			git("commit", "-m", "base")
			spec := &pb.WorkspaceSpec{LocalPath: src}
			a, err := p.Prepare(ctx, "a", spec)
			if err != nil {
				t.Fatal(err)
			}
			b, err := p.Prepare(ctx, "b", spec)
			if err != nil {
				t.Fatal(err)
			}
			put(t, a.Path, "a", "change\n")
			put(t, b.Path, "b", "second\n")
			if scenario == "conflict" {
				put(t, b.Path, "a", "third\n")
			}
			if scenario == "collision" {
				git("check-ignore", "ignored")
				put(t, src, "ignored", "keep")
				put(t, b.Path, "ignored", "replace")
				if err := runGit(ctx, b.Path, "add", "-f", "ignored"); err != nil {
					t.Fatal(err)
				}
				if err := runGit(ctx, b.Path, "-c", "user.name=Test", "-c", "user.email=test@local", "commit", "-m", "add ignored"); err != nil {
					t.Fatal(err)
				}
			}
			if scenario == "partial" {
				put(t, b.Path, "z", "bad")
				if err := os.Symlink("a", filepath.Join(b.Path, "bad-link")); err != nil {
					t.Skip(err)
				}
			}
			dirs := []string{a.Path, b.Path}
			check, err := p.CheckMerge(ctx, dirs, "", false)
			if err != nil {
				t.Fatal(err)
			}
			if read(t, src, "a") != "base\n" {
				t.Fatal("preflight wrote project")
			}
			if scenario == "conflict" {
				if check.Clean || len(check.ConflictFiles) != 1 || check.ConflictFiles[0] != "a" {
					t.Fatal(check)
				}
				return
			}
			if !check.Clean || check.MergedTreeSha == "" {
				t.Fatal(check)
			}
			want := "base\n"
			switch scenario {
			case "unbound":
				if err := os.Remove(p.linkedBinding(b.Path)); err != nil {
					t.Fatal(err)
				}
			case "stale":
				put(t, b.Path, "b", "after preview")
			case "dirty", "staged":
				want = "user\n"
				put(t, src, "a", want)
				if scenario == "staged" {
					git("add", "a")
				}
			case "branch":
				git("switch", "-c", "other")
			case "revoked":
				ctx = spi.WithWorkspaceSourcePolicy(ctx, func(string) bool { return false })
			}
			result, err := p.ApplyMerge(ctx, dirs, check.MergedTreeSha, "")
			if scenario == "clean" {
				if err != nil || !result.GetApplied() || read(t, src, "b") != "second\n" {
					t.Fatalf("clean apply: %v %v", result, err)
				}
				want = "change\n"
				git("diff", "--cached", "--exit-code", a.BaseSHA)
			} else {
				if err == nil || result.GetApplied() {
					t.Fatalf("unsafe apply: %v %v", result, err)
				}
				if _, err := os.Lstat(filepath.Join(src, "b")); !os.IsNotExist(err) {
					t.Fatal("partial apply")
				}
			}
			if read(t, src, "a") != want || read(t, a.Path, "a") != "change\n" {
				t.Fatal("unexpected content")
			}
			if scenario == "collision" && read(t, src, "ignored") != "keep" {
				t.Fatal("overwrote ignored file")
			}
			if dirs, _ := filepath.Glob(filepath.Join(src, ".agentd-apply-*")); len(dirs) > 0 {
				t.Fatal(dirs)
			}
		})
	}
}
