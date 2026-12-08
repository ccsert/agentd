package gitworktree

import (
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	agentdv1 "agentd.dev/agentd/sdk/go/agentd/v1"
)

func TestApplyMergeExpectedTreeAndPermissions(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("POSIX permissions")
	}
	p, source := fixture(t)
	put(t, source, "private", "base")
	if err := os.Chmod(filepath.Join(source, "private"), 0600); err != nil {
		t.Fatal(err)
	}
	w, err := p.Prepare(t.Context(), "apply", &agentdv1.WorkspaceSpec{LocalPath: source, AllowShadowGit: true})
	if err != nil {
		t.Fatal(err)
	}
	dirs := []string{w.Path}
	put(t, w.Path, "private", "first edit")
	before, err := p.CheckMerge(t.Context(), dirs, "", false)
	if err != nil || !before.Clean {
		t.Fatalf("preview: %v %v", before, err)
	}
	put(t, w.Path, "private", "second edit")
	for _, expected := range []string{"", before.MergedTreeSha} {
		if got, err := p.ApplyMerge(t.Context(), dirs, expected, ""); err == nil {
			t.Fatalf("accepted stale or empty expectation: %v", got)
		}
		if read(t, source, "private") != "base" {
			t.Fatal("source modified by rejected apply")
		}
	}
	after, err := p.CheckMerge(t.Context(), dirs, "", false)
	if err != nil {
		t.Fatal(err)
	}
	applied, err := p.ApplyMerge(t.Context(), dirs, after.MergedTreeSha, "")
	if err != nil || !applied.Applied || read(t, source, "private") != "second edit" {
		t.Fatalf("apply: %v %v", applied, err)
	}
	info, err := os.Stat(filepath.Join(source, "private"))
	if err != nil || info.Mode().Perm() != 0600 {
		t.Fatalf("private file: %v %v", info, err)
	}
}

func TestApplyJournalRecovery(t *testing.T) {
	for _, state := range []string{"preparing", "applying", "committed", "edited before move"} {
		t.Run(state, func(t *testing.T) {
			p, source := fixture(t)
			put(t, source, "file", "base")
			w, err := p.Prepare(t.Context(), "recovery", &agentdv1.WorkspaceSpec{LocalPath: source, AllowShadowGit: true})
			if err != nil {
				t.Fatal(err)
			}
			put(t, w.Path, "file", "merged")
			ctx := t.Context()
			repo, err := commonDir(ctx, w.Path)
			if err != nil {
				t.Fatal(err)
			}
			var meta shadowMeta
			if err := readJSON(filepath.Join(repo, shadowMetadata), &meta); err != nil {
				t.Fatal(err)
			}
			tree, err := snapshotWorktree(ctx, w.Path, w.HeadSHA, "")
			if err != nil {
				t.Fatal(err)
			}
			commit, err := commitTree(ctx, repo, tree, meta.BaseSHA, "simulated merge")
			if err != nil {
				t.Fatal(err)
			}
			root, err := os.OpenRoot(source)
			if err != nil {
				t.Fatal(err)
			}
			defer root.Close()
			j := applyJournal{State: "preparing", Source: meta.Source, Base: meta.BaseSHA, BaseTree: meta.BaseTree, Tree: tree, Commit: commit, Dir: ".agentd-apply-test"}
			if err := j.save(repo); err != nil {
				t.Fatal(err)
			}
			changes, err := stageChanges(ctx, repo, root, []string{"file"}, &j)
			if err != nil {
				t.Fatal(err)
			}
			want, wantBase := "base", meta.BaseSHA
			if state != "preparing" {
				j.State = "applying"
				if err := j.save(repo); err != nil {
					t.Fatal(err)
				}
				if state == "edited before move" {
					put(t, source, "file", "human edit")
					want = "human edit"
				}
				err := changes.install(ctx, repo, root, &j)
				if state == "edited before move" {
					if err == nil || !strings.Contains(err.Error(), "changed before backup") {
						t.Fatalf("backup verification: %v", err)
					}
				} else if err != nil {
					t.Fatal(err)
				}
			}
			if state == "committed" {
				j.State = "committed"
				if err := j.save(repo); err != nil {
					t.Fatal(err)
				}
				want, wantBase = "merged", commit
			}
			// Recreate the provider to exercise recovery from disk through CheckMerge.
			p = New(p.repoCacheDir, p.worktreesDir)
			for range 2 {
				if _, err := p.CheckMerge(ctx, []string{w.Path}, "", false); err != nil {
					t.Fatal(err)
				}
			}
			head, err := resolveCommit(ctx, repo, "refs/heads/agentd-base")
			if err != nil || head != wantBase || read(t, source, "file") != want {
				t.Fatalf("recovered head=%s content=%q err=%v", head, read(t, source, "file"), err)
			}
			if err := readJSON(filepath.Join(repo, shadowMetadata), &meta); err != nil || meta.BaseSHA != wantBase {
				t.Fatalf("metadata: %+v %v", meta, err)
			}
			for _, path := range []string{filepath.Join(repo, journalName), filepath.Join(source, j.Dir)} {
				if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
					t.Fatalf("recovery left %s: %v", path, err)
				}
			}
		})
	}
}

func fixtureGit(t *testing.T, dir string, args ...string) string {
	t.Helper()
	cmd := exec.CommandContext(t.Context(), "git", append([]string{"-C", dir, "-c", "user.name=Test", "-c", "user.email=test@example.test", "-c", "commit.gpgsign=false"}, args...)...)
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("git %v: %v %s", args, err, out)
	}
	return strings.TrimSpace(string(out))
}

func TestPrepareGitIsolationAndRemoteTracking(t *testing.T) {
	p, source := fixture(t)
	git := func(args ...string) string { return fixtureGit(t, source, args...) }
	git("init", "-b", "main")
	put(t, source, "tracked", "base")
	put(t, source, ".gitattributes", "tracked filter=agentd-test\n")
	git("add", ".")
	git("commit", "-m", "initial")
	git("branch", "reserved")
	reserved := git("rev-parse", "reserved")
	put(t, source, "tracked", "next")
	git("commit", "-am", "next")
	for _, base := range []string{"", "main"} {
		spec := &agentdv1.WorkspaceSpec{RepoUrl: source, BaseRef: base}
		first, err := p.Prepare(t.Context(), "first-"+base, spec)
		if err != nil {
			t.Fatal(err)
		}
		git("commit", "--allow-empty", "-m", "advance")
		next, err := p.Prepare(t.Context(), "next-"+base, spec)
		if err != nil || next.BaseSHA == first.BaseSHA || next.BaseSHA != git("rev-parse", "HEAD") {
			t.Fatalf("remote base: %+v %v", next, err)
		}
	}
	if _, err := p.Prepare(t.Context(), "collision", &agentdv1.WorkspaceSpec{LocalPath: source, CheckoutBranch: "reserved"}); err == nil || git("rev-parse", "reserved") != reserved {
		t.Fatal("existing host branch was accepted or modified")
	}
	if _, err := p.Prepare(t.Context(), "helper", &agentdv1.WorkspaceSpec{RepoUrl: "ext::false"}); err == nil || !strings.Contains(err.Error(), "not allowed") {
		t.Fatalf("external protocol: %v", err)
	}
	if runtime.GOOS == "windows" {
		return
	}
	marker := filepath.Join(filepath.Dir(source), "executed")
	hook := filepath.Join(source, ".git", "hooks", "post-checkout")
	if err := os.WriteFile(hook, []byte("#!/bin/sh\ntouch \""+marker+"\"\n"), 0700); err != nil {
		t.Fatal(err)
	}
	git("config", "filter.agentd-test.smudge", "touch \""+marker+"\"")
	git("config", "filter.agentd-test.clean", "touch \""+marker+"\"")
	git("config", "filter.agentd-test.required", "true")
	spec := &agentdv1.WorkspaceSpec{LocalPath: source}
	w, err := p.Prepare(t.Context(), "isolated", spec)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := p.Prepare(t.Context(), "isolated", spec); err != nil {
		t.Fatal(err)
	}
	if _, err := p.CheckMerge(t.Context(), []string{w.Path}, "", false); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(marker); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("Git executed hook or filter: %v", err)
	}
}

func TestPruneOrphans(t *testing.T) {
	p, source := fixture(t)
	put(t, source, "data", "content")
	spec := &agentdv1.WorkspaceSpec{LocalPath: source, AllowShadowGit: true}
	active, err := p.Prepare(t.Context(), "active", spec)
	if err != nil {
		t.Fatal(err)
	}
	orphan, err := p.Prepare(t.Context(), "orphan", spec)
	if err != nil {
		t.Fatal(err)
	}
	dirs := map[string]struct{}{active.Path + string(filepath.Separator) + ".": {}}
	n, _, warnings, err := p.PruneOrphans(t.Context(), dirs, time.Hour, false)
	if n != 0 || len(warnings) > 0 || err != nil {
		t.Fatalf("recent: %d %v %v", n, warnings, err)
	}
	for _, dry := range []bool{true, false} {
		n, bytes, warnings, err := p.PruneOrphans(t.Context(), dirs, 0, dry)
		if n != 1 || bytes < int64(len("content")) || len(warnings) > 0 || err != nil {
			t.Fatalf("dry=%t prune: %d %d %v %v", dry, n, bytes, warnings, err)
		}
		if _, err := os.Stat(active.Path); err != nil {
			t.Fatal(err)
		}
		if _, err := os.Stat(orphan.Path); dry && err != nil || !dry && !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("dry=%t orphan: %v", dry, err)
		}
	}
}
