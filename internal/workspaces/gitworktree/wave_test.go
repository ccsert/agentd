package gitworktree

import (
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"testing"

	agentdv1 "agentd.dev/agentd/sdk/go/agentd/v1"
)

func put(t *testing.T, dir, path, body string) {
	t.Helper()
	if err := os.WriteFile(filepath.Join(dir, path), []byte(body), 0644); err != nil {
		t.Fatal(err)
	}
}

func read(t *testing.T, dir, path string) string {
	t.Helper()
	data, err := os.ReadFile(filepath.Join(dir, path))
	if err != nil {
		t.Fatal(err)
	}
	return string(data)
}

func fixture(t *testing.T) (*Provider, string) {
	t.Helper()
	root := t.TempDir()
	source := filepath.Join(root, "source")
	if err := os.Mkdir(source, 0755); err != nil {
		t.Fatal(err)
	}
	return New(filepath.Join(root, "cache"), filepath.Join(root, "worktrees")), source
}

func TestLocalGitDiff(t *testing.T) {
	p, source := fixture(t)
	ctx := t.Context()
	git := func(dir string, args ...string) {
		t.Helper()
		if err := runGit(ctx, dir, append([]string{"-c", "user.name=Test", "-c", "user.email=test@local", "-c", "commit.gpgSign=false"}, args...)...); err != nil {
			t.Fatal(err)
		}
	}
	git(source, "init")
	put(t, source, "tracked", "base\n")
	git(source, "add", ".")
	git(source, "commit", "-m", "base")
	w, err := p.Prepare(ctx, "local", &agentdv1.WorkspaceSpec{LocalPath: source})
	if err != nil {
		t.Fatal(err)
	}
	common, err := commonDir(ctx, w.Path)
	expected, expectedErr := canonicalDir(filepath.Join(source, ".git"))
	if expectedErr != nil {
		t.Fatal(expectedErr)
	}
	if err != nil || common != expected || w.ShadowGit || !w.ManagedWT || w.BaseSHA != w.HeadSHA {
		t.Fatalf("prepare: %+v common=%s %v", w, common, err)
	}
	put(t, w.Path, "tracked", "committed\n")
	git(w.Path, "commit", "-am", "change")
	put(t, w.Path, "untracked\t雪", "uncommitted\n")
	dir, err := gitDir(ctx, w.Path)
	if err != nil {
		t.Fatal(err)
	}
	index := read(t, dir, "index")
	diff, err := p.Diff(ctx, w.Path, true, 30)
	if err != nil {
		t.Fatal(err)
	}
	if diff.BaseSha != w.BaseSHA || diff.HeadSha == w.HeadSHA || !diff.Dirty || !diff.PatchTruncated || len(diff.Patch) > 30 || len(diff.Files) != 2 || diff.Files[0].Path != "tracked" || diff.Files[0].Additions != 1 || diff.Files[0].Deletions != 1 || diff.Files[1].Path != "untracked\t雪" || read(t, dir, "index") != index {
		t.Fatalf("diff: %v", diff)
	}
	if _, err := p.CheckMerge(ctx, []string{w.Path}, "", true); err == nil || !strings.Contains(err.Error(), "pull request") {
		t.Fatalf("non-shadow apply: %v", err)
	}
}

func TestShadowMerge(t *testing.T) {
	for _, mode := range []string{"clean", "conflict", "external", "symlink", "oversize"} {
		t.Run(mode, func(t *testing.T) {
			p, source := fixture(t)
			ctx := t.Context()
			original := "first\na\nb\nc\nd\nlast\n"
			put(t, source, "shared", original)
			put(t, source, "remove-me", "remove\n")
			put(t, source, "expand", "file")
			if err := os.Mkdir(filepath.Join(source, "collapse"), 0755); err != nil {
				t.Fatal(err)
			}
			put(t, source, "collapse/child", "child")
			spec := &agentdv1.WorkspaceSpec{LocalPath: source, ShadowBaseId: "group"}
			if _, err := p.Prepare(ctx, "denied", spec); err == nil || !strings.Contains(err.Error(), "allow_shadow_git=true") {
				t.Fatalf("opt-in: %v", err)
			}
			spec.AllowShadowGit = true
			if mode == "oversize" {
				path := filepath.Join(source, "large")
				put(t, source, "large", "")
				if err := os.Truncate(path, shadowFileLimit+1); err != nil {
					t.Fatal(err)
				}
				if _, err := p.Prepare(ctx, "big", spec); err == nil {
					t.Fatal("oversized file accepted")
				}
				return
			}
			outside := filepath.Join(filepath.Dir(source), "outside")
			put(t, filepath.Dir(source), "outside", "untouched")
			if err := os.Symlink(outside, filepath.Join(source, "link")); err != nil {
				t.Fatal(err)
			}
			var paths [2]string
			var bases [2]string
			var wg sync.WaitGroup
			for i, id := range []string{"one", "two"} {
				wg.Add(1)
				go func() {
					defer wg.Done()
					w, err := p.Prepare(ctx, id, spec)
					if err != nil || !w.ShadowGit || w.BaseSHA == "" || w.BaseSHA != w.HeadSHA {
						t.Errorf("prepare %+v: %v", w, err)
						return
					}
					paths[i], bases[i] = w.Path, w.BaseSHA
				}()
			}
			wg.Wait()
			if bases[0] == "" || bases[0] != bases[1] {
				t.Fatalf("bases: %v", bases)
			}
			if _, err := os.Lstat(filepath.Join(paths[0], "link")); !os.IsNotExist(err) {
				t.Fatalf("outside link copied: %v", err)
			}
			put(t, paths[0], "shared", strings.Replace(original, "first", "start", 1))
			put(t, paths[0], "one", "1")
			if mode == "clean" {
				if err := os.Remove(filepath.Join(paths[0], "expand")); err != nil {
					t.Fatal(err)
				}
				if err := os.Mkdir(filepath.Join(paths[0], "expand"), 0755); err != nil {
					t.Fatal(err)
				}
				put(t, paths[0], "expand/child", "new child")
				if err := os.RemoveAll(filepath.Join(paths[1], "collapse")); err != nil {
					t.Fatal(err)
				}
				put(t, paths[1], "collapse", "new file")
			}
			put(t, paths[1], "two", "2")
			if err := os.Remove(filepath.Join(paths[1], "remove-me")); err != nil {
				t.Fatal(err)
			}
			if mode == "conflict" {
				put(t, paths[1], "shared", strings.Replace(original, "first", "different", 1))
			} else {
				put(t, paths[1], "shared", strings.Replace(original, "last", "end", 1))
			}
			if mode == "symlink" {
				put(t, paths[0], "link", "unsafe")
			}
			check, err := p.CheckMerge(ctx, paths[:], "", false)
			if err != nil {
				t.Fatal(err)
			}
			if mode == "conflict" {
				if check.Clean || check.Applied || !reflect.DeepEqual(check.ConflictFiles, []string{"shared"}) || len(check.Conflicts) != 1 || check.Conflicts[0].Path != "shared" || check.Conflicts[0].Reason == "" {
					t.Fatalf("conflict: %v", check)
				}
			} else {
				if !check.Clean || check.Applied || check.MergedTreeSha == "" {
					t.Fatalf("merge preview: %v", check)
				}
				if mode == "external" {
					put(t, source, "shared", "human\n")
					original = "human\n"
				}
				applied, err := p.CheckMerge(ctx, paths[:], "", true)
				switch mode {
				case "symlink":
					if err == nil || read(t, filepath.Dir(source), "outside") != "untouched" {
						t.Fatalf("symlink apply: %v %v", applied, err)
					}
				case "external":
					if err != nil || applied.Clean || applied.Applied || !reflect.DeepEqual(applied.ConflictFiles, []string{"shared"}) {
						t.Fatalf("external apply: %v %v", applied, err)
					}
				case "clean":
					if err != nil || !applied.Clean || !applied.Applied || applied.MergedTreeSha != check.MergedTreeSha {
						t.Fatalf("apply: %v %v", applied, err)
					}
					original = "start\na\nb\nc\nd\nend\n"
					if read(t, source, "expand/child") != "new child" || read(t, source, "collapse") != "new file" {
						t.Fatal("file and directory replacements were not applied")
					}
					if read(t, source, "one") != "1" || read(t, source, "two") != "2" {
						t.Fatal("missing merged files")
					}
					if _, err := os.Stat(filepath.Join(source, "remove-me")); !os.IsNotExist(err) {
						t.Fatalf("deleted file: %v", err)
					}
					retry, err := p.CheckMerge(ctx, paths[:], "", true)
					if err != nil || !retry.Applied {
						t.Fatalf("retry: %v %v", retry, err)
					}
				}
			}
			if read(t, source, "shared") != original {
				t.Fatal("unexpected source content")
			}
			if _, err := os.Lstat(filepath.Join(source, ".git")); !os.IsNotExist(err) {
				t.Fatalf("source Git metadata: %v", err)
			}
		})
	}
}
