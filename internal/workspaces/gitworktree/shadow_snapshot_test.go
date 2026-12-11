package gitworktree

import (
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"slices"
	"strings"
	"testing"
	"time"

	agentdv1 "agentd.dev/agentd/sdk/go/agentd/v1"
)

func TestShadowSnapshotNativeGitObjects(t *testing.T) {
	p, source := fixture(t)
	ctx := t.Context()
	t.Setenv("GIT_DEFAULT_HASH", "sha256")
	const binary = "\x00\xffblob\r\n"
	put(t, source, "sample.bin", binary)
	put(t, source, "duplicate.bin", binary)
	put(t, source, "empty", "")
	put(t, source, "script", "#!/bin/sh\n")
	if err := os.Chmod(filepath.Join(source, "script"), 0755); err != nil {
		t.Fatal(err)
	}
	w, err := p.Prepare(ctx, "native-git", &agentdv1.WorkspaceSpec{LocalPath: source, AllowShadowGit: true})
	if err != nil {
		t.Fatal(err)
	}
	repo, err := commonDir(ctx, w.Path)
	if err != nil {
		t.Fatal(err)
	}
	if got := fixtureGit(t, repo, "fsck", "--strict"); got != "" {
		t.Fatalf("git fsck --strict reported %q", got)
	}
	tree := fixtureGit(t, w.Path, "rev-parse", "HEAD^{tree}")
	oid := fixtureGit(t, w.Path, "rev-parse", "HEAD:sample.bin")
	if len(oid) != 40 || oid != fixtureGit(t, w.Path, "hash-object", "--no-filters", "sample.bin") ||
		oid != fixtureGit(t, w.Path, "rev-parse", "HEAD:duplicate.bin") {
		t.Fatalf("wrong blob ID %q", oid)
	}
	if got := fixtureGit(t, w.Path, "ls-tree", "HEAD", "script"); runtime.GOOS != "windows" && !strings.HasPrefix(got, "100755 ") {
		t.Fatalf("wrong mode for script: %q", got)
	}
	loose := filepath.Join(repo, "objects", oid[:2], oid[2:])
	past := time.Unix(946684800, 0)
	if err := os.Chtimes(loose, past, past); err != nil {
		t.Fatal(err)
	}
	root, err := os.OpenRoot(source)
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()
	if again, err := p.snapshotSource(ctx, repo, root, ""); err != nil || again != tree {
		t.Fatalf("repeat snapshot = %s, %v, want %s", again, err, tree)
	}
	if info, err := os.Stat(loose); err != nil || !info.ModTime().Equal(past) {
		t.Fatalf("existing object was rewritten: %v, %v", info, err)
	}

	put(t, w.Path, "empty", "change\n")
	if got := fixtureGit(t, w.Path, "diff", "HEAD", "--", "empty"); !strings.Contains(got, "+change") {
		t.Fatalf("native diff = %q", got)
	}
	put(t, w.Path, "sample.bin", "damaged")
	fixtureGit(t, w.Path, "checkout", "HEAD", "--", "sample.bin", "empty")
	if read(t, w.Path, "sample.bin") != binary || read(t, w.Path, "empty") != "" {
		t.Fatal("native checkout did not restore the original blobs")
	}
}

func TestShadowSnapshotSymlinkIgnoreFile(t *testing.T) {
	p, source := fixture(t)
	outside := t.TempDir()
	put(t, outside, "rules", "*\n")
	if err := os.Symlink(filepath.Join(outside, "rules"), filepath.Join(source, ".gitignore")); err != nil {
		t.Skip(err)
	}
	put(t, source, "data", "included")
	w, err := p.Prepare(t.Context(), "symlink-rules", &agentdv1.WorkspaceSpec{LocalPath: source, AllowShadowGit: true})
	if err != nil {
		t.Fatal(err)
	}
	if got := fixtureGit(t, w.Path, "ls-tree", "--name-only", "HEAD"); got != "data" {
		t.Fatalf("unexpected tree paths: %q", got)
	}
}

func TestShadowSnapshotExistingSHA256Repository(t *testing.T) {
	p, source := fixture(t)
	ctx := t.Context()
	put(t, source, "data", "legacy shadow repository")
	repo := t.TempDir()
	fixtureGit(t, repo, "init", "--bare", "--object-format=sha256", "--initial-branch=agentd-base")
	root, err := os.OpenRoot(source)
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()
	tree, err := p.snapshotSource(ctx, repo, root, "")
	if err != nil || len(tree) != 64 {
		t.Fatalf("SHA-256 snapshot = %q, %v", tree, err)
	}
	commit, err := commitTree(ctx, repo, tree, "", "legacy shadow base")
	if err != nil {
		t.Fatal(err)
	}
	fixtureGit(t, repo, "update-ref", "refs/heads/agentd-base", commit)
	if got := fixtureGit(t, repo, "fsck", "--strict"); got != "" {
		t.Fatalf("git fsck --strict reported %q", got)
	}
}

func TestShadowSnapshotIgnoreAndApply(t *testing.T) {
	p, source := fixture(t)
	ctx := t.Context()
	put(t, source, ".gitignore", "\ufeff# Local files\r\n\r\n*.log\r\n!keep.log\r\n/generated/\r\n!generated/keep\r\n/anchor.txt\r\na/**/cache?.dat\r\n**/diagnostics/**\r\n\\#private\r\nname\\ \r\n")
	putShadowFile(t, source, "nested/.gitignore", "!show.log\nkeep.log\n/only-here.txt\n")
	putShadowFile(t, source, "generated/.gitignore", "!keep\n")
	tracked := []string{
		".gitignore", "a/cache12.dat", "build/source.go", "dist/source.go", "keep.log", "nested/.gitignore",
		"nested/anchor.txt", "nested/deep/only-here.txt", "nested/show.log", "source.go", "target/source.go",
	}
	ignored := []string{
		"#private", ".DS_Store", "a/cache1.dat", "a/deep/cache2.dat", "anchor.txt", "generated/keep", "name ",
		"nested/app.log", "nested/deep/diagnostics/trace", "nested/keep.log", "nested/only-here.txt",
	}
	// Windows cannot represent paths ending in a space.
	if runtime.GOOS == "windows" {
		ignored = slices.DeleteFunc(ignored, func(name string) bool { return name == "name " })
	}
	for _, name := range append(tracked[1:], ignored...) {
		if name != "nested/.gitignore" {
			putShadowFile(t, source, name, "original\n")
		}
	}
	for _, name := range []string{"node_modules/package.bin", "nested/.venv/interpreter.bin", "generated/build.bin"} {
		putShadowFile(t, source, name, "")
		if err := os.Truncate(filepath.Join(source, filepath.FromSlash(name)), 30<<20); err != nil {
			t.Fatal(err)
		}
	}
	w, err := p.Prepare(ctx, "ignored", &agentdv1.WorkspaceSpec{LocalPath: source, AllowShadowGit: true})
	if err != nil {
		t.Fatal(err)
	}
	tree := fixtureGit(t, w.Path, "ls-tree", "-r", "--name-only", "-z", "HEAD")
	if got := strings.Split(strings.TrimSuffix(tree, "\x00"), "\x00"); !reflect.DeepEqual(got, tracked) {
		t.Fatalf("tracked paths = %q, want %q", got, tracked)
	}
	for _, name := range ignored {
		put(t, source, name, "changed outside the worktree\n")
	}
	if err := os.Truncate(filepath.Join(source, "node_modules", "package.bin"), 32<<20); err != nil {
		t.Fatal(err)
	}
	putShadowFile(t, source, "node_modules/new.bin", "local only")
	putShadowFile(t, w.Path, "node_modules/generated.bin", "worktree only")
	put(t, w.Path, "source.go", "updated source\n")
	preview, err := p.CheckMerge(ctx, []string{w.Path}, "", false)
	if err != nil || !preview.GetClean() || !reflect.DeepEqual(preview.GetChangedFiles(), []string{"source.go"}) {
		t.Fatalf("preview = %v, %v", preview, err)
	}
	result, err := p.ApplyMerge(ctx, []string{w.Path}, preview.GetMergedTreeSha(), "")
	if err != nil || !result.GetApplied() || read(t, source, "source.go") != "updated source\n" {
		t.Fatalf("apply = %v, %v", result, err)
	}
	for _, name := range ignored {
		if got := read(t, source, name); got != "changed outside the worktree\n" {
			t.Fatalf("ignored file %q changed: %q", name, got)
		}
	}
	if info, err := os.Stat(filepath.Join(source, "node_modules", "package.bin")); err != nil || info.Size() != 32<<20 {
		t.Fatalf("large cache file changed: %v, %v", info, err)
	}
	if read(t, source, "node_modules/new.bin") != "local only" {
		t.Fatal("local cache file changed")
	}
	if _, err := os.Lstat(filepath.Join(source, "node_modules", "generated.bin")); !os.IsNotExist(err) {
		t.Fatalf("installed a worktree cache file: %v", err)
	}
}

func TestShadowApplyRejectsUntrackedIgnoredDestination(t *testing.T) {
	p, source := fixture(t)
	ctx := t.Context()
	put(t, source, ".gitignore", "*.log\n")
	put(t, source, "local.log", "local only")
	put(t, source, "data", "before")
	w, err := p.Prepare(ctx, "collision", &agentdv1.WorkspaceSpec{LocalPath: source, AllowShadowGit: true})
	if err != nil {
		t.Fatal(err)
	}
	put(t, w.Path, "local.log", "forced addition")
	put(t, w.Path, "data", "new content")
	fixtureGit(t, w.Path, "add", "-f", "local.log")
	fixtureGit(t, w.Path, "commit", "-m", "track log")
	_, err = p.CheckMerge(ctx, []string{w.Path}, "", true)
	if err == nil || !strings.Contains(err.Error(), "untracked entry") {
		t.Fatalf("overwrite of ignored local file was not rejected: %v", err)
	}
	if read(t, source, "local.log") != "local only" || read(t, source, "data") != "before" {
		t.Fatal("rejected apply modified the source")
	}
}

func TestShadowApplyKeepsTrackedFilesMatchingNewIgnoreRules(t *testing.T) {
	p, source := fixture(t)
	ctx := t.Context()
	putShadowFile(t, source, "subdir/tracked", "before")
	w, err := p.Prepare(ctx, "update-rules", &agentdv1.WorkspaceSpec{LocalPath: source, AllowShadowGit: true})
	if err != nil {
		t.Fatal(err)
	}
	put(t, w.Path, ".gitignore", "subdir/\n")
	put(t, w.Path, "subdir/tracked", "after")
	for range 2 {
		applied, err := p.CheckMerge(ctx, []string{w.Path}, "", true)
		if err != nil || !applied.GetApplied() || read(t, source, "subdir/tracked") != "after" {
			t.Fatalf("apply for tracked but ignored file = %v, %v", applied, err)
		}
		put(t, source, "subdir/untracked", "local only")
	}
}

func TestShadowSnapshotTotalLimit(t *testing.T) {
	p, source := fixture(t)
	const files = shadowTotalLimit/shadowFileLimit + 1
	for i := range files {
		name := fmt.Sprintf("file-%02d", i)
		put(t, source, name, "")
		if err := os.Truncate(filepath.Join(source, name), shadowFileLimit); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := p.Prepare(t.Context(), "oversized-total", &agentdv1.WorkspaceSpec{LocalPath: source, AllowShadowGit: true}); err == nil ||
		!strings.Contains(err.Error(), "shadow snapshot exceeds size limit") {
		t.Fatalf("snapshot total limit = %v", err)
	}
}

func TestShadowIgnoreMatchesGitDifferential(t *testing.T) {
	p, source := fixture(t)
	ctx := t.Context()

	rootIgnore := strings.Join([]string{
		"# Root ignore corpus",
		"*.log",
		"!keep.log",
		"item-[!0].txt",
		"caret-[^a-c].txt",
		"bracket-[]x].txt",
		"digit-[[:digit:]].txt",
		"range-[a-c].txt",
		"escaped-\\!bang.txt",
		"\\#hashed.txt",
		"/anchored.txt",
		"onlydir/",
		"a/**/mid?.dat",
		"**/trace/**",
		"deep/sub/*.tmp",
		"cache-???.txt",
	}, "\n") + "\n"
	nestedIgnore := strings.Join([]string{
		"!keep-nested.log",
		"item-[!9].txt",
		"/local-only.txt",
	}, "\n") + "\n"

	putShadowFile(t, source, ".gitignore", rootIgnore)
	putShadowFile(t, source, "nested/.gitignore", nestedIgnore)

	files := []string{
		"keep.log", "drop.log",
		"item-0.txt", "item-1.txt", "item-!.txt",
		"caret-a.txt", "caret-d.txt",
		"bracket-].txt", "bracket-x.txt", "bracket-y.txt",
		"digit-7.txt", "digit-a.txt",
		"range-b.txt", "range-z.txt",
		"escaped-!bang.txt", "#hashed.txt",
		"anchored.txt", "nested/anchored.txt",
		"onlydir", "sub/onlydir/file.txt",
		"a/mid1.dat", "a/x/y/mid2.dat", "a/mid12.dat",
		"trace/a.txt", "x/trace/b.txt",
		"deep/sub/one.tmp", "deep/sub/one.txt",
		"nested/keep-nested.log", "nested/drop.log",
		"nested/item-9.txt", "nested/item-0.txt",
		"nested/local-only.txt", "nested/sub/local-only.txt",
		"cache-中.txt", "cache-abc.txt", "cache-a.txt", "cache-中文.txt",
		"source.go",
	}
	for _, name := range files {
		putShadowFile(t, source, name, "body\n")
	}

	// Build a real Git repository copy with the same files and default shadow excludes
	// to establish Git's own matching result as the ground truth.
	gitRef := t.TempDir()
	fixtureGit(t, gitRef, "init", "--initial-branch=main")
	if err := writeShadowExcludes(ctx, filepath.Join(gitRef, ".git")); err != nil {
		t.Fatal(err)
	}
	putShadowFile(t, gitRef, ".gitignore", rootIgnore)
	putShadowFile(t, gitRef, "nested/.gitignore", nestedIgnore)
	for _, name := range files {
		putShadowFile(t, gitRef, name, "body\n")
	}
	gitOut := fixtureGit(t, gitRef, "ls-files", "--others", "--exclude-standard", "-z")
	var want []string
	for name := range strings.SplitSeq(strings.TrimSuffix(gitOut, "\x00"), "\x00") {
		if name != "" {
			want = append(want, name)
		}
	}
	slices.Sort(want)

	w, err := p.Prepare(ctx, "diff-ignore", &agentdv1.WorkspaceSpec{LocalPath: source, AllowShadowGit: true})
	if err != nil {
		t.Fatal(err)
	}
	shadowOut := fixtureGit(t, w.Path, "ls-tree", "-r", "--name-only", "-z", "HEAD")
	var got []string
	for name := range strings.SplitSeq(strings.TrimSuffix(shadowOut, "\x00"), "\x00") {
		if name != "" {
			got = append(got, name)
		}
	}
	slices.Sort(got)

	if !reflect.DeepEqual(got, want) {
		t.Fatalf("shadow ignore diverged from git:\ngot  %q\nwant %q", got, want)
	}
}

func putShadowFile(t *testing.T, root, name, body string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Join(root, filepath.Dir(filepath.FromSlash(name))), 0700); err != nil {
		t.Fatal(err)
	}
	put(t, root, filepath.FromSlash(name), body)
}
