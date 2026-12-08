package gitworktree

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"io"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"strings"
	"testing"

	"agentd.dev/agentd/internal/spi"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
)

func TestSnapshotRestoresGitHistoryAndWorkingTree(t *testing.T) {
	p, source := controlsRepo(t)
	p.WithScratchDir(t.TempDir())
	put(t, source, ".gitignore", "node_modules/\ntarget/\n")
	for _, name := range []string{"staged", "unstaged", "deleted"} {
		put(t, source, name, "original\n")
	}
	fixtureGit(t, source, "add", ".")
	fixtureGit(t, source, "commit", "-m", "fixtures")
	w, err := p.Prepare(t.Context(), "snapshot", &pb.WorkspaceSpec{LocalPath: source})
	if err != nil {
		t.Fatal(err)
	}
	put(t, w.Path, "committed", "new commit\n")
	fixtureGit(t, w.Path, "add", "committed")
	fixtureGit(t, w.Path, "commit", "-m", "new commit")
	head := fixtureGit(t, w.Path, "rev-parse", "HEAD")
	fixtureGit(t, w.Path, "tag", w.Branch)
	put(t, w.Path, "staged", "staged edit\n")
	fixtureGit(t, w.Path, "add", "staged")
	put(t, w.Path, "unstaged", "unstaged edit\n")
	put(t, w.Path, "untracked", "untracked file\n")
	if err := os.Remove(filepath.Join(w.Path, "deleted")); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"node_modules", "target"} {
		if err := os.Mkdir(filepath.Join(w.Path, name), 0700); err != nil {
			t.Fatal(err)
		}
		put(t, filepath.Join(w.Path, name), "ignored", "ignore me")
	}
	admin, err := gitDir(t.Context(), w.Path)
	if err != nil {
		t.Fatal(err)
	}
	beforeIndex := read(t, admin, "index")
	beforeRefs := fixtureGit(t, w.Path, "show-ref")
	beforeDiff, err := p.Diff(t.Context(), w.Path, true, 0)
	if err != nil {
		t.Fatal(err)
	}

	data, m := exportSnapshot(t, p, w.Path)
	again, _ := exportSnapshot(t, p, w.Path)
	if !bytes.Equal(data, again) {
		t.Fatal("repeat exports of the same state differ")
	}
	if m.HeadSHA != head || m.BaseSHA != w.BaseSHA || m.Branch != w.Branch || !m.HasUncommitted || m.ShadowGit {
		t.Fatalf("unexpected inventory manifest: %+v", m)
	}
	if read(t, admin, "index") != beforeIndex || fixtureGit(t, w.Path, "show-ref") != beforeRefs {
		t.Fatal("export changed the source index or refs")
	}
	dest := filepath.Join(t.TempDir(), "nested", "restored")
	// Use a separate provider and destination so restore cannot rely on the
	// source provider or repository cache.
	restore := New(filepath.Join(t.TempDir(), "cache"), t.TempDir())
	out, err := restore.RestoreSnapshot(t.Context(), dest, bytes.NewReader(data), m, spi.SnapshotRestoreOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if !out.ManagedWT || out.HeadSHA != head || out.Branch != w.Branch || out.BaseSHA != w.BaseSHA || out.ShadowGit {
		t.Fatalf("unexpected restored workspace: %+v", out)
	}
	if got := fixtureGit(t, out.Path, "rev-parse", "HEAD"); got != head {
		t.Fatalf("restored HEAD = %q, want %q", got, head)
	}
	if got := fixtureGit(t, out.Path, "log", "-1", "--format=%s"); got != "new commit" {
		t.Fatalf("restored commit log = %q", got)
	}
	for name, want := range map[string]string{
		"staged": "staged edit\n", "unstaged": "unstaged edit\n", "untracked": "untracked file\n", "committed": "new commit\n",
	} {
		if got := read(t, out.Path, name); got != want {
			t.Fatalf("restored %s = %q, want %q", name, got, want)
		}
	}
	for _, name := range []string{"deleted", "node_modules", "target"} {
		if _, err := os.Stat(filepath.Join(out.Path, name)); !os.IsNotExist(err) {
			t.Fatalf("unexpected restored path %s: %v", name, err)
		}
	}
	if got := strings.Fields(fixtureGit(t, out.Path, "status", "--porcelain")); !reflect.DeepEqual(got, []string{"D", "deleted", "M", "staged", "M", "unstaged", "??", "untracked"}) {
		t.Fatalf("restored status = %q", got)
	}
	if refs := fixtureGit(t, out.Path, "for-each-ref", snapshotRefs); refs != "" {
		t.Fatalf("restored repository contains temporary refs: %s", refs)
	}
	inspection, err := restore.Inspect(t.Context(), out.Path)
	if err != nil || !inspection.GetManagedWorktree() || inspection.GetBaseSha() != w.BaseSHA {
		t.Fatalf("Inspect = %v, %v", inspection, err)
	}
	diff, err := restore.Diff(t.Context(), out.Path, true, 0)
	if err != nil || !diff.GetDirty() || diff.GetPatch() != beforeDiff.GetPatch() {
		t.Fatalf("restored Diff = %v, %v", diff, err)
	}
	merge, err := restore.CheckMerge(t.Context(), []string{out.Path}, "", false)
	if err != nil || !merge.GetClean() || len(merge.GetChangedFiles()) != 5 {
		t.Fatalf("restored merge check = %v, %v", merge, err)
	}
	if _, err := restore.CleanupRunWorkspace(t.Context(), "restored-session", out, spi.WorkspaceCleanupOptions{}); err == nil {
		t.Fatal("cleanup accepted dirty workspace without force")
	}
	result, err := restore.CleanupRunWorkspace(t.Context(), "restored-session", out, spi.WorkspaceCleanupOptions{Force: true})
	if err != nil || !result.Cleaned {
		t.Fatalf("CleanupRunWorkspace = %+v, %v", result, err)
	}
	if _, err := os.Stat(out.Path); !os.IsNotExist(err) {
		t.Fatalf("restored dir survived cleanup: %v", err)
	}
	assertEmptySnapshotStaging(t, p)
}

func TestSnapshotRestoresShadowWorktree(t *testing.T) {
	p, source := fixture(t)
	put(t, source, "tracked", "shadow base\n")
	w, err := p.Prepare(t.Context(), "shadow", &pb.WorkspaceSpec{LocalPath: source, AllowShadowGit: true, DetachHead: true})
	if err != nil {
		t.Fatal(err)
	}
	put(t, w.Path, "tracked", "shadow changes\n")
	data, m := exportSnapshot(t, p, w.Path)
	if !m.ShadowGit || !m.HasUncommitted || m.Branch != "" {
		t.Fatalf("unexpected shadow manifest: %+v", m)
	}
	for _, tc := range []struct {
		name string
		opts spi.SnapshotRestoreOptions
		want string
	}{
		{name: "default", want: "agentd/restored"},
		{name: "custom", opts: spi.SnapshotRestoreOptions{Branch: "custom/shadow"}, want: "custom/shadow"},
		{name: "detached", opts: spi.SnapshotRestoreOptions{Branch: "unused", DetachHead: true}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dest := t.TempDir() // An existing empty directory may be restored.
			out, err := p.RestoreSnapshot(t.Context(), dest, bytes.NewReader(data), m, tc.opts)
			if err != nil {
				t.Fatal(err)
			}
			inspection, err := p.Inspect(t.Context(), out.Path)
			if err != nil || !inspection.GetShadowGit() || !inspection.GetManagedWorktree() ||
				inspection.GetCheckoutBranch() != tc.want || out.Branch != tc.want ||
				inspection.GetHeadSha() != m.HeadSHA || read(t, out.Path, "tracked") != "shadow changes\n" {
				t.Fatalf("shadow restore = %+v, %v, %v", out, inspection, err)
			}
			check, err := p.CheckMerge(t.Context(), []string{out.Path}, "", false)
			if err != nil || !check.GetClean() {
				t.Fatalf("check restored shadow merge = %v, %v", check, err)
			}
			if _, err := p.ApplyMerge(t.Context(), []string{out.Path}, check.GetMergedTreeSha(), ""); err == nil {
				t.Fatal("portable snapshot unexpectedly acquired a local writeback target")
			}
		})
	}
	if read(t, source, "tracked") != "shadow base\n" {
		t.Fatal("restore modified the Shadow Git source")
	}
}

func TestSnapshotRestoreRejectsUnsafeInput(t *testing.T) {
	p, source := controlsRepo(t)
	root := t.TempDir()
	p.WithAllowedRoots([]string{root}).WithScratchDir(t.TempDir())
	clean, m := exportSnapshot(t, p, source)
	if m.HasUncommitted {
		t.Fatal("clean snapshot contains WIP")
	}
	for name, hdr := range map[string]tar.Header{
		"path-traversal": {Name: "../escape", Typeflag: tar.TypeReg},
		"symlink":        {Name: snapshotBundleName, Typeflag: tar.TypeSymlink, Linkname: "../escape"},
		"oversized":      {Name: snapshotBundleName, Typeflag: tar.TypeReg, Size: snapshotBundleMax + 1},
	} {
		t.Run(name, func(t *testing.T) {
			var data bytes.Buffer
			gz := gzip.NewWriter(&data)
			tw := tar.NewWriter(gz)
			if err := tw.WriteHeader(&hdr); err != nil {
				t.Fatal(err)
			}
			_ = tw.Close()
			if err := gz.Close(); err != nil {
				t.Fatal(err)
			}
			dest := filepath.Join(root, name)
			if _, err := p.RestoreSnapshot(t.Context(), dest, &data, m, spi.SnapshotRestoreOptions{}); err == nil {
				t.Fatal("unsafe archive accepted")
			}
			if _, err := os.Lstat(dest); !os.IsNotExist(err) {
				t.Fatalf("invalid archive left a destination: %v", err)
			}
		})
	}
	outside := t.TempDir()
	link := filepath.Join(root, "outside")
	if err := os.Symlink(outside, link); err == nil {
		_, err := p.RestoreSnapshot(t.Context(), filepath.Join(link, "child"), bytes.NewReader(clean), m, spi.SnapshotRestoreOptions{})
		if err == nil || !strings.Contains(err.Error(), "outside configured") {
			t.Fatalf("symlink escape error = %v", err)
		}
	}
	_, err := p.RestoreSnapshot(t.Context(), filepath.Join(outside, "outside"), bytes.NewReader(clean), m, spi.SnapshotRestoreOptions{})
	if err == nil || !strings.Contains(err.Error(), "outside configured") {
		t.Fatalf("allowed roots error = %v", err)
	}
	put(t, root, "existing", "keep")
	if _, err := p.RestoreSnapshot(t.Context(), root, bytes.NewReader(clean), m, spi.SnapshotRestoreOptions{}); err == nil ||
		!strings.Contains(err.Error(), "not empty") || read(t, root, "existing") != "keep" {
		t.Fatalf("occupied destination error = %v", err)
	}
	dest := filepath.Join(root, "bad-branch")
	if _, err := p.RestoreSnapshot(t.Context(), dest, bytes.NewReader(clean), m, spi.SnapshotRestoreOptions{Branch: "../bad"}); err == nil {
		t.Fatal("invalid branch accepted")
	}
	if _, err := os.Stat(dest); !os.IsNotExist(err) {
		t.Fatalf("mid-restore failure left a destination: %v", err)
	}
	partials, err := filepath.Glob(filepath.Join(root, ".agentd-restore-*"))
	if err != nil || len(partials) != 0 {
		t.Fatalf("mid-restore failure left staging directories: %v, %v", partials, err)
	}
	assertEmptySnapshotStaging(t, p)
}

func TestDiffUsesConfiguredStaging(t *testing.T) {
	p, source := controlsRepo(t)
	scratch := t.TempDir()
	p.WithScratchDir(scratch)
	put(t, source, "data", "changed\n")
	put(t, scratch, "staging", "blocked")
	if _, err := p.Diff(t.Context(), source, true, 0); err == nil || !strings.Contains(err.Error(), "staging root") {
		t.Fatalf("Diff did not use configured staging: %v", err)
	}
	if err := os.Remove(filepath.Join(scratch, "staging")); err != nil {
		t.Fatal(err)
	}
	if diff, err := p.Diff(t.Context(), source, true, 0); err != nil || !diff.GetDirty() {
		t.Fatalf("Diff = %v, %v", diff, err)
	}
	assertEmptySnapshotStaging(t, p)
}

func TestExportSnapshotRequiresCommit(t *testing.T) {
	p, source := fixture(t)
	fixtureGit(t, source, "init")
	if _, err := p.ExportSnapshot(t.Context(), source, io.Discard); err == nil || !strings.Contains(err.Error(), "requires a Git HEAD commit") {
		t.Fatalf("empty repository error = %v", err)
	}
}

func exportSnapshot(t *testing.T, p *Provider, dir string) ([]byte, spi.SnapshotManifest) {
	t.Helper()
	var data bytes.Buffer
	m, err := p.ExportSnapshot(t.Context(), dir, &data)
	if err != nil {
		t.Fatal(err)
	}
	return data.Bytes(), m
}

func assertEmptySnapshotStaging(t *testing.T, p *Provider) {
	t.Helper()
	root := filepath.Join(p.scratchDir, "staging")
	info, err := os.Stat(root)
	if err != nil || runtime.GOOS != "windows" && info.Mode().Perm() != 0700 {
		t.Fatalf("snapshot staging root permissions: %v, %v", info, err)
	}
	entries, err := os.ReadDir(root)
	if err != nil || len(entries) != 0 {
		t.Fatalf("staging directory was not cleaned: %v, %v", entries, err)
	}
}

func TestSnapshotRetainsBaseAfterBranchRewritten(t *testing.T) {
	p, source := controlsRepo(t)
	w, err := p.Prepare(t.Context(), "rewritten", &pb.WorkspaceSpec{LocalPath: source})
	if err != nil {
		t.Fatal(err)
	}
	fixtureGit(t, w.Path, "checkout", "--orphan", "rewritten")
	put(t, w.Path, "data", "new root\n")
	fixtureGit(t, w.Path, "add", "data")
	fixtureGit(t, w.Path, "commit", "-m", "rewritten history")
	data, m := exportSnapshot(t, p, w.Path)
	if m.BaseSHA != w.BaseSHA || m.HeadSHA == w.BaseSHA || m.HasUncommitted {
		t.Fatalf("rewritten snapshot = %+v", m)
	}
	out, err := p.RestoreSnapshot(t.Context(), t.TempDir(), bytes.NewReader(data), m, spi.SnapshotRestoreOptions{})
	if err != nil {
		t.Fatal(err)
	}
	fixtureGit(t, out.Path, "gc", "--prune=now")
	if fixtureGit(t, out.Path, "rev-parse", m.BaseSHA+"^{commit}") != w.BaseSHA {
		t.Fatal("restored bundle lost the recorded base")
	}
}
