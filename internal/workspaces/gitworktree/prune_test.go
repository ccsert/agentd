package gitworktree

import (
	"bytes"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"testing"
	"time"

	"agentd.dev/agentd/internal/spi"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
)

func TestPruneRestoredWorktreeOrphans(t *testing.T) {
	p, source := controlsRepo(t)
	workspace, err := p.Prepare(t.Context(), "snapshot-source", &pb.WorkspaceSpec{LocalPath: source})
	if err != nil {
		t.Fatal(err)
	}
	data, manifest := exportSnapshot(t, p, workspace.Path)
	orphan := filepath.Join(p.worktreesDir, "restore-crashed")
	active := filepath.Join(p.worktreesDir, "restore-active")
	for _, dest := range []string{orphan, active} {
		if _, err := p.RestoreSnapshot(t.Context(), dest, bytes.NewReader(data), manifest, spi.SnapshotRestoreOptions{}); err != nil {
			t.Fatal(err)
		}
	}
	unrelated := filepath.Join(p.worktreesDir, "restore-unrelated")
	if err := os.Mkdir(unrelated, 0o700); err != nil {
		t.Fatal(err)
	}
	fixtureGit(t, unrelated, "init", "-b", "main")
	put(t, unrelated, "keep", "unrelated")
	inUse := map[string]struct{}{workspace.Path: {}, active: {}}

	if n, _, warnings, err := p.PruneOrphans(t.Context(), inUse, time.Hour, false); err != nil || n != 0 || len(warnings) != 0 {
		t.Fatalf("recent restore pruned: %d, %v, %v", n, warnings, err)
	}
	past := time.Now().Add(-2 * time.Hour)
	if err := os.Chtimes(orphan, past, past); err != nil {
		t.Fatal(err)
	}
	for _, dry := range []bool{true, false} {
		n, size, warnings, err := p.PruneOrphans(t.Context(), inUse, time.Hour, dry)
		if err != nil || n != 1 || size == 0 || len(warnings) != 0 {
			t.Fatalf("prune (dry=%t): %d, %d bytes, %v, %v", dry, n, size, warnings, err)
		}
		if _, err := os.Stat(orphan); dry && err != nil || !dry && !os.IsNotExist(err) {
			t.Fatalf("restore directory (dry=%t): %v", dry, err)
		}
	}
	for _, dest := range []string{active, unrelated, workspace.Path} {
		if _, err := os.Stat(dest); err != nil {
			t.Fatalf("directory %s should remain: %v", dest, err)
		}
	}
}

func TestRepoCacheInventoryAndPrune(t *testing.T) {
	p, source := controlsRepo(t)
	spec := &pb.WorkspaceSpec{RepoUrl: source, CleanupPolicy: pb.WorktreeCleanupPolicy_WORKTREE_CLEANUP_POLICY_KEEP}
	worktree, err := p.Prepare(t.Context(), "retained", spec)
	if err != nil {
		t.Fatal(err)
	}
	repo, err := commonDir(t.Context(), worktree.Path)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(filepath.Join(filepath.Dir(repo), ".clone-incomplete"), 0o700); err != nil {
		t.Fatal(err)
	}
	put(t, filepath.Dir(repo), "file.git", "not a directory")

	ageRepoCache(t, repo)
	if again, err := p.Prepare(t.Context(), "retained", spec); err != nil || again.Path != worktree.Path {
		t.Fatalf("refetch existing cache: %+v, %v", again, err)
	}
	recent, err := os.Stat(repo)
	if err != nil || time.Since(recent.ModTime()) >= time.Hour {
		t.Fatalf("fetch did not refresh cache mtime: %v, %v", recent, err)
	}
	ageRepoCache(t, repo)
	for _, dry := range []bool{true, false} {
		n, size, warnings, err := p.PruneRepoCaches(t.Context(), time.Hour, dry)
		if n != 0 || size != 0 || len(warnings) != 0 || err != nil {
			t.Fatalf("retained worktree did not protect its repo (dry=%t): %d, %d, %v, %v", dry, n, size, warnings, err)
		}
	}
	fixtureGit(t, worktree.Path, "status", "--porcelain")
	if err := os.RemoveAll(worktree.Path); err != nil {
		t.Fatal(err)
	}
	regsBefore := fixtureGit(t, repo, "worktree", "list", "--porcelain")
	size := cacheFixtureSize(t, repo)
	info, err := os.Stat(repo)
	if err != nil {
		t.Fatal(err)
	}
	records, err := p.ListRepoCaches(t.Context())
	if len(records) != 1 || err != nil {
		t.Fatalf("inventory = %+v, %v", records, err)
	}
	rec := records[0]
	if rec.ArtifactID == "" || rec.Kind != pb.ManagedArtifactKind_MANAGED_ARTIFACT_KIND_REPO_CACHE ||
		rec.Status != pb.ManagedArtifactStatus_MANAGED_ARTIFACT_STATUS_RETAINED || rec.Driver != p.Name() ||
		rec.Path != repo || rec.SizeBytes != size || !rec.UpdatedAt.Equal(info.ModTime()) || !rec.Managed || !rec.ExistsOnDisk {
		t.Fatalf("unexpected inventory record %+v", rec)
	}

	for _, dry := range []bool{true, false} {
		n, freed, warnings, err := p.PruneRepoCaches(t.Context(), time.Hour, dry)
		if n != 1 || freed != size || len(warnings) != 0 || err != nil {
			t.Fatalf("prune (dry=%t) = %d, %d (want %d bytes), %v, %v", dry, n, freed, size, warnings, err)
		}
		if dry {
			if got := fixtureGit(t, repo, "worktree", "list", "--porcelain"); got != regsBefore {
				t.Fatalf("dry run changed worktree registrations: %s", got)
			}
		} else if _, err := os.Stat(repo); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("repo still present after pruning: %v", err)
		}
	}
	if records, err := p.ListRepoCaches(t.Context()); len(records) != 0 || err != nil {
		t.Fatalf("pruned cache still inventoried: %v, %v", records, err)
	}
}

func TestPruneRepoCacheHonorsRepoFileMtime(t *testing.T) {
	p, source := controlsRepo(t)
	worktree, err := p.Prepare(t.Context(), "ttl", &pb.WorkspaceSpec{RepoUrl: source})
	if err != nil {
		t.Fatal(err)
	}
	repo, err := commonDir(t.Context(), worktree.Path)
	if err != nil {
		t.Fatal(err)
	}
	fixtureGit(t, repo, "worktree", "remove", worktree.Path)
	for _, name := range []string{"HEAD", "FETCH_HEAD"} {
		t.Run(name, func(t *testing.T) {
			ageRepoCache(t, repo)
			now := time.Now()
			if err := os.Chtimes(filepath.Join(repo, name), now, now); err != nil {
				t.Fatal(err)
			}
			n, size, warnings, err := p.PruneRepoCaches(t.Context(), time.Hour, false)
			if n != 0 || size != 0 || len(warnings) != 0 || err != nil {
				t.Fatalf("recent %s did not protect cache: %d, %d, %v, %v", name, n, size, warnings, err)
			}
		})
	}
}

func ageRepoCache(t *testing.T, repo string) {
	t.Helper()
	past := time.Now().Add(-2 * time.Hour)
	for _, path := range []string{repo, filepath.Join(repo, "HEAD"), filepath.Join(repo, "FETCH_HEAD")} {
		if err := os.Chtimes(path, past, past); err != nil {
			t.Fatal(err)
		}
	}
}

func cacheFixtureSize(t *testing.T, dir string) int64 {
	t.Helper()
	var total int64
	if err := filepath.Walk(dir, func(_ string, info fs.FileInfo, err error) error {
		if err == nil && info.Mode().IsRegular() {
			total += info.Size()
		}
		return err
	}); err != nil {
		t.Fatal(err)
	}
	return total
}
