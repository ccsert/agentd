package gitworktree

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"agentd.dev/agentd/internal/spi"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
)

var (
	_ spi.WorkspaceRepoCacheLister = (*Provider)(nil)
	_ spi.WorkspaceRepoCachePruner = (*Provider)(nil)
)

func touchRepoCache(dir string) error {
	now := time.Now()
	return os.Chtimes(dir, now, now)
}

func (p *Provider) repoCachePaths() ([]string, error) {
	root, err := canonicalDir(p.repoCacheDir)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	entries, err := os.ReadDir(root)
	if err != nil {
		return nil, err
	}
	var paths []string
	for _, entry := range entries {
		if entry.IsDir() && strings.HasSuffix(entry.Name(), ".git") {
			paths = append(paths, filepath.Join(root, entry.Name()))
		}
	}
	return paths, nil
}

func (p *Provider) ListRepoCaches(ctx context.Context) ([]spi.ManagedArtifactRecord, error) {
	paths, err := p.repoCachePaths()
	if err != nil {
		return nil, err
	}
	var records []spi.ManagedArtifactRecord
	for _, dir := range paths {
		record, err := p.inspectRepoCache(ctx, dir)
		if errors.Is(err, os.ErrNotExist) {
			continue
		}
		if err != nil {
			return nil, fmt.Errorf("inspect repo cache %s: %w", dir, err)
		}
		if record.ExistsOnDisk {
			records = append(records, record)
		}
	}
	return records, ctx.Err()
}

func (p *Provider) inspectRepoCache(ctx context.Context, dir string) (spi.ManagedArtifactRecord, error) {
	lock := p.lockForRepo(dir)
	if err := lock.lockContext(ctx); err != nil {
		return spi.ManagedArtifactRecord{}, err
	}
	defer lock.Unlock()
	info, err := os.Lstat(dir)
	if err != nil || !info.IsDir() {
		return spi.ManagedArtifactRecord{}, err
	}
	size, err := managedDirSize(ctx, dir)
	if err != nil {
		return spi.ManagedArtifactRecord{}, err
	}
	return spi.ManagedArtifactRecord{
		ArtifactID: "repo-cache:" + filepath.Base(dir), Path: dir, Driver: p.Name(),
		Kind: pb.ManagedArtifactKind_MANAGED_ARTIFACT_KIND_REPO_CACHE, Status: pb.ManagedArtifactStatus_MANAGED_ARTIFACT_STATUS_RETAINED,
		Managed: true, ExistsOnDisk: true, SizeBytes: size, UpdatedAt: info.ModTime(), CreatedAt: info.ModTime(),
	}, nil
}

func (p *Provider) PruneRepoCaches(ctx context.Context, olderThan time.Duration, dryRun bool) (pruned, freedBytes int64, warnings []string, err error) {
	paths, err := p.repoCachePaths()
	if err != nil {
		return 0, 0, nil, err
	}
	cutoff := time.Now().Add(-olderThan)
	for _, dir := range paths {
		if ctx.Err() != nil {
			break
		}
		size, eligible, err := p.pruneRepoCache(ctx, dir, cutoff, olderThan > 0, dryRun)
		if err != nil && !errors.Is(err, os.ErrNotExist) && ctx.Err() == nil {
			warnings = append(warnings, dir+": "+err.Error())
		}
		if eligible {
			pruned++
			freedBytes += size
		}
	}
	return pruned, freedBytes, warnings, ctx.Err()
}

func (p *Provider) pruneRepoCache(ctx context.Context, dir string, cutoff time.Time, checkAge, dryRun bool) (int64, bool, error) {
	lock := p.lockForRepo(dir)
	if err := lock.lockContext(ctx); err != nil {
		return 0, false, err
	}
	defer lock.Unlock()
	info, err := os.Lstat(dir)
	if err != nil || !info.IsDir() {
		return 0, false, err
	}
	if checkAge {
		recent, err := repoCacheIsRecent(dir, info.ModTime(), cutoff)
		if err != nil || recent {
			return 0, false, err
		}
	}
	bare, err := gitText(ctx, dir, "--git-dir=.", "rev-parse", "--is-bare-repository")
	if err != nil || bare != "true" {
		return 0, false, err
	}
	// Check linked worktrees before running Git's prune. In a dry run, ignore
	// stale registrations Git would prune while leaving their files untouched.
	eligible, err := unlinkedRepoCache(ctx, dir, true)
	if err != nil || !eligible {
		return 0, false, err
	}
	size, err := managedDirSize(ctx, dir)
	if err != nil || dryRun {
		return size, err == nil, err
	}
	if err := runGit(ctx, dir, "--git-dir=.", "worktree", "prune", "--expire=now"); err != nil {
		return 0, false, err
	}
	eligible, err = unlinkedRepoCache(ctx, dir, false)
	if err != nil || !eligible {
		return 0, false, err
	}
	if err := ctx.Err(); err != nil {
		return 0, false, err
	}
	err = os.RemoveAll(dir)
	return size, err == nil, err
}

func repoCacheIsRecent(dir string, dirMtime, cutoff time.Time) (bool, error) {
	if dirMtime.After(cutoff) {
		return true, nil
	}
	for _, name := range []string{"FETCH_HEAD", "HEAD"} {
		info, err := os.Lstat(filepath.Join(dir, name))
		if errors.Is(err, os.ErrNotExist) {
			continue
		}
		if err != nil {
			return false, err
		}
		if info.ModTime().After(cutoff) {
			return true, nil
		}
	}
	return false, nil
}

func unlinkedRepoCache(ctx context.Context, dir string, allowPrunable bool) (bool, error) {
	list, err := gitText(ctx, dir, "--git-dir=.", "worktree", "list", "--porcelain", "-z")
	if err != nil {
		return false, err
	}
	bareCount := 0
	for block := range strings.SplitSeq(strings.TrimSuffix(list, "\x00\x00"), "\x00\x00") {
		path, info, _ := strings.Cut(block, "\x00")
		if !strings.HasPrefix(path, "worktree ") {
			return false, nil
		}
		if info == "bare" {
			bareCount++
			continue
		}
		if !allowPrunable || !strings.Contains("\x00"+info, "\x00prunable ") {
			return false, nil
		}
	}
	return bareCount == 1, nil
}
