package gitworktree

import (
	"context"
	"encoding/hex"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"time"

	"agentd.dev/agentd/internal/spi"
)

var _ spi.WorkspacePruner = (*Provider)(nil)

func (p *Provider) PruneOrphans(ctx context.Context, activeWorkdirs map[string]struct{}, olderThan time.Duration, dryRun bool) (pruned, freedBytes int64, warnings []string, err error) {
	root, err := canonicalDir(p.worktreesDir)
	if errors.Is(err, os.ErrNotExist) {
		return 0, 0, nil, nil
	}
	if err != nil {
		return 0, 0, nil, err
	}
	active := make(map[string]struct{}, len(activeWorkdirs))
	for path := range activeWorkdirs {
		if canonical, err := canonicalDir(path); err == nil {
			active[canonical] = struct{}{}
		}
	}
	entries, err := os.ReadDir(root)
	if err != nil {
		return 0, 0, nil, err
	}
	cutoff := time.Now().Add(-olderThan)
	for _, entry := range entries {
		if err := ctx.Err(); err != nil {
			return pruned, freedBytes, warnings, err
		}
		if !entry.IsDir() || !(managedDirName(entry.Name()) || restoredDirName(entry.Name())) {
			continue
		}
		dir := filepath.Join(root, entry.Name())
		if _, ok := active[dir]; ok {
			continue
		}
		bytes, eligible, err := p.pruneWorktree(ctx, dir, cutoff, olderThan > 0, dryRun)
		if err != nil {
			warnings = append(warnings, dir+": "+err.Error())
		}
		if eligible {
			pruned++
			freedBytes += bytes
		}
	}
	return pruned, freedBytes, warnings, ctx.Err()
}

func (p *Provider) pruneWorktree(ctx context.Context, dir string, cutoff time.Time, checkAge, dryRun bool) (int64, bool, error) {
	lock := p.lockForRepo("worktree:" + dir)
	lock.Lock()
	defer lock.Unlock()
	info, err := os.Lstat(dir)
	if errors.Is(err, os.ErrNotExist) {
		return 0, false, nil
	}
	if err != nil {
		return 0, false, err
	}
	if !info.IsDir() || checkAge && info.ModTime().After(cutoff) {
		return 0, false, nil
	}
	repo, err := commonDir(ctx, dir)
	if err != nil {
		return 0, false, nil
	}
	repoLock := p.lockForRepo(repo)
	repoLock.Lock()
	defer repoLock.Unlock()
	meta, managed, err := p.managedMetadata(ctx, dir, repo)
	if err != nil || !managed || restoredDirName(filepath.Base(dir)) && !meta.RestoredSnapshot {
		return 0, false, err
	}
	total, err := managedDirSize(ctx, dir)
	if err != nil || dryRun {
		return total, err == nil, err
	}
	if meta.RestoredSnapshot {
		err := removeRestoredSnapshot(ctx, dir)
		return total, err == nil, err
	}
	if err := removeWorktree(ctx, repo, dir, true); err != nil {
		return 0, false, err
	}
	return total, true, runGit(ctx, repo, "worktree", "prune", "--expire=now")
}

func managedDirSize(ctx context.Context, dir string) (int64, error) {
	var total int64
	err := filepath.WalkDir(dir, func(_ string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		if entry.Type().IsRegular() {
			info, err := entry.Info()
			if err != nil {
				return err
			}
			total += info.Size()
		}
		return nil
	})
	return total, err
}

func managedDirName(name string) bool {
	suffix, ok := strings.CutPrefix(name, "wt-")
	if !ok || len(suffix) != 16 {
		return false
	}
	_, err := hex.DecodeString(suffix)
	return err == nil
}

func restoredDirName(name string) bool {
	suffix, ok := strings.CutPrefix(name, "restore-")
	return ok && suffix != ""
}
