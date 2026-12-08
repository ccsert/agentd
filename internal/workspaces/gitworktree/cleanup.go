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
)

var _ spi.WorkspaceRunCleaner = (*Provider)(nil)

func (p *Provider) CleanupRunWorkspace(ctx context.Context, sessionID string, prepared spi.PreparedWorkspace, opts spi.WorkspaceCleanupOptions) (spi.WorkspaceCleanupResult, error) {
	unmanaged := spi.WorkspaceCleanupResult{Message: "worktree is not managed by agentd"}
	if !prepared.ManagedWT || prepared.Path == "" {
		return unmanaged, nil
	}
	dir, err := filepath.Abs(prepared.Path)
	if err != nil {
		return spi.WorkspaceCleanupResult{}, err
	}
	dirLock := p.lockForRepo("worktree:" + dir)
	dirLock.Lock()
	defer dirLock.Unlock()
	if _, err := os.Lstat(dir); errors.Is(err, os.ErrNotExist) {
		return spi.WorkspaceCleanupResult{Message: "worktree already absent"}, nil
	} else if err != nil {
		return spi.WorkspaceCleanupResult{}, err
	}
	if real, err := canonicalDir(dir); err != nil || real != dir {
		return unmanaged, nil
	}
	repo, err := commonDir(ctx, dir)
	if err != nil {
		if ctx.Err() != nil {
			return spi.WorkspaceCleanupResult{}, ctx.Err()
		}
		return unmanaged, nil
	}
	lock := p.lockForRepo(repo)
	lock.Lock()
	defer lock.Unlock()
	meta, managed, err := p.managedMetadata(ctx, dir, repo)
	if err != nil {
		return spi.WorkspaceCleanupResult{}, err
	}
	if !managed || (meta.ManagedWT && meta.SessionID != sessionID) {
		return unmanaged, nil
	}
	if !opts.Force {
		dirty, err := gitText(ctx, dir, "status", "--porcelain", "--untracked-files=normal")
		if err != nil {
			return spi.WorkspaceCleanupResult{}, err
		}
		if dirty != "" {
			return spi.WorkspaceCleanupResult{}, errors.New("worktree has uncommitted changes; set force=true to remove it")
		}
	}
	if err := removeWorktree(ctx, repo, dir, opts.Force); err != nil {
		return spi.WorkspaceCleanupResult{}, err
	}
	result := spi.WorkspaceCleanupResult{Cleaned: true}
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
	defer cancel()
	pruneErr := runGit(ctx, repo, "worktree", "prune", "--expire=now")
	branch := meta.CreatedBranch
	if !opts.DeleteBranch || meta.DetachedHead || branch == "" ||
		strings.EqualFold(branch, "main") || strings.EqualFold(branch, "master") {
		return result, pruneErr
	}
	// Git refuses to delete a branch still checked out in another worktree.
	err = runGit(ctx, repo, "branch", "-D", "--", branch)
	result.BranchDeleted = err == nil
	if err != nil {
		err = fmt.Errorf("delete agentd-created branch: %w", err)
	}
	return result, errors.Join(pruneErr, err)
}

func removeWorktree(ctx context.Context, repo, dir string, force bool) error {
	args := []string{"worktree", "remove"}
	if force {
		args = append(args, "--force")
	}
	return runGit(ctx, repo, append(args, "--", dir)...)
}
