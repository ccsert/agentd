package gitworktree

import (
	"bytes"
	"context"
	"errors"
	"path/filepath"

	"agentd.dev/agentd/internal/spi"
)

func (*Provider) SupportsGuardedCleanup() bool { return true }

// A normal reuse is deliberately unmanaged. Reclaiming a retained worktree
// requires its original session, registration and local repository binding.
func (p *Provider) resumeManaged(ctx context.Context, sessionID, source, dir string) (spi.PreparedWorkspace, error) {
	var empty spi.PreparedWorkspace
	mismatch := errors.New("cannot verify retained worktree")
	if sessionID == "" || source == "" || dir == "" || dir == source {
		return empty, mismatch
	}
	lock := p.lockForRepo("worktree:" + dir)
	if err := lock.lockContext(ctx); err != nil {
		return empty, err
	}
	defer lock.Unlock()
	repo, err := commonDir(ctx, dir)
	if err != nil {
		return empty, err
	}
	meta, ok, err := p.managedMetadata(ctx, dir, repo)
	if err != nil || !ok || !meta.ManagedWT || meta.SessionID != sessionID || meta.RestoredSnapshot {
		return empty, mismatch
	}
	if meta.ShadowGit {
		var shadow shadowMeta
		if readJSON(filepath.Join(repo, shadowMetadata), &shadow) != nil || shadow.Source != source || shadow.BaseSHA != meta.BaseSHA {
			return empty, mismatch
		}
		if _, err := p.shadowSource(repo, shadow); err != nil {
			return empty, err
		}
	} else {
		var binding worktreeMeta
		src, err := commonDir(ctx, source)
		if err != nil || src != repo || meta.Source != source || readJSON(p.linkedBinding(dir), &binding) != nil ||
			binding.Source != source || binding.BaseSHA != meta.BaseSHA || binding.SessionID != sessionID {
			return empty, mismatch
		}
	}
	wt, err := p.reuseWorktree(ctx, dir)
	if err != nil {
		return empty, err
	}
	wt.ManagedWT, wt.ShadowGit, wt.BaseSHA = true, meta.ShadowGit, meta.BaseSHA
	return wt, nil
}

func checkUnchanged(ctx context.Context, dir string, meta worktreeMeta, prepared spi.PreparedWorkspace) error {
	branch, head, err := checkout(ctx, dir)
	if err != nil {
		return err
	}
	if !meta.ManagedWT || meta.RestoredSnapshot || meta.BaseSHA == "" || head != meta.BaseSHA || head != prepared.BaseSHA || branch != meta.CreatedBranch {
		return errors.New("worktree branch or commit changed")
	}
	// Skip-worktree and assume-unchanged entries can hide modified files
	// from both git status and the non-forced worktree removal.
	index, err := gitOutput(ctx, dir, "ls-files", "-v", "-z")
	if err != nil {
		return err
	}
	for entry := range bytes.SplitSeq(index, []byte{0}) {
		if len(entry) > 0 && entry[0] != 'H' {
			return errors.New("worktree index contains hidden or unmerged entries")
		}
	}
	// A clean ordinary git status omits ignored files, which may be the
	// user's only copy. Never opt into Git's force or branch deletion here.
	status, err := gitOutput(ctx, dir, "status", "--porcelain=v1", "-z", "--ignored", "--untracked-files=normal", "--ignore-submodules=none")
	if err != nil {
		return err
	}
	if len(status) > 0 {
		return errors.New("worktree contains changes or ignored files")
	}
	return nil
}
