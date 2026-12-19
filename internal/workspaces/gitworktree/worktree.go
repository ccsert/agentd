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

const worktreeMetadata = "agentd-meta.json"

type worktreeMeta struct {
	Source           string                   `json:"local_source,omitempty"`
	SourceBranch     string                   `json:"source_branch,omitempty"`
	BaseSHA          string                   `json:"base_sha"`
	ShadowGit        bool                     `json:"shadow_git"`
	ManagedWT        bool                     `json:"managed_wt"`
	SessionID        string                   `json:"session_id,omitempty"`
	CreatedBranch    string                   `json:"created_branch,omitempty"`
	RestoredSnapshot bool                     `json:"restored_snapshot,omitempty"`
	DetachedHead     bool                     `json:"detached_head"`
	CleanupPolicy    pb.WorktreeCleanupPolicy `json:"cleanup_policy,omitempty"`
}

func (p *Provider) checkAllowed(path string) error {
	if len(p.allowedRoots) == 0 {
		return nil
	}
	for _, root := range p.allowedRoots {
		if canonical, err := canonicalDir(root); err == nil && inside(canonical, path) {
			return nil
		}
	}
	return fmt.Errorf("workspace path %q is outside configured allowed_workspace_roots", path)
}

func canonicalDestination(path string) (string, error) {
	abs, err := filepath.Abs(path)
	if err != nil {
		return "", err
	}
	return resolveDestination(abs)
}

// Resolve the existing prefix, including symlinks, before appending missing
// components. Lstat distinguishes missing components from broken symlinks.
func resolveDestination(path string) (string, error) {
	if _, err := os.Lstat(path); !errors.Is(err, os.ErrNotExist) || filepath.Dir(path) == path {
		return canonicalDir(path)
	}
	parent, err := resolveDestination(filepath.Dir(path))
	if err != nil {
		return "", err
	}
	return filepath.Join(parent, filepath.Base(path)), nil
}

func (p *Provider) reuseWorktree(ctx context.Context, path string) (spi.PreparedWorkspace, error) {
	if path == "" {
		return spi.PreparedWorkspace{}, errors.New("reuse_existing_worktree requires an existing local worktree_path or local_path")
	}
	path, err := canonicalDir(path)
	if err != nil {
		return spi.PreparedWorkspace{}, err
	}
	inside, err := revParse(ctx, path, "--is-inside-work-tree")
	if err != nil || inside != "true" {
		return spi.PreparedWorkspace{}, fmt.Errorf("reuse workspace %q is not a Git working tree", path)
	}
	if _, err := commonDir(ctx, path); err != nil {
		return spi.PreparedWorkspace{}, err
	}
	branch, sha, err := checkout(ctx, path)
	if err != nil {
		return spi.PreparedWorkspace{}, err
	}
	return spi.PreparedWorkspace{Driver: p.Name(), Path: path, Branch: branch, HeadSHA: sha,
		BaseSHA: sha, WriteConflictKey: "dir:" + path, CleanupPolicy: pb.WorktreeCleanupPolicy_WORKTREE_CLEANUP_POLICY_KEEP}, nil
}

func (p *Provider) addWorktree(ctx context.Context, repo, dir, ref string, want worktreeMeta, deleteBranch bool) (spi.PreparedWorkspace, error) {
	if _, err := os.Lstat(dir); errors.Is(err, os.ErrNotExist) {
		if err := createWorktree(ctx, repo, dir, ref, want); err != nil {
			return spi.PreparedWorkspace{}, err
		}
	} else if err != nil {
		return spi.PreparedWorkspace{}, err
	}
	dir, err := canonicalDir(dir)
	if err != nil {
		return spi.PreparedWorkspace{}, err
	}
	expected, err := commonDir(ctx, repo)
	if err != nil {
		return spi.PreparedWorkspace{}, err
	}
	actual, err := commonDir(ctx, dir)
	if err != nil || actual != expected {
		return spi.PreparedWorkspace{}, fmt.Errorf("existing workspace %q belongs to a different Git repository", dir)
	}
	meta, managed, err := p.managedMetadata(ctx, dir, actual)
	if err != nil {
		return spi.PreparedWorkspace{}, err
	}
	branch, sha, err := checkout(ctx, dir)
	if err != nil {
		return spi.PreparedWorkspace{}, err
	}
	if !managed || branch != want.CreatedBranch || meta.ShadowGit != want.ShadowGit ||
		(meta.ManagedWT && (meta.SessionID != want.SessionID || meta.DetachedHead != want.DetachedHead || meta.CreatedBranch != want.CreatedBranch)) {
		return spi.PreparedWorkspace{}, errors.New("existing worktree ownership, branch or metadata does not match")
	}
	if meta.CleanupPolicy != want.CleanupPolicy {
		adminDir, err := gitDir(ctx, dir)
		if err != nil {
			return spi.PreparedWorkspace{}, err
		}
		meta.CleanupPolicy = want.CleanupPolicy
		if err := writeJSON(filepath.Join(adminDir, worktreeMetadata), meta); err != nil {
			return spi.PreparedWorkspace{}, err
		}
	}
	return spi.PreparedWorkspace{Driver: p.Name(), Path: dir, Branch: branch, HeadSHA: sha, BaseSHA: meta.BaseSHA,
		ShadowGit: meta.ShadowGit, ManagedWT: true, WriteConflictKey: "dir:" + dir, CleanupPolicy: want.CleanupPolicy, DeleteBranch: deleteBranch}, nil
}

func createWorktree(ctx context.Context, repo, dir, ref string, meta worktreeMeta) error {
	base, err := resolveCommit(ctx, repo, ref)
	if err != nil {
		return err
	}
	meta.BaseSHA = base
	args := []string{"worktree", "add", "--no-checkout"}
	if meta.DetachedHead {
		args = append(args, "--detach")
	} else {
		args = append(args, "-b", meta.CreatedBranch)
	}
	if err := runGit(ctx, repo, append(args, "--", dir, base)...); err != nil {
		return errors.Join(err, cleanupFailedWorktree(ctx, repo, dir))
	}
	if err := initializeWorktree(ctx, dir, meta); err != nil {
		cleanupErr := cleanupFailedWorktree(ctx, repo, dir)
		if cleanupErr == nil && meta.CreatedBranch != "" {
			cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
			defer cancel()
			cleanupErr = runGit(cleanupCtx, repo, "update-ref", "-d", "refs/heads/"+meta.CreatedBranch, base)
		}
		return errors.Join(err, cleanupErr)
	}
	return nil
}

func initializeWorktree(ctx context.Context, dir string, meta worktreeMeta) error {
	if err := runGit(ctx, dir, "read-tree", "--reset", "-u", meta.BaseSHA); err != nil {
		return err
	}
	admin, err := gitDir(ctx, dir)
	if err != nil {
		return err
	}
	return writeJSON(filepath.Join(admin, worktreeMetadata), meta)
}

func cleanupFailedWorktree(ctx context.Context, repo, dir string) error {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
	defer cancel()
	if actual, err := commonDir(ctx, dir); err == nil {
		if expected, err := commonDir(ctx, repo); err == nil && actual == expected {
			if err := runGit(ctx, repo, "worktree", "remove", "--force", "--", dir); err == nil {
				return nil
			}
		}
	}
	// A canceled registration can leave an empty directory before .git exists.
	if info, err := os.Lstat(dir); err == nil && info.IsDir() {
		if err := os.Remove(dir); err != nil {
			return err
		}
	} else if err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	return runGit(ctx, repo, "worktree", "prune", "--expire=now")
}

// managedMetadata verifies the workspace registration and ownership.
// Older agentd worktrees have metadata without the explicit ownership flag.
func (p *Provider) managedMetadata(ctx context.Context, dir, common string) (worktreeMeta, bool, error) {
	var meta worktreeMeta
	admin, err := gitDir(ctx, dir)
	if err != nil {
		return meta, false, err
	}
	admin, err = canonicalDir(admin)
	if err != nil {
		return meta, false, err
	}
	if admin == common && admin == filepath.Join(dir, ".git") {
		err := readJSON(filepath.Join(admin, worktreeMetadata), &meta)
		if errors.Is(err, os.ErrNotExist) {
			return meta, false, nil
		}
		return meta, err == nil && meta.BaseSHA != "" && meta.ManagedWT && meta.RestoredSnapshot, err
	}
	if filepath.Dir(admin) != filepath.Join(common, "worktrees") {
		return meta, false, nil
	}
	backlink, err := os.ReadFile(filepath.Join(admin, "gitdir"))
	if err != nil {
		return meta, false, err
	}
	registration := strings.TrimRight(string(backlink), "\r\n")
	if !filepath.IsAbs(registration) {
		registration = filepath.Join(admin, registration)
	}
	if filepath.Clean(registration) != filepath.Join(dir, ".git") {
		return meta, false, nil
	}
	err = readJSON(filepath.Join(admin, worktreeMetadata), &meta)
	if errors.Is(err, os.ErrNotExist) {
		return meta, false, nil
	}
	return meta, err == nil && meta.BaseSHA != "" && (meta.ManagedWT || p.legacyManagedPath(dir)), err
}

func (p *Provider) legacyManagedPath(dir string) bool {
	root, err := canonicalDir(p.worktreesDir)
	return err == nil && filepath.Dir(dir) == root && managedDirName(filepath.Base(dir))
}

func (p *Provider) checkSource(ctx context.Context, path string) error {
	configured := len(p.allowedRoots) > 0
	return spi.CheckWorkspaceSource(ctx, path, configured, configured && p.checkAllowed(path) == nil)
}

func (p *Provider) checkDestination(ctx context.Context, path string, reuse bool) error {
	if !spi.HasWorkspaceSourcePolicy(ctx) {
		return p.checkAllowed(path)
	}
	if root, err := canonicalDestination(p.worktreesDir); err == nil && inside(root, path) {
		return nil
	}
	if reuse {
		return p.checkSource(ctx, path)
	}
	if len(p.allowedRoots) > 0 {
		return p.checkAllowed(path)
	}
	return errors.New("explicit worktree destination requires a configured workspace root")
}
