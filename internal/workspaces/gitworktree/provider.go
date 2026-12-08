package gitworktree

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"agentd.dev/agentd/internal/spi"
	agentdv1 "agentd.dev/agentd/sdk/go/agentd/v1"
)

// Provider is the default WorkspaceProvider for managed/shared runs: it caches
// bare Git repositories per profile and creates short-hashed linked worktrees
// per logical session so concurrent sessions never collide.
type Provider struct {
	repoCacheDir string
	worktreesDir string
	repoMu       sync.Mutex
	repoLocks    map[string]*sync.Mutex
}

func New(repoCacheDir, worktreesDir string) *Provider {
	return &Provider{
		repoCacheDir: repoCacheDir,
		worktreesDir: worktreesDir,
		repoLocks:    make(map[string]*sync.Mutex),
	}
}

func (p *Provider) Name() string { return "git_worktree" }
func (p *Provider) Mode() agentdv1.WorkspaceMode {
	return agentdv1.WorkspaceMode_WORKSPACE_MODE_GIT_WORKTREE
}

func (p *Provider) Prepare(ctx context.Context, sessionID string, spec *agentdv1.WorkspaceSpec) (spi.PreparedWorkspace, error) {
	if spec == nil || (spec.GetRepoUrl() == "" && spec.GetLocalPath() == "") {
		return spi.PreparedWorkspace{}, errors.New("workspace.repo_url or workspace.local_path is required for git_worktree")
	}
	cache, err := filepath.Abs(p.repoCacheDir)
	if err != nil {
		return spi.PreparedWorkspace{}, err
	}
	worktrees, err := filepath.Abs(p.worktreesDir)
	if err != nil {
		return spi.PreparedWorkspace{}, err
	}
	if err := os.MkdirAll(p.repoCacheDir, 0o755); err != nil {
		return spi.PreparedWorkspace{}, fmt.Errorf("create repo cache dir: %w", err)
	}
	if err := os.MkdirAll(p.worktreesDir, 0o755); err != nil {
		return spi.PreparedWorkspace{}, fmt.Errorf("create worktrees dir: %w", err)
	}

	cache, err = canonicalDir(cache)
	if err != nil {
		return spi.PreparedWorkspace{}, err
	}
	worktrees, err = canonicalDir(worktrees)
	if err != nil {
		return spi.PreparedWorkspace{}, err
	}

	remote := spec.GetRepoUrl()
	if remote != "" {
		if path, err := canonicalDir(remote); err == nil {
			remote = path
		}
	}
	repoKey := shortHash(spec.GetRepoUrl())
	bareDir := filepath.Join(cache, repoKey+".git")
	wtKey := shortHash(sessionID)
	wtDir := filepath.Join(worktrees, "wt-"+wtKey)
	dirLock := p.lockForRepo(wtDir)
	dirLock.Lock()
	defer dirLock.Unlock()
	branch := strings.TrimSpace(spec.GetCheckoutBranch())
	if branch == "" {
		branch = "agentd/" + wtKey
	}
	baseRef := strings.TrimSpace(spec.GetBaseRef())
	if baseRef == "" {
		baseRef = "HEAD"
	}

	shadow := false
	if spec.GetRepoUrl() == "" {
		source, err := canonicalDir(spec.GetLocalPath())
		if err != nil {
			return spi.PreparedWorkspace{}, err
		}
		common, err := commonDir(ctx, source)
		if err == nil {
			lock := p.lockForRepo(common)
			lock.Lock()
			defer lock.Unlock()
			return p.addWorktree(ctx, source, wtDir, branch, baseRef, false)
		}
		if ctx.Err() != nil {
			return spi.PreparedWorkspace{}, ctx.Err()
		}
		if err := verifyNonGit(source); err != nil {
			return spi.PreparedWorkspace{}, err
		}
		if !spec.GetAllowShadowGit() {
			return spi.PreparedWorkspace{}, errors.New("local_path is not a Git repository and requires allow_shadow_git=true")
		}
		bareDir = filepath.Join(cache, "shadow-"+shortHash(source+"|"+spec.GetShadowBaseId())+".git")
		if inside(source, wtDir) {
			return spi.PreparedWorkspace{}, errors.New("shadow worktree must be outside local_path")
		}
		shadow = true
		lock := p.lockForRepo(bareDir)
		lock.Lock()
		defer lock.Unlock()
		sourceLock := p.lockForRepo("source:" + source)
		sourceLock.Lock()
		defer sourceLock.Unlock()
		meta, err := prepareShadow(ctx, bareDir, source, spec.GetShadowBaseId())
		if err != nil {
			return spi.PreparedWorkspace{}, err
		}
		return p.addWorktree(ctx, bareDir, wtDir, branch, meta.BaseSHA, shadow)
	}
	lock := p.lockForRepo(bareDir)
	lock.Lock()
	defer lock.Unlock()

	if _, err := os.Stat(bareDir); errors.Is(err, os.ErrNotExist) {
		staging, err := os.MkdirTemp(cache, ".clone-")
		if err != nil {
			return spi.PreparedWorkspace{}, err
		}
		defer os.RemoveAll(staging)
		if err := runGit(ctx, staging, "clone", "--bare", "--no-local", "--", remote, staging); err != nil {
			return spi.PreparedWorkspace{}, fmt.Errorf("clone bare repo: %w", err)
		}
		if err := os.Rename(staging, bareDir); err != nil {
			return spi.PreparedWorkspace{}, err
		}
	} else if err != nil {
		return spi.PreparedWorkspace{}, err
	}
	if err := runGit(ctx, bareDir, "fetch", "--prune", "--", remote, "+refs/heads/*:refs/remotes/origin/*"); err != nil {
		return spi.PreparedWorkspace{}, fmt.Errorf("fetch bare repo: %w", err)
	}
	if baseRef == "HEAD" {
		out, err := gitText(ctx, bareDir, "ls-remote", "--symref", "--", remote, "HEAD")
		if err != nil {
			return spi.PreparedWorkspace{}, err
		}
		target, _, _ := strings.Cut(out, "\t")
		if branch, ok := strings.CutPrefix(target, "ref: refs/heads/"); ok {
			baseRef = "refs/remotes/origin/" + branch
		} else {
			return spi.PreparedWorkspace{}, errors.New("remote HEAD does not identify a branch")
		}
	} else if short, ok := strings.CutPrefix(baseRef, "refs/heads/"); ok {
		baseRef = "refs/remotes/origin/" + short
	} else if !strings.HasPrefix(baseRef, "refs/") {
		candidate := "refs/remotes/origin/" + strings.TrimPrefix(baseRef, "origin/")
		if _, err := resolveCommit(ctx, bareDir, candidate); err == nil {
			baseRef = candidate
		} else if _, err := resolveCommit(ctx, bareDir, "refs/heads/"+baseRef); err == nil {
			return spi.PreparedWorkspace{}, fmt.Errorf("remote tracking branch %q no longer exists", baseRef)
		}
	}

	return p.addWorktree(ctx, bareDir, wtDir, branch, baseRef, shadow)
}

func (p *Provider) addWorktree(ctx context.Context, repo, dir, branch, ref string, shadow bool) (spi.PreparedWorkspace, error) {
	if _, err := os.Lstat(dir); errors.Is(err, os.ErrNotExist) {
		base, err := resolveCommit(ctx, repo, ref)
		if err != nil {
			return spi.PreparedWorkspace{}, err
		}
		if err := runGit(ctx, repo, "worktree", "add", "--no-checkout", "-b", branch, dir, base); err != nil {
			return spi.PreparedWorkspace{}, errors.Join(err, cleanupFailedWorktree(ctx, repo, dir))
		}
		err = runGit(ctx, dir, "read-tree", "--reset", "-u", base)
		var admin string
		if err == nil {
			admin, err = gitDir(ctx, dir)
		}
		if err == nil {
			err = writeJSON(filepath.Join(admin, "agentd-meta.json"), worktreeMeta{BaseSHA: base, ShadowGit: shadow})
		}
		if err != nil {
			cleanupErr := cleanupFailedWorktree(ctx, repo, dir)
			if cleanupErr == nil {
				cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
				defer cancel()
				cleanupErr = runGit(cleanupCtx, repo, "update-ref", "-d", "refs/heads/"+branch, base)
			}
			return spi.PreparedWorkspace{}, errors.Join(err, cleanupErr)
		}
	} else if err != nil {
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
	admin, err := gitDir(ctx, dir)
	if err != nil {
		return spi.PreparedWorkspace{}, err
	}
	var meta worktreeMeta
	if err := readJSON(filepath.Join(admin, "agentd-meta.json"), &meta); err != nil {
		return spi.PreparedWorkspace{}, err
	}
	summary, err := p.Inspect(ctx, dir)
	if err != nil {
		return spi.PreparedWorkspace{}, err
	}
	if summary.CheckoutBranch != branch || meta.ShadowGit != shadow || meta.BaseSHA == "" {
		return spi.PreparedWorkspace{}, errors.New("existing worktree branch or metadata does not match")
	}
	return spi.PreparedWorkspace{Driver: p.Name(), Path: dir, Branch: summary.CheckoutBranch,
		HeadSHA: summary.HeadSha, BaseSHA: summary.BaseSha, ShadowGit: summary.ShadowGit, ManagedWT: true}, nil
}

func (p *Provider) lockForRepo(key string) *sync.Mutex {
	p.repoMu.Lock()
	defer p.repoMu.Unlock()
	if mu, ok := p.repoLocks[key]; ok {
		return mu
	}
	mu := &sync.Mutex{}
	p.repoLocks[key] = mu
	return mu
}

func shortHash(v string) string {
	sum := sha256.Sum256([]byte(v))
	return hex.EncodeToString(sum[:8])
}

func cleanupFailedWorktree(ctx context.Context, repo, dir string) error {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
	defer cancel()
	if actual, err := commonDir(ctx, dir); err == nil {
		if expected, err := commonDir(ctx, repo); err == nil && actual == expected {
			if err := runGit(ctx, repo, "worktree", "remove", "--force", dir); err == nil {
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
