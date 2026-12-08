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

	"agentd.dev/agentd/internal/spi"
	agentdv1 "agentd.dev/agentd/sdk/go/agentd/v1"
)

// Provider is the default WorkspaceProvider for managed/shared runs: it caches
// bare Git repositories per profile and creates short-hashed linked worktrees
// per logical session so concurrent sessions never collide.
type Provider struct {
	repoCacheDir string
	worktreesDir string
	allowedRoots []string
	scratchDir   string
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

// WithAllowedRoots configures the permitted roots for caller-supplied paths.
func (p *Provider) WithAllowedRoots(roots []string) *Provider {
	p.allowedRoots = append([]string(nil), roots...)
	return p
}

// WithScratchDir sets the Profile's private root for short-lived files.
func (p *Provider) WithScratchDir(dir string) *Provider {
	p.scratchDir = dir
	return p
}

func (p *Provider) stagingDir() (string, error) {
	if p.scratchDir == "" {
		return "", nil
	}
	dir, err := filepath.Abs(filepath.Join(p.scratchDir, "staging"))
	if err != nil {
		return "", err
	}
	if err := os.MkdirAll(dir, 0700); err != nil {
		return "", fmt.Errorf("create workspace staging root: %w", err)
	}
	return dir, nil
}

func (p *Provider) Prepare(ctx context.Context, sessionID string, spec *agentdv1.WorkspaceSpec) (spi.PreparedWorkspace, error) {
	var source, requestedDir string
	var err error
	if spec.GetLocalPath() != "" {
		source, err = canonicalDir(spec.GetLocalPath())
		if err != nil {
			return spi.PreparedWorkspace{}, err
		}
		if err := p.checkAllowed(source); err != nil {
			return spi.PreparedWorkspace{}, err
		}
	}
	if spec.GetWorktreePath() != "" {
		requestedDir, err = canonicalDestination(spec.GetWorktreePath())
		if err != nil {
			return spi.PreparedWorkspace{}, err
		}
		if err := p.checkAllowed(requestedDir); err != nil {
			return spi.PreparedWorkspace{}, err
		}
	}
	if spec.GetReuseExistingWorktree() {
		if requestedDir == "" {
			requestedDir = source
		}
		return p.reuseWorktree(ctx, requestedDir)
	}
	if spec.GetRepoUrl() == "" && source == "" {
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
	wtDir := requestedDir
	if wtDir == "" {
		wtDir = filepath.Join(worktrees, "wt-"+wtKey)
	}
	dirLock := p.lockForRepo("worktree:" + wtDir)
	dirLock.Lock()
	defer dirLock.Unlock()
	meta := worktreeMeta{
		ManagedWT: true, SessionID: sessionID, DetachedHead: spec.GetDetachHead(),
		CleanupPolicy: spec.GetCleanupPolicy(),
	}
	if !meta.DetachedHead {
		meta.CreatedBranch = strings.TrimSpace(spec.GetCheckoutBranch())
		if meta.CreatedBranch == "" {
			meta.CreatedBranch = "agentd/" + wtKey
		}
	}
	baseRef := strings.TrimSpace(spec.GetBaseRef())
	if baseRef == "" {
		baseRef = "HEAD"
	}

	if spec.GetRepoUrl() == "" {
		common, err := commonDir(ctx, source)
		if err == nil {
			lock := p.lockForRepo(common)
			lock.Lock()
			defer lock.Unlock()
			return p.addWorktree(ctx, source, wtDir, baseRef, meta, spec.GetDeleteBranchOnCleanup())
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
		lock := p.lockForRepo(bareDir)
		lock.Lock()
		defer lock.Unlock()
		sourceLock := p.lockForRepo("source:" + source)
		sourceLock.Lock()
		defer sourceLock.Unlock()
		snapshot, err := p.prepareShadow(ctx, bareDir, source, spec.GetShadowBaseId())
		if err != nil {
			return spi.PreparedWorkspace{}, err
		}
		meta.ShadowGit = true
		return p.addWorktree(ctx, bareDir, wtDir, snapshot.BaseSHA, meta, spec.GetDeleteBranchOnCleanup())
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

	return p.addWorktree(ctx, bareDir, wtDir, baseRef, meta, spec.GetDeleteBranchOnCleanup())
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
