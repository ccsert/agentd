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

var _ spi.WorkspaceWriteKeyer = (*Provider)(nil)

// Provider is the default WorkspaceProvider for managed/shared runs: it caches
// bare Git repositories per profile and creates short-hashed linked worktrees
// per logical session so concurrent sessions never collide.
type Provider struct {
	repoCacheDir string
	worktreesDir string
	allowedRoots []string
	scratchDir   string
	repoMu       sync.Mutex
	repoLocks    map[string]repoLock
	credResolver spi.RepoCredentialResolver
	caBundlePath string
}

func New(repoCacheDir, worktreesDir string) *Provider {
	return &Provider{
		repoCacheDir: repoCacheDir,
		worktreesDir: worktreesDir,
		repoLocks:    make(map[string]repoLock),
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

func (p *Provider) WriteConflictKey(_ context.Context, spec *agentdv1.WorkspaceSpec) (string, error) {
	path := spec.GetWorktreePath()
	resolve := canonicalDestination
	if spec.GetReuseExistingWorktree() {
		if path == "" {
			path = spec.GetLocalPath()
		}
		if path == "" {
			return "", errors.New("reuse_existing_worktree requires an existing local worktree_path or local_path")
		}
		resolve = canonicalDir
	}
	if path == "" {
		return "", nil
	}
	dir, err := resolve(path)
	if err != nil {
		return "", err
	}
	return "dir:" + dir, nil
}

func (p *Provider) Prepare(ctx context.Context, sessionID string, spec *agentdv1.WorkspaceSpec) (spi.PreparedWorkspace, error) {
	var source, requestedDir string
	var err error
	if spec.GetLocalPath() != "" {
		source, err = canonicalDir(spec.GetLocalPath())
		if err != nil {
			return spi.PreparedWorkspace{}, err
		}
		if err := p.checkSource(ctx, source); err != nil {
			return spi.PreparedWorkspace{}, err
		}
	}
	if spec.GetWorktreePath() != "" {
		requestedDir, err = canonicalDestination(spec.GetWorktreePath())
		if err != nil {
			return spi.PreparedWorkspace{}, err
		}
		if err := p.checkDestination(ctx, requestedDir, spec.GetReuseExistingWorktree()); err != nil {
			return spi.PreparedWorkspace{}, err
		}
	}
	remote := spec.GetRepoUrl()
	if remote != "" {
		if path, err := canonicalDir(remote); err == nil {
			remote = path
		}
	}
	auth, cleanup, err := p.prepareRepoAuth(ctx, spec.GetRepoCredentialsRef(), remote)
	if err != nil {
		return spi.PreparedWorkspace{}, err
	}
	defer cleanup()
	remote = auth.request.RemoteURL
	if spec.GetReuseExistingWorktree() {
		if spec.GetResumeManagedWorktree() {
			return p.resumeManaged(ctx, sessionID, source, requestedDir)
		}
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

	repoKey := shortHash(spec.GetRepoUrl())
	bareDir := filepath.Join(cache, repoKey+".git")
	wtKey := shortHash(sessionID)
	wtDir := requestedDir
	if wtDir == "" {
		wtDir, err = canonicalDestination(filepath.Join(worktrees, "wt-"+wtKey))
		if err != nil {
			return spi.PreparedWorkspace{}, err
		}
		if !inside(worktrees, wtDir) {
			return spi.PreparedWorkspace{}, errors.New("managed worktree path escapes the worktree root")
		}
	}
	dirLock := p.lockForRepo("worktree:" + wtDir)
	if err := dirLock.lockContext(ctx); err != nil {
		return spi.PreparedWorkspace{}, err
	}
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
			if err := lock.lockContext(ctx); err != nil {
				return spi.PreparedWorkspace{}, err
			}
			defer lock.Unlock()
			meta.Source = source
			meta.SourceBranch, err = workspaceBranch(ctx, source)
			if err != nil {
				return spi.PreparedWorkspace{}, err
			}
			_, priorErr := os.Lstat(wtDir)
			prepared, err := p.addWorktree(ctx, source, wtDir, baseRef, meta, spec.GetDeleteBranchOnCleanup())
			if err == nil && errors.Is(priorErr, os.ErrNotExist) {
				meta.BaseSHA = prepared.BaseSHA
				err = writeJSON(p.linkedBinding(prepared.Path), meta)
			}
			return prepared, err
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
		if err := lock.lockContext(ctx); err != nil {
			return spi.PreparedWorkspace{}, err
		}
		defer lock.Unlock()
		sourceLock := p.lockForRepo("source:" + source)
		if err := sourceLock.lockContext(ctx); err != nil {
			return spi.PreparedWorkspace{}, err
		}
		defer sourceLock.Unlock()
		snapshot, err := p.prepareShadow(ctx, bareDir, source, spec.GetShadowBaseId())
		if err != nil {
			return spi.PreparedWorkspace{}, err
		}
		if err := touchRepoCache(bareDir); err != nil {
			return spi.PreparedWorkspace{}, err
		}
		meta.ShadowGit = true
		return p.addWorktree(ctx, bareDir, wtDir, snapshot.BaseSHA, meta, spec.GetDeleteBranchOnCleanup())
	}
	lock := p.lockForRepo(bareDir)
	if err := lock.lockContext(ctx); err != nil {
		return spi.PreparedWorkspace{}, err
	}
	defer lock.Unlock()

	if info, err := os.Lstat(bareDir); errors.Is(err, os.ErrNotExist) {
		staging, err := os.MkdirTemp(cache, ".clone-")
		if err != nil {
			return spi.PreparedWorkspace{}, err
		}
		defer os.RemoveAll(staging)
		if err := auth.run(ctx, staging, nil, "clone", "--bare", "--no-local", "--", remote, staging); err != nil {
			return spi.PreparedWorkspace{}, fmt.Errorf("clone bare repo: %w", err)
		}
		if err := os.Rename(staging, bareDir); err != nil {
			return spi.PreparedWorkspace{}, err
		}
	} else if err != nil {
		return spi.PreparedWorkspace{}, err
	} else if !info.IsDir() {
		return spi.PreparedWorkspace{}, errors.New("bare repo cache path is not a directory")
	}
	fetchErr := auth.run(ctx, bareDir, nil, "fetch", "--prune", "--", remote, trackingRefspec)
	touchErr := touchRepoCache(bareDir)
	if fetchErr != nil {
		return spi.PreparedWorkspace{}, fmt.Errorf("fetch bare repo: %w", fetchErr)
	}
	if touchErr != nil {
		return spi.PreparedWorkspace{}, touchErr
	}
	if baseRef == "HEAD" {
		var out strings.Builder
		if err := auth.run(ctx, bareDir, &out, "ls-remote", "--symref", "--", remote, "HEAD"); err != nil {
			return spi.PreparedWorkspace{}, err
		}
		target, _, _ := strings.Cut(out.String(), "\t")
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

	prepared, err := p.addWorktree(ctx, bareDir, wtDir, baseRef, meta, spec.GetDeleteBranchOnCleanup())
	if err == nil {
		prepared.RepositoryBinding = repoBinding(spec.GetRepoUrl())
	}
	return prepared, err
}

type repoLock chan struct{}

func (mu repoLock) Lock()   { mu <- struct{}{} }
func (mu repoLock) Unlock() { <-mu }

func (mu repoLock) lockContext(ctx context.Context) error {
	select {
	case mu <- struct{}{}:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (p *Provider) lockForRepo(key string) repoLock {
	p.repoMu.Lock()
	defer p.repoMu.Unlock()
	if mu, ok := p.repoLocks[key]; ok {
		return mu
	}
	mu := make(repoLock, 1)
	p.repoLocks[key] = mu
	return mu
}

func shortHash(v string) string {
	sum := sha256.Sum256([]byte(v))
	return hex.EncodeToString(sum[:8])
}
