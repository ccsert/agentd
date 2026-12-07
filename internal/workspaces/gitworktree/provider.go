package gitworktree

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"os/exec"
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

func (p *Provider) Name() string                 { return "git_worktree" }
func (p *Provider) Mode() agentdv1.WorkspaceMode { return agentdv1.WorkspaceMode_WORKSPACE_MODE_GIT_WORKTREE }

func (p *Provider) Prepare(ctx context.Context, sessionID string, spec *agentdv1.WorkspaceSpec) (spi.PreparedWorkspace, error) {
	if spec == nil || strings.TrimSpace(spec.GetRepoUrl()) == "" {
		return spi.PreparedWorkspace{}, errors.New("workspace.repo_url is required for git_worktree")
	}
	if err := os.MkdirAll(p.repoCacheDir, 0o755); err != nil {
		return spi.PreparedWorkspace{}, fmt.Errorf("create repo cache dir: %w", err)
	}
	if err := os.MkdirAll(p.worktreesDir, 0o755); err != nil {
		return spi.PreparedWorkspace{}, fmt.Errorf("create worktrees dir: %w", err)
	}

	repoKey := shortHash(spec.GetRepoUrl())
	bareDir := filepath.Join(p.repoCacheDir, repoKey+".git")
	wtKey := shortHash(sessionID)
	wtDir := filepath.Join(p.worktreesDir, "wt-"+wtKey)
	branch := strings.TrimSpace(spec.GetCheckoutBranch())
	if branch == "" {
		branch = "agentd/" + wtKey
	}
	baseRef := strings.TrimSpace(spec.GetBaseRef())
	if baseRef == "" {
		baseRef = "HEAD"
	}

	lock := p.lockForRepo(repoKey)
	lock.Lock()
	defer lock.Unlock()

	if _, err := os.Stat(bareDir); errors.Is(err, os.ErrNotExist) {
		if err := runGit(ctx, "", "clone", "--bare", spec.GetRepoUrl(), bareDir); err != nil {
			return spi.PreparedWorkspace{}, fmt.Errorf("clone bare repo: %w", err)
		}
	} else if err == nil {
		if err := runGit(ctx, bareDir, "fetch", "--prune", "origin", "+refs/heads/*:refs/remotes/origin/*"); err != nil {
			return spi.PreparedWorkspace{}, fmt.Errorf("fetch bare repo: %w", err)
		}
	} else {
		return spi.PreparedWorkspace{}, fmt.Errorf("stat bare repo: %w", err)
	}

	if _, err := os.Stat(wtDir); err == nil {
		return spi.PreparedWorkspace{
			Driver:    p.Name(),
			Path:      wtDir,
			Branch:    branch,
			HeadSHA:   headSHA(ctx, wtDir),
			ManagedWT: true,
		}, nil
	}

	if err := runGit(ctx, bareDir, "worktree", "add", "-B", branch, wtDir, baseRef); err != nil {
		return spi.PreparedWorkspace{}, fmt.Errorf("create git worktree: %w", err)
	}
	return spi.PreparedWorkspace{
		Driver:    p.Name(),
		Path:      wtDir,
		Branch:    branch,
		HeadSHA:   headSHA(ctx, wtDir),
		ManagedWT: true,
	}, nil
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

func runGit(ctx context.Context, dir string, args ...string) error {
	cmd := exec.CommandContext(ctx, "git", args...)
	if dir != "" {
		cmd.Dir = dir
	}
	cmd.Env = append(os.Environ(), "GIT_TERMINAL_PROMPT=0")
	out, err := cmd.CombinedOutput()
	if err != nil {
		return fmt.Errorf("git %s: %w: %s", strings.Join(args, " "), err, strings.TrimSpace(string(out)))
	}
	return nil
}

func headSHA(ctx context.Context, dir string) string {
	out, err := exec.CommandContext(ctx, "git", "-C", dir, "rev-parse", "HEAD").Output()
	if err != nil {
		return ""
	}
	return strings.TrimSpace(string(out))
}

func shortHash(v string) string {
	sum := sha256.Sum256([]byte(v))
	return hex.EncodeToString(sum[:8])
}
