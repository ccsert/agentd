// Package ephemeral provides private per-run and explicitly reusable session directories.
package ephemeral

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"runtime"
	"strings"

	"agentd.dev/agentd/internal/spi"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
)

type Provider struct{ scratch string }

const (
	runGroup = "ephemeral"
	// Startup reconciliation removes abandoned run directories. Sessions
	// live outside that sweep and are collected via the managed inventory.
	sessionGroup = "ephemeral-sessions"
)

var _ spi.RunWorkspaceProvider = (*Provider)(nil)
var _ spi.WorkspaceRunCleaner = (*Provider)(nil)
var _ spi.WorkspaceSessionWriteKeyer = (*Provider)(nil)
var runIDPattern = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9_-]{0,127}$`)

func New(scratch string) *Provider { return &Provider{scratch: scratch} }
func (*Provider) Name() string     { return "ephemeral" }
func (*Provider) Mode() pb.WorkspaceMode {
	return pb.WorkspaceMode_WORKSPACE_MODE_EPHEMERAL
}

func sessionName(id string) string {
	sum := sha256.Sum256([]byte(id))
	return "sess-" + hex.EncodeToString(sum[:16])
}

// Canonicalize an existing prefix without creating anything before the lease.
// The session group and leaf themselves must be actual private directories.
func scratchPrefix(path string) (string, error) {
	if _, err := os.Lstat(path); !errors.Is(err, os.ErrNotExist) || filepath.Dir(path) == path {
		return filepath.EvalSymlinks(path)
	}
	parent, err := scratchPrefix(filepath.Dir(path))
	if err != nil {
		return "", err
	}
	return filepath.Join(parent, filepath.Base(path)), nil
}

func (p *Provider) SessionWriteConflictKey(ctx context.Context, sessionID string, spec *pb.WorkspaceSpec) (string, error) {
	if err := ctx.Err(); err != nil {
		return "", err
	}
	if p.scratch == "" || strings.TrimSpace(sessionID) == "" || spec.GetMode() != p.Mode() || !spec.GetReuseExistingWorktree() ||
		spec.GetLocalPath() != "" || spec.GetRepoUrl() != "" || spec.GetWorktreePath() != "" || spec.GetRestoreSnapshotId() != "" ||
		spec.GetRestoreTransfer() != nil || spec.GetContainerImage() != "" {
		return "", errors.New("invalid ephemeral session workspace options")
	}
	abs, err := filepath.Abs(p.scratch)
	if err != nil {
		return "", err
	}
	root, err := scratchPrefix(abs)
	if err != nil {
		return "", err
	}
	return "dir:" + filepath.Join(root, sessionGroup, sessionName(sessionID)), nil
}

func (p *Provider) Prepare(ctx context.Context, sessionID string, spec *pb.WorkspaceSpec) (spi.PreparedWorkspace, error) {
	key, err := p.SessionWriteConflictKey(ctx, sessionID, spec)
	if err != nil {
		return spi.PreparedWorkspace{}, err
	}
	path, err := p.ensureDir(sessionGroup, sessionName(sessionID))
	if err != nil {
		return spi.PreparedWorkspace{}, err
	}
	policy := spec.GetCleanupPolicy()
	if policy == pb.WorktreeCleanupPolicy_WORKTREE_CLEANUP_POLICY_UNSPECIFIED {
		policy = pb.WorktreeCleanupPolicy_WORKTREE_CLEANUP_POLICY_KEEP
	}
	return spi.PreparedWorkspace{
		Path:             path,
		Driver:           "ephemeral",
		ManagedWT:        true,
		CleanupPolicy:    policy,
		WriteConflictKey: key,
	}, nil
}

func (p *Provider) PrepareRun(ctx context.Context, runID string, spec *pb.WorkspaceSpec) (spi.PreparedWorkspace, error) {
	if err := ctx.Err(); err != nil {
		return spi.PreparedWorkspace{}, err
	}
	if !runIDPattern.MatchString(runID) || spec.GetLocalPath() != "" || spec.GetRepoUrl() != "" ||
		spec.GetWorktreePath() != "" || spec.GetRestoreSnapshotId() != "" || spec.GetRestoreTransfer() != nil ||
		spec.GetContainerImage() != "" || spec.GetReuseExistingWorktree() {
		return spi.PreparedWorkspace{}, errors.New("invalid ephemeral workspace options")
	}
	path, err := p.ensureDir(runGroup, runID)
	if err != nil {
		return spi.PreparedWorkspace{}, err
	}
	return spi.PreparedWorkspace{Path: path}, nil
}

func (p *Provider) ensureDir(group, name string) (string, error) {
	if p.scratch == "" {
		return "", errors.New("ephemeral workspace requires a scratch directory")
	}
	if err := os.MkdirAll(p.scratch, 0o700); err != nil {
		return "", err
	}
	root, err := p.openScratch()
	if err != nil {
		return "", err
	}
	defer root.Close()
	if err := root.Mkdir(group, 0o700); err != nil && !errors.Is(err, os.ErrExist) {
		return "", err
	}
	dir, err := openPrivateWorkspaceRoot(root, group)
	if err != nil {
		return "", err
	}
	defer dir.Close()
	if err := dir.Mkdir(name, 0o700); err != nil && (group != sessionGroup || !errors.Is(err, os.ErrExist)) {
		return "", err
	}
	if err := privateDir(dir.Lstat(name)); err != nil {
		return "", fmt.Errorf("invalid ephemeral workspace directory: %w", err)
	}
	return filepath.Join(p.scratch, group, name), nil
}

func (p *Provider) Cleanup(ctx context.Context, sessionID string, prepared spi.PreparedWorkspace) error {
	if prepared.ManagedWT {
		_, err := p.CleanupRunWorkspace(ctx, sessionID, prepared, spi.WorkspaceCleanupOptions{})
		return err
	}
	runID := filepath.Base(prepared.Path)
	if !runIDPattern.MatchString(runID) || prepared.Path != filepath.Join(p.scratch, runGroup, runID) {
		return errors.New("invalid ephemeral workspace path")
	}
	return p.removeDir(ctx, runGroup, runID)
}

func (p *Provider) CleanupRunWorkspace(ctx context.Context, sessionID string, prepared spi.PreparedWorkspace, _ spi.WorkspaceCleanupOptions) (spi.WorkspaceCleanupResult, error) {
	name := sessionName(sessionID)
	if !prepared.ManagedWT || strings.TrimSpace(sessionID) == "" || prepared.Path != filepath.Join(p.scratch, sessionGroup, name) {
		return spi.WorkspaceCleanupResult{}, errors.New("invalid ephemeral session workspace path")
	}
	err := p.removeDir(ctx, sessionGroup, name)
	if errors.Is(err, os.ErrNotExist) {
		return spi.WorkspaceCleanupResult{}, nil
	}
	return spi.WorkspaceCleanupResult{Cleaned: err == nil}, err
}

func (p *Provider) removeDir(ctx context.Context, group, name string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	root, err := p.openScratch()
	if err != nil {
		return err
	}
	defer root.Close()
	dir, err := openPrivateWorkspaceRoot(root, group)
	if err != nil {
		return err
	}
	defer dir.Close()
	if group == sessionGroup {
		if err := privateDir(dir.Lstat(name)); err != nil {
			return err
		}
	}
	return dir.RemoveAll(name)
}

func (p *Provider) openScratch() (*os.Root, error) {
	if err := privateDir(os.Lstat(p.scratch)); err != nil {
		return nil, fmt.Errorf("invalid ephemeral scratch root: %w", err)
	}
	return os.OpenRoot(p.scratch)
}

func openPrivateWorkspaceRoot(root *os.Root, group string) (*os.Root, error) {
	if err := privateDir(root.Lstat(group)); err != nil {
		return nil, fmt.Errorf("invalid ephemeral workspace root: %w", err)
	}
	return root.OpenRoot(group)
}

func privateDir(info os.FileInfo, err error) error {
	if err != nil {
		return err
	}
	if !info.IsDir() || runtime.GOOS != "windows" && info.Mode().Perm()&0o077 != 0 {
		return errors.New("expected a private directory")
	}
	return nil
}
