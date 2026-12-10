// Package ephemeral provides private, empty, run-scoped working directories.
package ephemeral

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"runtime"

	"agentd.dev/agentd/internal/spi"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
)

type Provider struct{ scratch string }

var _ spi.RunWorkspaceProvider = (*Provider)(nil)
var runIDPattern = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9_-]{0,127}$`)

func New(scratch string) *Provider { return &Provider{scratch: scratch} }
func (*Provider) Name() string     { return "ephemeral" }
func (*Provider) Mode() pb.WorkspaceMode {
	return pb.WorkspaceMode_WORKSPACE_MODE_EPHEMERAL
}

func (*Provider) Prepare(context.Context, string, *pb.WorkspaceSpec) (spi.PreparedWorkspace, error) {
	return spi.PreparedWorkspace{}, errors.New("ephemeral workspace requires a run identifier")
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
	if p.scratch == "" {
		return spi.PreparedWorkspace{}, errors.New("ephemeral workspace requires a scratch directory")
	}
	if err := os.MkdirAll(p.scratch, 0o700); err != nil {
		return spi.PreparedWorkspace{}, err
	}
	root, err := p.openScratch()
	if err != nil {
		return spi.PreparedWorkspace{}, err
	}
	defer root.Close()
	if err := root.Mkdir("ephemeral", 0o700); err != nil && !errors.Is(err, os.ErrExist) {
		return spi.PreparedWorkspace{}, err
	}
	dir, err := openPrivateWorkspaceRoot(root)
	if err != nil {
		return spi.PreparedWorkspace{}, err
	}
	defer dir.Close()
	if err := dir.Mkdir(runID, 0o700); err != nil {
		return spi.PreparedWorkspace{}, err
	}
	return spi.PreparedWorkspace{Path: filepath.Join(p.scratch, "ephemeral", runID)}, nil
}

func (p *Provider) Cleanup(_ context.Context, _ string, prepared spi.PreparedWorkspace) error {
	runID := filepath.Base(prepared.Path)
	if !runIDPattern.MatchString(runID) || prepared.Path != filepath.Join(p.scratch, "ephemeral", runID) {
		return errors.New("invalid ephemeral workspace path")
	}
	root, err := p.openScratch()
	if err != nil {
		return err
	}
	defer root.Close()
	dir, err := openPrivateWorkspaceRoot(root)
	if err != nil {
		return err
	}
	defer dir.Close()
	return dir.RemoveAll(runID)
}

func (p *Provider) openScratch() (*os.Root, error) {
	if err := privateDir(os.Lstat(p.scratch)); err != nil {
		return nil, fmt.Errorf("invalid ephemeral scratch root: %w", err)
	}
	return os.OpenRoot(p.scratch)
}

func openPrivateWorkspaceRoot(root *os.Root) (*os.Root, error) {
	if err := privateDir(root.Lstat("ephemeral")); err != nil {
		return nil, fmt.Errorf("invalid ephemeral workspace root: %w", err)
	}
	return root.OpenRoot("ephemeral")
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
