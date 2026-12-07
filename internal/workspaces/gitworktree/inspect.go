package gitworktree

import (
	"context"
	"errors"
	"fmt"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"agentd.dev/agentd/internal/procgroup"
	"agentd.dev/agentd/internal/spi"
	agentdv1 "agentd.dev/agentd/sdk/go/agentd/v1"
)

var _ spi.WorkspaceInspector = (*Provider)(nil)

// Inspect reports the checked-out branch and commit of the prepared worktree.
func (p *Provider) Inspect(ctx context.Context, path string) (*agentdv1.WorkspaceSummary, error) {
	branch, err := revParse(ctx, path, "--abbrev-ref", "HEAD")
	if err != nil {
		return nil, fmt.Errorf("inspect workspace branch: %w", err)
	}
	sha, err := revParse(ctx, path, "HEAD")
	if err != nil {
		return nil, fmt.Errorf("inspect workspace HEAD: %w", err)
	}
	return &agentdv1.WorkspaceSummary{
		Mode: p.Mode(), CheckoutBranch: branch, HeadSha: sha, WorkspaceRef: filepath.Base(path),
	}, nil
}

func revParse(ctx context.Context, path string, args ...string) (string, error) {
	var stdout strings.Builder
	cmd := exec.CommandContext(ctx, "git", append([]string{"-C", path, "rev-parse"}, args...)...)
	cmd.Stdout = &stdout
	procgroup.Configure(cmd)
	cmd.WaitDelay = time.Second

	assigned := make(chan struct{})
	var cleanup sync.Once
	var cleanupState agentdv1.CleanupState
	terminate := func() { cleanup.Do(func() { cleanupState = procgroup.Terminate(cmd, 0) }) }
	cmd.Cancel = func() error {
		<-assigned
		terminate()
		return nil
	}
	if err := cmd.Start(); err != nil {
		return "", err
	}
	assignErr := procgroup.Assign(cmd)
	close(assigned)
	if assignErr != nil {
		terminate()
	}
	err := errors.Join(assignErr, cmd.Wait())
	terminate()
	if ctx.Err() != nil {
		return "", ctx.Err()
	}
	if cleanupState != agentdv1.CleanupState_CLEANUP_STATE_CONFIRMED {
		err = errors.Join(err, fmt.Errorf("git process cleanup state: %s", cleanupState))
	}
	if err != nil {
		return "", err
	}
	return strings.TrimSpace(stdout.String()), nil
}
