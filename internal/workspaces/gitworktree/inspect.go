package gitworktree

import (
	"context"
	"errors"
	"fmt"
	"io"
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
	branch, sha, err := checkout(ctx, path)
	if err != nil {
		return nil, err
	}
	path, err = canonicalDir(path)
	if err != nil {
		return nil, err
	}
	common, err := commonDir(ctx, path)
	if err != nil {
		return nil, err
	}
	meta, managed, err := p.managedMetadata(ctx, path, common)
	if err != nil {
		return nil, err
	}
	if !managed {
		meta = worktreeMeta{BaseSHA: sha}
	}
	return &agentdv1.WorkspaceSummary{
		Mode: p.Mode(), Driver: p.Name(), CheckoutBranch: branch, HeadSha: sha,
		BaseSha: meta.BaseSHA, ShadowGit: meta.ShadowGit, WorkspaceRef: filepath.Base(path),
		ManagedWorktree: managed, CleanupPolicy: meta.CleanupPolicy,
	}, nil
}

func checkout(ctx context.Context, path string) (branch, sha string, err error) {
	branch, err = workspaceBranch(ctx, path)
	if err != nil {
		return "", "", err
	}
	sha, err = resolveCommit(ctx, path, "HEAD")
	if err != nil {
		return "", "", fmt.Errorf("inspect workspace HEAD: %w", err)
	}
	return branch, sha, nil
}

func workspaceBranch(ctx context.Context, path string) (string, error) {
	ref, err := gitText(ctx, path, "symbolic-ref", "--quiet", "HEAD")
	if err != nil {
		var status *exec.ExitError
		if errors.As(err, &status) && status.ExitCode() == 1 {
			return "", nil // Detached HEAD.
		}
		return "", fmt.Errorf("inspect workspace branch: %w", err)
	}
	branch, ok := strings.CutPrefix(ref, "refs/heads/")
	if !ok {
		return "", fmt.Errorf("workspace HEAD points outside refs/heads: %q", ref)
	}
	return branch, nil
}

func revParse(ctx context.Context, path string, args ...string) (string, error) {
	return gitText(ctx, path, append([]string{"rev-parse"}, args...)...)
}

func executeGit(ctx context.Context, path string, env []string, stdin io.Reader, stdout io.Writer, args ...string) error {
	return executeGitWithOptions(ctx, path, env, nil, stdin, stdout, args...)
}

func executeGitWithOptions(ctx context.Context, path string, env, options []string, stdin io.Reader, stdout io.Writer, args ...string) error {
	safe, err := safeGitArgs(ctx, path)
	if err != nil {
		return err
	}
	cmd := exec.CommandContext(ctx, "git", append(append(safe, options...), args...)...)
	cmd.Dir = path
	cmd.Env = gitEnv(env)
	cmd.Stdin = stdin
	cmd.Stdout = stdout
	var stderr strings.Builder
	cmd.Stderr = &stderr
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
		return err
	}
	assignErr := procgroup.Assign(cmd)
	close(assigned)
	if assignErr != nil {
		terminate()
	}
	err = errors.Join(assignErr, cmd.Wait())
	terminate()
	if ctx.Err() != nil {
		return ctx.Err()
	}
	cleanupState = procgroup.ConfirmAfterWait(cmd, cleanupState)
	if cleanupState != agentdv1.CleanupState_CLEANUP_STATE_CONFIRMED {
		err = errors.Join(err, fmt.Errorf("git process cleanup state: %s", cleanupState))
	}
	if err != nil {
		return fmt.Errorf("git %s: %w: %s", args[0], err, strings.TrimSpace(stderr.String()))
	}
	return nil
}
