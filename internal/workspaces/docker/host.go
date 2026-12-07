package docker

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"

	"agentd.dev/agentd/internal/spi"
	agentdv1 "agentd.dev/agentd/sdk/go/agentd/v1"
)

func (p *Provider) prepareHost(ctx context.Context, key string, existingContainer bool, spec *agentdv1.WorkspaceSpec) (spi.PreparedWorkspace, error) {
	var workspace spi.PreparedWorkspace
	if spec.GetLocalPath() != "" {
		dir, err := realDirectory(spec.GetLocalPath())
		if err != nil {
			return workspace, fmt.Errorf("resolve workspace.local_path: %w", err)
		}
		if !p.allowed(dir) {
			return workspace, errors.New("workspace.local_path is outside configured allowed host roots")
		}
		workspace.Path = dir
		return workspace, nil
	}

	if strings.TrimSpace(p.workspacesDir) == "" {
		return workspace, errors.New("Docker workspaces directory is required for managed workspaces")
	}
	if err := os.MkdirAll(p.workspacesDir, 0o755); err != nil {
		return workspace, fmt.Errorf("create Docker workspaces directory: %w", err)
	}
	root, err := realDirectory(p.workspacesDir)
	if err != nil {
		return workspace, fmt.Errorf("resolve Docker workspaces directory: %w", err)
	}
	dir := filepath.Join(root, "dk-"+key)
	if err := prepareManagedHost(ctx, root, dir, key, existingContainer, spec); err != nil {
		return workspace, err
	}
	workspace.Path = dir
	workspace.ManagedWT = true
	if spec.GetRepoUrl() != "" {
		branch, err := git(ctx, dir, "rev-parse", "--abbrev-ref", "HEAD")
		if err != nil {
			return spi.PreparedWorkspace{}, fmt.Errorf("read workspace Git branch: %w", err)
		}
		if branch != "HEAD" {
			workspace.Branch = branch
		}
		workspace.HeadSHA, err = git(ctx, dir, "rev-parse", "--verify", "HEAD")
		if err != nil {
			return spi.PreparedWorkspace{}, fmt.Errorf("read workspace Git HEAD: %w", err)
		}
	}
	return workspace, nil
}

func (p *Provider) allowed(dir string) bool {
	if len(p.allowedHostRoots) == 0 {
		return true
	}
	for _, candidate := range p.allowedHostRoots {
		if strings.TrimSpace(candidate) == "" {
			continue
		}
		root, err := realDirectory(candidate)
		if err != nil {
			continue
		}
		rel, err := filepath.Rel(root, dir)
		if err == nil && rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
			return true
		}
	}
	return false
}

func realDirectory(dir string) (string, error) {
	abs, err := filepath.Abs(dir)
	if err != nil {
		return "", err
	}
	real, err := filepath.EvalSymlinks(abs)
	if err != nil {
		return "", err
	}
	info, err := os.Stat(real)
	if err != nil {
		return "", err
	}
	if !info.IsDir() {
		return "", errors.New("expected an existing directory")
	}
	return real, nil
}

func prepareManagedHost(ctx context.Context, root, dir, key string, existingContainer bool, spec *agentdv1.WorkspaceSpec) error {
	if _, err := os.Lstat(dir); err == nil {
		actual, err := realDirectory(dir)
		if err != nil {
			return fmt.Errorf("resolve managed Docker workspace: %w", err)
		}
		if rel, err := filepath.Rel(dir, actual); err != nil || rel != "." {
			return errors.New("managed Docker workspace must not be redirected")
		}
		if spec.GetRepoUrl() != "" {
			info, err := os.Lstat(filepath.Join(dir, ".git"))
			if err != nil || !info.IsDir() {
				return errors.New("managed Docker workspace does not contain a Git checkout")
			}
		}
		return nil
	} else if !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("check managed Docker workspace: %w", err)
	}
	if existingContainer {
		return errors.New("managed host workspace is missing for the existing Docker container")
	}
	if spec.GetRepoUrl() != "" {
		return cloneWorkspace(ctx, root, dir, key, spec)
	}
	if err := os.Mkdir(dir, 0o755); err != nil {
		return fmt.Errorf("create managed Docker workspace: %w", err)
	}
	return nil
}

func cloneWorkspace(ctx context.Context, root, dir, key string, spec *agentdv1.WorkspaceSpec) error {
	branch := strings.TrimSpace(spec.GetCheckoutBranch())
	if branch == "" {
		branch = "agentd/" + key
	}
	if strings.HasPrefix(branch, "-") {
		return errors.New("workspace.checkout_branch is invalid")
	}
	if _, err := git(ctx, "", "check-ref-format", "refs/heads/"+branch); err != nil {
		return fmt.Errorf("validate workspace.checkout_branch: %w", err)
	}
	stage, err := os.MkdirTemp(root, ".dk-"+key+"-")
	if err != nil {
		return fmt.Errorf("stage Docker workspace repository: %w", err)
	}
	defer os.RemoveAll(stage)
	checkout := filepath.Join(stage, "checkout")
	if _, err := git(ctx, "", "clone", "--no-local", "--no-checkout", "--template=", "--origin", "origin", "--", spec.GetRepoUrl(), checkout); err != nil {
		return fmt.Errorf("clone Docker workspace repository: %w", err)
	}
	baseRef := strings.TrimSpace(spec.GetBaseRef())
	if baseRef == "" {
		baseRef = "HEAD"
	}
	sha, err := git(ctx, checkout, "rev-parse", "--verify", "--end-of-options", baseRef+"^{commit}")
	if err != nil && ctx.Err() == nil && !strings.HasPrefix(baseRef, "-") {
		remoteRef := "refs/remotes/origin/" + strings.TrimPrefix(baseRef, "refs/heads/")
		sha, err = git(ctx, checkout, "rev-parse", "--verify", "--end-of-options", remoteRef+"^{commit}")
	}
	if err != nil {
		return fmt.Errorf("resolve workspace.base_ref: %w", err)
	}
	if _, err := git(ctx, checkout, "checkout", "-B", branch, sha, "--"); err != nil {
		return fmt.Errorf("check out Docker workspace branch: %w", err)
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := os.Rename(checkout, dir); err != nil {
		return fmt.Errorf("publish Docker workspace checkout: %w", err)
	}
	return nil
}

func git(ctx context.Context, dir string, args ...string) (string, error) {
	cmd := exec.CommandContext(ctx, "git", args...)
	cmd.Dir = dir
	cmd.Env = append(os.Environ(), "GIT_TERMINAL_PROMPT=0", "GIT_ALLOW_PROTOCOL=file:http:https:ssh:git")
	out, _, err := runCommand(ctx, cmd)
	return strings.TrimSpace(out), err
}
