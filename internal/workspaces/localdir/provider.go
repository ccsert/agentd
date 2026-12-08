package localdir

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"agentd.dev/agentd/internal/spi"
	agentdv1 "agentd.dev/agentd/sdk/go/agentd/v1"
)

var _ spi.WorkspaceWriteKeyer = (*Provider)(nil)

// Provider is the built-in WorkspaceProvider for personal in-place local
// directories with strict symlink-resolved allowlist enforcement.
type Provider struct {
	allowedRoots []string
}

func New(allowedRoots []string) *Provider {
	return &Provider{allowedRoots: append([]string(nil), allowedRoots...)}
}

func (p *Provider) Name() string { return "local_dir" }
func (p *Provider) Mode() agentdv1.WorkspaceMode {
	return agentdv1.WorkspaceMode_WORKSPACE_MODE_LOCAL_DIR
}

func (p *Provider) WriteConflictKey(_ context.Context, spec *agentdv1.WorkspaceSpec) (string, error) {
	path, err := resolvePath(spec.GetLocalPath(), true)
	if err != nil {
		return "", err
	}
	return "dir:" + path, nil
}

func resolvePath(path string, allowUnresolved bool) (string, error) {
	if strings.TrimSpace(path) == "" {
		return "", errors.New("workspace.local_path is required")
	}
	absPath, err := filepath.Abs(path)
	if err != nil {
		return "", fmt.Errorf("resolve local path: %w", err)
	}
	realPath, err := filepath.EvalSymlinks(absPath)
	if err != nil {
		if allowUnresolved {
			return absPath, nil
		}
		return "", fmt.Errorf("evaluate symlinks for %s: %w", absPath, err)
	}
	info, err := os.Stat(realPath)
	if err != nil || !info.IsDir() {
		return "", fmt.Errorf("workspace path %s is not an existing directory", realPath)
	}
	return realPath, nil
}

func (p *Provider) Prepare(_ context.Context, _ string, spec *agentdv1.WorkspaceSpec) (spi.PreparedWorkspace, error) {
	realPath, err := resolvePath(spec.GetLocalPath(), false)
	if err != nil {
		return spi.PreparedWorkspace{}, err
	}
	if len(p.allowedRoots) > 0 && !p.isAllowed(realPath) {
		return spi.PreparedWorkspace{}, fmt.Errorf("workspace path %s is outside configured allowed_workspace_roots", realPath)
	}
	return spi.PreparedWorkspace{
		Driver:           p.Name(),
		Path:             realPath,
		WriteConflictKey: "dir:" + realPath,
	}, nil
}

func (p *Provider) isAllowed(realPath string) bool {
	for _, root := range p.allowedRoots {
		absRoot, err := filepath.Abs(root)
		if err != nil {
			continue
		}
		realRoot, err := filepath.EvalSymlinks(absRoot)
		if err != nil {
			continue
		}
		rel, err := filepath.Rel(realRoot, realPath)
		if err == nil && rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
			return true
		}
	}
	return false
}
