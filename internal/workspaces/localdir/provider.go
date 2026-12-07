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

// Provider is the built-in WorkspaceProvider for personal in-place local
// directories with strict symlink-resolved allowlist enforcement.
type Provider struct {
	allowedRoots []string
}

func New(allowedRoots []string) *Provider {
	return &Provider{allowedRoots: append([]string(nil), allowedRoots...)}
}

func (p *Provider) Name() string                  { return "local_dir" }
func (p *Provider) Mode() agentdv1.WorkspaceMode  { return agentdv1.WorkspaceMode_WORKSPACE_MODE_LOCAL_DIR }

func (p *Provider) Prepare(_ context.Context, _ string, spec *agentdv1.WorkspaceSpec) (spi.PreparedWorkspace, error) {
	if spec == nil || strings.TrimSpace(spec.GetLocalPath()) == "" {
		return spi.PreparedWorkspace{}, errors.New("workspace.local_path is required")
	}
	absPath, err := filepath.Abs(spec.GetLocalPath())
	if err != nil {
		return spi.PreparedWorkspace{}, fmt.Errorf("resolve local path: %w", err)
	}
	realPath, err := filepath.EvalSymlinks(absPath)
	if err != nil {
		return spi.PreparedWorkspace{}, fmt.Errorf("evaluate symlinks for %s: %w", absPath, err)
	}
	info, err := os.Stat(realPath)
	if err != nil || !info.IsDir() {
		return spi.PreparedWorkspace{}, fmt.Errorf("workspace path %s is not an existing directory", realPath)
	}
	if len(p.allowedRoots) > 0 && !p.isAllowed(realPath) {
		return spi.PreparedWorkspace{}, fmt.Errorf("workspace path %s is outside configured allowed_workspace_roots", realPath)
	}
	return spi.PreparedWorkspace{
		Driver:    p.Name(),
		Path:      realPath,
		ManagedWT: false,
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
