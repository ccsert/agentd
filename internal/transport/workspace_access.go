package transport

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"sync"

	"agentd.dev/agentd/internal/spi"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	"connectrpc.com/connect"
)

const maxWorkspaceGrants = 512

type workspaceGrants struct {
	mu      sync.RWMutex
	store   spi.WorkspaceGrantStore
	profile string
	roots   map[string]bool
}

func (s *DaemonServer) EnableWorkspaceGrants(ctx context.Context, store spi.WorkspaceGrantStore) error {
	if s.localAuthToken == "" || s.cfg.ValidateWorkspaceGrants(true) != nil || store == nil {
		return errors.New("workspace grants require authenticated personal mode and a grant store")
	}
	roots, err := store.ListWorkspaceGrantRoots(ctx, s.cfg.Profile, maxWorkspaceGrants+1)
	if err != nil {
		return fmt.Errorf("load workspace grants: %w", err)
	}
	if len(roots) > maxWorkspaceGrants {
		return errors.New("too many persistent workspace grants")
	}
	g := &workspaceGrants{profile: s.cfg.Profile, store: store, roots: make(map[string]bool)}
	for _, root := range roots {
		// An absent volume is revocable. Never follow a replacement symlink here.
		if !validGrantRoot(root) {
			return errors.New("invalid stored workspace grant")
		}
		g.roots[root] = true
	}
	s.grants = g
	return nil
}

func validGrantRoot(root string) bool {
	return filepath.IsAbs(root) && root == filepath.Clean(root) && filepath.Dir(root) != root
}

func canonicalWorkspace(path string) (string, error) {
	if !filepath.IsAbs(path) {
		return "", connect.NewError(connect.CodeInvalidArgument, errors.New("absolute workspace directory required"))
	}
	real, err := filepath.EvalSymlinks(filepath.Clean(path))
	if err != nil {
		return "", connect.NewError(connect.CodeInvalidArgument, err)
	}
	info, err := os.Stat(real)
	if err != nil || !info.IsDir() {
		return "", connect.NewError(connect.CodeInvalidArgument, errors.New("workspace must be an existing directory"))
	}
	return real, nil
}

func (g *workspaceGrants) match(path string) string {
	g.mu.RLock()
	defer g.mu.RUnlock()
	for {
		if _, ok := g.roots[path]; ok {
			return path
		}
		parent := filepath.Dir(path)
		if parent == path {
			return ""
		}
		path = parent
	}
}

func (g *workspaceGrants) allowed(path string) bool { return g.match(path) != "" }

func (s *DaemonServer) requireWorkspaceGrants() error {
	if s.grants == nil || s.localAuthToken == "" {
		return connect.NewError(connect.CodeFailedPrecondition, errors.New("workspace grants disabled for this daemon"))
	}
	return nil
}

func (s *DaemonServer) CheckWorkspaceAccess(_ context.Context, req *connect.Request[pb.CheckWorkspaceAccessRequest]) (*connect.Response[pb.CheckWorkspaceAccessResponse], error) {
	if err := s.requireWorkspaceGrants(); err != nil {
		return nil, err
	}
	path, err := canonicalWorkspace(req.Msg.GetPath())
	if err != nil {
		return nil, err
	}
	out := &pb.CheckWorkspaceAccessResponse{Path: path}
	for _, root := range s.cfg.AllowedWorkspaceRoot {
		abs, err := filepath.Abs(root)
		if err != nil {
			continue
		}
		real, err := canonicalWorkspace(abs)
		if err != nil {
			continue
		}
		if rel, err := filepath.Rel(real, path); err == nil && filepath.IsLocal(rel) {
			out.Configured = true
			out.MatchedRoot = real
			break
		}
	}
	if !out.Configured {
		out.MatchedRoot = s.grants.match(path)
	}
	out.Allowed = out.MatchedRoot != ""
	return connect.NewResponse(out), nil
}

func (s *DaemonServer) GrantWorkspaceAccess(ctx context.Context, req *connect.Request[pb.GrantWorkspaceAccessRequest]) (*connect.Response[pb.GrantWorkspaceAccessResponse], error) {
	if err := s.requireWorkspaceGrants(); err != nil {
		return nil, err
	}
	root, err := canonicalWorkspace(req.Msg.GetPath())
	if err != nil {
		return nil, err
	}
	if !validGrantRoot(root) {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("cannot grant filesystem root"))
	}
	g := s.grants
	g.mu.Lock()
	defer g.mu.Unlock()
	persistent, exists := g.roots[root]
	if !exists && len(g.roots) >= maxWorkspaceGrants {
		return nil, connect.NewError(connect.CodeResourceExhausted, errors.New("workspace grant limit reached"))
	}
	if req.Msg.GetPersistent() && !persistent {
		if err := g.store.SaveWorkspaceGrant(ctx, g.profile, root); err != nil {
			return nil, connect.NewError(connect.CodeInternal, err)
		}
		persistent = true
	}
	g.roots[root] = persistent
	return connect.NewResponse(&pb.GrantWorkspaceAccessResponse{Grant: &pb.WorkspaceGrant{Root: root, Persistent: persistent}}), nil
}

func (s *DaemonServer) RevokeWorkspaceAccess(ctx context.Context, req *connect.Request[pb.RevokeWorkspaceAccessRequest]) (*connect.Response[pb.RevokeWorkspaceAccessResponse], error) {
	if err := s.requireWorkspaceGrants(); err != nil {
		return nil, err
	}
	root := req.Msg.GetRoot()
	if !validGrantRoot(root) {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("exact grant root required"))
	}
	g := s.grants
	g.mu.Lock()
	defer g.mu.Unlock()
	persistent, exists := g.roots[root]
	if persistent {
		if err := g.store.DeleteWorkspaceGrant(ctx, g.profile, root); err != nil {
			return nil, connect.NewError(connect.CodeInternal, err)
		}
	}
	delete(g.roots, root)
	return connect.NewResponse(&pb.RevokeWorkspaceAccessResponse{Removed: exists}), nil
}

func (s *DaemonServer) ListWorkspaceGrants(context.Context, *connect.Request[pb.ListWorkspaceGrantsRequest]) (*connect.Response[pb.ListWorkspaceGrantsResponse], error) {
	if err := s.requireWorkspaceGrants(); err != nil {
		return nil, err
	}
	g := s.grants
	g.mu.RLock()
	defer g.mu.RUnlock()
	out := &pb.ListWorkspaceGrantsResponse{}
	for root, persistent := range g.roots {
		out.Grants = append(out.Grants, &pb.WorkspaceGrant{Root: root, Persistent: persistent})
	}
	sort.Slice(out.Grants, func(i, j int) bool { return out.Grants[i].Root < out.Grants[j].Root })
	return connect.NewResponse(out), nil
}
