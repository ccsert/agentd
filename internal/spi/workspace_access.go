package spi

import (
	"context"
	"fmt"

	pb "agentd.dev/agentd/sdk/go/agentd/v1"
)

// WorkspaceGrantStore stores only explicitly persistent roots.
type WorkspaceGrantStore interface {
	ListWorkspaceGrantRoots(context.Context, string, int64) ([]string, error)
	SaveWorkspaceGrant(context.Context, string, string) error
	DeleteWorkspaceGrant(context.Context, string, string) error
}

type workspaceSourceKey struct{}

// WithWorkspaceSourcePolicy scopes additional permissions to local StartRun.
// Providers pass a canonical source directory, never a destination or artifact.
func WithWorkspaceSourcePolicy(ctx context.Context, allowed func(string) bool) context.Context {
	return context.WithValue(ctx, workspaceSourceKey{}, allowed)
}

func HasWorkspaceSourcePolicy(ctx context.Context) bool {
	_, ok := ctx.Value(workspaceSourceKey{}).(func(string) bool)
	return ok
}

func CheckWorkspaceSource(ctx context.Context, path string, configured, matches bool) error {
	if matches {
		return nil
	}
	allowed, managed := ctx.Value(workspaceSourceKey{}).(func(string) bool)
	if (!managed && !configured) || (managed && allowed(path)) {
		return nil
	}
	return &StartupError{Code: pb.FailureCode_FAILURE_CODE_WORKSPACE_ACCESS_DENIED, Message: fmt.Sprintf("workspace path %s is outside configured allowed_workspace_roots", path)}
}
