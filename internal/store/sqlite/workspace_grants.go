package sqlite

import (
	"context"

	"agentd.dev/agentd/internal/spi"
	"agentd.dev/agentd/internal/store/sqlite/sqlcgen"
)

var _ spi.WorkspaceGrantStore = (*Store)(nil)

func (s *Store) ListWorkspaceGrantRoots(ctx context.Context, profile string, limit int64) ([]string, error) {
	return s.readQueries.ListWorkspaceGrantRoots(ctx, sqlcgen.ListWorkspaceGrantRootsParams{Profile: profile, Limit: limit})
}
func (s *Store) SaveWorkspaceGrant(ctx context.Context, profile, root string) error {
	return s.writeQueries.SaveWorkspaceGrant(ctx, sqlcgen.SaveWorkspaceGrantParams{Profile: profile, Root: root})
}
func (s *Store) DeleteWorkspaceGrant(ctx context.Context, profile, root string) error {
	return s.writeQueries.DeleteWorkspaceGrant(ctx, sqlcgen.DeleteWorkspaceGrantParams{Profile: profile, Root: root})
}
