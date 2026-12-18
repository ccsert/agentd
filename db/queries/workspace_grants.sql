-- name: SaveWorkspaceGrant :exec
INSERT INTO workspace_grants (profile, root) VALUES (?, ?)
ON CONFLICT (profile, root) DO NOTHING;

-- name: DeleteWorkspaceGrant :exec
DELETE FROM workspace_grants WHERE profile = ? AND root = ?;

-- name: ListWorkspaceGrantRoots :many
SELECT root FROM workspace_grants WHERE profile = ? ORDER BY root LIMIT ?;
