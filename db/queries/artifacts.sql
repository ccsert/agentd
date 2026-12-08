-- name: UpsertManagedArtifact :exec
INSERT INTO managed_artifacts (
    artifact_id, kind, status, run_id, session_id, driver, path, managed,
    size_bytes, sha256, exists_on_disk, created_at_ms, updated_at_ms, cleaned_at_ms, metadata_json
) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
ON CONFLICT(artifact_id) DO UPDATE SET
    kind = excluded.kind, status = excluded.status, run_id = excluded.run_id,
    session_id = excluded.session_id, driver = excluded.driver, path = excluded.path,
    managed = excluded.managed, size_bytes = excluded.size_bytes, sha256 = excluded.sha256,
    exists_on_disk = excluded.exists_on_disk, updated_at_ms = excluded.updated_at_ms,
    cleaned_at_ms = excluded.cleaned_at_ms, metadata_json = excluded.metadata_json;

-- name: GetManagedArtifact :one
SELECT * FROM managed_artifacts WHERE artifact_id = ?;

-- name: ListManagedArtifacts :many
SELECT * FROM managed_artifacts
WHERE COALESCE(kind = sqlc.narg('kind'), TRUE)
  AND COALESCE(status = sqlc.narg('status'), TRUE)
  AND COALESCE(run_id = sqlc.narg('run_id'), TRUE)
  AND (CAST(sqlc.arg('include_cleaned') AS BOOLEAN) OR status != sqlc.arg('cleaned_status'))
ORDER BY updated_at_ms DESC, artifact_id ASC
LIMIT sqlc.arg('limit');

-- name: UpdateManagedArtifactStatus :execrows
UPDATE managed_artifacts
SET status = sqlc.arg('status'),
    updated_at_ms = sqlc.arg('updated_at_ms'),
    cleaned_at_ms = CASE WHEN CAST(sqlc.arg('cleaned') AS BOOLEAN) THEN COALESCE(cleaned_at_ms, sqlc.arg('updated_at_ms')) ELSE NULL END,
    exists_on_disk = CASE WHEN CAST(sqlc.arg('cleaned') AS BOOLEAN) THEN FALSE ELSE exists_on_disk END
WHERE artifact_id = sqlc.arg('artifact_id');

-- name: UpsertWorkspaceSnapshot :exec
INSERT INTO workspace_snapshots (
    snapshot_id, run_id, session_id, workspace_driver, storage_driver, artifact_key,
    artifact_uri, sha256, size_bytes, base_sha, head_sha, branch, shadow_git,
    has_uncommitted, created_at_ms, expires_at_ms, metadata_json
) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
ON CONFLICT(snapshot_id) DO UPDATE SET
    run_id = excluded.run_id, session_id = excluded.session_id, workspace_driver = excluded.workspace_driver,
    storage_driver = excluded.storage_driver, artifact_key = excluded.artifact_key, artifact_uri = excluded.artifact_uri,
    sha256 = excluded.sha256, size_bytes = excluded.size_bytes, base_sha = excluded.base_sha,
    head_sha = excluded.head_sha, branch = excluded.branch, shadow_git = excluded.shadow_git,
    has_uncommitted = excluded.has_uncommitted, expires_at_ms = excluded.expires_at_ms, metadata_json = excluded.metadata_json;

-- name: GetWorkspaceSnapshot :one
SELECT * FROM workspace_snapshots WHERE snapshot_id = ?;

-- name: ListWorkspaceSnapshots :many
SELECT * FROM workspace_snapshots
WHERE COALESCE(run_id = sqlc.narg('run_id'), TRUE)
ORDER BY created_at_ms DESC, snapshot_id ASC
LIMIT sqlc.arg('limit');

-- name: ListExpiredWorkspaceSnapshots :many
SELECT * FROM workspace_snapshots
WHERE expires_at_ms IS NOT NULL AND expires_at_ms <= sqlc.arg('cutoff_ms')
ORDER BY expires_at_ms ASC, snapshot_id ASC
LIMIT sqlc.arg('limit');

-- name: DeleteWorkspaceSnapshot :exec
DELETE FROM workspace_snapshots WHERE snapshot_id = ?;
