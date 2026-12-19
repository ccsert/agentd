-- name: UpsertRunHybridMeta :exec
INSERT INTO run_hybrid_meta (
    run_id, origin, collaboration_mode, local_sync_mode, model, workspace_summary_proto,
    correlation_ref_json, metadata_json, final_summary, sync_revision, updated_at, workspace_group, agent_visibility, run_extras_proto
) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, 1, ?, ?, ?, ?)
ON CONFLICT(run_id) DO UPDATE SET
    origin = excluded.origin,
    collaboration_mode = excluded.collaboration_mode,
    local_sync_mode = excluded.local_sync_mode,
    model = excluded.model,
    workspace_summary_proto = excluded.workspace_summary_proto,
    correlation_ref_json = excluded.correlation_ref_json,
    metadata_json = excluded.metadata_json,
    final_summary = excluded.final_summary,
    sync_revision = run_hybrid_meta.sync_revision + 1,
    sync_retry_at = '', sync_failures = 0,
    updated_at = excluded.updated_at,
    workspace_group = excluded.workspace_group,
    agent_visibility = excluded.agent_visibility,
    run_extras_proto = excluded.run_extras_proto;

-- name: GetRunHybridMeta :one
SELECT * FROM run_hybrid_meta WHERE run_id = ?;

-- name: UpdateRunCollaboration :execrows
UPDATE run_hybrid_meta
SET collaboration_mode = ?, sync_revision = sync_revision + 1, updated_at = ?,
    sync_retry_at = '', sync_failures = 0
WHERE run_id = ?;

-- name: BumpRunHybridSyncRevision :exec
UPDATE run_hybrid_meta
SET sync_revision = sync_revision + 1, updated_at = ?,
    sync_retry_at = '', sync_failures = 0
WHERE run_id = ?;

-- name: MarkLocalRunSyncAcked :execrows
UPDATE run_hybrid_meta
SET acked_sync_revision = MAX(acked_sync_revision, MIN(CAST(sqlc.arg(revision) AS INTEGER), sync_revision)),
    sync_retry_at = CASE WHEN sqlc.arg(revision) >= sync_revision THEN '' ELSE sync_retry_at END,
    sync_failures = CASE WHEN sqlc.arg(revision) >= sync_revision THEN 0 ELSE sync_failures END
WHERE run_id = sqlc.arg(run_id);

-- name: DeferLocalRunSync :exec
UPDATE run_hybrid_meta
SET sync_retry_at = sqlc.arg(retry_at), sync_failures = sync_failures + 1
WHERE run_id = sqlc.arg(run_id) AND sync_revision = sqlc.arg(revision)
  AND origin = 'local' AND local_sync_mode != 'off'
  AND sync_revision > acked_sync_revision;

-- name: ListPendingLocalRunSyncs :many
SELECT sqlc.embed(r), sqlc.embed(h), CAST(COALESCE(es.latest_seq, 0) AS INTEGER) AS latest_seq
FROM run_hybrid_meta h
JOIN runs r ON r.run_id = h.run_id
LEFT JOIN event_streams es ON es.stream_id = r.stream_id
WHERE h.origin = 'local' AND h.local_sync_mode != 'off'
  AND h.sync_revision > h.acked_sync_revision
ORDER BY rtrim(CASE WHEN h.sync_retry_at = '' THEN h.updated_at ELSE h.sync_retry_at END, 'Z'), h.run_id
LIMIT ?;

-- name: ListUnackedLocalEventStreams :many
SELECT es.stream_id, es.run_id, es.session_id, es.latest_seq, es.acked_seq, r.state
FROM event_streams es
JOIN runs r ON r.run_id = es.run_id
JOIN run_hybrid_meta h ON h.run_id = r.run_id
WHERE h.origin = 'local' AND h.local_sync_mode = 'full_redacted'
  AND h.acked_sync_revision > 0
  AND es.local_upload_rejected = 0 AND es.latest_seq > es.acked_seq
ORDER BY es.updated_at ASC, es.stream_id ASC
LIMIT ?;

-- name: RejectLocalEventStream :execrows
UPDATE event_streams
SET local_upload_rejected = 1,
    local_upload_rejection_reason = sqlc.arg(reason)
WHERE event_streams.stream_id = sqlc.arg(stream_id)
  AND event_streams.local_upload_rejected = 0
  AND EXISTS (SELECT 1 FROM run_hybrid_meta h WHERE h.run_id = event_streams.run_id AND h.origin = 'local');

-- name: RetryRejectedLocalEventStreamsForRun :exec
UPDATE event_streams
SET local_upload_rejected = 0,
    local_upload_rejection_reason = ''
WHERE event_streams.run_id = ?
  AND event_streams.local_upload_rejected = 1
  AND event_streams.local_upload_rejection_reason = 'not_found'
  AND EXISTS (SELECT 1 FROM run_hybrid_meta h WHERE h.run_id = event_streams.run_id AND h.origin = 'local');

-- name: RetryRejectedActiveLocalEventStreams :exec
UPDATE event_streams
SET local_upload_rejected = 0,
    local_upload_rejection_reason = ''
WHERE event_streams.local_upload_rejected = 1
  AND event_streams.local_upload_rejection_reason = 'permission_denied'
  AND EXISTS (
      SELECT 1 FROM runs r JOIN run_hybrid_meta h ON h.run_id = r.run_id
      WHERE r.run_id = event_streams.run_id
        AND r.state IN ('claimed', 'running', 'waiting_interaction', 'aborting')
        AND h.origin = 'local' AND h.local_sync_mode = 'full_redacted'
  );

-- name: ListRunsPaged :many
SELECT sqlc.embed(r),
       CAST(COALESCE(h.origin, CASE WHEN r.lease_epoch > 0 THEN 'control_plane' ELSE 'local' END) AS TEXT) AS origin,
       CAST(COALESCE(h.collaboration_mode, 'local_only') AS TEXT) AS collaboration_mode,
       CAST(COALESCE(h.local_sync_mode, 'off') AS TEXT) AS local_sync_mode,
       CAST(COALESCE(h.model, '') AS TEXT) AS model,
       h.workspace_summary_proto,
       EXISTS (SELECT 1 FROM managed_artifacts a
               WHERE a.run_id = r.run_id AND a.session_id = r.session_id AND a.path = r.workdir
                 AND a.managed = 1 AND a.kind = sqlc.arg(worktree_kind)
                 AND a.status = sqlc.arg(cleaned_status)) AS workspace_removed,
       h.run_extras_proto,
       CAST(COALESCE(h.workspace_group, '') AS TEXT) AS workspace_group,
       CAST(COALESCE(h.agent_visibility, 'off') AS TEXT) AS agent_visibility,
       CAST(COALESCE(h.correlation_ref_json, '{}') AS TEXT) AS correlation_ref_json,
       CAST(COALESCE(h.metadata_json, '{}') AS TEXT) AS metadata_json,
       CAST(COALESCE(h.updated_at, r.updated_at) AS TEXT) AS hybrid_updated_at,
       CAST(COALESCE(es.latest_seq, 0) AS INTEGER) AS latest_seq
FROM runs r
LEFT JOIN run_hybrid_meta h ON h.run_id = r.run_id
LEFT JOIN event_streams es ON es.stream_id = r.stream_id
WHERE (CAST(sqlc.arg(origin_filter) AS TEXT) = '' OR
       COALESCE(h.origin, CASE WHEN r.lease_epoch > 0 THEN 'control_plane' ELSE 'local' END) = sqlc.arg(origin_filter))
  AND (CAST(sqlc.arg(workspace_group_filter) AS TEXT) = '' OR h.workspace_group = sqlc.arg(workspace_group_filter))
  AND (CAST(sqlc.arg(session_filter) AS TEXT) = '' OR r.session_id = sqlc.arg(session_filter))
  AND (CAST(sqlc.arg(states_json) AS TEXT) = '[]' OR r.state IN (SELECT value FROM json_each(sqlc.arg(states_json))))
  AND (CAST(sqlc.arg(cursor_run_id) AS TEXT) = '' OR
       (rtrim(r.started_at, 'Z'), r.run_id) < (CAST(sqlc.arg(cursor_started_at) AS TEXT), sqlc.arg(cursor_run_id)))
ORDER BY rtrim(r.started_at, 'Z') DESC, r.run_id DESC
LIMIT sqlc.arg(row_limit);

-- name: UpsertCapabilityBundle :exec
INSERT INTO capability_bundles (profile_name, bundle_version, payload_proto, updated_at)
VALUES (?, ?, ?, ?)
ON CONFLICT(profile_name) DO UPDATE SET
    bundle_version = excluded.bundle_version,
    payload_proto = excluded.payload_proto,
    updated_at = excluded.updated_at;

-- name: GetCapabilityBundle :one
SELECT * FROM capability_bundles WHERE profile_name = ?;

-- name: ListRunsByWorkspaceGroup :many
SELECT sqlc.embed(r), sqlc.embed(h)
FROM run_hybrid_meta h JOIN runs r ON r.run_id = h.run_id
WHERE h.workspace_group != '' AND h.workspace_group = sqlc.arg(workspace_group)
  AND h.run_id != sqlc.arg(excluded_run_id)
AND (sqlc.arg(after_run_id) = '' OR (h.updated_at, h.run_id) < (
      SELECT c.updated_at, c.run_id FROM run_hybrid_meta c
      WHERE c.workspace_group = h.workspace_group AND c.run_id = sqlc.arg(after_run_id)
  ))
ORDER BY h.updated_at DESC, h.run_id DESC
LIMIT sqlc.arg(row_limit);
