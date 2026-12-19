-- name: AddPendingRunInteraction :exec
INSERT INTO pending_run_interactions (run_id, stream_id, request_id, seq, summary_proto)
SELECT runs.run_id, runs.stream_id, CAST(sqlc.arg(request_id) AS TEXT), CAST(sqlc.arg(seq) AS INTEGER), CAST(sqlc.arg(summary_proto) AS BLOB)
FROM runs WHERE runs.run_id = sqlc.arg(run_id) AND runs.stream_id = sqlc.arg(stream_id)
  AND state IN ('running', 'waiting_interaction')
ON CONFLICT DO NOTHING;

-- name: ResolvePendingRunInteraction :execrows
DELETE FROM pending_run_interactions WHERE run_id = ? AND stream_id = ? AND request_id = ?;

-- name: ClearPendingRunInteractions :exec
DELETE FROM pending_run_interactions WHERE run_id = ? AND stream_id = ?;

-- name: RefreshRunInteractionState :execrows
UPDATE runs SET state = sqlc.arg(next_state), updated_at = sqlc.arg(updated_at)
WHERE runs.run_id = sqlc.arg(run_id) AND runs.stream_id = sqlc.arg(stream_id)
  AND state = sqlc.arg(previous_state)
  AND (EXISTS (
    SELECT 1 FROM pending_run_interactions p WHERE p.run_id = runs.run_id AND p.stream_id = runs.stream_id
  )) = CAST(sqlc.arg(has_pending) AS INTEGER);

-- name: ListPendingRunInteractions :many
SELECT summary_proto FROM pending_run_interactions WHERE run_id = ? AND stream_id = ?
ORDER BY seq, request_id LIMIT sqlc.arg(row_limit);

-- name: GetRunInteractionPolicy :one
SELECT interaction_policy_proto
FROM runs
WHERE run_id = ? AND stream_id = ?;

-- name: UpdateRunInteractionPolicy :execrows
UPDATE runs
SET interaction_policy_proto = sqlc.arg(interaction_policy_proto), updated_at = sqlc.arg(updated_at)
WHERE run_id = sqlc.arg(run_id) AND stream_id = sqlc.arg(stream_id);
