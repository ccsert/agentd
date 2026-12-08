-- name: ReserveRunCreationKey :exec
INSERT INTO run_creation_keys (request_key, request_fingerprint, run_id)
SELECT sqlc.arg(request_key), sqlc.arg(request_fingerprint), sqlc.arg(run_id)
WHERE NOT EXISTS (SELECT 1 FROM runs WHERE run_id = sqlc.arg(run_id))
ON CONFLICT DO NOTHING;

-- name: GetRunCreationKey :one
SELECT request_key, request_fingerprint, run_id FROM run_creation_keys WHERE request_key = ?;

-- name: DeleteRunCreationKey :exec
DELETE FROM run_creation_keys WHERE run_id = ?;

-- name: GetWorkspaceMergeReceipt :one
SELECT request_key, request_fingerprint, response_proto FROM workspace_merge_receipts WHERE request_key = ?;

-- name: SaveWorkspaceMergeReceipt :exec
INSERT INTO workspace_merge_receipts (request_key, request_fingerprint, response_proto)
VALUES (?, ?, ?);
