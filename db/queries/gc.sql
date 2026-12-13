-- name: ListExpiredTerminalRunIDs :many
SELECT r.run_id FROM runs r
WHERE r.completed_at IS NOT NULL AND julianday(r.completed_at) < julianday(sqlc.arg(cutoff))
  AND NOT EXISTS (SELECT 1 FROM terminal_outbox o WHERE o.run_id = r.run_id AND o.status = 'pending')
  AND NOT EXISTS (
      SELECT 1 FROM event_streams e WHERE e.run_id = r.run_id
        AND r.lease_epoch > 0 AND e.latest_seq > e.acked_seq
  )
  AND NOT EXISTS (
      SELECT 1 FROM run_hybrid_meta h WHERE h.run_id = r.run_id
        AND h.origin = 'local' AND h.local_sync_mode != 'off' AND h.sync_revision > h.acked_sync_revision
  )
  AND NOT EXISTS (
      SELECT 1 FROM run_hybrid_meta h
      JOIN event_streams e ON e.run_id = h.run_id
      WHERE h.run_id = r.run_id
        AND h.origin = 'local' AND h.local_sync_mode = 'full_redacted'
        AND e.latest_seq > e.acked_seq
        AND (e.local_upload_rejected = 0 OR e.local_upload_rejection_reason = '')
  )
ORDER BY r.completed_at, r.run_id LIMIT sqlc.arg(row_limit);

-- name: ListActiveWorkdirs :many
SELECT DISTINCT workdir FROM runs WHERE completed_at IS NULL AND workdir != ''
ORDER BY workdir LIMIT sqlc.arg(row_limit);

-- name: CountRunWAL :one
SELECT COUNT(*) FROM event_wal WHERE run_id = ?;

-- name: DeleteRunWAL :exec
DELETE FROM event_wal WHERE run_id = ?;

-- name: DeleteRunStreams :exec
DELETE FROM event_streams WHERE run_id = ?;

-- name: DeleteRunTerminalOutbox :exec
DELETE FROM terminal_outbox WHERE run_id = ?;

-- name: DeferPendingCommandReceipts :exec
UPDATE command_dedup SET gc_pending = 1
WHERE run_id = ? AND EXISTS (
    SELECT 1 FROM command_ack_outbox o WHERE o.command_id = command_dedup.command_id
);

-- name: DeleteRunCommandReceipts :exec
DELETE FROM command_dedup WHERE run_id = ? AND gc_pending = 0;

-- name: DeleteRunHybridMetadata :exec
DELETE FROM run_hybrid_meta WHERE run_id = ?;

-- name: DeleteExpiredRun :exec
DELETE FROM runs WHERE run_id = ?;
