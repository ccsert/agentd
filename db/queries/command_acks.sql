-- name: EnqueueCommandAck :exec
INSERT INTO command_ack_outbox (command_id, target, lease_epoch, next_attempt_ms)
VALUES (?, ?, ?, ?)
ON CONFLICT(command_id) DO NOTHING;

-- name: ListCommandAcks :many
SELECT o.command_id, o.lease_epoch, o.failures, c.result_proto, c.run_id
FROM command_ack_outbox AS o
JOIN command_dedup AS c ON c.command_id = o.command_id
WHERE o.target = sqlc.arg(target) AND o.next_attempt_ms <= sqlc.arg(now_ms)
ORDER BY o.next_attempt_ms, o.command_id
LIMIT sqlc.arg(row_limit);

-- name: RemoveCommandAck :execrows
DELETE FROM command_ack_outbox
WHERE target = ? AND command_id = ? AND lease_epoch = ?;

-- name: RetryCommandAck :exec
UPDATE command_ack_outbox SET failures = failures + 1, next_attempt_ms = ?
WHERE target = ? AND command_id = ? AND lease_epoch = ?;

-- name: SavePolledCommand :exec
INSERT INTO command_dedup (command_id, run_id, result_proto, processed_at, ack_target, ack_lease_epoch)
VALUES (?, ?, ?, ?, ?, ?);

-- name: GetCommandAck :one
SELECT c.ack_target, c.ack_lease_epoch, c.run_id, c.result_proto,
       CAST(COALESCE(o.failures, 0) AS INTEGER) AS failures
FROM command_dedup c
LEFT JOIN command_ack_outbox o ON o.command_id = c.command_id
WHERE c.command_id = ? AND c.ack_target <> '';

-- name: DeleteDeferredReceipt :exec
DELETE FROM command_dedup WHERE command_id = ? AND gc_pending = 1;
