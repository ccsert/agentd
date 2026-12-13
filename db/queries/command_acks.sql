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

-- name: RemoveCommandAck :exec
DELETE FROM command_ack_outbox
WHERE target = ? AND command_id = ? AND lease_epoch = ?;

-- name: RetryCommandAck :exec
UPDATE command_ack_outbox SET failures = failures + 1, next_attempt_ms = ?
WHERE target = ? AND command_id = ? AND lease_epoch = ?;
