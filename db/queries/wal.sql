-- name: UpsertMachineState :exec
INSERT INTO machine_state (
    profile_name, machine_id, control_plane_endpoint, registered_at, updated_at
) VALUES (?, ?, ?, ?, ?)
ON CONFLICT(profile_name) DO UPDATE SET
    machine_id = excluded.machine_id,
    control_plane_endpoint = excluded.control_plane_endpoint,
    updated_at = excluded.updated_at;

-- name: GetMachineState :one
SELECT profile_name, machine_id, control_plane_endpoint, registered_at, updated_at
FROM machine_state
WHERE profile_name = ?;

-- name: UpsertRun :exec
INSERT INTO runs (
    run_id, session_id, runtime_id, stream_id, lease_epoch,
    state, cleanup_state, native_session_handle, workdir,
    started_at, updated_at, completed_at, interaction_policy_proto
) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
ON CONFLICT(run_id) DO UPDATE SET
    session_id = excluded.session_id,
    runtime_id = excluded.runtime_id,
    stream_id = excluded.stream_id,
    lease_epoch = excluded.lease_epoch,
    state = excluded.state,
    cleanup_state = excluded.cleanup_state,
    native_session_handle = CASE WHEN excluded.native_session_handle != '' THEN excluded.native_session_handle ELSE runs.native_session_handle END,
    workdir = CASE WHEN excluded.workdir != '' THEN excluded.workdir ELSE runs.workdir END,
    started_at = excluded.started_at,
    updated_at = excluded.updated_at,
    completed_at = excluded.completed_at,
    interaction_policy_proto = CASE WHEN runs.stream_id = excluded.stream_id
      THEN COALESCE(excluded.interaction_policy_proto, runs.interaction_policy_proto) ELSE excluded.interaction_policy_proto END
WHERE excluded.lease_epoch >= runs.lease_epoch;

-- name: GetRun :one
SELECT run_id, session_id, runtime_id, stream_id, lease_epoch,
       state, cleanup_state, native_session_handle, workdir,
       started_at, updated_at, completed_at, interaction_policy_proto
FROM runs
WHERE run_id = ?;

-- name: ListHeldRunIDs :many
SELECT run_id
FROM runs
WHERE state IN ('claimed', 'running', 'waiting_interaction')
ORDER BY started_at ASC
LIMIT ?;

-- name: ListLeasedRuns :many
SELECT run_id, lease_epoch
FROM runs
WHERE lease_epoch > 0 AND state IN ('claimed', 'running', 'waiting_interaction')
ORDER BY started_at ASC, run_id ASC
LIMIT ?;

-- name: ListInterruptedRuns :many
SELECT run_id, session_id, runtime_id, stream_id, lease_epoch,
       state, cleanup_state, native_session_handle, workdir,
       started_at, updated_at, completed_at, interaction_policy_proto
FROM runs
WHERE state IN ('claimed', 'running', 'waiting_interaction')
ORDER BY started_at ASC, run_id ASC
LIMIT ?;

-- name: ListInterruptedRunsAfter :many
SELECT run_id, session_id, runtime_id, stream_id, lease_epoch,
       state, cleanup_state, native_session_handle, workdir,
       started_at, updated_at, completed_at, interaction_policy_proto
FROM runs
WHERE state IN ('claimed', 'running', 'waiting_interaction')
  AND (started_at > ? OR (started_at = ? AND run_id > ?))
ORDER BY started_at ASC, run_id ASC
LIMIT ?;

-- name: UpdateRunLease :execrows
UPDATE runs SET lease_epoch = sqlc.arg(new_epoch)
WHERE run_id = sqlc.arg(run_id) AND lease_epoch = sqlc.arg(previous_epoch);

-- name: CreateEventStream :exec
INSERT INTO event_streams (
    stream_id, parent_stream_id, run_id, session_id, latest_seq, acked_seq, created_at, updated_at
) VALUES (sqlc.arg(stream_id), sqlc.arg(parent_stream_id), sqlc.arg(run_id), sqlc.arg(session_id),
          (SELECT COALESCE(MAX(seq), 0) FROM event_wal WHERE stream_id = sqlc.arg(stream_id)),
          0, sqlc.arg(created_at), sqlc.arg(updated_at))
ON CONFLICT(stream_id) DO NOTHING;

-- name: GetEventStream :one
SELECT stream_id, parent_stream_id, run_id, session_id, latest_seq, acked_seq, created_at, updated_at
FROM event_streams
WHERE stream_id = ?;

-- name: AppendEventWAL :execrows
INSERT INTO event_wal (
    stream_id, seq, run_id, session_id, observed_at, redacted, payload_proto
) VALUES (?, ?, ?, ?, ?, ?, ?)
ON CONFLICT(stream_id, seq) DO NOTHING;

-- name: AdvanceStreamLatestSeq :exec
UPDATE event_streams
SET latest_seq = CASE WHEN ? > latest_seq THEN ? ELSE latest_seq END,
    updated_at = ?
WHERE stream_id = ?;

-- name: AdvanceStreamAckedSeq :exec
UPDATE event_streams
SET acked_seq = MAX(acked_seq, MIN(CAST(sqlc.arg(acked_seq) AS INTEGER), latest_seq)),
    updated_at = sqlc.arg(updated_at)
WHERE stream_id = sqlc.arg(stream_id);

-- name: RetireRunStreams :exec
UPDATE event_streams
SET acked_seq = latest_seq, updated_at = ?
WHERE run_id = ?;

-- name: ListUnackedEventStreams :many
SELECT es.stream_id, es.run_id, es.session_id, es.latest_seq, es.acked_seq, r.lease_epoch
FROM event_streams es
JOIN runs r ON r.run_id = es.run_id
WHERE r.lease_epoch > 0 AND es.latest_seq > es.acked_seq
ORDER BY es.updated_at ASC, es.stream_id ASC
LIMIT ?;

-- name: ListEventsAfterSeq :many
SELECT stream_id, seq, run_id, session_id, observed_at, redacted, payload_proto
FROM event_wal
WHERE stream_id = ? AND seq > ?
ORDER BY seq ASC
LIMIT ?;

-- name: EnqueueTerminalOutbox :exec
INSERT INTO terminal_outbox (
    run_id, lease_epoch, payload_proto, attempt_count, status, last_error, next_attempt_at, created_at, updated_at
) VALUES (?, ?, ?, 0, 'pending', '', ?, ?, ?)
ON CONFLICT(run_id) DO UPDATE SET
    lease_epoch = excluded.lease_epoch,
    payload_proto = excluded.payload_proto,
    attempt_count = 0,
    status = 'pending',
    last_error = '',
    next_attempt_at = excluded.next_attempt_at,
    updated_at = excluded.updated_at
WHERE excluded.lease_epoch > terminal_outbox.lease_epoch;

-- name: ListPendingTerminalOutbox :many
SELECT run_id, lease_epoch, payload_proto, attempt_count, status, last_error, next_attempt_at, created_at, updated_at
FROM terminal_outbox
WHERE status = 'pending' AND julianday(next_attempt_at) <= julianday(CAST(sqlc.arg(due_at) AS TEXT))
ORDER BY next_attempt_at ASC
LIMIT sqlc.arg(row_limit);

-- name: ListReadyTerminalOutbox :many
SELECT t.run_id, t.lease_epoch, t.payload_proto, t.attempt_count, t.status, t.last_error,
       t.next_attempt_at, t.created_at, t.updated_at
FROM terminal_outbox t
WHERE t.status = 'pending' AND julianday(t.next_attempt_at) <= julianday(CAST(sqlc.arg(due_at) AS TEXT))
  AND NOT EXISTS (
    SELECT 1 FROM event_streams es
    WHERE es.run_id = t.run_id AND es.latest_seq > es.acked_seq
  )
ORDER BY t.next_attempt_at ASC, t.run_id ASC
LIMIT sqlc.arg(row_limit);

-- name: UpdatePendingTerminalLease :exec
UPDATE terminal_outbox
SET lease_epoch = sqlc.arg(new_epoch)
WHERE run_id = sqlc.arg(run_id) AND lease_epoch = sqlc.arg(previous_epoch) AND status = 'pending';

-- name: GetTerminalOutboxStatus :one
SELECT status
FROM terminal_outbox
WHERE run_id = ?;

-- name: MarkTerminalOutboxAcked :exec
UPDATE terminal_outbox
SET status = 'acked', updated_at = ?
WHERE run_id = ? AND status = 'pending';

-- name: QuarantinePendingTerminal :exec
UPDATE terminal_outbox
SET status = 'quarantined', last_error = 'lease fenced', updated_at = ?
WHERE run_id = ? AND status = 'pending' AND lease_epoch = ?;

-- name: RecordTerminalOutboxFailure :exec
UPDATE terminal_outbox
SET attempt_count = attempt_count + 1,
    status = ?,
    last_error = ?,
    next_attempt_at = ?,
    updated_at = ?
WHERE run_id = ? AND status = 'pending';

-- name: GetCommandDedup :one
SELECT command_id, run_id, result_proto, processed_at
FROM command_dedup
WHERE command_id = ?;

-- name: SaveCommandDedup :exec
INSERT INTO command_dedup (command_id, run_id, result_proto, processed_at)
VALUES (?, ?, ?, ?)
ON CONFLICT(command_id) DO NOTHING;
