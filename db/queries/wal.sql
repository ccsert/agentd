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
    started_at, updated_at, completed_at
) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
ON CONFLICT(run_id) DO UPDATE SET
    lease_epoch = CASE WHEN excluded.lease_epoch >= runs.lease_epoch THEN excluded.lease_epoch ELSE runs.lease_epoch END,
    state = excluded.state,
    cleanup_state = excluded.cleanup_state,
    native_session_handle = CASE WHEN excluded.native_session_handle != '' THEN excluded.native_session_handle ELSE runs.native_session_handle END,
    workdir = CASE WHEN excluded.workdir != '' THEN excluded.workdir ELSE runs.workdir END,
    updated_at = excluded.updated_at,
    completed_at = COALESCE(excluded.completed_at, runs.completed_at);

-- name: GetRun :one
SELECT run_id, session_id, runtime_id, stream_id, lease_epoch,
       state, cleanup_state, native_session_handle, workdir,
       started_at, updated_at, completed_at
FROM runs
WHERE run_id = ?;

-- name: ListHeldRunIDs :many
SELECT run_id
FROM runs
WHERE state IN ('claimed', 'running', 'waiting_interaction')
ORDER BY started_at ASC
LIMIT ?;

-- name: CreateEventStream :exec
INSERT INTO event_streams (
    stream_id, parent_stream_id, run_id, session_id, latest_seq, acked_seq, created_at, updated_at
) VALUES (?, ?, ?, ?, 0, 0, ?, ?)
ON CONFLICT(stream_id) DO NOTHING;

-- name: GetEventStream :one
SELECT stream_id, parent_stream_id, run_id, session_id, latest_seq, acked_seq, created_at, updated_at
FROM event_streams
WHERE stream_id = ?;

-- name: AppendEventWAL :exec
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
SET acked_seq = CASE WHEN ? > acked_seq THEN ? ELSE acked_seq END,
    updated_at = ?
WHERE stream_id = ?;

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
    status = 'pending',
    next_attempt_at = excluded.next_attempt_at,
    updated_at = excluded.updated_at;

-- name: ListPendingTerminalOutbox :many
SELECT run_id, lease_epoch, payload_proto, attempt_count, status, last_error, next_attempt_at, created_at, updated_at
FROM terminal_outbox
WHERE status = 'pending' AND next_attempt_at <= ?
ORDER BY next_attempt_at ASC
LIMIT ?;

-- name: MarkTerminalOutboxAcked :exec
UPDATE terminal_outbox
SET status = 'acked', updated_at = ?
WHERE run_id = ?;

-- name: RecordTerminalOutboxFailure :exec
UPDATE terminal_outbox
SET attempt_count = attempt_count + 1,
    status = ?,
    last_error = ?,
    next_attempt_at = ?,
    updated_at = ?
WHERE run_id = ?;

-- name: GetCommandDedup :one
SELECT command_id, run_id, result_proto, processed_at
FROM command_dedup
WHERE command_id = ?;

-- name: SaveCommandDedup :exec
INSERT INTO command_dedup (command_id, run_id, result_proto, processed_at)
VALUES (?, ?, ?, ?)
ON CONFLICT(command_id) DO NOTHING;
