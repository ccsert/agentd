-- SQLite WAL state schema for agentd (per-profile isolated state.db).

CREATE TABLE IF NOT EXISTS machine_state (
    profile_name TEXT PRIMARY KEY,
    machine_id TEXT NOT NULL,
    control_plane_endpoint TEXT NOT NULL DEFAULT '',
    registered_at TEXT NOT NULL,
    updated_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS runs (
    run_id TEXT PRIMARY KEY,
    session_id TEXT NOT NULL,
    runtime_id TEXT NOT NULL,
    stream_id TEXT NOT NULL,
    lease_epoch INTEGER NOT NULL DEFAULT 0,
    state TEXT NOT NULL,
    cleanup_state TEXT NOT NULL DEFAULT 'unspecified',
    native_session_handle TEXT NOT NULL DEFAULT '',
    workdir TEXT NOT NULL DEFAULT '',
    started_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    completed_at TEXT
);

CREATE INDEX IF NOT EXISTS idx_runs_state ON runs (state);
CREATE INDEX IF NOT EXISTS idx_runs_session_id ON runs (session_id);

CREATE TABLE IF NOT EXISTS event_streams (
    stream_id TEXT PRIMARY KEY,
    parent_stream_id TEXT NOT NULL DEFAULT '',
    run_id TEXT NOT NULL,
    session_id TEXT NOT NULL,
    latest_seq INTEGER NOT NULL DEFAULT 0,
    acked_seq INTEGER NOT NULL DEFAULT 0,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_event_streams_run_id ON event_streams (run_id);

CREATE TABLE IF NOT EXISTS event_wal (
    stream_id TEXT NOT NULL,
    seq INTEGER NOT NULL,
    run_id TEXT NOT NULL,
    session_id TEXT NOT NULL,
    observed_at TEXT NOT NULL,
    redacted INTEGER NOT NULL DEFAULT 0,
    payload_proto BLOB NOT NULL,
    PRIMARY KEY (stream_id, seq)
);

CREATE INDEX IF NOT EXISTS idx_event_wal_run_seq ON event_wal (run_id, seq);

CREATE TABLE IF NOT EXISTS terminal_outbox (
    run_id TEXT PRIMARY KEY,
    lease_epoch INTEGER NOT NULL,
    payload_proto BLOB NOT NULL,
    attempt_count INTEGER NOT NULL DEFAULT 0,
    status TEXT NOT NULL DEFAULT 'pending',
    last_error TEXT NOT NULL DEFAULT '',
    next_attempt_at TEXT NOT NULL,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_terminal_outbox_pending
    ON terminal_outbox (status, next_attempt_at);

CREATE TABLE IF NOT EXISTS command_dedup (
    command_id TEXT PRIMARY KEY,
    run_id TEXT NOT NULL,
    result_proto BLOB NOT NULL,
    processed_at TEXT NOT NULL
);
