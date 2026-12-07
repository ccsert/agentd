CREATE TABLE IF NOT EXISTS run_hybrid_meta (
    run_id TEXT PRIMARY KEY REFERENCES runs (run_id),
    origin TEXT NOT NULL DEFAULT 'local',
    collaboration_mode TEXT NOT NULL DEFAULT 'local_only',
    local_sync_mode TEXT NOT NULL DEFAULT 'off',
    model TEXT NOT NULL DEFAULT '',
    workspace_summary_proto BLOB,
    correlation_ref_json TEXT NOT NULL DEFAULT '{}',
    metadata_json TEXT NOT NULL DEFAULT '{}',
    final_summary TEXT NOT NULL DEFAULT '',
    sync_revision INTEGER NOT NULL DEFAULT 0,
    acked_sync_revision INTEGER NOT NULL DEFAULT 0,
    updated_at TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_run_hybrid_meta_pending
    ON run_hybrid_meta (updated_at, run_id)
    WHERE origin = 'local' AND local_sync_mode != 'off' AND sync_revision > acked_sync_revision;

-- UTC timestamps are stored as RFC3339Nano with optional fractional seconds.
-- Remove the trailing Z to keep whole and fractional seconds in time order.
CREATE INDEX IF NOT EXISTS idx_runs_started_page
    ON runs (rtrim(started_at, 'Z') DESC, run_id DESC);

CREATE TABLE IF NOT EXISTS capability_bundles (
    profile_name TEXT PRIMARY KEY,
    bundle_version TEXT NOT NULL,
    payload_proto BLOB NOT NULL,
    updated_at TEXT NOT NULL
);
