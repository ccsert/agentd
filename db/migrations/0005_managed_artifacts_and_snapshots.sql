CREATE TABLE IF NOT EXISTS managed_artifacts (
    artifact_id TEXT NOT NULL PRIMARY KEY,
    kind INTEGER NOT NULL,
    status INTEGER NOT NULL,
    run_id TEXT NOT NULL DEFAULT '',
    session_id TEXT NOT NULL DEFAULT '',
    driver TEXT NOT NULL DEFAULT '',
    path TEXT NOT NULL,
    managed BOOLEAN NOT NULL,
    size_bytes INTEGER NOT NULL DEFAULT 0,
    sha256 TEXT NOT NULL DEFAULT '',
    exists_on_disk BOOLEAN NOT NULL,
    created_at_ms INTEGER NOT NULL,
    updated_at_ms INTEGER NOT NULL,
    cleaned_at_ms INTEGER,
    metadata_json TEXT NOT NULL DEFAULT '{}'
);

CREATE INDEX IF NOT EXISTS idx_managed_artifacts_status_updated ON managed_artifacts (status, updated_at_ms);
CREATE INDEX IF NOT EXISTS idx_managed_artifacts_run ON managed_artifacts (run_id);
CREATE INDEX IF NOT EXISTS idx_managed_artifacts_path ON managed_artifacts (path);

CREATE TABLE IF NOT EXISTS workspace_snapshots (
    snapshot_id TEXT NOT NULL PRIMARY KEY,
    run_id TEXT NOT NULL DEFAULT '',
    session_id TEXT NOT NULL DEFAULT '',
    workspace_driver TEXT NOT NULL DEFAULT '',
    storage_driver TEXT NOT NULL,
    artifact_key TEXT NOT NULL DEFAULT '',
    artifact_uri TEXT NOT NULL,
    sha256 TEXT NOT NULL,
    size_bytes INTEGER NOT NULL,
    base_sha TEXT NOT NULL DEFAULT '',
    head_sha TEXT NOT NULL DEFAULT '',
    branch TEXT NOT NULL DEFAULT '',
    shadow_git BOOLEAN NOT NULL,
    has_uncommitted BOOLEAN NOT NULL,
    created_at_ms INTEGER NOT NULL,
    expires_at_ms INTEGER,
    metadata_json TEXT NOT NULL DEFAULT '{}'
);

CREATE INDEX IF NOT EXISTS idx_workspace_snapshots_run_created ON workspace_snapshots (run_id, created_at_ms);
CREATE INDEX IF NOT EXISTS idx_workspace_snapshots_expires ON workspace_snapshots (expires_at_ms);
