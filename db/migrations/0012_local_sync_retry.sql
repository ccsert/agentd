-- Retry scheduling is independent of the run's business timestamps and ACKs.
ALTER TABLE run_hybrid_meta ADD COLUMN sync_retry_at TEXT NOT NULL DEFAULT '';
ALTER TABLE run_hybrid_meta ADD COLUMN sync_failures INTEGER NOT NULL DEFAULT 0 CHECK (sync_failures >= 0);

CREATE INDEX idx_pending_local_sync ON run_hybrid_meta (
    rtrim(CASE WHEN sync_retry_at = '' THEN updated_at ELSE sync_retry_at END, 'Z'), run_id
) WHERE origin = 'local' AND local_sync_mode != 'off' AND sync_revision > acked_sync_revision;
