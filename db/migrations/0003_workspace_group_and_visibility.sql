ALTER TABLE run_hybrid_meta ADD COLUMN workspace_group TEXT NOT NULL DEFAULT '';
ALTER TABLE run_hybrid_meta ADD COLUMN agent_visibility TEXT NOT NULL DEFAULT 'off';
CREATE INDEX IF NOT EXISTS idx_run_hybrid_meta_group
    ON run_hybrid_meta (workspace_group, updated_at DESC, run_id DESC)
    WHERE workspace_group != '';
