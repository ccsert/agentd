ALTER TABLE runs ADD COLUMN interaction_policy_proto BLOB;

CREATE TABLE pending_run_interactions (
    run_id TEXT NOT NULL REFERENCES runs(run_id) ON DELETE CASCADE,
    stream_id TEXT NOT NULL,
    request_id TEXT NOT NULL,
    seq INTEGER NOT NULL,
    summary_proto BLOB NOT NULL,
    PRIMARY KEY (run_id, stream_id, request_id)
);

CREATE INDEX pending_run_interactions_by_seq ON pending_run_interactions(run_id, stream_id, seq);
