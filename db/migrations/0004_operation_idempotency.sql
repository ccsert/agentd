CREATE TABLE IF NOT EXISTS run_creation_keys (
    request_key TEXT PRIMARY KEY,
    request_fingerprint TEXT NOT NULL,
    run_id TEXT NOT NULL UNIQUE
);

CREATE TABLE IF NOT EXISTS workspace_merge_receipts (
    request_key TEXT PRIMARY KEY,
    request_fingerprint TEXT NOT NULL,
    response_proto BLOB NOT NULL
);
