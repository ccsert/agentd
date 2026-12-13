-- Keep only the locator and retry bookkeeping in the delivery queue.
-- Existing command receipts are historical, not candidates for replay.
CREATE TABLE command_ack_outbox (
    command_id TEXT PRIMARY KEY REFERENCES command_dedup(command_id) ON DELETE CASCADE,
    target TEXT NOT NULL CHECK (target <> ''),
    lease_epoch INTEGER NOT NULL CHECK (lease_epoch >= 0),
    failures INTEGER NOT NULL DEFAULT 0 CHECK (failures >= 0),
    next_attempt_ms INTEGER NOT NULL
);

CREATE INDEX command_ack_outbox_due ON command_ack_outbox (target, next_attempt_ms, command_id);
