-- Preserve the original polling binding for duplicate deliveries even after
-- settlement. Historical local and stream-only results have no binding.
ALTER TABLE command_dedup ADD COLUMN ack_target TEXT NOT NULL DEFAULT '';
ALTER TABLE command_dedup ADD COLUMN ack_lease_epoch INTEGER NOT NULL DEFAULT 0 CHECK (ack_lease_epoch >= 0);
ALTER TABLE command_dedup ADD COLUMN gc_pending INTEGER NOT NULL DEFAULT 0 CHECK (gc_pending IN (0, 1));

UPDATE command_dedup
SET ack_target = (SELECT target FROM command_ack_outbox WHERE command_id = command_dedup.command_id),
    ack_lease_epoch = (SELECT lease_epoch FROM command_ack_outbox WHERE command_id = command_dedup.command_id)
WHERE command_id IN (SELECT command_id FROM command_ack_outbox);

CREATE INDEX idx_command_dedup_run ON command_dedup (run_id);
