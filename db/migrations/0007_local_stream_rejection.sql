ALTER TABLE event_streams ADD COLUMN local_upload_rejected INTEGER NOT NULL DEFAULT 0
    CHECK (local_upload_rejected IN (0, 1));
