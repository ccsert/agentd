-- Legacy rejection flags carry no reason. Preserve them and the WAL because
-- the original response may have denied permission to upload.
ALTER TABLE event_streams ADD COLUMN local_upload_rejection_reason TEXT NOT NULL DEFAULT '';
