ALTER TABLE tasks
    ADD COLUMN content_hash VARCHAR(64) NOT NULL
        CHECK (content_hash ~ '^[0-9a-f]{64}$');