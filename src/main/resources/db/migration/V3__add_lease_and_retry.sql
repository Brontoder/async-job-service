ALTER TABLE tasks
    ADD COLUMN attempts      INTEGER     NOT NULL DEFAULT 0 CHECK (attempts >= 0),
    ADD COLUMN lease_until   TIMESTAMPTZ,
    ADD COLUMN next_retry_at TIMESTAMPTZ,
    ADD COLUMN last_error    TEXT;

ALTER TABLE tasks
    ADD CONSTRAINT tasks_lease_state
        CHECK (status <> 'IN_PROGRESS' OR lease_until IS NOT NULL);

CREATE INDEX idx_tasks_ready ON tasks (status, next_retry_at, id);