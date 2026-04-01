BEGIN;

CREATE TABLE IF NOT EXISTS tasks (
    id         UUID    PRIMARY KEY,
    type       TEXT    NOT NULL CHECK (char_length(type) > 0),
    payload    JSONB   NOT NULL CHECK (jsonb_typeof(payload) = 'object'),
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_tasks_created_at ON tasks (created_at);
CREATE INDEX IF NOT EXISTS idx_tasks_type ON tasks (type);

CREATE TABLE IF NOT EXISTS task_status (
    id        BIGSERIAL   PRIMARY KEY,
    task_id   UUID        NOT NULL,
    status    SMALLINT    NOT NULL CHECK (status IN (0, 1, 2, 3)),
    timestamp TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    message   TEXT        NOT NULL DEFAULT ''
);

COMMIT;
