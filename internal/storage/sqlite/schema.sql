CREATE TABLE IF NOT EXISTS tasks (
    id                INTEGER PRIMARY KEY AUTOINCREMENT,
    queue_name        TEXT    NOT NULL,
    payload           BLOB    NOT NULL,
    idempotency_key   TEXT    NOT NULL UNIQUE,
    status            TEXT    NOT NULL CHECK (status IN ('pending','leased','completed','dead')),
    priority          INTEGER NOT NULL DEFAULT 0,
    attempt_count     INTEGER NOT NULL DEFAULT 0,
    max_attempts      INTEGER NOT NULL DEFAULT 10,
    current_lease_id  TEXT,
    lease_expires_at  INTEGER,
    available_at      INTEGER NOT NULL,
    created_at        INTEGER NOT NULL,
    updated_at        INTEGER NOT NULL,
    acked_at          INTEGER,
    last_error        TEXT
);

CREATE INDEX IF NOT EXISTS idx_tasks_claimable ON tasks (queue_name, status, available_at, priority);
