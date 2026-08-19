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

-- A dead letter is written by Claim, in the same transaction as the tasks
-- row that exhausted its max_attempts flipping to 'dead' — one audit row
-- per death, independent of the (still-present) original tasks row, so a
-- future purge of old completed/dead task rows wouldn't lose DLQ history.
CREATE TABLE IF NOT EXISTS dead_letters (
    id                INTEGER PRIMARY KEY AUTOINCREMENT,
    original_task_id  INTEGER NOT NULL,
    queue_name        TEXT    NOT NULL,
    payload           BLOB,
    idempotency_key   TEXT    NOT NULL,
    priority          INTEGER NOT NULL,
    attempt_count     INTEGER NOT NULL,
    max_attempts      INTEGER NOT NULL,
    last_error        TEXT,
    died_at           INTEGER NOT NULL,
    replayed_at       INTEGER
);

CREATE INDEX IF NOT EXISTS idx_dead_letters_queue ON dead_letters (queue_name, died_at);
