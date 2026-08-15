CREATE TABLE IF NOT EXISTS idempotency_ledger (
    idempotency_key TEXT    PRIMARY KEY,
    task_id         INTEGER NOT NULL,
    status          TEXT    NOT NULL CHECK (status IN ('reserved','completed')),
    lease_id        TEXT    NOT NULL,
    result          BLOB,
    reserved_at     INTEGER NOT NULL,
    completed_at    INTEGER
);

-- The ground-truth oracle simulating an idempotent external system. Its
-- UNIQUE key (idempotency_key is the primary key) is what actually makes
-- "at-least-once delivery, at-most-once effect" true, independent of
-- whatever the ledger above believes happened.
CREATE TABLE IF NOT EXISTS side_effects (
    idempotency_key   TEXT    PRIMARY KEY,
    task_id           INTEGER NOT NULL,
    payload           BLOB,
    applied_at        INTEGER NOT NULL,
    applied_by_worker TEXT    NOT NULL,
    applied_by_lease  TEXT    NOT NULL
);
