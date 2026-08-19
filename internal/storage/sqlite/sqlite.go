// Package sqlite is a SQLite-backed queue.Store: the same contract as
// internal/storage/memory, but durable across restarts.
package sqlite

import (
	"context"
	"database/sql"
	_ "embed"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/Stan-31/distributed-task-queue/pkg/queue"

	_ "modernc.org/sqlite"
)

//go:embed schema.sql
var schemaSQL string

// nowMillisSQL computes milliseconds since the Unix epoch from SQLite's own
// clock, not Go's — every worker process reads the same file, so this is
// what keeps lease-expiry decisions immune to clock skew between processes.
const nowMillisSQL = `SELECT CAST((julianday('now') - 2440587.5) * 86400000 AS INTEGER)`

const taskColumns = `id, queue_name, payload, idempotency_key, status, priority,
	attempt_count, max_attempts, current_lease_id, lease_expires_at,
	available_at, created_at, updated_at, acked_at, last_error`

type Store struct {
	db *sql.DB
}

func Open(path string) (*Store, error) {
	db, err := sql.Open("sqlite", path)
	if err != nil {
		return nil, fmt.Errorf("sqlite: open %s: %w", path, err)
	}
	// SQLite allows only one writer at a time; pinning the pool to a single
	// connection avoids handing out a second connection that would just
	// block on the file lock anyway, and keeps PRAGMAs applied once.
	db.SetMaxOpenConns(1)
	db.SetMaxIdleConns(1)
	db.SetConnMaxLifetime(0)

	for _, pragma := range []string{
		// busy_timeout must be set first: it's the only one of these that's
		// purely local to this connection (touches no file), so it's always
		// safe to apply immediately — and doing so first gives every
		// subsequent statement on this connection its retry budget,
		// including journal_mode=WAL itself. That one *does* touch the
		// file, and when several processes cold-open the same brand-new
		// database within the same instant (as chaos scenarios spawning
		// several workers at once now do), it can transiently hit
		// SQLITE_BUSY ("database is locked"). With the old ordering that
		// PRAGMA ran with no busy_timeout active yet, so it failed
		// immediately instead of retrying — confirmed reproducible via
		// test/chaos's 3-worker spawn.
		"PRAGMA busy_timeout=5000",
		"PRAGMA journal_mode=WAL",
		"PRAGMA synchronous=NORMAL",
		"PRAGMA foreign_keys=ON",
	} {
		if _, err := db.Exec(pragma); err != nil {
			db.Close()
			return nil, fmt.Errorf("sqlite: %s: %w", pragma, err)
		}
	}
	if _, err := db.Exec(schemaSQL); err != nil {
		db.Close()
		return nil, fmt.Errorf("sqlite: apply schema: %w", err)
	}

	return &Store{db: db}, nil
}

func (s *Store) Close() error {
	return s.db.Close()
}

// DB exposes the underlying connection so co-located features (like the
// idempotency ledger) can share it instead of opening a second pool onto
// the same file.
func (s *Store) DB() *sql.DB {
	return s.db
}

var _ queue.Store = (*Store)(nil)

func normalizeQueue(name string) string {
	if name == "" {
		return queue.DefaultQueue
	}
	return name
}

func (s *Store) nowMillis(ctx context.Context) (int64, error) {
	var now int64
	if err := s.db.QueryRowContext(ctx, nowMillisSQL).Scan(&now); err != nil {
		return 0, fmt.Errorf("sqlite: now: %w", err)
	}
	return now, nil
}

type scanner interface {
	Scan(dest ...any) error
}

func scanTask(row scanner) (*queue.Task, error) {
	var (
		id             int64
		queueName      string
		status         string
		currentLeaseID sql.NullString
		leaseExpiresAt sql.NullInt64
		availableAt    int64
		createdAt      int64
		updatedAt      int64
		ackedAt        sql.NullInt64
		lastError      sql.NullString
		t              queue.Task
	)
	err := row.Scan(&id, &queueName, &t.Payload, &t.IdempotencyKey, &status,
		&t.Priority, &t.AttemptCount, &t.MaxAttempts, &currentLeaseID, &leaseExpiresAt,
		&availableAt, &createdAt, &updatedAt, &ackedAt, &lastError)
	if err != nil {
		return nil, err
	}

	t.ID = queue.TaskID(id)
	t.Queue = queueName
	t.Status = queue.Status(status)
	if currentLeaseID.Valid {
		t.LeaseID = queue.LeaseID(currentLeaseID.String)
	}
	if leaseExpiresAt.Valid {
		t.LeaseExpiresAt = time.UnixMilli(leaseExpiresAt.Int64)
	}
	t.AvailableAt = time.UnixMilli(availableAt)
	t.CreatedAt = time.UnixMilli(createdAt)
	t.UpdatedAt = time.UnixMilli(updatedAt)
	if ackedAt.Valid {
		ts := time.UnixMilli(ackedAt.Int64)
		t.AckedAt = &ts
	}
	if lastError.Valid {
		t.LastError = lastError.String
	}
	return &t, nil
}

func isUniqueConstraintErr(err error) bool {
	return err != nil && strings.Contains(err.Error(), "UNIQUE constraint failed")
}

func (s *Store) Enqueue(ctx context.Context, payload []byte, opts queue.EnqueueOptions) (*queue.Task, error) {
	idempotencyKey := opts.IdempotencyKey
	if idempotencyKey == "" {
		idempotencyKey = queue.NewID()
	}
	maxAttempts := opts.MaxAttempts
	if maxAttempts <= 0 {
		maxAttempts = 10
	}

	now, err := s.nowMillis(ctx)
	if err != nil {
		return nil, err
	}
	availableAt := now
	if opts.Delay > 0 {
		availableAt = now + opts.Delay.Milliseconds()
	}

	row := s.db.QueryRowContext(ctx, `
		INSERT INTO tasks (queue_name, payload, idempotency_key, status, priority, max_attempts, available_at, created_at, updated_at)
		VALUES (?, ?, ?, 'pending', ?, ?, ?, ?, ?)
		RETURNING `+taskColumns,
		normalizeQueue(opts.Queue), payload, idempotencyKey, opts.Priority, maxAttempts, availableAt, now, now)

	t, err := scanTask(row)
	if isUniqueConstraintErr(err) {
		return nil, queue.ErrDuplicateIdempotencyKey
	}
	if err != nil {
		return nil, fmt.Errorf("sqlite: enqueue: %w", err)
	}
	return t, nil
}

func (s *Store) Claim(ctx context.Context, queueName string, visibilityTimeout time.Duration) (*queue.Task, error) {
	queueName = normalizeQueue(queueName)
	// Loop rather than pick-once: a candidate that already exhausted its
	// max_attempts is killed (not leased) and excluded from the next pass,
	// so a poison pill at the front of the priority order doesn't block a
	// good task behind it from being delivered in this same Claim call.
	for {
		t, err := s.claimOnce(ctx, queueName, visibilityTimeout)
		if err != nil {
			return nil, err
		}
		if t.Status == queue.StatusDead {
			continue
		}
		return t, nil
	}
}

// claimOnce leases the single best claimable candidate, unless it's already
// exhausted its max_attempts — in which case, rather than handing it out
// for a retry it isn't entitled to, this atomically kills it instead
// (status='dead', a dead_letters row recorded) and returns that dead task
// so the caller's loop can try again. attempt_count is incremented on every
// Claim, not just explicit Nack, so this is also what catches a task that
// keeps crashing its worker before Nack is ever called.
func (s *Store) claimOnce(ctx context.Context, queueName string, visibilityTimeout time.Duration) (*queue.Task, error) {
	now, err := s.nowMillis(ctx)
	if err != nil {
		return nil, err
	}
	leaseID := queue.NewID()
	expiresAt := now + visibilityTimeout.Milliseconds()

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, fmt.Errorf("sqlite: claim: begin: %w", err)
	}
	defer tx.Rollback()

	row := tx.QueryRowContext(ctx, `
		UPDATE tasks
		SET
			status = CASE WHEN attempt_count >= max_attempts THEN 'dead' ELSE 'leased' END,
			current_lease_id = CASE WHEN attempt_count >= max_attempts THEN NULL ELSE ? END,
			lease_expires_at = CASE WHEN attempt_count >= max_attempts THEN NULL ELSE ? END,
			attempt_count = CASE WHEN attempt_count >= max_attempts THEN attempt_count ELSE attempt_count+1 END,
			updated_at = ?
		WHERE id = (
			SELECT id FROM tasks
			WHERE queue_name=?
			  AND ( (status='pending' AND available_at<=?)
			     OR (status='leased' AND lease_expires_at<=?) )
			ORDER BY priority DESC, available_at ASC, id ASC
			LIMIT 1
		)
		RETURNING `+taskColumns,
		leaseID, expiresAt, now, queueName, now, now)

	t, err := scanTask(row)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, queue.ErrNoTasksAvailable
	}
	if err != nil {
		return nil, fmt.Errorf("sqlite: claim: %w", err)
	}

	if t.Status == queue.StatusDead {
		if _, err := tx.ExecContext(ctx, `
			INSERT INTO dead_letters (original_task_id, queue_name, payload, idempotency_key, priority, attempt_count, max_attempts, last_error, died_at)
			VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)`,
			int64(t.ID), t.Queue, t.Payload, t.IdempotencyKey, t.Priority, t.AttemptCount, t.MaxAttempts, t.LastError, now); err != nil {
			return nil, fmt.Errorf("sqlite: claim: record dead letter: %w", err)
		}
	}

	if err := tx.Commit(); err != nil {
		return nil, fmt.Errorf("sqlite: claim: commit: %w", err)
	}
	return t, nil
}

// lookupFenceError determines why an Ack/Nack UPDATE affected zero rows:
// the task doesn't exist, it's already completed, or the caller no longer
// holds the current lease.
func (s *Store) lookupFenceError(ctx context.Context, taskID queue.TaskID, alreadyAckedOnComplete bool) error {
	var status string
	err := s.db.QueryRowContext(ctx, `SELECT status FROM tasks WHERE id=?`, int64(taskID)).Scan(&status)
	if errors.Is(err, sql.ErrNoRows) {
		return queue.ErrTaskNotFound
	}
	if err != nil {
		return fmt.Errorf("sqlite: lookup task: %w", err)
	}
	if alreadyAckedOnComplete && status == string(queue.StatusCompleted) {
		return queue.ErrAlreadyAcked
	}
	return queue.ErrLeaseExpired
}

func (s *Store) Ack(ctx context.Context, taskID queue.TaskID, leaseID queue.LeaseID) error {
	now, err := s.nowMillis(ctx)
	if err != nil {
		return err
	}
	res, err := s.db.ExecContext(ctx, `
		UPDATE tasks
		SET status='completed', acked_at=?, current_lease_id=NULL, lease_expires_at=NULL, updated_at=?
		WHERE id=? AND current_lease_id=? AND status='leased'`,
		now, now, int64(taskID), string(leaseID))
	if err != nil {
		return fmt.Errorf("sqlite: ack: %w", err)
	}
	if n, _ := res.RowsAffected(); n == 1 {
		return nil
	}
	return s.lookupFenceError(ctx, taskID, true)
}

func (s *Store) Nack(ctx context.Context, taskID queue.TaskID, leaseID queue.LeaseID, errMsg string, retryDelay time.Duration) error {
	now, err := s.nowMillis(ctx)
	if err != nil {
		return err
	}
	availableAt := now + retryDelay.Milliseconds()
	res, err := s.db.ExecContext(ctx, `
		UPDATE tasks
		SET status='pending', current_lease_id=NULL, lease_expires_at=NULL,
		    available_at=?, last_error=?, updated_at=?
		WHERE id=? AND current_lease_id=? AND status='leased'`,
		availableAt, errMsg, now, int64(taskID), string(leaseID))
	if err != nil {
		return fmt.Errorf("sqlite: nack: %w", err)
	}
	if n, _ := res.RowsAffected(); n == 1 {
		return nil
	}
	return s.lookupFenceError(ctx, taskID, true)
}

func (s *Store) Extend(ctx context.Context, taskID queue.TaskID, leaseID queue.LeaseID, visibilityTimeout time.Duration) error {
	now, err := s.nowMillis(ctx)
	if err != nil {
		return err
	}
	expiresAt := now + visibilityTimeout.Milliseconds()
	res, err := s.db.ExecContext(ctx, `
		UPDATE tasks SET lease_expires_at=?, updated_at=?
		WHERE id=? AND current_lease_id=? AND status='leased'`,
		expiresAt, now, int64(taskID), string(leaseID))
	if err != nil {
		return fmt.Errorf("sqlite: extend: %w", err)
	}
	if n, _ := res.RowsAffected(); n == 1 {
		return nil
	}
	return s.lookupFenceError(ctx, taskID, false)
}

func (s *Store) Get(ctx context.Context, taskID queue.TaskID) (*queue.Task, error) {
	row := s.db.QueryRowContext(ctx, `SELECT `+taskColumns+` FROM tasks WHERE id=?`, int64(taskID))
	t, err := scanTask(row)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, queue.ErrTaskNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("sqlite: get: %w", err)
	}
	return t, nil
}

func (s *Store) ReapExpired(ctx context.Context, queueName string) (int, error) {
	queueName = normalizeQueue(queueName)
	now, err := s.nowMillis(ctx)
	if err != nil {
		return 0, err
	}
	res, err := s.db.ExecContext(ctx, `
		UPDATE tasks SET status='pending', current_lease_id=NULL, lease_expires_at=NULL, updated_at=?
		WHERE queue_name=? AND status='leased' AND lease_expires_at<=?`,
		now, queueName, now)
	if err != nil {
		return 0, fmt.Errorf("sqlite: reap: %w", err)
	}
	n, _ := res.RowsAffected()
	return int(n), nil
}

func (s *Store) Len(ctx context.Context, queueName string) (pending, leased, completed, dead int, err error) {
	queueName = normalizeQueue(queueName)
	row := s.db.QueryRowContext(ctx, `
		SELECT
			COALESCE(SUM(CASE WHEN status='pending' THEN 1 ELSE 0 END), 0),
			COALESCE(SUM(CASE WHEN status='leased' THEN 1 ELSE 0 END), 0),
			COALESCE(SUM(CASE WHEN status='completed' THEN 1 ELSE 0 END), 0),
			COALESCE(SUM(CASE WHEN status='dead' THEN 1 ELSE 0 END), 0)
		FROM tasks WHERE queue_name=?`, queueName)
	if scanErr := row.Scan(&pending, &leased, &completed, &dead); scanErr != nil {
		return 0, 0, 0, 0, fmt.Errorf("sqlite: len: %w", scanErr)
	}
	return pending, leased, completed, dead, nil
}
