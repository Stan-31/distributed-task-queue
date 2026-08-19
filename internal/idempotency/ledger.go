// Package idempotency is the dedupe layer that closes the window between a
// side effect succeeding and the queue recording that it did: a Ledger
// gates whether a side effect needs to run at all, and SideEffects is the
// ground-truth store that guarantees at-most-once even when the ledger's
// own bookkeeping is caught mid-crash.
package idempotency

import (
	"context"
	"database/sql"
	_ "embed"
	"errors"
	"fmt"

	"github.com/Stan-31/distributed-task-queue/internal/chaoshook"
)

//go:embed schema.sql
var schemaSQL string

const nowMillisSQL = `SELECT CAST((julianday('now') - 2440587.5) * 86400000 AS INTEGER)`

func nowMillis(ctx context.Context, db *sql.DB) (int64, error) {
	var now int64
	if err := db.QueryRowContext(ctx, nowMillisSQL).Scan(&now); err != nil {
		return 0, fmt.Errorf("idempotency: now: %w", err)
	}
	return now, nil
}

// Ledger is the reservation gate a worker consults before running a task's
// side effect. It shares the queue's SQLite connection but owns its own
// tables.
type Ledger struct {
	db *sql.DB
}

func NewLedger(ctx context.Context, db *sql.DB) (*Ledger, error) {
	if _, err := db.ExecContext(ctx, schemaSQL); err != nil {
		return nil, fmt.Errorf("idempotency: apply schema: %w", err)
	}
	return &Ledger{db: db}, nil
}

// Reserve claims the right to run idempotencyKey's side effect under the
// given lease. If a completed reservation already exists, it reports
// alreadyCompleted=true and the caller should skip straight to acking the
// task. Otherwise it (re)claims the reservation for this lease — this is
// also what happens when a previous attempt reserved but never completed
// (it crashed in the window between the side effect and Complete): the
// reservation is simply retaken, and it's the side effect's own idempotent
// target, not this ledger, that keeps a redone effect safe.
func (l *Ledger) Reserve(ctx context.Context, idempotencyKey string, taskID int64, leaseID string) (alreadyCompleted bool, err error) {
	now, err := nowMillis(ctx, l.db)
	if err != nil {
		return false, err
	}
	var status string
	err = l.db.QueryRowContext(ctx, `
		INSERT INTO idempotency_ledger (idempotency_key, task_id, status, lease_id, reserved_at)
		VALUES (?, ?, 'reserved', ?, ?)
		ON CONFLICT(idempotency_key) DO UPDATE SET
			lease_id = excluded.lease_id,
			reserved_at = excluded.reserved_at
		WHERE status = 'reserved'
		RETURNING status`,
		idempotencyKey, taskID, leaseID, now).Scan(&status)
	if errors.Is(err, sql.ErrNoRows) {
		// The DO UPDATE's WHERE guard only blocks the write when the
		// existing row's status is 'completed' — that's the only way this
		// statement can end up returning zero rows.
		return true, nil
	}
	if err != nil {
		return false, fmt.Errorf("idempotency: reserve: %w", err)
	}
	return false, nil
}

// Complete marks idempotencyKey's side effect as done. A second call for
// the same key (from a fenced-out attempt that didn't know it lost the
// race) is a harmless no-op — the invariant this ledger protects doesn't
// depend on which attempt's Complete call wins.
func (l *Ledger) Complete(ctx context.Context, idempotencyKey string, result []byte) error {
	now, err := nowMillis(ctx, l.db)
	if err != nil {
		return err
	}
	res, err := l.db.ExecContext(ctx, `
		UPDATE idempotency_ledger SET status='completed', completed_at=?, result=?
		WHERE idempotency_key=? AND status='reserved'`,
		now, result, idempotencyKey)
	if err != nil {
		return fmt.Errorf("idempotency: complete: %w", err)
	}
	if n, _ := res.RowsAffected(); n == 1 {
		return nil
	}

	var status string
	err = l.db.QueryRowContext(ctx, `SELECT status FROM idempotency_ledger WHERE idempotency_key=?`, idempotencyKey).Scan(&status)
	if err != nil {
		return fmt.Errorf("idempotency: complete: lookup after no-op update: %w", err)
	}
	if status != "completed" {
		return fmt.Errorf("idempotency: complete: unexpected status %q for key %q", status, idempotencyKey)
	}
	return nil
}

func (l *Ledger) Lookup(ctx context.Context, idempotencyKey string) (completed bool, err error) {
	var status string
	err = l.db.QueryRowContext(ctx, `SELECT status FROM idempotency_ledger WHERE idempotency_key=?`, idempotencyKey).Scan(&status)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("idempotency: lookup: %w", err)
	}
	return status == "completed", nil
}

// guardConfig holds Guard's optional settings. hook defaults to a no-op so
// every existing caller that doesn't pass WithHook is unaffected.
type guardConfig struct {
	hook chaoshook.Hook
}

type GuardOption func(*guardConfig)

// WithHook wires a chaos instrumentation hook into Guard, fired at
// PostReserve, PostSideEffect, and PostComplete — the three checkpoints
// that sit inside this function's reserve/execute/complete sequence.
func WithHook(h chaoshook.Hook) GuardOption {
	return func(c *guardConfig) { c.hook = h }
}

// Guard runs doEffect under the reserve/execute/complete sequence: doEffect
// is skipped entirely if idempotencyKey was already completed by an earlier
// attempt, and its completion is durably recorded before Guard returns.
func Guard(ctx context.Context, ledger *Ledger, idempotencyKey string, taskID int64, leaseID string, doEffect func(ctx context.Context) ([]byte, error), opts ...GuardOption) error {
	cfg := guardConfig{hook: chaoshook.NoOp{}}
	for _, opt := range opts {
		opt(&cfg)
	}

	alreadyCompleted, err := ledger.Reserve(ctx, idempotencyKey, taskID, leaseID)
	if err != nil {
		return err
	}
	cfg.hook.Fire(ctx, chaoshook.PostReserve, taskID, leaseID)
	if alreadyCompleted {
		return nil
	}
	result, err := doEffect(ctx)
	if err != nil {
		return err
	}
	cfg.hook.Fire(ctx, chaoshook.PostSideEffect, taskID, leaseID)
	if err := ledger.Complete(ctx, idempotencyKey, result); err != nil {
		return err
	}
	cfg.hook.Fire(ctx, chaoshook.PostComplete, taskID, leaseID)
	return nil
}
