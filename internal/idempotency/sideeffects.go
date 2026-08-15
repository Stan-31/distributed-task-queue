package idempotency

import (
	"context"
	"database/sql"
	"fmt"
)

// SideEffects simulates the idempotent external system a real handler would
// call out to (send an email, charge a card, ...). Apply is safe to call
// any number of times for the same key — only the first call actually
// records anything.
type SideEffects struct {
	db *sql.DB
}

func NewSideEffects(db *sql.DB) *SideEffects {
	return &SideEffects{db: db}
}

// Apply records idempotencyKey's effect. It reports applied=true only the
// first time it's called for a given key; later calls are safe no-ops.
func (e *SideEffects) Apply(ctx context.Context, idempotencyKey string, taskID int64, payload []byte, workerID, leaseID string) (applied bool, err error) {
	now, err := nowMillis(ctx, e.db)
	if err != nil {
		return false, err
	}
	res, err := e.db.ExecContext(ctx, `
		INSERT OR IGNORE INTO side_effects (idempotency_key, task_id, payload, applied_at, applied_by_worker, applied_by_lease)
		VALUES (?, ?, ?, ?, ?, ?)`,
		idempotencyKey, taskID, payload, now, workerID, leaseID)
	if err != nil {
		return false, fmt.Errorf("idempotency: apply side effect: %w", err)
	}
	n, _ := res.RowsAffected()
	return n == 1, nil
}

// Count returns how many times idempotencyKey's effect has actually landed
// — the ground truth a verifier checks against. It should never exceed 1.
func (e *SideEffects) Count(ctx context.Context, idempotencyKey string) (int, error) {
	var n int
	err := e.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM side_effects WHERE idempotency_key=?`, idempotencyKey).Scan(&n)
	if err != nil {
		return 0, fmt.Errorf("idempotency: count side effects: %w", err)
	}
	return n, nil
}
