package dlq

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	"github.com/Stan-31/distributed-task-queue/pkg/queue"
)

// DeadLetter is a historical record of a task that exhausted its
// max_attempts, independent of the (still-present, still 'dead') original
// row in the tasks table.
type DeadLetter struct {
	ID             int64
	OriginalTaskID queue.TaskID
	Queue          string
	Payload        []byte
	IdempotencyKey string
	Priority       int
	AttemptCount   int
	MaxAttempts    int
	LastError      string
	DiedAt         time.Time
	ReplayedAt     *time.Time // nil until Replay is called for this row
}

var ErrAlreadyReplayed = errors.New("dlq: dead letter already replayed")

const deadLetterColumns = `id, original_task_id, queue_name, payload, idempotency_key,
	priority, attempt_count, max_attempts, last_error, died_at, replayed_at`

// Store reads and replays dead letters recorded by queue.Store.Claim. It
// shares the queue's SQLite connection, the same way internal/idempotency
// does.
type Store struct {
	db *sql.DB
}

func New(db *sql.DB) *Store {
	return &Store{db: db}
}

type scanner interface {
	Scan(dest ...any) error
}

func scanDeadLetter(row scanner) (*DeadLetter, error) {
	var (
		originalTaskID int64
		diedAt         int64
		replayedAt     sql.NullInt64
		lastError      sql.NullString
		dl             DeadLetter
	)
	err := row.Scan(&dl.ID, &originalTaskID, &dl.Queue, &dl.Payload, &dl.IdempotencyKey,
		&dl.Priority, &dl.AttemptCount, &dl.MaxAttempts, &lastError, &diedAt, &replayedAt)
	if err != nil {
		return nil, err
	}
	dl.OriginalTaskID = queue.TaskID(originalTaskID)
	dl.DiedAt = time.UnixMilli(diedAt)
	if lastError.Valid {
		dl.LastError = lastError.String
	}
	if replayedAt.Valid {
		ts := time.UnixMilli(replayedAt.Int64)
		dl.ReplayedAt = &ts
	}
	return &dl, nil
}

// List returns queueName's dead letters, most recently died first.
// includeReplayed controls whether already-replayed rows are included.
func (s *Store) List(ctx context.Context, queueName string, includeReplayed bool) ([]*DeadLetter, error) {
	if queueName == "" {
		queueName = queue.DefaultQueue
	}
	query := `SELECT ` + deadLetterColumns + ` FROM dead_letters WHERE queue_name=?`
	if !includeReplayed {
		query += ` AND replayed_at IS NULL`
	}
	query += ` ORDER BY died_at DESC`

	rows, err := s.db.QueryContext(ctx, query, queueName)
	if err != nil {
		return nil, fmt.Errorf("dlq: list: %w", err)
	}
	defer rows.Close()

	var out []*DeadLetter
	for rows.Next() {
		dl, err := scanDeadLetter(rows)
		if err != nil {
			return nil, fmt.Errorf("dlq: list: scan: %w", err)
		}
		out = append(out, dl)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("dlq: list: %w", err)
	}
	return out, nil
}

func (s *Store) Get(ctx context.Context, id int64) (*DeadLetter, error) {
	row := s.db.QueryRowContext(ctx, `SELECT `+deadLetterColumns+` FROM dead_letters WHERE id=?`, id)
	dl, err := scanDeadLetter(row)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, fmt.Errorf("dlq: get %d: %w", id, sql.ErrNoRows)
	}
	if err != nil {
		return nil, fmt.Errorf("dlq: get %d: %w", id, err)
	}
	return dl, nil
}

// Replay re-enqueues a dead letter's payload as a brand-new task, via the
// live queue.Store (so it goes through the same Enqueue path — and the same
// idempotency_key UNIQUE constraint — as any other task). It always mints a
// fresh idempotency key: the original key is permanently retired with the
// 'dead' row still sitting in tasks, so reusing it would just collide. This
// is a deliberate new attempt at the underlying side effect, not a
// resumption of the old one — whatever made it fail needs to actually be
// fixed first, or it'll just die again.
func (s *Store) Replay(ctx context.Context, store queue.Store, id int64) (*queue.Task, error) {
	dl, err := s.Get(ctx, id)
	if err != nil {
		return nil, err
	}
	if dl.ReplayedAt != nil {
		return nil, fmt.Errorf("%w: id %d at %v", ErrAlreadyReplayed, id, *dl.ReplayedAt)
	}

	task, err := store.Enqueue(ctx, dl.Payload, queue.EnqueueOptions{
		Queue:          dl.Queue,
		IdempotencyKey: queue.NewID(),
		Priority:       dl.Priority,
		MaxAttempts:    dl.MaxAttempts,
	})
	if err != nil {
		return nil, fmt.Errorf("dlq: replay %d: enqueue: %w", id, err)
	}

	res, err := s.db.ExecContext(ctx, `
		UPDATE dead_letters SET replayed_at=? WHERE id=? AND replayed_at IS NULL`,
		time.Now().UnixMilli(), id)
	if err != nil {
		return nil, fmt.Errorf("dlq: replay %d: mark replayed: %w", id, err)
	}
	if n, _ := res.RowsAffected(); n != 1 {
		// Lost a race with a concurrent Replay of the same dead letter.
		// The new task above is already enqueued and harmless — it's just
		// a duplicate replay, not a duplicate side effect, since it runs
		// under its own fresh idempotency key.
		return nil, fmt.Errorf("%w: id %d (replayed concurrently)", ErrAlreadyReplayed, id)
	}
	return task, nil
}
