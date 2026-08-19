package verify

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"

	"github.com/Stan-31/distributed-task-queue/internal/chaos"
	"github.com/Stan-31/distributed-task-queue/internal/chaoshook"
)

type taskRow struct {
	ID             int64
	Queue          string
	Status         string
	AttemptCount   int
	IdempotencyKey string
}

func queueFilterClause(queues []string, args *[]any) string {
	if len(queues) == 0 {
		return ""
	}
	placeholders := make([]string, len(queues))
	for i, q := range queues {
		placeholders[i] = "?"
		*args = append(*args, q)
	}
	return " AND queue_name IN (" + strings.Join(placeholders, ",") + ")"
}

func listTasks(ctx context.Context, db *sql.DB, queues []string) ([]taskRow, error) {
	args := []any{}
	query := `SELECT id, queue_name, status, attempt_count, idempotency_key FROM tasks WHERE 1=1` +
		queueFilterClause(queues, &args)

	rows, err := db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("verify: list tasks: %w", err)
	}
	defer rows.Close()

	var out []taskRow
	for rows.Next() {
		var t taskRow
		if err := rows.Scan(&t.ID, &t.Queue, &t.Status, &t.AttemptCount, &t.IdempotencyKey); err != nil {
			return nil, fmt.Errorf("verify: scan task: %w", err)
		}
		out = append(out, t)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("verify: list tasks: %w", err)
	}
	return out, nil
}

func getTask(ctx context.Context, db *sql.DB, id int64) (taskRow, error) {
	t := taskRow{ID: id}
	err := db.QueryRowContext(ctx, `SELECT queue_name, status, attempt_count, idempotency_key FROM tasks WHERE id=?`, id).
		Scan(&t.Queue, &t.Status, &t.AttemptCount, &t.IdempotencyKey)
	if err != nil {
		return taskRow{}, fmt.Errorf("lookup task %d: %w", id, err)
	}
	return t, nil
}

func sideEffectCount(ctx context.Context, db *sql.DB, key string) (int, error) {
	var n int
	if err := db.QueryRowContext(ctx, `SELECT COUNT(*) FROM side_effects WHERE idempotency_key=?`, key).Scan(&n); err != nil {
		return 0, fmt.Errorf("count side effects for %q: %w", key, err)
	}
	return n, nil
}

func ledgerStatus(ctx context.Context, db *sql.DB, key string) (string, error) {
	var status string
	err := db.QueryRowContext(ctx, `SELECT status FROM idempotency_ledger WHERE idempotency_key=?`, key).Scan(&status)
	if errors.Is(err, sql.ErrNoRows) {
		return "", nil
	}
	if err != nil {
		return "", fmt.Errorf("ledger status for %q: %w", key, err)
	}
	return status, nil
}

// deadLetterForTask returns the dead_letters row whose original_task_id is
// taskID, if any.
func deadLetterForTask(ctx context.Context, db *sql.DB, taskID int64) (id int64, replayedAt sql.NullInt64, found bool, err error) {
	row := db.QueryRowContext(ctx, `SELECT id, replayed_at FROM dead_letters WHERE original_task_id=?`, taskID)
	err = row.Scan(&id, &replayedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, sql.NullInt64{}, false, nil
	}
	if err != nil {
		return 0, sql.NullInt64{}, false, fmt.Errorf("dead letter lookup for task %d: %w", taskID, err)
	}
	return id, replayedAt, true, nil
}

// CheckNoDuplicateSideEffects confirms side_effects.idempotency_key's
// PRIMARY KEY actually held for every key — proving row 3/8 of
// docs/failure-modes.md (the constraint doing its job), not "finding"
// anything a healthy run wouldn't already guarantee.
func CheckNoDuplicateSideEffects(ctx context.Context, db *sql.DB) CheckResult {
	const name = "no-duplicate-side-effects"
	rows, err := db.QueryContext(ctx, `SELECT idempotency_key, COUNT(*) c FROM side_effects GROUP BY idempotency_key HAVING c > 1`)
	if err != nil {
		return CheckResult{Name: name, Detail: fmt.Sprintf("query failed: %v", err)}
	}
	defer rows.Close()

	var dups []string
	for rows.Next() {
		var key string
		var c int
		if err := rows.Scan(&key, &c); err != nil {
			return CheckResult{Name: name, Detail: fmt.Sprintf("scan failed: %v", err)}
		}
		dups = append(dups, fmt.Sprintf("%s (%d times)", key, c))
	}
	if len(dups) > 0 {
		return CheckResult{Name: name, Detail: "duplicate side effects: " + strings.Join(dups, ", ")}
	}
	return CheckResult{Name: name, Passed: true, Detail: "side_effects.idempotency_key held as PRIMARY KEY for every key"}
}

// CheckNoZombieLeased confirms nothing is stuck 'leased' with an expired
// lease — expected to be zero every time, since verify only ever runs
// after every worker process has exited (row 8 of docs/failure-modes.md).
func CheckNoZombieLeased(ctx context.Context, db *sql.DB, queues []string) CheckResult {
	const name = "no-zombie-leased"
	args := []any{}
	query := `SELECT COUNT(*) FROM tasks
		WHERE status='leased'
		AND lease_expires_at < CAST((julianday('now') - 2440587.5) * 86400000 AS INTEGER)` +
		queueFilterClause(queues, &args)

	var n int
	if err := db.QueryRowContext(ctx, query, args...).Scan(&n); err != nil {
		return CheckResult{Name: name, Detail: fmt.Sprintf("query failed: %v", err)}
	}
	if n > 0 {
		return CheckResult{Name: name, Detail: fmt.Sprintf("%d task(s) stuck 'leased' with an expired lease after settle time", n)}
	}
	return CheckResult{Name: name, Passed: true, Detail: "no tasks left in a stale leased state"}
}

// CheckEveryTaskResolves confirms every task ends either 'completed' with
// exactly one matching side_effects row, or 'dead' with a matching
// dead_letters row — chasing dlq.Replay's chain (via the chaos run's
// DecisionReplayed events, since dead_letters itself never records which
// new task a replay produced) to verify the replay resolved too.
func CheckEveryTaskResolves(ctx context.Context, db *sql.DB, events []chaos.Event, queues []string) CheckResult {
	const name = "every-task-resolves"
	tasks, err := listTasks(ctx, db, queues)
	if err != nil {
		return CheckResult{Name: name, Detail: err.Error()}
	}

	byID := make(map[int64]taskRow, len(tasks))
	for _, t := range tasks {
		byID[t.ID] = t
	}
	replayedTo := make(map[int64]int64) // dead-letter id -> the new task it produced
	for _, e := range events {
		if e.Decision == chaos.DecisionReplayed {
			replayedTo[e.RelatedID] = e.TaskID
		}
	}

	var problems []string
	for _, t := range tasks {
		if ok, detail := taskResolves(ctx, db, t, byID, replayedTo); !ok {
			problems = append(problems, fmt.Sprintf("task %d (%s): %s", t.ID, t.Queue, detail))
		}
	}
	if len(problems) > 0 {
		return CheckResult{Name: name, Detail: strings.Join(problems, "; ")}
	}
	return CheckResult{Name: name, Passed: true, Detail: fmt.Sprintf("%d task(s) each resolved to exactly-once completion or a chased dead-letter chain", len(tasks))}
}

func taskResolves(ctx context.Context, db *sql.DB, t taskRow, byID map[int64]taskRow, replayedTo map[int64]int64) (bool, string) {
	switch t.Status {
	case "completed":
		n, err := sideEffectCount(ctx, db, t.IdempotencyKey)
		if err != nil {
			return false, err.Error()
		}
		if n != 1 {
			return false, fmt.Sprintf("status completed but side_effects count = %d, want 1", n)
		}
		return true, ""
	case "dead":
		dlID, replayedAt, found, err := deadLetterForTask(ctx, db, t.ID)
		if err != nil {
			return false, err.Error()
		}
		if !found {
			return false, "status dead but no matching dead_letters row"
		}
		if !replayedAt.Valid {
			return true, "" // a terminal dead letter, never replayed — a legitimate leaf
		}
		newTaskID, ok := replayedTo[dlID]
		if !ok {
			return false, fmt.Sprintf("dead_letters row %d has replayed_at set but no replayed event links it to a new task", dlID)
		}
		newTask, ok := byID[newTaskID]
		if !ok {
			return false, fmt.Sprintf("replay produced task %d, which isn't among the queried tasks", newTaskID)
		}
		return taskResolves(ctx, db, newTask, byID, replayedTo) // chase the chain
	default:
		return false, fmt.Sprintf("status %q — every task should have settled to completed or dead by the time verify runs", t.Status)
	}
}

// CheckKillArtifacts cross-references every DecisionKilled event against
// the task it targeted, asserting the checkpoint-appropriate dangling-state
// artifact (or, for PostAck, its absence) is exactly what the final DB
// state shows. This is what actually distinguishes a PostSideEffect kill
// from a PostComplete kill — the two are DB-indistinguishable on their own
// (both leave one side_effects row despite attempt_count > 1); only the
// event's own checkpoint label says which window was really exercised.
func CheckKillArtifacts(ctx context.Context, db *sql.DB, events []chaos.Event) CheckResult {
	const name = "kill-artifacts"
	var problems []string
	checked := 0
	for _, e := range events {
		if e.Decision != chaos.DecisionKilled {
			continue
		}
		checked++
		t, err := getTask(ctx, db, e.TaskID)
		if err != nil {
			problems = append(problems, fmt.Sprintf("%s kill on task %d: %v", e.Checkpoint, e.TaskID, err))
			continue
		}
		if detail := checkpointArtifact(ctx, db, e.Checkpoint, t); detail != "" {
			problems = append(problems, fmt.Sprintf("%s kill on task %d: %s", e.Checkpoint, e.TaskID, detail))
		}
	}
	if len(problems) > 0 {
		return CheckResult{Name: name, Detail: strings.Join(problems, "; ")}
	}
	if checked == 0 {
		return CheckResult{Name: name, Passed: true, Detail: "no killed events in the log to check"}
	}
	return CheckResult{Name: name, Passed: true, Detail: fmt.Sprintf("%d kill(s) each produced the checkpoint-appropriate artifact", checked)}
}

// checkpointArtifact returns "" if t's final state matches what a kill at
// cp should have produced, or a description of the mismatch.
func checkpointArtifact(ctx context.Context, db *sql.DB, cp chaoshook.Checkpoint, t taskRow) string {
	switch cp {
	case chaoshook.PostClaim:
		if t.AttemptCount <= 1 {
			return fmt.Sprintf("attempt_count=%d, want >1 (should have been reclaimed and reprocessed)", t.AttemptCount)
		}
		return ""

	case chaoshook.PostReserve:
		if t.AttemptCount <= 1 {
			return fmt.Sprintf("attempt_count=%d, want >1", t.AttemptCount)
		}
		n, err := sideEffectCount(ctx, db, t.IdempotencyKey)
		if err != nil {
			return err.Error()
		}
		if n != 1 {
			return fmt.Sprintf("side_effects count=%d, want 1", n)
		}
		status, err := ledgerStatus(ctx, db, t.IdempotencyKey)
		if err != nil {
			return err.Error()
		}
		if status != "completed" {
			return fmt.Sprintf("ledger status=%q, want completed", status)
		}
		return ""

	case chaoshook.PostSideEffect, chaoshook.PostComplete:
		if t.AttemptCount <= 1 {
			return fmt.Sprintf("attempt_count=%d, want >1", t.AttemptCount)
		}
		n, err := sideEffectCount(ctx, db, t.IdempotencyKey)
		if err != nil {
			return err.Error()
		}
		if n != 1 {
			return fmt.Sprintf("side_effects count=%d, want exactly 1 despite the kill", n)
		}
		return ""

	case chaoshook.PostAck:
		// Inverted shape from the other four: a kill after a successful
		// Ack should cause nothing further to happen. Once a task is
		// 'completed', Claim can never pick it up again, so that status
		// alone is the proof there's no redelivery artifact to find.
		if t.Status != "completed" {
			return fmt.Sprintf("status=%q, want completed", t.Status)
		}
		return ""

	default:
		return fmt.Sprintf("unrecognized checkpoint %q", cp)
	}
}

// CoverageRequirement is what CheckCoverage demands actually happened in
// the run — a run that never injected a fault at a required checkpoint
// (or never ran the random/replay passes, when required) proves nothing
// about it, per the project's own explicit requirement.
type CoverageRequirement struct {
	Checkpoints []chaoshook.Checkpoint
	Random      bool
	Replay      bool
}

func CheckCoverage(events []chaos.Event, req CoverageRequirement) CheckResult {
	const name = "coverage"
	seen := map[chaoshook.Checkpoint]bool{}
	sawRandom, sawReplay := false, false
	for _, e := range events {
		switch e.Decision {
		case chaos.DecisionKilled:
			seen[e.Checkpoint] = true
		case chaos.DecisionRandomKill:
			sawRandom = true
		case chaos.DecisionReplayed:
			sawReplay = true
		}
	}

	var missing []string
	for _, cp := range req.Checkpoints {
		if !seen[cp] {
			missing = append(missing, string(cp))
		}
	}
	if req.Random && !sawRandom {
		missing = append(missing, "random")
	}
	if req.Replay && !sawReplay {
		missing = append(missing, "replay")
	}
	if len(missing) > 0 {
		return CheckResult{Name: name, Detail: "never observed: " + strings.Join(missing, ", ") + " — a run that never injected these proves nothing about them"}
	}
	return CheckResult{Name: name, Passed: true, Detail: "every required checkpoint (and random/replay, where required) was actually exercised"}
}
