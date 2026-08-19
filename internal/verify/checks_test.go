package verify

import (
	"context"
	"database/sql"
	"path/filepath"
	"testing"
	"time"

	"github.com/Stan-31/distributed-task-queue/internal/chaos"
	"github.com/Stan-31/distributed-task-queue/internal/chaoshook"
	"github.com/Stan-31/distributed-task-queue/internal/idempotency"
	"github.com/Stan-31/distributed-task-queue/internal/storage/sqlite"
)

// newFixtureDB opens a fresh SQLite file with the full schema (tasks/
// dead_letters from the queue store, idempotency_ledger/side_effects from
// the idempotency package) but no data — tests insert exactly the rows
// they need via raw SQL, since Store.Enqueue can't produce arbitrary
// statuses/attempt counts directly.
func newFixtureDB(t *testing.T) *sql.DB {
	t.Helper()
	dbPath := filepath.Join(t.TempDir(), "verify.db")
	store, err := sqlite.Open(dbPath)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() { store.Close() })
	if _, err := idempotency.NewLedger(context.Background(), store.DB()); err != nil {
		t.Fatalf("NewLedger (schema only): %v", err)
	}
	return store.DB()
}

func insertTask(t *testing.T, db *sql.DB, id int64, queueName, status, key string, attempts int, leaseExpiresAtMillis *int64) {
	t.Helper()
	now := time.Now().UnixMilli()
	var lease any
	if leaseExpiresAtMillis != nil {
		lease = *leaseExpiresAtMillis
	}
	if _, err := db.Exec(`
		INSERT INTO tasks (id, queue_name, payload, idempotency_key, status, attempt_count, max_attempts, lease_expires_at, available_at, created_at, updated_at)
		VALUES (?, ?, ?, ?, ?, ?, 10, ?, ?, ?, ?)`,
		id, queueName, []byte("payload"), key, status, attempts, lease, now, now, now); err != nil {
		t.Fatalf("insert task %d: %v", id, err)
	}
}

func insertSideEffect(t *testing.T, db *sql.DB, key string, taskID int64) {
	t.Helper()
	if _, err := db.Exec(`INSERT INTO side_effects (idempotency_key, task_id, applied_at, applied_by_worker, applied_by_lease) VALUES (?, ?, ?, 'w', 'l')`,
		key, taskID, time.Now().UnixMilli()); err != nil {
		t.Fatalf("insert side effect %s: %v", key, err)
	}
}

func insertLedger(t *testing.T, db *sql.DB, key string, taskID int64, status string) {
	t.Helper()
	now := time.Now().UnixMilli()
	if _, err := db.Exec(`INSERT INTO idempotency_ledger (idempotency_key, task_id, status, lease_id, reserved_at, completed_at) VALUES (?, ?, ?, 'l', ?, ?)`,
		key, taskID, status, now, now); err != nil {
		t.Fatalf("insert ledger %s: %v", key, err)
	}
}

func insertDeadLetter(t *testing.T, db *sql.DB, id, originalTaskID int64, queueName, key string, replayedAtMillis *int64) {
	t.Helper()
	var ra any
	if replayedAtMillis != nil {
		ra = *replayedAtMillis
	}
	if _, err := db.Exec(`
		INSERT INTO dead_letters (id, original_task_id, queue_name, idempotency_key, priority, attempt_count, max_attempts, died_at, replayed_at)
		VALUES (?, ?, ?, ?, 0, 10, 10, ?, ?)`,
		id, originalTaskID, queueName, key, time.Now().UnixMilli(), ra); err != nil {
		t.Fatalf("insert dead letter %d: %v", id, err)
	}
}

func TestCheckNoDuplicateSideEffects_PassesOnCleanFixture(t *testing.T) {
	db := newFixtureDB(t)
	insertSideEffect(t, db, "key-a", 1)
	insertSideEffect(t, db, "key-b", 2)

	res := CheckNoDuplicateSideEffects(context.Background(), db)
	if !res.Passed {
		t.Fatalf("expected pass, got: %s", res.Detail)
	}
}

func TestCheckNoZombieLeased(t *testing.T) {
	db := newFixtureDB(t)
	past := time.Now().Add(-time.Hour).UnixMilli()
	future := time.Now().Add(time.Hour).UnixMilli()

	insertTask(t, db, 1, "q1", "leased", "k1", 1, &past)    // zombie
	insertTask(t, db, 2, "q1", "leased", "k2", 1, &future)  // not expired
	insertTask(t, db, 3, "q1", "completed", "k3", 1, &past) // wrong status, ignored

	res := CheckNoZombieLeased(context.Background(), db, nil)
	if res.Passed {
		t.Fatal("expected failure: task 1 is a zombie")
	}

	// Fix it and confirm the check flips to passing.
	if _, err := db.Exec(`DELETE FROM tasks WHERE id=1`); err != nil {
		t.Fatalf("cleanup: %v", err)
	}
	res = CheckNoZombieLeased(context.Background(), db, nil)
	if !res.Passed {
		t.Fatalf("expected pass after removing the zombie, got: %s", res.Detail)
	}
}

func TestCheckEveryTaskResolves(t *testing.T) {
	db := newFixtureDB(t)

	// A clean completed task. (The "completed but no side effect landed"
	// failure case is covered separately, in
	// TestCheckEveryTaskResolves_CatchesMissingSideEffect — this test is
	// the happy path, every task here must actually resolve.)
	insertTask(t, db, 1, "q1", "completed", "k1", 1, nil)
	insertSideEffect(t, db, "k1", 1)

	// A terminal dead letter, never replayed — a legitimate leaf.
	insertTask(t, db, 3, "q1", "dead", "k3", 10, nil)
	insertDeadLetter(t, db, 100, 3, "q1", "k3", nil)

	// A replayed dead letter whose new task (id 4) resolves cleanly — the
	// chain the 7th scenario exists to exercise.
	insertTask(t, db, 5, "q1", "dead", "k5", 10, nil)
	replayedAt := time.Now().UnixMilli()
	insertDeadLetter(t, db, 101, 5, "q1", "k5", &replayedAt)
	insertTask(t, db, 4, "q1", "completed", "k4", 1, nil)
	insertSideEffect(t, db, "k4", 4)
	events := []chaos.Event{
		{Report: chaoshook.Report{TaskID: 4}, Decision: chaos.DecisionReplayed, RelatedID: 101},
	}

	res := CheckEveryTaskResolves(context.Background(), db, events, nil)
	if !res.Passed {
		t.Fatalf("expected pass, got: %s", res.Detail)
	}
}

func TestCheckEveryTaskResolves_CatchesMissingSideEffect(t *testing.T) {
	db := newFixtureDB(t)
	insertTask(t, db, 1, "q1", "completed", "k1", 3, nil) // no side_effects row

	res := CheckEveryTaskResolves(context.Background(), db, nil, nil)
	if res.Passed {
		t.Fatal("expected failure: completed task has no side_effects row")
	}
}

func TestCheckEveryTaskResolves_CatchesUnlinkedReplay(t *testing.T) {
	db := newFixtureDB(t)
	insertTask(t, db, 1, "q1", "dead", "k1", 10, nil)
	replayedAt := time.Now().UnixMilli()
	insertDeadLetter(t, db, 100, 1, "q1", "k1", &replayedAt)
	// No DecisionReplayed event links dead letter 100 to a new task.

	res := CheckEveryTaskResolves(context.Background(), db, nil, nil)
	if res.Passed {
		t.Fatal("expected failure: replayed_at is set but no event links it to a new task")
	}
}

func TestCheckEveryTaskResolves_CatchesUnsettledStatus(t *testing.T) {
	db := newFixtureDB(t)
	insertTask(t, db, 1, "q1", "pending", "k1", 0, nil)

	res := CheckEveryTaskResolves(context.Background(), db, nil, nil)
	if res.Passed {
		t.Fatal("expected failure: a pending task should have settled by verify time")
	}
}

func TestCheckKillArtifacts(t *testing.T) {
	db := newFixtureDB(t)

	// PostClaim kill: redelivered (attempt_count > 1) — should pass.
	insertTask(t, db, 1, "q1", "completed", "k1", 2, nil)
	// PostSideEffect kill: exactly one side effect despite redelivery.
	insertTask(t, db, 2, "q1", "completed", "k2", 2, nil)
	insertSideEffect(t, db, "k2", 2)
	// PostReserve kill: side effect landed once, ledger completed.
	insertTask(t, db, 3, "q1", "completed", "k3", 2, nil)
	insertSideEffect(t, db, "k3", 3)
	insertLedger(t, db, "k3", 3, "completed")
	// PostAck kill: completed, nothing further happened.
	insertTask(t, db, 4, "q1", "completed", "k4", 1, nil)

	events := []chaos.Event{
		{Report: chaoshook.Report{TaskID: 1, Checkpoint: chaoshook.PostClaim}, Decision: chaos.DecisionKilled},
		{Report: chaoshook.Report{TaskID: 2, Checkpoint: chaoshook.PostSideEffect}, Decision: chaos.DecisionKilled},
		{Report: chaoshook.Report{TaskID: 3, Checkpoint: chaoshook.PostReserve}, Decision: chaos.DecisionKilled},
		{Report: chaoshook.Report{TaskID: 4, Checkpoint: chaoshook.PostAck}, Decision: chaos.DecisionKilled},
		{Report: chaoshook.Report{TaskID: 999}, Decision: chaos.DecisionProceed}, // ignored, not a kill
	}

	res := CheckKillArtifacts(context.Background(), db, events)
	if !res.Passed {
		t.Fatalf("expected pass, got: %s", res.Detail)
	}
}

func TestCheckKillArtifacts_CatchesMissingRedelivery(t *testing.T) {
	db := newFixtureDB(t)
	insertTask(t, db, 1, "q1", "completed", "k1", 1, nil) // never redelivered

	events := []chaos.Event{
		{Report: chaoshook.Report{TaskID: 1, Checkpoint: chaoshook.PostClaim}, Decision: chaos.DecisionKilled},
	}
	res := CheckKillArtifacts(context.Background(), db, events)
	if res.Passed {
		t.Fatal("expected failure: PostClaim kill with attempt_count=1 proves nothing was reclaimed")
	}
}

func TestCheckKillArtifacts_PostAckMustBeCompleted(t *testing.T) {
	db := newFixtureDB(t)
	insertTask(t, db, 1, "q1", "leased", "k1", 1, nil)

	events := []chaos.Event{
		{Report: chaoshook.Report{TaskID: 1, Checkpoint: chaoshook.PostAck}, Decision: chaos.DecisionKilled},
	}
	res := CheckKillArtifacts(context.Background(), db, events)
	if res.Passed {
		t.Fatal("expected failure: a PostAck kill should always leave the task completed")
	}
}

func TestCheckKillArtifacts_NoKillsIsAVacuousPass(t *testing.T) {
	db := newFixtureDB(t)
	res := CheckKillArtifacts(context.Background(), db, nil)
	if !res.Passed {
		t.Fatalf("expected pass (nothing to check), got: %s", res.Detail)
	}
}

func TestCheckCoverage(t *testing.T) {
	full := []chaos.Event{
		{Report: chaoshook.Report{Checkpoint: chaoshook.PostClaim}, Decision: chaos.DecisionKilled},
		{Report: chaoshook.Report{Checkpoint: chaoshook.PostReserve}, Decision: chaos.DecisionKilled},
		{Report: chaoshook.Report{Checkpoint: chaoshook.PostSideEffect}, Decision: chaos.DecisionKilled},
		{Report: chaoshook.Report{Checkpoint: chaoshook.PostComplete}, Decision: chaos.DecisionKilled},
		{Report: chaoshook.Report{Checkpoint: chaoshook.PostAck}, Decision: chaos.DecisionKilled},
		{Decision: chaos.DecisionRandomKill},
		{Decision: chaos.DecisionReplayed},
	}
	req := CoverageRequirement{Checkpoints: chaos.AllCheckpoints, Random: true, Replay: true}

	if res := CheckCoverage(full, req); !res.Passed {
		t.Fatalf("expected pass on full coverage, got: %s", res.Detail)
	}

	missingOne := full[1:] // drop PostClaim
	if res := CheckCoverage(missingOne, req); res.Passed {
		t.Fatal("expected failure: PostClaim was never observed")
	}

	missingRandom := full[:len(full)-2] // drop random + replay
	if res := CheckCoverage(missingRandom, req); res.Passed {
		t.Fatal("expected failure: random and replay were never observed")
	}
}

func TestRunAll_AggregatesAllChecks(t *testing.T) {
	db := newFixtureDB(t)
	insertTask(t, db, 1, "q1", "completed", "k1", 1, nil)
	insertSideEffect(t, db, "k1", 1)

	report := RunAll(context.Background(), db, nil, Options{})
	if len(report.Results) != 5 {
		t.Fatalf("got %d results, want 5", len(report.Results))
	}
	// Coverage will fail (empty CoverageRequirement.Checkpoints is
	// trivially satisfied, but this fixture has no events at all) —
	// that's expected here; this test only checks aggregation shape, not
	// pass/fail of any one check.
	if report.String() == "" {
		t.Fatal("String() produced no output")
	}
}
