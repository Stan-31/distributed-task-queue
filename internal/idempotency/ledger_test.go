package idempotency_test

import (
	"context"
	"database/sql"
	"path/filepath"
	"testing"
	"time"

	"github.com/Stan-31/distributed-task-queue/internal/idempotency"
	"github.com/Stan-31/distributed-task-queue/internal/storage/sqlite"
	"github.com/Stan-31/distributed-task-queue/pkg/queue"

	_ "modernc.org/sqlite"
)

func newTestLedger(t *testing.T) (*idempotency.Ledger, *sql.DB) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "idempotency.db")
	db, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatalf("sql.Open: %v", err)
	}
	t.Cleanup(func() { db.Close() })
	ledger, err := idempotency.NewLedger(context.Background(), db)
	if err != nil {
		t.Fatalf("NewLedger: %v", err)
	}
	return ledger, db
}

func TestReserve_FirstTimeNotCompleted(t *testing.T) {
	ledger, _ := newTestLedger(t)
	alreadyDone, err := ledger.Reserve(context.Background(), "key-1", 1, "lease-a")
	if err != nil {
		t.Fatalf("Reserve: %v", err)
	}
	if alreadyDone {
		t.Fatal("alreadyCompleted = true, want false for a brand-new key")
	}
}

func TestReserve_ReReservableWhileStillReserved(t *testing.T) {
	ledger, _ := newTestLedger(t)
	ctx := context.Background()
	if _, err := ledger.Reserve(ctx, "key-1", 1, "lease-a"); err != nil {
		t.Fatalf("first Reserve: %v", err)
	}
	alreadyDone, err := ledger.Reserve(ctx, "key-1", 1, "lease-b")
	if err != nil {
		t.Fatalf("second Reserve: %v", err)
	}
	if alreadyDone {
		t.Fatal("alreadyCompleted = true, want false (never completed)")
	}
}

func TestComplete_MarksCompletedAndReserveShortCircuits(t *testing.T) {
	ledger, _ := newTestLedger(t)
	ctx := context.Background()
	if _, err := ledger.Reserve(ctx, "key-1", 1, "lease-a"); err != nil {
		t.Fatalf("Reserve: %v", err)
	}
	if err := ledger.Complete(ctx, "key-1", []byte("ok")); err != nil {
		t.Fatalf("Complete: %v", err)
	}

	alreadyDone, err := ledger.Reserve(ctx, "key-1", 1, "lease-b")
	if err != nil {
		t.Fatalf("Reserve after Complete: %v", err)
	}
	if !alreadyDone {
		t.Fatal("alreadyCompleted = false, want true")
	}

	completed, err := ledger.Lookup(ctx, "key-1")
	if err != nil {
		t.Fatalf("Lookup: %v", err)
	}
	if !completed {
		t.Fatal("Lookup reported not completed")
	}
}

func TestComplete_DoubleCompleteIsNoOp(t *testing.T) {
	ledger, _ := newTestLedger(t)
	ctx := context.Background()
	if _, err := ledger.Reserve(ctx, "key-1", 1, "lease-a"); err != nil {
		t.Fatalf("Reserve: %v", err)
	}
	if err := ledger.Complete(ctx, "key-1", nil); err != nil {
		t.Fatalf("first Complete: %v", err)
	}
	if err := ledger.Complete(ctx, "key-1", nil); err != nil {
		t.Fatalf("second Complete: %v", err)
	}
}

func TestLookup_UnknownKey(t *testing.T) {
	completed, err := func() (bool, error) {
		ledger, _ := newTestLedger(t)
		return ledger.Lookup(context.Background(), "never-seen")
	}()
	if err != nil {
		t.Fatalf("Lookup: %v", err)
	}
	if completed {
		t.Fatal("Lookup reported completed for a key that was never reserved")
	}
}

func TestSideEffects_ApplyIsIdempotent(t *testing.T) {
	_, db := newTestLedger(t)
	effects := idempotency.NewSideEffects(db)
	ctx := context.Background()

	applied, err := effects.Apply(ctx, "key-1", 1, []byte("payload"), "worker-a", "lease-a")
	if err != nil {
		t.Fatalf("first Apply: %v", err)
	}
	if !applied {
		t.Fatal("first Apply reported applied=false, want true")
	}

	applied, err = effects.Apply(ctx, "key-1", 1, []byte("payload"), "worker-b", "lease-b")
	if err != nil {
		t.Fatalf("second Apply: %v", err)
	}
	if applied {
		t.Fatal("second Apply reported applied=true, want false")
	}

	count, err := effects.Count(ctx, "key-1")
	if err != nil {
		t.Fatalf("Count: %v", err)
	}
	if count != 1 {
		t.Fatalf("Count = %d, want 1", count)
	}
}

func TestGuard_SkipsEffectWhenAlreadyCompleted(t *testing.T) {
	ledger, _ := newTestLedger(t)
	ctx := context.Background()

	calls := 0
	doEffect := func(ctx context.Context) ([]byte, error) {
		calls++
		return nil, nil
	}

	if err := idempotency.Guard(ctx, ledger, "key-1", 1, "lease-a", doEffect); err != nil {
		t.Fatalf("first Guard: %v", err)
	}
	if calls != 1 {
		t.Fatalf("calls after first Guard = %d, want 1", calls)
	}

	if err := idempotency.Guard(ctx, ledger, "key-1", 1, "lease-b", doEffect); err != nil {
		t.Fatalf("second Guard: %v", err)
	}
	if calls != 1 {
		t.Fatalf("calls after second Guard = %d, want 1 (already completed, effect must not rerun)", calls)
	}
}

// TestHardWindow_CrashBetweenSideEffectAndComplete simulates failure mode
// #3 from docs/failure-modes.md without an actual process kill: a first
// attempt applies the side effect but is cut off before recording
// completion, so a second attempt legitimately believes the work still
// needs doing and redoes it. What has to hold regardless is that the
// ground-truth side_effects table never ends up with more than one row.
func TestHardWindow_CrashBetweenSideEffectAndComplete(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "queue.db")

	store, err := sqlite.Open(path)
	if err != nil {
		t.Fatalf("sqlite.Open: %v", err)
	}
	defer store.Close()

	ledger, err := idempotency.NewLedger(ctx, store.DB())
	if err != nil {
		t.Fatalf("NewLedger: %v", err)
	}
	sideEffects := idempotency.NewSideEffects(store.DB())

	task, err := store.Enqueue(ctx, []byte("payload"), queue.EnqueueOptions{IdempotencyKey: "order-42"})
	if err != nil {
		t.Fatalf("Enqueue: %v", err)
	}

	// Attempt 1: claim, reserve, apply the side effect — then "crash".
	// No Complete, no Ack.
	claim1, err := store.Claim(ctx, "", 50*time.Millisecond)
	if err != nil {
		t.Fatalf("first Claim: %v", err)
	}
	if alreadyDone, err := ledger.Reserve(ctx, task.IdempotencyKey, int64(claim1.ID), string(claim1.LeaseID)); err != nil {
		t.Fatalf("first Reserve: %v", err)
	} else if alreadyDone {
		t.Fatal("first Reserve reported alreadyCompleted, want false")
	}
	applied, err := sideEffects.Apply(ctx, task.IdempotencyKey, int64(claim1.ID), task.Payload, "worker-1", string(claim1.LeaseID))
	if err != nil {
		t.Fatalf("first Apply: %v", err)
	}
	if !applied {
		t.Fatal("first Apply reported applied=false, want true")
	}

	// The lease expires; a second attempt reclaims the same task.
	time.Sleep(70 * time.Millisecond)
	claim2, err := store.Claim(ctx, "", 5*time.Second)
	if err != nil {
		t.Fatalf("second Claim: %v", err)
	}
	if claim2.ID != claim1.ID {
		t.Fatalf("second claim ID = %v, want %v", claim2.ID, claim1.ID)
	}
	if claim2.LeaseID == claim1.LeaseID {
		t.Fatal("second claim reused the first lease ID")
	}

	// The ledger never learned attempt 1 finished, so it correctly says
	// "not yet completed" — attempt 2 will redo the side effect.
	alreadyDone, err := ledger.Reserve(ctx, task.IdempotencyKey, int64(claim2.ID), string(claim2.LeaseID))
	if err != nil {
		t.Fatalf("second Reserve: %v", err)
	}
	if alreadyDone {
		t.Fatal("second Reserve reported alreadyCompleted, want false (Complete was never called on attempt 1)")
	}

	// This is where the real guarantee lives: side_effects' own UNIQUE key
	// makes the redo a no-op, regardless of the ledger's stale state.
	applied, err = sideEffects.Apply(ctx, task.IdempotencyKey, int64(claim2.ID), task.Payload, "worker-2", string(claim2.LeaseID))
	if err != nil {
		t.Fatalf("second Apply: %v", err)
	}
	if applied {
		t.Fatal("second Apply reported applied=true, want false (effect already landed)")
	}

	if err := ledger.Complete(ctx, task.IdempotencyKey, nil); err != nil {
		t.Fatalf("Complete: %v", err)
	}
	if err := store.Ack(ctx, claim2.ID, claim2.LeaseID); err != nil {
		t.Fatalf("Ack: %v", err)
	}

	count, err := sideEffects.Count(ctx, task.IdempotencyKey)
	if err != nil {
		t.Fatalf("Count: %v", err)
	}
	if count != 1 {
		t.Fatalf("side_effects count = %d, want exactly 1", count)
	}

	got, err := store.Get(ctx, task.ID)
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	if got.Status != queue.StatusCompleted {
		t.Fatalf("final status = %v, want %v", got.Status, queue.StatusCompleted)
	}
}
