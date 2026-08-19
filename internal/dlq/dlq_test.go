package dlq_test

import (
	"context"
	"errors"
	"path/filepath"
	"testing"
	"time"

	"github.com/Stan-31/distributed-task-queue/internal/dlq"
	"github.com/Stan-31/distributed-task-queue/internal/storage/sqlite"
	"github.com/Stan-31/distributed-task-queue/pkg/queue"
)

func newTestStore(t *testing.T) *sqlite.Store {
	t.Helper()
	path := filepath.Join(t.TempDir(), "queue.db")
	s, err := sqlite.Open(path)
	if err != nil {
		t.Fatalf("sqlite.Open: %v", err)
	}
	t.Cleanup(func() { s.Close() })
	return s
}

// killTask claims and Nacks a task until it exhausts maxAttempts and Claim
// transitions it to 'dead', mirroring the poison-pill conformance tests in
// internal/storage/storetest.
func killTask(t *testing.T, ctx context.Context, store *sqlite.Store, maxAttempts int) *queue.Task {
	t.Helper()
	enqueued, err := store.Enqueue(ctx, []byte("do the thing"), queue.EnqueueOptions{MaxAttempts: maxAttempts})
	if err != nil {
		t.Fatalf("Enqueue: %v", err)
	}
	for i := 0; i < maxAttempts; i++ {
		task, err := store.Claim(ctx, "", 5*time.Second)
		if err != nil {
			t.Fatalf("Claim attempt %d: %v", i+1, err)
		}
		if err := store.Nack(ctx, task.ID, task.LeaseID, "boom", 0); err != nil {
			t.Fatalf("Nack attempt %d: %v", i+1, err)
		}
	}
	if _, err := store.Claim(ctx, "", 5*time.Second); !errors.Is(err, queue.ErrNoTasksAvailable) {
		t.Fatalf("claim after exhausting retries err = %v, want ErrNoTasksAvailable", err)
	}
	got, err := store.Get(ctx, enqueued.ID)
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	if got.Status != queue.StatusDead {
		t.Fatalf("status = %v, want %v (test setup didn't actually kill the task)", got.Status, queue.StatusDead)
	}
	return got
}

func TestList_ReturnsDeadLettersNewestFirst(t *testing.T) {
	ctx := context.Background()
	store := newTestStore(t)

	first := killTask(t, ctx, store, 1)
	time.Sleep(5 * time.Millisecond) // died_at has millisecond resolution; keep ordering unambiguous
	second := killTask(t, ctx, store, 1)

	lister := dlq.New(store.DB())
	got, err := lister.List(ctx, "", true)
	if err != nil {
		t.Fatalf("List: %v", err)
	}
	if len(got) != 2 {
		t.Fatalf("List returned %d entries, want 2", len(got))
	}
	if got[0].OriginalTaskID != second.ID || got[1].OriginalTaskID != first.ID {
		t.Fatalf("List order = [%v, %v], want newest first [%v, %v]", got[0].OriginalTaskID, got[1].OriginalTaskID, second.ID, first.ID)
	}
	if got[0].LastError != "boom" {
		t.Fatalf("LastError = %q, want %q", got[0].LastError, "boom")
	}
}

func TestList_ExcludesReplayedByDefault(t *testing.T) {
	ctx := context.Background()
	store := newTestStore(t)
	dead := killTask(t, ctx, store, 1)

	lister := dlq.New(store.DB())
	all, err := lister.List(ctx, "", true)
	if err != nil || len(all) != 1 {
		t.Fatalf("List before replay: %v entries=%d, want 1 entry no error", err, len(all))
	}

	if _, err := lister.Replay(ctx, store, all[0].ID); err != nil {
		t.Fatalf("Replay: %v", err)
	}

	unreplayed, err := lister.List(ctx, "", false)
	if err != nil {
		t.Fatalf("List after replay: %v", err)
	}
	if len(unreplayed) != 0 {
		t.Fatalf("List(includeReplayed=false) returned %d entries, want 0", len(unreplayed))
	}
	withReplayed, err := lister.List(ctx, "", true)
	if err != nil || len(withReplayed) != 1 {
		t.Fatalf("List(includeReplayed=true): %v entries=%d, want 1", err, len(withReplayed))
	}
	if withReplayed[0].ReplayedAt == nil {
		t.Fatal("ReplayedAt is nil after Replay")
	}
	_ = dead
}

func TestReplay_EnqueuesFreshTaskUnderNewIdempotencyKey(t *testing.T) {
	ctx := context.Background()
	store := newTestStore(t)
	dead := killTask(t, ctx, store, 1)

	lister := dlq.New(store.DB())
	got, err := lister.List(ctx, "", true)
	if err != nil || len(got) != 1 {
		t.Fatalf("List: %v entries=%d, want 1", err, len(got))
	}

	replayed, err := lister.Replay(ctx, store, got[0].ID)
	if err != nil {
		t.Fatalf("Replay: %v", err)
	}
	if replayed.IdempotencyKey == dead.IdempotencyKey {
		t.Fatal("replayed task reused the original idempotency key; want a fresh one")
	}
	if replayed.Status != queue.StatusPending {
		t.Fatalf("replayed task status = %v, want %v", replayed.Status, queue.StatusPending)
	}
	if string(replayed.Payload) != "do the thing" {
		t.Fatalf("replayed payload = %q, want %q", replayed.Payload, "do the thing")
	}

	claimed, err := store.Claim(ctx, "", 5*time.Second)
	if err != nil {
		t.Fatalf("Claim replayed task: %v", err)
	}
	if claimed.ID != replayed.ID {
		t.Fatalf("claimed %v, want the replayed task %v", claimed.ID, replayed.ID)
	}
}

func TestReplay_TwiceFails(t *testing.T) {
	ctx := context.Background()
	store := newTestStore(t)
	dead := killTask(t, ctx, store, 1)

	lister := dlq.New(store.DB())
	got, err := lister.List(ctx, "", true)
	if err != nil || len(got) != 1 {
		t.Fatalf("List: %v entries=%d", err, len(got))
	}
	dlID := got[0].ID

	if _, err := lister.Replay(ctx, store, dlID); err != nil {
		t.Fatalf("first Replay: %v", err)
	}
	if _, err := lister.Replay(ctx, store, dlID); !errors.Is(err, dlq.ErrAlreadyReplayed) {
		t.Fatalf("second Replay err = %v, want ErrAlreadyReplayed", err)
	}
	_ = dead
}

func TestGet_UnknownIDFails(t *testing.T) {
	ctx := context.Background()
	store := newTestStore(t)
	lister := dlq.New(store.DB())
	if _, err := lister.Get(ctx, 999); err == nil {
		t.Fatal("Get with unknown id: want an error, got nil")
	}
}
