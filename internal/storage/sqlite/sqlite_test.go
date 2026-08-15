package sqlite_test

import (
	"context"
	"errors"
	"path/filepath"
	"testing"
	"time"

	"github.com/Stan-31/distributed-task-queue/internal/storage/sqlite"
	"github.com/Stan-31/distributed-task-queue/internal/storage/storetest"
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

func TestSQLiteStore_Conformance(t *testing.T) {
	storetest.RunConformanceTests(t, func(t *testing.T) queue.Store {
		return newTestStore(t)
	})
}

func TestSQLiteStore_SurvivesRestart(t *testing.T) {
	path := filepath.Join(t.TempDir(), "queue.db")
	ctx := context.Background()

	s1, err := sqlite.Open(path)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}

	enqueued, err := s1.Enqueue(ctx, []byte("payload"), queue.EnqueueOptions{})
	if err != nil {
		t.Fatalf("Enqueue: %v", err)
	}
	claimed, err := s1.Claim(ctx, "", 10*time.Second)
	if err != nil {
		t.Fatalf("Claim: %v", err)
	}
	if err := s1.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	s2, err := sqlite.Open(path)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer s2.Close()

	got, err := s2.Get(ctx, claimed.ID)
	if err != nil {
		t.Fatalf("Get after reopen: %v", err)
	}
	if got.ID != enqueued.ID {
		t.Fatalf("ID = %v, want %v", got.ID, enqueued.ID)
	}
	if got.Status != queue.StatusLeased {
		t.Fatalf("status = %v, want %v (outstanding lease should survive restart)", got.Status, queue.StatusLeased)
	}
	if got.LeaseID != claimed.LeaseID {
		t.Fatalf("LeaseID = %v, want %v", got.LeaseID, claimed.LeaseID)
	}
	if !got.LeaseExpiresAt.Equal(claimed.LeaseExpiresAt) {
		t.Fatalf("LeaseExpiresAt = %v, want %v", got.LeaseExpiresAt, claimed.LeaseExpiresAt)
	}

	// The lease is still outstanding and unexpired, so a fresh instance
	// reopening the same file must not be able to claim it again.
	if _, err := s2.Claim(ctx, "", 10*time.Second); !errors.Is(err, queue.ErrNoTasksAvailable) {
		t.Fatalf("claim after reopen err = %v, want ErrNoTasksAvailable", err)
	}
}

func TestSQLiteStore_AckedStateSurvivesRestart(t *testing.T) {
	path := filepath.Join(t.TempDir(), "queue.db")
	ctx := context.Background()

	s1, err := sqlite.Open(path)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	enqueued, err := s1.Enqueue(ctx, []byte("payload"), queue.EnqueueOptions{})
	if err != nil {
		t.Fatalf("Enqueue: %v", err)
	}
	claimed, err := s1.Claim(ctx, "", 10*time.Second)
	if err != nil {
		t.Fatalf("Claim: %v", err)
	}
	if err := s1.Ack(ctx, claimed.ID, claimed.LeaseID); err != nil {
		t.Fatalf("Ack: %v", err)
	}
	if err := s1.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	s2, err := sqlite.Open(path)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer s2.Close()

	got, err := s2.Get(ctx, enqueued.ID)
	if err != nil {
		t.Fatalf("Get after reopen: %v", err)
	}
	if got.Status != queue.StatusCompleted {
		t.Fatalf("status = %v, want %v", got.Status, queue.StatusCompleted)
	}
	if got.AckedAt == nil {
		t.Fatal("AckedAt is nil after reopen")
	}
}
