package memory_test

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/Stan-31/distributed-task-queue/internal/storage/memory"
	"github.com/Stan-31/distributed-task-queue/internal/storage/storetest"
	"github.com/Stan-31/distributed-task-queue/pkg/queue"
)

func TestMemoryStore_Conformance(t *testing.T) {
	storetest.RunConformanceTests(t, func(t *testing.T) queue.Store {
		return memory.New()
	})
}

// fakeClock lets tests advance time deterministically instead of sleeping.
type fakeClock struct {
	mu  sync.Mutex
	now time.Time
}

func newFakeClock(start time.Time) *fakeClock {
	return &fakeClock{now: start}
}

func (c *fakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *fakeClock) Advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
}

func TestLeaseExpiry_ReclaimAfterTimeout(t *testing.T) {
	clock := newFakeClock(time.Now())
	s := memory.New(memory.WithClock(clock.Now))
	ctx := context.Background()

	if _, err := s.Enqueue(ctx, []byte("payload"), queue.EnqueueOptions{}); err != nil {
		t.Fatalf("Enqueue: %v", err)
	}
	first, err := s.Claim(ctx, "", 10*time.Second)
	if err != nil {
		t.Fatalf("first Claim: %v", err)
	}

	clock.Advance(11 * time.Second)

	second, err := s.Claim(ctx, "", 10*time.Second)
	if err != nil {
		t.Fatalf("second Claim: %v", err)
	}
	if second.ID != first.ID {
		t.Fatalf("second claim ID = %v, want %v", second.ID, first.ID)
	}
	if second.LeaseID == first.LeaseID {
		t.Fatal("LeaseID did not change on reclaim")
	}
	if second.AttemptCount != 2 {
		t.Fatalf("AttemptCount = %d, want 2", second.AttemptCount)
	}
}

func TestLeaseExpiry_BoundaryIsInclusive(t *testing.T) {
	clock := newFakeClock(time.Now())
	s := memory.New(memory.WithClock(clock.Now))
	ctx := context.Background()

	if _, err := s.Enqueue(ctx, []byte("payload"), queue.EnqueueOptions{}); err != nil {
		t.Fatalf("Enqueue: %v", err)
	}
	if _, err := s.Claim(ctx, "", 10*time.Second); err != nil {
		t.Fatalf("first Claim: %v", err)
	}

	clock.Advance(10*time.Second - time.Nanosecond)
	if _, err := s.Claim(ctx, "", 10*time.Second); !errors.Is(err, queue.ErrNoTasksAvailable) {
		t.Fatalf("claim 1ns before expiry err = %v, want ErrNoTasksAvailable", err)
	}

	clock.Advance(time.Nanosecond) // now == lease_expires_at exactly
	if _, err := s.Claim(ctx, "", 10*time.Second); err != nil {
		t.Fatalf("claim exactly at expiry: %v", err)
	}
}

func TestConcurrentClaimAndExpiry_ReclaimIsExclusive(t *testing.T) {
	clock := newFakeClock(time.Now())
	s := memory.New(memory.WithClock(clock.Now))
	ctx := context.Background()

	if _, err := s.Enqueue(ctx, []byte("payload"), queue.EnqueueOptions{}); err != nil {
		t.Fatalf("Enqueue: %v", err)
	}
	if _, err := s.Claim(ctx, "", 10*time.Second); err != nil {
		t.Fatalf("initial Claim: %v", err)
	}
	clock.Advance(11 * time.Second)

	const numClaimers = 50
	var (
		wg      sync.WaitGroup
		mu      sync.Mutex
		winners []queue.LeaseID
	)
	for i := 0; i < numClaimers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			task, err := s.Claim(ctx, "", 10*time.Second)
			if err != nil {
				return
			}
			mu.Lock()
			winners = append(winners, task.LeaseID)
			mu.Unlock()
		}()
	}
	wg.Wait()

	if len(winners) != 1 {
		t.Fatalf("winners = %d, want exactly 1 (got leases: %v)", len(winners), winners)
	}
}
