// Package storetest is the behavioral contract every queue.Store
// implementation must satisfy, run identically against every backend.
package storetest

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/Stan-31/distributed-task-queue/pkg/queue"
)

// RunConformanceTests exercises the storage-agnostic contract. It
// deliberately avoids anything that requires controlling time precisely
// (exact lease-expiry boundaries, deterministic reclaim races) since not
// every backend can fake its clock — those live in backend-specific test
// files instead. Here, timing-sensitive behavior is proven with short real
// delays.
func RunConformanceTests(t *testing.T, newStore func(t *testing.T) queue.Store) {
	t.Helper()

	t.Run("EnqueueThenClaim", func(t *testing.T) {
		s := newStore(t)
		ctx := context.Background()
		enqueued, err := s.Enqueue(ctx, []byte("payload"), queue.EnqueueOptions{})
		if err != nil {
			t.Fatalf("Enqueue: %v", err)
		}
		claimed, err := s.Claim(ctx, "", 5*time.Second)
		if err != nil {
			t.Fatalf("Claim: %v", err)
		}
		if claimed.ID != enqueued.ID {
			t.Fatalf("claimed ID = %v, want %v", claimed.ID, enqueued.ID)
		}
		if claimed.Status != queue.StatusLeased {
			t.Fatalf("status = %v, want %v", claimed.Status, queue.StatusLeased)
		}
		if claimed.LeaseID == "" {
			t.Fatal("LeaseID is empty")
		}
		if claimed.AttemptCount != 1 {
			t.Fatalf("AttemptCount = %d, want 1", claimed.AttemptCount)
		}
		if !claimed.LeaseExpiresAt.After(time.Now()) {
			t.Fatal("LeaseExpiresAt is not in the future")
		}
	})

	t.Run("ClaimOnEmptyQueue", func(t *testing.T) {
		s := newStore(t)
		_, err := s.Claim(context.Background(), "", 5*time.Second)
		if !errors.Is(err, queue.ErrNoTasksAvailable) {
			t.Fatalf("err = %v, want ErrNoTasksAvailable", err)
		}
	})

	t.Run("ClaimRespectsAvailableAt", func(t *testing.T) {
		s := newStore(t)
		ctx := context.Background()
		const delay = 80 * time.Millisecond
		if _, err := s.Enqueue(ctx, []byte("payload"), queue.EnqueueOptions{Delay: delay}); err != nil {
			t.Fatalf("Enqueue: %v", err)
		}
		if _, err := s.Claim(ctx, "", 5*time.Second); !errors.Is(err, queue.ErrNoTasksAvailable) {
			t.Fatalf("early claim err = %v, want ErrNoTasksAvailable", err)
		}
		time.Sleep(delay + 60*time.Millisecond)
		if _, err := s.Claim(ctx, "", 5*time.Second); err != nil {
			t.Fatalf("claim after delay: %v", err)
		}
	})

	t.Run("AckMarksCompleted", func(t *testing.T) {
		s := newStore(t)
		ctx := context.Background()
		if _, err := s.Enqueue(ctx, []byte("payload"), queue.EnqueueOptions{}); err != nil {
			t.Fatalf("Enqueue: %v", err)
		}
		task, err := s.Claim(ctx, "", 5*time.Second)
		if err != nil {
			t.Fatalf("Claim: %v", err)
		}
		if err := s.Ack(ctx, task.ID, task.LeaseID); err != nil {
			t.Fatalf("Ack: %v", err)
		}
		if _, err := s.Claim(ctx, "", 5*time.Second); !errors.Is(err, queue.ErrNoTasksAvailable) {
			t.Fatalf("claim after ack err = %v, want ErrNoTasksAvailable", err)
		}
		got, err := s.Get(ctx, task.ID)
		if err != nil {
			t.Fatalf("Get: %v", err)
		}
		if got.Status != queue.StatusCompleted {
			t.Fatalf("status = %v, want %v", got.Status, queue.StatusCompleted)
		}
		if got.AckedAt == nil {
			t.Fatal("AckedAt is nil")
		}
	})

	t.Run("AckWithWrongLeaseIsFenced", func(t *testing.T) {
		s := newStore(t)
		ctx := context.Background()
		if _, err := s.Enqueue(ctx, []byte("payload"), queue.EnqueueOptions{}); err != nil {
			t.Fatalf("Enqueue: %v", err)
		}
		task, err := s.Claim(ctx, "", 5*time.Second)
		if err != nil {
			t.Fatalf("Claim: %v", err)
		}
		err = s.Ack(ctx, task.ID, queue.LeaseID("not-the-real-lease"))
		if !errors.Is(err, queue.ErrLeaseExpired) {
			t.Fatalf("err = %v, want ErrLeaseExpired", err)
		}
	})

	t.Run("DoubleAckFails", func(t *testing.T) {
		s := newStore(t)
		ctx := context.Background()
		if _, err := s.Enqueue(ctx, []byte("payload"), queue.EnqueueOptions{}); err != nil {
			t.Fatalf("Enqueue: %v", err)
		}
		task, err := s.Claim(ctx, "", 5*time.Second)
		if err != nil {
			t.Fatalf("Claim: %v", err)
		}
		if err := s.Ack(ctx, task.ID, task.LeaseID); err != nil {
			t.Fatalf("first Ack: %v", err)
		}
		if err := s.Ack(ctx, task.ID, task.LeaseID); !errors.Is(err, queue.ErrAlreadyAcked) {
			t.Fatalf("second Ack err = %v, want ErrAlreadyAcked", err)
		}
	})

	t.Run("ExtendPushesExpiryForward", func(t *testing.T) {
		s := newStore(t)
		ctx := context.Background()
		if _, err := s.Enqueue(ctx, []byte("payload"), queue.EnqueueOptions{}); err != nil {
			t.Fatalf("Enqueue: %v", err)
		}
		task, err := s.Claim(ctx, "", 200*time.Millisecond)
		if err != nil {
			t.Fatalf("Claim: %v", err)
		}
		if err := s.Extend(ctx, task.ID, task.LeaseID, 5*time.Second); err != nil {
			t.Fatalf("Extend: %v", err)
		}
		got, err := s.Get(ctx, task.ID)
		if err != nil {
			t.Fatalf("Get: %v", err)
		}
		if !got.LeaseExpiresAt.After(task.LeaseExpiresAt) {
			t.Fatalf("LeaseExpiresAt did not move forward: was %v, now %v", task.LeaseExpiresAt, got.LeaseExpiresAt)
		}
		if err := s.Extend(ctx, task.ID, queue.LeaseID("wrong"), 5*time.Second); !errors.Is(err, queue.ErrLeaseExpired) {
			t.Fatalf("Extend with wrong lease err = %v, want ErrLeaseExpired", err)
		}
	})

	t.Run("NackRequeuesWithBackoff", func(t *testing.T) {
		s := newStore(t)
		ctx := context.Background()
		if _, err := s.Enqueue(ctx, []byte("payload"), queue.EnqueueOptions{}); err != nil {
			t.Fatalf("Enqueue: %v", err)
		}
		task, err := s.Claim(ctx, "", 5*time.Second)
		if err != nil {
			t.Fatalf("Claim: %v", err)
		}
		const delay = 80 * time.Millisecond
		if err := s.Nack(ctx, task.ID, task.LeaseID, "boom", delay); err != nil {
			t.Fatalf("Nack: %v", err)
		}
		if _, err := s.Claim(ctx, "", 5*time.Second); !errors.Is(err, queue.ErrNoTasksAvailable) {
			t.Fatalf("claim right after nack err = %v, want ErrNoTasksAvailable", err)
		}
		time.Sleep(delay + 60*time.Millisecond)
		retried, err := s.Claim(ctx, "", 5*time.Second)
		if err != nil {
			t.Fatalf("claim after backoff: %v", err)
		}
		if retried.ID != task.ID {
			t.Fatalf("claimed ID = %v, want %v", retried.ID, task.ID)
		}
		if retried.LastError != "boom" {
			t.Fatalf("LastError = %q, want %q", retried.LastError, "boom")
		}
	})

	t.Run("ConcurrentClaimsNeverDoubleDeliver", func(t *testing.T) {
		s := newStore(t)
		ctx := context.Background()
		const numTasks = 20
		const numClaimers = 50

		for i := 0; i < numTasks; i++ {
			if _, err := s.Enqueue(ctx, []byte("payload"), queue.EnqueueOptions{}); err != nil {
				t.Fatalf("Enqueue: %v", err)
			}
		}

		var (
			wg      sync.WaitGroup
			mu      sync.Mutex
			claimed = make(map[queue.TaskID]int)
		)
		for i := 0; i < numClaimers; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				task, err := s.Claim(ctx, "", 5*time.Second)
				if err != nil {
					return
				}
				mu.Lock()
				claimed[task.ID]++
				mu.Unlock()
				_ = s.Ack(ctx, task.ID, task.LeaseID)
			}()
		}
		wg.Wait()

		if len(claimed) != numTasks {
			t.Fatalf("claimed %d distinct tasks, want %d", len(claimed), numTasks)
		}
		for id, count := range claimed {
			if count != 1 {
				t.Fatalf("task %v claimed %d times, want 1", id, count)
			}
		}
	})

	t.Run("DuplicateActiveIdempotencyKeyRejected", func(t *testing.T) {
		s := newStore(t)
		ctx := context.Background()
		opts := queue.EnqueueOptions{IdempotencyKey: "order-123"}
		if _, err := s.Enqueue(ctx, []byte("payload"), opts); err != nil {
			t.Fatalf("first Enqueue: %v", err)
		}
		if _, err := s.Enqueue(ctx, []byte("payload"), opts); !errors.Is(err, queue.ErrDuplicateIdempotencyKey) {
			t.Fatalf("err = %v, want ErrDuplicateIdempotencyKey", err)
		}
	})

	t.Run("PoisonPillDiesAfterExhaustingRetriesViaNack", func(t *testing.T) {
		s := newStore(t)
		ctx := context.Background()
		enqueued, err := s.Enqueue(ctx, []byte("payload"), queue.EnqueueOptions{MaxAttempts: 2})
		if err != nil {
			t.Fatalf("Enqueue: %v", err)
		}
		for i := 0; i < 2; i++ {
			task, err := s.Claim(ctx, "", 5*time.Second)
			if err != nil {
				t.Fatalf("Claim attempt %d: %v", i+1, err)
			}
			if err := s.Nack(ctx, task.ID, task.LeaseID, "boom", 0); err != nil {
				t.Fatalf("Nack attempt %d: %v", i+1, err)
			}
		}
		if _, err := s.Claim(ctx, "", 5*time.Second); !errors.Is(err, queue.ErrNoTasksAvailable) {
			t.Fatalf("claim after exhausting retries err = %v, want ErrNoTasksAvailable", err)
		}
		got, err := s.Get(ctx, enqueued.ID)
		if err != nil {
			t.Fatalf("Get: %v", err)
		}
		if got.Status != queue.StatusDead {
			t.Fatalf("status = %v, want %v", got.Status, queue.StatusDead)
		}
		if got.AttemptCount != 2 {
			t.Fatalf("AttemptCount = %d, want 2 (dying must not consume an extra attempt)", got.AttemptCount)
		}
	})

	t.Run("PoisonPillDiesAfterExhaustingRetriesViaRepeatedExpiry", func(t *testing.T) {
		s := newStore(t)
		ctx := context.Background()
		const visibility = 40 * time.Millisecond
		enqueued, err := s.Enqueue(ctx, []byte("payload"), queue.EnqueueOptions{MaxAttempts: 2})
		if err != nil {
			t.Fatalf("Enqueue: %v", err)
		}
		// Never Ack or Nack — simulates a worker that crashes mid-handler
		// every single time. attempt_count still climbs on each Claim, so
		// this must reach 'dead' with no explicit Nack ever happening.
		for i := 0; i < 2; i++ {
			if _, err := s.Claim(ctx, "", visibility); err != nil {
				t.Fatalf("Claim attempt %d: %v", i+1, err)
			}
			time.Sleep(visibility + 40*time.Millisecond)
		}
		if _, err := s.Claim(ctx, "", visibility); !errors.Is(err, queue.ErrNoTasksAvailable) {
			t.Fatalf("claim after exhausting retries err = %v, want ErrNoTasksAvailable", err)
		}
		got, err := s.Get(ctx, enqueued.ID)
		if err != nil {
			t.Fatalf("Get: %v", err)
		}
		if got.Status != queue.StatusDead {
			t.Fatalf("status = %v, want %v (never explicitly Nacked, must still die from repeated crash/expiry alone)", got.Status, queue.StatusDead)
		}
	})

	t.Run("ClaimSkipsExhaustedTaskAndDeliversNextOne", func(t *testing.T) {
		s := newStore(t)
		ctx := context.Background()
		poison, err := s.Enqueue(ctx, []byte("poison"), queue.EnqueueOptions{Priority: 10, MaxAttempts: 1})
		if err != nil {
			t.Fatalf("Enqueue poison: %v", err)
		}
		good, err := s.Enqueue(ctx, []byte("good"), queue.EnqueueOptions{Priority: 1})
		if err != nil {
			t.Fatalf("Enqueue good: %v", err)
		}

		task, err := s.Claim(ctx, "", 5*time.Second)
		if err != nil {
			t.Fatalf("Claim poison: %v", err)
		}
		if task.ID != poison.ID {
			t.Fatalf("claimed %v first, want the higher-priority poison task %v", task.ID, poison.ID)
		}
		if err := s.Nack(ctx, task.ID, task.LeaseID, "boom", 0); err != nil {
			t.Fatalf("Nack: %v", err)
		}

		// The poison task is still nominally the higher-priority candidate,
		// but it's exhausted — Claim must kill it and fall through to the
		// good one in this same call, not just report no tasks available.
		next, err := s.Claim(ctx, "", 5*time.Second)
		if err != nil {
			t.Fatalf("Claim after poison exhausted: %v", err)
		}
		if next.ID != good.ID {
			t.Fatalf("claimed %v, want the good task %v (poison task should have been skipped, not blocked the queue)", next.ID, good.ID)
		}

		dead, err := s.Get(ctx, poison.ID)
		if err != nil {
			t.Fatalf("Get poison: %v", err)
		}
		if dead.Status != queue.StatusDead {
			t.Fatalf("poison task status = %v, want %v", dead.Status, queue.StatusDead)
		}
	})
}
