// Package memory is an in-memory queue.Store. A mutex serializes claim
// decisions, standing in for the atomic transaction a disk-backed Store
// uses instead.
package memory

import (
	"context"
	"sync"
	"time"

	"github.com/Stan-31/distributed-task-queue/pkg/queue"
)

// Clock is injectable so tests can advance time deterministically instead
// of sleeping.
type Clock func() time.Time

type Store struct {
	mu        sync.Mutex
	tasks     map[queue.TaskID]*queue.Task
	activeKey map[string]queue.TaskID // idempotency key -> task ID, only while pending/leased
	nextID    queue.TaskID
	now       Clock
}

type Option func(*Store)

func WithClock(c Clock) Option {
	return func(s *Store) { s.now = c }
}

func New(opts ...Option) *Store {
	s := &Store{
		tasks:     make(map[queue.TaskID]*queue.Task),
		activeKey: make(map[string]queue.TaskID),
		now:       time.Now,
	}
	for _, opt := range opts {
		opt(s)
	}
	return s
}

var _ queue.Store = (*Store)(nil)

func copyTask(t *queue.Task) *queue.Task {
	cp := *t
	if t.AckedAt != nil {
		ackedAt := *t.AckedAt
		cp.AckedAt = &ackedAt
	}
	if t.Payload != nil {
		cp.Payload = append([]byte(nil), t.Payload...)
	}
	return &cp
}

func normalizeQueue(name string) string {
	if name == "" {
		return queue.DefaultQueue
	}
	return name
}

func (s *Store) Enqueue(ctx context.Context, payload []byte, opts queue.EnqueueOptions) (*queue.Task, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	idempotencyKey := opts.IdempotencyKey
	if idempotencyKey == "" {
		idempotencyKey = queue.NewID()
	} else if _, exists := s.activeKey[idempotencyKey]; exists {
		return nil, queue.ErrDuplicateIdempotencyKey
	}

	maxAttempts := opts.MaxAttempts
	if maxAttempts <= 0 {
		maxAttempts = 10
	}

	now := s.now()
	availableAt := now
	if opts.Delay > 0 {
		availableAt = now.Add(opts.Delay)
	}

	s.nextID++
	t := &queue.Task{
		ID:             s.nextID,
		Queue:          normalizeQueue(opts.Queue),
		Payload:        append([]byte(nil), payload...),
		IdempotencyKey: idempotencyKey,
		Status:         queue.StatusPending,
		Priority:       opts.Priority,
		MaxAttempts:    maxAttempts,
		AvailableAt:    availableAt,
		CreatedAt:      now,
		UpdatedAt:      now,
	}
	s.tasks[t.ID] = t
	s.activeKey[idempotencyKey] = t.ID
	return copyTask(t), nil
}

func (s *Store) Claim(ctx context.Context, queueName string, visibilityTimeout time.Duration) (*queue.Task, error) {
	queueName = normalizeQueue(queueName)
	s.mu.Lock()
	defer s.mu.Unlock()

	now := s.now()
	// Loop rather than pick-once: a candidate that already exhausted its
	// max_attempts is killed (not leased) and excluded from the next pass,
	// so a poison pill at the front of the priority order doesn't block a
	// good task behind it from being delivered in this same Claim call.
	for {
		var candidate *queue.Task
		for _, t := range s.tasks {
			if t.Queue != queueName {
				continue
			}
			pendingClaimable := t.Status == queue.StatusPending && t.AvailableAt.Compare(now) <= 0
			expiredClaimable := t.Status == queue.StatusLeased && t.LeaseExpiresAt.Compare(now) <= 0
			if !pendingClaimable && !expiredClaimable {
				continue
			}
			if candidate == nil || higherPriority(t, candidate) {
				candidate = t
			}
		}
		if candidate == nil {
			return nil, queue.ErrNoTasksAvailable
		}

		// attempt_count is incremented on every Claim, not just explicit
		// Nack — so a task that keeps crashing its worker before Nack is
		// ever called (lease just expires) still reaches max_attempts and
		// dies here, on the claim that would have been its next attempt.
		if candidate.AttemptCount >= candidate.MaxAttempts {
			candidate.Status = queue.StatusDead
			candidate.LeaseID = ""
			candidate.LeaseExpiresAt = time.Time{}
			candidate.UpdatedAt = now
			delete(s.activeKey, candidate.IdempotencyKey)
			continue
		}

		candidate.Status = queue.StatusLeased
		candidate.LeaseID = queue.LeaseID(queue.NewID())
		candidate.LeaseExpiresAt = now.Add(visibilityTimeout)
		candidate.AttemptCount++
		candidate.UpdatedAt = now
		return copyTask(candidate), nil
	}
}

// higherPriority reports whether a should be preferred over the current
// best candidate b: higher Priority first, then earlier AvailableAt, then
// lower ID as a stable final tiebreak.
func higherPriority(a, b *queue.Task) bool {
	if a.Priority != b.Priority {
		return a.Priority > b.Priority
	}
	if !a.AvailableAt.Equal(b.AvailableAt) {
		return a.AvailableAt.Before(b.AvailableAt)
	}
	return a.ID < b.ID
}

func (s *Store) Ack(ctx context.Context, taskID queue.TaskID, leaseID queue.LeaseID) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	t, ok := s.tasks[taskID]
	if !ok {
		return queue.ErrTaskNotFound
	}
	if t.Status == queue.StatusCompleted {
		return queue.ErrAlreadyAcked
	}
	if t.Status != queue.StatusLeased || t.LeaseID != leaseID {
		return queue.ErrLeaseExpired
	}

	now := s.now()
	t.Status = queue.StatusCompleted
	t.AckedAt = &now
	t.LeaseID = ""
	t.LeaseExpiresAt = time.Time{}
	t.UpdatedAt = now
	delete(s.activeKey, t.IdempotencyKey)
	return nil
}

func (s *Store) Nack(ctx context.Context, taskID queue.TaskID, leaseID queue.LeaseID, errMsg string, retryDelay time.Duration) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	t, ok := s.tasks[taskID]
	if !ok {
		return queue.ErrTaskNotFound
	}
	if t.Status == queue.StatusCompleted {
		return queue.ErrAlreadyAcked
	}
	if t.Status != queue.StatusLeased || t.LeaseID != leaseID {
		return queue.ErrLeaseExpired
	}

	now := s.now()
	t.Status = queue.StatusPending
	t.LeaseID = ""
	t.LeaseExpiresAt = time.Time{}
	t.AvailableAt = now.Add(retryDelay)
	t.LastError = errMsg
	t.UpdatedAt = now
	return nil
}

func (s *Store) Extend(ctx context.Context, taskID queue.TaskID, leaseID queue.LeaseID, visibilityTimeout time.Duration) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	t, ok := s.tasks[taskID]
	if !ok {
		return queue.ErrTaskNotFound
	}
	if t.Status != queue.StatusLeased || t.LeaseID != leaseID {
		return queue.ErrLeaseExpired
	}

	now := s.now()
	t.LeaseExpiresAt = now.Add(visibilityTimeout)
	t.UpdatedAt = now
	return nil
}

func (s *Store) Get(ctx context.Context, taskID queue.TaskID) (*queue.Task, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	t, ok := s.tasks[taskID]
	if !ok {
		return nil, queue.ErrTaskNotFound
	}
	return copyTask(t), nil
}

func (s *Store) ReapExpired(ctx context.Context, queueName string) (int, error) {
	queueName = normalizeQueue(queueName)
	s.mu.Lock()
	defer s.mu.Unlock()

	now := s.now()
	n := 0
	for _, t := range s.tasks {
		if t.Queue == queueName && t.Status == queue.StatusLeased && t.LeaseExpiresAt.Compare(now) <= 0 {
			t.Status = queue.StatusPending
			t.LeaseID = ""
			t.LeaseExpiresAt = time.Time{}
			t.UpdatedAt = now
			n++
		}
	}
	return n, nil
}

func (s *Store) Len(ctx context.Context, queueName string) (pending, leased, completed, dead int, err error) {
	queueName = normalizeQueue(queueName)
	s.mu.Lock()
	defer s.mu.Unlock()

	for _, t := range s.tasks {
		if t.Queue != queueName {
			continue
		}
		switch t.Status {
		case queue.StatusPending:
			pending++
		case queue.StatusLeased:
			leased++
		case queue.StatusCompleted:
			completed++
		case queue.StatusDead:
			dead++
		}
	}
	return pending, leased, completed, dead, nil
}
