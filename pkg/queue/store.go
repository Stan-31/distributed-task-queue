// Package queue defines the storage-agnostic contract for the task queue:
// the Task/TaskID/LeaseID types and the Store interface every backend
// implements identically.
package queue

import (
	"context"
	"errors"
	"time"
)

type TaskID int64

// LeaseID is the fencing token: whoever currently holds it is the only
// caller allowed to Ack, Nack, or Extend the task.
type LeaseID string

type Status string

const (
	StatusPending   Status = "pending"
	StatusLeased    Status = "leased"
	StatusCompleted Status = "completed"
	StatusDead      Status = "dead"
)

const DefaultQueue = "default"

type Task struct {
	ID             TaskID
	Queue          string
	Payload        []byte
	IdempotencyKey string
	Status         Status
	Priority       int
	AttemptCount   int
	MaxAttempts    int
	LeaseID        LeaseID
	LeaseExpiresAt time.Time
	AvailableAt    time.Time
	CreatedAt      time.Time
	UpdatedAt      time.Time
	AckedAt        *time.Time
	LastError      string
}

type EnqueueOptions struct {
	Queue          string
	IdempotencyKey string
	Priority       int
	MaxAttempts    int
	Delay          time.Duration
}

var (
	ErrNoTasksAvailable        = errors.New("queue: no tasks available")
	ErrTaskNotFound            = errors.New("queue: task not found")
	ErrLeaseExpired            = errors.New("queue: lease expired or fenced by another claim")
	ErrAlreadyAcked            = errors.New("queue: task already acked")
	ErrDuplicateIdempotencyKey = errors.New("queue: idempotency key already in use by an active task")
)

// Store is the storage contract. Every backend (in-memory, SQLite, ...)
// satisfies it identically; storetest runs the same conformance suite
// against all of them.
type Store interface {
	Enqueue(ctx context.Context, payload []byte, opts EnqueueOptions) (*Task, error)

	// Claim leases one available task: pending with AvailableAt passed, or
	// leased with an expired lease. No separate requeue-on-expiry op exists
	// — an expired lease is claimable exactly like a pending task, so
	// recovery doesn't depend on a reaper being alive.
	Claim(ctx context.Context, queueName string, visibilityTimeout time.Duration) (*Task, error)

	// Ack fails with ErrLeaseExpired if leaseID doesn't match the task's
	// current lease, or ErrAlreadyAcked if it's already completed.
	Ack(ctx context.Context, taskID TaskID, leaseID LeaseID) error

	Nack(ctx context.Context, taskID TaskID, leaseID LeaseID, errMsg string, retryDelay time.Duration) error
	Extend(ctx context.Context, taskID TaskID, leaseID LeaseID, visibilityTimeout time.Duration) error
	Get(ctx context.Context, taskID TaskID) (*Task, error)

	// ReapExpired is an admin sweep only — Claim already self-heals expired
	// leases, so correctness never depends on this running.
	ReapExpired(ctx context.Context, queueName string) (n int, err error)

	Len(ctx context.Context, queueName string) (pending, leased, completed, dead int, err error)
}
