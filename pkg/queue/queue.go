package queue

import (
	"context"
	"time"
)

// Queue is a thin facade over a Store.
type Queue struct {
	store Store
}

func New(store Store) *Queue {
	return &Queue{store: store}
}

func (q *Queue) Enqueue(ctx context.Context, payload []byte, opts EnqueueOptions) (*Task, error) {
	return q.store.Enqueue(ctx, payload, opts)
}

func (q *Queue) Claim(ctx context.Context, queueName string, visibilityTimeout time.Duration) (*Task, error) {
	return q.store.Claim(ctx, queueName, visibilityTimeout)
}

func (q *Queue) Ack(ctx context.Context, taskID TaskID, leaseID LeaseID) error {
	return q.store.Ack(ctx, taskID, leaseID)
}

func (q *Queue) Nack(ctx context.Context, taskID TaskID, leaseID LeaseID, errMsg string, retryDelay time.Duration) error {
	return q.store.Nack(ctx, taskID, leaseID, errMsg, retryDelay)
}

func (q *Queue) Extend(ctx context.Context, taskID TaskID, leaseID LeaseID, visibilityTimeout time.Duration) error {
	return q.store.Extend(ctx, taskID, leaseID, visibilityTimeout)
}

func (q *Queue) Get(ctx context.Context, taskID TaskID) (*Task, error) {
	return q.store.Get(ctx, taskID)
}
