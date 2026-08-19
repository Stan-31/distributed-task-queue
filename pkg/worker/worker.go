// Package worker runs the poll/claim/heartbeat/ack loop against a
// queue.Store. It has no opinion on what a task's payload means — that's
// the Handler's job.
package worker

import (
	"context"
	"errors"
	"log/slog"
	"math/rand/v2"
	"sync"
	"time"

	"github.com/Stan-31/distributed-task-queue/internal/chaoshook"
	"github.com/Stan-31/distributed-task-queue/internal/dlq"
	"github.com/Stan-31/distributed-task-queue/pkg/queue"
)

type Handler func(ctx context.Context, task *queue.Task) error

type Config struct {
	Queue             string
	Concurrency       int
	VisibilityTimeout time.Duration
	PollInterval      time.Duration

	// BaseRetryDelay/MaxRetryDelay parameterize dlq.Delay's exponential
	// backoff: attempt 1 backs off by roughly BaseRetryDelay, doubling each
	// attempt up to MaxRetryDelay, plus jitter.
	BaseRetryDelay time.Duration
	MaxRetryDelay  time.Duration

	// Hook is consulted at PostClaim (right after a successful Claim) and
	// PostAck (right after a successful Ack). Defaults to chaoshook.NoOp{}
	// — nil is never dereferenced.
	Hook chaoshook.Hook
}

func (c *Config) setDefaults() {
	if c.Queue == "" {
		c.Queue = queue.DefaultQueue
	}
	if c.Concurrency <= 0 {
		c.Concurrency = 1
	}
	if c.VisibilityTimeout <= 0 {
		c.VisibilityTimeout = 30 * time.Second
	}
	if c.PollInterval <= 0 {
		c.PollInterval = 250 * time.Millisecond
	}
	if c.BaseRetryDelay <= 0 {
		c.BaseRetryDelay = time.Second
	}
	if c.MaxRetryDelay <= 0 {
		c.MaxRetryDelay = 5 * time.Minute
	}
	if c.Hook == nil {
		c.Hook = chaoshook.NoOp{}
	}
}

type Worker struct {
	store   queue.Store
	handler Handler
	cfg     Config
	log     *slog.Logger
}

func New(store queue.Store, handler Handler, cfg Config, log *slog.Logger) *Worker {
	cfg.setDefaults()
	if log == nil {
		log = slog.Default()
	}
	return &Worker{store: store, handler: handler, cfg: cfg, log: log}
}

// Run blocks until ctx is canceled, then returns once every poll goroutine
// has exited. A canceled ctx stops new claims but does not abort an
// in-flight handler call.
func (w *Worker) Run(ctx context.Context) {
	var wg sync.WaitGroup
	for i := 0; i < w.cfg.Concurrency; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			w.pollLoop(ctx)
		}()
	}
	wg.Wait()
}

func (w *Worker) pollLoop(ctx context.Context) {
	for ctx.Err() == nil {
		task, err := w.store.Claim(ctx, w.cfg.Queue, w.cfg.VisibilityTimeout)
		switch {
		case errors.Is(err, queue.ErrNoTasksAvailable):
			w.sleep(ctx, w.cfg.PollInterval)
		case err != nil:
			w.log.Error("claim failed", "error", err)
			w.sleep(ctx, w.cfg.PollInterval)
		default:
			w.cfg.Hook.Fire(ctx, chaoshook.PostClaim, int64(task.ID), string(task.LeaseID))
			w.process(ctx, task)
		}
	}
}

func (w *Worker) sleep(ctx context.Context, d time.Duration) {
	jitter := time.Duration(rand.Int64N(int64(d)/2 + 1))
	select {
	case <-ctx.Done():
	case <-time.After(d + jitter):
	}
}

func (w *Worker) process(ctx context.Context, task *queue.Task) {
	heartbeatCtx, stopHeartbeat := context.WithCancel(ctx)
	go w.heartbeat(heartbeatCtx, task)

	err := w.handler(ctx, task)
	stopHeartbeat()

	if err != nil {
		delay := dlq.Delay(task.AttemptCount, w.cfg.BaseRetryDelay, w.cfg.MaxRetryDelay)
		if nackErr := w.store.Nack(ctx, task.ID, task.LeaseID, err.Error(), delay); nackErr != nil {
			w.log.Warn("nack failed", "task", task.ID, "error", nackErr)
		}
		return
	}
	if ackErr := w.store.Ack(ctx, task.ID, task.LeaseID); ackErr != nil {
		w.log.Warn("ack failed", "task", task.ID, "error", ackErr)
		return
	}
	w.cfg.Hook.Fire(ctx, chaoshook.PostAck, int64(task.ID), string(task.LeaseID))
}

// heartbeat extends the lease roughly three times per visibility window so
// a couple of missed ticks don't lose the lease outright. If Extend ever
// fails, a later claim has already fenced this worker out; the handler
// keeps running to completion regardless (it can't be preempted), and the
// eventual Ack/Nack will itself fail harmlessly once fenced.
func (w *Worker) heartbeat(ctx context.Context, task *queue.Task) {
	ticker := time.NewTicker(w.cfg.VisibilityTimeout / 3)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if err := w.store.Extend(ctx, task.ID, task.LeaseID, w.cfg.VisibilityTimeout); err != nil {
				w.log.Warn("lease extend failed, likely fenced out by a later claim", "task", task.ID, "error", err)
				return
			}
		}
	}
}
