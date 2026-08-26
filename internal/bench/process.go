package bench

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"strconv"
	"time"

	"github.com/Stan-31/distributed-task-queue/internal/storage/sqlite"
	"github.com/Stan-31/distributed-task-queue/pkg/queue"
)

// seedTasks enqueues count fresh tasks on queueName via a dedicated
// connection that's closed before returning — mirrors internal/chaos's
// seedTasks: the SQLite file is single-writer, so this handle must not
// overlap with the worker processes about to be spawned against it.
func seedTasks(ctx context.Context, dbPath, queueName string, count int) error {
	store, err := sqlite.Open(dbPath)
	if err != nil {
		return fmt.Errorf("bench: open for seeding: %w", err)
	}
	defer store.Close()

	for i := 0; i < count; i++ {
		payload := []byte(fmt.Sprintf("bench-task-%d", i))
		if _, err := store.Enqueue(ctx, payload, queue.EnqueueOptions{Queue: queueName}); err != nil {
			return fmt.Errorf("bench: seed task %d: %w", i, err)
		}
	}
	return nil
}

// spawnedWorker tracks one real OS worker process. done is closed exactly
// once, by the single goroutine that owns this cmd's Wait() call.
type spawnedWorker struct {
	cmd  *exec.Cmd
	done chan struct{}
}

// spawnWorkers starts count real worker processes against dbPath/queueName,
// each polling with the given concurrency/visibility/pollInterval. Unlike
// internal/chaos's spawnWorkers, there's no -chaos-socket and no -results:
// bench never kills a worker mid-checkpoint and reads completion state (and
// latency) back from the tasks table itself rather than a per-process log.
// On a failure partway through, every already-started process is killed
// and reaped before returning — no leaked processes on a failed spawn.
func spawnWorkers(workerBin, dbPath, queueName string, count, concurrency int, visibility, pollInterval time.Duration) ([]*spawnedWorker, error) {
	var workers []*spawnedWorker
	for i := 0; i < count; i++ {
		cmd := exec.Command(workerBin,
			"-db", dbPath,
			"-queue", queueName,
			"-concurrency", strconv.Itoa(concurrency),
			"-visibility", visibility.String(),
			"-poll-interval", pollInterval.String(),
		)
		cmd.Stderr = os.Stderr
		if err := cmd.Start(); err != nil {
			forceKillAll(workers)
			return nil, fmt.Errorf("bench: spawn worker %d/%d: %w", i, count, err)
		}
		w := &spawnedWorker{cmd: cmd, done: make(chan struct{})}
		go func(w *spawnedWorker) {
			_ = w.cmd.Wait()
			close(w.done)
		}(w)
		workers = append(workers, w)
	}
	return workers, nil
}

// shutdownWorkers signals every worker to drain gracefully (the worker
// binary handles SIGINT/SIGTERM via signal.NotifyContext) and waits up to
// timeout; anything still alive past that is force-killed.
func shutdownWorkers(ctx context.Context, workers []*spawnedWorker, timeout time.Duration) {
	for _, w := range workers {
		_ = w.cmd.Process.Signal(os.Interrupt)
	}
	deadline, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	for _, w := range workers {
		select {
		case <-w.done:
		case <-deadline.Done():
			_ = w.cmd.Process.Kill()
			<-w.done
		}
	}
}

// forceKillAll is the unconditional safety net: kill every worker (a no-op
// against ones already dead) and wait for all of them to be reaped, so Run
// never returns while one of its own processes is still running.
func forceKillAll(workers []*spawnedWorker) {
	for _, w := range workers {
		_ = w.cmd.Process.Kill()
	}
	for _, w := range workers {
		<-w.done
	}
}

// waitForCompletion polls queueName's aggregate counts (via one dedicated
// connection, opened once and reused for the whole poll) until completed
// reaches want, or returns a timeout error carrying the last-seen counts.
// dead also counts toward "resolved" so a poison pill can't hang the poll
// forever — Run treats any dead-lettering as a hard error afterward, since
// a benchmark run isn't supposed to produce handler failures.
func waitForCompletion(ctx context.Context, dbPath, queueName string, want int, timeout time.Duration) (pending, leased, completed, dead int, err error) {
	store, err := sqlite.Open(dbPath)
	if err != nil {
		return 0, 0, 0, 0, fmt.Errorf("bench: reopen to poll: %w", err)
	}
	defer store.Close()

	deadline := time.Now().Add(timeout)
	for {
		pending, leased, completed, dead, err = store.Len(ctx, queueName)
		if err != nil {
			return 0, 0, 0, 0, fmt.Errorf("bench: Len: %w", err)
		}
		if completed+dead >= want {
			return pending, leased, completed, dead, nil
		}
		if time.Now().After(deadline) {
			return pending, leased, completed, dead, fmt.Errorf(
				"bench: timed out after %v waiting for %d completions (last: pending=%d leased=%d completed=%d dead=%d)",
				timeout, want, pending, leased, completed, dead)
		}
		select {
		case <-ctx.Done():
			return pending, leased, completed, dead, ctx.Err()
		case <-time.After(20 * time.Millisecond):
		}
	}
}

// completionLatencies reads every completed task's acked_at-minus-created_at
// on queueName back from SQLite's own clock — the same clock every worker
// process's lease-expiry decisions already trust (sqlite.nowMillisSQL), so
// this is immune to skew between this process's clock and the worker
// processes' even though Run separately uses this process's own wall clock
// for its Elapsed/Throughput figures.
func completionLatencies(ctx context.Context, dbPath, queueName string) ([]time.Duration, error) {
	store, err := sqlite.Open(dbPath)
	if err != nil {
		return nil, fmt.Errorf("bench: reopen to read latencies: %w", err)
	}
	defer store.Close()

	rows, err := store.DB().QueryContext(ctx, `
		SELECT created_at, acked_at FROM tasks
		WHERE queue_name=? AND status='completed' AND acked_at IS NOT NULL`, queueName)
	if err != nil {
		return nil, fmt.Errorf("bench: query latencies: %w", err)
	}
	defer rows.Close()

	var latencies []time.Duration
	for rows.Next() {
		var createdAt, ackedAt int64
		if err := rows.Scan(&createdAt, &ackedAt); err != nil {
			return nil, fmt.Errorf("bench: scan latency row: %w", err)
		}
		latencies = append(latencies, time.Duration(ackedAt-createdAt)*time.Millisecond)
	}
	return latencies, rows.Err()
}
