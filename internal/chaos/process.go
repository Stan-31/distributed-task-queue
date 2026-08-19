package chaos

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

// seedTasks enqueues count fresh tasks on queueName, each with maxAttempts,
// via a dedicated connection that's closed before returning — the SQLite
// file is single-writer, so this handle must not overlap with the worker
// processes about to be spawned against the same file.
func seedTasks(ctx context.Context, dbPath, queueName string, count, maxAttempts int) error {
	store, err := sqlite.Open(dbPath)
	if err != nil {
		return fmt.Errorf("chaos: open for seeding %q: %w", queueName, err)
	}
	defer store.Close()

	for i := 0; i < count; i++ {
		payload := []byte(fmt.Sprintf("chaos-task-%s-%d", queueName, i))
		if _, err := store.Enqueue(ctx, payload, queue.EnqueueOptions{
			Queue:       queueName,
			MaxAttempts: maxAttempts,
		}); err != nil {
			return fmt.Errorf("chaos: seed task %d on %q: %w", i, queueName, err)
		}
	}
	return nil
}

// spawnedWorker tracks one real OS worker process. done is closed exactly
// once, by the single goroutine that owns this cmd's Wait() call — nothing
// else may call cmd.Wait, since a second call panics.
type spawnedWorker struct {
	pid  int
	cmd  *exec.Cmd
	done chan struct{}
}

// spawnWorkers starts count real worker processes against dbPath/queueName,
// each polling with the given concurrency/visibility/pollInterval. When
// socketPath is non-empty, each worker is started with -chaos-socket so it
// reports checkpoints to this scenario's listener. On a failure partway
// through, every already-started process is killed and reaped before
// returning the error — no leaked processes on a failed spawn.
func spawnWorkers(workerBin, dbPath, queueName, socketPath string, count, concurrency int, visibility, pollInterval time.Duration) ([]*spawnedWorker, error) {
	var workers []*spawnedWorker
	for i := 0; i < count; i++ {
		args := []string{
			"-db", dbPath,
			"-queue", queueName,
			"-concurrency", strconv.Itoa(concurrency),
			"-visibility", visibility.String(),
			"-poll-interval", pollInterval.String(),
		}
		if socketPath != "" {
			args = append(args, "-chaos-socket", socketPath)
		}
		cmd := exec.Command(workerBin, args...)
		cmd.Stderr = os.Stderr
		if err := cmd.Start(); err != nil {
			forceKillAll(workers)
			return nil, fmt.Errorf("chaos: spawn worker %d/%d on %q: %w", i, count, queueName, err)
		}
		w := &spawnedWorker{pid: cmd.Process.Pid, cmd: cmd, done: make(chan struct{})}
		go func(w *spawnedWorker) {
			_ = w.cmd.Wait()
			close(w.done)
		}(w)
		workers = append(workers, w)
	}
	return workers, nil
}

// shutdownWorkers signals every worker to drain gracefully (the worker
// binary itself handles SIGINT/SIGTERM via signal.NotifyContext) and waits
// up to timeout; anything still alive past that is force-killed. Safe to
// call on workers that already exited (chaos-killed or otherwise) — Signal
// and Kill on a dead process just error harmlessly, and reading from an
// already-closed done channel returns immediately.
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
// against ones already dead) and wait for all of them to be reaped, so a
// scenario never returns while one of its own processes is still running.
func forceKillAll(workers []*spawnedWorker) {
	for _, w := range workers {
		_ = w.cmd.Process.Kill()
	}
	for _, w := range workers {
		<-w.done
	}
}

// waitForLen polls queueName's aggregate counts (via a dedicated
// connection, opened once and reused for the whole poll) until done
// reports satisfied, or returns a timeout error carrying the last-seen
// counts for diagnostics.
func waitForLen(ctx context.Context, dbPath, queueName string, timeout time.Duration, done func(pending, leased, completed, dead int) bool) (pending, leased, completed, dead int, err error) {
	store, err := sqlite.Open(dbPath)
	if err != nil {
		return 0, 0, 0, 0, fmt.Errorf("chaos: reopen to poll %q: %w", queueName, err)
	}
	defer store.Close()

	deadline := time.Now().Add(timeout)
	for {
		pending, leased, completed, dead, err = store.Len(ctx, queueName)
		if err != nil {
			return 0, 0, 0, 0, fmt.Errorf("chaos: Len(%q): %w", queueName, err)
		}
		if done(pending, leased, completed, dead) {
			return pending, leased, completed, dead, nil
		}
		if time.Now().After(deadline) {
			return pending, leased, completed, dead, fmt.Errorf(
				"chaos: timed out after %v waiting for queue %q (last: pending=%d leased=%d completed=%d dead=%d)",
				timeout, queueName, pending, leased, completed, dead)
		}
		select {
		case <-ctx.Done():
			return pending, leased, completed, dead, ctx.Err()
		case <-time.After(50 * time.Millisecond):
		}
	}
}
