// Package bench measures SQLite write-contention throughput under real,
// multi-process worker load — the Phase 7 counterpart to internal/chaos.
// Where chaos proves correctness survives a kill, bench characterizes the
// ceiling docs/failure-modes.md row 7 describes: WAL mode + busy_timeout
// absorb concurrent writers from separate processes up to a point, and this
// package's job is to find that point, not hide it. It spawns the same
// worker binary chaos does, as real OS processes against one shared SQLite
// file, and sweeps the worker-process count to show where added
// concurrency stops buying throughput.
package bench

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"sort"
	"time"

	"github.com/Stan-31/distributed-task-queue/pkg/queue"
)

// Config parameterizes one throughput measurement: TaskCount tasks pushed
// through WorkerCount worker processes (each running Concurrency poll
// loops) against a fresh SQLite file at DBPath.
type Config struct {
	DBPath       string
	Queue        string
	TaskCount    int
	WorkerCount  int
	Concurrency  int
	Visibility   time.Duration
	PollInterval time.Duration
	// Timeout bounds how long Run waits for every seeded task to resolve
	// before giving up — not a per-task budget.
	Timeout time.Duration
}

func (c *Config) setDefaults() {
	if c.Queue == "" {
		c.Queue = queue.DefaultQueue
	}
	if c.TaskCount <= 0 {
		c.TaskCount = 1000
	}
	if c.WorkerCount <= 0 {
		c.WorkerCount = 1
	}
	if c.Concurrency <= 0 {
		c.Concurrency = 1
	}
	if c.Visibility <= 0 {
		c.Visibility = 30 * time.Second
	}
	if c.PollInterval <= 0 {
		c.PollInterval = 20 * time.Millisecond
	}
	if c.Timeout <= 0 {
		c.Timeout = 60 * time.Second
	}
}

// Result is one Config's measured outcome.
type Result struct {
	Config     Config
	Elapsed    time.Duration
	Throughput float64 // completed tasks per second, from Elapsed
	P50        time.Duration
	P95        time.Duration
	P99        time.Duration
	Max        time.Duration
}

// Run seeds cfg.TaskCount tasks, spawns cfg.WorkerCount real worker
// processes against a fresh database at cfg.DBPath, waits for every task to
// resolve (or cfg.Timeout to elapse), and measures throughput and
// completion-latency percentiles from the durable record those processes
// left behind. Any dead-lettered task is treated as a hard error: this
// benchmark's handler (idempotency.Guard wrapping a trivial side effect,
// the same path cmd/worker always runs) cannot legitimately fail, so a dead
// letter means something is wrong with the setup, not the measurement.
func Run(ctx context.Context, workerBin string, cfg Config, log *slog.Logger) (Result, error) {
	cfg.setDefaults()
	if log == nil {
		log = slog.Default()
	}

	if err := seedTasks(ctx, cfg.DBPath, cfg.Queue, cfg.TaskCount); err != nil {
		return Result{}, err
	}

	workers, err := spawnWorkers(workerBin, cfg.DBPath, cfg.Queue, cfg.WorkerCount, cfg.Concurrency, cfg.Visibility, cfg.PollInterval)
	if err != nil {
		return Result{}, err
	}
	defer forceKillAll(workers)

	start := time.Now()
	_, _, completed, dead, waitErr := waitForCompletion(ctx, cfg.DBPath, cfg.Queue, cfg.TaskCount, cfg.Timeout)
	elapsed := time.Since(start)
	shutdownWorkers(context.Background(), workers, 5*time.Second)
	if waitErr != nil {
		return Result{}, fmt.Errorf("bench: worker-count=%d: %w", cfg.WorkerCount, waitErr)
	}
	if dead > 0 {
		return Result{}, fmt.Errorf("bench: worker-count=%d: %d task(s) dead-lettered during a benchmark run (want 0) — a handler error, not contention", cfg.WorkerCount, dead)
	}

	latencies, err := completionLatencies(ctx, cfg.DBPath, cfg.Queue)
	if err != nil {
		return Result{}, err
	}

	res := Result{
		Config:     cfg,
		Elapsed:    elapsed,
		Throughput: float64(completed) / elapsed.Seconds(),
	}
	res.P50, res.P95, res.P99, res.Max = percentiles(latencies)
	log.Info("bench run complete", "workers", cfg.WorkerCount, "tasks", completed, "elapsed", elapsed, "throughput", res.Throughput)
	return res, nil
}

// Sweep runs Run once per entry in workerCounts, each against its own fresh
// database file under dbDir (bench-w<N>.db) so one configuration's leftover
// state or contention can never carry into the next. It stops at the first
// Run error rather than limping through the rest of the sweep with a
// partial, misleading picture — but still returns whatever results were
// collected before the failure, so the caller can report what it has.
func Sweep(ctx context.Context, workerBin, dbDir string, base Config, workerCounts []int, log *slog.Logger) ([]Result, error) {
	var results []Result
	for _, n := range workerCounts {
		cfg := base
		cfg.WorkerCount = n
		cfg.DBPath = fmt.Sprintf("%s/bench-w%d.db", dbDir, n)
		os.Remove(cfg.DBPath) // stale file from a prior interrupted sweep, if any

		res, err := Run(ctx, workerBin, cfg, log)
		if err != nil {
			return results, err
		}
		results = append(results, res)
	}
	return results, nil
}

func percentiles(latencies []time.Duration) (p50, p95, p99, maxLatency time.Duration) {
	if len(latencies) == 0 {
		return 0, 0, 0, 0
	}
	sorted := append([]time.Duration(nil), latencies...)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i] < sorted[j] })

	pick := func(p float64) time.Duration {
		idx := int(p * float64(len(sorted)))
		if idx >= len(sorted) {
			idx = len(sorted) - 1
		}
		return sorted[idx]
	}
	return pick(0.50), pick(0.95), pick(0.99), sorted[len(sorted)-1]
}
