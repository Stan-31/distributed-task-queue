// Command benchmark measures SQLite write-contention throughput under real
// multi-process worker load: the Phase 7 counterpart to cmd/chaos-controller.
// Where chaos proves correctness survives a kill, this sweeps the
// worker-process count against one shared SQLite file per sweep point and
// reports where added concurrency stops buying throughput — the ceiling
// docs/failure-modes.md row 7 describes WAL mode + busy_timeout as
// absorbing, not eliminating. This binary is a thin flag-parsing wrapper;
// all the orchestration logic lives in internal/bench.
package main

import (
	"context"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/Stan-31/distributed-task-queue/internal/bench"
)

func main() {
	workerBin := flag.String("worker-bin", "", "path to the worker binary (required)")
	dbDir := flag.String("db-dir", "", "directory to create one fresh SQLite file per sweep point in (required)")
	tasks := flag.Int("tasks", 2000, "tasks enqueued per sweep point")
	workerCounts := flag.String("worker-counts", "1,2,4,8,16", "comma-separated list of worker-process counts to sweep")
	concurrency := flag.Int("concurrency", 4, "poll-loop concurrency per worker process")
	visibility := flag.Duration("visibility", 30*time.Second, "lease visibility timeout")
	pollInterval := flag.Duration("poll-interval", 10*time.Millisecond, "worker poll interval")
	timeout := flag.Duration("timeout", 2*time.Minute, "max time to wait for one sweep point's tasks to all resolve")
	flag.Parse()

	if *workerBin == "" || *dbDir == "" {
		fmt.Fprintln(os.Stderr, "-worker-bin and -db-dir are both required")
		os.Exit(2)
	}

	counts, err := parseWorkerCounts(*workerCounts)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(2)
	}

	if err := os.MkdirAll(*dbDir, 0o755); err != nil {
		fmt.Fprintf(os.Stderr, "create -db-dir: %v\n", err)
		os.Exit(1)
	}

	logger := slog.New(slog.NewTextHandler(os.Stderr, nil))
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	base := bench.Config{
		TaskCount:    *tasks,
		Concurrency:  *concurrency,
		Visibility:   *visibility,
		PollInterval: *pollInterval,
		Timeout:      *timeout,
	}

	logger.Info("benchmark starting", "worker-counts", counts, "tasks-per-point", *tasks)
	results, sweepErr := bench.Sweep(ctx, *workerBin, *dbDir, base, counts, logger)
	if len(results) > 0 {
		fmt.Print(bench.FormatResults(results))
	}
	if sweepErr != nil {
		logger.Error("sweep failed", "error", sweepErr)
		os.Exit(1)
	}
}

func parseWorkerCounts(s string) ([]int, error) {
	parts := strings.Split(s, ",")
	counts := make([]int, 0, len(parts))
	for _, p := range parts {
		n, err := strconv.Atoi(strings.TrimSpace(p))
		if err != nil || n <= 0 {
			return nil, fmt.Errorf("invalid -worker-counts entry %q: want a positive integer", p)
		}
		counts = append(counts, n)
	}
	return counts, nil
}
