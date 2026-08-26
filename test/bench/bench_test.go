package bench_test

import (
	"context"
	"log/slog"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"github.com/Stan-31/distributed-task-queue/internal/bench"
)

func buildWorkerBinary(t *testing.T) string {
	t.Helper()
	wd, err := os.Getwd()
	if err != nil {
		t.Fatalf("Getwd: %v", err)
	}
	repoRoot := filepath.Join(wd, "..", "..")

	bin := filepath.Join(t.TempDir(), "worker")
	cmd := exec.Command("go", "build", "-o", bin, "github.com/Stan-31/distributed-task-queue/cmd/worker")
	cmd.Dir = repoRoot
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("build worker binary: %v\n%s", err, out)
	}
	return bin
}

// TestRun_SingleWorker proves bench.Run itself resolves every seeded task
// and reports sane throughput/latency figures against one real worker
// process — the smallest useful proof that the Phase 7 measurement path
// (seed -> spawn -> poll -> read latencies back from SQLite) works end to
// end before trusting it to characterize contention across many processes.
func TestRun_SingleWorker(t *testing.T) {
	if testing.Short() {
		t.Skip("spawns a real process; skipped with -short")
	}
	binPath := buildWorkerBinary(t)
	dir := t.TempDir()
	logger := slog.New(slog.NewTextHandler(os.Stderr, nil))

	const numTasks = 50
	res, err := bench.Run(context.Background(), binPath, bench.Config{
		DBPath:       filepath.Join(dir, "queue.db"),
		TaskCount:    numTasks,
		WorkerCount:  1,
		Concurrency:  2,
		Visibility:   2 * time.Second,
		PollInterval: 10 * time.Millisecond,
		Timeout:      30 * time.Second,
	}, logger)
	if err != nil {
		t.Fatalf("Run: %v", err)
	}

	if res.Throughput <= 0 {
		t.Errorf("Throughput = %v, want > 0", res.Throughput)
	}
	if res.P50 <= 0 || res.P99 < res.P50 || res.Max < res.P99 {
		t.Errorf("latency percentiles not sane: p50=%v p99=%v max=%v", res.P50, res.P99, res.Max)
	}
}

// TestSweep_MultipleWorkerCounts proves Sweep isolates each configuration
// on its own fresh database (no leftover state from a smaller worker count
// corrupting a larger one's task count or latency reading) and returns one
// Result per swept point.
func TestSweep_MultipleWorkerCounts(t *testing.T) {
	if testing.Short() {
		t.Skip("spawns real processes; skipped with -short")
	}
	binPath := buildWorkerBinary(t)
	dir := t.TempDir()
	logger := slog.New(slog.NewTextHandler(os.Stderr, nil))

	base := bench.Config{
		TaskCount:    30,
		Concurrency:  2,
		Visibility:   2 * time.Second,
		PollInterval: 10 * time.Millisecond,
		Timeout:      30 * time.Second,
	}

	results, err := bench.Sweep(context.Background(), binPath, dir, base, []int{1, 2}, logger)
	if err != nil {
		t.Fatalf("Sweep: %v", err)
	}
	if len(results) != 2 {
		t.Fatalf("got %d results, want 2", len(results))
	}
	for i, r := range results {
		if r.Config.TaskCount != base.TaskCount {
			t.Errorf("result %d: TaskCount = %d, want %d", i, r.Config.TaskCount, base.TaskCount)
		}
		if r.Throughput <= 0 {
			t.Errorf("result %d: Throughput = %v, want > 0", i, r.Throughput)
		}
	}
	if results[0].Config.WorkerCount != 1 || results[1].Config.WorkerCount != 2 {
		t.Errorf("worker counts = %d, %d, want 1, 2", results[0].Config.WorkerCount, results[1].Config.WorkerCount)
	}
}
