package integration_test

import (
	"bufio"
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"github.com/Stan-31/distributed-task-queue/internal/storage/sqlite"
	"github.com/Stan-31/distributed-task-queue/pkg/queue"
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

// TestMultiProcessWorkers_NoDoubleDelivery spawns real worker OS processes
// (not goroutines) against one shared SQLite file and proves that every
// enqueued task is processed by exactly one of them, exactly once.
func TestMultiProcessWorkers_NoDoubleDelivery(t *testing.T) {
	if testing.Short() {
		t.Skip("spawns real processes; skipped with -short")
	}

	binPath := buildWorkerBinary(t)
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "queue.db")
	ctx := context.Background()

	store, err := sqlite.Open(dbPath)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	const numTasks = 300
	for i := 0; i < numTasks; i++ {
		if _, err := store.Enqueue(ctx, []byte(fmt.Sprintf("task-%d", i)), queue.EnqueueOptions{}); err != nil {
			t.Fatalf("Enqueue: %v", err)
		}
	}
	if err := store.Close(); err != nil {
		t.Fatalf("close before spawning workers: %v", err)
	}

	const numWorkers = 4
	var (
		cmds        []*exec.Cmd
		resultPaths []string
	)
	for i := 0; i < numWorkers; i++ {
		resultsPath := filepath.Join(dir, fmt.Sprintf("results-%d.txt", i))
		resultPaths = append(resultPaths, resultsPath)
		cmd := exec.Command(binPath,
			"-db", dbPath,
			"-concurrency", "2",
			"-visibility", "2s",
			"-poll-interval", "20ms",
			"-results", resultsPath,
		)
		cmd.Stderr = os.Stderr
		if err := cmd.Start(); err != nil {
			t.Fatalf("start worker %d: %v", i, err)
		}
		cmds = append(cmds, cmd)
	}
	defer func() {
		for _, cmd := range cmds {
			_ = cmd.Process.Kill()
			_ = cmd.Wait()
		}
	}()

	verify, err := sqlite.Open(dbPath)
	if err != nil {
		t.Fatalf("reopen for verification: %v", err)
	}
	defer verify.Close()

	deadline := time.Now().Add(30 * time.Second)
	for {
		_, _, completed, _, err := verify.Len(ctx, "")
		if err != nil {
			t.Fatalf("Len: %v", err)
		}
		if completed == numTasks {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for all tasks to complete; completed=%d want=%d", completed, numTasks)
		}
		time.Sleep(50 * time.Millisecond)
	}

	for _, cmd := range cmds {
		_ = cmd.Process.Signal(os.Interrupt)
	}
	for _, cmd := range cmds {
		if err := cmd.Wait(); err != nil {
			t.Errorf("worker exited with error: %v", err)
		}
	}

	seen := make(map[int]string) // task ID -> which results file recorded it
	for _, path := range resultPaths {
		f, err := os.Open(path)
		if err != nil {
			t.Fatalf("open %s: %v", path, err)
		}
		scanner := bufio.NewScanner(f)
		for scanner.Scan() {
			var id int
			if _, err := fmt.Sscanf(scanner.Text(), "%d", &id); err != nil {
				t.Fatalf("parse result line %q: %v", scanner.Text(), err)
			}
			if prev, ok := seen[id]; ok {
				t.Fatalf("task %d processed twice: in %s and %s", id, prev, path)
			}
			seen[id] = path
		}
		f.Close()
	}
	if len(seen) != numTasks {
		t.Fatalf("processed %d distinct tasks, want %d", len(seen), numTasks)
	}

	pending, leased, completed, dead, err := verify.Len(ctx, "")
	if err != nil {
		t.Fatalf("final Len: %v", err)
	}
	if pending != 0 || leased != 0 || dead != 0 || completed != numTasks {
		t.Fatalf("final state = pending=%d leased=%d completed=%d dead=%d, want pending=0 leased=0 completed=%d dead=0",
			pending, leased, completed, dead, numTasks)
	}
}
