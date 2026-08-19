// Package chaos_test is the fast, no-Docker proof that the chaos wiring
// works end to end: a real worker binary, a real Unix socket, and a real
// SIGKILL against production code paths — not a simulation. The full
// docker-compose proving run (all 5 checkpoints + random + replay) is the
// complete version of this; this test is the CI-friendly single-scenario
// slice, mirroring how test/integration/multiprocess_test.go never needed
// Docker either.
package chaos_test

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"github.com/Stan-31/distributed-task-queue/internal/chaos"
	"github.com/Stan-31/distributed-task-queue/internal/chaoshook"
	"github.com/Stan-31/distributed-task-queue/internal/idempotency"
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

// TestChaos_PostSideEffectKill_ExactlyOnceSideEffect kills a worker at
// PostSideEffect — the "hard window" between a side effect succeeding and
// the queue recording that it did, the one failure mode the whole project
// is built to close (docs/failure-modes.md, row 3) — then proves every
// task still resolved to exactly one recorded side effect, with real
// redelivery (attempt_count > 1) actually having occurred.
func TestChaos_PostSideEffectKill_ExactlyOnceSideEffect(t *testing.T) {
	if testing.Short() {
		t.Skip("spawns real processes and kills them; skipped with -short")
	}

	binPath := buildWorkerBinary(t)
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "chaos.db")
	eventsPath := filepath.Join(dir, "events.jsonl")

	events, err := chaos.OpenEventLog(eventsPath)
	if err != nil {
		t.Fatalf("OpenEventLog: %v", err)
	}
	defer events.Close()

	runner := &chaos.Runner{WorkerBin: binPath, DBPath: dbPath, Events: events}

	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	const taskCount = 5
	sc := chaos.Scenario{
		Checkpoint:    chaoshook.PostSideEffect,
		Occurrence:    1,
		Queue:         "test-postsideeffect",
		TaskCount:     taskCount,
		WorkerCount:   3,
		Concurrency:   2,
		Visibility:    time.Second,
		PollInterval:  20 * time.Millisecond,
		SettleTimeout: 20 * time.Second,
	}
	if err := runner.RunDeterministic(ctx, sc); err != nil {
		t.Fatalf("RunDeterministic: %v", err)
	}

	store, err := sqlite.Open(dbPath)
	if err != nil {
		t.Fatalf("reopen for verification: %v", err)
	}
	defer store.Close()

	pending, leased, completed, dead, err := store.Len(ctx, sc.Queue)
	if err != nil {
		t.Fatalf("Len: %v", err)
	}
	if pending != 0 || leased != 0 || dead != 0 || completed != taskCount {
		t.Fatalf("final state = pending=%d leased=%d completed=%d dead=%d, want pending=0 leased=0 completed=%d dead=0",
			pending, leased, completed, dead, taskCount)
	}

	sideEffects := idempotency.NewSideEffects(store.DB())
	redelivered := 0
	for id := 1; id <= taskCount; id++ {
		task, err := store.Get(ctx, queue.TaskID(id))
		if err != nil {
			t.Fatalf("Get(%d): %v", id, err)
		}
		n, err := sideEffects.Count(ctx, task.IdempotencyKey)
		if err != nil {
			t.Fatalf("Count(%s): %v", task.IdempotencyKey, err)
		}
		if n != 1 {
			t.Fatalf("task %d: side effect recorded %d times, want exactly 1 (idempotency_key=%s)", id, n, task.IdempotencyKey)
		}
		if task.AttemptCount > 1 {
			redelivered++
		}
	}
	if redelivered == 0 {
		t.Fatal("no task in this batch was ever redelivered (attempt_count > 1) — the kill never actually landed mid-effect, this run proves nothing")
	}

	// The event log should show exactly one "killed" decision, at
	// PostSideEffect, matching what the scenario targeted.
	got, err := chaos.ReadEvents(eventsPath)
	if err != nil {
		t.Fatalf("ReadEvents: %v", err)
	}
	kills := 0
	for _, e := range got {
		if e.Decision == chaos.DecisionKilled {
			kills++
			if e.Checkpoint != chaoshook.PostSideEffect {
				t.Fatalf("killed event has checkpoint %s, want %s", e.Checkpoint, chaoshook.PostSideEffect)
			}
		}
	}
	if kills != 1 {
		t.Fatalf("event log recorded %d kills, want exactly 1", kills)
	}
}
