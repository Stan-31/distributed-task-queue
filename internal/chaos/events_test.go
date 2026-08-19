package chaos

import (
	"path/filepath"
	"sync"
	"testing"

	"github.com/Stan-31/distributed-task-queue/internal/chaoshook"
)

func TestEventLog_AppendAndReadRoundTrip(t *testing.T) {
	path := filepath.Join(t.TempDir(), "events.jsonl")
	log, err := OpenEventLog(path)
	if err != nil {
		t.Fatalf("OpenEventLog: %v", err)
	}

	want := []Event{
		{Report: chaoshook.Report{PID: 111, Checkpoint: chaoshook.PostClaim, TaskID: 1, LeaseID: "a", Queue: "chaos-postclaim"}, Scenario: "PostClaim", Decision: DecisionProceed},
		{Report: chaoshook.Report{PID: 111, Checkpoint: chaoshook.PostSideEffect, TaskID: 1, LeaseID: "a", Queue: "chaos-postclaim"}, Scenario: "PostClaim", Decision: DecisionKilled},
		{Report: chaoshook.Report{PID: 222}, Scenario: "random", Decision: DecisionRandomKill},
	}
	for _, e := range want {
		if err := log.Append(e); err != nil {
			t.Fatalf("Append: %v", err)
		}
	}
	if err := log.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	got, err := ReadEvents(path)
	if err != nil {
		t.Fatalf("ReadEvents: %v", err)
	}
	if len(got) != len(want) {
		t.Fatalf("got %d events, want %d", len(got), len(want))
	}
	for i := range want {
		if got[i].PID != want[i].PID || got[i].Checkpoint != want[i].Checkpoint ||
			got[i].TaskID != want[i].TaskID || got[i].Scenario != want[i].Scenario ||
			got[i].Decision != want[i].Decision {
			t.Fatalf("event %d = %+v, want %+v", i, got[i], want[i])
		}
		if got[i].Timestamp.IsZero() {
			t.Fatalf("event %d has zero Timestamp, Append should have stamped it", i)
		}
	}
}

func TestEventLog_ConcurrentAppendIsSafe(t *testing.T) {
	path := filepath.Join(t.TempDir(), "events.jsonl")
	log, err := OpenEventLog(path)
	if err != nil {
		t.Fatalf("OpenEventLog: %v", err)
	}

	const n = 100
	var wg sync.WaitGroup
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			_ = log.Append(Event{Report: chaoshook.Report{PID: i}, Decision: DecisionProceed})
		}(i)
	}
	wg.Wait()
	if err := log.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	got, err := ReadEvents(path)
	if err != nil {
		t.Fatalf("ReadEvents: %v", err)
	}
	if len(got) != n {
		t.Fatalf("got %d events, want %d (concurrent Append must not interleave/corrupt lines)", len(got), n)
	}
}

func TestReadEvents_MissingFile(t *testing.T) {
	_, err := ReadEvents(filepath.Join(t.TempDir(), "does-not-exist.jsonl"))
	if err == nil {
		t.Fatal("expected an error reading a nonexistent event log")
	}
}
