package chaos

import (
	"sync"

	"github.com/Stan-31/distributed-task-queue/internal/chaoshook"
)

// occurrenceTracker decides, from a stream of checkpoint reports, whether
// the current report is the Nth occurrence of a target checkpoint — the
// exact moment a deterministic scenario should kill the reporting process.
// Pure and synchronous: no sockets, no processes, directly unit-testable.
type occurrenceTracker struct {
	mu         sync.Mutex
	target     chaoshook.Checkpoint
	occurrence int // 1-indexed
	count      int
	killed     bool
}

func newOccurrenceTracker(target chaoshook.Checkpoint, occurrence int) *occurrenceTracker {
	if occurrence < 1 {
		occurrence = 1
	}
	return &occurrenceTracker{target: target, occurrence: occurrence}
}

// decide returns true exactly once — for the report that reaches the
// configured occurrence count of the target checkpoint — and false for
// every other report, including every report after that one and every
// report of a different checkpoint.
func (t *occurrenceTracker) decide(cp chaoshook.Checkpoint) bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.killed || cp != t.target {
		return false
	}
	t.count++
	if t.count == t.occurrence {
		t.killed = true
		return true
	}
	return false
}

func (t *occurrenceTracker) killTriggered() bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.killed
}

// everyOccurrenceTracker kills the target checkpoint every time it's seen,
// up to a fixed cap — used by the replay scenario to exhaust a task's
// max_attempts via repeated real kills rather than a clean Nack.
type everyOccurrenceTracker struct {
	mu     sync.Mutex
	target chaoshook.Checkpoint
	cap    int
	count  int
}

func newEveryOccurrenceTracker(target chaoshook.Checkpoint, cap int) *everyOccurrenceTracker {
	return &everyOccurrenceTracker{target: target, cap: cap}
}

func (t *everyOccurrenceTracker) decide(cp chaoshook.Checkpoint) bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	if cp != t.target || t.count >= t.cap {
		return false
	}
	t.count++
	return true
}

func (t *everyOccurrenceTracker) killCount() int {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.count
}
