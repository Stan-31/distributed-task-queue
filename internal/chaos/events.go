package chaos

import (
	"bufio"
	"encoding/json"
	"fmt"
	"os"
	"sync"
	"time"

	"github.com/Stan-31/distributed-task-queue/internal/chaoshook"
)

// Decision labels for Event.Decision.
const (
	DecisionProceed    = "proceed"
	DecisionKilled     = "killed"
	DecisionRandomKill = "random_kill" // no checkpoint report triggered it
)

// Event is one line of events.jsonl — the chaos run's own audit trail of
// what it actually injected, consulted by the verifier alongside the
// SQLite file's resulting state. It embeds chaoshook.Report for the
// checkpoint reports that produced it; RandomKill events (which aren't
// triggered by any report) leave Report's zero-value fields aside from PID.
type Event struct {
	chaoshook.Report
	Scenario  string    `json:"scenario"`
	Decision  string    `json:"decision"`
	Timestamp time.Time `json:"timestamp"`

	// RelatedID carries supplementary correlation data for decisions that
	// need it. Currently only DecisionReplayed uses it: TaskID is the
	// fresh task dlq.Replay created, RelatedID is the original dead
	// letter's id — dead_letters itself has no column recording which new
	// task a replay produced, so this event is the only place that link
	// exists, and the verifier's dead-letter-chasing check depends on it.
	RelatedID int64 `json:"related_id,omitempty"`
}

// DecisionReplayed marks the event RunReplayScenario appends after calling
// dlq.Replay — not a checkpoint decision, but recorded the same way so the
// verifier can find it in one place.
const DecisionReplayed = "replayed"

// EventLog is an append-only JSON-lines writer, safe for concurrent use —
// a scenario's Accept loop may have several connections reporting at once.
type EventLog struct {
	mu sync.Mutex
	f  *os.File
}

func OpenEventLog(path string) (*EventLog, error) {
	f, err := os.OpenFile(path, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o644)
	if err != nil {
		return nil, fmt.Errorf("chaos: open event log %s: %w", path, err)
	}
	return &EventLog{f: f}, nil
}

func (l *EventLog) Append(e Event) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	e.Timestamp = time.Now().UTC()
	b, err := json.Marshal(e)
	if err != nil {
		return fmt.Errorf("chaos: marshal event: %w", err)
	}
	b = append(b, '\n')
	if _, err := l.f.Write(b); err != nil {
		return fmt.Errorf("chaos: write event: %w", err)
	}
	return nil
}

func (l *EventLog) Close() error {
	return l.f.Close()
}

// ReadEvents reads back every event a chaos run recorded — used by
// internal/verify to cross-reference what was injected against the SQLite
// file's resulting state.
func ReadEvents(path string) ([]Event, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, fmt.Errorf("chaos: read event log %s: %w", path, err)
	}
	defer f.Close()

	var events []Event
	scanner := bufio.NewScanner(f)
	scanner.Buffer(make([]byte, 0, 64*1024), 1024*1024)
	for scanner.Scan() {
		line := scanner.Bytes()
		if len(line) == 0 {
			continue
		}
		var e Event
		if err := json.Unmarshal(line, &e); err != nil {
			return nil, fmt.Errorf("chaos: parse event line %q: %w", line, err)
		}
		events = append(events, e)
	}
	if err := scanner.Err(); err != nil {
		return nil, fmt.Errorf("chaos: read event log %s: %w", path, err)
	}
	return events, nil
}
