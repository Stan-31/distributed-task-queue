package chaos

import (
	"fmt"
	"sync"
)

// pidRegistry tracks which of this scenario's own spawned processes are
// still live, keyed by PID — the controller only ever kills a PID it
// finds here (its own child, populated at spawn time), never an
// unrecognized PID a report happens to claim, per the project's "exact
// PIDs it spawned" design requirement.
type pidRegistry struct {
	mu   sync.Mutex
	live map[int]*spawnedWorker
}

func newPIDRegistry() *pidRegistry {
	return &pidRegistry{live: make(map[int]*spawnedWorker)}
}

func (r *pidRegistry) add(pid int, w *spawnedWorker) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.live[pid] = w
}

// killAndRemove kills pid if it's a live worker this registry knows about.
// Returns an error (without killing anything) for an unrecognized PID —
// the caller should treat that as a fail-open, not a crash.
func (r *pidRegistry) killAndRemove(pid int) error {
	r.mu.Lock()
	w, ok := r.live[pid]
	if ok {
		delete(r.live, pid)
	}
	r.mu.Unlock()
	if !ok {
		return fmt.Errorf("chaos: pid %d is not a process this scenario spawned", pid)
	}
	return w.cmd.Process.Kill()
}

// killRandomLive kills and removes an arbitrary still-live worker (Go's
// randomized map iteration order is good enough for "uncorrelated with any
// checkpoint" — this isn't cryptographic randomness, just broad coverage).
// Returns ok=false if nothing is currently live.
func (r *pidRegistry) killRandomLive() (pid int, ok bool) {
	r.mu.Lock()
	var w *spawnedWorker
	for p, ww := range r.live {
		pid, w = p, ww
		break
	}
	if w != nil {
		delete(r.live, pid)
	}
	r.mu.Unlock()
	if w == nil {
		return 0, false
	}
	_ = w.cmd.Process.Kill()
	return pid, true
}
