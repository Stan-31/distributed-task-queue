// Package chaos orchestrates real worker OS processes through chaos
// scenarios: it seeds tasks, spawns the worker binary as its own children
// (never in-process — "actual OS process kills, not simulated ones" is the
// whole point), listens for their chaoshook checkpoint reports, kills the
// targeted PID at the targeted moment, and waits for the survivors to
// finish the batch. It never imports pkg/worker — it only knows the
// worker binary's external contract (its CLI flags and the chaoshook wire
// protocol), the same way a real chaos tool only knows about a black-box
// process it spawns.
package chaos

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/Stan-31/distributed-task-queue/internal/chaoshook"
	"github.com/Stan-31/distributed-task-queue/internal/dlq"
	"github.com/Stan-31/distributed-task-queue/internal/storage/sqlite"
)

// Runner drives chaos scenarios against one shared SQLite file.
type Runner struct {
	WorkerBin string
	DBPath    string

	// SocketDir holds the Unix socket files scenarios listen on. Defaults
	// to /tmp — deliberately not os.TempDir()/a t.TempDir()-style nested
	// path: macOS's sockaddr_un.sun_path caps out around 104 bytes, and a
	// long nested temp directory blows past that with a bind "invalid
	// argument" error (hit directly while testing chaoshook; see
	// internal/chaoshook/hook_test.go's shortSocketPath comment).
	SocketDir string

	Events *EventLog
	Log    *slog.Logger
}

func (r *Runner) socketDir() string {
	if r.SocketDir != "" {
		return r.SocketDir
	}
	return "/tmp"
}

func (r *Runner) socketPath(label string) string {
	return filepath.Join(r.socketDir(), fmt.Sprintf("cz-%d-%s.sock", os.Getpid(), strings.ToLower(label)))
}

func (r *Runner) log() *slog.Logger {
	if r.Log != nil {
		return r.Log
	}
	return slog.Default()
}

func (r *Runner) appendEvent(e Event) {
	if r.Events == nil {
		return
	}
	if err := r.Events.Append(e); err != nil {
		r.log().Warn("chaos: failed to append event", "error", err)
	}
}

// acceptLoop accepts connections on ln until ctx is canceled, handling each
// one on its own goroutine (a worker with Concurrency>1 can report several
// checkpoints concurrently).
func (r *Runner) acceptLoop(ctx context.Context, ln net.Listener, registry *pidRegistry, scenario string, decide func(chaoshook.Checkpoint) bool) {
	go func() {
		<-ctx.Done()
		ln.Close()
	}()
	for {
		conn, err := ln.Accept()
		if err != nil {
			return // listener closed — normal shutdown
		}
		go r.handleConn(conn, registry, scenario, decide)
	}
}

// handleConn decodes one checkpoint report and either replies "proceed" or
// kills the reporting PID without replying — a kill needs no cooperation
// from the target, and racing a reply against a real SIGKILL would prove
// nothing extra.
func (r *Runner) handleConn(conn net.Conn, registry *pidRegistry, scenario string, decide func(chaoshook.Checkpoint) bool) {
	defer conn.Close()

	var rep chaoshook.Report
	if err := json.NewDecoder(bufio.NewReader(conn)).Decode(&rep); err != nil {
		r.log().Warn("chaos: failed to decode checkpoint report", "error", err)
		return
	}

	if decide(rep.Checkpoint) {
		if err := registry.killAndRemove(rep.PID); err != nil {
			r.log().Warn("chaos: kill failed, letting the worker fail open on its own reply timeout instead", "error", err)
			return
		}
		r.appendEvent(Event{Report: rep, Scenario: scenario, Decision: DecisionKilled})
		return
	}

	r.appendEvent(Event{Report: rep, Scenario: scenario, Decision: DecisionProceed})
	_ = json.NewEncoder(conn).Encode(chaoshook.Decision{Action: "proceed"})
}

// RunDeterministic seeds sc.TaskCount tasks on sc.Queue, spawns sc.WorkerCount
// workers, and kills whichever worker reports the sc.Occurrence-th
// occurrence of sc.Checkpoint — then waits for the survivors to reclaim
// and finish the batch. Returns an error (rather than silently succeeding)
// if the target occurrence is never observed: a run that never actually
// injected a fault proves nothing.
func (r *Runner) RunDeterministic(ctx context.Context, sc Scenario) error {
	sc.setDefaults()

	if err := seedTasks(ctx, r.DBPath, sc.Queue, sc.TaskCount, sc.MaxAttempts); err != nil {
		return err
	}

	socketPath := r.socketPath(sc.Label)
	ln, err := net.Listen("unix", socketPath)
	if err != nil {
		return fmt.Errorf("chaos: scenario %s: listen: %w", sc.Label, err)
	}
	defer func() { ln.Close(); os.Remove(socketPath) }()

	registry := newPIDRegistry()
	tracker := newOccurrenceTracker(sc.Checkpoint, sc.Occurrence)
	killed := make(chan struct{})
	var killedOnce sync.Once
	decide := func(cp chaoshook.Checkpoint) bool {
		fire := tracker.decide(cp)
		if fire {
			killedOnce.Do(func() { close(killed) })
		}
		return fire
	}

	acceptCtx, stopAccept := context.WithCancel(ctx)
	defer stopAccept()
	go r.acceptLoop(acceptCtx, ln, registry, sc.Label, decide)

	workers, err := spawnWorkers(r.WorkerBin, r.DBPath, sc.Queue, socketPath, sc.WorkerCount, sc.Concurrency, sc.Visibility, sc.PollInterval)
	if err != nil {
		return fmt.Errorf("chaos: scenario %s: %w", sc.Label, err)
	}
	for _, w := range workers {
		registry.add(w.pid, w)
	}
	defer forceKillAll(workers)
	defer shutdownWorkers(context.Background(), workers, 5*time.Second)

	select {
	case <-killed:
	case <-time.After(sc.SettleTimeout):
		return fmt.Errorf("chaos: scenario %s: target checkpoint %s occurrence %d was never observed within %v — chaos didn't land, this run proves nothing",
			sc.Label, sc.Checkpoint, sc.Occurrence, sc.SettleTimeout)
	case <-ctx.Done():
		return ctx.Err()
	}

	if _, _, _, _, err := waitForLen(ctx, r.DBPath, sc.Queue, sc.SettleTimeout, func(pending, leased, _, _ int) bool {
		return pending == 0 && leased == 0
	}); err != nil {
		return fmt.Errorf("chaos: scenario %s: %w", sc.Label, err)
	}
	r.log().Info("scenario complete", "scenario", sc.Label, "checkpoint", sc.Checkpoint, "occurrence", sc.Occurrence)
	return nil
}

// RunRandom spawns workers that report checkpoints but are never killed by
// the accept loop (it always replies "proceed") — killing instead comes
// from an independent ticker that picks an arbitrary still-live worker,
// genuinely uncorrelated with any checkpoint, for broad coverage beyond
// the five precise deterministic scenarios.
func (r *Runner) RunRandom(ctx context.Context, cfg RandomConfig) error {
	cfg.setDefaults()
	const label = "random"

	if err := seedTasks(ctx, r.DBPath, cfg.Queue, cfg.TaskCount, 10); err != nil {
		return err
	}

	socketPath := r.socketPath(label)
	ln, err := net.Listen("unix", socketPath)
	if err != nil {
		return fmt.Errorf("chaos: random: listen: %w", err)
	}
	defer func() { ln.Close(); os.Remove(socketPath) }()

	registry := newPIDRegistry()
	acceptCtx, stopAccept := context.WithCancel(ctx)
	defer stopAccept()
	go r.acceptLoop(acceptCtx, ln, registry, label, func(chaoshook.Checkpoint) bool { return false })

	workers, err := spawnWorkers(r.WorkerBin, r.DBPath, cfg.Queue, socketPath, cfg.WorkerCount, cfg.Concurrency, cfg.Visibility, cfg.PollInterval)
	if err != nil {
		return fmt.Errorf("chaos: random: %w", err)
	}
	for _, w := range workers {
		registry.add(w.pid, w)
	}
	defer forceKillAll(workers)
	defer shutdownWorkers(context.Background(), workers, 5*time.Second)

	killTicker := time.NewTicker(cfg.KillInterval)
	defer killTicker.Stop()
	killCtx, stopKilling := context.WithTimeout(ctx, cfg.Duration)
	defer stopKilling()

	killCount := 0
loop:
	for {
		select {
		case <-killCtx.Done():
			break loop
		case <-killTicker.C:
			if pid, ok := registry.killRandomLive(); ok {
				killCount++
				r.appendEvent(Event{Report: chaoshook.Report{PID: pid, Queue: cfg.Queue}, Scenario: label, Decision: DecisionRandomKill})
			}
		}
	}

	if _, _, _, _, err := waitForLen(ctx, r.DBPath, cfg.Queue, cfg.SettleTimeout, func(pending, leased, _, _ int) bool {
		return pending == 0 && leased == 0
	}); err != nil {
		return fmt.Errorf("chaos: random: %w", err)
	}
	if killCount == 0 {
		return fmt.Errorf("chaos: random: no kills landed during the %v window — chaos didn't land, this run proves nothing", cfg.Duration)
	}
	r.log().Info("random scenario complete", "kills", killCount)
	return nil
}

// RunReplayScenario exhausts one task to dead_letters via cfg.MaxAttempts
// real kills at PostClaim (not a clean Nack — the whole run is meant to be
// chaos-produced), then calls dlq.Replay on it and waits for the replay to
// resolve normally. This is the only scenario in the default proving run
// that gives the verifier's dead-letter-chasing logic a real artifact to
// chase, rather than only a hand-built test fixture.
func (r *Runner) RunReplayScenario(ctx context.Context, cfg ReplayConfig) error {
	cfg.setDefaults()
	const label = "replay"

	if err := seedTasks(ctx, r.DBPath, cfg.Queue, 1, cfg.MaxAttempts); err != nil {
		return err
	}

	socketPath := r.socketPath(label)
	ln, err := net.Listen("unix", socketPath)
	if err != nil {
		return fmt.Errorf("chaos: replay: listen: %w", err)
	}
	defer func() { ln.Close(); os.Remove(socketPath) }()

	registry := newPIDRegistry()
	tracker := newEveryOccurrenceTracker(chaoshook.PostClaim, cfg.MaxAttempts)
	acceptCtx, stopAccept := context.WithCancel(ctx)
	defer stopAccept()
	go r.acceptLoop(acceptCtx, ln, registry, label, tracker.decide)

	workers, err := spawnWorkers(r.WorkerBin, r.DBPath, cfg.Queue, socketPath, cfg.WorkerCount, cfg.Concurrency, cfg.Visibility, cfg.PollInterval)
	if err != nil {
		return fmt.Errorf("chaos: replay: %w", err)
	}
	for _, w := range workers {
		registry.add(w.pid, w)
	}
	defer forceKillAll(workers)
	defer shutdownWorkers(context.Background(), workers, 5*time.Second)

	// Claim's own exhaustion check dead-letters the task atomically the
	// first time it's claimed with attempt_count already >= max_attempts —
	// i.e. on the claim attempt right after the cfg.MaxAttempts-th kill.
	if _, _, _, _, err := waitForLen(ctx, r.DBPath, cfg.Queue, cfg.SettleTimeout, func(_, _, _, dead int) bool {
		return dead == 1
	}); err != nil {
		return fmt.Errorf("chaos: replay: task never reached dead_letters (%d kills landed): %w", tracker.killCount(), err)
	}

	deadLetterID, replayedTaskID, err := r.replayDeadLetter(ctx, cfg.Queue)
	if err != nil {
		return fmt.Errorf("chaos: replay: %w", err)
	}
	r.appendEvent(Event{
		Report:    chaoshook.Report{TaskID: replayedTaskID, Queue: cfg.Queue},
		Scenario:  label,
		Decision:  DecisionReplayed,
		RelatedID: deadLetterID,
	})

	// The tracker's cap is already exhausted, so the still-running
	// survivors process the replay's fresh task with no further kills —
	// proving the dead-letter -> replay -> resolved chain end-to-end.
	if _, _, _, _, err := waitForLen(ctx, r.DBPath, cfg.Queue, cfg.SettleTimeout, func(pending, leased, _, _ int) bool {
		return pending == 0 && leased == 0
	}); err != nil {
		return fmt.Errorf("chaos: replay: replayed task never resolved: %w", err)
	}
	r.log().Info("replay scenario complete", "kills", tracker.killCount())
	return nil
}

// replayDeadLetter opens its own short-lived connection (closed before
// this function returns, so it never overlaps with the still-running
// workers' own connections to the same single-writer file), finds the one
// unreplayed dead letter on queueName, and replays it. Returns both the
// original dead letter's id and the fresh task id dlq.Replay created —
// dead_letters itself never records that link, so the caller must persist
// it (see DecisionReplayed) for the verifier to chase later.
func (r *Runner) replayDeadLetter(ctx context.Context, queueName string) (deadLetterID, newTaskID int64, err error) {
	store, err := sqlite.Open(r.DBPath)
	if err != nil {
		return 0, 0, fmt.Errorf("reopen: %w", err)
	}
	defer store.Close()

	deadLetters, err := dlq.New(store.DB()).List(ctx, queueName, false)
	if err != nil {
		return 0, 0, fmt.Errorf("list dead letters: %w", err)
	}
	if len(deadLetters) != 1 {
		return 0, 0, fmt.Errorf("found %d unreplayed dead letters on %q, want 1", len(deadLetters), queueName)
	}

	replayed, err := dlq.New(store.DB()).Replay(ctx, store, deadLetters[0].ID)
	if err != nil {
		return 0, 0, err
	}
	return deadLetters[0].ID, int64(replayed.ID), nil
}

// RunAll runs the five deterministic checkpoint scenarios (one dedicated
// queue per checkpoint, so a straggler from one can never answer the
// next's checkpoint reports), then the random pass, then the replay
// scenario — proving all of docs/failure-modes.md's chaos-covered rows in
// one invocation against one shared DB file.
func (r *Runner) RunAll(ctx context.Context, cfg AllConfig) error {
	cfg.setDefaults()

	for _, cp := range AllCheckpoints {
		sc := Scenario{
			Checkpoint: cp, Occurrence: cfg.Occurrence,
			TaskCount: cfg.TaskCount, WorkerCount: cfg.WorkerCount, Concurrency: cfg.Concurrency,
			Visibility: cfg.Visibility, PollInterval: cfg.PollInterval, SettleTimeout: cfg.SettleTimeout,
		}
		if err := r.RunDeterministic(ctx, sc); err != nil {
			return fmt.Errorf("chaos: RunAll: %w", err)
		}
	}

	if err := r.RunRandom(ctx, RandomConfig{
		TaskCount: cfg.TaskCount, WorkerCount: cfg.WorkerCount, Concurrency: cfg.Concurrency,
		Visibility: cfg.Visibility, PollInterval: cfg.PollInterval, SettleTimeout: cfg.SettleTimeout,
		Duration: cfg.RandomDuration, KillInterval: cfg.RandomKillInterval,
	}); err != nil {
		return fmt.Errorf("chaos: RunAll: %w", err)
	}

	if err := r.RunReplayScenario(ctx, ReplayConfig{
		// WorkerCount is deliberately left unset here, not inherited from
		// cfg.WorkerCount: ReplayConfig.setDefaults sizes it off
		// MaxAttempts instead (each kill permanently consumes one worker
		// process, so it must exceed MaxAttempts) — passing the shared
		// scenario WorkerCount through would silently undersize it for any
		// AllConfig where the two numbers don't happen to already agree.
		Concurrency: cfg.Concurrency,
		Visibility:  cfg.Visibility, PollInterval: cfg.PollInterval, SettleTimeout: cfg.SettleTimeout,
		MaxAttempts: cfg.ReplayMaxAttempts,
	}); err != nil {
		return fmt.Errorf("chaos: RunAll: %w", err)
	}
	return nil
}
