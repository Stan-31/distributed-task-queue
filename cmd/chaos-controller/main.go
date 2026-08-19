// Command chaos-controller drives real worker OS processes through chaos
// scenarios against a SQLite file, killing them at precise instrumented
// checkpoints (or, in random mode, at arbitrary uncorrelated moments) and
// recording everything it injected to an events log for cmd/verify to
// cross-reference afterward. This binary is a thin flag-parsing wrapper —
// all the actual orchestration logic lives in internal/chaos, which is
// independently unit- and integration-tested.
package main

import (
	"context"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"github.com/Stan-31/distributed-task-queue/internal/chaos"
	"github.com/Stan-31/distributed-task-queue/internal/chaoshook"
)

func main() {
	workerBin := flag.String("worker-bin", "", "path to the worker binary (required)")
	dbPath := flag.String("db", "", "path to the SQLite database file (required)")
	eventsLogPath := flag.String("events-log", "", "path to append chaos events as JSON lines (required)")
	mode := flag.String("mode", "all", "deterministic | random | all")

	tasksPerScenario := flag.Int("tasks-per-scenario", 0, "tasks seeded per deterministic/random scenario (0 = internal/chaos default)")
	workersPerScenario := flag.Int("workers-per-scenario", 0, "worker processes spawned per scenario (0 = internal/chaos default)")
	concurrency := flag.Int("concurrency", 0, "poll-loop concurrency per worker process (0 = internal/chaos default)")
	visibility := flag.Duration("visibility", 0, "lease visibility timeout (0 = internal/chaos default)")
	pollInterval := flag.Duration("poll-interval", 0, "worker poll interval (0 = internal/chaos default)")
	settleTimeout := flag.Duration("settle-timeout", 0, "how long to wait for a scenario's target to land / queue to drain (0 = internal/chaos default)")

	occurrence := flag.Int("occurrence", 0, "which occurrence of the target checkpoint to kill, 1-indexed (0 = default 1); used by -mode=all and -mode=deterministic")

	killCheckpoint := flag.String("kill-checkpoint", "", "manual override: target exactly this checkpoint (PostClaim|PostReserve|PostSideEffect|PostComplete|PostAck) — required for -mode=deterministic")
	killOccurrence := flag.Int("kill-occurrence", 1, "manual override: occurrence of -kill-checkpoint to kill (1-indexed) — used with -mode=deterministic")

	randomDuration := flag.Duration("random-duration", 0, "how long -mode=random (or the random pass of -mode=all) keeps killing (0 = internal/chaos default)")
	randomKillInterval := flag.Duration("random-kill-interval", 0, "interval between random kills (0 = internal/chaos default)")

	replayMaxAttempts := flag.Int("replay-max-attempts", 0, "max_attempts for the replay scenario's single task, used only by -mode=all (0 = internal/chaos default)")

	flag.Parse()

	logger := slog.New(slog.NewTextHandler(os.Stderr, nil)).With("pid", os.Getpid())

	if *workerBin == "" || *dbPath == "" || *eventsLogPath == "" {
		fmt.Fprintln(os.Stderr, "-worker-bin, -db, and -events-log are all required")
		os.Exit(2)
	}

	events, err := chaos.OpenEventLog(*eventsLogPath)
	if err != nil {
		logger.Error("open events log", "error", err)
		os.Exit(1)
	}
	defer events.Close()

	runner := &chaos.Runner{
		WorkerBin: *workerBin,
		DBPath:    *dbPath,
		Events:    events,
		Log:       logger,
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	logger.Info("chaos-controller starting", "mode", *mode, "db", *dbPath)

	var runErr error
	switch *mode {
	case "all":
		runErr = runner.RunAll(ctx, chaos.AllConfig{
			TaskCount: *tasksPerScenario, WorkerCount: *workersPerScenario, Concurrency: *concurrency,
			Visibility: *visibility, PollInterval: *pollInterval, SettleTimeout: *settleTimeout,
			Occurrence:         *occurrence,
			RandomDuration:     *randomDuration,
			RandomKillInterval: *randomKillInterval,
			ReplayMaxAttempts:  *replayMaxAttempts,
		})

	case "deterministic":
		cp, err := parseCheckpoint(*killCheckpoint)
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(2)
		}
		runErr = runner.RunDeterministic(ctx, chaos.Scenario{
			Checkpoint: cp, Occurrence: *killOccurrence,
			TaskCount: *tasksPerScenario, WorkerCount: *workersPerScenario, Concurrency: *concurrency,
			Visibility: *visibility, PollInterval: *pollInterval, SettleTimeout: *settleTimeout,
		})

	case "random":
		runErr = runner.RunRandom(ctx, chaos.RandomConfig{
			TaskCount: *tasksPerScenario, WorkerCount: *workersPerScenario, Concurrency: *concurrency,
			Visibility: *visibility, PollInterval: *pollInterval, SettleTimeout: *settleTimeout,
			Duration: *randomDuration, KillInterval: *randomKillInterval,
		})

	default:
		fmt.Fprintf(os.Stderr, "unknown -mode %q: want deterministic, random, or all\n", *mode)
		os.Exit(2)
	}

	if runErr != nil {
		logger.Error("chaos run failed", "error", runErr)
		os.Exit(1)
	}
	logger.Info("chaos-controller finished", "mode", *mode)
}

func parseCheckpoint(s string) (chaoshook.Checkpoint, error) {
	if s == "" {
		return "", fmt.Errorf("-kill-checkpoint is required for -mode=deterministic")
	}
	for _, cp := range chaos.AllCheckpoints {
		if string(cp) == s {
			return cp, nil
		}
	}
	return "", fmt.Errorf("unknown -kill-checkpoint %q: want one of %v", s, chaos.AllCheckpoints)
}
