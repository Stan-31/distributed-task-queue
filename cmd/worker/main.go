package main

import (
	"context"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/Stan-31/distributed-task-queue/internal/chaoshook"
	"github.com/Stan-31/distributed-task-queue/internal/idempotency"
	"github.com/Stan-31/distributed-task-queue/internal/storage/sqlite"
	"github.com/Stan-31/distributed-task-queue/pkg/queue"
	"github.com/Stan-31/distributed-task-queue/pkg/worker"
)

func main() {
	dbPath := flag.String("db", "", "path to the SQLite database file (required)")
	queueName := flag.String("queue", queue.DefaultQueue, "queue name to poll")
	concurrency := flag.Int("concurrency", 1, "number of poll loops to run in this process")
	visibility := flag.Duration("visibility", 30*time.Second, "lease visibility timeout")
	pollInterval := flag.Duration("poll-interval", 250*time.Millisecond, "base delay between polls when no tasks are available")
	retryBaseDelay := flag.Duration("retry-base-delay", time.Second, "starting point for exponential retry backoff after a failed task")
	retryMaxDelay := flag.Duration("retry-max-delay", 5*time.Minute, "cap on retry backoff delay, however many attempts a task has made")
	resultsPath := flag.String("results", "", "optional: append the ID of each processed task here, one per line (used by integration tests)")
	chaosSocket := flag.String("chaos-socket", "", "optional: path to a chaos-controller Unix socket; when set, this worker reports PostClaim/PostReserve/PostSideEffect/PostComplete/PostAck checkpoints and blocks for the controller's decision")
	flag.Parse()

	if *dbPath == "" {
		fmt.Fprintln(os.Stderr, "-db is required")
		os.Exit(2)
	}

	logger := slog.New(slog.NewTextHandler(os.Stderr, nil)).With("pid", os.Getpid())

	store, err := sqlite.Open(*dbPath)
	if err != nil {
		logger.Error("open store", "error", err)
		os.Exit(1)
	}
	defer store.Close()

	ledger, err := idempotency.NewLedger(context.Background(), store.DB())
	if err != nil {
		logger.Error("open idempotency ledger", "error", err)
		os.Exit(1)
	}
	sideEffects := idempotency.NewSideEffects(store.DB())
	workerID := fmt.Sprintf("worker-%d", os.Getpid())

	var hook chaoshook.Hook = chaoshook.NoOp{}
	if *chaosSocket != "" {
		hook = chaoshook.NewSocketHook(*chaosSocket, *queueName)
	}

	var resultsFile *os.File
	if *resultsPath != "" {
		resultsFile, err = os.OpenFile(*resultsPath, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o644)
		if err != nil {
			logger.Error("open results file", "error", err)
			os.Exit(1)
		}
		defer resultsFile.Close()
	}
	var resultsMu sync.Mutex

	handler := func(ctx context.Context, task *queue.Task) error {
		logger.Info("processing task", "task", task.ID, "attempt", task.AttemptCount)
		return idempotency.Guard(ctx, ledger, task.IdempotencyKey, int64(task.ID), string(task.LeaseID), func(ctx context.Context) ([]byte, error) {
			if _, err := sideEffects.Apply(ctx, task.IdempotencyKey, int64(task.ID), task.Payload, workerID, string(task.LeaseID)); err != nil {
				return nil, err
			}
			if resultsFile == nil {
				return nil, nil
			}
			resultsMu.Lock()
			_, err := fmt.Fprintf(resultsFile, "%d\n", task.ID)
			resultsMu.Unlock()
			return nil, err
		}, idempotency.WithHook(hook))
	}

	w := worker.New(store, handler, worker.Config{
		Queue:             *queueName,
		Concurrency:       *concurrency,
		VisibilityTimeout: *visibility,
		PollInterval:      *pollInterval,
		BaseRetryDelay:    *retryBaseDelay,
		MaxRetryDelay:     *retryMaxDelay,
		Hook:              hook,
	}, logger)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	logger.Info("worker started", "queue", *queueName, "concurrency", *concurrency)
	w.Run(ctx)
	logger.Info("worker stopped")
}
