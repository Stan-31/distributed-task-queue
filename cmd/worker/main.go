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
	retryDelay := flag.Duration("retry-delay", time.Second, "delay before a failed task becomes claimable again")
	resultsPath := flag.String("results", "", "optional: append the ID of each processed task here, one per line (used by integration tests)")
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
		if resultsFile == nil {
			return nil
		}
		resultsMu.Lock()
		_, err := fmt.Fprintf(resultsFile, "%d\n", task.ID)
		resultsMu.Unlock()
		return err
	}

	w := worker.New(store, handler, worker.Config{
		Queue:             *queueName,
		Concurrency:       *concurrency,
		VisibilityTimeout: *visibility,
		PollInterval:      *pollInterval,
		RetryDelay:        *retryDelay,
	}, logger)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	logger.Info("worker started", "queue", *queueName, "concurrency", *concurrency)
	w.Run(ctx)
	logger.Info("worker stopped")
}
