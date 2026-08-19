// Command verify reads a SQLite file left behind by a chaos-controller run
// (plus its events.jsonl) strictly after every worker process has exited,
// and proves no task was ever lost or double-executed. Exit code 0 means
// every check passed; exit code 1 means at least one failed — this is
// exactly what docker-compose.yml's --exit-code-from verify surfaces.
package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/Stan-31/distributed-task-queue/internal/chaos"
	"github.com/Stan-31/distributed-task-queue/internal/storage/sqlite"
	"github.com/Stan-31/distributed-task-queue/internal/verify"
)

func main() {
	dbPath := flag.String("db", "", "path to the SQLite database file left by chaos-controller (required)")
	eventsLogPath := flag.String("events-log", "", "path to the events.jsonl chaos-controller wrote (required)")
	settleGrace := flag.Duration("settle-grace", 0, "optional extra wait before reading, in case the caller doesn't already guarantee chaos-controller has fully exited")
	queuesFlag := flag.String("queues", "", "comma-separated queue names to restrict every-task-resolves/no-zombie-leased to (default: every queue in the file)")
	flag.Parse()

	if *dbPath == "" || *eventsLogPath == "" {
		fmt.Fprintln(os.Stderr, "-db and -events-log are both required")
		os.Exit(2)
	}

	if *settleGrace > 0 {
		time.Sleep(*settleGrace)
	}

	var queues []string
	if *queuesFlag != "" {
		queues = strings.Split(*queuesFlag, ",")
	}

	events, err := chaos.ReadEvents(*eventsLogPath)
	if err != nil {
		fmt.Fprintf(os.Stderr, "read events log: %v\n", err)
		os.Exit(1)
	}

	store, err := sqlite.Open(*dbPath)
	if err != nil {
		fmt.Fprintf(os.Stderr, "open database: %v\n", err)
		os.Exit(1)
	}
	defer store.Close()

	report := verify.RunAll(context.Background(), store.DB(), events, verify.Options{
		Queues: queues,
		RequireCoverage: verify.CoverageRequirement{
			Checkpoints: chaos.AllCheckpoints,
			Random:      true,
			Replay:      true,
		},
	})

	fmt.Print(report.String())
	if !report.Passed() {
		fmt.Println("VERIFY FAILED")
		os.Exit(1)
	}
	fmt.Println("VERIFY PASSED")
}
