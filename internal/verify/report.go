// Package verify reads a SQLite file (and the chaos controller's own
// events.jsonl) strictly after every worker process has exited, and proves
// — not assumes — that no task was ever lost or double-executed. It reuses
// existing accessors where they exist (internal/idempotency,
// internal/dlq); the handful of queries no Store method exposes (e.g.
// "tasks currently leased with an expired lease") are raw SQL against
// *sql.DB here, deliberately not new Store interface methods — this is a
// Phase-6-only need, not a Phase 1-5 contract change.
package verify

import (
	"context"
	"database/sql"
	"fmt"
	"strings"

	"github.com/Stan-31/distributed-task-queue/internal/chaos"
)

// CheckResult is one named invariant's outcome.
type CheckResult struct {
	Name   string
	Passed bool
	Detail string
}

// Report aggregates every check run against one chaos run's artifacts.
type Report struct {
	Results []CheckResult
}

func (r *Report) Passed() bool {
	for _, res := range r.Results {
		if !res.Passed {
			return false
		}
	}
	return true
}

func (r *Report) String() string {
	var b strings.Builder
	for _, res := range r.Results {
		status := "PASS"
		if !res.Passed {
			status = "FAIL"
		}
		fmt.Fprintf(&b, "[%s] %-24s %s\n", status, res.Name, res.Detail)
	}
	return b.String()
}

// Options configures RunAll.
type Options struct {
	// Queues restricts the every-task-resolves and no-zombie-leased checks
	// to these queues; empty means every queue in the file.
	Queues []string
	// RequireCoverage is what CheckCoverage demands actually happened —
	// see its own doc comment.
	RequireCoverage CoverageRequirement
}

// RunAll runs every check and returns the aggregate Report. Individual
// Check* functions remain independently callable (and independently
// unit-testable against narrower fixtures) — this is just the convenience
// entrypoint cmd/verify uses to validate a complete run.
func RunAll(ctx context.Context, db *sql.DB, events []chaos.Event, opts Options) *Report {
	return &Report{Results: []CheckResult{
		CheckNoDuplicateSideEffects(ctx, db),
		CheckEveryTaskResolves(ctx, db, events, opts.Queues),
		CheckNoZombieLeased(ctx, db, opts.Queues),
		CheckKillArtifacts(ctx, db, events),
		CheckCoverage(events, opts.RequireCoverage),
	}}
}
