package bench

import (
	"fmt"
	"strings"
	"time"
)

// FormatResults renders a sweep's results as a fixed-width table, one row
// per worker-process count. Throughput that stops climbing (or drops) as
// WorkerCount grows is the contention ceiling docs/failure-modes.md row 7
// describes landing — that's the finding this benchmark exists to surface,
// not a bug in the table.
func FormatResults(results []Result) string {
	var b strings.Builder
	fmt.Fprintf(&b, "%-8s%-6s%-8s%12s%14s%10s%10s%10s%10s\n",
		"workers", "conc", "tasks", "elapsed", "tasks/sec", "p50", "p95", "p99", "max")
	for _, r := range results {
		fmt.Fprintf(&b, "%-8d%-6d%-8d%12s%14.1f%10s%10s%10s%10s\n",
			r.Config.WorkerCount, r.Config.Concurrency, r.Config.TaskCount,
			r.Elapsed.Round(time.Millisecond), r.Throughput,
			r.P50.Round(time.Millisecond), r.P95.Round(time.Millisecond),
			r.P99.Round(time.Millisecond), r.Max.Round(time.Millisecond))
	}
	return b.String()
}
