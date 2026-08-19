// Package dlq handles what happens after a task exhausts its retries: the
// backoff math that spaces retries out before that point, and the
// list/replay operations for tasks that reached 'dead' after it. The
// pending->dead transition itself lives in queue.Store.Claim, which owns
// the fencing needed to do it safely — this package is the operator-facing
// side of the same feature.
package dlq

import (
	"math/rand/v2"
	"time"
)

// Delay computes exponential backoff with jitter for the given attempt
// (1-indexed, i.e. Task.AttemptCount right after the Claim that's about to
// retry it): base*2^(attempt-1), capped at maxDelay, plus a random jitter
// in [0, base) so many simultaneously-failing tasks don't retry in
// lockstep. attempt <= 1 is treated as 1 (a first retry backs off by
// roughly base, not more).
func Delay(attempt int, base, maxDelay time.Duration) time.Duration {
	if attempt < 1 {
		attempt = 1
	}
	if base <= 0 {
		base = time.Second
	}
	if maxDelay < base {
		maxDelay = base
	}

	d := base
	for i := 1; i < attempt && d < maxDelay; i++ {
		next := d * 2
		if next <= 0 { // overflowed time.Duration's int64 range
			d = maxDelay
			break
		}
		d = next
	}
	if d > maxDelay {
		d = maxDelay
	}

	jitter := time.Duration(rand.Int64N(int64(base)))
	return d + jitter
}
