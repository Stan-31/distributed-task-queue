package dlq_test

import (
	"testing"
	"time"

	"github.com/Stan-31/distributed-task-queue/internal/dlq"
)

func TestDelay_WithinBounds(t *testing.T) {
	const base = 100 * time.Millisecond
	const maxDelay = 2 * time.Second

	tests := []struct {
		attempt  int
		wantFrom time.Duration // minimum d before jitter, for this attempt
	}{
		{attempt: 0, wantFrom: base}, // treated as attempt 1
		{attempt: 1, wantFrom: base}, // base * 2^0
		{attempt: 2, wantFrom: 2 * base},
		{attempt: 3, wantFrom: 4 * base},
		{attempt: 4, wantFrom: 8 * base},
		{attempt: 10, wantFrom: maxDelay}, // long since capped
		{attempt: 1000, wantFrom: maxDelay},
	}

	for _, tt := range tests {
		for i := 0; i < 20; i++ { // jitter is random; sample repeatedly
			got := dlq.Delay(tt.attempt, base, maxDelay)
			if got < tt.wantFrom {
				t.Fatalf("attempt %d: Delay = %v, want >= %v", tt.attempt, got, tt.wantFrom)
			}
			if got > tt.wantFrom+base {
				t.Fatalf("attempt %d: Delay = %v, want <= %v (floor %v + jitter bound %v)", tt.attempt, got, tt.wantFrom+base, tt.wantFrom, base)
			}
		}
	}
}

func TestDelay_MonotonicFloorAcrossAttempts(t *testing.T) {
	const base = 50 * time.Millisecond
	const maxDelay = time.Minute

	prevMin := time.Duration(0)
	for attempt := 1; attempt <= 12; attempt++ {
		min := maxDelay
		for i := 0; i < 30; i++ {
			if d := dlq.Delay(attempt, base, maxDelay); d < min {
				min = d
			}
		}
		if min < prevMin {
			t.Fatalf("attempt %d: observed floor %v is below attempt %d's floor %v", attempt, min, attempt-1, prevMin)
		}
		prevMin = min
	}
}

func TestDelay_NeverExceedsMaxDelayPlusJitter(t *testing.T) {
	const base = 200 * time.Millisecond
	const maxDelay = 500 * time.Millisecond

	for attempt := 1; attempt <= 20; attempt++ {
		for i := 0; i < 20; i++ {
			d := dlq.Delay(attempt, base, maxDelay)
			if d > maxDelay+base {
				t.Fatalf("attempt %d: Delay = %v, want <= maxDelay+base = %v", attempt, d, maxDelay+base)
			}
		}
	}
}

func TestDelay_HandlesZeroAndNegativeInputsWithoutPanicking(t *testing.T) {
	cases := []struct {
		attempt        int
		base, maxDelay time.Duration
	}{
		{attempt: -5, base: 0, maxDelay: 0},
		{attempt: 0, base: -time.Second, maxDelay: -time.Second},
		{attempt: 1, base: time.Second, maxDelay: 0}, // maxDelay < base
	}
	for _, c := range cases {
		d := dlq.Delay(c.attempt, c.base, c.maxDelay)
		if d < 0 {
			t.Fatalf("Delay(%d, %v, %v) = %v, want non-negative", c.attempt, c.base, c.maxDelay, d)
		}
	}
}
