package bench

import (
	"testing"
	"time"
)

func TestPercentiles_Empty(t *testing.T) {
	p50, p95, p99, max := percentiles(nil)
	if p50 != 0 || p95 != 0 || p99 != 0 || max != 0 {
		t.Fatalf("percentiles(nil) = %v %v %v %v, want all zero", p50, p95, p99, max)
	}
}

func TestPercentiles_Ordering(t *testing.T) {
	// 100 latencies, 1ms..100ms, fed in reverse to prove percentiles sorts
	// rather than assuming input order.
	var latencies []time.Duration
	for i := 100; i >= 1; i-- {
		latencies = append(latencies, time.Duration(i)*time.Millisecond)
	}

	p50, p95, p99, max := percentiles(latencies)

	if max != 100*time.Millisecond {
		t.Errorf("max = %v, want 100ms", max)
	}
	// p50 of a 100-element sorted slice at index int(0.5*100)=50 is the
	// 51st-smallest value (1-indexed), i.e. 51ms.
	if p50 != 51*time.Millisecond {
		t.Errorf("p50 = %v, want 51ms", p50)
	}
	if p95 != 96*time.Millisecond {
		t.Errorf("p95 = %v, want 96ms", p95)
	}
	if p99 != 100*time.Millisecond {
		t.Errorf("p99 = %v, want 100ms", p99)
	}
	if p50 > p95 || p95 > p99 || p99 > max {
		t.Errorf("percentiles not monotonic: p50=%v p95=%v p99=%v max=%v", p50, p95, p99, max)
	}
}

func TestPercentiles_SingleValue(t *testing.T) {
	p50, p95, p99, max := percentiles([]time.Duration{7 * time.Millisecond})
	if p50 != 7*time.Millisecond || p95 != 7*time.Millisecond || p99 != 7*time.Millisecond || max != 7*time.Millisecond {
		t.Errorf("single-value percentiles = %v %v %v %v, want all 7ms", p50, p95, p99, max)
	}
}

func TestParseWorkerCounts_ViaConfig(t *testing.T) {
	// setDefaults is the only exported-adjacent behavior worth pinning here
	// directly; CLI parsing itself lives in cmd/benchmark and is exercised
	// by the integration test instead.
	var cfg Config
	cfg.setDefaults()
	if cfg.WorkerCount != 1 || cfg.Concurrency != 1 || cfg.TaskCount != 1000 {
		t.Errorf("setDefaults() = %+v, want WorkerCount=1 Concurrency=1 TaskCount=1000", cfg)
	}
}
