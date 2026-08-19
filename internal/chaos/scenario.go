package chaos

import (
	"strings"
	"time"

	"github.com/Stan-31/distributed-task-queue/internal/chaoshook"
)

// Scenario configures one deterministic checkpoint-targeting chaos run: a
// batch of tasks on their own queue, processed by fresh workers, exactly
// one of which gets killed at the Occurrence-th time any worker reports
// Checkpoint.
type Scenario struct {
	Label       string // event/log label; defaults to string(Checkpoint)
	Checkpoint  chaoshook.Checkpoint
	Occurrence  int // 1-indexed; defaults to 1
	Queue       string
	TaskCount   int
	WorkerCount int
	Concurrency int
	MaxAttempts int

	Visibility    time.Duration
	PollInterval  time.Duration
	SettleTimeout time.Duration
}

func (s *Scenario) setDefaults() {
	if s.Label == "" {
		s.Label = string(s.Checkpoint)
	}
	if s.Occurrence < 1 {
		s.Occurrence = 1
	}
	if s.Queue == "" {
		s.Queue = "chaos-" + strings.ToLower(string(s.Checkpoint))
	}
	if s.TaskCount <= 0 {
		s.TaskCount = 20
	}
	if s.WorkerCount <= 0 {
		s.WorkerCount = 3
	}
	if s.Concurrency <= 0 {
		s.Concurrency = 2
	}
	if s.MaxAttempts <= 0 {
		s.MaxAttempts = 10
	}
	if s.Visibility <= 0 {
		s.Visibility = 2 * time.Second
	}
	if s.PollInterval <= 0 {
		s.PollInterval = 20 * time.Millisecond
	}
	if s.SettleTimeout <= 0 {
		s.SettleTimeout = 30 * time.Second
	}
}

// RandomConfig configures the secondary "kill at random intervals,
// uncorrelated with any checkpoint" broad-coverage pass.
type RandomConfig struct {
	Queue       string
	TaskCount   int
	WorkerCount int
	Concurrency int

	Visibility    time.Duration
	PollInterval  time.Duration
	Duration      time.Duration
	KillInterval  time.Duration
	SettleTimeout time.Duration
}

func (c *RandomConfig) setDefaults() {
	if c.Queue == "" {
		c.Queue = "chaos-random"
	}
	if c.TaskCount <= 0 {
		c.TaskCount = 40
	}
	if c.WorkerCount <= 0 {
		c.WorkerCount = 4
	}
	if c.Concurrency <= 0 {
		c.Concurrency = 2
	}
	if c.Visibility <= 0 {
		c.Visibility = 2 * time.Second
	}
	if c.PollInterval <= 0 {
		c.PollInterval = 20 * time.Millisecond
	}
	if c.Duration <= 0 {
		c.Duration = 10 * time.Second
	}
	if c.KillInterval <= 0 {
		c.KillInterval = time.Second
	}
	if c.SettleTimeout <= 0 {
		c.SettleTimeout = 30 * time.Second
	}
}

// ReplayConfig configures the 7th scenario: exhaust one task to
// dead_letters via repeated real kills at PostClaim (not a clean Nack),
// then dlq.Replay it and confirm the replay resolves cleanly — the only
// path in the default proving run that exercises the verifier's
// dead-letter-chasing logic against a real chaos-produced dead letter.
type ReplayConfig struct {
	Queue       string
	WorkerCount int
	Concurrency int
	MaxAttempts int // small, so exhaustion is fast

	Visibility    time.Duration
	PollInterval  time.Duration
	SettleTimeout time.Duration
}

func (c *ReplayConfig) setDefaults() {
	if c.Queue == "" {
		c.Queue = "chaos-replay"
	}
	if c.MaxAttempts <= 0 {
		c.MaxAttempts = 3
	}
	if c.WorkerCount <= 0 {
		// Each of the first MaxAttempts claims is killed at PostClaim, and
		// a killed worker process is gone for good — nothing respawns it
		// mid-scenario. That permanently consumes one process per kill, so
		// WorkerCount must exceed MaxAttempts or nothing survives to make
		// the exhausting claim that actually dead-letters the task (it
		// just sits stuck 'leased' forever instead) — confirmed
		// reproducible with the old WorkerCount=2/MaxAttempts=3 defaults.
		// +2 leaves one spare beyond the single required survivor.
		c.WorkerCount = c.MaxAttempts + 2
	}
	if c.Concurrency <= 0 {
		c.Concurrency = 1
	}
	if c.Visibility <= 0 {
		c.Visibility = time.Second
	}
	if c.PollInterval <= 0 {
		c.PollInterval = 20 * time.Millisecond
	}
	if c.SettleTimeout <= 0 {
		c.SettleTimeout = 30 * time.Second
	}
}

// AllCheckpoints is every checkpoint RunAll targets deterministically, in
// the order it runs them — the authoritative list from
// docs/failure-modes.md.
var AllCheckpoints = []chaoshook.Checkpoint{
	chaoshook.PostClaim,
	chaoshook.PostReserve,
	chaoshook.PostSideEffect,
	chaoshook.PostComplete,
	chaoshook.PostAck,
}

// AllConfig drives RunAll: the 5 deterministic checkpoint scenarios (shared
// knobs, one dedicated queue per checkpoint), then the random pass, then
// the replay scenario.
type AllConfig struct {
	TaskCount   int
	WorkerCount int
	Concurrency int
	Occurrence  int

	Visibility    time.Duration
	PollInterval  time.Duration
	SettleTimeout time.Duration

	RandomDuration     time.Duration
	RandomKillInterval time.Duration

	ReplayMaxAttempts int
}

func (c *AllConfig) setDefaults() {
	sc := Scenario{
		TaskCount: c.TaskCount, WorkerCount: c.WorkerCount, Concurrency: c.Concurrency,
		Visibility: c.Visibility, PollInterval: c.PollInterval, SettleTimeout: c.SettleTimeout,
	}
	sc.setDefaults()
	c.TaskCount, c.WorkerCount, c.Concurrency = sc.TaskCount, sc.WorkerCount, sc.Concurrency
	c.Visibility, c.PollInterval, c.SettleTimeout = sc.Visibility, sc.PollInterval, sc.SettleTimeout
	if c.Occurrence < 1 {
		c.Occurrence = 1
	}
	if c.RandomDuration <= 0 {
		c.RandomDuration = 10 * time.Second
	}
	if c.RandomKillInterval <= 0 {
		c.RandomKillInterval = time.Second
	}
	if c.ReplayMaxAttempts <= 0 {
		c.ReplayMaxAttempts = 3
	}
}
