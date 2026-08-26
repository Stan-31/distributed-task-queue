# Failure modes and the invariants that close them

## The core problem

True exactly-once execution of an arbitrary side effect is provably
impossible in an asynchronous system: "the side effect happened" and "we
recorded that it happened" are two separate durable writes, and there is no
way to make them atomic across an arbitrary external system. What this queue
actually guarantees — and the only honest thing to guarantee — is
**effectively-once execution**: at-least-once delivery from the queue,
combined with an idempotency contract that makes the side effect's *target*
de-duplicate on a stable key. Every mechanism below exists to either
eliminate a queue-bookkeeping bug outright, or to absorb the one window that
can't be eliminated by bookkeeping alone.

## Failure modes

| # | Failure mode | Where the window is | What closes it |
|---|---|---|---|
| 1 | Crash before claim commit | Only exists if `Claim` isn't one atomic transaction | Atomic `UPDATE ... RETURNING`; no code path has a half-claimed state |
| 2 | Crash after claim, before handler starts | Between `Claim()` returning and handler invocation | Lease naturally expires; the unclaimed task self-heals back to claimable |
| 3 | **Crash AFTER side effect, BEFORE ack — the hard window** | Between the side effect succeeding and the idempotency-ledger completion write | Cannot be closed by queue logic alone — closed by "reserve before execute, idempotent target" (Phase 4) |
| 4 | Crash mid-ack (torn write) | Only exists if ack isn't one transaction | Ack is a single transaction covering task status + lease release + ledger completion |
| 5 | Lease-timeout false positive: a slow-but-alive worker A loses its lease to worker B; both may attempt the side effect | The gap between "still working" and "no heartbeat within the visibility window" | Fencing token (`current_lease_id`) rejects A's stale ack; `UNIQUE(idempotency_key)` on the side-effect table guarantees only one insert wins regardless of which worker's ack arrives |
| 6 | Clock skew between worker processes | Any lease-expiry decision made from a worker's local wall clock | All expiry timestamps are computed DB-side; a single SQLite file sidesteps skew by design |
| 7 | SQLite write contention across processes | Concurrent writes from 2+ worker processes | WAL mode + `busy_timeout` absorbs contention up to a point; `cmd/benchmark` (Phase 7) sweeps worker-process count against one shared file and reports where throughput stops climbing — surfacing that ceiling rather than hiding it |
| 8 | Killed process leaves dangling state: lease only / lease+effect / lease+effect+ledger-complete | The three sub-cases of the hard window | The verifier reconstructs each case from `tasks`, `idempotency_ledger`, `side_effects`, and `dead_letters` — cross-referenced against the chaos controller's own `events.jsonl` (`internal/chaos`), since two of the three sub-cases (a kill right after the side effect vs. right after the ledger completion write) leave *identical* final DB state and only the event log's checkpoint label tells them apart — and asserts exactly-once held in all three |

Five instrumented checkpoints drive deterministic chaos coverage of these
windows in Phase 6: `PostClaim`, `PostReserve`, `PostSideEffect` (the hard
window), `PostComplete`, `PostAck` — implemented in `internal/chaoshook`,
threaded into production code via `pkg/worker.Config.Hook` and
`internal/idempotency.Guard`'s `WithHook` option, both true no-ops unless a
chaos-controller run explicitly wires one in. `internal/chaos` drives the
real OS-process kills (`cmd/chaos-controller`); `internal/verify`
(`cmd/verify`) is the reader described in row 8 above. There is no separate
`leases` table (an earlier rough sketch mentioned one, but lease state has
always lived inline on `tasks` since Phase 2) — the event log fills that
role instead, and does it better: it records *which* checkpoint a kill
targeted, not just that a lease changed.

## Phase 7 scope

Phase 7 adds no new correctness mechanism — rows 1-6 are already closed by
Phase 1-6, and Phase 7 doesn't touch them. What it adds is a measurement:
`internal/bench` (driven by `cmd/benchmark`) spawns the same worker binary
`internal/chaos` does, as real OS processes against one shared SQLite file,
seeds a fixed batch of tasks, and sweeps the worker-process count across a
configurable list. Throughput and completion-latency percentiles (p50/p95/
p99/max) are read back from each task's `created_at`/`acked_at` columns —
already present since Phase 2 — using SQLite's own clock, the same one
every lease-expiry decision trusts, so the latency numbers are immune to
skew between the benchmark process and the workers it spawns even though
the wall-clock throughput figure is timed from the benchmark process's own
clock. Each swept worker count runs against its own fresh database file, so
one configuration's contention or leftover state can never bleed into the
next point's numbers. A dead-lettered task during a sweep is treated as a
hard error, not a data point — this benchmark's handler can't legitimately
fail, so a dead letter means the setup is broken, not that contention was
measured. The expected shape of a healthy run is throughput that climbs
with worker count and then plateaus or drops as SQLite's single-writer file
lock becomes the bottleneck; where exactly that happens is hardware- and
`-concurrency`-dependent, which is why this is a benchmark to run rather
than a number to hard-code.

## Phase 1 scope

Phase 1 is a single-process, in-memory queue. There is no idempotency ledger
and no side-effect target yet — those arrive in Phase 4. What Phase 1 has to
prove, on its own, is the foundation everything else depends on: a `Claim`
that never double-delivers a single task to two concurrent callers, and a
lease that expires and becomes reclaimable with an exact, tested boundary
(failure modes 1, 2, and half of 5 — the fencing-token half — are exercised
here; the rest need real OS processes or the idempotency layer to be
meaningful).
