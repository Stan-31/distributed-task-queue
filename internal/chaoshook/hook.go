// Package chaoshook is the instrumentation layer threaded into the real
// worker binary at five points in its production code path (Claim, the
// idempotency ledger's Reserve/side-effect/Complete sequence, and Ack). It
// is a true no-op unless a caller explicitly constructs a SocketHook — the
// worker and idempotency packages never know or care whether chaos is
// running, they just hold a Hook and call Fire.
package chaoshook

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net"
	"os"
	"time"
)

// Checkpoint names one of the five instrumented points in the worker's
// claim/reserve/execute/complete/ack sequence. These are the authoritative
// names from docs/failure-modes.md — the chaos controller and the verifier
// both key off these exact strings (the verifier via events.jsonl).
type Checkpoint string

const (
	PostClaim      Checkpoint = "PostClaim"
	PostReserve    Checkpoint = "PostReserve"
	PostSideEffect Checkpoint = "PostSideEffect"
	PostComplete   Checkpoint = "PostComplete"
	PostAck        Checkpoint = "PostAck"
)

// Hook is consulted at each instrumented checkpoint. Fire must not return
// an error: a hook that can't reach its controller (or has none configured)
// fails open, since chaos instrumentation must never be the reason a
// production task fails. Fire may block — see SocketHook's doc comment for
// why that's safe here.
type Hook interface {
	Fire(ctx context.Context, cp Checkpoint, taskID int64, leaseID string)
}

// NoOp is the default Hook for every worker process that isn't part of a
// chaos run.
type NoOp struct{}

func (NoOp) Fire(context.Context, Checkpoint, int64, string) {}

// Report is what a worker sends over the wire when it hits a checkpoint,
// and (with Decision/Timestamp appended by the controller) what gets
// persisted to events.jsonl as the chaos run's audit trail.
type Report struct {
	PID        int        `json:"pid"`
	Checkpoint Checkpoint `json:"checkpoint"`
	TaskID     int64      `json:"task_id"`
	LeaseID    string     `json:"lease_id"`
	Queue      string     `json:"queue"`
}

// Decision is the controller's reply. "proceed" is the only value ever
// sent — a kill decision sends nothing at all, since SIGKILL needs no
// cooperation from the target and a reply would just race it pointlessly.
type Decision struct {
	Action string `json:"action"`
}

const defaultReplyTimeout = 30 * time.Second

// SocketHook dials a fresh Unix connection to Path on every Fire call
// (checkpoints are rare — at most 5 per task attempt — so per-call dialing
// avoids any need for request-ID correlation over a shared connection).
// Fire blocks until the controller replies, the connection is closed out
// from under it (the controller killed this process, which is the whole
// point), ctx is canceled, or ReplyTimeout elapses — and fails open
// (returns immediately, letting the worker proceed) in every case except
// the process actually being killed, since in that case nothing resumes to
// observe the return anyway.
//
// Blocking here is safe: none of the five checkpoints fire while a SQLite
// transaction is open (each of Claim/Reserve/side-effect/Complete/Ack is
// its own already-committed statement or transaction by the time the hook
// fires), so a blocked Fire call only stalls the one goroutine that hit it.
type SocketHook struct {
	Path         string
	Queue        string
	PID          int
	ReplyTimeout time.Duration
	Log          *slog.Logger
}

// NewSocketHook builds a SocketHook for the current process, reporting to
// the controller listening at path.
func NewSocketHook(path, queue string) *SocketHook {
	return &SocketHook{
		Path:         path,
		Queue:        queue,
		PID:          os.Getpid(),
		ReplyTimeout: defaultReplyTimeout,
	}
}

func (h *SocketHook) log() *slog.Logger {
	if h.Log != nil {
		return h.Log
	}
	return slog.Default()
}

func (h *SocketHook) Fire(ctx context.Context, cp Checkpoint, taskID int64, leaseID string) {
	conn, err := net.Dial("unix", h.Path)
	if err != nil {
		h.log().Warn("chaoshook: socket unreachable, proceeding", "checkpoint", cp, "error", err)
		return
	}
	defer conn.Close()

	// A canceled ctx should unblock a pending read the same way the
	// controller killing this process would: by closing the connection out
	// from under it. This goroutine exits as soon as Fire returns (readDone
	// closes first in the normal path) or ctx is canceled, whichever is
	// first.
	readDone := make(chan struct{})
	defer close(readDone)
	go func() {
		select {
		case <-ctx.Done():
			conn.Close()
		case <-readDone:
		}
	}()

	if err := json.NewEncoder(conn).Encode(Report{
		PID: h.PID, Checkpoint: cp, TaskID: taskID, LeaseID: leaseID, Queue: h.Queue,
	}); err != nil {
		h.log().Warn("chaoshook: send failed, proceeding", "checkpoint", cp, "error", err)
		return
	}

	timeout := h.ReplyTimeout
	if timeout <= 0 {
		timeout = defaultReplyTimeout
	}
	_ = conn.SetReadDeadline(time.Now().Add(timeout))

	var d Decision
	if err := json.NewDecoder(bufio.NewReader(conn)).Decode(&d); err != nil {
		// Covers: the controller killed us (conn closed, this line never
		// actually returns because the process is gone — in every branch
		// that *does* reach here, it's a genuine failure-open case), ctx
		// cancellation (same close-triggers-error path), or a slow/wedged
		// controller hitting the read deadline.
		h.log().Warn("chaoshook: no reply, proceeding", "checkpoint", cp, "error", err)
		return
	}
	if d.Action != "proceed" {
		h.log().Warn("chaoshook: unexpected decision, proceeding anyway", "checkpoint", cp, "action", fmt.Sprintf("%q", d.Action))
	}
}
