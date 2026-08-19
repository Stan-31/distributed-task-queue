package chaoshook

import (
	"bufio"
	"context"
	"encoding/json"
	"net"
	"os"
	"testing"
	"time"
)

// shortSocketPath returns a fresh path under /tmp rather than t.TempDir():
// macOS's sockaddr_un.sun_path caps out around 104 bytes, and t.TempDir()
// nests under $TMPDIR (typically /var/folders/.../T/<long-test-name>/NNN),
// which blows past that limit and fails bind() with "invalid argument" —
// confirmed by hitting it directly while writing these tests. /tmp itself
// is short even though it's a symlink to /private/tmp; bind() only cares
// about the length of the string it's given, not the resolved target.
func shortSocketPath(t *testing.T) string {
	t.Helper()
	f, err := os.CreateTemp("/tmp", "chaos-*.sock")
	if err != nil {
		t.Fatalf("reserve socket path: %v", err)
	}
	path := f.Name()
	f.Close()
	os.Remove(path) // net.Listen creates the actual socket file itself
	t.Cleanup(func() { os.Remove(path) })
	return path
}

func listen(t *testing.T) net.Listener {
	t.Helper()
	ln, err := net.Listen("unix", shortSocketPath(t))
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	t.Cleanup(func() { ln.Close() })
	return ln
}

// acceptOne accepts a single connection, decodes the Report it sends, and
// hands both back on the returned channel so the test can control what
// happens next (reply immediately, delay, hang, or close).
func acceptOne(t *testing.T, ln net.Listener) (<-chan net.Conn, <-chan Report) {
	t.Helper()
	connCh := make(chan net.Conn, 1)
	reportCh := make(chan Report, 1)
	go func() {
		conn, err := ln.Accept()
		if err != nil {
			return
		}
		var r Report
		if err := json.NewDecoder(bufio.NewReader(conn)).Decode(&r); err != nil {
			conn.Close()
			return
		}
		reportCh <- r
		connCh <- conn
	}()
	return connCh, reportCh
}

func TestSocketHook_FireBlocksUntilReply(t *testing.T) {
	ln := listen(t)
	connCh, reportCh := acceptOne(t, ln)

	const delay = 150 * time.Millisecond
	go func() {
		conn := <-connCh
		<-reportCh
		time.Sleep(delay)
		json.NewEncoder(conn).Encode(Decision{Action: "proceed"})
		conn.Close()
	}()

	h := NewSocketHook(ln.Addr().String(), "default")
	start := time.Now()
	h.Fire(context.Background(), PostClaim, 1, "lease-1")
	elapsed := time.Since(start)

	if elapsed < delay {
		t.Fatalf("Fire returned after %v, expected to block for at least %v", elapsed, delay)
	}
}

func TestSocketHook_ReportContents(t *testing.T) {
	ln := listen(t)
	connCh, reportCh := acceptOne(t, ln)
	go func() {
		conn := <-connCh
		json.NewEncoder(conn).Encode(Decision{Action: "proceed"})
		conn.Close()
	}()

	h := NewSocketHook(ln.Addr().String(), "chaos-postreserve")
	h.Fire(context.Background(), PostReserve, 42, "lease-abc")

	select {
	case r := <-reportCh:
		if r.PID != h.PID || r.Checkpoint != PostReserve || r.TaskID != 42 ||
			r.LeaseID != "lease-abc" || r.Queue != "chaos-postreserve" {
			t.Fatalf("unexpected report: %+v", r)
		}
	case <-time.After(time.Second):
		t.Fatal("never received report")
	}
}

func TestSocketHook_FailsOpenOnDialError(t *testing.T) {
	h := NewSocketHook(shortSocketPath(t), "default")
	start := time.Now()
	h.Fire(context.Background(), PostAck, 1, "lease-1")
	if elapsed := time.Since(start); elapsed > time.Second {
		t.Fatalf("Fire took %v on a dial error, expected an immediate return", elapsed)
	}
}

func TestSocketHook_FailsOpenOnContextCancel(t *testing.T) {
	ln := listen(t)
	connCh, reportCh := acceptOne(t, ln)
	// Accept and decode the report, then hang: never reply, never close.
	// Only ctx cancellation (which closes the client's own conn) should
	// unblock Fire.
	go func() {
		conn := <-connCh
		<-reportCh
		t.Cleanup(func() { conn.Close() })
	}()

	h := NewSocketHook(ln.Addr().String(), "default")
	h.ReplyTimeout = 10 * time.Second // long enough that only ctx cancel can explain a fast return

	ctx, cancel := context.WithCancel(context.Background())
	const cancelAfter = 100 * time.Millisecond
	go func() {
		time.Sleep(cancelAfter)
		cancel()
	}()

	start := time.Now()
	h.Fire(ctx, PostSideEffect, 1, "lease-1")
	elapsed := time.Since(start)

	if elapsed < cancelAfter {
		t.Fatalf("Fire returned after %v, before the %v cancellation", elapsed, cancelAfter)
	}
	if elapsed > cancelAfter+time.Second {
		t.Fatalf("Fire returned after %v, expected it to unblock promptly after ctx cancel at %v", elapsed, cancelAfter)
	}
}

func TestSocketHook_FailsOpenOnReplyTimeout(t *testing.T) {
	ln := listen(t)
	connCh, reportCh := acceptOne(t, ln)
	go func() {
		conn := <-connCh
		<-reportCh
		// Hang: never reply, never close.
		t.Cleanup(func() { conn.Close() })
	}()

	h := NewSocketHook(ln.Addr().String(), "default")
	h.ReplyTimeout = 100 * time.Millisecond

	start := time.Now()
	h.Fire(context.Background(), PostComplete, 1, "lease-1")
	elapsed := time.Since(start)

	if elapsed < h.ReplyTimeout {
		t.Fatalf("Fire returned after %v, expected it to wait out the %v reply timeout", elapsed, h.ReplyTimeout)
	}
	if elapsed > h.ReplyTimeout+2*time.Second {
		t.Fatalf("Fire took %v to time out, expected close to %v", elapsed, h.ReplyTimeout)
	}
}

func TestNoOp_DoesNothing(t *testing.T) {
	var h NoOp
	start := time.Now()
	h.Fire(context.Background(), PostClaim, 1, "lease-1")
	if elapsed := time.Since(start); elapsed > 10*time.Millisecond {
		t.Fatalf("NoOp.Fire took %v, expected an immediate no-op return", elapsed)
	}
}
