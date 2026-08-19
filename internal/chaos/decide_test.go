package chaos

import (
	"testing"

	"github.com/Stan-31/distributed-task-queue/internal/chaoshook"
)

func TestOccurrenceTracker_FiresOnceAtTargetOccurrence(t *testing.T) {
	tr := newOccurrenceTracker(chaoshook.PostSideEffect, 3)

	// Occurrences 1 and 2 of the target checkpoint: not yet.
	if tr.decide(chaoshook.PostSideEffect) {
		t.Fatal("fired on occurrence 1, want occurrence 3")
	}
	if tr.decide(chaoshook.PostSideEffect) {
		t.Fatal("fired on occurrence 2, want occurrence 3")
	}
	// Other checkpoints in between never count toward the target.
	if tr.decide(chaoshook.PostAck) {
		t.Fatal("fired on an unrelated checkpoint")
	}
	if !tr.decide(chaoshook.PostSideEffect) {
		t.Fatal("did not fire on occurrence 3")
	}
	if !tr.killTriggered() {
		t.Fatal("killTriggered() false after a kill decision")
	}
	// Never fires again, even for more occurrences of the same checkpoint.
	if tr.decide(chaoshook.PostSideEffect) {
		t.Fatal("fired a second time")
	}
}

func TestOccurrenceTracker_IgnoresOtherCheckpoints(t *testing.T) {
	tr := newOccurrenceTracker(chaoshook.PostClaim, 1)
	for _, cp := range []chaoshook.Checkpoint{chaoshook.PostReserve, chaoshook.PostSideEffect, chaoshook.PostComplete, chaoshook.PostAck} {
		if tr.decide(cp) {
			t.Fatalf("fired on %s, target is PostClaim", cp)
		}
	}
	if tr.killTriggered() {
		t.Fatal("killTriggered() true before the target checkpoint was ever seen")
	}
	if !tr.decide(chaoshook.PostClaim) {
		t.Fatal("did not fire on the first PostClaim")
	}
}

func TestOccurrenceTracker_ConcurrentDecidesFireExactlyOnce(t *testing.T) {
	tr := newOccurrenceTracker(chaoshook.PostReserve, 10)
	fires := make(chan bool, 50)
	done := make(chan struct{})
	for i := 0; i < 50; i++ {
		go func() {
			fires <- tr.decide(chaoshook.PostReserve)
			done <- struct{}{}
		}()
	}
	for i := 0; i < 50; i++ {
		<-done
	}
	close(fires)
	n := 0
	for f := range fires {
		if f {
			n++
		}
	}
	if n != 1 {
		t.Fatalf("got %d kill decisions across 50 concurrent calls, want exactly 1", n)
	}
}

func TestEveryOccurrenceTracker_FiresUpToCap(t *testing.T) {
	tr := newEveryOccurrenceTracker(chaoshook.PostClaim, 3)
	for i := 0; i < 3; i++ {
		if !tr.decide(chaoshook.PostClaim) {
			t.Fatalf("did not fire on PostClaim occurrence %d (cap 3)", i+1)
		}
	}
	if tr.decide(chaoshook.PostClaim) {
		t.Fatal("fired past the cap")
	}
	if got := tr.killCount(); got != 3 {
		t.Fatalf("killCount() = %d, want 3", got)
	}
}

func TestEveryOccurrenceTracker_IgnoresOtherCheckpoints(t *testing.T) {
	tr := newEveryOccurrenceTracker(chaoshook.PostClaim, 5)
	if tr.decide(chaoshook.PostAck) {
		t.Fatal("fired on an unrelated checkpoint")
	}
	if got := tr.killCount(); got != 0 {
		t.Fatalf("killCount() = %d, want 0", got)
	}
}
