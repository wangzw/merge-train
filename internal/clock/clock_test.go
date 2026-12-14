package clock_test

import (
	"testing"
	"time"

	"github.com/wangzw/merge-train/internal/clock"
)

var _ clock.Clock = clock.Real()

// TestRealNowWithinBounds checks that Real().Now returns a time between the
// calls taken immediately before and after it.
func TestRealNowWithinBounds(t *testing.T) {
	c := clock.Real()
	before := time.Now()
	got := c.Now()
	after := time.Now()
	if got.Before(before) || got.After(after) {
		t.Fatalf("Now() = %v, want within [%v, %v]", got, before, after)
	}
}

// TestRealAfterDelaysAtLeastDuration checks that Real().After returns a
// non-nil channel that delivers a time value no earlier than d and within 2s.
func TestRealAfterDelaysAtLeastDuration(t *testing.T) {
	const d = 20 * time.Millisecond
	c := clock.Real()
	start := time.Now()
	ch := c.After(d)
	if ch == nil {
		t.Fatal("After(20ms) returned a nil channel")
	}
	select {
	case got := <-ch:
		elapsed := time.Since(start)
		if elapsed < d {
			t.Fatalf("After(20ms) delivered after %v, want at least %v", elapsed, d)
		}
		if got.Before(start.Add(d)) {
			t.Fatalf("After(20ms) delivered time %v, want no earlier than %v", got, start.Add(d))
		}
		if got.After(time.Now()) {
			t.Fatalf("After(20ms) delivered time %v after the receive", got)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("After(20ms) did not deliver within 2s")
	}
}
