package clock_test

import (
	"sync"
	"testing"
	"time"

	"github.com/wangzw/merge-train/internal/testkit/clock"
)

func assertSilent(t *testing.T, ch <-chan time.Time, label string) {
	t.Helper()
	select {
	case v, ok := <-ch:
		if !ok {
			t.Fatalf("%s: channel was closed", label)
		}
		t.Fatalf("%s: received unexpected time %v", label, v)
	default:
	}
}

func receiveNow(t *testing.T, ch <-chan time.Time, label string) time.Time {
	t.Helper()
	select {
	case v, ok := <-ch:
		if !ok {
			t.Fatalf("%s: channel was closed", label)
		}
		return v
	default:
		t.Fatalf("%s: no value delivered", label)
		return time.Time{}
	}
}

func assertEmptyOnce(t *testing.T, ch <-chan time.Time, label string) {
	t.Helper()
	assertSilent(t, ch, label+" after receive")
}

// TestClockInitialTimeAndAdvance checks that Now starts at the given time and
// tracks repeated positive advances while ignoring zero and negative ones.
func TestClockInitialTimeAndAdvance(t *testing.T) {
	start := time.Date(2026, 3, 4, 5, 6, 7, 8, time.UTC)
	c := clock.NewClock(start)

	if got := c.Now(); !got.Equal(start) {
		t.Fatalf("initial Now() = %v, want %v", got, start)
	}

	steps := []struct {
		advance time.Duration
		want    time.Duration
	}{
		{0, 0},
		{-time.Second, 0},
		{time.Second, time.Second},
		{2 * time.Minute, time.Second + 2*time.Minute},
		{-3 * time.Hour, time.Second + 2*time.Minute},
		{24 * time.Hour, time.Second + 2*time.Minute + 24*time.Hour},
	}
	for _, step := range steps {
		c.Advance(step.advance)
		want := start.Add(step.want)
		if got := c.Now(); !got.Equal(want) {
			t.Fatalf("after Advance(%v), Now() = %v, want %v", step.advance, got, want)
		}
	}
}

// TestAfterWaitsUntilExactDeadline checks that After stays silent before its
// deadline and delivers exactly once when Advance lands on the deadline.
func TestAfterWaitsUntilExactDeadline(t *testing.T) {
	start := time.Date(2026, 3, 4, 5, 6, 7, 0, time.UTC)
	c := clock.NewClock(start)
	ch := c.After(10 * time.Second)

	assertSilent(t, ch, "before any advance")
	c.Advance(9 * time.Second)
	assertSilent(t, ch, "one second before deadline")

	c.Advance(time.Second)
	got := receiveNow(t, ch, "at deadline")
	if want := start.Add(10 * time.Second); !got.Equal(want) {
		t.Fatalf("value at deadline = %v, want %v", got, want)
	}
	assertEmptyOnce(t, ch, "at deadline")

	c.Advance(30 * time.Second)
	assertSilent(t, ch, "after later advance")
}

// TestAfterFiresWhenAdvanceOvershootsDeadline checks that After delivers once
// when Advance moves past its deadline and never fires again.
func TestAfterFiresWhenAdvanceOvershootsDeadline(t *testing.T) {
	start := time.Date(2026, 3, 4, 5, 6, 7, 0, time.UTC)
	c := clock.NewClock(start)
	ch := c.After(5 * time.Second)

	c.Advance(8 * time.Second)
	got := receiveNow(t, ch, "overshot deadline")
	if want := start.Add(8 * time.Second); !got.Equal(want) {
		t.Fatalf("value after overshoot = %v, want current time %v", got, want)
	}
	assertEmptyOnce(t, ch, "overshot deadline")

	c.Advance(time.Hour)
	assertSilent(t, ch, "after further advance")
}

// TestMultipleWaitersFireOnlyWhenDue checks that several After waiters are
// filtered by deadline across successive advances and each delivers once.
func TestMultipleWaitersFireOnlyWhenDue(t *testing.T) {
	start := time.Date(2026, 3, 4, 5, 6, 7, 0, time.UTC)
	c := clock.NewClock(start)

	ch10a := c.After(10 * time.Second)
	ch5 := c.After(5 * time.Second)
	ch10b := c.After(10 * time.Second)
	ch25 := c.After(25 * time.Second)

	c.Advance(4 * time.Second)
	for label, ch := range map[string]<-chan time.Time{
		"deadline 5s":  ch5,
		"deadline 10a": ch10a,
		"deadline 10b": ch10b,
		"deadline 25s": ch25,
	} {
		assertSilent(t, ch, label+" at 4s")
	}

	c.Advance(time.Second)
	got := receiveNow(t, ch5, "deadline 5s at 5s")
	if want := start.Add(5 * time.Second); !got.Equal(want) {
		t.Fatalf("5s waiter value = %v, want %v", got, want)
	}
	assertEmptyOnce(t, ch5, "deadline 5s")
	assertSilent(t, ch10a, "deadline 10a at 5s")
	assertSilent(t, ch10b, "deadline 10b at 5s")
	assertSilent(t, ch25, "deadline 25s at 5s")

	c.Advance(5 * time.Second)
	for i, ch := range []<-chan time.Time{ch10a, ch10b} {
		got := receiveNow(t, ch, "deadline 10s waiter")
		if want := start.Add(10 * time.Second); !got.Equal(want) {
			t.Fatalf("10s waiter %d value = %v, want %v", i, got, want)
		}
		assertEmptyOnce(t, ch, "deadline 10s waiter")
	}
	assertSilent(t, ch25, "deadline 25s at 10s")

	c.Advance(14 * time.Second)
	assertSilent(t, ch25, "deadline 25s at 24s")

	c.Advance(time.Second)
	got = receiveNow(t, ch25, "deadline 25s at 25s")
	if want := start.Add(25 * time.Second); !got.Equal(want) {
		t.Fatalf("25s waiter value = %v, want %v", got, want)
	}
	assertEmptyOnce(t, ch25, "deadline 25s")
}

// TestAfterNonPositiveDurationDeliversImmediately checks that zero and
// negative durations return ready channels carrying the current time.
func TestAfterNonPositiveDurationDeliversImmediately(t *testing.T) {
	start := time.Date(2026, 3, 4, 5, 6, 7, 0, time.UTC)
	c := clock.NewClock(start)
	c.Advance(7 * time.Second)

	for _, d := range []time.Duration{0, -time.Nanosecond, -time.Hour} {
		current := c.Now()
		ch := c.After(d)
		got := receiveNow(t, ch, "non-positive duration")
		if !got.Equal(current) {
			t.Fatalf("After(%v) delivered %v, want %v", d, got, current)
		}
		assertEmptyOnce(t, ch, "non-positive duration")

		c.Advance(time.Minute)
		assertSilent(t, ch, "non-positive duration after advance")
	}

	before := c.Now()
	ch := c.After(0)
	c.Advance(13 * time.Second)
	got := receiveNow(t, ch, "immediate waiter after advance")
	if !got.Equal(before) {
		t.Fatalf("immediate waiter value = %v, want original current time %v", got, before)
	}
	if got.Equal(c.Now()) {
		t.Fatalf("immediate waiter unexpectedly carried advanced time %v", got)
	}
}

// TestConcurrentAdvanceAndAfter checks that concurrent Advance, After and Now
// calls are race-free and every waiter eventually delivers exactly once.
func TestConcurrentAdvanceAndAfter(t *testing.T) {
	start := time.Date(2026, 3, 4, 5, 6, 7, 0, time.UTC)
	c := clock.NewClock(start)

	const (
		waiters       = 64
		advancers     = 16
		advanceSteps  = 50
		advancePerRun = time.Millisecond
	)

	channels := make([]<-chan time.Time, waiters)
	var wg sync.WaitGroup
	for i := 0; i < waiters; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			switch i % 4 {
			case 0:
				channels[i] = c.After(0)
			case 1:
				channels[i] = c.After(-time.Second)
			case 2:
				channels[i] = c.After(500 * time.Millisecond)
			default:
				channels[i] = c.After(2 * time.Second)
			}
		}(i)
	}
	for i := 0; i < advancers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < advanceSteps; j++ {
				c.Advance(advancePerRun)
				_ = c.Now()
			}
		}()
	}
	wg.Wait()

	c.Advance(24 * time.Hour)
	finalNow := c.Now()
	for i, ch := range channels {
		got := receiveNow(t, ch, "concurrent waiter")
		if got.Before(start) || got.After(finalNow) {
			t.Fatalf("waiter %d delivered %v outside [%v, %v]", i, got, start, finalNow)
		}
		assertEmptyOnce(t, ch, "concurrent waiter")
	}
}
