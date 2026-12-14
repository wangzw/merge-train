package github

import (
	"context"
	"errors"
	"net/http"
	"runtime"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type fakeClock struct {
	mu  sync.Mutex
	now time.Time
}

func newFakeClock() *fakeClock {
	return &fakeClock{now: time.Unix(1700000000, 0)}
}

func (c *fakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *fakeClock) Advance(d time.Duration) {
	c.mu.Lock()
	c.now = c.now.Add(d)
	c.mu.Unlock()
}

type fakeAfterCall struct {
	d  time.Duration
	ch chan time.Time
}

func (c *fakeAfterCall) fire(now time.Time) {
	select {
	case c.ch <- now:
	default:
	}
}

type fakeAfter struct {
	mu      sync.Mutex
	calls   []*fakeAfterCall
	created chan *fakeAfterCall
}

func newFakeAfter() *fakeAfter {
	return &fakeAfter{created: make(chan *fakeAfterCall, 64)}
}

func (f *fakeAfter) After(d time.Duration) <-chan time.Time {
	ch := make(chan time.Time, 1)
	call := &fakeAfterCall{d: d, ch: ch}
	f.mu.Lock()
	f.calls = append(f.calls, call)
	f.mu.Unlock()
	f.created <- call
	return ch
}

func (f *fakeAfter) next(t *testing.T) *fakeAfterCall {
	t.Helper()
	select {
	case call := <-f.created:
		return call
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for After call")
		return nil
	}
}

func (f *fakeAfter) count() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.calls)
}

func recvErr(t *testing.T, ch <-chan error) error {
	t.Helper()
	select {
	case err := <-ch:
		return err
	case <-time.After(2 * time.Second):
		t.Fatal("acquire did not return")
		return nil
	}
}

func waitForWaiters(t *testing.T, g *gate, n int) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for {
		g.mu.Lock()
		got := len(g.waiters)
		g.mu.Unlock()
		if got >= n {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("waiters = %d, want at least %d", got, n)
		}
		runtime.Gosched()
	}
}

// TestGateWaitTakesLaterOfPrimaryAndSecondary checks that primary reset and
// secondary retry-after windows wait for the later deadline.
func TestGateWaitTakesLaterOfPrimaryAndSecondary(t *testing.T) {
	cases := []struct {
		name   string
		status int
		retry  time.Duration
		reset  time.Duration
		want   time.Duration
	}{
		{name: "429 reset later", status: http.StatusTooManyRequests, retry: 30 * time.Second, reset: 120 * time.Second, want: 120 * time.Second},
		{name: "429 retry later", status: http.StatusTooManyRequests, retry: 120 * time.Second, reset: 30 * time.Second, want: 120 * time.Second},
		{name: "403 secondary reset later", status: http.StatusForbidden, retry: 30 * time.Second, reset: 120 * time.Second, want: 120 * time.Second},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			clk := newFakeClock()
			after := newFakeAfter()
			g := newGate(Budget{}, clk.Now, after.After)
			tick := newTickCounter(64)
			h := http.Header{}
			h.Set("X-RateLimit-Remaining", "0")
			h.Set("X-RateLimit-Limit", "5000")
			h.Set("X-RateLimit-Reset", strconv.FormatInt(clk.Now().Add(tc.reset).Unix(), 10))
			h.Set("Retry-After", strconv.Itoa(int(tc.retry/time.Second)))
			g.observe(tc.status, h, clk.Now())

			errCh := make(chan error, 1)
			go func() {
				errCh <- g.acquire(context.Background(), judgment, tick)
			}()
			call := after.next(t)
			if call.d != tc.want {
				t.Fatalf("After duration = %v, want %v", call.d, tc.want)
			}
			select {
			case err := <-errCh:
				t.Fatalf("acquire returned before window elapsed: %v", err)
			default:
			}
			clk.Advance(tc.want)
			call.fire(clk.Now())
			if err := recvErr(t, errCh); err != nil {
				t.Fatalf("acquire error = %v, want nil", err)
			}
		})
	}
}

// TestGatePrimaryRateLimitWaitsReset checks that an exhausted primary quota
// blocks requests until the reset time.
func TestGatePrimaryRateLimitWaitsReset(t *testing.T) {
	t.Run("403 remaining zero", func(t *testing.T) {
		clk := newFakeClock()
		after := newFakeAfter()
		g := newGate(Budget{}, clk.Now, after.After)
		h := http.Header{}
		h.Set("X-RateLimit-Remaining", "0")
		h.Set("X-RateLimit-Reset", strconv.FormatInt(clk.Now().Add(45*time.Second).Unix(), 10))
		g.observe(http.StatusForbidden, h, clk.Now())

		errCh := make(chan error, 1)
		go func() {
			errCh <- g.acquire(context.Background(), judgment, newTickCounter(64))
		}()
		call := after.next(t)
		if call.d != 45*time.Second {
			t.Fatalf("After duration = %v, want 45s", call.d)
		}
		clk.Advance(45 * time.Second)
		call.fire(clk.Now())
		if err := recvErr(t, errCh); err != nil {
			t.Fatalf("acquire error = %v, want nil", err)
		}
	})

	t.Run("200 remaining zero", func(t *testing.T) {
		clk := newFakeClock()
		after := newFakeAfter()
		g := newGate(Budget{}, clk.Now, after.After)
		h := http.Header{}
		h.Set("X-RateLimit-Remaining", "0")
		h.Set("X-RateLimit-Reset", strconv.FormatInt(clk.Now().Add(20*time.Second).Unix(), 10))
		g.observe(http.StatusOK, h, clk.Now())

		errCh := make(chan error, 1)
		go func() {
			errCh <- g.acquire(context.Background(), emergency, newTickCounter(64))
		}()
		call := after.next(t)
		if call.d != 20*time.Second {
			t.Fatalf("After duration = %v, want 20s", call.d)
		}
		clk.Advance(20 * time.Second)
		call.fire(clk.Now())
		if err := recvErr(t, errCh); err != nil {
			t.Fatalf("emergency acquire error = %v, want nil", err)
		}
	})
}

// TestGateSecondaryDefaultSixtySeconds checks that secondary limits without a
// usable retry-after wait 60 seconds, and that HTTP-date retry-after is parsed.
func TestGateSecondaryDefaultSixtySeconds(t *testing.T) {
	t.Run("429 missing retry-after", func(t *testing.T) {
		clk := newFakeClock()
		after := newFakeAfter()
		g := newGate(Budget{}, clk.Now, after.After)
		g.observe(http.StatusTooManyRequests, http.Header{}, clk.Now())
		errCh := make(chan error, 1)
		go func() {
			errCh <- g.acquire(context.Background(), judgment, newTickCounter(64))
		}()
		call := after.next(t)
		if call.d != 60*time.Second {
			t.Fatalf("After duration = %v, want 60s", call.d)
		}
		clk.Advance(60 * time.Second)
		call.fire(clk.Now())
		if err := recvErr(t, errCh); err != nil {
			t.Fatalf("acquire error = %v, want nil", err)
		}
	})

	t.Run("403 empty retry-after with secondary marker", func(t *testing.T) {
		clk := newFakeClock()
		after := newFakeAfter()
		g := newGate(Budget{}, clk.Now, after.After)
		h := http.Header{}
		h["Retry-After"] = []string{""}
		body := []byte(`{"message":"You have exceeded a secondary rate limit"}`)
		g.observeResponse(http.StatusForbidden, h, body, clk.Now())
		errCh := make(chan error, 1)
		go func() {
			errCh <- g.acquire(context.Background(), judgment, newTickCounter(64))
		}()
		call := after.next(t)
		if call.d != 60*time.Second {
			t.Fatalf("After duration = %v, want 60s", call.d)
		}
		clk.Advance(60 * time.Second)
		call.fire(clk.Now())
		if err := recvErr(t, errCh); err != nil {
			t.Fatalf("acquire error = %v, want nil", err)
		}
	})

	t.Run("403 secondary marker body", func(t *testing.T) {
		clk := newFakeClock()
		after := newFakeAfter()
		g := newGate(Budget{}, clk.Now, after.After)
		h := http.Header{}
		h.Set("X-RateLimit-Remaining", "4999")
		body := []byte(`{"message":"You have exceeded a secondary rate limit. Please wait."}`)
		g.observeResponse(http.StatusForbidden, h, body, clk.Now())
		errCh := make(chan error, 1)
		go func() {
			errCh <- g.acquire(context.Background(), judgment, newTickCounter(64))
		}()
		call := after.next(t)
		if call.d != 60*time.Second {
			t.Fatalf("After duration = %v, want 60s", call.d)
		}
		clk.Advance(60 * time.Second)
		call.fire(clk.Now())
		if err := recvErr(t, errCh); err != nil {
			t.Fatalf("acquire error = %v, want nil", err)
		}
	})

	t.Run("retry-after HTTP date", func(t *testing.T) {
		clk := newFakeClock()
		after := newFakeAfter()
		g := newGate(Budget{}, clk.Now, after.After)
		h := http.Header{}
		h.Set("Retry-After", clk.Now().Add(45*time.Second).UTC().Format(http.TimeFormat))
		g.observe(http.StatusTooManyRequests, h, clk.Now())
		errCh := make(chan error, 1)
		go func() {
			errCh <- g.acquire(context.Background(), judgment, newTickCounter(64))
		}()
		call := after.next(t)
		if call.d != 45*time.Second {
			t.Fatalf("After duration = %v, want 45s", call.d)
		}
		clk.Advance(45 * time.Second)
		call.fire(clk.Now())
		if err := recvErr(t, errCh); err != nil {
			t.Fatalf("acquire error = %v, want nil", err)
		}
	})
}

// TestGate304UpdatesQuotaHeaders checks that a 304 response updates quota
// headers, clears backoff, and reloads reserve and refill settings.
func TestGate304UpdatesQuotaHeaders(t *testing.T) {
	clk := newFakeClock()
	after := newFakeAfter()
	g := newGate(Budget{}, clk.Now, after.After)
	g.recordTransportError()
	if g.backoffAttempt == 0 {
		t.Fatal("recordTransportError did not enter backoff")
	}

	resetAt := clk.Now().Add(time.Hour)
	h := http.Header{}
	h.Set("X-RateLimit-Limit", "4000")
	h.Set("X-RateLimit-Remaining", "3200")
	h.Set("X-RateLimit-Reset", strconv.FormatInt(resetAt.Unix(), 10))
	h.Set("X-RateLimit-Resource", "core")
	g.observe(http.StatusNotModified, h, clk.Now())

	if g.limit != 4000 {
		t.Fatalf("limit = %d, want 4000", g.limit)
	}
	if g.remaining != 3200 {
		t.Fatalf("remaining = %d, want 3200", g.remaining)
	}
	if !g.resetAt.Equal(resetAt) {
		t.Fatalf("resetAt = %v, want %v", g.resetAt, resetAt)
	}
	if g.resource != "core" {
		t.Fatalf("resource = %q, want core", g.resource)
	}
	if g.reserve != 400 {
		t.Fatalf("reserve = %d, want 400", g.reserve)
	}
	if g.tokens != 3200 {
		t.Fatalf("tokens = %v, want 3200", g.tokens)
	}
	wantRefill := 0.8 * float64(4000) / 3600.0
	if diff := g.refillPerSecond - wantRefill; diff > 1e-12 || diff < -1e-12 {
		t.Fatalf("refillPerSecond = %v, want %v", g.refillPerSecond, wantRefill)
	}
	if g.resetPending {
		t.Fatal("304 with positive remaining must not mark reset pending")
	}
	if g.backoffAttempt != 0 || g.backoff != 0 {
		t.Fatalf("304 did not clear backoff: attempt=%d backoff=%v", g.backoffAttempt, g.backoff)
	}

	h2 := http.Header{}
	h2.Set("X-RateLimit-Limit", "4000")
	h2.Set("X-RateLimit-Remaining", "300")
	g.observe(http.StatusNotModified, h2, clk.Now())
	if g.tokens != 300 {
		t.Fatalf("tokens after second 304 = %v, want 300", g.tokens)
	}
	tick := newTickCounter(64)
	if err := g.acquire(context.Background(), judgment, tick); !errors.Is(err, errBudgetExhausted) {
		t.Fatalf("judgment acquire error = %v, want errBudgetExhausted", err)
	}
	if after.count() != 0 {
		t.Fatalf("After called %d times, want 0", after.count())
	}
	if tick.count() != 0 {
		t.Fatalf("tick count = %d, want 0", tick.count())
	}
}

// TestGateWaitContextCancelReturnsCtxErr checks that cancelling a waiting
// acquire returns ctx.Err and removes the waiter from the queue.
func TestGateWaitContextCancelReturnsCtxErr(t *testing.T) {
	clk := newFakeClock()
	after := newFakeAfter()
	g := newGate(Budget{}, clk.Now, after.After)
	h := http.Header{}
	h.Set("Retry-After", "60")
	g.observe(http.StatusTooManyRequests, h, clk.Now())

	ctx, cancel := context.WithCancel(context.Background())
	errCh := make(chan error, 1)
	tick := newTickCounter(64)
	go func() {
		errCh <- g.acquire(ctx, judgment, tick)
	}()
	call := after.next(t)
	if call.d != 60*time.Second {
		t.Fatalf("After duration = %v, want 60s", call.d)
	}
	cancel()
	err := recvErr(t, errCh)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("acquire error = %v, want context.Canceled", err)
	}
	if err != ctx.Err() {
		t.Fatalf("acquire error = %v, want ctx.Err() %v", err, ctx.Err())
	}
	if errors.Is(err, errBudgetExhausted) {
		t.Fatal("cancellation must not report budget exhaustion")
	}
	g.mu.Lock()
	waiters := len(g.waiters)
	g.mu.Unlock()
	if waiters != 0 {
		t.Fatalf("waiters after cancel = %d, want 0", waiters)
	}
	if tick.count() != 0 {
		t.Fatalf("tick count after cancel = %d, want 0", tick.count())
	}
	if after.count() != 1 {
		t.Fatalf("After called %d times, want 1", after.count())
	}
}

// TestGateReserveBoundaryRejectsOptionalWithoutWaiting checks that judgment and
// discovery reject at the reserve without waiting while emergency and write pass.
func TestGateReserveBoundaryRejectsOptionalWithoutWaiting(t *testing.T) {
	clk := newFakeClock()
	after := newFakeAfter()
	g := newGate(Budget{}, clk.Now, after.After)
	h := http.Header{}
	h.Set("X-RateLimit-Limit", "5000")
	h.Set("X-RateLimit-Remaining", "500")
	g.observe(http.StatusOK, h, clk.Now())
	if g.reserve != 500 {
		t.Fatalf("reserve = %d, want 500", g.reserve)
	}
	tick := newTickCounter(64)
	if err := g.acquire(context.Background(), judgment, tick); !errors.Is(err, errBudgetExhausted) {
		t.Fatalf("judgment at reserve error = %v, want errBudgetExhausted", err)
	}
	if err := g.acquire(context.Background(), discovery, tick); !errors.Is(err, errBudgetExhausted) {
		t.Fatalf("discovery at reserve error = %v, want errBudgetExhausted", err)
	}
	if err := g.acquire(context.Background(), emergency, tick); err != nil {
		t.Fatalf("emergency at reserve error = %v, want nil", err)
	}
	if err := g.acquire(context.Background(), write, tick); err != nil {
		t.Fatalf("write at reserve error = %v, want nil", err)
	}
	if after.count() != 0 {
		t.Fatalf("After called %d times, want 0", after.count())
	}
	if tick.count() != 2 {
		t.Fatalf("tick count = %d, want 2", tick.count())
	}

	after2 := newFakeAfter()
	g2 := newGate(Budget{}, clk.Now, after2.After)
	h2 := http.Header{}
	h2.Set("X-RateLimit-Limit", "5000")
	h2.Set("X-RateLimit-Remaining", "501")
	g2.observe(http.StatusOK, h2, clk.Now())
	tick2 := newTickCounter(64)
	if err := g2.acquire(context.Background(), judgment, tick2); err != nil {
		t.Fatalf("judgment above reserve error = %v, want nil", err)
	}
	if err := g2.acquire(context.Background(), judgment, tick2); !errors.Is(err, errBudgetExhausted) {
		t.Fatalf("judgment after consuming last reserve token error = %v, want errBudgetExhausted", err)
	}
	if after2.count() != 0 {
		t.Fatalf("After called %d times, want 0", after2.count())
	}
}

// TestGateWriteRejectsWhenTokensExhaustedAndEmergencyBypasses checks that write
// rejects at zero tokens while emergency requests still pass.
func TestGateWriteRejectsWhenTokensExhaustedAndEmergencyBypasses(t *testing.T) {
	clk := newFakeClock()
	after := newFakeAfter()
	g := newGate(Budget{limit: 1}, clk.Now, after.After)
	tick := newTickCounter(64)
	if err := g.acquire(context.Background(), write, tick); err != nil {
		t.Fatalf("first write error = %v, want nil", err)
	}
	if err := g.acquire(context.Background(), write, tick); !errors.Is(err, errBudgetExhausted) {
		t.Fatalf("second write error = %v, want errBudgetExhausted", err)
	}
	if err := g.acquire(context.Background(), judgment, tick); !errors.Is(err, errBudgetExhausted) {
		t.Fatalf("judgment with zero tokens error = %v, want errBudgetExhausted", err)
	}
	if err := g.acquire(context.Background(), discovery, tick); !errors.Is(err, errBudgetExhausted) {
		t.Fatalf("discovery with zero tokens error = %v, want errBudgetExhausted", err)
	}
	if err := g.acquire(context.Background(), emergency, tick); err != nil {
		t.Fatalf("emergency with zero tokens error = %v, want nil", err)
	}
	if err := g.acquire(context.Background(), emergency, tick); err != nil {
		t.Fatalf("second emergency with zero tokens error = %v, want nil", err)
	}
	if after.count() != 0 {
		t.Fatalf("After called %d times, want 0", after.count())
	}
	if tick.count() != 3 {
		t.Fatalf("tick count = %d, want 3", tick.count())
	}
}

// TestGateHighPriorityConsumesLastTokenBeforeLow checks that a queued emergency
// request takes the last token ahead of a queued write request.
func TestGateHighPriorityConsumesLastTokenBeforeLow(t *testing.T) {
	clk := newFakeClock()
	after := newFakeAfter()
	g := newGate(Budget{limit: 1}, clk.Now, after.After)
	h := http.Header{}
	h.Set("Retry-After", "30")
	g.observe(http.StatusTooManyRequests, h, clk.Now())

	tick := newTickCounter(64)
	lowCh := make(chan error, 1)
	highCh := make(chan error, 1)
	go func() {
		lowCh <- g.acquire(context.Background(), write, tick)
	}()
	lowCall := after.next(t)
	if lowCall.d != 30*time.Second {
		t.Fatalf("low After duration = %v, want 30s", lowCall.d)
	}
	go func() {
		highCh <- g.acquire(context.Background(), emergency, tick)
	}()
	highCall := after.next(t)
	if highCall.d != 30*time.Second {
		t.Fatalf("high After duration = %v, want 30s", highCall.d)
	}
	waitForWaiters(t, g, 2)

	clk.Advance(30 * time.Second)
	lowCall.fire(clk.Now())
	highCall.fire(clk.Now())

	highErr := recvErr(t, highCh)
	lowErr := recvErr(t, lowCh)
	if highErr != nil {
		t.Fatalf("emergency acquire error = %v, want nil", highErr)
	}
	if !errors.Is(lowErr, errBudgetExhausted) {
		t.Fatalf("write acquire error = %v, want errBudgetExhausted", lowErr)
	}
	if tick.count() != 1 {
		t.Fatalf("tick count = %d, want 1", tick.count())
	}
	if err := g.acquire(context.Background(), write, tick); !errors.Is(err, errBudgetExhausted) {
		t.Fatalf("write after last token error = %v, want errBudgetExhausted", err)
	}
	if err := g.acquire(context.Background(), emergency, tick); err != nil {
		t.Fatalf("emergency after last token error = %v, want nil", err)
	}
}

// TestGateFIFOWithinSamePriority checks that same-priority waiters are admitted
// in arrival order.
func TestGateFIFOWithinSamePriority(t *testing.T) {
	clk := newFakeClock()
	after := newFakeAfter()
	g := newGate(Budget{limit: 1}, clk.Now, after.After)
	h := http.Header{}
	h.Set("Retry-After", "20")
	g.observe(http.StatusTooManyRequests, h, clk.Now())

	firstCh := make(chan error, 1)
	secondCh := make(chan error, 1)
	go func() {
		firstCh <- g.acquire(context.Background(), write, newTickCounter(64))
	}()
	firstCall := after.next(t)
	if firstCall.d != 20*time.Second {
		t.Fatalf("first After duration = %v, want 20s", firstCall.d)
	}
	go func() {
		secondCh <- g.acquire(context.Background(), write, newTickCounter(64))
	}()
	secondCall := after.next(t)
	if secondCall.d != 20*time.Second {
		t.Fatalf("second After duration = %v, want 20s", secondCall.d)
	}
	waitForWaiters(t, g, 2)

	clk.Advance(20 * time.Second)
	secondCall.fire(clk.Now())
	firstCall.fire(clk.Now())
	firstErr := recvErr(t, firstCh)
	secondErr := recvErr(t, secondCh)
	if firstErr != nil {
		t.Fatalf("first write error = %v, want nil", firstErr)
	}
	if !errors.Is(secondErr, errBudgetExhausted) {
		t.Fatalf("second write error = %v, want errBudgetExhausted", secondErr)
	}
}

// TestGateNonRateLimit403DoesNotWait checks that a non-rate-limit 403 opens no
// wait window.
func TestGateNonRateLimit403DoesNotWait(t *testing.T) {
	clk := newFakeClock()
	after := newFakeAfter()
	g := newGate(Budget{}, clk.Now, after.After)
	h := http.Header{}
	h.Set("X-RateLimit-Limit", "5000")
	h.Set("X-RateLimit-Remaining", "4999")
	h.Set("X-RateLimit-Reset", strconv.FormatInt(clk.Now().Add(time.Hour).Unix(), 10))
	g.observe(http.StatusForbidden, h, clk.Now())
	if g.resetPending {
		t.Fatal("non-rate-limit 403 marked reset pending")
	}
	if !g.secondaryUntil.IsZero() {
		t.Fatalf("secondaryUntil = %v, want zero", g.secondaryUntil)
	}
	if err := g.acquire(context.Background(), emergency, newTickCounter(64)); err != nil {
		t.Fatalf("emergency acquire error = %v, want nil", err)
	}
	if after.count() != 0 {
		t.Fatalf("After called %d times, want 0", after.count())
	}
}

// TestBackoffExponentialCapAndReset checks that backoff starts at 1s, doubles,
// caps at the maximum, and resets on success.
func TestBackoffExponentialCapAndReset(t *testing.T) {
	clk := newFakeClock()
	after := newFakeAfter()
	g := newGate(Budget{backoffMax: 5 * time.Second}, clk.Now, after.After)
	g.jitter = func(limit time.Duration) time.Duration { return limit }

	want := []time.Duration{
		time.Second,
		2 * time.Second,
		4 * time.Second,
		5 * time.Second,
		5 * time.Second,
	}
	for i, wantDelay := range want {
		g.recordTransportError()
		if g.backoff != wantDelay {
			t.Fatalf("failure %d: backoff = %v, want %v", i+1, g.backoff, wantDelay)
		}
		if !g.backoffUntil.Equal(clk.Now().Add(wantDelay)) {
			t.Fatalf("failure %d: backoffUntil = %v, want %v", i+1, g.backoffUntil, clk.Now().Add(wantDelay))
		}
	}

	g.observe(http.StatusInternalServerError, nil, clk.Now())
	if g.backoff != 5*time.Second || g.backoffAttempt != len(want)+1 {
		t.Fatalf("after 500: backoff=%v attempt=%d, want 5s attempt=%d", g.backoff, g.backoffAttempt, len(want)+1)
	}

	g.recordSuccess()
	if g.backoff != 0 || g.backoffAttempt != 0 || g.probeInFlight || !g.backoffUntil.IsZero() {
		t.Fatalf("recordSuccess left backoff state: backoff=%v attempt=%d probe=%v until=%v",
			g.backoff, g.backoffAttempt, g.probeInFlight, g.backoffUntil)
	}

	g.recordTransportError()
	if g.backoff != time.Second || g.backoffAttempt != 1 {
		t.Fatalf("backoff after reset = %v attempt=%d, want 1s attempt=1", g.backoff, g.backoffAttempt)
	}
	g.observe(http.StatusNotModified, nil, clk.Now())
	if g.backoff != 0 || g.backoffAttempt != 0 {
		t.Fatalf("304 did not clear backoff: backoff=%v attempt=%d", g.backoff, g.backoffAttempt)
	}
}

// TestBackoffFullJitterRange checks that full jitter stays within the capped
// exponential range.
func TestBackoffFullJitterRange(t *testing.T) {
	clk := newFakeClock()
	after := newFakeAfter()
	g := newGate(Budget{backoffMax: 8 * time.Second}, clk.Now, after.After)

	for attempt := 0; attempt < 8; attempt++ {
		capDelay := time.Second << attempt
		if capDelay > 8*time.Second {
			capDelay = 8 * time.Second
		}
		g.recordTransportError()
		if g.backoff < 0 || g.backoff > capDelay {
			t.Fatalf("attempt %d: backoff = %v, want within [0, %v]", attempt, g.backoff, capDelay)
		}
		if g.backoff > g.backoffMax {
			t.Fatalf("attempt %d: backoff = %v exceeds max %v", attempt, g.backoff, g.backoffMax)
		}
	}

	sawPositive := false
	for i := 0; i < 128; i++ {
		fresh := newGate(Budget{backoffMax: 8 * time.Second}, clk.Now, after.After)
		fresh.recordTransportError()
		if fresh.backoff < 0 || fresh.backoff > time.Second {
			t.Fatalf("first failure backoff = %v, want within [0, 1s]", fresh.backoff)
		}
		if fresh.backoff > 0 {
			sawPositive = true
		}
	}
	if !sawPositive {
		t.Fatal("full jitter never produced a positive first delay")
	}
	if fullJitter(0) != 0 {
		t.Fatalf("fullJitter(0) = %v, want 0", fullJitter(0))
	}
}

// TestBackoffProbeSingleAndSuccessReset checks that backoff admits one probe,
// blocks peers behind it, and clears after success.
func TestBackoffProbeSingleAndSuccessReset(t *testing.T) {
	clk := newFakeClock()
	after := newFakeAfter()
	g := newGate(Budget{backoffMax: 10 * time.Second}, clk.Now, after.After)
	g.jitter = func(limit time.Duration) time.Duration { return limit }
	g.recordTransportError()
	if g.backoff != time.Second {
		t.Fatalf("initial backoff = %v, want 1s", g.backoff)
	}

	tick := newTickCounter(64)
	firstCh := make(chan error, 1)
	go func() {
		firstCh <- g.acquire(context.Background(), emergency, tick)
	}()
	firstCall := after.next(t)
	if firstCall.d != time.Second {
		t.Fatalf("probe After duration = %v, want 1s", firstCall.d)
	}
	clk.Advance(time.Second)
	firstCall.fire(clk.Now())
	if err := recvErr(t, firstCh); err != nil {
		t.Fatalf("probe acquire error = %v, want nil", err)
	}
	g.mu.Lock()
	probe := g.probeInFlight
	attempt := g.backoffAttempt
	g.mu.Unlock()
	if !probe || attempt != 1 {
		t.Fatalf("after probe: probeInFlight=%v attempt=%d, want true, 1", probe, attempt)
	}

	secondCh := make(chan error, 1)
	go func() {
		secondCh <- g.acquire(context.Background(), emergency, tick)
	}()
	waitForWaiters(t, g, 1)
	select {
	case err := <-secondCh:
		t.Fatalf("second request returned while probe in flight: %v", err)
	default:
	}
	if after.count() != 1 {
		t.Fatalf("After called %d times while waiting for probe, want 1", after.count())
	}
	g.recordSuccess()
	if err := recvErr(t, secondCh); err != nil {
		t.Fatalf("post-probe acquire error = %v, want nil", err)
	}
	g.mu.Lock()
	backoff := g.backoff
	attempt = g.backoffAttempt
	probe = g.probeInFlight
	until := g.backoffUntil
	g.mu.Unlock()
	if backoff != 0 || attempt != 0 || probe || !until.IsZero() {
		t.Fatalf("recordSuccess state: backoff=%v attempt=%d probe=%v until=%v", backoff, attempt, probe, until)
	}
}

// TestBackoffProbeFailureDoublesWait checks that a failed probe doubles the next
// backoff wait.
func TestBackoffProbeFailureDoublesWait(t *testing.T) {
	clk := newFakeClock()
	after := newFakeAfter()
	g := newGate(Budget{backoffMax: 10 * time.Second}, clk.Now, after.After)
	g.jitter = func(limit time.Duration) time.Duration { return limit }
	g.recordTransportError()
	firstCallCh := make(chan error, 1)
	go func() {
		firstCallCh <- g.acquire(context.Background(), emergency, newTickCounter(64))
	}()
	call := after.next(t)
	if call.d != time.Second {
		t.Fatalf("first wait = %v, want 1s", call.d)
	}
	clk.Advance(time.Second)
	call.fire(clk.Now())
	if err := recvErr(t, firstCallCh); err != nil {
		t.Fatalf("probe acquire error = %v, want nil", err)
	}

	g.recordTransportError()
	if g.backoff != 2*time.Second || g.backoffAttempt != 2 {
		t.Fatalf("second backoff = %v attempt=%d, want 2s attempt=2", g.backoff, g.backoffAttempt)
	}
	if g.probeInFlight {
		t.Fatal("failed probe left probeInFlight true")
	}
	ctx, cancel := context.WithCancel(context.Background())
	errCh := make(chan error, 1)
	go func() {
		errCh <- g.acquire(ctx, emergency, newTickCounter(64))
	}()
	secondCall := after.next(t)
	if secondCall.d != 2*time.Second {
		t.Fatalf("second wait = %v, want 2s", secondCall.d)
	}
	cancel()
	if err := recvErr(t, errCh); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled acquire error = %v, want context.Canceled", err)
	}
}

// TestGateSecondaryDoesNotWaitFarReset checks that a secondary limit ignores a far-future primary reset when quota remains.
func TestGateSecondaryDoesNotWaitFarReset(t *testing.T) {
	cases := []struct {
		name   string
		status int
		header func(http.Header, *fakeClock)
		body   []byte
		want   time.Duration
	}{
		{
			name:   "429 retry-after 30 with far reset",
			status: http.StatusTooManyRequests,
			header: func(h http.Header, clk *fakeClock) {
				h.Set("Retry-After", "30")
				h.Set("X-RateLimit-Remaining", "4000")
				h.Set("X-RateLimit-Reset", strconv.FormatInt(clk.Now().Add(time.Hour).Unix(), 10))
			},
			body: []byte(`{"message":"secondary rate limit"}`),
			want: 30 * time.Second,
		},
		{
			name:   "429 retry-after 30 with far reset and no remaining header",
			status: http.StatusTooManyRequests,
			header: func(h http.Header, clk *fakeClock) {
				h.Set("Retry-After", "30")
				h.Set("X-RateLimit-Reset", strconv.FormatInt(clk.Now().Add(time.Hour).Unix(), 10))
			},
			body: []byte(`{"message":"secondary rate limit"}`),
			want: 30 * time.Second,
		},
		{
			name:   "403 secondary retry-after 30 with far reset",
			status: http.StatusForbidden,
			header: func(h http.Header, clk *fakeClock) {
				h.Set("Retry-After", "30")
				h.Set("X-RateLimit-Remaining", "4000")
				h.Set("X-RateLimit-Reset", strconv.FormatInt(clk.Now().Add(time.Hour).Unix(), 10))
			},
			body: []byte(`{"message":"secondary rate limit"}`),
			want: 30 * time.Second,
		},
		{
			name:   "403 abuse detection with far reset",
			status: http.StatusForbidden,
			header: func(h http.Header, clk *fakeClock) {
				h.Set("X-RateLimit-Remaining", "4000")
				h.Set("X-RateLimit-Reset", strconv.FormatInt(clk.Now().Add(time.Hour).Unix(), 10))
			},
			body: []byte(`{"message":"You have exceeded an abuse detection limit"}`),
			want: 60 * time.Second,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			clk := newFakeClock()
			after := newFakeAfter()
			g := newGate(Budget{}, clk.Now, after.After)
			h := http.Header{}
			h.Set("X-RateLimit-Limit", "5000")
			tc.header(h, clk)
			g.observeResponse(tc.status, h, tc.body, clk.Now())
			g.mu.Lock()
			resetPending := g.resetPending
			g.mu.Unlock()
			if resetPending {
				t.Fatal("secondary limit with remaining quota marked reset pending")
			}
			errCh := make(chan error, 1)
			go func() {
				errCh <- g.acquire(context.Background(), judgment, newTickCounter(64))
			}()
			call := after.next(t)
			if call.d != tc.want {
				t.Fatalf("After duration = %v, want %v", call.d, tc.want)
			}
			clk.Advance(tc.want)
			call.fire(clk.Now())
			if err := recvErr(t, errCh); err != nil {
				t.Fatalf("acquire error = %v, want nil", err)
			}
		})
	}
}

// TestGateSecondaryWithoutRemainingKeepsPrimaryReset checks secondary limits lacking remaining headers preserve an active primary reset.
func TestGateSecondaryWithoutRemainingKeepsPrimaryReset(t *testing.T) {
	cases := []struct {
		name         string
		primaryReset time.Duration
		retryAfter   time.Duration
		want         time.Duration
	}{
		{name: "primary reset later", primaryReset: 120 * time.Second, retryAfter: 30 * time.Second, want: 120 * time.Second},
		{name: "retry-after later", primaryReset: 30 * time.Second, retryAfter: 60 * time.Second, want: 60 * time.Second},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			clk := newFakeClock()
			after := newFakeAfter()
			g := newGate(Budget{}, clk.Now, after.After)
			primary := http.Header{}
			primary.Set("X-RateLimit-Limit", "5000")
			primary.Set("X-RateLimit-Remaining", "0")
			primary.Set("X-RateLimit-Reset", strconv.FormatInt(clk.Now().Add(tc.primaryReset).Unix(), 10))
			g.observeResponse(http.StatusForbidden, primary, []byte(`{"message":"API rate limit exceeded"}`), clk.Now())
			secondary := http.Header{}
			secondary.Set("Retry-After", strconv.Itoa(int(tc.retryAfter/time.Second)))
			g.observeResponse(http.StatusTooManyRequests, secondary, []byte(`{"message":"secondary rate limit"}`), clk.Now())
			g.mu.Lock()
			resetPending := g.resetPending
			resetAt := g.resetAt
			secondaryUntil := g.secondaryUntil
			g.mu.Unlock()
			if !resetPending {
				t.Fatal("secondary response without remaining cleared resetPending")
			}
			if want := clk.Now().Add(tc.primaryReset); !resetAt.Equal(want) {
				t.Fatalf("resetAt = %v, want %v", resetAt, want)
			}
			if want := clk.Now().Add(tc.retryAfter); !secondaryUntil.Equal(want) {
				t.Fatalf("secondaryUntil = %v, want %v", secondaryUntil, want)
			}
			errCh := make(chan error, 1)
			go func() {
				errCh <- g.acquire(context.Background(), judgment, newTickCounter(64))
			}()
			call := after.next(t)
			if call.d != tc.want {
				t.Fatalf("After duration = %v, want %v", call.d, tc.want)
			}
			clk.Advance(tc.want)
			call.fire(clk.Now())
			if err := recvErr(t, errCh); err != nil {
				t.Fatalf("acquire error = %v, want nil", err)
			}
		})
	}
}

// TestGateSecondaryMarkerMatchesClassify checks gate and classifyHTTP agree on secondary markers, documentation-only bodies, and empty Retry-After.
func TestGateSecondaryMarkerMatchesClassify(t *testing.T) {
	cases := []struct {
		name           string
		status         int
		retryAfter     string
		withRetry      bool
		body           string
		wantLimited    bool
		wantRetryAfter time.Duration
		wantGateWait   time.Duration
	}{
		{
			name:           "abuse detection body",
			status:         http.StatusForbidden,
			body:           `{"message":"You have exceeded an abuse detection limit."}`,
			wantLimited:    true,
			wantRetryAfter: 60 * time.Second,
			wantGateWait:   60 * time.Second,
		},
		{
			name:        "documentation_url only body",
			status:      http.StatusForbidden,
			body:        `{"documentation_url":"https://docs.github.com/rest#secondary-rate-limits"}`,
			wantLimited: false,
		},
		{
			name:        "empty retry-after without marker",
			status:      http.StatusForbidden,
			withRetry:   true,
			retryAfter:  "",
			body:        `{"message":"Resource not accessible by integration"}`,
			wantLimited: false,
		},
		{
			name:           "empty retry-after with marker",
			status:         http.StatusForbidden,
			withRetry:      true,
			retryAfter:     "",
			body:           `{"message":"You have exceeded a secondary rate limit."}`,
			wantLimited:    true,
			wantRetryAfter: 60 * time.Second,
			wantGateWait:   60 * time.Second,
		},
		{
			name:           "429 empty retry-after",
			status:         http.StatusTooManyRequests,
			withRetry:      true,
			retryAfter:     "",
			body:           `{"message":"rate limited"}`,
			wantLimited:    true,
			wantRetryAfter: 60 * time.Second,
			wantGateWait:   60 * time.Second,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			clk := newFakeClock()
			after := newFakeAfter()
			g := newGate(Budget{}, clk.Now, after.After)
			h := http.Header{}
			h.Set("X-RateLimit-Limit", "5000")
			h.Set("X-RateLimit-Remaining", "4000")
			if tc.withRetry {
				h.Set("Retry-After", tc.retryAfter)
			}
			body := []byte(tc.body)
			classified := classifyHTTP(tc.status, h, body, clk.Now())
			gotLimited := classified.Kind == RateLimited
			if gotLimited != tc.wantLimited {
				t.Fatalf("classifyHTTP Kind = %q, want rate-limited=%v", classified.Kind, tc.wantLimited)
			}
			if tc.wantLimited && classified.RetryAfter != tc.wantRetryAfter {
				t.Fatalf("classifyHTTP RetryAfter = %v, want %v", classified.RetryAfter, tc.wantRetryAfter)
			}
			if !tc.wantLimited && classified.Kind != Auth {
				t.Fatalf("classifyHTTP Kind = %q, want auth", classified.Kind)
			}
			g.observeResponse(tc.status, h, body, clk.Now())
			g.mu.Lock()
			secondaryUntil := g.secondaryUntil
			resetPending := g.resetPending
			g.mu.Unlock()
			if resetPending {
				t.Fatal("gate set resetPending without exhausted primary quota")
			}
			if tc.wantGateWait > 0 {
				want := clk.Now().Add(tc.wantGateWait)
				if !secondaryUntil.Equal(want) {
					t.Fatalf("secondaryUntil = %v, want %v", secondaryUntil, want)
				}
			} else {
				if !secondaryUntil.IsZero() {
					t.Fatalf("secondaryUntil = %v, want zero", secondaryUntil)
				}
				if err := g.acquire(context.Background(), emergency, newTickCounter(64)); err != nil {
					t.Fatalf("emergency acquire error = %v, want nil", err)
				}
			}
			if after.count() != 0 {
				t.Fatalf("After called %d times, want 0", after.count())
			}
		})
	}
}

// TestGateBudgetRejectionIgnoresWaitWindow checks budget rejection returns immediately while a limit or backoff is active.
func TestGateBudgetRejectionIgnoresWaitWindow(t *testing.T) {
	checkRejected := func(t *testing.T, g *gate, after *fakeAfter, tick *tickCounter) {
		t.Helper()
		err := g.acquire(context.Background(), judgment, tick)
		if !errors.Is(err, errBudgetExhausted) {
			t.Fatalf("acquire error = %v, want errBudgetExhausted", err)
		}
		if after.count() != 0 {
			t.Fatalf("After called %d times, want 0", after.count())
		}
		g.mu.Lock()
		waiters := len(g.waiters)
		g.mu.Unlock()
		if waiters != 0 {
			t.Fatalf("waiters = %d, want 0", waiters)
		}
	}

	t.Run("reserve rejection during secondary wait", func(t *testing.T) {
		clk := newFakeClock()
		after := newFakeAfter()
		g := newGate(Budget{limit: 5000, reserve: 500}, clk.Now, after.After)
		h := http.Header{}
		h.Set("X-RateLimit-Limit", "5000")
		h.Set("X-RateLimit-Remaining", "500")
		h.Set("Retry-After", "60")
		g.observeResponse(http.StatusTooManyRequests, h, nil, clk.Now())
		checkRejected(t, g, after, newTickCounter(64))
	})

	t.Run("reserve rejection during backoff", func(t *testing.T) {
		clk := newFakeClock()
		after := newFakeAfter()
		g := newGate(Budget{limit: 5000, reserve: 500}, clk.Now, after.After)
		h := http.Header{}
		h.Set("X-RateLimit-Limit", "5000")
		h.Set("X-RateLimit-Remaining", "500")
		g.observe(http.StatusOK, h, clk.Now())
		g.recordTransportError()
		checkRejected(t, g, after, newTickCounter(64))
	})

	t.Run("tick rejection during secondary wait", func(t *testing.T) {
		clk := newFakeClock()
		after := newFakeAfter()
		g := newGate(Budget{limit: 5000}, clk.Now, after.After)
		h := http.Header{}
		h.Set("X-RateLimit-Limit", "5000")
		h.Set("X-RateLimit-Remaining", "4000")
		h.Set("Retry-After", "60")
		g.observeResponse(http.StatusTooManyRequests, h, nil, clk.Now())
		tick := newTickCounter(1)
		tick.record()
		checkRejected(t, g, after, tick)
	})
}

// TestBackoffProbeCancellationReleasesState checks canceled probes release probe state and do not deadlock later requests.
func TestBackoffProbeCancellationReleasesState(t *testing.T) {
	t.Run("recordAborted releases admitted probe", func(t *testing.T) {
		clk := newFakeClock()
		after := newFakeAfter()
		g := newGate(Budget{backoffMax: 10 * time.Second}, clk.Now, after.After)
		g.jitter = func(limit time.Duration) time.Duration { return limit }
		g.recordTransportError()
		clk.Advance(time.Second)
		probeWaiter, err := g.acquireProbe(context.Background(), emergency, newTickCounter(64))
		if err != nil {
			t.Fatalf("probe acquire error = %v, want nil", err)
		}
		if probeWaiter == nil {
			t.Fatal("probe acquire returned no probe waiter")
		}
		g.mu.Lock()
		probe := g.probeInFlight
		g.mu.Unlock()
		if !probe {
			t.Fatal("probe acquisition did not mark probeInFlight")
		}
		g.recordAborted(probeWaiter)
		g.mu.Lock()
		probe = g.probeInFlight
		g.mu.Unlock()
		if probe {
			t.Fatal("recordAborted left probeInFlight true")
		}
		if err := g.acquire(context.Background(), emergency, newTickCounter(64)); err != nil {
			t.Fatalf("post-abort acquire error = %v, want nil", err)
		}
		if after.count() != 0 {
			t.Fatalf("After called %d times, want 0", after.count())
		}
	})

	t.Run("waitFor ctx race releases probe", func(t *testing.T) {
		clk := newFakeClock()
		after := newFakeAfter()
		g := newGate(Budget{backoffMax: 10 * time.Second}, clk.Now, after.After)
		g.jitter = func(limit time.Duration) time.Duration { return limit }
		g.recordTransportError()
		ctx, cancel := context.WithCancel(context.Background())
		errCh := make(chan error, 1)
		go func() {
			errCh <- g.acquire(ctx, emergency, newTickCounter(64))
		}()
		call := after.next(t)
		if call.d != time.Second {
			t.Fatalf("probe wait = %v, want 1s", call.d)
		}
		waitForWaiters(t, g, 1)
		clk.Advance(time.Second)
		g.mu.Lock()
		if len(g.waiters) != 1 {
			g.mu.Unlock()
			t.Fatal("expected one queued waiter")
		}
		now := g.now()
		g.refreshLocked(now)
		g.pumpLocked(now)
		probe := g.probeInFlight
		cancel()
		g.mu.Unlock()
		if !probe {
			t.Fatal("manual pump did not admit the probe")
		}
		err := recvErr(t, errCh)
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("acquire error = %v, want context.Canceled", err)
		}
		g.mu.Lock()
		probe = g.probeInFlight
		g.mu.Unlock()
		if probe {
			t.Fatal("waitFor cancellation left probeInFlight true")
		}
	})

	t.Run("transport cancellation releases probe and allows retry", func(t *testing.T) {
		var calls atomic.Int32
		started := make(chan struct{})
		ctx, cancel := context.WithCancel(context.Background())
		h := newPipeTestHarness(t, func(w http.ResponseWriter, r *http.Request) {
			pipeTestWriteJSON(w, http.StatusOK, `{"object":{"sha":"ok"}}`)
		}, func(cfg *Config) {
			cfg.HTTPClient = &http.Client{Transport: pipeTestRoundTripper(func(req *http.Request) (*http.Response, error) {
				if calls.Add(1) == 1 {
					close(started)
					<-req.Context().Done()
					return nil, req.Context().Err()
				}
				return http.DefaultTransport.RoundTrip(req)
			})}
		})
		h.factory.gate.mu.Lock()
		h.factory.gate.jitter = func(limit time.Duration) time.Duration { return limit }
		h.factory.gate.mu.Unlock()
		h.factory.gate.recordTransportError()
		errCh := make(chan error, 1)
		go func() {
			_, err := h.view.BranchHead(ctx, "main")
			errCh <- err
		}()
		<-started
		cancel()
		err := recvErr(t, errCh)
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("BranchHead error = %v, want context.Canceled", err)
		}
		h.factory.gate.mu.Lock()
		probe := h.factory.gate.probeInFlight
		h.factory.gate.mu.Unlock()
		if probe {
			t.Fatal("canceled transport probe left probeInFlight true")
		}
		sha, err := h.view.BranchHead(context.Background(), "main")
		if err != nil || sha != "ok" {
			t.Fatalf("BranchHead after canceled probe = (%q, %v), want (ok, nil)", sha, err)
		}
		if calls.Load() != 2 {
			t.Fatalf("HTTP calls = %d, want 2", calls.Load())
		}
	})

	t.Run("non-probe cancellation keeps active probe", func(t *testing.T) {
		aStarted := make(chan struct{})
		cStarted := make(chan struct{})
		releaseC := make(chan struct{})
		var releaseOnce sync.Once
		release := func() { releaseOnce.Do(func() { close(releaseC) }) }
		defer release()
		ctxA, cancelA := context.WithCancel(context.Background())
		h := newPipeTestHarness(t, func(w http.ResponseWriter, r *http.Request) {
			pipeTestWriteJSON(w, http.StatusOK, `{"object":{"sha":"ok"}}`)
		}, func(cfg *Config) {
			cfg.HTTPClient = &http.Client{Transport: pipeTestRoundTripper(func(req *http.Request) (*http.Response, error) {
				switch req.URL.Path {
				case "/repos/owner/repo/git/ref/heads/a":
					close(aStarted)
					<-req.Context().Done()
					return nil, req.Context().Err()
				case "/repos/owner/repo/git/ref/heads/c":
					close(cStarted)
					<-releaseC
					return http.DefaultTransport.RoundTrip(req)
				default:
					return http.DefaultTransport.RoundTrip(req)
				}
			})}
		})
		h.factory.gate.mu.Lock()
		h.factory.gate.jitter = func(limit time.Duration) time.Duration { return limit }
		h.factory.gate.mu.Unlock()
		aErrCh := make(chan error, 1)
		go func() {
			_, err := h.view.BranchHead(ctxA, "a")
			aErrCh <- err
		}()
		<-aStarted
		h.factory.gate.observeResponse(http.StatusInternalServerError, make(http.Header), nil, h.clock.Now())
		h.clock.Advance(time.Second)
		cErrCh := make(chan error, 1)
		go func() {
			sha, err := h.view.BranchHead(context.Background(), "c")
			if err == nil && sha != "ok" {
				err = errors.New("unexpected branch head " + sha)
			}
			cErrCh <- err
		}()
		<-cStarted
		h.factory.gate.mu.Lock()
		probe := h.factory.gate.probeInFlight
		h.factory.gate.mu.Unlock()
		if !probe {
			t.Fatal("second request was not admitted as backoff probe")
		}
		cancelA()
		aErr := recvErr(t, aErrCh)
		h.factory.gate.mu.Lock()
		probeAfterCancel := h.factory.gate.probeInFlight
		h.factory.gate.mu.Unlock()
		release()
		cErr := recvErr(t, cErrCh)
		h.factory.gate.mu.Lock()
		probeAfterSuccess := h.factory.gate.probeInFlight
		h.factory.gate.mu.Unlock()
		if !errors.Is(aErr, context.Canceled) {
			t.Fatalf("non-probe BranchHead error = %v, want context.Canceled", aErr)
		}
		if !probeAfterCancel {
			t.Fatal("canceled non-probe request released the active probe")
		}
		if cErr != nil {
			t.Fatalf("probe BranchHead error = %v, want nil", cErr)
		}
		if probeAfterSuccess {
			t.Fatal("successful probe left probeInFlight true")
		}
	})
}
