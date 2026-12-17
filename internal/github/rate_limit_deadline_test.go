package github

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strconv"
	"sync/atomic"
	"testing"
	"time"
)

type deadlineAfter struct {
	calls chan time.Duration
}

func newDeadlineAfter() *deadlineAfter {
	return &deadlineAfter{calls: make(chan time.Duration, 16)}
}

func (a *deadlineAfter) After(d time.Duration) <-chan time.Time {
	select {
	case a.calls <- d:
	default:
	}
	return make(chan time.Time)
}

func newDeadlineGateHarness(t *testing.T, clk *fakeClock) (*factory, Client, *atomic.Int32) {
	t.Helper()
	var requests atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"object":{"sha":"unexpected"}}`))
	}))
	t.Cleanup(server.Close)
	after := newDeadlineAfter()
	f, err := New(Config{
		Owner:   "owner",
		Repo:    "repo",
		BaseURL: server.URL,
		Token:   "secret-token",
		Now:     clk.Now,
		After:   after.After,
	})
	if err != nil {
		t.Fatalf("New() error = %v, want nil", err)
	}
	fac, ok := f.(*factory)
	if !ok {
		t.Fatalf("New() returned %T, want *factory", f)
	}
	return fac, fac.View("main"), &requests
}

func rateLimitError(t *testing.T, err error) *Error {
	t.Helper()
	if err == nil {
		t.Fatal("request succeeded, want rate-limited error")
	}
	var ghErr *Error
	if !errors.As(err, &ghErr) || ghErr == nil {
		t.Fatalf("error = %v (%T), want *Error", err, err)
	}
	return ghErr
}

// TestRateLimitDeadlineReturnsRateLimited checks that a caller deadline while
// waiting for a primary or secondary rate-limit window returns RateLimited with
// the remaining wait computed from the limiter clock and no HTTP request.
func TestRateLimitDeadlineReturnsRateLimited(t *testing.T) {
	t.Run("primary quota exhausted", func(t *testing.T) {
		clk := newFakeClock()
		fac, view, requests := newDeadlineGateHarness(t, clk)
		resetAt := time.Unix(clk.Now().Unix()+3600, 0)
		header := http.Header{}
		header.Set("X-RateLimit-Remaining", "0")
		header.Set("X-RateLimit-Reset", strconv.FormatInt(resetAt.Unix(), 10))
		fac.gate.observeResponse(http.StatusForbidden, header, nil, clk.Now())

		ctx, cancel := context.WithTimeout(context.Background(), 80*time.Millisecond)
		defer cancel()
		_, err := view.BranchHead(ctx, "main")

		ghErr := rateLimitError(t, err)
		if ghErr.Kind != RateLimited {
			t.Errorf("Kind = %q, want %q", ghErr.Kind, RateLimited)
		}
		if ghErr.Status != 0 {
			t.Errorf("Status = %d, want 0", ghErr.Status)
		}
		if ghErr.RetryAfter != time.Hour {
			t.Errorf("RetryAfter = %v, want %v", ghErr.RetryAfter, time.Hour)
		}
		if !ghErr.ResetAt.Equal(resetAt) {
			t.Errorf("ResetAt = %v, want %v", ghErr.ResetAt, resetAt)
		}
		if got := requests.Load(); got != 0 {
			t.Errorf("HTTP requests = %d, want 0", got)
		}
	})

	t.Run("secondary retry-after", func(t *testing.T) {
		clk := newFakeClock()
		fac, view, requests := newDeadlineGateHarness(t, clk)
		header := http.Header{}
		header.Set("Retry-After", "40")
		fac.gate.observeResponse(http.StatusTooManyRequests, header, nil, clk.Now())

		ctx, cancel := context.WithTimeout(context.Background(), 80*time.Millisecond)
		defer cancel()
		_, err := view.BranchHead(ctx, "main")

		ghErr := rateLimitError(t, err)
		if ghErr.Kind != RateLimited {
			t.Errorf("Kind = %q, want %q", ghErr.Kind, RateLimited)
		}
		if ghErr.Status != 0 {
			t.Errorf("Status = %d, want 0", ghErr.Status)
		}
		if ghErr.RetryAfter != 40*time.Second {
			t.Errorf("RetryAfter = %v, want %v", ghErr.RetryAfter, 40*time.Second)
		}
		if !ghErr.ResetAt.IsZero() {
			t.Errorf("ResetAt = %v, want zero", ghErr.ResetAt)
		}
		if got := requests.Load(); got != 0 {
			t.Errorf("HTTP requests = %d, want 0", got)
		}
	})

	t.Run("later of primary and secondary windows", func(t *testing.T) {
		clk := newFakeClock()
		fac, view, requests := newDeadlineGateHarness(t, clk)
		resetAt := time.Unix(clk.Now().Unix()+30, 0)
		header := http.Header{}
		header.Set("X-RateLimit-Remaining", "0")
		header.Set("X-RateLimit-Reset", strconv.FormatInt(resetAt.Unix(), 10))
		header.Set("Retry-After", "40")
		fac.gate.observeResponse(http.StatusTooManyRequests, header, nil, clk.Now())

		ctx, cancel := context.WithTimeout(context.Background(), 80*time.Millisecond)
		defer cancel()
		_, err := view.BranchHead(ctx, "main")

		ghErr := rateLimitError(t, err)
		if ghErr.Kind != RateLimited {
			t.Errorf("Kind = %q, want %q", ghErr.Kind, RateLimited)
		}
		if ghErr.RetryAfter != 40*time.Second {
			t.Errorf("RetryAfter = %v, want %v", ghErr.RetryAfter, 40*time.Second)
		}
		if !ghErr.ResetAt.Equal(resetAt) {
			t.Errorf("ResetAt = %v, want %v", ghErr.ResetAt, resetAt)
		}
		if got := requests.Load(); got != 0 {
			t.Errorf("HTTP requests = %d, want 0", got)
		}
	})

	t.Run("remaining wait clamped to one second", func(t *testing.T) {
		clk := newFakeClock()
		fac, view, requests := newDeadlineGateHarness(t, clk)
		resetAt := time.Unix(clk.Now().Unix()+3600, 0)
		header := http.Header{}
		header.Set("X-RateLimit-Remaining", "0")
		header.Set("X-RateLimit-Reset", strconv.FormatInt(resetAt.Unix(), 10))
		fac.gate.observeResponse(http.StatusForbidden, header, nil, clk.Now())
		clk.Advance(time.Hour - 200*time.Millisecond)

		ctx, cancel := context.WithTimeout(context.Background(), 80*time.Millisecond)
		defer cancel()
		_, err := view.BranchHead(ctx, "main")

		ghErr := rateLimitError(t, err)
		if ghErr.Kind != RateLimited {
			t.Errorf("Kind = %q, want %q", ghErr.Kind, RateLimited)
		}
		if ghErr.RetryAfter != time.Second {
			t.Errorf("RetryAfter = %v, want %v", ghErr.RetryAfter, time.Second)
		}
		if !ghErr.ResetAt.Equal(resetAt) {
			t.Errorf("ResetAt = %v, want %v", ghErr.ResetAt, resetAt)
		}
		if got := requests.Load(); got != 0 {
			t.Errorf("HTTP requests = %d, want 0", got)
		}
	})

	t.Run("context ended before wait stays GitHub timeout", func(t *testing.T) {
		clk := newFakeClock()
		fac, view, requests := newDeadlineGateHarness(t, clk)
		header := http.Header{}
		header.Set("Retry-After", "40")
		fac.gate.observeResponse(http.StatusTooManyRequests, header, nil, clk.Now())
		ctx, cancel := context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
		defer cancel()

		_, err := view.BranchHead(ctx, "main")

		ghErr := rateLimitError(t, err)
		if ghErr.Kind != GitHub || ghErr.Status != 0 || ghErr.Message != "GitHub request timed out" {
			t.Errorf("error = %+v, want GitHub timeout", ghErr)
		}
		if ghErr.RetryAfter != 0 || !ghErr.ResetAt.IsZero() {
			t.Errorf("wait fields = (%v, %v), want zero", ghErr.RetryAfter, ghErr.ResetAt)
		}
		if got := requests.Load(); got != 0 {
			t.Errorf("HTTP requests = %d, want 0", got)
		}
	})
}

// TestBackoffDeadlineStaysGitHubError checks that a deadline during 5xx backoff
// still maps to a GitHub timeout rather than a rate-limit error.
func TestBackoffDeadlineStaysGitHubError(t *testing.T) {
	clk := newFakeClock()
	fac, view, requests := newDeadlineGateHarness(t, clk)
	fac.gate.mu.Lock()
	fac.gate.jitter = func(time.Duration) time.Duration { return time.Second }
	fac.gate.mu.Unlock()
	fac.gate.observeResponse(http.StatusBadGateway, nil, nil, clk.Now())

	ctx, cancel := context.WithTimeout(context.Background(), 80*time.Millisecond)
	defer cancel()
	_, err := view.BranchHead(ctx, "main")

	ghErr := rateLimitError(t, err)
	if ghErr.Kind != GitHub {
		t.Errorf("Kind = %q, want %q", ghErr.Kind, GitHub)
	}
	if ghErr.Status != 0 {
		t.Errorf("Status = %d, want 0", ghErr.Status)
	}
	if ghErr.Message != "GitHub request timed out" {
		t.Errorf("Message = %q, want %q", ghErr.Message, "GitHub request timed out")
	}
	if ghErr.RetryAfter != 0 || !ghErr.ResetAt.IsZero() {
		t.Errorf("wait fields = (%v, %v), want zero", ghErr.RetryAfter, ghErr.ResetAt)
	}
	if got := requests.Load(); got != 0 {
		t.Errorf("HTTP requests = %d, want 0", got)
	}
}

// TestCancelWhileWaitingRateLimitReturnsCanceled checks that caller
// cancellation while waiting on a rate limit still returns context.Canceled.
func TestCancelWhileWaitingRateLimitReturnsCanceled(t *testing.T) {
	clk := newFakeClock()
	fac, view, requests := newDeadlineGateHarness(t, clk)
	header := http.Header{}
	header.Set("Retry-After", "40")
	fac.gate.observeResponse(http.StatusTooManyRequests, header, nil, clk.Now())

	ctx, cancel := context.WithCancel(context.Background())
	errCh := make(chan error, 1)
	go func() {
		_, err := view.BranchHead(ctx, "main")
		errCh <- err
	}()
	waitForWaiters(t, fac.gate, 1)
	cancel()

	select {
	case err := <-errCh:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("BranchHead error = %v, want context.Canceled", err)
		}
		var ghErr *Error
		if errors.As(err, &ghErr) {
			t.Fatalf("canceled wait returned *Error %+v, want context.Canceled", ghErr)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("BranchHead did not return after cancel")
	}
	if got := requests.Load(); got != 0 {
		t.Errorf("HTTP requests = %d, want 0", got)
	}
}
