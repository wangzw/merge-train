package github

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"reflect"
	"strconv"
	"testing"
	"time"

	fakegithub "github.com/wangzw/merge-train/internal/testkit/github"
	"github.com/wangzw/merge-train/internal/testkit/portalloc"
)

// TestGitHubCoverageBudgetTierOrderAndReserve checks the reserve blocks optional reads, a write drains the last token, and emergency landing requests are still sent in request order.
func TestGitHubCoverageBudgetTierOrderAndReserve(t *testing.T) {
	clk := newCovClock(time.Date(2026, 3, 4, 5, 6, 7, 0, time.UTC))
	r, _, next := covLinearRepo(t)
	fake := covNewFake(t, clk, r, nil)
	fake.SetWorkflowRuns(fakegithub.WorkflowRun{
		ID:           99,
		Name:         "ci",
		Event:        "pull_request",
		Status:       "completed",
		Conclusion:   "failure",
		CheckSuiteID: 7,
		RunAttempt:   1,
	})
	client, fac := covNewClient(t, fake, clk, func(cfg *Config) {
		cfg.Budget = Budget{perTick: 64, limit: 2, reserve: 1}
	})
	ctx := context.Background()

	checks, err := client.CheckRuns(ctx, "H", CheckFilter{})
	if err != nil || len(checks) != 0 {
		t.Fatalf("first CheckRuns() = (%d runs, %v), want (0, nil)", len(checks), err)
	}
	if _, err := client.CheckRuns(ctx, "H", CheckFilter{}); !covIsKind(err, RateLimited) {
		t.Fatalf("read at reserve error = %v, want rate-limited", err)
	}
	if _, err := client.Runners(ctx, nil); !covIsKind(err, RateLimited) {
		t.Fatalf("discovery at reserve error = %v, want rate-limited", err)
	}
	if got := len(fake.Requests()); got != 1 {
		t.Fatalf("requests after rejected optional reads = %d, want 1", got)
	}

	rerun, err := client.RerunFailedJobs(ctx, 99)
	if err != nil || rerun.RunID != 99 {
		t.Fatalf("RerunFailedJobs() = (%+v, %v), want run 99", rerun, err)
	}
	if _, err := client.RerunFailedJobs(ctx, 99); !covIsKind(err, RateLimited) {
		t.Fatalf("write with zero tokens error = %v, want rate-limited", err)
	}
	if got := len(fake.Requests()); got != 2 {
		t.Fatalf("requests after write drain = %d, want 2", got)
	}

	if err := client.UpdateRef(ctx, "main", next); err != nil {
		t.Fatalf("UpdateRef() at zero tokens error = %v, want nil", err)
	}
	if head, ok := r.RemoteHead("main"); !ok || head != next {
		t.Fatalf("remote main head = (%q, %v), want (%q, true)", head, ok, next)
	}
	if err := client.DeleteBranch(ctx, "does-not-exist"); err != nil {
		t.Fatalf("DeleteBranch() at zero tokens error = %v, want nil", err)
	}
	if got := len(fake.Requests()); got != 4 {
		t.Fatalf("requests after emergency calls = %d, want 4", got)
	}

	requests := fake.Requests()
	wantMethods := []string{http.MethodGet, http.MethodPost, http.MethodPatch, http.MethodDelete}
	wantPaths := []string{
		"/repos/acme/project/commits/H/check-runs",
		"/repos/acme/project/actions/runs/99/rerun-failed-jobs",
		"/repos/acme/project/git/refs/heads/main",
		"/repos/acme/project/git/refs/heads/does-not-exist",
	}
	wantStatuses := []int{http.StatusOK, http.StatusCreated, http.StatusOK, http.StatusNotFound}
	for i := range wantMethods {
		if requests[i].Method != wantMethods[i] || requests[i].Path != wantPaths[i] || requests[i].Status != wantStatuses[i] {
			t.Fatalf("request %d = %s %s status %d, want %s %s status %d",
				i+1, requests[i].Method, requests[i].Path, requests[i].Status,
				wantMethods[i], wantPaths[i], wantStatuses[i])
		}
	}
	gate := covGateSnapshot(fac)
	if gate.reserve != 1 || gate.tokens != 0 {
		t.Fatalf("gate state reserve=%d tokens=%v, want reserve 1 and zero tokens", gate.reserve, gate.tokens)
	}
	if waits := clk.waitsRecorded(); len(waits) != 0 {
		t.Fatalf("clock waits = %v, want none", waits)
	}
}

// TestGitHubCoverageBudgetReserveFromQuota checks quota headers derive the reserve as ten percent of the limit with a 200 floor and boundary reads are admitted only above it.
func TestGitHubCoverageBudgetReserveFromQuota(t *testing.T) {
	cases := []struct {
		name           string
		limit          string
		remaining      string
		wantReserve    int64
		wantRemaining  int64
		wantAdditional int
	}{
		{name: "ten percent above reserve", limit: "3000", remaining: "301", wantReserve: 300, wantRemaining: 301, wantAdditional: 2},
		{name: "ten percent at reserve", limit: "3000", remaining: "300", wantReserve: 300, wantRemaining: 300, wantAdditional: 1},
		{name: "floor above reserve", limit: "1500", remaining: "201", wantReserve: 200, wantRemaining: 201, wantAdditional: 2},
		{name: "floor at reserve", limit: "1500", remaining: "200", wantReserve: 200, wantRemaining: 200, wantAdditional: 1},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			clk := newCovClock(time.Date(2026, 3, 4, 5, 6, 7, 0, time.UTC))
			fake := covNewFake(t, clk, nil, nil)
			fake.Inject(fakegithub.Fault{
				Endpoint: "GET /repos/acme/project/commits/H/check-runs",
				Status:   http.StatusOK,
				Headers: map[string]string{
					"X-RateLimit-Limit":     tc.limit,
					"X-RateLimit-Remaining": tc.remaining,
				},
				Body: `{"total_count":0,"check_runs":[]}`,
			})
			client, fac := covNewClient(t, fake, clk, nil)
			ctx := context.Background()

			if _, err := client.CheckRuns(ctx, "H", CheckFilter{}); err != nil {
				t.Fatalf("seeding CheckRuns() error = %v, want nil", err)
			}
			gate := covGateSnapshot(fac)
			if gate.reserve != tc.wantReserve || gate.remaining != tc.wantRemaining || gate.tokens != float64(tc.wantRemaining) {
				t.Fatalf("gate state reserve=%d remaining=%d tokens=%v, want reserve=%d remaining=%d tokens=%d",
					gate.reserve, gate.remaining, gate.tokens, tc.wantReserve, tc.wantRemaining, tc.wantRemaining)
			}
			if tc.wantAdditional == 1 {
				if _, err := client.CheckRuns(ctx, "H", CheckFilter{}); !covIsKind(err, RateLimited) {
					t.Fatalf("read at reserve error = %v, want rate-limited", err)
				}
			} else {
				if _, err := client.CheckRuns(ctx, "H", CheckFilter{}); err != nil {
					t.Fatalf("read above reserve error = %v, want nil", err)
				}
				if _, err := client.CheckRuns(ctx, "H", CheckFilter{}); !covIsKind(err, RateLimited) {
					t.Fatalf("read after consuming last reserve token error = %v, want rate-limited", err)
				}
			}
			requests := fake.Requests()
			if len(requests) != tc.wantAdditional {
				t.Fatalf("requests = %d, want %d", len(requests), tc.wantAdditional)
			}
			for i, req := range requests {
				if req.Method != http.MethodGet || req.Status != http.StatusOK || req.Query.Get("per_page") != "100" {
					t.Fatalf("request %d = %s status %d query %v, want GET 200 per_page=100", i+1, req.Method, req.Status, req.Query)
				}
			}
			if waits := clk.waitsRecorded(); len(waits) != 0 {
				t.Fatalf("clock waits = %v, want none", waits)
			}
		})
	}
}

// TestGitHubCoverageBudgetPerTickAndDiscovery checks the per-view tick limit blocks judgment reads, discovery skips the tick count, and a new view resets it.
func TestGitHubCoverageBudgetPerTickAndDiscovery(t *testing.T) {
	clk := newCovClock(time.Date(2026, 3, 4, 5, 6, 7, 0, time.UTC))
	fake := covNewFake(t, clk, nil, nil)
	client, fac := covNewClient(t, fake, clk, func(cfg *Config) {
		cfg.Budget = Budget{perTick: 1, limit: 100, reserve: 1}
	})
	ctx := context.Background()

	if _, err := client.CheckRuns(ctx, "H", CheckFilter{}); err != nil {
		t.Fatalf("first CheckRuns() error = %v, want nil", err)
	}
	if _, err := client.CheckRuns(ctx, "H", CheckFilter{}); !covIsKind(err, RateLimited) {
		t.Fatalf("second CheckRuns() error = %v, want rate-limited", err)
	}
	status, err := client.Runners(ctx, nil)
	if err != nil || status.Total != 0 {
		t.Fatalf("Runners() with exhausted tick = (%+v, %v), want (total 0, nil)", status, err)
	}
	view := client.(*clientView)
	if got := view.tick.count(); got != 1 {
		t.Fatalf("tick count = %d, want 1", got)
	}
	requests := fake.Requests()
	if len(requests) != 2 {
		t.Fatalf("requests = %d, want 2", len(requests))
	}
	for i, req := range requests {
		if req.Status != http.StatusOK {
			t.Fatalf("request %d status = %d, want 200", i+1, req.Status)
		}
	}

	next := fac.View("main").(*clientView)
	if _, err := next.CheckRuns(ctx, "H", CheckFilter{}); err != nil {
		t.Fatalf("new view CheckRuns() error = %v, want nil", err)
	}
	if got := next.tick.count(); got != 1 {
		t.Fatalf("new view tick count = %d, want 1", got)
	}
	if got := view.tick.count(); got != 1 {
		t.Fatalf("old view tick count = %d, want 1", got)
	}
	if got := len(fake.Requests()); got != 3 {
		t.Fatalf("requests after new view = %d, want 3", got)
	}
}

// TestGitHubCoverageRateLimitPrimary403 checks a 403 with exhausted primary quota returns rate-limited with reset time, blocks until Clock.Advance reaches reset, and then succeeds.
func TestGitHubCoverageRateLimitPrimary403(t *testing.T) {
	start := time.Date(2026, 4, 5, 6, 7, 8, 0, time.UTC)
	clk := newCovClock(start)
	fake := covNewFake(t, clk, nil, nil)
	fake.SetChecks("H", fakegithub.CheckRun{ID: 1, Name: "build", Status: "completed", Conclusion: "success"})
	fake.Inject(fakegithub.Fault{
		Endpoint: "GET /repos/acme/project/commits/H/check-runs",
		Status:   http.StatusForbidden,
		Headers: map[string]string{
			"X-RateLimit-Limit":     "5000",
			"X-RateLimit-Remaining": "0",
			"X-RateLimit-Reset":     strconv.FormatInt(start.Add(30*time.Second).Unix(), 10),
			"X-RateLimit-Resource":  "core",
		},
		Body: `{"message":"API rate limit exceeded"}`,
	})
	client, fac := covNewClient(t, fake, clk, nil)
	ctx := context.Background()

	_, err := client.CheckRuns(ctx, "H", CheckFilter{})
	var apiErr *Error
	if !errors.As(err, &apiErr) {
		t.Fatalf("CheckRuns() error = %T %v, want *Error", err, err)
	}
	if apiErr.Kind != RateLimited || apiErr.Status != http.StatusForbidden || apiErr.RetryAfter != 0 || !apiErr.ResetAt.Equal(start.Add(30*time.Second)) {
		t.Fatalf("rate limit error = %+v, want 403 rate-limited with reset at +30s", apiErr)
	}
	if !covIsKind(err, RateLimited) {
		t.Fatalf("KindOf(%v) != rate-limited", err)
	}
	if waits := clk.waitsRecorded(); len(waits) != 0 {
		t.Fatalf("clock waits after immediate error = %v, want none", waits)
	}
	gate := covGateSnapshot(fac)
	if !gate.resetPending || !gate.resetAt.Equal(start.Add(30*time.Second)) || gate.remaining != 0 || gate.resource != "core" || gate.limit != 5000 {
		t.Fatalf("gate state = %+v, want primary reset pending at +30s with remaining 0", gate)
	}
	requests := fake.Requests()
	if len(requests) != 1 || requests[0].Status != http.StatusForbidden {
		t.Fatalf("requests = %+v, want one 403", requests)
	}

	var checks []CheckRun
	resultCh := make(chan error, 1)
	go func() {
		var callErr error
		checks, callErr = client.CheckRuns(ctx, "H", CheckFilter{})
		resultCh <- callErr
	}()
	wait := clk.nextWait(t)
	if wait != 30*time.Second {
		t.Fatalf("blocked wait = %v, want 30s", wait)
	}
	if got := len(fake.Requests()); got != 1 {
		t.Fatalf("requests while blocked = %d, want 1", got)
	}
	clk.Advance(wait)
	if err := covWaitError(t, resultCh); err != nil {
		t.Fatalf("CheckRuns() after reset error = %v, want nil", err)
	}
	if len(checks) != 1 || checks[0].ID != 1 {
		t.Fatalf("CheckRuns() after reset = %+v, want check 1", checks)
	}
	requests = fake.Requests()
	if len(requests) != 2 || requests[1].Status != http.StatusOK {
		t.Fatalf("requests after reset = %+v, want 403 then 200", requests)
	}
	gate = covGateSnapshot(fac)
	if gate.resetPending || gate.remaining != 5000 {
		t.Fatalf("gate state after reset = %+v, want reset cleared and remaining 5000", gate)
	}
	if waits := clk.waitsRecorded(); len(waits) != 1 || waits[0] != 30*time.Second {
		t.Fatalf("clock waits = %v, want [30s]", waits)
	}
}

// TestGitHubCoverageRateLimitSecondaryAnd429 checks 403 secondary limits and 429 responses wait for Retry-After with the 60-second default and resume after Clock.Advance.
func TestGitHubCoverageRateLimitSecondaryAnd429(t *testing.T) {
	start := time.Date(2026, 4, 5, 6, 7, 8, 0, time.UTC)
	cases := []struct {
		name      string
		status    int
		headers   map[string]string
		body      string
		wantRetry time.Duration
	}{
		{
			name:   "403 retry after",
			status: http.StatusForbidden,
			headers: map[string]string{
				"Retry-After":           "12",
				"X-RateLimit-Limit":     "5000",
				"X-RateLimit-Remaining": "4000",
			},
			body:      `{"message":"You have exceeded a secondary rate limit"}`,
			wantRetry: 12 * time.Second,
		},
		{
			name:   "403 secondary marker default",
			status: http.StatusForbidden,
			headers: map[string]string{
				"X-RateLimit-Limit":     "5000",
				"X-RateLimit-Remaining": "4000",
			},
			body:      `{"message":"You have exceeded a secondary rate limit."}`,
			wantRetry: 60 * time.Second,
		},
		{
			name:   "429 retry after",
			status: http.StatusTooManyRequests,
			headers: map[string]string{
				"Retry-After":           "7",
				"X-RateLimit-Limit":     "5000",
				"X-RateLimit-Remaining": "4000",
			},
			body:      `{"message":"slow down"}`,
			wantRetry: 7 * time.Second,
		},
		{
			name:      "429 default retry after",
			status:    http.StatusTooManyRequests,
			body:      `{"message":"slow down"}`,
			wantRetry: 60 * time.Second,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			clk := newCovClock(start)
			fake := covNewFake(t, clk, nil, nil)
			fake.SetChecks("H", fakegithub.CheckRun{ID: 2, Name: "build", Status: "completed", Conclusion: "success"})
			fake.Inject(fakegithub.Fault{
				Endpoint: "GET /repos/acme/project/commits/H/check-runs",
				Status:   tc.status,
				Headers:  tc.headers,
				Body:     tc.body,
			})
			client, fac := covNewClient(t, fake, clk, nil)
			ctx := context.Background()

			_, err := client.CheckRuns(ctx, "H", CheckFilter{})
			var apiErr *Error
			if !errors.As(err, &apiErr) {
				t.Fatalf("CheckRuns() error = %T %v, want *Error", err, err)
			}
			if apiErr.Kind != RateLimited || apiErr.Status != tc.status || apiErr.RetryAfter != tc.wantRetry || !apiErr.ResetAt.IsZero() {
				t.Fatalf("secondary limit error = %+v, want status %d retry-after %v without reset", apiErr, tc.status, tc.wantRetry)
			}
			if !covIsKind(err, RateLimited) {
				t.Fatalf("KindOf(%v) != rate-limited", err)
			}
			if waits := clk.waitsRecorded(); len(waits) != 0 {
				t.Fatalf("clock waits after immediate error = %v, want none", waits)
			}
			gate := covGateSnapshot(fac)
			if !gate.secondaryUntil.Equal(start.Add(tc.wantRetry)) || gate.resetPending {
				t.Fatalf("gate state = %+v, want secondary until %v without primary reset", gate, start.Add(tc.wantRetry))
			}
			requests := fake.Requests()
			if len(requests) != 1 || requests[0].Status != tc.status {
				t.Fatalf("requests = %+v, want one status %d", requests, tc.status)
			}

			var checks []CheckRun
			resultCh := make(chan error, 1)
			go func() {
				var callErr error
				checks, callErr = client.CheckRuns(ctx, "H", CheckFilter{})
				resultCh <- callErr
			}()
			wait := clk.nextWait(t)
			if wait != tc.wantRetry {
				t.Fatalf("blocked wait = %v, want %v", wait, tc.wantRetry)
			}
			if got := len(fake.Requests()); got != 1 {
				t.Fatalf("requests while blocked = %d, want 1", got)
			}
			clk.Advance(wait)
			if err := covWaitError(t, resultCh); err != nil {
				t.Fatalf("CheckRuns() after wait error = %v, want nil", err)
			}
			if len(checks) != 1 || checks[0].ID != 2 {
				t.Fatalf("CheckRuns() after wait = %+v, want check 2", checks)
			}
			requests = fake.Requests()
			if len(requests) != 2 || requests[1].Status != http.StatusOK {
				t.Fatalf("requests after wait = %+v, want one error then 200", requests)
			}
		})
	}
}

// TestGitHubCoverageBackoff5xx checks 5xx reads retry three times with exponential backoff capped at BackoffMax driven by Clock.Advance, then reset after a successful probe.
func TestGitHubCoverageBackoff5xx(t *testing.T) {
	clk := newCovClock(time.Date(2026, 5, 6, 7, 8, 9, 0, time.UTC))
	r, mainHead, _ := covLinearRepo(t)
	fake := covNewFake(t, clk, r, nil)
	fake.Inject(fakegithub.Fault{
		Endpoint: "GET /repos/{owner}/{repo}/git/ref/heads/main",
		Status:   http.StatusServiceUnavailable,
		Body:     `{"message":"unavailable"}`,
		Times:    3,
	})
	client, fac := covNewClient(t, fake, clk, func(cfg *Config) {
		cfg.BackoffMax = 3 * time.Second
	})
	covFixJitter(fac)
	ctx := context.Background()

	var head string
	errCh := make(chan error, 1)
	go func() {
		var callErr error
		head, callErr = client.BranchHead(ctx, "main")
		errCh <- callErr
	}()
	for i, want := range []time.Duration{time.Second, 2 * time.Second} {
		got := clk.nextWait(t)
		if got != want {
			t.Fatalf("backoff wait %d = %v, want %v", i+1, got, want)
		}
		if reqs := fake.Requests(); len(reqs) != i+1 {
			t.Fatalf("requests before backoff wait %d release = %d, want %d", i+1, len(reqs), i+1)
		}
		clk.Advance(got)
	}
	err := covWaitError(t, errCh)
	var apiErr *Error
	if !errors.As(err, &apiErr) || apiErr.Kind != GitHub || apiErr.Status != http.StatusServiceUnavailable {
		t.Fatalf("BranchHead() after three 5xx = %v, want github-error 503", err)
	}
	if !covIsKind(err, GitHub) {
		t.Fatalf("KindOf(%v) != github-error", err)
	}
	if head != "" {
		t.Fatalf("BranchHead() head after error = %q, want empty", head)
	}
	requests := fake.Requests()
	if len(requests) != 3 {
		t.Fatalf("requests after three attempts = %d, want 3", len(requests))
	}
	for i, req := range requests {
		if req.Status != http.StatusServiceUnavailable {
			t.Fatalf("request %d status = %d, want 503", i+1, req.Status)
		}
	}
	gate := covGateSnapshot(fac)
	if gate.backoffAttempt != 3 || gate.backoff != 3*time.Second || gate.probeInFlight {
		t.Fatalf("gate backoff state = %+v, want attempt 3 with capped 3s", gate)
	}

	var finalHead string
	finalCh := make(chan error, 1)
	go func() {
		var callErr error
		finalHead, callErr = client.BranchHead(ctx, "main")
		finalCh <- callErr
	}()
	if got := clk.nextWait(t); got != 3*time.Second {
		t.Fatalf("capped backoff wait = %v, want 3s", got)
	}
	if reqs := fake.Requests(); len(reqs) != 3 {
		t.Fatalf("requests before release = %d, want 3", len(reqs))
	}
	clk.Advance(3 * time.Second)
	if err := covWaitError(t, finalCh); err != nil {
		t.Fatalf("probe BranchHead() error = %v, want nil", err)
	}
	if finalHead != mainHead {
		t.Fatalf("probe BranchHead() = %q, want %q", finalHead, mainHead)
	}
	requests = fake.Requests()
	if len(requests) != 4 {
		t.Fatalf("requests after probe = %d, want 4", len(requests))
	}
	wantStatuses := []int{http.StatusServiceUnavailable, http.StatusServiceUnavailable, http.StatusServiceUnavailable, http.StatusOK}
	for i, want := range wantStatuses {
		if requests[i].Status != want {
			t.Fatalf("request %d status = %d, want %d", i+1, requests[i].Status, want)
		}
	}
	gate = covGateSnapshot(fac)
	if gate.backoffAttempt != 0 || gate.backoff != 0 || gate.probeInFlight || !gate.backoffUntil.IsZero() {
		t.Fatalf("gate state after successful probe = %+v, want cleared backoff", gate)
	}
	waits := clk.waitsRecorded()
	if want := []time.Duration{time.Second, 2 * time.Second, 3 * time.Second}; !reflect.DeepEqual(waits, want) {
		t.Fatalf("clock waits = %v, want %v", waits, want)
	}
}

// TestGitHubCoverageRateLimitCancelDuringWait checks cancelling during a secondary limit or backoff wait returns the context error rather than rate-limited and sends no further request.
func TestGitHubCoverageRateLimitCancelDuringWait(t *testing.T) {
	start := time.Date(2026, 4, 5, 6, 7, 8, 0, time.UTC)

	t.Run("secondary limit wait", func(t *testing.T) {
		clk := newCovClock(start)
		fake := covNewFake(t, clk, nil, nil)
		fake.Inject(fakegithub.Fault{
			Endpoint: "GET /repos/acme/project/commits/H/check-runs",
			Status:   http.StatusTooManyRequests,
			Headers:  map[string]string{"Retry-After": "30"},
			Body:     `{"message":"slow down"}`,
		})
		client, fac := covNewClient(t, fake, clk, nil)
		if _, err := client.CheckRuns(context.Background(), "H", CheckFilter{}); !covIsKind(err, RateLimited) {
			t.Fatalf("seeding CheckRuns() error = %v, want rate-limited", err)
		}

		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		errCh := make(chan error, 1)
		go func() {
			_, err := client.CheckRuns(ctx, "H", CheckFilter{})
			errCh <- err
		}()
		if wait := clk.nextWait(t); wait != 30*time.Second {
			t.Fatalf("blocked wait = %v, want 30s", wait)
		}
		if got := len(fake.Requests()); got != 1 {
			t.Fatalf("requests while blocked = %d, want 1", got)
		}
		cancel()
		err := covWaitError(t, errCh)
		if !errors.Is(err, context.Canceled) || err != context.Canceled {
			t.Fatalf("cancelled CheckRuns() error = %v, want context.Canceled", err)
		}
		if kind, ok := KindOf(err); ok {
			t.Fatalf("KindOf(cancel) = %q, want not a GitHub kind", kind)
		}
		var apiErr *Error
		if errors.As(err, &apiErr) {
			t.Fatalf("cancelled CheckRuns() error = %+v, want plain context error", apiErr)
		}
		if got := len(fake.Requests()); got != 1 {
			t.Fatalf("requests after cancel = %d, want 1", got)
		}
		if got := covGateWaiters(fac); got != 0 {
			t.Fatalf("gate waiters after cancel = %d, want 0", got)
		}
		if waits := clk.waitsRecorded(); len(waits) != 1 || waits[0] != 30*time.Second {
			t.Fatalf("clock waits = %v, want [30s]", waits)
		}
	})

	t.Run("backoff wait", func(t *testing.T) {
		clk := newCovClock(start)
		fake := covNewFake(t, clk, nil, nil)
		fake.Inject(fakegithub.Fault{
			Endpoint: "GET /repos/{owner}/{repo}/git/ref/heads/main",
			Status:   http.StatusServiceUnavailable,
			Body:     `{"message":"unavailable"}`,
		})
		client, fac := covNewClient(t, fake, clk, nil)
		covFixJitter(fac)

		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		errCh := make(chan error, 1)
		go func() {
			_, err := client.BranchHead(ctx, "main")
			errCh <- err
		}()
		if wait := clk.nextWait(t); wait != time.Second {
			t.Fatalf("blocked wait = %v, want 1s", wait)
		}
		if got := len(fake.Requests()); got != 1 {
			t.Fatalf("requests while blocked = %d, want 1", got)
		}
		cancel()
		err := covWaitError(t, errCh)
		if !errors.Is(err, context.Canceled) || err != context.Canceled {
			t.Fatalf("cancelled BranchHead() error = %v, want context.Canceled", err)
		}
		if kind, ok := KindOf(err); ok {
			t.Fatalf("KindOf(cancel) = %q, want not a GitHub kind", kind)
		}
		if got := len(fake.Requests()); got != 1 {
			t.Fatalf("requests after cancel = %d, want 1", got)
		}
		if got := covGateWaiters(fac); got != 0 {
			t.Fatalf("gate waiters after cancel = %d, want 0", got)
		}
	})
}

// TestGitHubCoverageRerunFailedJobsUnknownOutcome checks an ApplyThenFail 5xx reports github-error with MayHaveSucceeded, sends the non-idempotent POST once, and leaves the applied rerun state observable.
func TestGitHubCoverageRerunFailedJobsUnknownOutcome(t *testing.T) {
	clk := newCovClock(time.Date(2026, 5, 6, 7, 8, 9, 0, time.UTC))
	fake := covNewFake(t, clk, nil, nil)
	fake.SetWorkflowRuns(fakegithub.WorkflowRun{
		ID:           4242,
		Name:         "ci",
		Event:        "pull_request",
		Status:       "completed",
		Conclusion:   "failure",
		CheckSuiteID: 7,
		RunAttempt:   1,
	})
	fake.Inject(fakegithub.Fault{
		Endpoint:      "POST /repos/{owner}/{repo}/actions/runs/4242/rerun-failed-jobs",
		Status:        http.StatusServiceUnavailable,
		Body:          `{"message":"service unavailable"}`,
		ApplyThenFail: true,
		Times:         1,
	})
	client, _ := covNewClient(t, fake, clk, nil)
	ctx := context.Background()

	rerun, err := client.RerunFailedJobs(ctx, 4242)
	if err == nil {
		t.Fatal("RerunFailedJobs() error = nil, want github-error")
	}
	if rerun != (Rerun{}) {
		t.Fatalf("RerunFailedJobs() result = %+v, want zero Rerun", rerun)
	}
	var apiErr *Error
	if !errors.As(err, &apiErr) {
		t.Fatalf("RerunFailedJobs() error = %T %v, want *Error", err, err)
	}
	if apiErr.Kind != GitHub || apiErr.Status != http.StatusServiceUnavailable || !apiErr.MayHaveSucceeded {
		t.Fatalf("RerunFailedJobs() error = %+v, want github-error 503 with MayHaveSucceeded", apiErr)
	}
	if !covIsKind(err, GitHub) {
		t.Fatalf("KindOf(%v) != github-error", err)
	}
	requests := fake.Requests()
	if len(requests) != 1 {
		t.Fatalf("requests after failed rerun = %d, want 1 without resend", len(requests))
	}
	if requests[0].Method != http.MethodPost || requests[0].Path != "/repos/acme/project/actions/runs/4242/rerun-failed-jobs" || requests[0].Status != http.StatusServiceUnavailable {
		t.Fatalf("rerun request = %s %s status %d, want POST rerun-failed-jobs 503", requests[0].Method, requests[0].Path, requests[0].Status)
	}

	clk.Advance(time.Second)
	run, err := client.WorkflowRun(ctx, 4242)
	if err != nil {
		t.Fatalf("WorkflowRun() after applied rerun error = %v, want nil", err)
	}
	if run.RunAttempt != 2 || run.Status != "queued" || run.Conclusion != "" {
		t.Fatalf("WorkflowRun() after applied rerun = %+v, want attempt 2 queued without conclusion", run)
	}
	requests = fake.Requests()
	if len(requests) != 2 {
		t.Fatalf("requests after verification = %d, want 2", len(requests))
	}
	if requests[0].Method != http.MethodPost || requests[1].Method != http.MethodGet || requests[1].Path != "/repos/acme/project/actions/runs/4242" || requests[1].Status != http.StatusOK {
		t.Fatalf("verification requests = %s %s, %s %s status %d", requests[0].Method, requests[0].Path, requests[1].Method, requests[1].Path, requests[1].Status)
	}
	if left := fake.UnconsumedFaults(); len(left) != 0 {
		t.Fatalf("unconsumed faults = %+v, want none", left)
	}
}

// TestGitHubCoverageErrorMappingAndKindOf checks HTTP failures map to each closed Kind with status and extra fields, and KindOf extracts kinds from direct and wrapped errors only.
func TestGitHubCoverageErrorMappingAndKindOf(t *testing.T) {
	clkStart := time.Date(2026, 6, 7, 8, 9, 10, 0, time.UTC)

	t.Run("read status mapping", func(t *testing.T) {
		cases := []struct {
			name       string
			status     int
			headers    map[string]string
			body       string
			wantKind   Kind
			wantStatus int
			wantRetry  time.Duration
		}{
			{name: "400 bad request", status: http.StatusBadRequest, body: `{"message":"bad request"}`, wantKind: GitHub, wantStatus: http.StatusBadRequest},
			{name: "401 unauthorized", status: http.StatusUnauthorized, body: `{"message":"Bad credentials"}`, wantKind: Auth, wantStatus: http.StatusUnauthorized},
			{name: "403 auth", status: http.StatusForbidden, headers: map[string]string{"X-RateLimit-Remaining": "4999"}, body: `{"message":"Resource not accessible by integration"}`, wantKind: Auth, wantStatus: http.StatusForbidden},
			{name: "403 branch protected", status: http.StatusForbidden, headers: map[string]string{"X-RateLimit-Remaining": "4999"}, body: `{"message":"Repository rule violations found"}`, wantKind: BranchProtected, wantStatus: http.StatusForbidden},
			{name: "403 primary limit", status: http.StatusForbidden, headers: map[string]string{"X-RateLimit-Remaining": "0"}, body: `{"message":"API rate limit exceeded"}`, wantKind: RateLimited, wantStatus: http.StatusForbidden},
			{name: "404 not found", status: http.StatusNotFound, body: `{"message":"Not Found"}`, wantKind: NotFound, wantStatus: http.StatusNotFound},
			{name: "409 conflict", status: http.StatusConflict, body: `{"message":"Conflict"}`, wantKind: Conflict, wantStatus: http.StatusConflict},
			{name: "422 branch protected", status: http.StatusUnprocessableEntity, body: `{"message":"Validation Failed","errors":[{"resource":"ProtectedBranch","code":"protected","message":"protected ref"}]}`, wantKind: BranchProtected, wantStatus: http.StatusUnprocessableEntity},
			{name: "422 not fast forward", status: http.StatusUnprocessableEntity, body: `{"message":"Update is not a fast forward"}`, wantKind: Conflict, wantStatus: http.StatusUnprocessableEntity},
			{name: "422 unclassified", status: http.StatusUnprocessableEntity, body: `{"message":"Validation Failed"}`, wantKind: GitHub, wantStatus: http.StatusUnprocessableEntity},
			{name: "429 secondary limit", status: http.StatusTooManyRequests, headers: map[string]string{"Retry-After": "15"}, body: `{"message":"slow down"}`, wantKind: RateLimited, wantStatus: http.StatusTooManyRequests, wantRetry: 15 * time.Second},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				clk := newCovClock(clkStart)
				fake := covNewFake(t, clk, nil, nil)
				fake.Inject(fakegithub.Fault{
					Endpoint: "GET /repos/acme/project/commits/H/check-runs",
					Status:   tc.status,
					Headers:  tc.headers,
					Body:     tc.body,
				})
				client, _ := covNewClient(t, fake, clk, nil)
				_, err := client.CheckRuns(context.Background(), "H", CheckFilter{})
				if err == nil {
					t.Fatal("CheckRuns() error = nil, want mapped error")
				}
				var apiErr *Error
				if !errors.As(err, &apiErr) {
					t.Fatalf("CheckRuns() error = %T %v, want *Error", err, err)
				}
				if apiErr.Kind != tc.wantKind || apiErr.Status != tc.wantStatus || apiErr.RetryAfter != tc.wantRetry {
					t.Fatalf("mapped error = %+v, want kind %q status %d retry %v", apiErr, tc.wantKind, tc.wantStatus, tc.wantRetry)
				}
				if !covIsKind(err, tc.wantKind) {
					t.Fatalf("KindOf(%v) != %q", err, tc.wantKind)
				}
				wrapped := fmt.Errorf("wrapped: %w", err)
				if kind, ok := KindOf(wrapped); !ok || kind != tc.wantKind {
					t.Fatalf("KindOf(wrapped) = (%q, %v), want (%q, true)", kind, ok, tc.wantKind)
				}
				requests := fake.Requests()
				if len(requests) != 1 {
					t.Fatalf("requests = %d, want 1", len(requests))
				}
				if requests[0].Method != http.MethodGet || requests[0].Path != "/repos/acme/project/commits/H/check-runs" || requests[0].Status != tc.wantStatus {
					t.Fatalf("request = %s %s status %d, want GET check-runs status %d", requests[0].Method, requests[0].Path, requests[0].Status, tc.wantStatus)
				}
			})
		}
	})

	t.Run("decode failure", func(t *testing.T) {
		clk := newCovClock(clkStart)
		fake := covNewFake(t, clk, nil, nil)
		fake.Inject(fakegithub.Fault{
			Endpoint: "GET /repos/acme/project/actions/runs/77",
			Status:   http.StatusOK,
			Body:     `not-json`,
		})
		client, _ := covNewClient(t, fake, clk, nil)
		_, err := client.WorkflowRun(context.Background(), 77)
		if err == nil {
			t.Fatal("WorkflowRun() error = nil, want decode github-error")
		}
		var apiErr *Error
		if !errors.As(err, &apiErr) {
			t.Fatalf("WorkflowRun() error = %T %v, want *Error", err, err)
		}
		if apiErr.Kind != GitHub || apiErr.Status != http.StatusOK {
			t.Fatalf("mapped error = %+v, want github-error status 200", apiErr)
		}
		if !covIsKind(err, GitHub) {
			t.Fatalf("KindOf(%v) != github-error", err)
		}
		requests := fake.Requests()
		if len(requests) != 1 || requests[0].Method != http.MethodGet || requests[0].Status != http.StatusOK {
			t.Fatalf("requests = %+v, want one GET 200", requests)
		}
	})

	t.Run("500 server error", func(t *testing.T) {
		clk := newCovClock(clkStart)
		fake := covNewFake(t, clk, nil, nil)
		fake.SetWorkflowRuns(fakegithub.WorkflowRun{ID: 55, Name: "ci", Status: "completed", Conclusion: "failure"})
		fake.Inject(fakegithub.Fault{
			Endpoint: "POST /repos/{owner}/{repo}/actions/runs/55/rerun-failed-jobs",
			Status:   http.StatusInternalServerError,
			Body:     `{"message":"server error"}`,
		})
		client, _ := covNewClient(t, fake, clk, nil)
		_, err := client.RerunFailedJobs(context.Background(), 55)
		var apiErr *Error
		if !errors.As(err, &apiErr) {
			t.Fatalf("RerunFailedJobs() error = %T %v, want *Error", err, err)
		}
		if apiErr.Kind != GitHub || apiErr.Status != http.StatusInternalServerError || !apiErr.MayHaveSucceeded {
			t.Fatalf("mapped error = %+v, want github-error 500 with MayHaveSucceeded", apiErr)
		}
		if !covIsKind(err, GitHub) {
			t.Fatalf("KindOf(%v) != github-error", err)
		}
		requests := fake.Requests()
		if len(requests) != 1 || requests[0].Status != http.StatusInternalServerError {
			t.Fatalf("requests = %+v, want one 500", requests)
		}
	})

	t.Run("network failure", func(t *testing.T) {
		// Release the listener but keep the port's reservation: portalloc's lock
		// and out-of-ephemeral placement stop another process from taking it.
		reservation := portalloc.ReserveForTest(t)
		if err := reservation.Release(); err != nil {
			t.Fatalf("releasing reserved test port: %v", err)
		}
		baseURL := fmt.Sprintf("http://127.0.0.1:%d", reservation.Port())
		clk := newCovClock(clkStart)
		f, err := New(Config{
			Owner:   "acme",
			Repo:    "project",
			BaseURL: baseURL,
			Token:   covDefaultToken,
			Now:     clk.Now,
			After:   clk.After,
		})
		if err != nil {
			t.Fatalf("New() error = %v, want nil", err)
		}
		_, callErr := f.View("main").RerunFailedJobs(context.Background(), 1)
		var apiErr *Error
		if !errors.As(callErr, &apiErr) {
			t.Fatalf("RerunFailedJobs() error = %T %v, want *Error", callErr, callErr)
		}
		if apiErr.Kind != GitHub || apiErr.Status != 0 || !apiErr.MayHaveSucceeded {
			t.Fatalf("network error = %+v, want github-error status 0 with MayHaveSucceeded", apiErr)
		}
		if !covIsKind(callErr, GitHub) {
			t.Fatalf("KindOf(%v) != github-error", callErr)
		}
	})

	t.Run("update ref branch protected", func(t *testing.T) {
		clk := newCovClock(clkStart)
		r, mainHead, featureHead := covDivergentRepo(t)
		fake := covNewFake(t, clk, r, nil)
		fake.SetPushRestriction("main", "required-checks")
		client, _ := covNewClient(t, fake, clk, nil)
		err := client.UpdateRef(context.Background(), "main", featureHead)
		var apiErr *Error
		if !errors.As(err, &apiErr) {
			t.Fatalf("UpdateRef() error = %T %v, want *Error", err, err)
		}
		if apiErr.Kind != BranchProtected || apiErr.Status != http.StatusUnprocessableEntity {
			t.Fatalf("UpdateRef() error = %+v, want branch-protected 422", apiErr)
		}
		if !covIsKind(err, BranchProtected) {
			t.Fatalf("KindOf(%v) != branch-protected", err)
		}
		requests := fake.Requests()
		if len(requests) != 1 || requests[0].Method != http.MethodPatch || requests[0].Status != http.StatusUnprocessableEntity {
			t.Fatalf("requests = %+v, want one PATCH 422", requests)
		}
		if head, ok := r.RemoteHead("main"); !ok || head != mainHead {
			t.Fatalf("remote main head = (%q, %v), want unchanged (%q, true)", head, ok, mainHead)
		}
	})

	t.Run("update ref not fast forward", func(t *testing.T) {
		clk := newCovClock(clkStart)
		r, mainHead, featureHead := covDivergentRepo(t)
		fake := covNewFake(t, clk, r, nil)
		client, _ := covNewClient(t, fake, clk, nil)
		err := client.UpdateRef(context.Background(), "main", featureHead)
		var apiErr *Error
		if !errors.As(err, &apiErr) {
			t.Fatalf("UpdateRef() error = %T %v, want *Error", err, err)
		}
		if apiErr.Kind != Conflict || apiErr.Status != http.StatusUnprocessableEntity || apiErr.CurrentHead != mainHead {
			t.Fatalf("UpdateRef() error = %+v, want conflict 422 with current head %s", apiErr, mainHead)
		}
		if !covIsKind(err, Conflict) {
			t.Fatalf("KindOf(%v) != conflict", err)
		}
		requests := fake.Requests()
		if len(requests) != 2 {
			t.Fatalf("requests = %d, want 2", len(requests))
		}
		if requests[0].Method != http.MethodPatch || requests[0].Path != "/repos/acme/project/git/refs/heads/main" || requests[0].Status != http.StatusUnprocessableEntity {
			t.Fatalf("first request = %s %s status %d, want PATCH main 422", requests[0].Method, requests[0].Path, requests[0].Status)
		}
		if requests[1].Method != http.MethodGet || requests[1].Path != "/repos/acme/project/git/ref/heads/main" || requests[1].Status != http.StatusOK {
			t.Fatalf("second request = %s %s status %d, want GET main 200", requests[1].Method, requests[1].Path, requests[1].Status)
		}
		if head, ok := r.RemoteHead("main"); !ok || head != mainHead {
			t.Fatalf("remote main head = (%q, %v), want unchanged (%q, true)", head, ok, mainHead)
		}
	})

	t.Run("kind of non github errors", func(t *testing.T) {
		if kind, ok := KindOf(nil); ok || kind != "" {
			t.Fatalf("KindOf(nil) = (%q, %v), want (\"\", false)", kind, ok)
		}
		if kind, ok := KindOf(errors.New("plain")); ok || kind != "" {
			t.Fatalf("KindOf(plain) = (%q, %v), want (\"\", false)", kind, ok)
		}
		if kind, ok := KindOf((*Error)(nil)); ok || kind != "" {
			t.Fatalf("KindOf(typed nil) = (%q, %v), want (\"\", false)", kind, ok)
		}
		base := &Error{Kind: NotFound, Status: http.StatusNotFound, Message: "missing"}
		if kind, ok := KindOf(fmt.Errorf("outer: %w", base)); !ok || kind != NotFound {
			t.Fatalf("KindOf(wrapped) = (%q, %v), want (not-found, true)", kind, ok)
		}
	})
}
