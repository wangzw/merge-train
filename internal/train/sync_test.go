package train

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"sync"
	"testing"
	"time"

	"github.com/wangzw/merge-train/internal/github"
	"github.com/wangzw/merge-train/internal/problem"
)

type syncTestTickExtension struct {
	mu    sync.Mutex
	calls int
	state tickState
	fn    func(context.Context, *targetActor, *tickState) error
}

func (e *syncTestTickExtension) ExtendTick(ctx context.Context, a *targetActor, st *tickState) error {
	e.mu.Lock()
	e.calls++
	if st != nil {
		e.state = *st
	}
	fn := e.fn
	e.mu.Unlock()
	if fn != nil {
		return fn(ctx, a, st)
	}
	return nil
}

func (e *syncTestTickExtension) callCount() int {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.calls
}

func (e *syncTestTickExtension) recordedState() tickState {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.state
}

type syncTestCallResult struct {
	resp SyncResponse
	err  error
}

func syncTestWaitSignal(t *testing.T, ch <-chan struct{}, what string) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(testHangTimeout):
		t.Fatalf("timed out waiting for %s", what)
	}
}

func syncTestWaitResult(t *testing.T, ch <-chan syncTestCallResult) syncTestCallResult {
	t.Helper()
	select {
	case result := <-ch:
		return result
	case <-time.After(testHangTimeout):
		t.Fatal("timed out waiting for Sync to return")
		return syncTestCallResult{}
	}
}

func syncTestLoadTarget(t *testing.T, env *actorTestEnv, target string) targetRow {
	t.Helper()
	row, found, err := env.svc.store.targetByKey(env.db, env.repo, target)
	if err != nil || !found {
		t.Fatalf("loading target %s: found=%v err=%v", target, found, err)
	}
	return row
}

// TestSyncWaitsForTickAndReturnsPostTickCursorAndObservedAt checks that Sync waits for the tick and its extension to finish and returns the updated cursor and observation time.
func TestSyncWaitsForTickAndReturnsPostTickCursorAndObservedAt(t *testing.T) {
	env := newActorTestEnv(t, func(_ *Config, gh *fakeGitHub) {
		gh.setBranch("main", "head-0")
	})
	env.defaultActor(t)
	ext := &syncTestTickExtension{}
	env.svc.tickExtension = ext
	env.clk.Advance(5 * time.Second)
	env.gh.setBranch("main", "head-1")

	entered := make(chan struct{}, 1)
	release := make(chan struct{})
	var releaseOnce sync.Once
	releaseHook := func() { releaseOnce.Do(func() { close(release) }) }
	defer releaseHook()
	env.gh.setBranchHook(func(ctx context.Context, branch string) (string, error, bool) {
		if branch != "main" {
			return "", nil, false
		}
		select {
		case entered <- struct{}{}:
		default:
		}
		select {
		case <-release:
			return "head-1", nil, true
		case <-ctx.Done():
			return "", ctx.Err(), true
		}
	})

	results := make(chan syncTestCallResult, 1)
	go func() {
		resp, err := env.svc.Sync(context.Background(), SyncRequest{Target: "main"})
		results <- syncTestCallResult{resp: resp, err: err}
	}()
	syncTestWaitSignal(t, entered, "tick BranchHead")
	select {
	case result := <-results:
		t.Fatalf("Sync returned before the tick finished: %+v", result)
	default:
	}
	releaseHook()
	result := syncTestWaitResult(t, results)
	if result.err != nil {
		t.Fatalf("Sync: %v", result.err)
	}
	wantObserved := env.now.Add(5 * time.Second)
	if result.resp.Cursor != 1 || !result.resp.ObservedAt.Equal(wantObserved) {
		t.Errorf("Sync response = %+v, want cursor 1 observed_at %v", result.resp, wantObserved)
	}
	row := syncTestLoadTarget(t, env, "main")
	if row.TargetHead != "head-1" || row.LastCursor != 1 || row.ObservedAt == nil || !row.ObservedAt.Equal(wantObserved) {
		t.Errorf("target row after sync = %+v", row)
	}
	events := tickEvents(t, env, "main")
	if len(events) != 1 || events[0].Type != "target_changed_externally" || events[0].ID != 1 {
		t.Errorf("events after sync = %+v, want one target_changed_externally event", events)
	}
	if ext.callCount() != 1 {
		t.Errorf("tick extension calls = %d, want 1", ext.callCount())
	}
	if st := ext.recordedState(); st.Target.TargetHead != "head-1" || !st.ObservedAt.Equal(wantObserved) {
		t.Errorf("tick extension state = %+v, want target head-1 observed_at %v", st, wantObserved)
	}
}

// TestSyncTimeoutReturns504AndKeepsState checks that an unfinished tick returns timeout after the injected 30-second deadline without damaging persisted state.
func TestSyncTimeoutReturns504AndKeepsState(t *testing.T) {
	env := newActorTestEnv(t, func(_ *Config, gh *fakeGitHub) {
		gh.setBranch("main", "head-0")
	})
	env.defaultActor(t)
	before := syncTestLoadTarget(t, env, "main")

	entered := make(chan struct{})
	release := make(chan struct{})
	var releaseOnce sync.Once
	releaseHook := func() { releaseOnce.Do(func() { close(release) }) }
	defer releaseHook()
	enteredOnce := sync.Once{}
	env.svc.tickExtension = &syncTestTickExtension{fn: func(ctx context.Context, _ *targetActor, _ *tickState) error {
		enteredOnce.Do(func() { close(entered) })
		select {
		case <-release:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}}

	results := make(chan syncTestCallResult, 1)
	go func() {
		resp, err := env.svc.Sync(context.Background(), SyncRequest{Target: "main"})
		results <- syncTestCallResult{resp: resp, err: err}
	}()
	syncTestWaitSignal(t, entered, "tick extension")
	env.clk.waitForAfter(t)
	env.clk.Advance(30 * time.Second)

	result := syncTestWaitResult(t, results)
	if result.err == nil {
		t.Fatalf("Sync after 30s timeout succeeded with %+v", result.resp)
	}
	code, status, _ := problemCode(t, result.err)
	if code != problem.ProblemTypePrefix+"timeout" || status != http.StatusGatewayTimeout {
		t.Errorf("timeout problem = %s/%d, want timeout/504", code, status)
	}
	row := syncTestLoadTarget(t, env, "main")
	if row.TargetHead != "head-0" || row.InvalidAt != nil || row.LastCursor != 0 ||
		row.ObservedAt == nil || !row.ObservedAt.Equal(before.ObservedAt.UTC()) {
		t.Errorf("state changed on timeout: before=%+v after=%+v", before, row)
	}
	if events := tickEvents(t, env, "main"); len(events) != 0 {
		t.Errorf("events after timeout = %+v, want none", events)
	}

	releaseHook()
	idleCtx, cancel := context.WithTimeout(context.Background(), testHangTimeout)
	defer cancel()
	if err := env.svc.WaitIdle(idleCtx); err != nil {
		t.Fatalf("WaitIdle after releasing tick: %v", err)
	}
	row = syncTestLoadTarget(t, env, "main")
	if row.TargetHead != "head-0" || row.InvalidAt != nil || row.LastCursor != 0 {
		t.Errorf("state damaged after delayed tick completion: %+v", row)
	}

	resp, err := env.svc.Sync(context.Background(), SyncRequest{Target: "main"})
	if err != nil {
		t.Fatalf("Sync after timeout recovery: %v", err)
	}
	if resp.Cursor != 0 || !resp.ObservedAt.Equal(env.now.Add(30*time.Second)) {
		t.Errorf("Sync after timeout = %+v, want cursor 0 observed_at %v", resp, env.now.Add(30*time.Second))
	}
}

// TestSyncResultWinsOverTimeout checks a ready successful result is returned even when the work timeout is also ready.
func TestSyncResultWinsOverTimeout(t *testing.T) {
	s := &Service{}
	for i := 0; i < 64; i++ {
		workCtx, cancel := context.WithCancelCause(context.Background())
		cancel(errSyncTimeout)
		done := make(chan syncWorkResult, 1)
		want := SyncResponse{Cursor: int64(i + 1), ObservedAt: supportTestTime}
		done <- syncWorkResult{response: want}
		resp, err := s.awaitSyncResult(context.Background(), workCtx, done, cancel)
		if err != nil {
			t.Fatalf("awaitSyncResult() error = %v; want successful result", err)
		}
		if resp.Cursor != want.Cursor || !resp.ObservedAt.Equal(want.ObservedAt) {
			t.Fatalf("awaitSyncResult() response = %+v; want %+v", resp, want)
		}
	}
}

// TestSyncTimeoutCauseWithRealError checks a definite result error is returned even after the work context timed out.
func TestSyncTimeoutCauseWithRealError(t *testing.T) {
	s := &Service{}
	realErr := &problem.Error{Status: http.StatusBadGateway, Title: "Bad Gateway", Detail: "github failure"}
	workCtx, cancel := context.WithCancelCause(context.Background())
	cancel(errSyncTimeout)
	done := make(chan syncWorkResult, 1)
	done <- syncWorkResult{err: realErr}
	_, err := s.awaitSyncResult(context.Background(), workCtx, done, cancel)
	if err != realErr {
		t.Fatalf("awaitSyncResult() error = %v; want real error %v", err, realErr)
	}

	t.Run("cause cancellation maps to timeout", func(t *testing.T) {
		workCtx, cancel := context.WithCancelCause(context.Background())
		cancel(errSyncTimeout)
		_, err := s.finishSyncWork(workCtx, syncWorkResult{err: fmt.Errorf("tick waiting: %w", context.Canceled)})
		if err == nil {
			t.Fatal("finishSyncWork() error = nil; want timeout")
		}
		code, status, _ := problemCode(t, err)
		if code != problem.ProblemTypePrefix+"timeout" || status != http.StatusGatewayTimeout {
			t.Fatalf("finishSyncWork() problem = %s/%d; want timeout/504", code, status)
		}
	})

	t.Run("deadline error maps to timeout", func(t *testing.T) {
		_, err := s.finishSyncWork(context.Background(), syncWorkResult{err: errSyncDeadline})
		if err == nil {
			t.Fatal("finishSyncWork() error = nil; want timeout")
		}
		code, status, _ := problemCode(t, err)
		if code != problem.ProblemTypePrefix+"timeout" || status != http.StatusGatewayTimeout {
			t.Fatalf("finishSyncWork() problem = %s/%d; want timeout/504", code, status)
		}
	})
}

type syncDeadlineOrderClock struct {
	mu    sync.Mutex
	now   time.Time
	calls []string
}

func (c *syncDeadlineOrderClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.calls = append(c.calls, "now")
	return c.now
}

func (c *syncDeadlineOrderClock) After(time.Duration) <-chan time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.calls = append(c.calls, "after")
	return make(chan time.Time, 1)
}

func (c *syncDeadlineOrderClock) snapshot() []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]string(nil), c.calls...)
}

// TestSyncSamplesDeadlineBeforeTimer checks the deadline is computed before the timeout timer is created.
func TestSyncSamplesDeadlineBeforeTimer(t *testing.T) {
	env := newActorTestEnv(t, func(_ *Config, gh *fakeGitHub) {
		gh.setBranch("main", "head-0")
	})
	env.defaultActor(t)
	order := &syncDeadlineOrderClock{now: env.now}
	env.svc.clock = order
	entered := make(chan struct{})
	release := make(chan struct{})
	var (
		enterOnce   sync.Once
		releaseOnce sync.Once
	)
	unblock := func() { releaseOnce.Do(func() { close(release) }) }
	defer unblock()
	env.gh.setBranchHook(func(ctx context.Context, branch string) (string, error, bool) {
		if branch != "main" {
			return "", nil, false
		}
		enterOnce.Do(func() { close(entered) })
		select {
		case <-release:
			return "head-0", nil, true
		case <-ctx.Done():
			return "", ctx.Err(), true
		}
	})
	results := make(chan syncTestCallResult, 1)
	go func() {
		resp, err := env.svc.Sync(context.Background(), SyncRequest{Target: "main"})
		results <- syncTestCallResult{resp: resp, err: err}
	}()
	syncTestWaitSignal(t, entered, "tick BranchHead")
	calls := order.snapshot()
	if len(calls) < 2 || calls[0] != "now" || calls[1] != "after" {
		t.Fatalf("clock calls before tick read = %v; want deadline Now before timer After", calls)
	}
	unblock()
	if result := syncTestWaitResult(t, results); result.err != nil {
		t.Fatalf("Sync: %v", result.err)
	}
}

// TestSyncIdempotentCallsAppendNoExtraEvents checks that repeating Sync leaves the cursor and event list unchanged.
func TestSyncIdempotentCallsAppendNoExtraEvents(t *testing.T) {
	t.Run("stable target", func(t *testing.T) {
		env := newActorTestEnv(t, func(_ *Config, gh *fakeGitHub) {
			gh.setBranch("main", "head-0")
		})
		env.defaultActor(t)
		for i := 0; i < 2; i++ {
			resp, err := env.svc.Sync(context.Background(), SyncRequest{Target: "main"})
			if err != nil {
				t.Fatalf("Sync %d: %v", i+1, err)
			}
			if resp.Cursor != 0 || !resp.ObservedAt.Equal(env.now) {
				t.Errorf("Sync %d response = %+v, want cursor 0 observed_at %v", i+1, resp, env.now)
			}
		}
		if events := tickEvents(t, env, "main"); len(events) != 0 {
			t.Errorf("stable sync appended events: %+v", events)
		}
		row := syncTestLoadTarget(t, env, "main")
		if row.LastCursor != 0 || row.TargetHead != "head-0" || row.InvalidAt != nil {
			t.Errorf("target row after repeated sync = %+v", row)
		}
	})

	t.Run("reconciled target", func(t *testing.T) {
		env := newActorTestEnv(t, func(_ *Config, gh *fakeGitHub) {
			gh.setBranch("main", "head-0")
		})
		env.defaultActor(t)
		env.gh.setBranch("main", "head-1")
		first, err := env.svc.Sync(context.Background(), SyncRequest{Target: "main"})
		if err != nil {
			t.Fatalf("first Sync: %v", err)
		}
		if first.Cursor != 1 {
			t.Fatalf("first cursor = %d, want 1", first.Cursor)
		}
		second, err := env.svc.Sync(context.Background(), SyncRequest{Target: "main"})
		if err != nil {
			t.Fatalf("second Sync: %v", err)
		}
		if second.Cursor != first.Cursor || !second.ObservedAt.Equal(first.ObservedAt) {
			t.Errorf("second response = %+v, want same cursor and observed_at as %+v", second, first)
		}
		events := tickEvents(t, env, "main")
		if len(events) != 1 || events[0].Type != "target_changed_externally" {
			t.Errorf("events after repeated sync = %+v, want one target_changed_externally", events)
		}
		row := syncTestLoadTarget(t, env, "main")
		if row.LastCursor != 1 || row.TargetHead != "head-1" {
			t.Errorf("target row after repeated sync = %+v", row)
		}
	})
}

// TestSyncMapsGitHubErrorsToProblems checks that GitHub failures during the tick map to the documented problem statuses without changing state.
func TestSyncMapsGitHubErrorsToProblems(t *testing.T) {
	cases := []struct {
		name       string
		tickErr    error
		wantStatus int
		wantCode   string
		wantDetail string
	}{
		{
			name:       "github error",
			tickErr:    &github.Error{Kind: github.GitHub, Status: http.StatusBadGateway, Message: "service unavailable"},
			wantStatus: http.StatusBadGateway,
			wantCode:   errorCodeGitHubError,
			wantDetail: "service unavailable",
		},
		{
			name:       "raw network error",
			tickErr:    errors.New("dial tcp: connect: connection refused"),
			wantStatus: http.StatusBadGateway,
			wantCode:   errorCodeGitHubError,
			wantDetail: "upstream request failed",
		},
		{
			name:       "github context deadline",
			tickErr:    context.DeadlineExceeded,
			wantStatus: http.StatusBadGateway,
			wantCode:   errorCodeGitHubError,
			wantDetail: "GitHub request timed out",
		},
		{
			name:       "auth error",
			tickErr:    &github.Error{Kind: github.Auth, Message: "bad credentials"},
			wantStatus: http.StatusBadGateway,
			wantCode:   errorCodeAuthError,
			wantDetail: "bad credentials",
		},
		{
			name:       "rate limited",
			tickErr:    &github.Error{Kind: github.RateLimited, Message: "API rate limit exceeded", RetryAfter: 2500 * time.Millisecond},
			wantStatus: http.StatusServiceUnavailable,
			wantCode:   errorCodeRateLimited,
			wantDetail: "API rate limit exceeded",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			env := newActorTestEnv(t, func(_ *Config, gh *fakeGitHub) {
				gh.setBranch("main", "head-0")
			})
			env.defaultActor(t)
			before := syncTestLoadTarget(t, env, "main")
			env.gh.setBranchError("main", tc.tickErr)

			_, err := env.svc.Sync(context.Background(), SyncRequest{Target: "main"})
			if err == nil {
				t.Fatal("Sync with GitHub failure succeeded")
			}
			var perr *problem.Error
			if !errors.As(err, &perr) || perr == nil {
				t.Fatalf("Sync error %v is not *problem.Error", err)
			}
			if perr.Status != tc.wantStatus || perr.Type != problem.ProblemTypePrefix+tc.wantCode || perr.Detail != tc.wantDetail {
				t.Errorf("problem = %d %s %q, want %d %s %q", perr.Status, perr.Type, perr.Detail, tc.wantStatus, problem.ProblemTypePrefix+tc.wantCode, tc.wantDetail)
			}
			if tc.wantCode == errorCodeRateLimited && perr.Headers["Retry-After"] != "3" {
				t.Errorf("Retry-After = %q, want 3", perr.Headers["Retry-After"])
			}
			row := syncTestLoadTarget(t, env, "main")
			if row.TargetHead != before.TargetHead || row.InvalidAt != nil || row.LastCursor != before.LastCursor ||
				row.ObservedAt == nil || !row.ObservedAt.Equal(before.ObservedAt.UTC()) {
				t.Errorf("GitHub failure changed state: before=%+v after=%+v", before, row)
			}
			if events := tickEvents(t, env, "main"); len(events) != 0 {
				t.Errorf("GitHub failure appended events: %+v", events)
			}
		})
	}
}

// TestSyncMapsBranchProtectedError checks that a branch protection rejection from the tick maps to branch-protected 409.
func TestSyncMapsBranchProtectedError(t *testing.T) {
	cases := []struct {
		name string
		err  error
	}{
		{
			name: "problem error",
			err:  problemFromGitHub(&github.Error{Kind: github.BranchProtected, Message: "required status checks"}, "", ""),
		},
		{
			name: "wrapped github error",
			err:  errors.Join(nil, &github.Error{Kind: github.BranchProtected, Message: "required status checks"}),
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			env := newActorTestEnv(t, func(_ *Config, gh *fakeGitHub) {
				gh.setBranch("main", "head-0")
			})
			env.defaultActor(t)
			before := syncTestLoadTarget(t, env, "main")
			ext := &syncTestTickExtension{fn: func(context.Context, *targetActor, *tickState) error {
				return tc.err
			}}
			env.svc.tickExtension = ext

			_, err := env.svc.Sync(context.Background(), SyncRequest{Target: "main"})
			if err == nil {
				t.Fatal("Sync with branch protection failure succeeded")
			}
			var perr *problem.Error
			if !errors.As(err, &perr) || perr == nil {
				t.Fatalf("Sync error %v is not *problem.Error", err)
			}
			if perr.Status != http.StatusConflict || perr.Type != problem.ProblemTypePrefix+errorCodeBranchProtected || perr.Detail != "required status checks" {
				t.Errorf("problem = %d %s %q, want 409 branch-protected %q", perr.Status, perr.Type, perr.Detail, "required status checks")
			}
			if ext.callCount() != 1 {
				t.Errorf("tick extension calls = %d, want 1", ext.callCount())
			}
			row := syncTestLoadTarget(t, env, "main")
			if row.TargetHead != before.TargetHead || row.InvalidAt != nil || row.LastCursor != before.LastCursor ||
				row.ObservedAt == nil || !row.ObservedAt.Equal(before.ObservedAt.UTC()) {
				t.Errorf("branch protection failure changed state: before=%+v after=%+v", before, row)
			}
			if events := tickEvents(t, env, "main"); len(events) != 0 {
				t.Errorf("branch protection failure appended events: %+v", events)
			}
		})
	}
}

// TestSyncRecoversInvalidTarget checks that Sync marks a missing target invalid, returns not-found, and clears invalid_at when the branch reappears.
func TestSyncRecoversInvalidTarget(t *testing.T) {
	env := newActorTestEnv(t, func(_ *Config, gh *fakeGitHub) {
		gh.setBranch("main", "head-0")
	})
	env.defaultActor(t)
	env.gh.removeBranch("main")

	_, err := env.svc.Sync(context.Background(), SyncRequest{Target: "main"})
	if err == nil {
		t.Fatal("Sync with missing branch succeeded")
	}
	code, status, _ := problemCode(t, err)
	if code != problem.ProblemTypePrefix+errorCodeNotFound || status != http.StatusNotFound {
		t.Errorf("missing branch problem = %s/%d, want not-found/404", code, status)
	}
	row := syncTestLoadTarget(t, env, "main")
	if row.InvalidAt == nil || !row.InvalidAt.Equal(env.now) || row.LastCursor != 1 {
		t.Errorf("target after missing branch = %+v, want invalid_at %v cursor 1", row, env.now)
	}
	if _, ok := env.svc.actorByTarget("main"); ok {
		t.Error("actor remains registered after target_missing")
	}
	events := tickEvents(t, env, "main")
	if len(events) != 1 || events[0].Type != "target_missing" {
		t.Errorf("events after missing branch = %+v, want one target_missing", events)
	}

	_, err = env.svc.Sync(context.Background(), SyncRequest{Target: "main"})
	if err == nil {
		t.Fatal("repeated Sync with missing branch succeeded")
	}
	code, status, _ = problemCode(t, err)
	if code != problem.ProblemTypePrefix+errorCodeNotFound || status != http.StatusNotFound {
		t.Errorf("repeated missing branch problem = %s/%d, want not-found/404", code, status)
	}
	row = syncTestLoadTarget(t, env, "main")
	if row.InvalidAt == nil || !row.InvalidAt.Equal(env.now) || row.LastCursor != 1 {
		t.Errorf("repeated missing branch changed target: %+v", row)
	}
	if events := tickEvents(t, env, "main"); len(events) != 1 {
		t.Errorf("repeated missing branch events = %+v, want one", events)
	}

	env.clk.Advance(10 * time.Second)
	env.gh.setBranch("main", "head-2")
	ext := &syncTestTickExtension{}
	env.svc.tickExtension = ext
	wantObserved := env.now.Add(10 * time.Second)
	resp, err := env.svc.Sync(context.Background(), SyncRequest{Target: "main"})
	if err != nil {
		t.Fatalf("Sync after branch recovery: %v", err)
	}
	if resp.Cursor != 1 || !resp.ObservedAt.Equal(wantObserved) {
		t.Errorf("recovered Sync response = %+v, want cursor 1 observed_at %v", resp, wantObserved)
	}
	row = syncTestLoadTarget(t, env, "main")
	if row.InvalidAt != nil || row.TargetHead != "head-2" || row.NextBase != "head-2" || row.LastLandedHead != "head-2" ||
		row.LastCursor != 1 || row.ObservedAt == nil || !row.ObservedAt.Equal(wantObserved) {
		t.Errorf("recovered target row = %+v", row)
	}
	if _, ok := env.svc.actorByTarget("main"); !ok {
		t.Error("actor not restored after branch recovery")
	}
	if ext.callCount() != 1 {
		t.Errorf("tick extension calls after recovery = %d, want 1", ext.callCount())
	}
	if events := tickEvents(t, env, "main"); len(events) != 1 || events[0].Type != "target_missing" {
		t.Errorf("events after branch recovery = %+v, want the earlier target_missing only", events)
	}

	resp, err = env.svc.Sync(context.Background(), SyncRequest{Target: "main"})
	if err != nil {
		t.Fatalf("repeated Sync after recovery: %v", err)
	}
	if resp.Cursor != 1 || !resp.ObservedAt.Equal(wantObserved) {
		t.Errorf("repeated recovered response = %+v, want cursor 1 observed_at %v", resp, wantObserved)
	}
	if events := tickEvents(t, env, "main"); len(events) != 1 {
		t.Errorf("repeated recovered events = %+v, want one", events)
	}
	if ext.callCount() != 2 {
		t.Errorf("tick extension calls after repeated recovery = %d, want 2", ext.callCount())
	}
}

// TestSyncDefaultTargetInitializesAndMissingMarksInvalid checks that Sync lets the normal tick initialize a default target and mark it invalid when its branch disappears.
func TestSyncDefaultTargetInitializesAndMissingMarksInvalid(t *testing.T) {
	env := newActorTestEnv(t, func(_ *Config, gh *fakeGitHub) {
		gh.setBranch("main", "head-0")
	})
	env.start(t)
	ext := &syncTestTickExtension{}
	env.svc.tickExtension = ext

	resp, err := env.svc.Sync(context.Background(), SyncRequest{Target: "main"})
	if err != nil {
		t.Fatalf("initial Sync: %v", err)
	}
	if resp.Cursor != 0 || !resp.ObservedAt.Equal(env.now) {
		t.Errorf("initial Sync response = %+v, want cursor 0 observed_at %v", resp, env.now)
	}
	row := syncTestLoadTarget(t, env, "main")
	if row.InvalidAt != nil || row.TargetHead != "head-0" || row.LastLandedHead != "head-0" || row.NextBase != "head-0" ||
		row.ObservedAt == nil || !row.ObservedAt.Equal(env.now) {
		t.Errorf("initialized target row = %+v", row)
	}
	if ext.callCount() != 1 {
		t.Errorf("tick extension calls after initialization = %d, want 1", ext.callCount())
	}

	env.gh.removeBranch("main")
	_, err = env.svc.Sync(context.Background(), SyncRequest{Target: "main"})
	if err == nil {
		t.Fatal("Sync with missing default target branch succeeded")
	}
	code, status, _ := problemCode(t, err)
	if code != problem.ProblemTypePrefix+errorCodeNotFound || status != http.StatusNotFound {
		t.Errorf("missing default target problem = %s/%d, want not-found/404", code, status)
	}
	row = syncTestLoadTarget(t, env, "main")
	if row.InvalidAt == nil || !row.InvalidAt.Equal(env.now) || row.LastCursor != 1 {
		t.Errorf("default target after missing branch = %+v, want invalid_at %v cursor 1", row, env.now)
	}
	events := tickEvents(t, env, "main")
	if len(events) != 1 || events[0].Type != "target_missing" {
		t.Errorf("events after missing default target = %+v, want one target_missing", events)
	}
}

// TestSyncValidationAndUnregisteredTarget checks target validation, the not-found response for unregistered targets, and that Sync never auto-registers or calls GitHub.
func TestSyncValidationAndUnregisteredTarget(t *testing.T) {
	env := newActorTestEnv(t, func(cfg *Config, gh *fakeGitHub) {
		cfg.AllowedTargets = []string{"main", "integ/*"}
		gh.setBranch("main", "head-0")
		gh.setBranch("integ/valid", "head-valid")
	})
	ctx := context.Background()

	_, err := env.svc.Sync(ctx, SyncRequest{Target: ""})
	if err == nil {
		t.Fatal("Sync with empty target succeeded")
	}
	code, status, ext := problemCode(t, err)
	if code != problem.ProblemTypePrefix+errorCodeInvalidRequest || status != http.StatusBadRequest {
		t.Errorf("empty target problem = %s/%d, want invalid-request/400", code, status)
	}
	if ext["target"] != "" {
		t.Errorf("empty target extension = %v, want empty", ext["target"])
	}
	if allowed, ok := ext["allowed_targets"].([]string); !ok || len(allowed) != 2 || allowed[0] != "main" || allowed[1] != "integ/*" {
		t.Errorf("allowed_targets extension = %#v", ext["allowed_targets"])
	}

	_, err = env.svc.Sync(ctx, SyncRequest{Target: "other/branch"})
	if err == nil {
		t.Fatal("Sync with disallowed target succeeded")
	}
	code, status, ext = problemCode(t, err)
	if code != problem.ProblemTypePrefix+errorCodeInvalidRequest || status != http.StatusBadRequest {
		t.Errorf("disallowed target problem = %s/%d, want invalid-request/400", code, status)
	}
	if ext["target"] != "other/branch" {
		t.Errorf("disallowed target extension = %v, want other/branch", ext["target"])
	}

	_, err = env.svc.Sync(ctx, SyncRequest{Target: "integ/valid"})
	if err == nil {
		t.Fatal("Sync with unregistered allowed target succeeded")
	}
	code, status, _ = problemCode(t, err)
	if code != problem.ProblemTypePrefix+errorCodeNotFound || status != http.StatusNotFound {
		t.Errorf("unregistered target problem = %s/%d, want not-found/404", code, status)
	}
	if calls := env.gh.totalBranchHeadCalls(); calls != 0 {
		t.Errorf("Sync made %d GitHub calls for invalid or unregistered targets, want 0", calls)
	}
	count, err := env.svc.countTargets()
	if err != nil {
		t.Fatalf("counting targets: %v", err)
	}
	if count != 0 {
		t.Errorf("registered target count = %d, want 0", count)
	}
	if _, found, err := env.svc.store.targetByKey(env.db, env.repo, "integ/valid"); err != nil || found {
		t.Errorf("unregistered target lookup found=%v err=%v, want not found", found, err)
	}

	_, err = env.svc.Sync(ctx, SyncRequest{Target: "integ/none"})
	if err == nil {
		t.Fatal("Sync with unregistered missing target succeeded")
	}
	code, status, _ = problemCode(t, err)
	if code != problem.ProblemTypePrefix+errorCodeNotFound || status != http.StatusNotFound {
		t.Errorf("unregistered missing target problem = %s/%d, want not-found/404", code, status)
	}
	if calls := env.gh.totalBranchHeadCalls(); calls != 0 {
		t.Errorf("Sync made %d GitHub calls for unregistered missing target, want 0", calls)
	}
}
