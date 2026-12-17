package train

import (
	"context"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/wangzw/merge-train/internal/github"
	"github.com/wangzw/merge-train/internal/problem"
)

const submitTimedOutDetail = "the submission did not finish within 60 seconds; the segment was not accepted. Repeat the same request."

func requireSubmitTimeoutProblem(t *testing.T, err error) *problem.Error {
	t.Helper()
	perr := submitCheckProblem(t, err, http.StatusBadGateway, "github-error")
	requireSubmitTimeoutFields(t, perr)
	return perr
}

func requireSubmitTimeoutFields(t *testing.T, perr *problem.Error) {
	t.Helper()
	if perr.Title != "submission timed out" {
		t.Errorf("problem title = %q, want %q", perr.Title, "submission timed out")
	}
	if perr.Detail != submitTimedOutDetail {
		t.Errorf("problem detail = %q, want %q", perr.Detail, submitTimedOutDetail)
	}
	if len(perr.Ext) != 0 {
		t.Errorf("problem extensions = %v, want none", perr.Ext)
	}
}

func awaitSubmitOrRelease(t *testing.T, what string, results <-chan submitAsyncOutcome, wait time.Duration, release func()) submitAsyncOutcome {
	t.Helper()
	select {
	case outcome := <-results:
		return outcome
	case <-time.After(wait):
		if release != nil {
			release()
		}
		select {
		case <-results:
		case <-time.After(5 * time.Second):
		}
		t.Fatalf("%s did not finish within %s", what, wait)
		return submitAsyncOutcome{}
	}
}

func waitForTestSignal(t *testing.T, ch <-chan struct{}, what string, timeout time.Duration) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(timeout):
		t.Fatalf("timed out waiting for %s", what)
	}
}

func blockBranchHeadUntilContext(t *testing.T, gh *fakeGitHub, branch, head string) (entered <-chan struct{}, release func()) {
	t.Helper()
	enteredCh := make(chan struct{})
	releaseCh := make(chan struct{})
	var enterOnce, releaseOnce sync.Once
	unblock := func() { releaseOnce.Do(func() { close(releaseCh) }) }
	t.Cleanup(unblock)
	gh.setBranchHook(func(ctx context.Context, name string) (string, error, bool) {
		if name != branch {
			return "", nil, false
		}
		enterOnce.Do(func() { close(enteredCh) })
		select {
		case <-ctx.Done():
			return "", ctx.Err(), true
		case <-releaseCh:
			return head, nil, true
		}
	})
	return enteredCh, unblock
}

// TestSubmitRateLimitDeadlineReturns503 checks a submission waiting for a GitHub
// rate-limit window returns 503 with Retry-After when its time limit expires.
func TestSubmitRateLimitDeadlineReturns503(t *testing.T) {
	targetHead := strings.Repeat("1", 40)
	head := strings.Repeat("2", 40)
	clk := newTestClock(supportTestTime)
	db := newStoreTestDB(t)
	var requests atomic.Int32
	resetAt := supportTestTime.Add(time.Hour)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("X-RateLimit-Remaining", "0")
		w.Header().Set("X-RateLimit-Reset", strconv.FormatInt(resetAt.Unix(), 10))
		_, _ = w.Write([]byte(`{"object":{"sha":"` + targetHead + `"}}`))
	}))
	t.Cleanup(server.Close)

	cfg := supportTestConfig()
	cfg.GitHub.BaseURL = server.URL
	capture := &captureLogHandler{}
	svc, err := New(Options{
		Config:      cfg,
		RepoRoot:    t.TempDir(),
		DB:          db,
		Logger:      slog.New(capture),
		Clock:       clk,
		GitHubToken: "test-token",
	})
	if err != nil {
		t.Fatalf("creating service with real GitHub client: %v", err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		if err := svc.Stop(ctx); err != nil {
			t.Errorf("stopping service: %v", err)
		}
	})
	if err := svc.store.createTarget(db, targetRow{
		Repo: svc.repoKey(), Target: "main", TargetHead: targetHead,
		NextBase: targetHead, LastLandedHead: targetHead, Updated: supportTestTime,
	}); err != nil {
		t.Fatalf("creating target row: %v", err)
	}
	svc.submitTimeout = time.Second

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	results := make(chan submitAsyncOutcome, 1)
	go func() {
		resp, err := svc.Submit(ctx, SubmitRequest{
			Target: "main", Branch: "train/main/seg", Head: head, Base: targetHead, RequestedBy: "dev",
		})
		results <- submitAsyncOutcome{resp: resp, err: err}
	}()
	outcome := awaitSubmitOrRelease(t, "rate-limited submit", results, 3*time.Second, cancel)
	perr := submitCheckProblem(t, outcome.err, http.StatusServiceUnavailable, "rate-limited")
	retryAfterText := perr.Headers["Retry-After"]
	if retryAfterText == "" {
		t.Fatalf("Retry-After header is missing: %+v", perr)
	}
	retryAfter, parseErr := strconv.ParseInt(retryAfterText, 10, 64)
	if parseErr != nil || retryAfter <= 0 || retryAfter > 3600 {
		t.Errorf("Retry-After = %q, want an integer in 1..3600", retryAfterText)
	}
	if got := submitTestCount(t, db, "segments"); got != 0 {
		t.Errorf("segments = %d, want 0", got)
	}
	if got := requests.Load(); got != 1 {
		t.Errorf("HTTP requests = %d, want 1", got)
	}
	if records := capture.snapshot(); len(records) != 0 {
		t.Errorf("503 timeout logged %d records, want none: %#v", len(records), records)
	}
}

// TestSubmitBranchHeadDeadlineReturnsTimedOut checks a submission whose BranchHead
// read blocks past the time limit returns the unified 502 timeout problem once.
func TestSubmitBranchHeadDeadlineReturnsTimedOut(t *testing.T) {
	fixture := newSubmitGitFixture(t)
	branch := "train/main/seg"
	head := fixture.CommitBranch(fixture.base, branch, "seg")
	project := fixture.CloneProject()
	gh := newFakeGitHub()
	gh.setBranch("main", fixture.base)
	gh.setBranch(branch, head)
	svc, db, _ := newSubmitTestEnv(t, supportTestConfig(), gh, project)
	submitRegisterTarget(t, svc, gh, "main", fixture.base)
	svc.submitTimeout = 200 * time.Millisecond
	capture := &captureLogHandler{}
	svc.logger = slog.New(capture)
	entered, release := blockBranchHeadUntilContext(t, gh, branch, head)

	results := make(chan submitAsyncOutcome, 1)
	go func() {
		resp, err := svc.Submit(context.Background(), SubmitRequest{
			Target: "main", Branch: branch, Head: head, Base: fixture.base, RequestedBy: "dev",
		})
		results <- submitAsyncOutcome{resp: resp, err: err}
	}()
	waitForTestSignal(t, entered, "blocked branch head read", 2*time.Second)
	outcome := awaitSubmitOrRelease(t, "blocked branch head submit", results, 2*time.Second, release)
	requireSubmitTimeoutProblem(t, outcome.err)
	if got := submitTestCount(t, db, "segments"); got != 0 {
		t.Errorf("segments = %d, want 0", got)
	}
	if got := submitTestCount(t, db, "events"); got != 0 {
		t.Errorf("events = %d, want 0", got)
	}
	records := capture.snapshot()
	if len(records) != 1 {
		t.Fatalf("timeout 502 logged %d records, want 1: %#v", len(records), records)
	}
	if records[0].level != slog.LevelError {
		t.Errorf("timeout 502 log level = %s, want ERROR (record %#v)", records[0].level, records[0])
	}
	if records[0].attrs["error"] == "" {
		t.Errorf("timeout 502 log has empty error attribute: %#v", records[0])
	}
}

// TestSubmitRegistrationLockDeadlineReturnsTimedOut checks waiting for a
// registration lock held by another request maps a time-limit expiry to 502.
func TestSubmitRegistrationLockDeadlineReturnsTimedOut(t *testing.T) {
	fixture := newSubmitGitFixture(t)
	branch := "train/main/seg"
	head := fixture.CommitBranch(fixture.base, branch, "seg")
	project := fixture.CloneProject()
	gh := newFakeGitHub()
	gh.setBranch("main", fixture.base)
	gh.setBranch(branch, head)
	svc, db, _ := newSubmitTestEnv(t, supportTestConfig(), gh, project)
	svc.submitTimeout = 200 * time.Millisecond
	capture := &captureLogHandler{}
	svc.logger = slog.New(capture)

	entered := make(chan struct{})
	release := make(chan struct{})
	var enterOnce, releaseOnce sync.Once
	unblock := func() { releaseOnce.Do(func() { close(release) }) }
	t.Cleanup(unblock)
	gh.setBranchHook(func(ctx context.Context, name string) (string, error, bool) {
		if name != "main" {
			return "", nil, false
		}
		enterOnce.Do(func() { close(entered) })
		<-release
		return fixture.base, nil, true
	})
	holderDone := make(chan *problem.Error, 1)
	go func() {
		_, perr := svc.actorFor(context.Background(), "main", targetAutoRegister)
		holderDone <- perr
	}()
	waitForTestSignal(t, entered, "registration lock holder to reach GitHub", 2*time.Second)
	releaseAll := func() {
		unblock()
		select {
		case <-holderDone:
		case <-time.After(5 * time.Second):
		}
	}

	results := make(chan submitAsyncOutcome, 1)
	go func() {
		resp, err := svc.Submit(context.Background(), SubmitRequest{
			Target: "main", Branch: branch, Head: head, Base: fixture.base, RequestedBy: "dev",
		})
		results <- submitAsyncOutcome{resp: resp, err: err}
	}()
	outcome := awaitSubmitOrRelease(t, "submit waiting for registration lock", results, 2*time.Second, releaseAll)
	requireSubmitTimeoutProblem(t, outcome.err)
	if got := submitTestCount(t, db, "segments"); got != 0 {
		t.Errorf("segments = %d, want 0", got)
	}
	records := capture.snapshot()
	if len(records) != 1 || records[0].level != slog.LevelError {
		t.Errorf("timeout 502 log records = %#v, want one ERROR", records)
	}
}

// TestSubmitWaitingRegistrationLockHeldByRateLimitWaiterReturnsTimedOut checks a
// submit waiting for a registration lock whose holder waits for a rate-limit
// window returns 502, not 503.
func TestSubmitWaitingRegistrationLockHeldByRateLimitWaiterReturnsTimedOut(t *testing.T) {
	targetHead := strings.Repeat("1", 40)
	clk := newTestClock(supportTestTime)
	db := newStoreTestDB(t)
	resetAt := supportTestTime.Add(time.Hour)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("X-RateLimit-Remaining", "0")
		w.Header().Set("X-RateLimit-Reset", strconv.FormatInt(resetAt.Unix(), 10))
		_, _ = w.Write([]byte(`{"object":{"sha":"` + targetHead + `"}}`))
	}))
	t.Cleanup(server.Close)

	cfg := supportTestConfig()
	cfg.GitHub.BaseURL = server.URL
	capture := &captureLogHandler{}
	svc, err := New(Options{
		Config:      cfg,
		RepoRoot:    t.TempDir(),
		DB:          db,
		Logger:      slog.New(capture),
		Clock:       clk,
		GitHubToken: "test-token",
	})
	if err != nil {
		t.Fatalf("creating service with real GitHub client: %v", err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		if err := svc.Stop(ctx); err != nil {
			t.Errorf("stopping service: %v", err)
		}
	})
	if _, err := svc.githubFor("integ/side").BranchHead(context.Background(), "integ/side"); err != nil {
		t.Fatalf("priming rate limit window: %v", err)
	}
	svc.submitTimeout = 200 * time.Millisecond

	holderCtx, holderCancel := context.WithCancel(context.Background())
	holderDone := make(chan struct{})
	go func() {
		_, _ = svc.actorFor(holderCtx, "integ/side", targetAutoRegister)
		close(holderDone)
	}()
	holdDeadline := time.Now().Add(2 * time.Second)
	for {
		svc.regMu.Lock()
		lock := svc.regLocks["integ/side"]
		held := lock != nil && len(lock.lock) == 1
		svc.regMu.Unlock()
		if held {
			break
		}
		if time.Now().After(holdDeadline) {
			holderCancel()
			t.Fatal("registration lock holder did not acquire the registration lock")
		}
		time.Sleep(time.Millisecond)
	}
	results := make(chan submitAsyncOutcome, 1)
	go func() {
		resp, err := svc.Submit(context.Background(), SubmitRequest{
			Target: "integ/side", Branch: "train/integ/side/seg", Head: strings.Repeat("2", 40),
			Base: targetHead, RequestedBy: "dev",
		})
		results <- submitAsyncOutcome{resp: resp, err: err}
	}()
	outcome := awaitSubmitOrRelease(t, "submit waiting behind rate-limited registration", results, 2*time.Second, nil)
	requireSubmitTimeoutProblem(t, outcome.err)
	if got := submitTestCount(t, db, "segments"); got != 0 {
		t.Errorf("segments = %d, want 0", got)
	}
	records := capture.snapshot()
	if len(records) != 1 || records[0].level != slog.LevelError {
		t.Errorf("timeout 502 log records = %#v, want one ERROR", records)
	}
	holderCancel()
	select {
	case <-holderDone:
	case <-time.After(2 * time.Second):
		t.Fatal("registration lock holder did not return after cancel")
	}
}

// TestSubmitTimeLimitProblemClassification checks the timeout problem is used
// only for a time-limit cause with context or GitHub-kind errors.
func TestSubmitTimeLimitProblemClassification(t *testing.T) {
	expiredCtx := func() context.Context {
		ctx, cancel := context.WithTimeoutCause(context.Background(), time.Nanosecond, errSubmitTimeLimit)
		t.Cleanup(cancel)
		<-ctx.Done()
		return ctx
	}
	canceledCtx, cancel := context.WithCancel(context.Background())
	cancel()
	t.Cleanup(cancel)
	liveCtx, liveCancel := context.WithCancel(context.Background())
	t.Cleanup(liveCancel)

	t.Run("timeout cause with context error", func(t *testing.T) {
		capture := &captureLogHandler{}
		svc := &Service{logger: slog.New(capture)}
		perr := submitTimeLimitProblem(expiredCtx(), svc, context.DeadlineExceeded)
		if perr == nil {
			t.Fatal("submitTimeLimitProblem returned nil, want timeout 502")
		}
		requireSubmitTimeoutFields(t, perr)
		if got := capture.snapshot(); len(got) != 1 || got[0].level != slog.LevelError {
			t.Errorf("logs = %#v, want one ERROR", got)
		}
	})
	t.Run("timeout cause with github error", func(t *testing.T) {
		capture := &captureLogHandler{}
		svc := &Service{logger: slog.New(capture)}
		perr := submitTimeLimitProblem(expiredCtx(), svc, &github.Error{Kind: github.GitHub, Status: 0, Message: "GitHub request timed out"})
		if perr == nil {
			t.Fatal("submitTimeLimitProblem returned nil, want timeout 502")
		}
		requireSubmitTimeoutFields(t, perr)
		if got := capture.snapshot(); len(got) != 1 || got[0].level != slog.LevelError {
			t.Errorf("logs = %#v, want one ERROR", got)
		}
	})
	for _, tc := range []struct {
		name string
		err  error
	}{
		{name: "not found", err: &github.Error{Kind: github.NotFound, Status: 404, Message: "missing"}},
		{name: "auth", err: &github.Error{Kind: github.Auth, Status: 401, Message: "bad token"}},
		{name: "rate limited", err: &github.Error{Kind: github.RateLimited, Status: 429, Message: "slow", RetryAfter: time.Minute}},
		{name: "conflict problem", err: newConflictProblem("base is stale", "base must equal next_base", nil)},
	} {
		t.Run("definite "+tc.name, func(t *testing.T) {
			capture := &captureLogHandler{}
			svc := &Service{logger: slog.New(capture)}
			if perr := submitTimeLimitProblem(expiredCtx(), svc, tc.err); perr != nil {
				t.Fatalf("submitTimeLimitProblem(%v) = %#v, want nil", tc.err, perr)
			}
			if got := capture.snapshot(); len(got) != 0 {
				t.Errorf("logs = %#v, want none", got)
			}
		})
	}
	t.Run("caller cancellation cause", func(t *testing.T) {
		if perr := submitTimeLimitProblem(canceledCtx, nil, context.Canceled); perr != nil {
			t.Errorf("submitTimeLimitProblem(canceled) = %#v, want nil", perr)
		}
	})
	t.Run("live context", func(t *testing.T) {
		if perr := submitTimeLimitProblem(liveCtx, nil, context.DeadlineExceeded); perr != nil {
			t.Errorf("submitTimeLimitProblem(live ctx) = %#v, want nil", perr)
		}
	})
}

// TestSubmitFetchDeadlineReturnsTimedOut checks a time-limit expiry while git
// fetch is blocked returns 502 and accepts no segment after the fetch unblocks.
func TestSubmitFetchDeadlineReturnsTimedOut(t *testing.T) {
	env := newBlockedSubmitFetchEnv(t, "train/main/seg")
	env.svc.submitTimeout = 200 * time.Millisecond
	capture := &captureLogHandler{}
	env.svc.logger = slog.New(capture)
	results := make(chan submitAsyncOutcome, 1)
	go func() {
		resp, err := env.svc.Submit(context.Background(), env.requestValue)
		results <- submitAsyncOutcome{resp: resp, err: err}
	}()
	if !waitForFetchStarts(t, env.stateDir, 1, 2*time.Second) {
		env.unblock()
		t.Fatal("submit did not start a blocked fetch")
	}
	time.Sleep(3 * env.svc.submitTimeout)
	env.unblock()
	outcome := awaitSubmitOrRelease(t, "blocked fetch submit", results, 7*time.Second, env.unblock)
	requireSubmitTimeoutProblem(t, outcome.err)
	if got := submitTestCount(t, env.db, "segments"); got != 0 {
		t.Errorf("segments = %d, want 0", got)
	}
	if got := submitTestCount(t, env.db, "events"); got != 0 {
		t.Errorf("events = %d, want 0", got)
	}
	records := capture.snapshot()
	if len(records) != 1 || records[0].level != slog.LevelError {
		t.Errorf("timeout 502 log records = %#v, want one ERROR", records)
	}
}

// TestSubmitQueuedDeadlineReturnsTimedOutAndRetryAccepted checks a submission
// expiring in the actor queue is withdrawn, leaves no state, and can be retried.
func TestSubmitQueuedDeadlineReturnsTimedOutAndRetryAccepted(t *testing.T) {
	fixture := newSubmitGitFixture(t)
	branch := "train/main/seg"
	head := fixture.CommitBranch(fixture.base, branch, "seg")
	project := fixture.CloneProject()
	gh := newFakeGitHub()
	gh.setBranch("main", fixture.base)
	gh.setBranch(branch, head)
	svc, db, _ := newSubmitTestEnv(t, supportTestConfig(), gh, project)
	actor := submitRegisterTarget(t, svc, gh, "main", fixture.base)
	svc.submitTimeout = 200 * time.Millisecond
	capture := &captureLogHandler{}
	svc.logger = slog.New(capture)
	release := blockActorTask(t, actor)
	req := SubmitRequest{
		Target: "main", Branch: branch, Head: head, Base: fixture.base, RequestedBy: "dev",
	}
	results := make(chan submitAsyncOutcome, 1)
	go func() {
		resp, err := svc.Submit(context.Background(), req)
		results <- submitAsyncOutcome{resp: resp, err: err}
	}()
	waitForActorPending(t, actor, 2)
	outcome := awaitSubmitOrRelease(t, "queued submit", results, 2*time.Second, release)
	requireSubmitTimeoutProblem(t, outcome.err)
	records := capture.snapshot()
	if len(records) != 1 || records[0].level != slog.LevelError {
		t.Errorf("timeout 502 log records = %#v, want one ERROR", records)
	}
	if got := submitTestCount(t, db, "segments"); got != 0 {
		t.Errorf("segments = %d, want 0 while actor is blocked", got)
	}
	if got := submitTestCount(t, db, "events"); got != 0 {
		t.Errorf("events = %d, want 0 while actor is blocked", got)
	}
	release()
	idleCtx, idleCancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer idleCancel()
	if err := svc.WaitIdle(idleCtx); err != nil {
		t.Fatalf("WaitIdle after release: %v", err)
	}
	if got := submitTestCount(t, db, "segments"); got != 0 {
		t.Errorf("segments = %d, want 0 after actor released withdrawn task", got)
	}
	if got := submitTestCount(t, db, "events"); got != 0 {
		t.Errorf("events = %d, want 0 after actor released withdrawn task", got)
	}

	svc.submitTimeout = 5 * time.Second
	retry, err := svc.Submit(context.Background(), req)
	if err != nil {
		t.Fatalf("retrying same submit after timeout: %v", err)
	}
	if retry.State != "accepted" || retry.SegmentID == 0 {
		t.Errorf("retry response = %+v, want accepted segment", retry)
	}
	if got := submitTestCount(t, db, "segments"); got != 1 {
		t.Errorf("segments after retry = %d, want 1", got)
	}
}

// TestSubmitWriteTransactionOutlivesDeadlineReturnsAccepted checks a write
// transaction already started finishes and returns the accepted result.
func TestSubmitWriteTransactionOutlivesDeadlineReturnsAccepted(t *testing.T) {
	fixture := newSubmitGitFixture(t)
	branch := "train/main/seg"
	head := fixture.CommitBranch(fixture.base, branch, "seg")
	project := fixture.CloneProject()
	gh := newFakeGitHub()
	gh.setBranch("main", fixture.base)
	gh.setBranch(branch, head)
	svc, db, _ := newSubmitTestEnv(t, supportTestConfig(), gh, project)
	submitRegisterTarget(t, svc, gh, "main", fixture.base)
	svc.submitTimeout = 200 * time.Millisecond
	started, unblock := armUpdateCallback(t, db, "test:submit_timeout_write_tx", 1, func() {})
	results := make(chan submitAsyncOutcome, 1)
	go func() {
		resp, err := svc.Submit(context.Background(), SubmitRequest{
			Target: "main", Branch: branch, Head: head, Base: fixture.base, RequestedBy: "dev",
		})
		results <- submitAsyncOutcome{resp: resp, err: err}
	}()
	waitForTestSignal(t, started, "submit write transaction", 2*time.Second)
	time.Sleep(3 * svc.submitTimeout)
	unblock()
	outcome := awaitSubmitOrRelease(t, "write transaction submit", results, 5*time.Second, unblock)
	if outcome.err != nil {
		t.Fatalf("submit whose write transaction started before timeout returned %v, want success", outcome.err)
	}
	if outcome.resp.State != "accepted" || outcome.resp.SegmentID == 0 {
		t.Errorf("submit response = %+v, want accepted segment", outcome.resp)
	}
	if got := submitTestCount(t, db, "segments"); got != 1 {
		t.Errorf("segments = %d, want 1", got)
	}
	if got := submitTestCount(t, db, "events"); got != 1 {
		t.Errorf("events = %d, want 1", got)
	}
}

// TestSubmitUrgentGitFailureReturnsGitHubErrorWithoutExtensions checks urgent
// mode includes no conflict extensions when git execution fails.
func TestSubmitUrgentGitFailureReturnsGitHubErrorWithoutExtensions(t *testing.T) {
	targetHead := strings.Repeat("1", 40)
	head := strings.Repeat("2", 40)
	gh := newFakeGitHub()
	svc, db, _ := newSubmitTestEnv(t, supportTestConfig(), gh, t.TempDir())
	submitRegisterTarget(t, svc, gh, "main", targetHead)
	gh.setBranch("train/main/urgent", head)
	_, err := svc.Submit(context.Background(), SubmitRequest{
		Target: "main", Branch: "train/main/urgent", Head: head, Base: targetHead,
		RequestedBy: "dev", Mode: "urgent", Reason: "hotfix",
	})
	perr := submitCheckProblem(t, err, http.StatusBadGateway, "github-error")
	if perr.Title != "linear validation failed" || perr.Detail != "could not validate linear history" {
		t.Errorf("problem title/detail = %q/%q, want linear validation failed/could not validate linear history", perr.Title, perr.Detail)
	}
	if len(perr.Ext) != 0 {
		t.Errorf("urgent git failure extensions = %v, want none", perr.Ext)
	}
	if got := submitTestCount(t, db, "segments"); got != 0 {
		t.Errorf("segments = %d, want 0", got)
	}
	if got := submitTestCount(t, db, "events"); got != 0 {
		t.Errorf("events = %d, want 0", got)
	}
}

// TestSubmitCanceledDuringGitHubReadLogsInfo checks caller cancellation keeps
// its existing problem and writes one INFO log.
func TestSubmitCanceledDuringGitHubReadLogsInfo(t *testing.T) {
	targetHead := strings.Repeat("1", 40)
	head := strings.Repeat("2", 40)
	gh := newFakeGitHub()
	svc, db, _ := newSubmitTestEnv(t, supportTestConfig(), gh, t.TempDir())
	submitRegisterTarget(t, svc, gh, "main", targetHead)
	gh.setBranch("train/main/seg", head)
	capture := &captureLogHandler{}
	svc.logger = slog.New(capture)
	entered := make(chan struct{})
	var enterOnce sync.Once
	gh.setBranchHook(func(ctx context.Context, name string) (string, error, bool) {
		if name != "main" {
			return "", nil, false
		}
		enterOnce.Do(func() { close(entered) })
		<-ctx.Done()
		return "", ctx.Err(), true
	})
	ctx, cancel := context.WithCancel(context.Background())
	results := make(chan submitAsyncOutcome, 1)
	go func() {
		resp, err := svc.Submit(ctx, SubmitRequest{
			Target: "main", Branch: "train/main/seg", Head: head, Base: targetHead, RequestedBy: "dev",
		})
		results <- submitAsyncOutcome{resp: resp, err: err}
	}()
	waitForTestSignal(t, entered, "blocked branch head read", 2*time.Second)
	cancel()
	outcome := awaitSubmitOrRelease(t, "canceled submit", results, 2*time.Second, nil)
	perr := submitCheckProblem(t, outcome.err, http.StatusBadGateway, "github-error")
	if perr.Title != "GitHub request failed" || perr.Detail != "GitHub request was canceled" {
		t.Errorf("problem title/detail = %q/%q, want GitHub request failed/GitHub request was canceled", perr.Title, perr.Detail)
	}
	if got := submitTestCount(t, db, "segments"); got != 0 {
		t.Errorf("segments = %d, want 0", got)
	}
	records := capture.snapshot()
	if len(records) != 1 {
		t.Fatalf("canceled submit logged %d records, want 1: %#v", len(records), records)
	}
	if records[0].level != slog.LevelInfo || records[0].msg != "train request canceled by caller" {
		t.Errorf("canceled submit log = %#v, want INFO train request canceled by caller", records[0])
	}
}

// TestActorForSubmitTimeLimitReturnsBadGateway checks registration time-limit
// failures map to 502 submission timed out rather than 500.
func TestActorForSubmitTimeLimitReturnsBadGateway(t *testing.T) {
	targetHead := strings.Repeat("1", 40)

	t.Run("registration branch head read", func(t *testing.T) {
		gh := newFakeGitHub()
		svc, db, _ := newSubmitTestEnv(t, supportTestConfig(), gh, t.TempDir())
		capture := &captureLogHandler{}
		svc.logger = slog.New(capture)
		gh.setBranchHook(func(ctx context.Context, name string) (string, error, bool) {
			if name != "main" {
				return "", nil, false
			}
			<-ctx.Done()
			return "", ctx.Err(), true
		})
		ctx, cancel := context.WithTimeoutCause(context.Background(), 200*time.Millisecond, errSubmitTimeLimit)
		defer cancel()
		_, perr := svc.actorFor(ctx, "main", targetAutoRegister)
		if perr == nil {
			t.Fatal("actorFor succeeded, want submission timed out")
		}
		requireSubmitTimeoutFields(t, perr)
		if got := submitTestCount(t, db, "targets"); got != 0 {
			t.Errorf("targets = %d, want 0", got)
		}
		records := capture.snapshot()
		if len(records) != 1 || records[0].level != slog.LevelError {
			t.Errorf("log records = %#v, want one ERROR", records)
		}
	})

	t.Run("registration github error kind", func(t *testing.T) {
		gh := newFakeGitHub()
		svc, _, _ := newSubmitTestEnv(t, supportTestConfig(), gh, t.TempDir())
		capture := &captureLogHandler{}
		svc.logger = slog.New(capture)
		gh.setBranchHook(func(ctx context.Context, name string) (string, error, bool) {
			if name != "main" {
				return "", nil, false
			}
			<-ctx.Done()
			return "", &github.Error{Kind: github.GitHub, Status: 0, Message: "GitHub request timed out"}, true
		})
		ctx, cancel := context.WithTimeoutCause(context.Background(), 200*time.Millisecond, errSubmitTimeLimit)
		defer cancel()
		_, perr := svc.actorFor(ctx, "main", targetAutoRegister)
		if perr == nil {
			t.Fatal("actorFor succeeded, want submission timed out")
		}
		requireSubmitTimeoutFields(t, perr)
		records := capture.snapshot()
		if len(records) != 1 || records[0].level != slog.LevelError {
			t.Errorf("log records = %#v, want one ERROR", records)
		}
	})

	t.Run("registration lock wait", func(t *testing.T) {
		gh := newFakeGitHub()
		svc, _, _ := newSubmitTestEnv(t, supportTestConfig(), gh, t.TempDir())
		capture := &captureLogHandler{}
		svc.logger = slog.New(capture)
		unlock, err := svc.lockTargetRegistration(context.Background(), "main")
		if err != nil {
			t.Fatalf("holding registration lock: %v", err)
		}
		defer unlock()
		ctx, cancel := context.WithTimeoutCause(context.Background(), 200*time.Millisecond, errSubmitTimeLimit)
		defer cancel()
		_, perr := svc.actorFor(ctx, "main", targetAutoRegister)
		if perr == nil {
			t.Fatal("actorFor succeeded, want submission timed out")
		}
		requireSubmitTimeoutFields(t, perr)
		records := capture.snapshot()
		if len(records) != 1 || records[0].level != slog.LevelError {
			t.Errorf("log records = %#v, want one ERROR", records)
		}
	})

	t.Run("registration baseline commit queued", func(t *testing.T) {
		gh := newFakeGitHub()
		gh.setBranch("main", targetHead)
		svc, db, _ := newSubmitTestEnv(t, supportTestConfig(), gh, t.TempDir())
		capture := &captureLogHandler{}
		svc.logger = slog.New(capture)
		if err := svc.store.createTarget(db, targetRow{
			Repo: svc.repoKey(), Target: "main", Updated: supportTestTime,
		}); err != nil {
			t.Fatalf("creating target row without baseline: %v", err)
		}
		actor, err := svc.ensureActor("main")
		if err != nil {
			t.Fatalf("ensuring actor: %v", err)
		}
		release := blockActorTask(t, actor)
		ctx, cancel := context.WithTimeoutCause(context.Background(), 200*time.Millisecond, errSubmitTimeLimit)
		defer cancel()
		_, perr := svc.actorFor(ctx, "main", targetAutoRegister)
		if perr == nil {
			release()
			t.Fatal("actorFor succeeded, want submission timed out")
		}
		requireSubmitTimeoutFields(t, perr)
		records := capture.snapshot()
		if len(records) != 1 || records[0].level != slog.LevelError {
			t.Errorf("log records = %#v, want one ERROR", records)
		}
		release()
	})
}

// TestRegistrationTargetMissingSubmitTimeLimitReturnsBadGateway checks the
// target-missing commit path maps a time-limit expiry to 502 rather than 500.
func TestRegistrationTargetMissingSubmitTimeLimitReturnsBadGateway(t *testing.T) {
	targetHead := strings.Repeat("1", 40)
	gh := newFakeGitHub()
	svc, _, _ := newSubmitTestEnv(t, supportTestConfig(), gh, t.TempDir())
	capture := &captureLogHandler{}
	svc.logger = slog.New(capture)
	actor, err := svc.ensureActor("main")
	if err != nil {
		t.Fatalf("ensuring actor: %v", err)
	}
	release := blockActorTask(t, actor)
	ctx, cancel := context.WithTimeoutCause(context.Background(), 200*time.Millisecond, errSubmitTimeLimit)
	defer cancel()
	row := targetRow{
		Repo: svc.repoKey(), Target: "main", TargetHead: targetHead,
		NextBase: targetHead, LastLandedHead: targetHead, Updated: supportTestTime,
	}
	_, perr := svc.registrationTargetMissing(ctx, "main", true, row, supportTestTime)
	if perr == nil {
		release()
		t.Fatal("registrationTargetMissing succeeded, want submission timed out")
	}
	requireSubmitTimeoutFields(t, perr)
	records := capture.snapshot()
	if len(records) != 1 || records[0].level != slog.LevelError {
		t.Errorf("log records = %#v, want one ERROR", records)
	}
	release()
}
