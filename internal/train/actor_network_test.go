package train

import (
	"context"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"gorm.io/gorm"

	"github.com/wangzw/merge-train/internal/github"
	"github.com/wangzw/merge-train/internal/problem"
)

const (
	testHangTimeout = 2 * time.Minute
	tickReadWait    = 2 * time.Second
)

func newActorNetworkWALService(t *testing.T, cfg Config, gh github.Client, clk *testClock, repoRoot string) (*Service, *gorm.DB) {
	t.Helper()
	if clk == nil {
		clk = newTestClock(supportTestTime)
	}
	if repoRoot == "" {
		repoRoot = t.TempDir()
	}
	db := newWALStoreTestDB(t)
	svc, err := New(Options{
		Config:   cfg,
		RepoRoot: repoRoot,
		DB:       db,
		Logger:   slog.New(slog.NewTextHandler(io.Discard, nil)),
		Clock:    clk,
		GitHub:   gh,
	})
	if err != nil {
		t.Fatalf("creating WAL test service: %v", err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = svc.Stop(ctx)
	})
	return svc, db
}

func newActorNetworkWALEnvWithRepo(t *testing.T, configure func(*Config, *fakeGitHub), repoRoot string) *actorTestEnv {
	t.Helper()
	cfg := supportTestConfig()
	gh := newFakeGitHub()
	if configure != nil {
		configure(&cfg, gh)
	}
	clk := newTestClock(supportTestTime)
	svc, db := newActorNetworkWALService(t, cfg, gh, clk, repoRoot)
	return &actorTestEnv{
		svc:  svc,
		db:   db,
		gh:   gh,
		clk:  clk,
		cfg:  cfg,
		repo: svc.repoKey(),
		now:  supportTestTime,
	}
}

func newActorNetworkWALEnv(t *testing.T, configure func(*Config, *fakeGitHub)) *actorTestEnv {
	t.Helper()
	return newActorNetworkWALEnvWithRepo(t, configure, "")
}

func waitTickReadSignal(t *testing.T, ch <-chan struct{}, what string) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(tickReadWait):
		t.Fatalf("timed out waiting for %s", what)
	}
}

func tickBlockBranchHook(branch, head string, entered chan<- struct{}) (func(context.Context, string) (string, error, bool), func()) {
	var enteredOnce sync.Once
	releaseCh := make(chan struct{})
	var releaseOnce sync.Once
	release := func() {
		releaseOnce.Do(func() { close(releaseCh) })
	}
	hook := func(ctx context.Context, called string) (string, error, bool) {
		if called != branch {
			return "", nil, false
		}
		enteredOnce.Do(func() { close(entered) })
		select {
		case <-releaseCh:
			return head, nil, true
		case <-ctx.Done():
			return "", ctx.Err(), true
		}
	}
	return hook, release
}

func runTickReadOperationWithin(t *testing.T, limit time.Duration, release func(), name string, fn func() error) {
	t.Helper()
	started := time.Now()
	done := make(chan error, 1)
	go func() { done <- fn() }()
	select {
	case err := <-done:
		elapsed := time.Since(started)
		if err != nil {
			t.Fatalf("%s returned error after %s: %v", name, elapsed, err)
		}
		if elapsed > limit {
			t.Fatalf("%s returned success after %s, want within %s", name, elapsed, limit)
		}
	case <-time.After(limit):
		release()
		select {
		case err := <-done:
			t.Fatalf("%s did not return within %s (returned after %s, err=%v)", name, limit, time.Since(started), err)
		case <-time.After(testHangTimeout):
			t.Fatalf("%s did not return even after releasing the tick", name)
		}
	}
}

func waitTickNowDone(t *testing.T, done <-chan error) {
	t.Helper()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("TickNow after release: %v", err)
		}
	case <-time.After(testHangTimeout):
		t.Fatal("TickNow did not finish after release")
	}
}

func startBlockedTickNow(t *testing.T, env *actorTestEnv, target, head string) (release func(), tickDone <-chan error) {
	t.Helper()
	entered := make(chan struct{})
	hook, releaseFn := tickBlockBranchHook(target, head, entered)
	t.Cleanup(releaseFn)
	env.gh.setBranchHook(hook)
	done := make(chan error, 1)
	go func() {
		done <- env.svc.TickNow(context.Background(), target)
	}()
	waitTickReadSignal(t, entered, "tick target BranchHead")
	return releaseFn, done
}

func tickReadLoadSegment(t *testing.T, env *actorTestEnv, id int64) segmentRow {
	t.Helper()
	row, found, err := env.svc.store.segmentByID(env.db, id)
	if err != nil || !found {
		t.Fatalf("loading segment %d: found=%v err=%v", id, found, err)
	}
	return row
}

func seedTickReadFailedRun(t *testing.T, env *actorTestEnv, segmentID, githubRunID int64) {
	t.Helper()
	ended := env.now
	row := runRow{
		SegmentID:   segmentID,
		GitHubRunID: githubRunID,
		RunAttempt:  1,
		URL:         "https://example.test/runs/" + strconv.FormatInt(githubRunID, 10),
		Verdict:     "failed",
		Conclusion:  "failure",
		FailedJobs:  `["unit"]`,
		FailedTests: `["TestFail"]`,
		Ended:       &ended,
	}
	supportInsertRun(t, env.db, env.svc.store, &row)
	runID := row.ID
	failure := failureRow{
		RunID:      &runID,
		Source:     "check_run",
		CheckName:  "unit",
		AppID:      9,
		Test:       "TestFail",
		Job:        "unit",
		Conclusion: "failure",
		LogURL:     "https://example.test/jobs/1",
		Evidence:   `{"check":"unit","source":"check_run"}`,
	}
	if err := env.svc.store.insertFailure(env.db, segmentID, failure, `[]`, 0); err != nil {
		t.Fatalf("seeding failure for segment %d: %v", segmentID, err)
	}
}

func pauseTickReadTarget(t *testing.T, env *actorTestEnv, target string) {
	t.Helper()
	row := syncTestLoadTarget(t, env, target)
	since := env.now
	row.Paused = true
	row.PausedSince = &since
	row.PausedReason = "existing pause"
	if err := env.svc.store.updateTarget(env.db, row); err != nil {
		t.Fatalf("seeding paused target %s: %v", target, err)
	}
}

// TestActionsReturnWhileTickReadsTargetHead checks that actions do not wait behind a tick blocked in a GitHub request and that their effects persist after the tick finishes.
func TestActionsReturnWhileTickReadsTargetHead(t *testing.T) {
	t.Run("cancel", func(t *testing.T) {
		env := newActorNetworkWALEnv(t, nil)
		tickSeedTarget(t, env, "main", "head-main", env.now)
		branch := "train/main/tick-read-cancel"
		seg := tickSeedSegment(t, env, "main", branch, "seg-head", "accepted", nil)
		env.gh.setBranch(branch, seg.Head)
		release, tickDone := startBlockedTickNow(t, env, "main", "head-main")

		var resp CancelResponse
		runTickReadOperationWithin(t, tickReadWait, release, "Cancel", func() error {
			var err error
			resp, err = env.svc.Cancel(context.Background(), CancelRequest{ID: seg.ID, Reason: "stop", RequestedBy: "ops"})
			return err
		})
		if len(resp.VoidedSegments) != 1 || resp.VoidedSegments[0] != seg.ID {
			t.Errorf("Cancel voided_segments = %v, want [%d]", resp.VoidedSegments, seg.ID)
		}
		if got := tickReadLoadSegment(t, env, seg.ID); got.State != "voided" {
			t.Errorf("segment state after Cancel = %q, want voided", got.State)
		}
		release()
		waitTickNowDone(t, tickDone)
		if got := tickReadLoadSegment(t, env, seg.ID); got.State != "voided" {
			t.Errorf("segment state after tick finished = %q, want voided", got.State)
		}
	})

	t.Run("pause", func(t *testing.T) {
		env := newActorNetworkWALEnv(t, nil)
		tickSeedTarget(t, env, "main", "head-main", env.now)
		release, tickDone := startBlockedTickNow(t, env, "main", "head-main")

		var resp PauseResponse
		runTickReadOperationWithin(t, tickReadWait, release, "Pause", func() error {
			var err error
			resp, err = env.svc.Pause(context.Background(), PauseRequest{Target: "main", Reason: "maintenance", RequestedBy: "ops"})
			return err
		})
		if resp.State != "paused" {
			t.Errorf("Pause state = %q, want paused", resp.State)
		}
		if row := syncTestLoadTarget(t, env, "main"); !row.Paused {
			t.Error("target is not paused after Pause returned")
		}
		release()
		waitTickNowDone(t, tickDone)
		if row := syncTestLoadTarget(t, env, "main"); !row.Paused {
			t.Error("target pause was reverted after the tick finished")
		}
	})

	t.Run("resume", func(t *testing.T) {
		env := newActorNetworkWALEnv(t, nil)
		tickSeedTarget(t, env, "main", "head-main", env.now)
		pauseTickReadTarget(t, env, "main")
		release, tickDone := startBlockedTickNow(t, env, "main", "head-main")

		var resp ResumeResponse
		runTickReadOperationWithin(t, tickReadWait, release, "Resume", func() error {
			var err error
			resp, err = env.svc.Resume(context.Background(), ResumeRequest{Target: "main", RequestedBy: "ops"})
			return err
		})
		if resp.State != "running" {
			t.Errorf("Resume state = %q, want running", resp.State)
		}
		if row := syncTestLoadTarget(t, env, "main"); row.Paused {
			t.Error("target is still paused after Resume returned")
		}
		release()
		waitTickNowDone(t, tickDone)
		if row := syncTestLoadTarget(t, env, "main"); row.Paused {
			t.Error("target resume was reverted after the tick finished")
		}
	})

	t.Run("retry", func(t *testing.T) {
		env := newActorNetworkWALEnv(t, nil)
		tickSeedTarget(t, env, "main", "head-main", env.now)
		branch := "train/main/tick-read-retry"
		seg := tickSeedSegment(t, env, "main", branch, "seg-head", "failed", nil)
		seedTickReadFailedRun(t, env, seg.ID, 501)
		env.gh.setBranch(branch, seg.Head)
		release, tickDone := startBlockedTickNow(t, env, "main", "head-main")

		var resp RetryResponse
		runTickReadOperationWithin(t, tickReadWait, release, "Retry", func() error {
			var err error
			resp, err = env.svc.Retry(context.Background(), RetryRequest{ID: seg.ID, RequestedBy: "ops"})
			return err
		})
		if resp.State != "checking" {
			t.Errorf("Retry state = %q, want checking", resp.State)
		}
		release()
		waitTickNowDone(t, tickDone)
		got := tickReadLoadSegment(t, env, seg.ID)
		if got.State != "checking" || got.FailedAt != nil {
			t.Errorf("segment after Retry and tick = state %q failed_at %v, want checking with no failed_at", got.State, got.FailedAt)
		}
	})

	t.Run("accept", func(t *testing.T) {
		env := newActorNetworkWALEnv(t, nil)
		tickSeedTarget(t, env, "main", "head-main", env.now)
		branch := "train/main/tick-read-accept"
		seg := tickSeedSegment(t, env, "main", branch, "seg-head", "failed", nil)
		seedTickReadFailedRun(t, env, seg.ID, 502)
		env.gh.setBranch(branch, seg.Head)
		release, tickDone := startBlockedTickNow(t, env, "main", "head-main")

		var resp AcceptResponse
		runTickReadOperationWithin(t, tickReadWait, release, "Accept", func() error {
			var err error
			resp, err = env.svc.Accept(context.Background(), AcceptRequest{ID: seg.ID, Reason: "known failure", RequestedBy: "ops"})
			return err
		})
		if resp.State != "passed" {
			t.Errorf("Accept state = %q, want passed", resp.State)
		}
		release()
		waitTickNowDone(t, tickDone)
		got := tickReadLoadSegment(t, env, seg.ID)
		if got.State != "passed" || !got.AcceptedFailure || got.FailedAt != nil {
			t.Errorf("segment after Accept and tick = state %q accepted_failure %v failed_at %v, want passed accepted failure without failed_at", got.State, got.AcceptedFailure, got.FailedAt)
		}
	})

	t.Run("submit", func(t *testing.T) {
		fixture := newSubmitGitFixture(t)
		branch := "train/main/tick-read-submit"
		head := fixture.CommitBranch(fixture.base, branch, "submit")
		project := fixture.CloneProject()
		env := newActorNetworkWALEnvWithRepo(t, func(_ *Config, gh *fakeGitHub) {
			gh.setBranch("main", fixture.base)
			gh.setBranch(branch, head)
		}, project)
		tickSeedTarget(t, env, "main", fixture.base, env.now)

		entered := make(chan struct{})
		releaseCh := make(chan struct{})
		var releaseOnce sync.Once
		release := func() { releaseOnce.Do(func() { close(releaseCh) }) }
		t.Cleanup(release)
		var mainCalls atomic.Int32
		env.gh.setBranchHook(func(ctx context.Context, called string) (string, error, bool) {
			if called != "main" {
				return "", nil, false
			}
			if mainCalls.Add(1) > 1 {
				return fixture.base, nil, true
			}
			close(entered)
			select {
			case <-releaseCh:
				return fixture.base, nil, true
			case <-ctx.Done():
				return "", ctx.Err(), true
			}
		})
		tickDone := make(chan error, 1)
		go func() {
			tickDone <- env.svc.TickNow(context.Background(), "main")
		}()
		waitTickReadSignal(t, entered, "tick target BranchHead")

		var resp SubmitResponse
		runTickReadOperationWithin(t, tickReadWait, release, "Submit", func() error {
			var err error
			resp, err = env.svc.Submit(context.Background(), SubmitRequest{
				Target:      "main",
				Branch:      branch,
				Head:        head,
				Base:        fixture.base,
				Tag:         "tick-read-submit",
				RequestedBy: "ops",
			})
			return err
		})
		if resp.SegmentID <= 0 || resp.State != "accepted" {
			t.Errorf("Submit response = id %d state %q, want accepted segment", resp.SegmentID, resp.State)
		}
		if got := tickReadLoadSegment(t, env, resp.SegmentID); got.State != "accepted" {
			t.Errorf("segment state after Submit = %q, want accepted", got.State)
		}
		release()
		waitTickNowDone(t, tickDone)
	})
}

// TestPauseReturnsWhileTickWaitsForRateLimitReset checks that a pause does not wait behind a tick blocked in the GitHub rate limiter until the reset time.
func TestPauseReturnsWhileTickWaitsForRateLimitReset(t *testing.T) {
	resetAt := supportTestTime.Add(time.Hour)
	var requests atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if requests.Add(1) == 1 {
			w.Header().Set("Content-Type", "application/json")
			w.Header().Set("X-RateLimit-Limit", "5000")
			w.Header().Set("X-RateLimit-Remaining", "0")
			w.Header().Set("X-RateLimit-Reset", strconv.FormatInt(resetAt.Unix(), 10))
			w.WriteHeader(http.StatusOK)
			_, _ = io.WriteString(w, `{"ref":"refs/heads/main","object":{"sha":"head-main","type":"commit"}}`)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusNotFound)
		_, _ = io.WriteString(w, `{"message":"Not Found"}`)
	}))
	t.Cleanup(server.Close)

	cfg := supportTestConfig()
	clk := newTestClock(supportTestTime)
	factory, err := github.New(github.Config{
		Owner:   cfg.GitHub.Owner,
		Repo:    cfg.GitHub.Repo,
		BaseURL: server.URL,
		Token:   "test-token",
		Now:     clk.Now,
		After:   clk.After,
	})
	if err != nil {
		t.Fatalf("creating real GitHub client: %v", err)
	}
	svc, db := newActorNetworkWALService(t, cfg, factory.View(cfg.DefaultTarget), clk, "")
	env := &actorTestEnv{svc: svc, db: db, clk: clk, cfg: cfg, repo: svc.repoKey(), now: supportTestTime}
	tickSeedTarget(t, env, "main", "head-main", env.now)
	tickSeedSegment(t, env, "main", "train/main/rate-limit", "seg-head", "accepted", nil)

	tickCtx, cancelTick := context.WithCancel(context.Background())
	tickDone := make(chan error, 1)
	go func() {
		tickDone <- svc.TickNow(tickCtx, "main")
	}()
	clk.waitForAfter(t)
	if got := requests.Load(); got != 1 {
		t.Fatalf("GitHub requests before pause = %d, want 1 (second request waiting in rate limiter)", got)
	}
	var releaseOnce sync.Once
	release := func() {
		releaseOnce.Do(func() {
			cancelTick()
			clk.Advance(time.Hour)
		})
	}
	t.Cleanup(release)

	var pauseResp PauseResponse
	runTickReadOperationWithin(t, tickReadWait, release, "Pause", func() error {
		var err error
		pauseResp, err = svc.Pause(context.Background(), PauseRequest{Target: "main", Reason: "rate limit pause", RequestedBy: "ops"})
		return err
	})
	if pauseResp.State != "paused" {
		t.Errorf("Pause state = %q, want paused", pauseResp.State)
	}
	if row := syncTestLoadTarget(t, env, "main"); !row.Paused {
		t.Error("target is not paused after Pause returned during rate limit wait")
	}
	release()
	select {
	case <-tickDone:
	case <-time.After(testHangTimeout):
		t.Fatal("tick did not finish after releasing the rate limit wait")
	}
}

func requireTickReadSyncTimeout(t *testing.T, err error, label string) {
	t.Helper()
	if err == nil {
		t.Fatalf("%s: Sync succeeded, want timeout 504", label)
	}
	code, status, _ := problemCode(t, err)
	if code != problem.ProblemTypePrefix+"timeout" || status != http.StatusGatewayTimeout {
		t.Fatalf("%s: problem = %s/%d, want timeout/504", label, code, status)
	}
}

func waitTickReadActorIdle(t *testing.T, env *actorTestEnv, target string) {
	t.Helper()
	deadline := time.Now().Add(tickReadWait)
	for {
		actor, ok := env.svc.actorByTarget(target)
		if !ok {
			return
		}
		actor.mu.Lock()
		pending := actor.pending
		active := actor.activeCommits
		actor.mu.Unlock()
		if pending == 0 && active == 0 {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for actor %s tasks to drain: pending=%d active=%d", target, pending, active)
		}
		time.Sleep(time.Millisecond)
	}
}

// TestSyncTimeoutsDoNotInterruptTickLanding checks that repeated train.sync 30-second timeouts do not cancel an already running tick, so the passed segment lands once the slow branch read is released.
func TestSyncTimeoutsDoNotInterruptTickLanding(t *testing.T) {
	env := newActorNetworkWALEnv(t, func(_ *Config, gh *fakeGitHub) {
		gh.setBranch("main", "head-main")
	})
	tickSeedTarget(t, env, "main", "head-main", env.now)
	branch := "train/main/land"
	seg := tickSeedSegment(t, env, "main", branch, "seg-head", "passed", nil)
	seg.Base = "head-main"
	if err := env.svc.store.updateSegment(env.db, seg); err != nil {
		t.Fatalf("updating segment base: %v", err)
	}

	entered := make(chan struct{}, 1)
	hook, release := tickBlockBranchHook(branch, "seg-head", entered)
	t.Cleanup(release)
	env.gh.setBranchHook(hook)

	startSync := func() <-chan syncTestCallResult {
		results := make(chan syncTestCallResult, 1)
		go func() {
			resp, err := env.svc.Sync(context.Background(), SyncRequest{Target: "main"})
			results <- syncTestCallResult{resp: resp, err: err}
		}()
		return results
	}

	first := startSync()
	syncTestWaitSignal(t, entered, "tick segment branch read")
	env.clk.waitForAfter(t)
	env.clk.Advance(30 * time.Second)
	firstResult := syncTestWaitResult(t, first)
	requireTickReadSyncTimeout(t, firstResult.err, "first Sync")
	waitTickReadActorIdle(t, env, "main")

	second := startSync()
	env.clk.waitForAfter(t)
	env.clk.Advance(30 * time.Second)
	secondResult := syncTestWaitResult(t, second)
	requireTickReadSyncTimeout(t, secondResult.err, "second Sync")
	waitTickReadActorIdle(t, env, "main")

	release()
	idleCtx, cancelIdle := context.WithTimeout(context.Background(), testHangTimeout)
	defer cancelIdle()
	if err := env.svc.WaitIdle(idleCtx); err != nil {
		t.Fatalf("WaitIdle after releasing tick: %v", err)
	}
	if got := tickReadLoadSegment(t, env, seg.ID); got.State != "landed" {
		t.Errorf("segment state after tick completed = %q, want landed", got.State)
	}
	if calls := env.gh.branchHeadCallCount(branch); calls != 1 {
		t.Errorf("branch %s read %d times, want 1", branch, calls)
	}
}

// TestPeriodicTickSkipsTargetWithRunningTick checks that a periodic tick skips a target whose tick is blocked and still reads later-sorted targets.
func TestPeriodicTickSkipsTargetWithRunningTick(t *testing.T) {
	env := newActorNetworkWALEnv(t, func(cfg *Config, gh *fakeGitHub) {
		cfg.PollInterval = time.Hour
		gh.setBranch("integ/zeta", "head-zeta")
		gh.setBranch("main", "head-main")
	})
	tickSeedTarget(t, env, "integ/zeta", "head-zeta", env.now)
	tickSeedTarget(t, env, "main", "head-main", env.now)
	env.start(t)

	leadingEntered := make(chan struct{})
	laterEntered := make(chan struct{})
	var leadingOnce, laterOnce sync.Once
	releaseCh := make(chan struct{})
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(releaseCh) }) }
	t.Cleanup(release)
	env.gh.setBranchHook(func(ctx context.Context, branch string) (string, error, bool) {
		switch branch {
		case "integ/zeta":
			leadingOnce.Do(func() { close(leadingEntered) })
			select {
			case <-releaseCh:
				return "head-zeta", nil, true
			case <-ctx.Done():
				return "", ctx.Err(), true
			}
		case "main":
			laterOnce.Do(func() { close(laterEntered) })
			return "head-main", nil, true
		default:
			return "", nil, false
		}
	})

	tickDone := make(chan error, 1)
	go func() {
		tickDone <- env.svc.TickNow(context.Background(), "integ/zeta")
	}()
	waitTickReadSignal(t, leadingEntered, "leading target tick BranchHead")

	env.clk.Advance(time.Hour)
	select {
	case <-laterEntered:
	case <-time.After(tickReadWait):
		t.Fatal("periodic tick did not read the later-sorted target within 2s while the leading target's tick was blocked")
	}
	release()
	waitTickNowDone(t, tickDone)
}
