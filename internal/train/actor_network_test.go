package train

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"gorm.io/gorm"

	"github.com/wangzw/merge-train/internal/github"
	"github.com/wangzw/merge-train/internal/problem"
)

const tickReadWait = 2 * time.Second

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
	if calls := env.gh.branchHeadCallCount(branch); calls != 1 {
		t.Errorf("branch %s read %d times while the tick waited, want 1 tick read", branch, calls)
	}

	release()
	idleCtx, cancelIdle := context.WithTimeout(context.Background(), testHangTimeout)
	defer cancelIdle()
	if err := env.svc.WaitIdle(idleCtx); err != nil {
		t.Fatalf("WaitIdle after releasing tick: %v", err)
	}
	if got := tickReadLoadSegment(t, env, seg.ID); got.State != "landed" {
		t.Errorf("segment state after tick completed = %q, want landed", got.State)
	}
	if calls := env.gh.branchHeadCallCount(branch); calls != 2 {
		t.Errorf("branch %s read %d times after landing, want tick read plus delete_branch head check", branch, calls)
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

type actorNetworkCollector struct {
	mu         sync.Mutex
	calls      map[string]int
	violations []string
}

func newActorNetworkCollector() *actorNetworkCollector {
	return &actorNetworkCollector{calls: make(map[string]int)}
}

func (c *actorNetworkCollector) add(method, violation string) {
	if c == nil {
		return
	}
	c.mu.Lock()
	c.calls[method]++
	if violation != "" {
		c.violations = append(c.violations, violation)
	}
	c.mu.Unlock()
}

func (c *actorNetworkCollector) snapshot() (map[string]int, []string) {
	if c == nil {
		return nil, nil
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	calls := make(map[string]int, len(c.calls))
	for name, count := range c.calls {
		calls[name] = count
	}
	return calls, append([]string(nil), c.violations...)
}

func (c *actorNetworkCollector) requireAllMethods(t *testing.T) {
	t.Helper()
	calls, violations := c.snapshot()
	for _, violation := range violations {
		t.Errorf("GitHub call on actor goroutine: %s", violation)
	}
	clientType := reflect.TypeOf((*github.Client)(nil)).Elem()
	for i := 0; i < clientType.NumMethod(); i++ {
		name := clientType.Method(i).Name
		if calls[name] == 0 {
			t.Errorf("GitHub method %s was not called; calls = %v", name, calls)
		}
	}
}

type actorNetworkClient struct {
	next      github.Client
	svc       *Service
	collector *actorNetworkCollector

	mu         sync.Mutex
	calls      []string
	violations []string
}

var _ github.Client = (*actorNetworkClient)(nil)

func (c *actorNetworkClient) record(method string) {
	c.mu.Lock()
	c.calls = append(c.calls, method)
	c.mu.Unlock()
	violation := ""
	goid := currentGoroutineID()
	if target, ok := c.svc.actorGoroutines()[goid]; ok {
		violation = method + " on actor " + target
		c.mu.Lock()
		c.violations = append(c.violations, violation)
		c.mu.Unlock()
	}
	c.collector.add(method, violation)
}

func (c *actorNetworkClient) snapshot() ([]string, []string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]string(nil), c.calls...), append([]string(nil), c.violations...)
}

func (c *actorNetworkClient) BranchHead(ctx context.Context, branch string) (string, error) {
	c.record("BranchHead")
	return c.next.BranchHead(ctx, branch)
}

func (c *actorNetworkClient) CheckRuns(ctx context.Context, sha string, filter github.CheckFilter) ([]github.CheckRun, error) {
	c.record("CheckRuns")
	return c.next.CheckRuns(ctx, sha, filter)
}

func (c *actorNetworkClient) CommitStatuses(ctx context.Context, sha string, contexts []string) ([]github.CommitStatus, error) {
	c.record("CommitStatuses")
	return c.next.CommitStatuses(ctx, sha, contexts)
}

func (c *actorNetworkClient) WorkflowRuns(ctx context.Context, sha string, filter github.RunFilter) ([]github.WorkflowRun, error) {
	c.record("WorkflowRuns")
	return c.next.WorkflowRuns(ctx, sha, filter)
}

func (c *actorNetworkClient) WorkflowRun(ctx context.Context, runID int64) (github.WorkflowRun, error) {
	c.record("WorkflowRun")
	return c.next.WorkflowRun(ctx, runID)
}

func (c *actorNetworkClient) WorkflowRunAttempt(ctx context.Context, runID int64, attempt int) (github.WorkflowRun, error) {
	c.record("WorkflowRunAttempt")
	return c.next.WorkflowRunAttempt(ctx, runID, attempt)
}

func (c *actorNetworkClient) RunJobs(ctx context.Context, runID int64) ([]github.Job, error) {
	c.record("RunJobs")
	return c.next.RunJobs(ctx, runID)
}

func (c *actorNetworkClient) InProgressJobs(ctx context.Context) (int, error) {
	c.record("InProgressJobs")
	return c.next.InProgressJobs(ctx)
}

func (c *actorNetworkClient) JobLog(ctx context.Context, jobID int64, maxBytes int64) (string, error) {
	c.record("JobLog")
	return c.next.JobLog(ctx, jobID, maxBytes)
}

func (c *actorNetworkClient) RequiredChecks(ctx context.Context, branch string) (github.RequiredChecks, error) {
	c.record("RequiredChecks")
	return c.next.RequiredChecks(ctx, branch)
}

func (c *actorNetworkClient) Runners(ctx context.Context, labels []string) (github.RunnerStatus, error) {
	c.record("Runners")
	return c.next.Runners(ctx, labels)
}

func (c *actorNetworkClient) EnsureCheckRequest(ctx context.Context, req github.CheckRequest) (github.CheckRequestRef, error) {
	c.record("EnsureCheckRequest")
	return c.next.EnsureCheckRequest(ctx, req)
}

func (c *actorNetworkClient) CloseCheckRequest(ctx context.Context, number int) error {
	c.record("CloseCheckRequest")
	return c.next.CloseCheckRequest(ctx, number)
}

func (c *actorNetworkClient) DeleteBranch(ctx context.Context, branch string) error {
	c.record("DeleteBranch")
	return c.next.DeleteBranch(ctx, branch)
}

func (c *actorNetworkClient) CompareCommits(ctx context.Context, base, head string) (github.CommitRelation, error) {
	c.record("CompareCommits")
	return c.next.CompareCommits(ctx, base, head)
}

func (c *actorNetworkClient) UpdateRef(ctx context.Context, branch, sha string) error {
	c.record("UpdateRef")
	return c.next.UpdateRef(ctx, branch, sha)
}

func (c *actorNetworkClient) RerunFailedJobs(ctx context.Context, runID int64) (github.Rerun, error) {
	c.record("RerunFailedJobs")
	return c.next.RerunFailedJobs(ctx, runID)
}

func (c *actorNetworkClient) CancelRun(ctx context.Context, runID int64) error {
	c.record("CancelRun")
	return c.next.CancelRun(ctx, runID)
}

func installActorNetworkClient(env *landingTestEnv, collector *actorNetworkCollector) *actorNetworkClient {
	wrapper := &actorNetworkClient{next: env.gh, svc: env.svc, collector: collector}
	env.svc.githubClient = wrapper
	return wrapper
}

func installActorNetworkWrapper(svc *Service, next github.Client, collector *actorNetworkCollector) *actorNetworkClient {
	wrapper := &actorNetworkClient{next: next, svc: svc, collector: collector}
	svc.githubClient = wrapper
	return wrapper
}

func requireNoActorNetworkViolations(t *testing.T, wrapper *actorNetworkClient, requiredCalls ...string) {
	t.Helper()
	calls, violations := wrapper.snapshot()
	seen := make(map[string]bool, len(calls))
	for _, call := range calls {
		seen[call] = true
	}
	for _, want := range requiredCalls {
		if !seen[want] {
			t.Errorf("GitHub method %s was not called; calls = %v", want, calls)
		}
	}
	for _, violation := range violations {
		t.Errorf("GitHub call on actor goroutine: %s", violation)
	}
}

func newActorNetworkFullEnv(t *testing.T, configure func(*Config, *fakeGitHub), repoRoot string) *landingTestEnv {
	t.Helper()
	cfg := supportTestConfig()
	baseGH := newFakeGitHub()
	if configure != nil {
		configure(&cfg, baseGH)
	}
	gh := &landingFakeGitHub{fakeGitHub: baseGH}
	clk := newTestClock(supportTestTime)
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
		t.Fatalf("creating full WAL test service: %v", err)
	}
	hook := &postCommitHooks{arb: svc.arb, act: svc.act}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), testHangTimeout)
		defer cancel()
		_ = svc.Stop(ctx)
	})
	return &landingTestEnv{
		svc:  svc,
		db:   db,
		st:   svc.store,
		gh:   gh,
		clk:  clk,
		cfg:  cfg,
		repo: svc.repoKey(),
		now:  supportTestTime,
		arb:  svc.arb,
		act:  svc.act,
		hook: hook,
	}
}

// TestGitHubCallsOffActorGoroutine checks every GitHub client call stays off actor goroutines and that the wrapper covers the whole client interface.
func TestGitHubCallsOffActorGoroutine(t *testing.T) {
	collector := newActorNetworkCollector()
	t.Run("check polling failure log and breakage", func(t *testing.T) {
		env := newLandingTestEnv(t, nil)
		wrapper := installActorNetworkClient(env, collector)
		env.svc.tickExtension = &pipelineDeps{
			svc:            env.svc,
			arb:            env.arb,
			act:            env.act,
			repoRoot:       env.svc.repoRoot,
			failureTimeout: env.svc.cfg.FailureTimeout,
		}
		env.gh.setBranch("main", "target-head")
		env.seedTarget(t, "main", "target-head", nil)
		env.gh.setRequiredChecks("main", github.RequiredChecks{
			Checks:  []github.RequiredCheck{{Context: "ci", AppID: 9}, {Context: "legacy-status", AppID: 0}},
			Sources: []string{"branch_protection"},
		})
		pr := 107
		seg := env.seedSegment(t, "main", "train/main/audit-fail", "base-audit", "seg-audit", "checking", "segment", &pr, env.now)
		env.gh.setBranch(seg.Branch, seg.Head)
		started := env.now.Add(-2 * time.Minute)
		ended := env.now.Add(-time.Minute)
		env.gh.setCommitStatuses("target-head", github.CommitStatus{
			Context: "legacy-status", State: "success", CreatedAt: env.now.Add(-3 * time.Minute),
		})
		env.gh.setCommitStatuses(seg.Head, github.CommitStatus{
			Context: "legacy-status", State: "success", CreatedAt: env.now.Add(-3 * time.Minute),
		})
		env.gh.setCheckRuns("target-head", github.CheckRun{
			ID: 11, Name: "ci", AppID: 9, Status: "completed", Conclusion: "failure",
			CheckSuiteID: 77, HeadSHA: "target-head", StartedAt: started, CompletedAt: ended,
			DetailsURL: "https://example.test/checks/11",
		})
		env.gh.setCheckRuns(seg.Head, github.CheckRun{
			ID: 21, Name: "ci", AppID: 9, Status: "completed", Conclusion: "failure",
			CheckSuiteID: 88, HeadSHA: seg.Head, StartedAt: started, CompletedAt: ended,
			DetailsURL: "https://example.test/checks/21",
		})
		env.gh.setWorkflowRuns(
			github.WorkflowRun{
				ID: 900, Name: "ci", Event: "push", Status: "completed", Conclusion: "failure",
				HeadSHA: "target-head", CheckSuiteID: 77, URL: "https://example.test/runs/900",
			},
			github.WorkflowRun{
				ID: 901, Name: "ci", Event: "pull_request", Status: "completed", Conclusion: "failure",
				HeadSHA: seg.Head, CheckSuiteID: 88, RunAttempt: 1, URL: "https://example.test/runs/901",
				PullRequests: []int{pr},
			},
		)
		env.gh.setJobs(900, github.Job{ID: 77, RunID: 900, Name: "ci", Status: "completed", Conclusion: "failure", URL: "https://example.test/jobs/77", Labels: []string{"ubuntu-latest"}})
		env.gh.setJobs(901, github.Job{ID: 88, RunID: 901, Name: "ci", Status: "completed", Conclusion: "failure", URL: "https://example.test/jobs/88", Labels: []string{"ubuntu-latest"}})
		env.gh.setJobLog(77, "--- FAIL: TestTarget\n")
		env.gh.setJobLog(88, "--- FAIL: TestSegment\n")

		if err := env.svc.TickNow(context.Background(), "main"); err != nil {
			t.Fatalf("TickNow: %v", err)
		}
		if got := env.loadSegment(t, seg.ID); got.State != "failed" {
			t.Fatalf("segment state = %q, want failed", got.State)
		}
		if target := env.loadTarget(t, "main"); target.BrokenAt == nil {
			t.Fatalf("target after failing head checks = %+v, want broken", target)
		}
		requireNoActorNetworkViolations(t, wrapper, "RequiredChecks", "CheckRuns", "CommitStatuses", "WorkflowRuns", "RunJobs", "JobLog")
	})

	t.Run("ancestry", func(t *testing.T) {
		env := newLandingTestEnv(t, nil)
		wrapper := installActorNetworkClient(env, collector)
		env.gh.setBranch("main", "external-head")
		env.gh.setCompareFn(func(base, head string) (github.CommitRelation, error) {
			return github.CommitDiverged, nil
		})
		env.seedTarget(t, "main", "external-head", func(row *targetRow) {
			row.LastLandedHead = "base-0"
			row.NextBase = "seg-head"
		})
		seg := env.seedSegment(t, "main", "train/main/audit-anc", "base-0", "seg-head", "passed", "segment", nil, env.now)
		env.gh.setBranch(seg.Branch, seg.Head)
		landingEnqueueLandAction(t, env, seg)

		if err := env.svc.TickNow(context.Background(), "main"); err != nil {
			t.Fatalf("TickNow: %v", err)
		}
		if got := env.loadSegment(t, seg.ID); got.State != "voided" {
			t.Fatalf("segment state = %q, want voided", got.State)
		}
		requireNoActorNetworkViolations(t, wrapper, "BranchHead", "CompareCommits")
	})

	t.Run("run follow-up", func(t *testing.T) {
		env := newCheckLifecycleEnv(t, nil)
		wrapper := installActorNetworkWrapper(env.svc, env.gh, collector)
		env.seedTarget(nil)
		seg := env.seedSegment("train/main/audit-followup", "head-audit-followup", "segment", "failed", nil, func(row *segmentRow) {
			row.AcceptedAt = supportTestTime.Add(-20 * time.Minute)
			row.Ended = supportTimePtr(supportTestTime.Add(-10 * time.Minute))
		})
		started := supportTestTime.Add(-15 * time.Minute)
		ended := supportTestTime.Add(-5 * time.Minute)
		run := runRow{
			SegmentID: seg.ID, GitHubRunID: 9601, RunAttempt: 1,
			URL: "https://example.test/runs/9601", Started: &started,
		}
		if err := env.st.insertRun(env.db, &run); err != nil {
			t.Fatalf("inserting run: %v", err)
		}
		if err := env.st.insertCheckRun(env.db, &checkRunRow{
			RunID: &run.ID, SegmentID: seg.ID, CheckRunID: 9611, Name: "unit", AppID: 1,
			State: "in_progress", Started: &started,
		}); err != nil {
			t.Fatalf("inserting in-progress check run: %v", err)
		}
		env.gh.setCheckRuns(seg.Head, github.CheckRun{
			ID: 9611, Name: "unit", AppID: 1, Status: "completed", Conclusion: "failure",
			CheckSuiteID: 9501, HeadSHA: seg.Head, StartedAt: started, CompletedAt: ended,
		})
		env.gh.setWorkflowRuns(github.WorkflowRun{
			ID: 9601, Name: "ci", Event: "pull_request", Status: "completed", Conclusion: "failure",
			HeadSHA: seg.Head, RunAttempt: 1, StartedAt: started, UpdatedAt: ended, URL: run.URL,
		})
		var failed atomic.Bool
		const callback = "test:fail_followup_check_run_commit_once"
		if err := env.db.Callback().Update().Before("gorm:update").Register(callback, func(tx *gorm.DB) {
			if tx.Statement.Table == "runs" && failed.CompareAndSwap(false, true) {
				_ = tx.AddError(errors.New("injected follow-up commit failure"))
			}
		}); err != nil {
			t.Fatalf("registering update callback: %v", err)
		}
		t.Cleanup(func() { env.db.Callback().Update().Remove(callback) })
		if err := newRunFollower(env.svc).runRound(context.Background()); err == nil {
			t.Fatal("first runRound() error = nil, want injected commit failure")
		}
		if !failed.Load() {
			t.Fatal("injected runs update failure did not run")
		}
		var got runRow
		if err := env.db.Table("runs").Where("id = ?", run.ID).Take(&got).Error; err != nil {
			t.Fatalf("loading run row after failed commit: %v", err)
		}
		if canonicalRun(got).Ended != nil {
			t.Fatalf("run ended after failed commit = %v, want nil", got.Ended)
		}
		checks, err := env.st.checkRunsForRun(env.db, run.ID)
		if err != nil || len(checks) != 1 || checks[0].State != "in_progress" || checks[0].Completed != nil {
			t.Fatalf("check_runs after failed commit = %+v err=%v, want unchanged in_progress row", checks, err)
		}
		if err := newRunFollower(env.svc).runRound(context.Background()); err != nil {
			t.Fatalf("second runRound() error = %v", err)
		}
		calls, violations := wrapper.snapshot()
		wantCalls := map[string]bool{"WorkflowRunAttempt": false, "CheckRuns": false}
		for _, call := range calls {
			if _, ok := wantCalls[call]; ok {
				wantCalls[call] = true
			}
		}
		for name, found := range wantCalls {
			if !found {
				t.Fatalf("%s was not called; calls = %v", name, calls)
			}
		}
		for _, violation := range violations {
			t.Errorf("GitHub call on actor goroutine: %s", violation)
		}
		if got := env.segment(seg.ID); got.State != "failed" {
			t.Fatalf("segment state = %q, want failed", got.State)
		}
		if err := env.db.Table("runs").Where("id = ?", run.ID).Take(&got).Error; err != nil {
			t.Fatalf("loading run row: %v", err)
		}
		got = canonicalRun(got)
		if got.Ended == nil || !got.Ended.Equal(ended) {
			t.Fatalf("run ended = %v, want %v", got.Ended, ended)
		}
		checks, err = env.st.checkRunsForRun(env.db, run.ID)
		if err != nil || len(checks) != 1 || checks[0].State != "completed" || checks[0].Conclusion != "failure" ||
			checks[0].Completed == nil || !checks[0].Completed.Equal(ended) {
			t.Fatalf("check_runs after follow-up = %+v err=%v, want completed failure at %v", checks, err, ended)
		}
	})

	t.Run("landing", func(t *testing.T) {
		env := newLandingTestEnv(t, nil)
		wrapper := installActorNetworkClient(env, collector)
		env.gh.setBranch("main", "base-land")
		env.seedTarget(t, "main", "base-land", nil)
		seg := env.seedSegment(t, "main", "train/main/audit-land", "base-land", "land-head", "passed", "segment", nil, env.now)
		env.gh.setBranch(seg.Branch, seg.Head)

		if err := env.svc.TickNow(context.Background(), "main"); err != nil {
			t.Fatalf("TickNow: %v", err)
		}
		if got := env.loadSegment(t, seg.ID); got.State != "landed" {
			t.Fatalf("segment state = %q, want landed", got.State)
		}
		attempts := env.gh.updateRefAttempts()
		if len(attempts) != 1 || attempts[0].Branch != "main" || attempts[0].SHA != "land-head" {
			t.Fatalf("UpdateRef attempts = %+v, want main->land-head", attempts)
		}
		requireNoActorNetworkViolations(t, wrapper, "BranchHead", "UpdateRef")
		env.waitIdle(t)
		requireNoActorNetworkViolations(t, wrapper, "BranchHead", "UpdateRef")
	})

	t.Run("submit", func(t *testing.T) {
		fixture := newSubmitGitFixture(t)
		branch := "train/main/audit-submit"
		head := fixture.CommitBranch(fixture.base, branch, "submit")
		project := fixture.CloneProject()
		env := newActorNetworkFullEnv(t, func(_ *Config, gh *fakeGitHub) {
			gh.setBranch("main", fixture.base)
			gh.setBranch(branch, head)
		}, project)
		wrapper := installActorNetworkClient(env, collector)
		env.seedTarget(t, "main", fixture.base, nil)
		resp, err := env.svc.Submit(context.Background(), SubmitRequest{
			Target: "main", Branch: branch, Head: head, Base: fixture.base,
			Tag: "audit-submit", RequestedBy: "ops",
		})
		if err != nil {
			t.Fatalf("Submit: %v", err)
		}
		if resp.SegmentID <= 0 || resp.State != "accepted" {
			t.Errorf("Submit response = %+v, want accepted", resp)
		}
		requireNoActorNetworkViolations(t, wrapper, "BranchHead")
	})

	t.Run("start check", func(t *testing.T) {
		env := newActorNetworkFullEnv(t, nil, "")
		wrapper := installActorNetworkClient(env, collector)
		env.seedTarget(t, "main", "base-0", func(row *targetRow) { row.NextBase = "head-1" })
		seg := env.seedSegment(t, "main", "train/main/audit-start", "base-0", "head-1", "checking", "segment", nil, env.now)
		if _, err := env.svc.act.Enqueue(context.Background(), env.db, env.repo, actionIntent{
			Kind: actionKindCreateCheckRequest, Target: "main", SegmentID: seg.ID,
			Branch: seg.Branch, Base: seg.Base, Head: seg.Head,
			Title: checkRequestTitle(seg), Body: checkRequestBody(seg),
		}); err != nil {
			t.Fatalf("enqueue create_check_request: %v", err)
		}
		if err := env.svc.act.ReconcilePending(context.Background()); err != nil {
			t.Fatalf("ReconcilePending start check: %v", err)
		}
		if calls := env.gh.ensureCheckRequestCalls(); calls == 0 {
			t.Errorf("EnsureCheckRequest calls = %d, want at least 1", calls)
		}
		requireNoActorNetworkViolations(t, wrapper, "EnsureCheckRequest")
	})

	t.Run("retry", func(t *testing.T) {
		env := newActorNetworkFullEnv(t, nil, "")
		wrapper := installActorNetworkClient(env, collector)
		env.seedTarget(t, "main", "base-0", func(row *targetRow) { row.NextBase = "head-2" })
		seg := env.seedSegment(t, "main", "train/main/audit-retry", "head-1", "head-2", "failed", "segment", nil, env.now)
		run := runRow{
			SegmentID: seg.ID, GitHubRunID: 601, RunAttempt: 1,
			URL: "https://example.test/runs/601", Verdict: "failed", Conclusion: "failure",
		}
		supportInsertRun(t, env.db, env.st, &run)
		runID := run.ID
		if err := env.st.insertFailure(env.db, seg.ID, failureRow{
			RunID: &runID, Source: "check_run", CheckName: "unit", AppID: 1,
			Test: "TestAudit", Job: "unit", Conclusion: "failure",
			LogURL: "https://example.test/jobs/601", Evidence: `{"check":"unit","source":"check_run"}`,
		}, `[]`, 0); err != nil {
			t.Fatalf("inserting failure: %v", err)
		}
		if _, err := env.svc.Retry(context.Background(), RetryRequest{ID: seg.ID, RequestedBy: "ops"}); err != nil {
			t.Fatalf("Retry: %v", err)
		}
		waitCtx, cancelWait := context.WithTimeout(context.Background(), testHangTimeout)
		defer cancelWait()
		if err := env.svc.act.WaitIdle(waitCtx); err != nil {
			t.Fatalf("waiting for retry action: %v", err)
		}
		if calls := env.gh.rerunCalls(); len(calls) == 0 || calls[0] != 601 {
			t.Errorf("RerunFailedJobs calls = %v, want 601", calls)
		}
		requireNoActorNetworkViolations(t, wrapper, "RerunFailedJobs")
	})

	t.Run("rerun reconciliation", func(t *testing.T) {
		env := newActorNetworkFullEnv(t, nil, "")
		wrapper := installActorNetworkClient(env, collector)
		env.seedTarget(t, "main", "base-0", func(row *targetRow) { row.NextBase = "head-1" })
		seg := env.seedSegment(t, "main", "train/main/audit-rerun-reconcile", "base-0", "head-1", "checking", "segment", nil, env.now)
		env.gh.setWorkflowRuns(github.WorkflowRun{
			ID: 701, Name: "ci", Event: "pull_request", Status: "in_progress",
			HeadSHA: seg.Head, RunAttempt: 1, URL: "https://example.test/runs/701",
		})
		if _, err := env.svc.act.Enqueue(context.Background(), env.db, env.repo, actionIntent{
			Kind: actionKindRerunFailedJobs, Target: "main", SegmentID: seg.ID,
			RunID: 701, PreviousAttempt: 1,
		}); err != nil {
			t.Fatalf("enqueue rerun action: %v", err)
		}
		if err := env.svc.act.ReconcilePending(context.Background()); err != nil {
			t.Fatalf("ReconcilePending rerun: %v", err)
		}
		requireNoActorNetworkViolations(t, wrapper, "WorkflowRun", "RerunFailedJobs")
	})

	t.Run("cancel checking segment", func(t *testing.T) {
		env := newActorNetworkFullEnv(t, nil, "")
		wrapper := installActorNetworkClient(env, collector)
		env.seedTarget(t, "main", "base-0", func(row *targetRow) { row.NextBase = "head-1" })
		pr := 77
		seg := env.seedSegment(t, "main", "train/main/audit-cancel", "base-0", "head-1", "checking", "segment", &pr, env.now)
		run := runRow{
			SegmentID: seg.ID, GitHubRunID: 801, RunAttempt: 1,
			URL: "https://example.test/runs/801",
		}
		supportInsertRun(t, env.db, env.st, &run)
		if _, err := env.svc.Cancel(context.Background(), CancelRequest{ID: seg.ID, Reason: "stop", RequestedBy: "ops"}); err != nil {
			t.Fatalf("Cancel: %v", err)
		}
		waitCtx, cancelWait := context.WithTimeout(context.Background(), testHangTimeout)
		defer cancelWait()
		if err := env.svc.act.WaitIdle(waitCtx); err != nil {
			t.Fatalf("waiting for cancel actions: %v", err)
		}
		if calls := env.gh.cancelledRunCalls(); len(calls) == 0 || calls[0] != 801 {
			t.Errorf("CancelRun calls = %v, want 801", calls)
		}
		if closed := env.gh.closedCheckRequests(); len(closed) == 0 || closed[0] != 77 {
			t.Errorf("CloseCheckRequest calls = %v, want 77", closed)
		}
		requireNoActorNetworkViolations(t, wrapper, "CloseCheckRequest", "CancelRun")
	})

	t.Run("landing cleanup", func(t *testing.T) {
		env := newActorNetworkFullEnv(t, nil, "")
		wrapper := installActorNetworkClient(env, collector)
		env.gh.setBranch("main", "base-0")
		env.seedTarget(t, "main", "base-0", func(row *targetRow) { row.NextBase = "head-1" })
		pr := 88
		seg := env.seedSegment(t, "main", "train/main/audit-cleanup", "base-0", "head-1", "passed", "segment", &pr, env.now)
		if err := env.svc.TickNow(context.Background(), "main"); err != nil {
			t.Fatalf("TickNow landing cleanup: %v", err)
		}
		waitCtx, cancelWait := context.WithTimeout(context.Background(), testHangTimeout)
		defer cancelWait()
		if err := env.svc.act.WaitIdle(waitCtx); err != nil {
			t.Fatalf("waiting for landing cleanup actions: %v", err)
		}
		if got := env.loadSegment(t, seg.ID); got.State != "landed" {
			t.Errorf("segment state = %q, want landed", got.State)
		}
		if closed := env.gh.closedCheckRequests(); len(closed) == 0 || closed[0] != 88 {
			t.Errorf("CloseCheckRequest calls = %v, want 88", closed)
		}
		if deleted := env.gh.deletedBranchCalls(); len(deleted) == 0 || deleted[0] != seg.Branch {
			t.Errorf("DeleteBranch calls = %v, want %s", deleted, seg.Branch)
		}
		requireNoActorNetworkViolations(t, wrapper, "UpdateRef", "CloseCheckRequest", "DeleteBranch")
	})

	t.Run("capacity refresh", func(t *testing.T) {
		env := newActorNetworkFullEnv(t, func(cfg *Config, _ *fakeGitHub) {
			cfg.SelfHostedLabels = []string{"self-hosted"}
		}, "")
		wrapper := installActorNetworkClient(env, collector)
		env.seedTarget(t, "main", "base-0", nil)
		poller := newCapacityPoller(env.svc, env.svc.arb)
		if err := poller.refreshOnce(context.Background()); err != nil {
			t.Fatalf("capacity refresh: %v", err)
		}
		requireNoActorNetworkViolations(t, wrapper, "Runners", "InProgressJobs")
	})

	collector.requireAllMethods(t)
}
