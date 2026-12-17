package train

import (
	"context"
	"io"
	"log/slog"
	"sync"
	"testing"
	"time"

	"github.com/wangzw/merge-train/internal/github"
	"github.com/wangzw/merge-train/internal/metrics"
)

func newTriggerWALEnv(t *testing.T, configure func(*Config, *fakeGitHub), wrap func(*fakeGitHub) github.Client, logger *slog.Logger, recorder metrics.Recorder) *actorTestEnv {
	t.Helper()
	return newTriggerWALEnvWithRepo(t, "", configure, wrap, logger, recorder)
}

func newTriggerWALEnvWithRepo(t *testing.T, repoRoot string, configure func(*Config, *fakeGitHub), wrap func(*fakeGitHub) github.Client, logger *slog.Logger, recorder metrics.Recorder) *actorTestEnv {
	t.Helper()
	cfg := supportTestConfig()
	base := newFakeGitHub()
	if configure != nil {
		configure(&cfg, base)
	}
	var client github.Client = base
	if wrap != nil {
		client = wrap(base)
	}
	if logger == nil {
		logger = slog.New(slog.NewTextHandler(io.Discard, nil))
	}
	if repoRoot == "" {
		repoRoot = t.TempDir()
	}
	clk := newTestClock(supportTestTime)
	db := newWALStoreTestDB(t)
	svc, err := New(Options{
		Config:   cfg,
		RepoRoot: repoRoot,
		DB:       db,
		Logger:   logger,
		Clock:    clk,
		GitHub:   client,
		Recorder: recorder,
	})
	if err != nil {
		t.Fatalf("creating WAL trigger service: %v", err)
	}
	env := &actorTestEnv{svc: svc, db: db, gh: base, clk: clk, cfg: cfg, repo: svc.repoKey(), now: supportTestTime}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), testHangTimeout)
		defer cancel()
		_ = svc.Stop(ctx)
	})
	return env
}

func updateTriggerTarget(t *testing.T, env *actorTestEnv, target string, mutate func(*targetRow)) targetRow {
	t.Helper()
	row, found, err := env.svc.store.targetByKey(env.db, env.repo, target)
	if err != nil {
		t.Fatalf("loading target %s: %v", target, err)
	}
	if !found {
		row = targetRow{Repo: env.repo, Target: target, ObservedAt: supportTimePtr(env.now), Updated: env.now}
	}
	mutate(&row)
	if row.ObservedAt == nil {
		row.ObservedAt = supportTimePtr(env.now)
	}
	if found {
		err = env.svc.store.updateTarget(env.db, row)
	} else {
		err = env.svc.store.createTarget(env.db, row)
	}
	if err != nil {
		t.Fatalf("saving target %s: %v", target, err)
	}
	return row
}

func insertTriggerSegment(t *testing.T, env *actorTestEnv, row segmentRow) segmentRow {
	t.Helper()
	if row.Repo == "" {
		row.Repo = env.repo
	}
	if row.Target == "" {
		row.Target = "main"
	}
	if row.Kind == "" {
		row.Kind = "segment"
	}
	if row.RequestedBy == "" {
		row.RequestedBy = "tester"
	}
	if row.AcceptedAt.IsZero() {
		row.AcceptedAt = env.now
	}
	if err := env.svc.store.insertSegment(env.db, &row); err != nil {
		t.Fatalf("inserting segment %s: %v", row.Branch, err)
	}
	return row
}

func setTriggerSegmentBase(t *testing.T, env *actorTestEnv, row segmentRow, base string) segmentRow {
	t.Helper()
	row.Base = base
	if err := env.svc.store.updateSegment(env.db, row); err != nil {
		t.Fatalf("updating segment %d base: %v", row.ID, err)
	}
	return row
}

type blockingCheckRunsGitHub struct {
	*fakeGitHub

	mu     sync.Mutex
	before func(ctx context.Context, sha string) error
}

func (f *blockingCheckRunsGitHub) setBefore(fn func(ctx context.Context, sha string) error) {
	f.mu.Lock()
	f.before = fn
	f.mu.Unlock()
}

func (f *blockingCheckRunsGitHub) CheckRuns(ctx context.Context, sha string, filter github.CheckFilter) ([]github.CheckRun, error) {
	f.mu.Lock()
	before := f.before
	f.mu.Unlock()
	if before != nil {
		if err := before(ctx, sha); err != nil {
			return nil, err
		}
	}
	return f.fakeGitHub.CheckRuns(ctx, sha, filter)
}

func gateCheckRunsOnSHA(sha string) (func(context.Context, string) error, func(), <-chan struct{}) {
	entered := make(chan struct{})
	releaseCh := make(chan struct{})
	var enterOnce, releaseOnce sync.Once
	before := func(ctx context.Context, got string) error {
		if got != sha {
			return nil
		}
		enterOnce.Do(func() { close(entered) })
		select {
		case <-releaseCh:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	release := func() { releaseOnce.Do(func() { close(releaseCh) }) }
	return before, release, entered
}

func requireTickEventsWithout(t *testing.T, events []Event, forbidden ...string) {
	t.Helper()
	blocked := make(map[string]bool, len(forbidden))
	for _, item := range forbidden {
		blocked[item] = true
	}
	for _, ev := range events {
		if blocked[ev.Type] {
			t.Errorf("unexpected event %s: %+v", ev.Type, ev)
		}
	}
}

func countTriggerEvents(events []Event, eventType string) int {
	count := 0
	for _, ev := range events {
		if ev.Type == eventType {
			count++
		}
	}
	return count
}

// TestCancelDuringBlockedCheckRunDiscardsObservation checks a canceled segment discards a blocked check-run observation and leaves no run or reservation.
func TestCancelDuringBlockedCheckRunDiscardsObservation(t *testing.T) {
	const limit = 1
	var blocker *blockingCheckRunsGitHub
	env := newTriggerWALEnv(t, func(cfg *Config, gh *fakeGitHub) {
		cfg.MaxConcurrentJobs = intPtr(limit)
		gh.setBranch("main", "head-main")
	}, func(base *fakeGitHub) github.Client {
		blocker = &blockingCheckRunsGitHub{fakeGitHub: base}
		return blocker
	}, nil, nil)
	tickSeedTarget(t, env, "main", "head-main", env.now)
	branch := "train/main/blocked-check"
	seg := tickSeedSegment(t, env, "main", branch, "seg-head", "checking", nil)
	env.gh.setBranch(branch, seg.Head)

	env.svc.arb.UpdateSnapshot(capacitySnapshot{
		SelfHosted:        map[string]runnerCapacity{},
		MaxConcurrentJobs: intPtr(limit),
		PoolConflicts:     map[string]bool{},
		ObservedAt:        env.now,
	})
	env.svc.arb.Submit(segmentCandidate{Target: "main", SegmentID: int(seg.ID), Kind: "segment", AcceptedAt: env.now, Pools: map[string]int{arbiterHostedPool: 1}})
	admissions := env.svc.arb.Admit(env.now)
	if len(admissions) != 1 || !admissions[0].Granted {
		t.Fatalf("initial admission = %+v, want granted", admissions)
	}
	if !env.svc.arb.TracksSegment("main", int(seg.ID)) {
		t.Fatal("reservation missing before tick")
	}

	before, release, entered := gateCheckRunsOnSHA(seg.Head)
	t.Cleanup(release)
	blocker.setBefore(before)
	tickDone := make(chan error, 1)
	go func() { tickDone <- env.svc.TickNow(context.Background(), "main") }()
	select {
	case <-entered:
	case <-time.After(tickReadWait):
		t.Fatal("tick did not block reading check-runs")
	}

	var resp CancelResponse
	runTickReadOperationWithin(t, tickReadWait, release, "Cancel", func() error {
		var err error
		resp, err = env.svc.Cancel(context.Background(), CancelRequest{ID: seg.ID, Reason: "stop", RequestedBy: "ops"})
		return err
	})
	if len(resp.VoidedSegments) != 1 || resp.VoidedSegments[0] != seg.ID {
		t.Fatalf("Cancel voided_segments = %v, want [%d]", resp.VoidedSegments, seg.ID)
	}
	release()
	waitTickNowDone(t, tickDone)
	idleCtx, cancelIdle := context.WithTimeout(context.Background(), testHangTimeout)
	defer cancelIdle()
	if err := env.svc.WaitIdle(idleCtx); err != nil {
		t.Fatalf("WaitIdle after cancel: %v", err)
	}
	requireTickEventsWithout(t, tickEvents(t, env, "main"), "run_started", "run_finished", "segment_passed")
	var runs int64
	if err := env.db.Table("runs").Count(&runs).Error; err != nil {
		t.Fatalf("counting runs: %v", err)
	}
	if runs != 0 {
		t.Errorf("runs rows = %d, want 0", runs)
	}
	if _, ok := arbiterTestReservation(env.svc.arb, "main", int(seg.ID), arbiterHostedPool); ok || env.svc.arb.TracksSegment("main", int(seg.ID)) {
		t.Error("arbiter still tracks canceled segment reservation")
	}
}

// TestRetryReturnsWhileAnotherSegmentCheckRunIsBlocked checks retrying a failed segment does not wait behind another segment's blocked check-run read.
func TestRetryReturnsWhileAnotherSegmentCheckRunIsBlocked(t *testing.T) {
	const limit = 2
	var blocker *blockingCheckRunsGitHub
	var blockedSHA string
	env := newTriggerWALEnv(t, func(cfg *Config, gh *fakeGitHub) {
		cfg.MaxConcurrentJobs = intPtr(limit)
		gh.setBranch("main", "head-main")
	}, func(base *fakeGitHub) github.Client {
		blocker = &blockingCheckRunsGitHub{fakeGitHub: base}
		return blocker
	}, nil, nil)
	tickSeedTarget(t, env, "main", "head-main", env.now)
	env.gh.setRequiredChecks("main", github.RequiredChecks{
		Checks:  []github.RequiredCheck{{Context: "ci", AppID: 9}},
		Sources: []string{"branch_protection"},
	})
	pr1, pr2 := 201, 202
	seg1 := tickSeedSegment(t, env, "main", "train/main/retry-first", "seg-first", "checking", &pr1)
	seg2 := tickSeedSegment(t, env, "main", "train/main/retry-second", "seg-second", "checking", &pr2)
	env.gh.setBranch(seg1.Branch, seg1.Head)
	env.gh.setBranch(seg2.Branch, seg2.Head)
	started := env.now.Add(-2 * time.Minute)
	ended := env.now.Add(-time.Minute)
	env.gh.setCheckRuns(seg1.Head, github.CheckRun{
		ID: 31, Name: "ci", AppID: 9, Status: "completed", Conclusion: "failure",
		CheckSuiteID: 301, HeadSHA: seg1.Head, StartedAt: started, CompletedAt: ended,
		DetailsURL: "https://example.test/checks/31",
	})
	env.gh.setCheckRuns(seg2.Head, github.CheckRun{
		ID: 32, Name: "ci", AppID: 9, Status: "in_progress",
		CheckSuiteID: 302, HeadSHA: seg2.Head, StartedAt: started,
	})
	env.gh.setWorkflowRuns(
		github.WorkflowRun{
			ID: 401, Name: "ci", Event: "pull_request", Status: "completed", Conclusion: "failure",
			HeadSHA: seg1.Head, CheckSuiteID: 301, RunAttempt: 1, URL: "https://example.test/runs/401",
			PullRequests: []int{pr1},
		},
		github.WorkflowRun{
			ID: 402, Name: "ci", Event: "pull_request", Status: "in_progress",
			HeadSHA: seg2.Head, CheckSuiteID: 302, RunAttempt: 1, URL: "https://example.test/runs/402",
			PullRequests: []int{pr2},
		},
	)
	env.gh.setJobs(401, github.Job{ID: 71, RunID: 401, Name: "ci", Status: "completed", Conclusion: "failure", URL: "https://example.test/jobs/71", Labels: []string{"ubuntu-latest"}})
	env.gh.setJobs(402, github.Job{ID: 72, RunID: 402, Name: "ci", Status: "in_progress", Labels: []string{"ubuntu-latest"}})
	env.gh.setJobLog(71, "--- FAIL: TestFirst\n")

	env.svc.arb.UpdateSnapshot(capacitySnapshot{
		SelfHosted:        map[string]runnerCapacity{},
		MaxConcurrentJobs: intPtr(limit),
		PoolConflicts:     map[string]bool{},
		ObservedAt:        env.now,
	})
	for _, seg := range []segmentRow{seg1, seg2} {
		env.svc.arb.Submit(segmentCandidate{Target: "main", SegmentID: int(seg.ID), Kind: "segment", AcceptedAt: env.now, Pools: map[string]int{arbiterHostedPool: 1}})
	}
	if admissions := env.svc.arb.Admit(env.now); len(admissions) != 2 {
		t.Fatalf("initial admissions = %+v, want two", admissions)
	}

	blockedSHA = seg2.Head
	before, release, entered := gateCheckRunsOnSHA(blockedSHA)
	t.Cleanup(release)
	blocker.setBefore(before)
	tickDone := make(chan error, 1)
	go func() { tickDone <- env.svc.TickNow(context.Background(), "main") }()
	select {
	case <-entered:
	case <-time.After(tickReadWait):
		t.Fatal("tick did not block reading the second segment check-runs")
	}
	if got := tickReadLoadSegment(t, env, seg1.ID); got.State != "failed" {
		t.Fatalf("first segment state before Retry = %q, want failed", got.State)
	}

	var retryResp RetryResponse
	runTickReadOperationWithin(t, tickReadWait, release, "Retry", func() error {
		var err error
		retryResp, err = env.svc.Retry(context.Background(), RetryRequest{ID: seg1.ID, RequestedBy: "ops"})
		return err
	})
	if retryResp.State != "checking" {
		t.Fatalf("Retry state = %q, want checking", retryResp.State)
	}
	if got := tickReadLoadSegment(t, env, seg1.ID); got.State != "checking" || got.FailedAt != nil {
		t.Fatalf("first segment after Retry = %+v, want checking without failed_at", got)
	}
	if reservation, ok := arbiterTestReservation(env.svc.arb, "main", int(seg1.ID), arbiterHostedPool); !ok || reservation.State != arbiterPendingState {
		t.Fatalf("reservation after Retry = %+v ok=%v, want pending", reservation, ok)
	}

	release()
	waitTickNowDone(t, tickDone)
	idleCtx, cancelIdle := context.WithTimeout(context.Background(), testHangTimeout)
	defer cancelIdle()
	if err := env.svc.WaitIdle(idleCtx); err != nil {
		t.Fatalf("WaitIdle: %v", err)
	}
	if got := tickReadLoadSegment(t, env, seg1.ID); got.State != "checking" || got.FailedAt != nil {
		t.Fatalf("first segment after tick settled = %+v, want checking without failed_at", got)
	}
	if reservation, ok := arbiterTestReservation(env.svc.arb, "main", int(seg1.ID), arbiterHostedPool); !ok || reservation.State != arbiterPendingState {
		t.Fatalf("reservation after tick settled = %+v ok=%v, want pending", reservation, ok)
	}
	if got := countTriggerEvents(tickEvents(t, env, "main"), "segment_failed"); got != 1 {
		t.Errorf("segment_failed events = %d, want 1", got)
	}
}

// TestPassedSegmentBlockedAtBranchHeadDoesNotLandWhenPausedOrCanceled checks pausing or canceling a passed segment during its blocked branch head read prevents the landing push.
func TestPassedSegmentBlockedAtBranchHeadDoesNotLandWhenPausedOrCanceled(t *testing.T) {
	for _, tc := range []struct{ name string }{{name: "pause"}, {name: "cancel"}} {
		t.Run(tc.name, func(t *testing.T) {
			env := newTriggerWALEnv(t, func(_ *Config, gh *fakeGitHub) {
				gh.setBranch("main", "base-9")
			}, nil, nil, nil)
			tickSeedTarget(t, env, "main", "base-9", env.now)
			branch := "train/main/passed-blocked-" + tc.name
			seg := tickSeedSegment(t, env, "main", branch, "head-9", "passed", nil)
			seg = setTriggerSegmentBase(t, env, seg, "base-9")
			env.gh.setBranch(branch, seg.Head)

			entered := make(chan struct{})
			releaseCh := make(chan struct{})
			var once sync.Once
			release := func() { once.Do(func() { close(releaseCh) }) }
			t.Cleanup(release)
			env.gh.setBranchHook(func(ctx context.Context, called string) (string, error, bool) {
				if called != branch {
					return "", nil, false
				}
				select {
				case <-entered:
				default:
					close(entered)
				}
				select {
				case <-releaseCh:
					return seg.Head, nil, true
				case <-ctx.Done():
					return "", ctx.Err(), true
				}
			})
			tickDone := make(chan error, 1)
			go func() { tickDone <- env.svc.TickNow(context.Background(), "main") }()
			select {
			case <-entered:
			case <-time.After(tickReadWait):
				t.Fatal("tick did not block reading segment branch head")
			}

			runTickReadOperationWithin(t, tickReadWait, release, tc.name, func() error {
				if tc.name == "pause" {
					resp, err := env.svc.Pause(context.Background(), PauseRequest{Target: "main", Reason: "hold", RequestedBy: "ops"})
					if err != nil {
						return err
					}
					if resp.State != "paused" {
						t.Fatalf("Pause state = %q, want paused", resp.State)
					}
					return nil
				}
				resp, err := env.svc.Cancel(context.Background(), CancelRequest{ID: seg.ID, Reason: "stop", RequestedBy: "ops"})
				if err != nil {
					return err
				}
				if len(resp.VoidedSegments) != 1 || resp.VoidedSegments[0] != seg.ID {
					t.Fatalf("Cancel voided_segments = %v, want [%d]", resp.VoidedSegments, seg.ID)
				}
				return nil
			})
			release()
			waitTickNowDone(t, tickDone)
			if calls := env.gh.updatedRefCalls(); len(calls) != 0 {
				t.Errorf("UpdateRef calls = %+v, want none", calls)
			}
		})
	}
}

// TestBranchChangeDuringBlockedLastSegmentReadVoidsAppendedSegment checks tick commit re-reads open segments and rolls next_base back to the prior segment or target head.
func TestBranchChangeDuringBlockedLastSegmentReadVoidsAppendedSegment(t *testing.T) {
	runCase := func(t *testing.T, withPrevious bool) {
		fixture := newSubmitGitFixture(t)
		base := fixture.base
		var prevHead, seg1Head, seg2Head string
		var prevBranch string
		if withPrevious {
			prevBranch = "train/main/row10-prev"
			prevHead = fixture.CommitBranch(base, prevBranch, "row10-prev")
			seg1Head = fixture.CommitBranch(prevHead, "train/main/row10-first", "row10-first")
			seg2Head = fixture.CommitBranch(seg1Head, "train/main/row10-second", "row10-second")
		} else {
			seg1Head = fixture.CommitBranch(base, "train/main/row10-first", "row10-first")
			seg2Head = fixture.CommitBranch(seg1Head, "train/main/row10-second", "row10-second")
		}
		project := fixture.CloneProject()
		branch1 := "train/main/row10-first"
		branch2 := "train/main/row10-second"
		blockedHead := "changed-head-row10"

		env := newTriggerWALEnvWithRepo(t, project, func(cfg *Config, gh *fakeGitHub) {
			gh.setBranch("main", base)
			gh.setBranch(branch2, seg2Head)
			if withPrevious {
				gh.setBranch(prevBranch, prevHead)
			}
		}, nil, nil, nil)
		target := tickSeedTarget(t, env, "main", base, env.now)
		target.NextBase = seg1Head
		if err := env.svc.store.updateTarget(env.db, target); err != nil {
			t.Fatalf("updating target next_base: %v", err)
		}
		var prev segmentRow
		if withPrevious {
			prev = insertTriggerSegment(t, env, segmentRow{Target: "main", Branch: prevBranch, Base: base, Head: prevHead, State: "accepted"})
		}
		seg1 := insertTriggerSegment(t, env, segmentRow{Target: "main", Branch: branch1, Base: func() string {
			if withPrevious {
				return prevHead
			}
			return base
		}(), Head: seg1Head, State: "accepted"})

		entered := make(chan struct{})
		releaseCh := make(chan struct{})
		var once sync.Once
		release := func() { once.Do(func() { close(releaseCh) }) }
		t.Cleanup(release)
		env.gh.setBranchHook(func(ctx context.Context, called string) (string, error, bool) {
			if called != branch1 {
				return "", nil, false
			}
			select {
			case <-entered:
			default:
				close(entered)
			}
			select {
			case <-releaseCh:
				return blockedHead, nil, true
			case <-ctx.Done():
				return "", ctx.Err(), true
			}
		})
		tickDone := make(chan error, 1)
		go func() { tickDone <- env.svc.TickNow(context.Background(), "main") }()
		select {
		case <-entered:
		case <-time.After(tickReadWait):
			t.Fatal("tick did not block reading the segment branch head")
		}

		var submitted SubmitResponse
		runTickReadOperationWithin(t, tickReadWait, release, "Submit", func() error {
			var err error
			submitted, err = env.svc.Submit(context.Background(), SubmitRequest{
				Target:      "main",
				Branch:      branch2,
				Head:        seg2Head,
				Base:        seg1Head,
				Tag:         "row10",
				RequestedBy: "ops",
			})
			return err
		})
		if submitted.SegmentID <= 0 || submitted.State != "accepted" {
			t.Fatalf("Submit response = %+v, want accepted", submitted)
		}
		release()
		waitTickNowDone(t, tickDone)
		idleCtx, cancelIdle := context.WithTimeout(context.Background(), testHangTimeout)
		defer cancelIdle()
		if err := env.svc.WaitIdle(idleCtx); err != nil {
			t.Fatalf("WaitIdle: %v", err)
		}

		if withPrevious {
			if got := tickReadLoadSegment(t, env, prev.ID); got.State != "accepted" && got.State != "checking" {
				t.Errorf("previous segment state = %q, want accepted or checking", got.State)
			}
		}
		if got := tickReadLoadSegment(t, env, seg1.ID); got.State != "voided" {
			t.Errorf("blocked segment state = %q, want voided", got.State)
		}
		appended := tickReadLoadSegment(t, env, submitted.SegmentID)
		if appended.State != "voided" {
			t.Errorf("appended segment state = %q, want voided", appended.State)
		}
		var branchChanged, superseded bool
		for _, ev := range tickEvents(t, env, "main") {
			if ev.Type != "segment_voided" {
				continue
			}
			if ev.SegmentID == seg1.ID && ev.Reason == "branch_changed" {
				branchChanged = true
			}
			if ev.SegmentID == submitted.SegmentID && ev.Reason == "superseded" {
				superseded = true
			}
		}
		if !branchChanged || !superseded {
			t.Errorf("segment_voided reasons missing branch_changed=%v superseded=%v", branchChanged, superseded)
		}
		row := syncTestLoadTarget(t, env, "main")
		wantNext := base
		if withPrevious {
			wantNext = prevHead
		}
		if row.NextBase != wantNext {
			t.Errorf("target next_base = %q, want %q", row.NextBase, wantNext)
		}
	}
	t.Run("rolls back to previous segment head", func(t *testing.T) { runCase(t, true) })
	t.Run("rolls back to target head", func(t *testing.T) { runCase(t, false) })
}

func intPtr(value int) *int {
	return &value
}
