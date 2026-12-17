package train

import (
	"context"
	"errors"
	"math"
	"sync"
	"testing"
	"time"

	"github.com/wangzw/merge-train/internal/github"
	"github.com/wangzw/merge-train/internal/metrics"
)

// TestSecondTickWaitsForWorkLockBeforeReadingTargetHead checks a second round waits for the first round to finish before reading the target head, so a landing is not repeated or misclassified as external.
func TestSecondTickWaitsForWorkLockBeforeReadingTargetHead(t *testing.T) {
	env := newTriggerWALEnv(t, func(_ *Config, gh *fakeGitHub) {
		gh.setBranch("main", "base-11")
	}, nil, nil, nil)
	tickSeedTarget(t, env, "main", "base-11", env.now)
	branch := "train/main/row11"
	seg := tickSeedSegment(t, env, "main", branch, "head-11", "passed", nil)
	seg = setTriggerSegmentBase(t, env, seg, "base-11")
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

	firstDone := make(chan error, 1)
	go func() { firstDone <- env.svc.TickNow(context.Background(), "main") }()
	select {
	case <-entered:
	case <-time.After(tickReadWait):
		t.Fatal("first tick did not block reading the segment branch head")
	}
	if calls := env.gh.branchHeadCallCount("main"); calls != 1 {
		t.Fatalf("target head reads before second tick = %d, want 1", calls)
	}
	env.gh.setBranch("main", seg.Head)

	secondDone := make(chan error, 1)
	go func() { secondDone <- env.svc.TickNow(context.Background(), "main") }()
	waitForWorkLockWaiter(t, env.svc, "main", 1)
	time.Sleep(200 * time.Millisecond)
	if calls := env.gh.branchHeadCallCount("main"); calls != 1 {
		t.Fatalf("second tick read the target head while the first held the work lock: calls = %d, want 1", calls)
	}
	release()
	select {
	case err := <-firstDone:
		if err != nil {
			t.Fatalf("first TickNow: %v", err)
		}
	case <-time.After(testHangTimeout):
		t.Fatal("first TickNow did not finish")
	}
	select {
	case err := <-secondDone:
		if err != nil {
			t.Fatalf("second TickNow: %v", err)
		}
	case <-time.After(testHangTimeout):
		t.Fatal("second TickNow did not finish")
	}
	idleCtx, cancelIdle := context.WithTimeout(context.Background(), testHangTimeout)
	defer cancelIdle()
	if err := env.svc.WaitIdle(idleCtx); err != nil {
		t.Fatalf("WaitIdle: %v", err)
	}
	events := tickEvents(t, env, "main")
	if got := countTriggerEvents(events, "segment_landed"); got != 1 {
		t.Errorf("segment_landed events = %d, want 1; events = %+v", got, events)
	}
	if got := countTriggerEvents(events, "target_changed_externally"); got != 0 {
		t.Errorf("target_changed_externally events = %d, want 0; events = %+v", got, events)
	}
	row := syncTestLoadTarget(t, env, "main")
	if row.TargetHead != seg.Head || row.LastLandedHead != seg.Head || row.NextBase != seg.Head {
		t.Errorf("target after landing = %+v, want head %s", row, seg.Head)
	}
}

// TestSyncDuringTargetMissingCleanupUsesNewActor checks train.sync waiting on the work lock resolves against the target row after a target-missing round and uses the replacement actor.
func TestSyncDuringTargetMissingCleanupUsesNewActor(t *testing.T) {
	runCase := func(t *testing.T, restore bool) {
		env := newTriggerWALEnv(t, func(_ *Config, gh *fakeGitHub) {
			gh.setBranch("main", "old-head")
		}, nil, nil, nil)
		tickSeedTarget(t, env, "main", "old-head", env.now)
		oldActor, err := env.svc.ensureActor("main")
		if err != nil {
			t.Fatalf("ensuring old actor: %v", err)
		}

		entered := make(chan struct{})
		releaseCh := make(chan struct{})
		var enterOnce, releaseOnce sync.Once
		release := func() { releaseOnce.Do(func() { close(releaseCh) }) }
		t.Cleanup(release)
		env.gh.setBranchHook(func(ctx context.Context, called string) (string, error, bool) {
			if called != "main" {
				return "", nil, false
			}
			first := false
			enterOnce.Do(func() { first = true; close(entered) })
			if !first {
				return "", nil, false
			}
			select {
			case <-releaseCh:
			case <-ctx.Done():
				return "", ctx.Err(), true
			}
			return "", &github.Error{Kind: github.NotFound, Status: 404, Message: "not found"}, true
		})

		var recoverMu sync.Mutex
		var recovered *targetActor
		var recoverErr error
		hook := &recordingTargetMissingHook{}
		if restore {
			hook.callback = func(ctx context.Context, a *targetActor, st *tickState, outcome voidOutcome) error {
				env.gh.setBranch("main", "back-head")
				recoverCtx, cancel := context.WithTimeout(context.Background(), tickReadWait)
				defer cancel()
				actor, perr := env.svc.actorFor(recoverCtx, "main", targetAutoRegister)
				recoverMu.Lock()
				recovered = actor
				recoverErr = nil
				if perr != nil {
					recoverErr = perr
				}
				recoverMu.Unlock()
				return nil
			}
		}
		env.svc.targetMissingHook = hook

		firstDone := make(chan error, 1)
		go func() { firstDone <- env.svc.TickNow(context.Background(), "main") }()
		select {
		case <-entered:
		case <-time.After(tickReadWait):
			t.Fatal("first tick did not start reading target head")
		}
		type syncOutcome struct {
			resp SyncResponse
			err  error
		}
		syncDone := make(chan syncOutcome, 1)
		go func() {
			resp, err := env.svc.Sync(context.Background(), SyncRequest{Target: "main"})
			syncDone <- syncOutcome{resp: resp, err: err}
		}()
		waitForWorkLockWaiter(t, env.svc, "main", 1)
		release()

		select {
		case err := <-firstDone:
			if err != nil {
				t.Fatalf("first TickNow: %v", err)
			}
		case <-time.After(testHangTimeout):
			t.Fatal("first TickNow did not finish")
		}
		var outcome syncOutcome
		select {
		case outcome = <-syncDone:
		case <-time.After(testHangTimeout):
			t.Fatal("Sync did not finish")
		}

		if restore {
			if outcome.err != nil {
				t.Fatalf("Sync error = %v, want 200", outcome.err)
			}
			recoverMu.Lock()
			rec := recovered
			recErr := recoverErr
			recoverMu.Unlock()
			if recErr != nil || rec == nil || rec == oldActor {
				t.Fatalf("recovery actor nil=%v same=%v err=%v, want distinct live actor", rec == nil, rec == oldActor, recErr)
			}
			if calls := env.gh.branchHeadCallCount("main"); calls != 3 {
				t.Errorf("target head reads = %d, want 3 (first tick, re-registration, replacement tick)", calls)
			}
		} else {
			if outcome.err == nil {
				t.Fatalf("Sync succeeded with %+v, want 404 target branch does not exist", outcome.resp)
			}
			code, status, _ := problemCode(t, outcome.err)
			if code != "urn:merge-train:not-found" || status != 404 {
				t.Errorf("Sync problem = %s/%d, want not-found/404", code, status)
			}
			if calls := env.gh.branchHeadCallCount("main"); calls != 1 {
				t.Errorf("target head reads = %d, want 1 (no GitHub read after target missing)", calls)
			}
		}
	}
	t.Run("restored", func(t *testing.T) { runCase(t, true) })
	t.Run("not restored", func(t *testing.T) { runCase(t, false) })
}

// TestCapacityPollSkipsBlockedTickAndExpiredReservationIsReconciledLater checks a capacity poll returns while the target tick is blocked and leaves the expired reservation for the next tick.
func TestCapacityPollSkipsBlockedTickAndExpiredReservationIsReconciledLater(t *testing.T) {
	limit := 1
	env := newTriggerWALEnv(t, func(cfg *Config, gh *fakeGitHub) {
		cfg.PollInterval = time.Minute
		cfg.MaxConcurrentJobs = intPtr(limit)
		gh.setBranch("main", "head-0")
		gh.setRunnerStatus(github.RunnerStatus{Total: 2, ByLabel: map[string]github.LabelCount{"linux": {Online: 2, Busy: 0}}})
		gh.setInProgressJobs(0)
	}, nil, nil, nil)
	tickSeedTarget(t, env, "main", "head-0", env.now)
	seg := tickSeedSegment(t, env, "main", "train/main/row13", "seg-13", "checking", nil)
	env.gh.setBranch(seg.Branch, seg.Head)
	env.gh.setRequiredChecks("main", github.RequiredChecks{
		Checks:  []github.RequiredCheck{{Context: "ci", AppID: 9}},
		Sources: []string{"branch_protection"},
	})
	env.gh.setCheckRuns(seg.Head, github.CheckRun{
		ID: 41, Name: "ci", AppID: 9, Status: "in_progress",
		CheckSuiteID: 501, HeadSHA: seg.Head, StartedAt: env.now,
	})

	env.svc.arb.UpdateSnapshot(capacitySnapshot{
		SelfHosted:        map[string]runnerCapacity{"linux": {Online: 2, Busy: 0}},
		MaxConcurrentJobs: intPtr(limit),
		PoolConflicts:     map[string]bool{},
		ObservedAt:        env.now,
	})
	env.svc.arb.Submit(segmentCandidate{Target: "main", SegmentID: int(seg.ID), Kind: "segment", AcceptedAt: env.now, Pools: map[string]int{arbiterHostedPool: 1}})
	if admissions := env.svc.arb.Admit(env.now); len(admissions) != 1 || !admissions[0].Granted {
		t.Fatalf("initial admission = %+v, want granted", admissions)
	}
	if _, ok := arbiterTestReservation(env.svc.arb, "main", int(seg.ID), arbiterHostedPool); !ok {
		t.Fatal("reservation missing before expiry")
	}
	env.clk.Advance(4 * time.Minute)

	entered := make(chan struct{})
	releaseCh := make(chan struct{})
	var once sync.Once
	release := func() { once.Do(func() { close(releaseCh) }) }
	t.Cleanup(release)
	env.gh.setBranchHook(func(ctx context.Context, called string) (string, error, bool) {
		if called != "main" {
			return "", nil, false
		}
		select {
		case <-entered:
		default:
			close(entered)
		}
		select {
		case <-releaseCh:
			return "head-0", nil, true
		case <-ctx.Done():
			return "", ctx.Err(), true
		}
	})
	tickDone := make(chan error, 1)
	go func() { tickDone <- env.svc.TickNow(context.Background(), "main") }()
	select {
	case <-entered:
	case <-time.After(tickReadWait):
		t.Fatal("tick did not block reading target head")
	}
	poller, ok := env.svc.extensions[2].(*capacityPoller)
	if !ok {
		t.Fatalf("extensions[2] = %T, want *capacityPoller", env.svc.extensions[2])
	}
	var pollErr error
	runTickReadOperationWithin(t, tickReadWait, release, "capacity poll", func() error {
		pollErr = poller.refreshOnce(context.Background())
		return pollErr
	})
	if pollErr != nil {
		t.Fatalf("capacity poll error = %v, want nil", pollErr)
	}
	reservation, ok := arbiterTestReservation(env.svc.arb, "main", int(seg.ID), arbiterHostedPool)
	if !ok || !reservation.Expired {
		t.Fatalf("reservation after skipped poll = %+v ok=%v, want Expired", reservation, ok)
	}
	release()
	waitTickNowDone(t, tickDone)
	if err := env.svc.TickNow(context.Background(), "main"); err != nil {
		t.Fatalf("follow-up TickNow: %v", err)
	}
	reservation, ok = arbiterTestReservation(env.svc.arb, "main", int(seg.ID), arbiterHostedPool)
	if !ok || reservation.Expired || !reservation.CreatedAt.Equal(env.now.Add(4*time.Minute)) {
		t.Fatalf("reservation after reconcile = %+v ok=%v, want refreshed unexpired reservation", reservation, ok)
	}
}

// TestTickNowContextEndDoesNotStopRunningTick checks canceling TickNow's context returns early while WaitIdle still waits for the running tick.
func TestTickNowContextEndDoesNotStopRunningTick(t *testing.T) {
	env := newTriggerWALEnv(t, func(_ *Config, gh *fakeGitHub) {
		gh.setBranch("main", "head-15")
	}, nil, nil, nil)
	tickSeedTarget(t, env, "main", "head-15", env.now)

	entered := make(chan struct{})
	releaseCh := make(chan struct{})
	var once sync.Once
	release := func() { once.Do(func() { close(releaseCh) }) }
	t.Cleanup(release)
	env.gh.setBranchHook(func(ctx context.Context, called string) (string, error, bool) {
		if called != "main" {
			return "", nil, false
		}
		select {
		case <-entered:
		default:
			close(entered)
		}
		select {
		case <-releaseCh:
			return "head-15", nil, true
		case <-ctx.Done():
			return "", ctx.Err(), true
		}
	})
	waitCtx, cancelWait := context.WithCancel(context.Background())
	tickDone := make(chan error, 1)
	go func() { tickDone <- env.svc.TickNow(waitCtx, "main") }()
	select {
	case <-entered:
	case <-time.After(tickReadWait):
		t.Fatal("tick did not start")
	}
	cancelWait()
	select {
	case err := <-tickDone:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("TickNow error = %v, want context canceled", err)
		}
	case <-time.After(tickReadWait):
		t.Fatal("TickNow did not return after its context ended")
	}
	idleCtx, cancelIdle := context.WithTimeout(context.Background(), 100*time.Millisecond)
	err := env.svc.WaitIdle(idleCtx)
	cancelIdle()
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("WaitIdle while tick still running = %v, want deadline exceeded", err)
	}
	release()
	finalCtx, cancelFinal := context.WithTimeout(context.Background(), testHangTimeout)
	defer cancelFinal()
	if err := env.svc.WaitIdle(finalCtx); err != nil {
		t.Fatalf("WaitIdle after release: %v", err)
	}
}

type triggerDurationRecorder struct {
	mu      sync.Mutex
	samples []float64
}

func (r *triggerDurationRecorder) RecordHistogram(name string, labels metrics.Labels, seconds float64) {
	if name != tickDurationMetricName || labels["target"] != "main" {
		return
	}
	r.mu.Lock()
	r.samples = append(r.samples, seconds)
	r.mu.Unlock()
}

func (r *triggerDurationRecorder) snapshot() []float64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]float64(nil), r.samples...)
}

// TestTickDurationExcludesWorkLockWait checks the first round's duration covers its blocked run and the waiting second round records a zero duration.
func TestTickDurationExcludesWorkLockWait(t *testing.T) {
	recorder := &triggerDurationRecorder{}
	env := newTriggerWALEnv(t, func(_ *Config, gh *fakeGitHub) {
		gh.setBranch("main", "head-16")
	}, nil, nil, recorder)
	tickSeedTarget(t, env, "main", "head-16", env.now)

	entered := make(chan struct{})
	releaseCh := make(chan struct{})
	var once sync.Once
	release := func() { once.Do(func() { close(releaseCh) }) }
	t.Cleanup(release)
	var callsMu sync.Mutex
	calls := 0
	env.gh.setBranchHook(func(ctx context.Context, called string) (string, error, bool) {
		if called != "main" {
			return "", nil, false
		}
		callsMu.Lock()
		calls++
		n := calls
		callsMu.Unlock()
		if n == 1 {
			close(entered)
			select {
			case <-releaseCh:
			case <-ctx.Done():
				return "", ctx.Err(), true
			}
		}
		return "head-16", nil, true
	})
	firstDone := make(chan error, 1)
	go func() { firstDone <- env.svc.TickNow(context.Background(), "main") }()
	select {
	case <-entered:
	case <-time.After(tickReadWait):
		t.Fatal("first tick did not block")
	}
	secondDone := make(chan error, 1)
	go func() { secondDone <- env.svc.TickNow(context.Background(), "main") }()
	waitForWorkLockWaiter(t, env.svc, "main", 1)
	env.clk.Advance(10 * time.Second)
	release()
	select {
	case err := <-firstDone:
		if err != nil {
			t.Fatalf("first TickNow: %v", err)
		}
	case <-time.After(testHangTimeout):
		t.Fatal("first TickNow did not finish")
	}
	select {
	case err := <-secondDone:
		if err != nil {
			t.Fatalf("second TickNow: %v", err)
		}
	case <-time.After(testHangTimeout):
		t.Fatal("second TickNow did not finish")
	}
	samples := recorder.snapshot()
	if len(samples) != 2 {
		t.Fatalf("tick duration samples = %v, want 2", samples)
	}
	if math.Abs(samples[0]-10) > 1e-6 {
		t.Errorf("first tick duration = %v, want 10s", samples[0])
	}
	if math.Abs(samples[1]) > 1e-6 {
		t.Errorf("second tick duration = %v, want 0s (lock wait excluded)", samples[1])
	}
}

// TestPauseReturnsWhileUnknownLandingCompareCommitsBlocked checks pausing a target does not wait behind a blocked CompareCommits ancestry check.
func TestPauseReturnsWhileUnknownLandingCompareCommitsBlocked(t *testing.T) {
	env := newLandingTestEnv(t, nil)
	env.gh.setBranch("main", "external-head")
	env.seedTarget(t, "main", "external-head", func(row *targetRow) {
		row.LastLandedHead = "base-0"
		row.NextBase = "seg-head"
	})
	seg := env.seedSegment(t, "main", "train/main/row17", "base-0", "seg-head", "passed", "segment", nil, env.now)
	env.gh.setBranch(seg.Branch, seg.Head)
	landingEnqueueLandAction(t, env, seg)

	entered := make(chan struct{})
	releaseCh := make(chan struct{})
	var once sync.Once
	release := func() { once.Do(func() { close(releaseCh) }) }
	t.Cleanup(release)
	env.gh.setCompareFn(func(base, head string) (github.CommitRelation, error) {
		select {
		case <-entered:
		default:
			close(entered)
		}
		<-releaseCh
		return github.CommitDiverged, nil
	})
	tickDone := make(chan error, 1)
	go func() { tickDone <- env.svc.TickNow(context.Background(), "main") }()
	select {
	case <-entered:
	case <-time.After(tickReadWait):
		t.Fatal("tick did not block in CompareCommits")
	}
	var pauseResp PauseResponse
	runTickReadOperationWithin(t, tickReadWait, release, "Pause", func() error {
		var err error
		pauseResp, err = env.svc.Pause(context.Background(), PauseRequest{Target: "main", Reason: "hold", RequestedBy: "ops"})
		return err
	})
	if pauseResp.State != "paused" {
		t.Fatalf("Pause state = %q, want paused", pauseResp.State)
	}
	release()
	waitTickNowDone(t, tickDone)
	if got := env.loadSegment(t, seg.ID); got.State != "voided" {
		t.Errorf("segment after ancestor-diverged external change = %q, want voided", got.State)
	}
	if target := env.loadTarget(t, "main"); target.TargetHead != "external-head" {
		t.Errorf("target head = %q, want external-head", target.TargetHead)
	}
}
