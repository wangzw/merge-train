package train

import (
	"context"
	"log/slog"
	"net/http"
	"sync"
	"testing"
	"time"

	"github.com/wangzw/merge-train/internal/github"
	"github.com/wangzw/merge-train/internal/problem"
)

func triggerReservationCount(arb *arbiter) int {
	if arb == nil {
		return 0
	}
	arb.mu.Lock()
	defer arb.mu.Unlock()
	return len(arb.reservations)
}

func TestTickTargetMissingStaleNotFoundDoesNotOverwriteConcurrentUpdate(t *testing.T) {
	t.Run("concurrent submit", func(t *testing.T) {
		fixture := newSubmitGitFixture(t)
		branch := "train/main/stale-missing"
		head := fixture.CommitBranch(fixture.base, branch, "stale")
		project := fixture.CloneProject()
		env := newTriggerWALEnvWithRepo(t, project, func(_ *Config, gh *fakeGitHub) {
			gh.setBranch("main", fixture.base)
			gh.setBranch(branch, head)
		}, nil, nil, nil)
		tickSeedTarget(t, env, "main", fixture.base, env.now)

		entered := make(chan struct{})
		releaseCh := make(chan struct{})
		var (
			callsMu   sync.Mutex
			calls     int
			enterOnce sync.Once
			release   sync.Once
		)
		unblock := func() { release.Do(func() { close(releaseCh) }) }
		t.Cleanup(unblock)
		env.gh.setBranchHook(func(ctx context.Context, called string) (string, error, bool) {
			if called != "main" {
				return "", nil, false
			}
			callsMu.Lock()
			calls++
			n := calls
			callsMu.Unlock()
			if n == 1 {
				enterOnce.Do(func() { close(entered) })
				select {
				case <-releaseCh:
				case <-ctx.Done():
					return "", ctx.Err(), true
				}
				return "", &github.Error{Kind: github.NotFound, Status: 404, Message: "not found"}, true
			}
			return fixture.base, nil, true
		})

		tickDone := make(chan error, 1)
		go func() { tickDone <- env.svc.TickNow(context.Background(), "main") }()
		select {
		case <-entered:
		case <-time.After(tickReadWait):
			t.Fatal("tick did not start reading target head")
		}

		submitDone := make(chan submitAsyncOutcome, 1)
		go func() {
			resp, err := env.svc.Submit(context.Background(), SubmitRequest{
				Target: "main", Branch: branch, Head: head, Base: fixture.base, RequestedBy: "dev",
			})
			submitDone <- submitAsyncOutcome{resp: resp, err: err}
		}()
		outcome := awaitSubmit(t, submitDone, "submit during stale target-missing read")
		if outcome.err != nil {
			unblock()
			t.Fatalf("Submit: %v", outcome.err)
		}
		if outcome.resp.State != "accepted" {
			unblock()
			t.Fatalf("Submit state = %q, want accepted", outcome.resp.State)
		}
		unblock()
		waitTickNowDone(t, tickDone)

		seg := tickReadLoadSegment(t, env, outcome.resp.SegmentID)
		if seg.State != "accepted" {
			t.Errorf("segment state = %q, want accepted", seg.State)
		}
		targetRow := syncTestLoadTarget(t, env, "main")
		if targetRow.InvalidAt != nil {
			t.Errorf("target invalid_at = %v, want nil", targetRow.InvalidAt)
		}
		if targetRow.NextBase != head {
			t.Errorf("target next_base = %q, want %q", targetRow.NextBase, head)
		}
		for _, event := range tickEvents(t, env, "main") {
			if event.Type == "target_missing" || event.Type == "segment_voided" {
				t.Errorf("unexpected stale target-missing event: %+v", event)
			}
		}
		actor, ok := env.svc.actorByTarget("main")
		if !ok || actor == nil || actor.isStopping() {
			t.Fatalf("actor after stale target-missing = ok=%v actor=%p, want live actor", ok, actor)
		}
		if err := env.svc.TickNow(context.Background(), "main"); err != nil {
			t.Fatalf("follow-up TickNow: %v", err)
		}
	})

	t.Run("concurrent baseline registration", func(t *testing.T) {
		env := newTriggerWALEnv(t, func(_ *Config, _ *fakeGitHub) {}, nil, nil, nil)
		updateTriggerTarget(t, env, "main", func(row *targetRow) {
			row.TargetHead = ""
			row.NextBase = ""
			row.LastLandedHead = ""
			row.InvalidAt = nil
		})

		entered := make(chan struct{})
		releaseCh := make(chan struct{})
		var (
			callsMu   sync.Mutex
			calls     int
			enterOnce sync.Once
			release   sync.Once
		)
		unblock := func() { release.Do(func() { close(releaseCh) }) }
		t.Cleanup(unblock)
		env.gh.setBranchHook(func(ctx context.Context, called string) (string, error, bool) {
			if called != "main" {
				return "", nil, false
			}
			callsMu.Lock()
			calls++
			n := calls
			callsMu.Unlock()
			if n == 1 {
				enterOnce.Do(func() { close(entered) })
				select {
				case <-releaseCh:
				case <-ctx.Done():
					return "", ctx.Err(), true
				}
				return "", &github.Error{Kind: github.NotFound, Status: 404, Message: "not found"}, true
			}
			return "recovered-head", nil, true
		})

		type registerOutcome struct {
			actor *targetActor
			err   *problem.Error
		}
		registerDone := make(chan registerOutcome, 1)
		tickDone := make(chan error, 1)
		go func() { tickDone <- env.svc.TickNow(context.Background(), "main") }()
		select {
		case <-entered:
		case <-time.After(tickReadWait):
			t.Fatal("tick did not start reading target head")
		}
		go func() {
			actor, perr := env.svc.actorFor(context.Background(), "main", targetAutoRegister)
			registerDone <- registerOutcome{actor: actor, err: perr}
		}()
		var registered registerOutcome
		select {
		case registered = <-registerDone:
		case <-time.After(testHangTimeout):
			t.Fatalf("actorFor did not finish")
		}
		unblock()
		waitTickNowDone(t, tickDone)
		if registered.err != nil {
			t.Fatalf("actorFor: %+v", registered.err)
		}
		if registered.actor == nil {
			t.Fatal("actorFor returned nil actor")
		}
		targetRow := syncTestLoadTarget(t, env, "main")
		if targetRow.InvalidAt != nil {
			t.Errorf("target invalid_at = %v, want nil", targetRow.InvalidAt)
		}
		if targetRow.TargetHead != "recovered-head" || targetRow.NextBase != "recovered-head" || targetRow.LastLandedHead != "recovered-head" {
			t.Errorf("target after registration = %+v, want recovered-head baseline", targetRow)
		}
		for _, event := range tickEvents(t, env, "main") {
			if event.Type == "target_missing" {
				t.Errorf("unexpected target_missing event: %+v", event)
			}
		}
		actor, ok := env.svc.actorByTarget("main")
		if !ok || actor != registered.actor || actor.isStopping() {
			t.Fatalf("actor after stale target-missing = ok=%v same=%v stopping=%v, want live registered actor", ok, actor == registered.actor, actor != nil && actor.isStopping())
		}
	})
}

// TestAcceptedSegmentReservationSurvivesExpiredReconcile checks an accepted segment waiting for startCheck keeps its reservation through expired-reservation reconciliation and blocks over-admission.
func TestAcceptedSegmentReservationSurvivesExpiredReconcile(t *testing.T) {
	const limit = 1
	env := newTriggerWALEnv(t, func(cfg *Config, _ *fakeGitHub) {
		cfg.PollInterval = time.Minute
		cfg.MaxConcurrentJobs = intPtr(limit)
	}, nil, nil, nil)
	tickSeedTarget(t, env, "main", "head-main", env.now)
	segS := insertTriggerSegment(t, env, segmentRow{
		Target: "main", Branch: "train/main/accepted-s", Head: "head-s",
		Kind: "segment", State: "accepted", AcceptedAt: env.now.Add(-time.Minute),
	})
	env.gh.setBranch("main", "head-main")
	env.gh.setBranch(segS.Branch, segS.Head)

	env.svc.arb.Submit(segmentCandidate{Target: "main", SegmentID: int(segS.ID), Kind: "segment", AcceptedAt: segS.AcceptedAt})
	admissions := env.svc.arb.Admit(env.now)
	if len(admissions) != 1 || !admissions[0].Granted || admissions[0].SegmentID != int(segS.ID) {
		t.Fatalf("initial admissions = %+v, want granted for %d", admissions, segS.ID)
	}
	if reservation, ok := arbiterTestReservation(env.svc.arb, "main", int(segS.ID), arbiterHostedPool); !ok || reservation.Expired {
		t.Fatalf("initial reservation = %+v ok=%v, want unexpired", reservation, ok)
	}

	segR := insertTriggerSegment(t, env, segmentRow{
		Target: "main", Branch: "train/main/accepted-r", Head: "head-r",
		Kind: "segment", State: "accepted", AcceptedAt: env.now.Add(-2 * time.Minute),
	})
	env.gh.setBranch(segR.Branch, segR.Head)

	env.clk.Advance(4 * time.Minute)
	poller, ok := env.svc.extensions[2].(*capacityPoller)
	if !ok {
		t.Fatalf("extensions[2] = %T, want *capacityPoller", env.svc.extensions[2])
	}
	if err := poller.refreshOnce(context.Background()); err != nil {
		t.Fatalf("capacity refresh: %v", err)
	}
	reconciledAt := env.now.Add(4 * time.Minute)

	if got := tickReadLoadSegment(t, env, segS.ID); got.State != "accepted" {
		t.Fatalf("segment S state after reconcile = %q, want accepted", got.State)
	}
	if got := tickReadLoadSegment(t, env, segR.ID); got.State != "accepted" {
		t.Fatalf("segment R state after reconcile = %q, want accepted", got.State)
	}
	reservation, ok := arbiterTestReservation(env.svc.arb, "main", int(segS.ID), arbiterHostedPool)
	if !ok {
		t.Fatal("reservation for accepted segment S was released by expired reconciliation")
	}
	if reservation.Expired || !reservation.CreatedAt.Equal(reconciledAt) {
		t.Errorf("reservation for S = %+v, want refreshed at %v", reservation, reconciledAt)
	}
	if _, ok := arbiterTestReservation(env.svc.arb, "main", int(segR.ID), arbiterHostedPool); ok {
		t.Fatal("segment R was over-admitted while S held the only slot")
	}
	if got := triggerReservationCount(env.svc.arb); got != 1 {
		t.Errorf("arbiter reservations = %d, want 1", got)
	}

	actor, err := env.svc.ensureActor("main")
	if err != nil {
		t.Fatalf("ensuring actor: %v", err)
	}
	if err := startCheck(context.Background(), env.svc, env.svc.arb, env.svc.act, actor, admissions[0], env.now); err != nil {
		t.Fatalf("startCheck: %v", err)
	}
	if got := tickReadLoadSegment(t, env, segS.ID); got.State != "checking" {
		t.Fatalf("segment S state after startCheck = %q, want checking", got.State)
	}
	if _, ok := arbiterTestReservation(env.svc.arb, "main", int(segS.ID), arbiterHostedPool); !ok {
		t.Fatal("reservation for S missing after startCheck")
	}
	if got := tickReadLoadSegment(t, env, segR.ID); got.State != "accepted" {
		t.Errorf("segment R state after startCheck = %q, want accepted (no over-admission)", got.State)
	}
	if _, ok := arbiterTestReservation(env.svc.arb, "main", int(segR.ID), arbiterHostedPool); ok {
		t.Error("reservation for R appeared after startCheck")
	}
	if got := triggerReservationCount(env.svc.arb); got != 1 {
		t.Errorf("arbiter reservations after startCheck = %d, want 1", got)
	}
}

// TestStageScheduleAdmissionUsesCurrentClock checks a slow tick round stamps new reservations with the current clock rather than the round start time.
func TestStageScheduleAdmissionUsesCurrentClock(t *testing.T) {
	const limit = 1
	env := newCheckLifecycleWALEnv(t, func(cfg *Config, _ *checkLifecycleFakeGitHub) {
		cfg.PollInterval = time.Minute
		cfg.MaxConcurrentJobs = intPtr(limit)
	})
	env.seedTarget(nil)
	seg := env.seedSegment("train/main/slow-admit", "head-slow-admit", "segment", "accepted", nil, nil)
	roundStart := env.now.Add(-5 * time.Minute)
	st := env.tickState()
	if err := stageSchedule(context.Background(), env.svc, env.arb, env.act, env.actor, st, roundStart); err != nil {
		t.Fatalf("stageSchedule: %v", err)
	}
	if got := env.segment(seg.ID); got.State != "checking" {
		t.Fatalf("segment state = %q, want checking", got.State)
	}
	reservation, ok := arbiterTestReservation(env.arb, "main", int(seg.ID), arbiterHostedPool)
	if !ok {
		t.Fatal("reservation missing after slow schedule")
	}
	if reservation.Expired {
		t.Errorf("reservation = %+v, want unexpired", reservation)
	}
	if !reservation.CreatedAt.Equal(env.now) {
		t.Errorf("reservation created_at = %v, want current clock %v", reservation.CreatedAt, env.now)
	}
}

// TestStopInterruptsBlockedSyncRegistration checks Stop cancels a train.sync blocked on target registration, returns 500 with one service-stop INFO log, and leaves no new actor or baseline.
func TestStopInterruptsBlockedSyncRegistration(t *testing.T) {
	capture := &captureLogHandler{}
	env := newTriggerWALEnv(t, func(cfg *Config, gh *fakeGitHub) {
		cfg.PollInterval = time.Hour
		gh.setBranch("main", "old-head")
	}, nil, slog.New(capture), nil)
	tickSeedTarget(t, env, "main", "old-head", env.now)
	invalid := env.now
	updateTriggerTarget(t, env, "main", func(row *targetRow) {
		row.InvalidAt = &invalid
	})

	entered := make(chan struct{})
	releaseCh := make(chan struct{})
	var (
		enterOnce sync.Once
		release   sync.Once
	)
	unblock := func() { release.Do(func() { close(releaseCh) }) }
	t.Cleanup(unblock)
	env.gh.setBranchHook(func(ctx context.Context, called string) (string, error, bool) {
		if called != "main" {
			return "", nil, false
		}
		enterOnce.Do(func() { close(entered) })
		select {
		case <-ctx.Done():
			return "", ctx.Err(), true
		case <-releaseCh:
			return "head-main", nil, true
		}
	})

	results := make(chan syncTestCallResult, 1)
	go func() {
		resp, err := env.svc.Sync(context.Background(), SyncRequest{Target: "main"})
		results <- syncTestCallResult{resp: resp, err: err}
	}()
	select {
	case <-entered:
	case <-time.After(tickReadWait):
		t.Fatal("Sync registration did not start reading target head")
	}
	started := time.Now()
	stopCtx, cancelStop := context.WithTimeout(context.Background(), tickReadWait)
	err := env.svc.Stop(stopCtx)
	cancelStop()
	if err != nil {
		t.Fatalf("Stop: %v", err)
	}
	if elapsed := time.Since(started); elapsed > tickReadWait {
		t.Fatalf("Stop took %s, want within %s", elapsed, tickReadWait)
	}
	var result syncTestCallResult
	select {
	case result = <-results:
	case <-time.After(tickReadWait):
		t.Fatal("Sync did not return within 2s after Stop")
	}
	if result.err == nil {
		t.Fatal("Sync succeeded after Stop")
	}
	if _, status, _ := problemCode(t, result.err); status != http.StatusInternalServerError {
		t.Errorf("Sync status = %d, want 500", status)
	}
	records := waitForLogRecords(t, capture, "train sync interrupted by service stop", 1)
	if len(records) != 1 || records[0].level != slog.LevelInfo {
		t.Fatalf("service stop log records = %+v, want one INFO", records)
	}
	for _, rec := range capture.snapshot() {
		if rec.level == slog.LevelError {
			t.Errorf("unexpected ERROR log after Stop: %+v", rec)
		}
	}
	unblock()
	time.Sleep(50 * time.Millisecond)
	targetRow := syncTestLoadTarget(t, env, "main")
	if targetRow.InvalidAt == nil || !targetRow.InvalidAt.Equal(invalid) {
		t.Errorf("target invalid_at after Stop = %v, want %v", targetRow.InvalidAt, invalid)
	}
	if targetRow.TargetHead != "old-head" || targetRow.NextBase != "old-head" || targetRow.LastLandedHead != "old-head" {
		t.Errorf("target baseline after Stop = %+v, want old-head unchanged", targetRow)
	}
	if actor, ok := env.svc.actorByTarget("main"); ok {
		t.Errorf("actor created after Stop: %v", actor)
	}
}

type manualSyncClock struct {
	mu  sync.Mutex
	now time.Time
	ch  chan time.Time
}

func newManualSyncClock(start time.Time) *manualSyncClock {
	return &manualSyncClock{now: start.UTC(), ch: make(chan time.Time, 1)}
}

func (c *manualSyncClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *manualSyncClock) After(time.Duration) <-chan time.Time {
	return c.ch
}

func (c *manualSyncClock) advance(d time.Duration) {
	c.mu.Lock()
	c.now = c.now.Add(d)
	c.mu.Unlock()
}

// TestSyncWaitingLockDoesNotStartAfterDeadline checks releasing the work lock after the sync deadline has passed starts no new tick and returns 504.
func TestSyncWaitingLockDoesNotStartAfterDeadline(t *testing.T) {
	capture := &captureLogHandler{}
	env := newTriggerWALEnv(t, func(cfg *Config, gh *fakeGitHub) {
		cfg.PollInterval = time.Hour
		gh.setBranch("main", "head-deadline")
	}, nil, slog.New(capture), nil)
	manual := newManualSyncClock(supportTestTime)
	env.svc.clock = manual
	tickSeedTarget(t, env, "main", "head-deadline", env.now)

	entered := make(chan struct{})
	releaseCh := make(chan struct{})
	var (
		callsMu   sync.Mutex
		calls     int
		enterOnce sync.Once
		release   sync.Once
	)
	unblock := func() { release.Do(func() { close(releaseCh) }) }
	t.Cleanup(unblock)
	env.gh.setBranchHook(func(ctx context.Context, called string) (string, error, bool) {
		if called != "main" {
			return "", nil, false
		}
		callsMu.Lock()
		calls++
		n := calls
		callsMu.Unlock()
		if n == 1 {
			enterOnce.Do(func() { close(entered) })
			select {
			case <-releaseCh:
			case <-ctx.Done():
				return "", ctx.Err(), true
			}
		}
		return "head-deadline", nil, true
	})

	firstDone := make(chan error, 1)
	go func() { firstDone <- env.svc.TickNow(context.Background(), "main") }()
	select {
	case <-entered:
	case <-time.After(tickReadWait):
		t.Fatal("first tick did not start")
	}
	results := make(chan syncTestCallResult, 1)
	go func() {
		resp, err := env.svc.Sync(context.Background(), SyncRequest{Target: "main"})
		results <- syncTestCallResult{resp: resp, err: err}
	}()
	waitForWorkLockWaiter(t, env.svc, "main", 1)
	manual.advance(syncTimeout)
	unblock()
	select {
	case err := <-firstDone:
		if err != nil {
			t.Fatalf("first TickNow: %v", err)
		}
	case <-time.After(testHangTimeout):
		t.Fatal("first TickNow did not finish")
	}
	result := waitForSyncResult(t, results)
	requireTickReadSyncTimeout(t, result.err, "Sync")
	if got := env.gh.branchHeadCallCount("main"); got != 1 {
		t.Errorf("target head reads after expired sync deadline = %d, want 1", got)
	}
	if got := len(tickEvents(t, env, "main")); got != 0 {
		t.Errorf("events after expired sync deadline = %d, want 0", got)
	}
	if env.svc.workLock("main").held() {
		t.Fatal("work lock still held after expired sync deadline")
	}
	assertSyncTimeoutLogs(t, capture)
	if err := env.svc.TickNow(context.Background(), "main"); err != nil {
		t.Fatalf("TickNow after deadline refusal: %v", err)
	}
	if got := env.gh.branchHeadCallCount("main"); got != 2 {
		t.Errorf("target head reads after follow-up tick = %d, want 2", got)
	}
}

// TestRunTickContextEndAfterTickFinishedReturnsResult checks cancelling the caller context after a tick finishes but before its result handoff still yields the tick result.
func TestRunTickContextEndAfterTickFinishedReturnsResult(t *testing.T) {
	env := newTriggerWALEnv(t, func(_ *Config, gh *fakeGitHub) {
		gh.setBranch("main", "head-19")
	}, nil, nil, nil)
	tickSeedTarget(t, env, "main", "head-19", env.now)

	entered := make(chan struct{})
	releaseCh := make(chan struct{})
	var (
		enterOnce sync.Once
		release   sync.Once
	)
	unblock := func() { release.Do(func() { close(releaseCh) }) }
	t.Cleanup(unblock)
	env.gh.setBranchHook(func(ctx context.Context, called string) (string, error, bool) {
		if called != "main" {
			return "", nil, false
		}
		enterOnce.Do(func() { close(entered) })
		select {
		case <-releaseCh:
			return "head-19", nil, true
		case <-ctx.Done():
			return "", ctx.Err(), true
		}
	})

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	tickDone := make(chan error, 1)
	go func() { tickDone <- env.svc.TickNow(ctx, "main") }()
	select {
	case <-entered:
	case <-time.After(tickReadWait):
		t.Fatal("tick did not start")
	}
	env.svc.mu.Lock()
	unblock()
	deadline := time.Now().Add(tickReadWait)
	for env.svc.workLock("main").held() {
		if time.Now().After(deadline) {
			env.svc.mu.Unlock()
			t.Fatal("tick did not release the work lock")
		}
		time.Sleep(time.Millisecond)
	}
	cancel()
	var earlyErr error
	early := false
	select {
	case earlyErr = <-tickDone:
		early = true
	case <-time.After(200 * time.Millisecond):
	}
	env.svc.mu.Unlock()
	if early {
		t.Fatalf("TickNow returned before completion handoff: error = %v", earlyErr)
	}
	select {
	case err := <-tickDone:
		if err != nil {
			t.Fatalf("TickNow error = %v, want nil result after tick finished", err)
		}
	case <-time.After(testHangTimeout):
		t.Fatal("TickNow did not return after completion handoff")
	}
	idleCtx, cancelIdle := context.WithTimeout(context.Background(), testHangTimeout)
	defer cancelIdle()
	if err := env.svc.WaitIdle(idleCtx); err != nil {
		t.Fatalf("WaitIdle: %v", err)
	}
	if env.svc.workLock("main").held() {
		t.Fatal("work lock still held after WaitIdle")
	}
	if got := env.gh.branchHeadCallCount("main"); got != 1 {
		t.Errorf("target head reads = %d, want 1", got)
	}
}
