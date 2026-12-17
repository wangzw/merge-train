package train

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"sync"
	"testing"
	"time"
)

// TestStopInterruptsBlockedTickAndRestartLands checks Stop interrupts an in-flight tick within its deadline and a fresh service on the same database lands the segment.
func TestStopInterruptsBlockedTickAndRestartLands(t *testing.T) {
	env := newTriggerWALEnv(t, func(_ *Config, gh *fakeGitHub) {
		gh.setBranch("main", "base-stop")
	}, nil, nil, nil)
	tickSeedTarget(t, env, "main", "base-stop", env.now)
	branch := "train/main/stop-land"
	seg := tickSeedSegment(t, env, "main", branch, "head-stop", "passed", nil)
	seg = setTriggerSegmentBase(t, env, seg, "base-stop")
	env.gh.setBranch(branch, seg.Head)

	entered := make(chan struct{})
	releaseCh := make(chan struct{})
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
		case <-ctx.Done():
			return "", ctx.Err(), true
		case <-releaseCh:
			return "base-stop", nil, true
		}
	})
	tickDone := make(chan error, 1)
	go func() { tickDone <- env.svc.TickNow(context.Background(), "main") }()
	select {
	case <-entered:
	case <-time.After(tickReadWait):
		t.Fatal("tick did not start")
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
	select {
	case tickErr := <-tickDone:
		if tickErr == nil {
			t.Fatal("TickNow returned nil after Stop interrupted its tick")
		}
		if !errors.Is(tickErr, errServiceStopping) {
			t.Errorf("TickNow error = %v, want errServiceStopping", tickErr)
		}
	case <-time.After(testHangTimeout):
		t.Fatal("TickNow did not return after Stop")
	}

	gh2 := newFakeGitHub()
	gh2.setBranch("main", "base-stop")
	gh2.setBranch(branch, seg.Head)
	svc2, err := New(Options{
		Config:   env.cfg,
		RepoRoot: env.svc.repoRoot,
		DB:       env.db,
		Logger:   slog.New(slog.NewTextHandler(io.Discard, nil)),
		Clock:    env.clk,
		GitHub:   gh2,
	})
	if err != nil {
		t.Fatalf("creating replacement service: %v", err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), testHangTimeout)
		defer cancel()
		_ = svc2.Stop(ctx)
	})
	if err := svc2.TickNow(context.Background(), "main"); err != nil {
		t.Fatalf("replacement TickNow: %v", err)
	}
	got := tickReadLoadSegment(t, env, seg.ID)
	if got.State != "landed" {
		t.Fatalf("segment after replacement service tick = %q, want landed", got.State)
	}
	if row := syncTestLoadTarget(t, env, "main"); row.TargetHead != seg.Head || row.LastLandedHead != seg.Head {
		t.Errorf("target after replacement landing = %+v, want head %s", row, seg.Head)
	}
}

// TestStartContextCancelInterruptsSyncWithServiceStopLog checks canceling Start's context interrupts a running train.sync with a 500 and one INFO service-stop log while a segment can still be canceled.
func TestStartContextCancelInterruptsSyncWithServiceStopLog(t *testing.T) {
	capture := &captureLogHandler{}
	env := newTriggerWALEnv(t, func(cfg *Config, gh *fakeGitHub) {
		cfg.PollInterval = time.Hour
		gh.setBranch("main", "head-main")
	}, nil, slog.New(capture), nil)
	startCtx, cancelStart := context.WithCancel(context.Background())
	if err := env.svc.Start(startCtx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	tickSeedTarget(t, env, "main", "head-main", env.now)
	seg := tickSeedSegment(t, env, "main", "train/main/stop-sync", "seg-head", "accepted", nil)

	entered := make(chan struct{})
	releaseCh := make(chan struct{})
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
		t.Fatal("sync tick did not start")
	}
	started := time.Now()
	cancelStart()
	result := waitForSyncResult(t, results)
	if elapsed := time.Since(started); elapsed > tickReadWait {
		t.Fatalf("Sync after Start context cancel took %s, want within %s", elapsed, tickReadWait)
	}
	if result.err == nil {
		t.Fatal("Sync succeeded after service context canceled")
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
			t.Errorf("unexpected ERROR log after service stop: %+v", rec)
		}
		if rec.msg == "train request canceled by caller" {
			t.Errorf("unexpected caller-canceled log after service stop: %+v", rec)
		}
	}

	cancelResp, err := env.svc.Cancel(context.Background(), CancelRequest{ID: seg.ID, Reason: "stop after service stop", RequestedBy: "ops"})
	if err != nil {
		t.Fatalf("Cancel after service context canceled: %v", err)
	}
	if len(cancelResp.VoidedSegments) != 1 || cancelResp.VoidedSegments[0] != seg.ID {
		t.Errorf("Cancel voided_segments = %v, want [%d]", cancelResp.VoidedSegments, seg.ID)
	}
	if got := tickReadLoadSegment(t, env, seg.ID); got.State != "voided" {
		t.Errorf("segment state after Cancel = %q, want voided", got.State)
	}
}

// TestStopTimesOutWhileTickIgnoresCancellation checks a timed-out Stop leaves the service stopping and a second Stop after the tick releases succeeds cleanly.
func TestStopTimesOutWhileTickIgnoresCancellation(t *testing.T) {
	env := newTriggerWALEnv(t, func(_ *Config, gh *fakeGitHub) {
		gh.setBranch("main", "head-main")
	}, nil, nil, nil)
	tickSeedTarget(t, env, "main", "head-main", env.now)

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
		<-releaseCh
		return "head-main", nil, true
	})
	tickDone := make(chan error, 1)
	go func() { tickDone <- env.svc.TickNow(context.Background(), "main") }()
	select {
	case <-entered:
	case <-time.After(tickReadWait):
		t.Fatal("tick did not start")
	}

	stopCtx, cancelStop := context.WithTimeout(context.Background(), 200*time.Millisecond)
	err := env.svc.Stop(stopCtx)
	cancelStop()
	if err == nil || !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Stop error = %v, want context deadline exceeded", err)
	}
	release()
	select {
	case err := <-tickDone:
		if err == nil {
			t.Fatal("TickNow returned nil after interrupted Stop")
		}
	case <-time.After(testHangTimeout):
		t.Fatal("TickNow did not finish after release")
	}
	freshCtx, cancelFresh := context.WithTimeout(context.Background(), testHangTimeout)
	defer cancelFresh()
	if err := env.svc.Stop(freshCtx); err != nil {
		t.Fatalf("second Stop: %v", err)
	}
	if frames := goroutineFrameCount("targetActor).tick"); frames != 0 {
		t.Errorf("leftover targetActor.tick frames = %d, want 0", frames)
	}
	if frames := goroutineFrameCount("targetActor).loop"); frames != 0 {
		t.Errorf("leftover targetActor.loop frames = %d, want 0", frames)
	}
}

// TestStopInterruptsBlockedTickAndWaitingSync checks Stop interrupts a blocked tick and releases a sync waiting on the work lock with a 500 and no extra target head read.
func TestStopInterruptsBlockedTickAndWaitingSync(t *testing.T) {
	env := newTriggerWALEnv(t, func(_ *Config, gh *fakeGitHub) {
		gh.setBranch("main", "head-main")
	}, nil, nil, nil)
	tickSeedTarget(t, env, "main", "head-main", env.now)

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
		case <-ctx.Done():
			return "", ctx.Err(), true
		case <-releaseCh:
			return "head-main", nil, true
		}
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
	select {
	case err := <-firstDone:
		if err == nil {
			t.Fatal("first TickNow returned nil after Stop")
		}
	case <-time.After(testHangTimeout):
		t.Fatal("first TickNow did not finish")
	}
	result := waitForSyncResult(t, results)
	if result.err == nil {
		t.Fatal("waiting Sync succeeded after Stop")
	}
	if _, status, _ := problemCode(t, result.err); status != http.StatusInternalServerError {
		t.Errorf("waiting Sync status = %d, want 500", status)
	}
	if calls := env.gh.branchHeadCallCount("main"); calls != 1 {
		t.Errorf("target head reads after Stop = %d, want 1", calls)
	}
}
