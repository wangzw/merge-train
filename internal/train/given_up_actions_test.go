package train

import (
	"context"
	"errors"
	"net/http"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"gorm.io/gorm"
)

const testHangTimeout = 2 * time.Minute

type manualDeadlineContext struct {
	context.Context
	done chan struct{}
	mu   sync.Mutex
	err  error
}

func newManualDeadlineContext() *manualDeadlineContext {
	return &manualDeadlineContext{Context: context.Background(), done: make(chan struct{})}
}

func (c *manualDeadlineContext) Deadline() (time.Time, bool) { return time.Time{}, false }

func (c *manualDeadlineContext) Done() <-chan struct{} { return c.done }

func (c *manualDeadlineContext) Err() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.err
}

func (c *manualDeadlineContext) expire(err error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.err != nil {
		return
	}
	c.err = err
	close(c.done)
}

func givenUpWaitSignal(t *testing.T, ch <-chan struct{}, what string) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(testHangTimeout):
		t.Fatalf("timed out waiting for %s", what)
	}
}

// armUpdateCallback runs hook on the nth update, closes the returned channel,
// and blocks the transaction until unblock is called.
func armUpdateCallback(t *testing.T, db *gorm.DB, name string, nth int32, hook func()) (<-chan struct{}, func()) {
	t.Helper()
	started := make(chan struct{})
	release := make(chan struct{})
	var releaseOnce sync.Once
	unblock := func() { releaseOnce.Do(func() { close(release) }) }
	t.Cleanup(unblock)
	var count int32
	var hookOnce sync.Once
	if err := db.Callback().Update().Before("gorm:update").Register(name, func(*gorm.DB) {
		if atomic.AddInt32(&count, 1) != nth {
			return
		}
		hookOnce.Do(func() {
			hook()
			close(started)
			<-release
		})
	}); err != nil {
		t.Fatalf("registering update callback %s: %v", name, err)
	}
	return started, unblock
}

func assertOperationWaitsForCommit(t *testing.T, label string, started <-chan struct{}, unblock func(), done <-chan error) error {
	t.Helper()
	givenUpWaitSignal(t, started, label+" update callback")
	select {
	case err := <-done:
		unblock()
		t.Fatalf("%s returned before the transaction finished: %v", label, err)
	case <-time.After(100 * time.Millisecond):
	}
	unblock()
	select {
	case err := <-done:
		return err
	case <-time.After(testHangTimeout):
		t.Fatalf("%s did not return after the transaction finished", label)
		return nil
	}
}

func givenUpEventCount(t *testing.T, env *actorTestEnv, target string) int64 {
	t.Helper()
	var count int64
	if err := env.db.Table("events").Where("repo = ? AND target = ?", env.repo, target).Count(&count).Error; err != nil {
		t.Fatalf("counting events for %s: %v", target, err)
	}
	return count
}

func givenUpActionCount(t *testing.T, env *actorTestEnv, target string) int64 {
	t.Helper()
	var count int64
	if err := env.db.Table("actions").Where("repo = ? AND target = ?", env.repo, target).Count(&count).Error; err != nil {
		t.Fatalf("counting actions for %s: %v", target, err)
	}
	return count
}

// TestCancelCascadeContinuesWhenContextCanceledAfterLastCheck checks that canceling the context during the last segment update does not stop the already checked cascade void.
func TestCancelCascadeContinuesWhenContextCanceledAfterLastCheck(t *testing.T) {
	env := newActorTestEnv(t, nil)
	env.start(t)
	_, segs := cancelSeedQueue(t, env, "target-head", []cancelSegmentSpec{
		{State: "accepted"},
		{State: "checking"},
	})
	if len(segs) != 2 {
		t.Fatalf("seeded segments = %d, want 2", len(segs))
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	started, unblock := armUpdateCallback(t, env.db, "test:cancel_cascade_after_last_check", int32(len(segs)), cancel)
	var resp CancelResponse
	done := make(chan error, 1)
	go func() {
		var err error
		resp, err = env.svc.Cancel(ctx, CancelRequest{
			ID:          segs[0].ID,
			Reason:      "withdraw",
			RequestedBy: "engineer/session-a",
		})
		done <- err
	}()
	err := assertOperationWaitsForCommit(t, "Cancel", started, unblock, done)
	if err != nil {
		t.Fatalf("Cancel with a canceled context after the last check: %v", err)
	}
	wantVoided := []int64{segs[0].ID, segs[1].ID}
	if !slices.Equal(resp.VoidedSegments, wantVoided) {
		t.Errorf("Cancel voided_segments = %v, want %v", resp.VoidedSegments, wantVoided)
	}
	if resp.NextBase != "target-head" {
		t.Errorf("Cancel next_base = %q, want target-head", resp.NextBase)
	}
	for _, id := range wantVoided {
		row, found, err := env.svc.store.segmentByID(env.db, id)
		if err != nil || !found || row.State != "voided" || row.Ended == nil {
			t.Errorf("segment %d after cancel = %+v found=%v err=%v, want voided", id, row, found, err)
		}
	}
	events := tickEvents(t, env, "main")
	if len(events) != 2 || events[0].Type != "segment_voided" || events[1].Type != "segment_voided" {
		t.Fatalf("events after cancel = %+v, want two segment_voided", events)
	}
	if resp.Cursor != events[1].ID {
		t.Errorf("Cancel cursor = %d, want %d", resp.Cursor, events[1].ID)
	}
}

// TestCancelCascadeRollsBackWhenContextCanceledBetweenSegments checks that canceling the context before the next segment check rolls back the whole cascade without changing state.
func TestCancelCascadeRollsBackWhenContextCanceledBetweenSegments(t *testing.T) {
	env := newActorTestEnv(t, nil)
	env.start(t)
	targetBefore, segs := cancelSeedQueue(t, env, "target-head", []cancelSegmentSpec{
		{State: "accepted"},
		{State: "accepted"},
		{State: "accepted"},
	})

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	started, unblock := armUpdateCallback(t, env.db, "test:cancel_cascade_middle", 1, cancel)
	var resp CancelResponse
	done := make(chan error, 1)
	go func() {
		var err error
		resp, err = env.svc.Cancel(ctx, CancelRequest{
			ID:          segs[0].ID,
			Reason:      "withdraw",
			RequestedBy: "engineer/session-a",
		})
		done <- err
	}()
	err := assertOperationWaitsForCommit(t, "Cancel", started, unblock, done)
	if err == nil {
		t.Fatalf("Cancel with a canceled context between segments succeeded with %+v", resp)
	}
	cancelAssertProblem(t, err, "", http.StatusInternalServerError, "Internal Server Error", "internal server error")
	if len(resp.VoidedSegments) != 0 {
		t.Errorf("Cancel voided_segments = %v, want none", resp.VoidedSegments)
	}
	idleCtx, cancelIdle := context.WithTimeout(context.Background(), testHangTimeout)
	defer cancelIdle()
	if err := env.svc.WaitIdle(idleCtx); err != nil {
		t.Fatalf("WaitIdle after rolled-back cancel: %v", err)
	}
	for _, want := range segs {
		row, found, err := env.svc.store.segmentByID(env.db, want.ID)
		if err != nil || !found || row.State != "accepted" || row.Ended != nil || row.Why != "" {
			t.Errorf("segment %d after rolled-back cancel = %+v found=%v err=%v, want unchanged", want.ID, row, found, err)
		}
	}
	targetAfter, found, err := env.svc.store.targetByKey(env.db, env.repo, "main")
	if err != nil || !found || targetAfter.NextBase != targetBefore.NextBase || targetAfter.LastCursor != targetBefore.LastCursor {
		t.Errorf("target after rolled-back cancel = %+v found=%v err=%v, want next_base %q", targetAfter, found, err, targetBefore.NextBase)
	}
	if count := givenUpEventCount(t, env, "main"); count != 0 {
		t.Errorf("events after rolled-back cancel = %d, want 0", count)
	}
	if count := givenUpActionCount(t, env, "main"); count != 0 {
		t.Errorf("actions after rolled-back cancel = %d, want 0", count)
	}
}

// TestPauseCanceledDuringCommitReturnsTrueResult checks that a canceled pause whose transaction already started waits and returns the committed result.
func TestPauseCanceledDuringCommitReturnsTrueResult(t *testing.T) {
	env := newActorTestEnv(t, nil)
	pauseTestSeedTarget(t, env, "main", nil)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	started, unblock := armUpdateCallback(t, env.db, "test:pause_canceled_during_commit", 1, cancel)
	var resp PauseResponse
	done := make(chan error, 1)
	go func() {
		var err error
		resp, err = env.svc.Pause(ctx, PauseRequest{Target: "main", Reason: "maintenance", RequestedBy: "ops"})
		done <- err
	}()
	if err := assertOperationWaitsForCommit(t, "Pause", started, unblock, done); err != nil {
		t.Fatalf("Pause with a canceled context: %v", err)
	}
	if resp.State != "paused" || resp.Reason != "maintenance" || !resp.Since.Equal(env.now) {
		t.Errorf("Pause response = %+v, want paused at %v", resp, env.now)
	}
	row := pauseTestTargetRow(t, env, "main")
	if !row.Paused || row.PausedReason != "maintenance" || row.PausedSince == nil || !row.PausedSince.Equal(env.now) {
		t.Errorf("target after canceled pause = %+v, want paused", row)
	}
	events := pauseTestEvents(t, env, "main")
	if len(events) != 1 || events[0].Type != "target_paused" {
		t.Errorf("events after canceled pause = %+v, want one target_paused", events)
	}
}

// TestPauseDeadlineDuringCommitReturnsTrueResult checks that an expired pause context whose transaction already started waits and returns the committed result.
func TestPauseDeadlineDuringCommitReturnsTrueResult(t *testing.T) {
	env := newActorTestEnv(t, nil)
	pauseTestSeedTarget(t, env, "main", nil)
	ctx := newManualDeadlineContext()
	started, unblock := armUpdateCallback(t, env.db, "test:pause_deadline_during_commit", 1, func() {})
	var resp PauseResponse
	done := make(chan error, 1)
	go func() {
		var err error
		resp, err = env.svc.Pause(ctx, PauseRequest{Target: "main", Reason: "deadline", RequestedBy: "ops"})
		done <- err
	}()
	givenUpWaitSignal(t, started, "Pause update callback")
	ctx.expire(context.DeadlineExceeded)
	if !errors.Is(ctx.Err(), context.DeadlineExceeded) {
		t.Fatalf("Pause context error = %v, want deadline exceeded", ctx.Err())
	}
	select {
	case err := <-done:
		unblock()
		t.Fatalf("Pause returned before the transaction finished after deadline: %v", err)
	case <-time.After(50 * time.Millisecond):
	}
	unblock()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Pause after deadline expired during commit: %v", err)
		}
	case <-time.After(testHangTimeout):
		t.Fatal("Pause did not return after the transaction finished")
	}
	if resp.State != "paused" || resp.Reason != "deadline" {
		t.Errorf("Pause response = %+v, want paused with reason deadline", resp)
	}
	row := pauseTestTargetRow(t, env, "main")
	if !row.Paused || row.PausedReason != "deadline" {
		t.Errorf("target after deadline pause = %+v, want paused", row)
	}
	events := pauseTestEvents(t, env, "main")
	if len(events) != 1 || events[0].Type != "target_paused" {
		t.Errorf("events after deadline pause = %+v, want one target_paused", events)
	}
}

// TestResumeCanceledDuringCommitReturnsTrueResult checks that a canceled resume whose transaction already started waits and returns the committed result.
func TestResumeCanceledDuringCommitReturnsTrueResult(t *testing.T) {
	env := newActorTestEnv(t, nil)
	pausedAt := env.now.Add(-time.Minute)
	pauseTestSeedTarget(t, env, "main", func(row *targetRow) {
		row.Paused = true
		row.PausedSince = &pausedAt
		row.PausedReason = "maintenance"
	})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	started, unblock := armUpdateCallback(t, env.db, "test:resume_canceled_during_commit", 1, cancel)
	var resp ResumeResponse
	done := make(chan error, 1)
	go func() {
		var err error
		resp, err = env.svc.Resume(ctx, ResumeRequest{Target: "main", Reason: "done", RequestedBy: "ops"})
		done <- err
	}()
	if err := assertOperationWaitsForCommit(t, "Resume", started, unblock, done); err != nil {
		t.Fatalf("Resume with a canceled context: %v", err)
	}
	if resp.State != "running" {
		t.Errorf("Resume state = %q, want running", resp.State)
	}
	row := pauseTestTargetRow(t, env, "main")
	if row.Paused || row.PausedSince != nil || row.PausedReason != "" {
		t.Errorf("target after canceled resume = %+v, want pause cleared", row)
	}
	events := pauseTestEvents(t, env, "main")
	if len(events) != 1 || events[0].Type != "target_resumed" {
		t.Errorf("events after canceled resume = %+v, want one target_resumed", events)
	}
}

// TestRetryCanceledDuringCommitReturnsTrueResult checks that a canceled retry whose transaction already started waits and returns the committed result.
func TestRetryCanceledDuringCommitReturnsTrueResult(t *testing.T) {
	env := newFailureActionsEnv(t, nil)
	env.seedTarget(nil)
	seg := env.seedSegment("train/main/retry-canceled", "head-retry", "segment", "failed", nil)
	failureActionsSeedFailedRuns(env, seg.ID, []faRunSeed{{RunID: 702, Attempt: 1, Demand: `{"hosted":1}`}})

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	started, unblock := armUpdateCallback(t, env.db, "test:retry_canceled_during_commit", 2, cancel)
	var resp RetryResponse
	done := make(chan error, 1)
	go func() {
		var err error
		resp, err = env.svc.Retry(ctx, RetryRequest{ID: seg.ID, RequestedBy: "ops"})
		done <- err
	}()
	if err := assertOperationWaitsForCommit(t, "Retry", started, unblock, done); err != nil {
		t.Fatalf("Retry with a canceled context: %v", err)
	}
	if resp.State != "checking" || resp.Cursor == 0 {
		t.Errorf("Retry response = %+v, want checking with cursor", resp)
	}
	events := env.events()
	if len(events) != 1 || events[0].Type != "segment_retry_requested" || resp.Cursor != events[0].ID {
		t.Errorf("events after canceled retry = %+v, cursor = %d", events, resp.Cursor)
	}
	got := env.segment(seg.ID)
	if got.State != "checking" || got.FailedAt != nil {
		t.Errorf("segment after canceled retry = %+v, want checking with cleared failed_at", got)
	}
	actions := env.actions()
	if len(actions) != 1 || actions[0].Kind != actionKindRerunFailedJobs {
		t.Errorf("actions after canceled retry = %+v, want one rerun_failed_jobs row", actions)
	}
}

// TestRetryCanceledBeforeLastCheckRollsBack checks that canceling a retry before the last context check returns 500 and leaves segment, events and actions unchanged.
func TestRetryCanceledBeforeLastCheckRollsBack(t *testing.T) {
	env := newFailureActionsEnv(t, nil)
	env.seedTarget(nil)
	seg := env.seedSegment("train/main/retry-canceled-early", "head-retry-early", "segment", "failed", nil)
	failureActionsSeedFailedRuns(env, seg.ID, []faRunSeed{{RunID: 704, Attempt: 1, Demand: `{"hosted":1}`}})
	beforeSeg := env.segment(seg.ID)
	beforeTarget := env.targetRow()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	started, unblock := armUpdateCallback(t, env.db, "test:retry_canceled_before_last_check", 1, cancel)
	var resp RetryResponse
	done := make(chan error, 1)
	go func() {
		var err error
		resp, err = env.svc.Retry(ctx, RetryRequest{ID: seg.ID, RequestedBy: "ops"})
		done <- err
	}()
	err := assertOperationWaitsForCommit(t, "Retry", started, unblock, done)
	if err == nil {
		t.Fatalf("Retry canceled before the last context check succeeded with %+v", resp)
	}
	cancelAssertProblem(t, err, "", http.StatusInternalServerError, "Internal Server Error", "internal server error")
	if resp.State != "" || resp.Cursor != 0 {
		t.Errorf("Retry response = %+v, want zero value", resp)
	}
	got := env.segment(seg.ID)
	if got.State != beforeSeg.State || !cancelTimePtrEqual(got.FailedAt, beforeSeg.FailedAt) || got.Ended != nil || got.Why != "" {
		t.Errorf("segment after rolled-back retry = %+v, want unchanged from %+v", got, beforeSeg)
	}
	if target := env.targetRow(); target.NextBase != beforeTarget.NextBase || target.LastCursor != beforeTarget.LastCursor {
		t.Errorf("target after rolled-back retry = %+v, want next_base %q last_cursor %d", target, beforeTarget.NextBase, beforeTarget.LastCursor)
	}
	if events := env.events(); len(events) != 0 {
		t.Errorf("events after rolled-back retry = %+v, want none", events)
	}
	if actions := env.actions(); len(actions) != 0 {
		t.Errorf("actions after rolled-back retry = %+v, want none", actions)
	}
}

// TestAcceptCanceledDuringCommitReturnsTrueResult checks that a canceled accept whose transaction already started waits and returns the committed result.
func TestAcceptCanceledDuringCommitReturnsTrueResult(t *testing.T) {
	env := newFailureActionsEnv(t, nil)
	env.seedTarget(nil)
	seg := env.seedSegment("train/main/accept-canceled", "head-accept", "segment", "failed", nil)
	failureActionsSeedFailedRuns(env, seg.ID, []faRunSeed{{RunID: 703, Attempt: 1, Demand: `{"hosted":1}`}})
	env.svc.act = nil
	env.svc.pendingActionHook = nil
	env.svc.voidSegmentHook = nil

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	started, unblock := armUpdateCallback(t, env.db, "test:accept_canceled_during_commit", 1, cancel)
	var resp AcceptResponse
	done := make(chan error, 1)
	go func() {
		var err error
		resp, err = env.svc.Accept(ctx, AcceptRequest{ID: seg.ID, Reason: "known flaky", RequestedBy: "ops"})
		done <- err
	}()
	if err := assertOperationWaitsForCommit(t, "Accept", started, unblock, done); err != nil {
		t.Fatalf("Accept with a canceled context: %v", err)
	}
	if resp.State != "passed" || resp.Cursor == 0 {
		t.Errorf("Accept response = %+v, want passed with cursor", resp)
	}
	events := env.events()
	if len(events) != 1 || events[0].Type != "segment_passed" || resp.Cursor != events[0].ID {
		t.Errorf("events after canceled accept = %+v, cursor = %d", events, resp.Cursor)
	}
	got := env.segment(seg.ID)
	if got.State != "passed" || !got.AcceptedFailure || got.AcceptReason != "known flaky" || got.FailedAt != nil {
		t.Errorf("segment after canceled accept = %+v, want passed with accepted failure", got)
	}
}

// TestSubmitNormalCanceledDuringCommitReturnsTrueResult checks that a canceled normal submit whose transaction already started waits and returns the accepted segment.
func TestSubmitNormalCanceledDuringCommitReturnsTrueResult(t *testing.T) {
	fixture := newSubmitChainFixture(t)
	svc, db, gh := fixture.env(t, supportTestConfig())
	submitRegisterTarget(t, svc, gh, "main", fixture.base)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	started, unblock := armUpdateCallback(t, db, "test:submit_normal_canceled_during_commit", 1, cancel)
	var resp SubmitResponse
	done := make(chan error, 1)
	go func() {
		var err error
		resp, err = svc.Submit(ctx, SubmitRequest{
			Target:      "main",
			Branch:      "train/main/1",
			Head:        fixture.seg1,
			Base:        fixture.base,
			Tag:         "issue-83",
			RequestedBy: "dev",
		})
		done <- err
	}()
	if err := assertOperationWaitsForCommit(t, "Submit", started, unblock, done); err != nil {
		t.Fatalf("Submit with a canceled context: %v", err)
	}
	if resp.SegmentID == 0 || resp.State != "accepted" || resp.Position != 1 || resp.Cursor == 0 {
		t.Errorf("Submit response = %+v, want accepted at position 1 with cursor", resp)
	}
	if len(resp.VoidedSegments) != 0 {
		t.Errorf("Submit voided_segments = %v, want none", resp.VoidedSegments)
	}
	events := submitStoredEvents(t, db, svc.repoKey(), "main")
	if len(events) != 1 || events[0].Type != "segment_accepted" || resp.Cursor != events[0].ID {
		t.Fatalf("events after canceled submit = %+v, cursor = %d", events, resp.Cursor)
	}
	target, found, err := svc.store.targetByKey(db, svc.repoKey(), "main")
	if err != nil || !found || target.NextBase != fixture.seg1 || target.LastCursor != resp.Cursor {
		t.Errorf("target after canceled submit = %+v found=%v err=%v, want next_base %s", target, found, err, fixture.seg1)
	}
	seg, found, err := svc.store.segmentByID(db, resp.SegmentID)
	if err != nil || !found || seg.State != "accepted" || seg.Head != fixture.seg1 || seg.Tag != "issue-83" {
		t.Errorf("segment after canceled submit = %+v found=%v err=%v", seg, found, err)
	}
}

// TestSubmitUrgentCanceledDuringCommitReturnsTrueResult checks that a canceled urgent submit whose transaction already started waits and returns the accepted segment.
func TestSubmitUrgentCanceledDuringCommitReturnsTrueResult(t *testing.T) {
	fixture := newSubmitChainFixture(t)
	urgentHead := fixture.CommitBranch(fixture.seg1, "train/main/urgent", "urgent")
	gh := fixture.githubBranches()
	gh.setBranch("train/main/urgent", urgentHead)
	svc, db, _ := newSubmitTestEnv(t, supportTestConfig(), gh, fixture.project)
	submitRegisterTarget(t, svc, gh, "main", fixture.base)

	var open []SubmitResponse
	for _, req := range []SubmitRequest{
		{Target: "main", Branch: "train/main/1", Head: fixture.seg1, Base: fixture.base, RequestedBy: "dev"},
		{Target: "main", Branch: "train/main/2", Head: fixture.seg2, Base: fixture.seg1, RequestedBy: "dev"},
	} {
		resp, err := svc.Submit(context.Background(), req)
		if err != nil {
			t.Fatalf("seeding %s: %v", req.Branch, err)
		}
		open = append(open, resp)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	started, unblock := armUpdateCallback(t, db, "test:submit_urgent_canceled_during_commit", 2, cancel)
	var resp SubmitResponse
	done := make(chan error, 1)
	go func() {
		var err error
		resp, err = svc.Submit(ctx, SubmitRequest{
			Target:      "main",
			Branch:      "train/main/urgent",
			Head:        urgentHead,
			Base:        fixture.base,
			Mode:        submitModeUrgent,
			Reason:      "hotfix",
			Tag:         "issue-83",
			RequestedBy: "dev",
		})
		done <- err
	}()
	if err := assertOperationWaitsForCommit(t, "Submit urgent", started, unblock, done); err != nil {
		t.Fatalf("Urgent submit with a canceled context: %v", err)
	}
	if resp.SegmentID == 0 || resp.State != "accepted" || resp.Position != 1 || resp.Cursor == 0 {
		t.Errorf("Urgent submit response = %+v, want accepted at position 1 with cursor", resp)
	}
	wantVoided := []int64{open[0].SegmentID, open[1].SegmentID}
	if !submitInt64Equal(resp.VoidedSegments, wantVoided) {
		t.Errorf("Urgent submit voided_segments = %v, want %v", resp.VoidedSegments, wantVoided)
	}
	events := submitStoredEvents(t, db, svc.repoKey(), "main")
	if len(events) != 5 {
		t.Fatalf("events after canceled urgent submit = %d, want 5", len(events))
	}
	newEvents := events[2:]
	if newEvents[0].Type != "segment_voided" || newEvents[1].Type != "segment_voided" || newEvents[2].Type != "segment_accepted" {
		t.Fatalf("events after seeding = %+v, want two segment_voided then segment_accepted", newEvents)
	}
	if resp.Cursor != newEvents[2].ID {
		t.Errorf("Urgent submit cursor = %d, want event id %d", resp.Cursor, newEvents[2].ID)
	}
	target, found, err := svc.store.targetByKey(db, svc.repoKey(), "main")
	if err != nil || !found || target.NextBase != urgentHead || target.LastCursor != resp.Cursor {
		t.Errorf("target after canceled urgent submit = %+v found=%v err=%v, want next_base %s last_cursor %d", target, found, err, urgentHead, resp.Cursor)
	}
	for _, id := range wantVoided {
		seg, found, err := svc.store.segmentByID(db, id)
		if err != nil || !found || seg.State != "voided" || seg.Ended == nil || seg.Why != "hotfix" {
			t.Errorf("voided segment %d after canceled urgent submit = %+v found=%v err=%v, want voided with reason hotfix", id, seg, found, err)
		}
	}
	seg, found, err := svc.store.segmentByID(db, resp.SegmentID)
	if err != nil || !found || seg.State != "accepted" || seg.Kind != "urgent" || seg.Head != urgentHead || seg.Base != fixture.base {
		t.Errorf("segment after canceled urgent submit = %+v found=%v err=%v, want accepted urgent at %s", seg, found, err, urgentHead)
	}
}

// TestActorAbandonedQueuedTasksFreeMailboxSlots checks that withdrawing queued tasks releases their mailbox slots so submit can enqueue another task.
func TestActorAbandonedQueuedTasksFreeMailboxSlots(t *testing.T) {
	env := newActorTestEnv(t, func(_ *Config, gh *fakeGitHub) {
		gh.setBranch("main", "head-0")
	})
	env.start(t)
	actor := env.defaultActor(t)

	started := make(chan struct{})
	release := make(chan struct{})
	var releaseOnce sync.Once
	unblock := func() { releaseOnce.Do(func() { close(release) }) }
	t.Cleanup(unblock)
	blockerDone := make(chan error, 1)
	go func() {
		blockerDone <- actor.run(context.Background(), func() error {
			close(started)
			<-release
			return nil
		})
	}()
	givenUpWaitSignal(t, started, "actor blocker")

	const abandoned = actorMailboxCapacity
	var queuedRan int32
	cancels := make([]context.CancelFunc, abandoned)
	var wg sync.WaitGroup
	errs := make(chan error, abandoned)
	for i := 0; i < abandoned; i++ {
		ctx, cancel := context.WithCancel(context.Background())
		cancels[i] = cancel
		wg.Add(1)
		go func() {
			defer wg.Done()
			errs <- actor.run(ctx, func() error {
				atomic.AddInt32(&queuedRan, 1)
				return nil
			})
		}()
	}
	waitForActorPending(t, actor, abandoned+1)
	for _, cancel := range cancels {
		cancel()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if !errors.Is(err, context.Canceled) {
			t.Errorf("abandoned run error = %v, want context.Canceled", err)
		}
	}
	actor.mu.Lock()
	pendingAfterWithdraw := actor.pending
	queueAfterWithdraw := len(actor.queue)
	actor.mu.Unlock()
	if pendingAfterWithdraw != 1 || queueAfterWithdraw != 0 {
		t.Fatalf("actor after withdrawing queued tasks: pending=%d queue=%d, want 1/0", pendingAfterWithdraw, queueAfterWithdraw)
	}

	submittedRan := make(chan struct{})
	if err := actor.submit(func() error {
		close(submittedRan)
		return nil
	}); err != nil {
		unblock()
		t.Fatalf("submit after abandoned tasks: %v, want success", err)
	}
	unblock()
	select {
	case <-submittedRan:
	case <-time.After(testHangTimeout):
		t.Fatal("submitted task did not run")
	}
	select {
	case err := <-blockerDone:
		if err != nil {
			t.Fatalf("actor blocker: %v", err)
		}
	case <-time.After(testHangTimeout):
		t.Fatal("actor blocker did not finish")
	}
	if got := atomic.LoadInt32(&queuedRan); got != 0 {
		t.Errorf("abandoned queued tasks ran %d times, want 0", got)
	}
}

// TestActorAbandonedQueuedCancelDoesNotVoid checks that a queued cancel withdrawn after the caller gives up never executes once the actor is free.
func TestActorAbandonedQueuedCancelDoesNotVoid(t *testing.T) {
	env := newActorTestEnv(t, nil)
	env.start(t)
	targetBefore, segs := cancelSeedQueue(t, env, "target-head", []cancelSegmentSpec{{State: "accepted"}})
	segID := segs[0].ID
	actor := env.defaultActor(t)

	blockerStarted := make(chan struct{})
	blockerRelease := make(chan struct{})
	var releaseOnce sync.Once
	unblock := func() { releaseOnce.Do(func() { close(blockerRelease) }) }
	t.Cleanup(unblock)
	blockerDone := make(chan error, 1)
	go func() {
		blockerDone <- actor.run(context.Background(), func() error {
			close(blockerStarted)
			<-blockerRelease
			return nil
		})
	}()
	givenUpWaitSignal(t, blockerStarted, "actor blocker")

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	cancelDone := make(chan error, 1)
	go func() {
		_, err := env.svc.Cancel(ctx, CancelRequest{ID: segID, Reason: "withdraw", RequestedBy: "ops"})
		cancelDone <- err
	}()
	waitForActorPending(t, actor, 2)
	cancel()
	select {
	case err := <-cancelDone:
		if err == nil {
			t.Fatal("Cancel with a canceled context succeeded")
		}
		cancelAssertProblem(t, err, "", http.StatusInternalServerError, "Internal Server Error", "internal server error")
	case <-time.After(testHangTimeout):
		t.Fatal("Cancel did not return after the caller canceled while queued")
	}
	unblock()
	select {
	case err := <-blockerDone:
		if err != nil {
			t.Fatalf("actor blocker: %v", err)
		}
	case <-time.After(testHangTimeout):
		t.Fatal("actor blocker did not finish")
	}
	idleCtx, cancelIdle := context.WithTimeout(context.Background(), testHangTimeout)
	defer cancelIdle()
	if err := env.svc.WaitIdle(idleCtx); err != nil {
		t.Fatalf("WaitIdle after abandoned cancel: %v", err)
	}
	seg, found, err := env.svc.store.segmentByID(env.db, segID)
	if err != nil || !found || seg.State != "accepted" || seg.Ended != nil || seg.Why != "" {
		t.Errorf("segment after abandoned cancel = %+v found=%v err=%v, want unchanged", seg, found, err)
	}
	targetAfter, found, err := env.svc.store.targetByKey(env.db, env.repo, "main")
	if err != nil || !found || targetAfter.NextBase != targetBefore.NextBase || targetAfter.LastCursor != targetBefore.LastCursor {
		t.Errorf("target after abandoned cancel = %+v found=%v err=%v, want unchanged", targetAfter, found, err)
	}
	if count := givenUpEventCount(t, env, "main"); count != 0 {
		t.Errorf("events after abandoned cancel = %d, want 0", count)
	}
	if count := givenUpActionCount(t, env, "main"); count != 0 {
		t.Errorf("actions after abandoned cancel = %d, want 0", count)
	}
}

// TestActorWithdrawRaceWithDequeue checks that tasks racing withdrawal against dequeue either run once and return their result or never run and return the context error.
func TestActorWithdrawRaceWithDequeue(t *testing.T) {
	env := newActorTestEnv(t, func(_ *Config, gh *fakeGitHub) {
		gh.setBranch("main", "head-0")
	})
	env.start(t)
	actor := env.defaultActor(t)

	const rounds = 10
	const batch = actorMailboxCapacity
	for round := 0; round < rounds; round++ {
		blockerStarted := make(chan struct{})
		blockerRelease := make(chan struct{})
		var releaseOnce sync.Once
		unblock := func() { releaseOnce.Do(func() { close(blockerRelease) }) }
		blockerDone := make(chan error, 1)
		go func() {
			blockerDone <- actor.run(context.Background(), func() error {
				close(blockerStarted)
				<-blockerRelease
				return nil
			})
		}()
		givenUpWaitSignal(t, blockerStarted, "actor blocker")

		type taskOutcome struct {
			index int
			err   error
		}
		executed := make([]int32, batch)
		cancels := make([]context.CancelFunc, batch)
		outcomes := make(chan taskOutcome, batch)
		for i := 0; i < batch; i++ {
			ctx, cancel := context.WithCancel(context.Background())
			cancels[i] = cancel
			idx := i
			go func() {
				err := actor.run(ctx, func() error {
					atomic.AddInt32(&executed[idx], 1)
					return nil
				})
				outcomes <- taskOutcome{index: idx, err: err}
			}()
		}
		waitForActorPending(t, actor, batch+1)

		start := make(chan struct{})
		var cancelsWG sync.WaitGroup
		for _, cancel := range cancels {
			cancelsWG.Add(1)
			go func(cancel context.CancelFunc) {
				defer cancelsWG.Done()
				<-start
				cancel()
			}(cancel)
		}
		go func() {
			<-start
			unblock()
		}()
		close(start)

		got := make([]taskOutcome, 0, batch)
		for len(got) < batch {
			select {
			case outcome := <-outcomes:
				got = append(got, outcome)
			case <-time.After(testHangTimeout):
				unblock()
				t.Fatalf("round %d: timed out waiting for abandoned tasks, got %d of %d", round, len(got), batch)
			}
		}
		cancelsWG.Wait()
		select {
		case err := <-blockerDone:
			if err != nil {
				t.Fatalf("round %d: actor blocker: %v", round, err)
			}
		case <-time.After(testHangTimeout):
			unblock()
			t.Fatalf("round %d: actor blocker did not finish", round)
		}
		drained := make(chan error, 1)
		go func() {
			drained <- actor.run(context.Background(), func() error { return nil })
		}()
		select {
		case err := <-drained:
			if err != nil {
				t.Fatalf("round %d: draining actor queue: %v", round, err)
			}
		case <-time.After(testHangTimeout):
			t.Fatalf("round %d: timed out draining actor queue", round)
		}
		for _, outcome := range got {
			finalExecuted := atomic.LoadInt32(&executed[outcome.index])
			switch {
			case outcome.err == nil:
				if finalExecuted != 1 {
					t.Errorf("round %d task %d returned success with final executed=%d, want 1", round, outcome.index, finalExecuted)
				}
			case errors.Is(outcome.err, context.Canceled):
				if finalExecuted != 0 {
					t.Errorf("round %d task %d returned context error with final executed=%d, want 0", round, outcome.index, finalExecuted)
				}
			default:
				t.Errorf("round %d task %d error = %v, want nil or context.Canceled", round, outcome.index, outcome.err)
			}
		}
	}
	idleCtx, cancelIdle := context.WithTimeout(context.Background(), testHangTimeout)
	defer cancelIdle()
	if err := env.svc.WaitIdle(idleCtx); err != nil {
		t.Fatalf("WaitIdle after withdraw race: %v", err)
	}
}
