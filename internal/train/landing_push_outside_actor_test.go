package train

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"gorm.io/gorm"

	"github.com/wangzw/merge-train/internal/github"
	"github.com/wangzw/merge-train/internal/problem"
)

const landingOperationLimit = 2 * time.Second

func blockLandingPush(t *testing.T, env *landingTestEnv, enter func(), result func(ctx context.Context) error) (release func(), entered <-chan struct{}) {
	t.Helper()
	enteredCh := make(chan struct{})
	releaseCh := make(chan struct{})
	var enterOnce, releaseOnce sync.Once
	release = func() { releaseOnce.Do(func() { close(releaseCh) }) }
	t.Cleanup(release)
	env.gh.setUpdateRefFn(func(ctx context.Context, branch, sha string) error {
		if enter != nil {
			enter()
		}
		enterOnce.Do(func() { close(enteredCh) })
		select {
		case <-releaseCh:
			if result != nil {
				return result(ctx)
			}
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	})
	return release, enteredCh
}

func waitLandingSignal(t *testing.T, ch <-chan struct{}, what string) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(testHangTimeout):
		t.Fatalf("timed out waiting for %s", what)
	}
}

func startLandingTick(t *testing.T, svc *Service, target string) <-chan error {
	t.Helper()
	done := make(chan error, 1)
	go func() { done <- svc.TickNow(context.Background(), target) }()
	return done
}

func waitLandingTick(t *testing.T, done <-chan error) error {
	t.Helper()
	select {
	case err := <-done:
		return err
	case <-time.After(testHangTimeout):
		t.Fatal("timed out waiting for TickNow")
		return nil
	}
}

func runLandingOperationWithin(t *testing.T, limit time.Duration, release func(), name string, fn func() error) time.Duration {
	t.Helper()
	started := time.Now()
	done := make(chan error, 1)
	go func() { done <- fn() }()
	select {
	case err := <-done:
		elapsed := time.Since(started)
		if elapsed > limit {
			t.Fatalf("%s returned after %s, want within %s (err=%v)", name, elapsed, limit, err)
		}
		return elapsed
	case <-time.After(limit):
		release()
		select {
		case err := <-done:
			t.Fatalf("%s did not return within %s (returned after %s, err=%v)", name, limit, time.Since(started), err)
		case <-time.After(testHangTimeout):
			t.Fatalf("%s did not return even after releasing the push", name)
		}
	}
	return 0
}

func requireProblemStatus(t *testing.T, err error, status int) *problem.Error {
	t.Helper()
	if err == nil {
		t.Fatalf("expected problem status %d, got nil error", status)
	}
	var perr *problem.Error
	if !errors.As(err, &perr) || perr == nil {
		t.Fatalf("error %v is not *problem.Error", err)
	}
	if perr.Status != status {
		t.Fatalf("problem status = %d, want %d (title=%q detail=%q)", perr.Status, status, perr.Title, perr.Detail)
	}
	return perr
}

func requireLandingEventCounts(t *testing.T, env *landingTestEnv, target string, landed, voided, external int) {
	t.Helper()
	counts := map[string]int{}
	for _, event := range env.events(t, target) {
		counts[event.Type]++
	}
	if counts["segment_landed"] != landed {
		t.Errorf("segment_landed events = %d, want %d; events = %+v", counts["segment_landed"], landed, env.events(t, target))
	}
	if counts["segment_voided"] != voided {
		t.Errorf("segment_voided events = %d, want %d; events = %+v", counts["segment_voided"], voided, env.events(t, target))
	}
	if counts["target_changed_externally"] != external {
		t.Errorf("target_changed_externally events = %d, want %d; events = %+v", counts["target_changed_externally"], external, env.events(t, target))
	}
}

// TestLandingCancelDuringBlockedPush checks cancelling the landing segment during a blocked push returns 409 and the segment still lands.
func TestLandingCancelDuringBlockedPush(t *testing.T) {
	env := newLandingTestEnv(t, nil)
	env.gh.setBranch("main", "base-0")
	env.seedTarget(t, "main", "base-0", func(row *targetRow) { row.NextBase = "head-1" })
	seg := env.seedSegment(t, "main", "train/main/1", "base-0", "head-1", "passed", "segment", nil, env.now)
	release, entered := blockLandingPush(t, env, func() { env.gh.setBranch("main", seg.Head) }, nil)
	tickDone := startLandingTick(t, env.svc, "main")
	waitLandingSignal(t, entered, "UpdateRef")

	var cancelErr error
	runLandingOperationWithin(t, landingOperationLimit, release, "Cancel", func() error {
		_, cancelErr = env.svc.Cancel(context.Background(), CancelRequest{ID: seg.ID, Reason: "stop", RequestedBy: "ops"})
		return cancelErr
	})
	requireLandingUnknownProblem(t, cancelErr, seg.ID)
	release()
	if err := waitLandingTick(t, tickDone); err != nil {
		t.Fatalf("TickNow: %v", err)
	}
	got := env.loadSegment(t, seg.ID)
	if got.State != "landed" || got.Ended == nil {
		t.Errorf("segment after release = state %q ended %v, want landed", got.State, got.Ended)
	}
	requireLandingEventCounts(t, env, "main", 1, 0, 0)
}

// TestLandingCancelLaterSegmentDuringBlockedPush checks cancelling a later segment during a blocked push succeeds without waiting.
func TestLandingCancelLaterSegmentDuringBlockedPush(t *testing.T) {
	env := newLandingTestEnv(t, nil)
	env.gh.setBranch("main", "base-0")
	env.seedTarget(t, "main", "base-0", func(row *targetRow) { row.NextBase = "head-2" })
	seg1 := env.seedSegment(t, "main", "train/main/1", "base-0", "head-1", "passed", "segment", nil, env.now.Add(-2*time.Minute))
	seg2 := env.seedSegment(t, "main", "train/main/2", "head-1", "head-2", "passed", "segment", nil, env.now.Add(-time.Minute))
	release, entered := blockLandingPush(t, env, func() { env.gh.setBranch("main", seg1.Head) }, nil)
	tickDone := startLandingTick(t, env.svc, "main")
	waitLandingSignal(t, entered, "UpdateRef")

	var resp CancelResponse
	var cancelErr error
	runLandingOperationWithin(t, landingOperationLimit, release, "Cancel later segment", func() error {
		resp, cancelErr = env.svc.Cancel(context.Background(), CancelRequest{ID: seg2.ID, Reason: "drop later", RequestedBy: "ops"})
		return cancelErr
	})
	if cancelErr != nil {
		t.Fatalf("Cancel later segment: %v", cancelErr)
	}
	if len(resp.VoidedSegments) != 1 || resp.VoidedSegments[0] != seg2.ID {
		t.Errorf("voided_segments = %v, want [%d]", resp.VoidedSegments, seg2.ID)
	}
	if resp.NextBase != seg1.Head {
		t.Errorf("next_base = %q, want %q", resp.NextBase, seg1.Head)
	}
	release()
	if err := waitLandingTick(t, tickDone); err != nil {
		t.Fatalf("TickNow: %v", err)
	}
	if got := env.loadSegment(t, seg1.ID); got.State != "landed" || got.Ended == nil {
		t.Errorf("first segment = state %q ended %v, want landed", got.State, got.Ended)
	}
	if got := env.loadSegment(t, seg2.ID); got.State != "voided" || got.Ended == nil {
		t.Errorf("second segment = state %q ended %v, want voided", got.State, got.Ended)
	}
	if target := env.loadTarget(t, "main"); target.NextBase != seg1.Head {
		t.Errorf("next_base after release = %q, want %q", target.NextBase, seg1.Head)
	}
}

// TestLandingPauseDuringBlockedPush checks pausing during a blocked push returns landing_segment_id and the segment still lands.
func TestLandingPauseDuringBlockedPush(t *testing.T) {
	env := newLandingTestEnv(t, nil)
	env.gh.setBranch("main", "base-0")
	env.seedTarget(t, "main", "base-0", func(row *targetRow) { row.NextBase = "head-1" })
	seg := env.seedSegment(t, "main", "train/main/1", "base-0", "head-1", "passed", "segment", nil, env.now)
	release, entered := blockLandingPush(t, env, func() { env.gh.setBranch("main", seg.Head) }, nil)
	tickDone := startLandingTick(t, env.svc, "main")
	waitLandingSignal(t, entered, "UpdateRef")

	var resp PauseResponse
	var pauseErr error
	runLandingOperationWithin(t, landingOperationLimit, release, "Pause", func() error {
		resp, pauseErr = env.svc.Pause(context.Background(), PauseRequest{Target: "main", Reason: "maintenance", RequestedBy: "ops"})
		return pauseErr
	})
	if pauseErr != nil {
		t.Fatalf("Pause: %v", pauseErr)
	}
	if resp.State != "paused" || resp.LandingSegmentID != seg.ID {
		t.Errorf("Pause response = %+v, want paused with landing_segment_id %d", resp, seg.ID)
	}
	release()
	if err := waitLandingTick(t, tickDone); err != nil {
		t.Fatalf("TickNow: %v", err)
	}
	if got := env.loadSegment(t, seg.ID); got.State != "landed" || got.Ended == nil {
		t.Errorf("segment after release = state %q ended %v, want landed", got.State, got.Ended)
	}
	if target := env.loadTarget(t, "main"); !target.Paused {
		t.Error("target is not paused after landing completed")
	}
	events := env.events(t, "main")
	if len(events) != 2 || events[0].Type != "target_paused" || events[1].Type != "segment_landed" {
		t.Errorf("events = %+v, want target_paused then segment_landed", events)
	}
}

// TestLandingActionsDuringBlockedPush checks pause, resume, accept, retry and submit all return within 2s during a blocked push.
func TestLandingActionsDuringBlockedPush(t *testing.T) {
	fixture := newSubmitGitFixture(t)
	base := fixture.base
	seg1Head := fixture.CommitBranch(base, "train/main/1", "seg1")
	seg2Head := fixture.CommitBranch(seg1Head, "train/main/2", "seg2")
	seg3Head := fixture.CommitBranch(seg2Head, "train/main/3", "seg3")
	seg4Head := fixture.CommitBranch(seg3Head, "train/main/4", "seg4")
	project := fixture.CloneProject()

	env := newLandingTestEnv(t, func(cfg *Config, _ *fakeGitHub) { cfg.PollInterval = time.Hour })
	env.svc.repoRoot = project
	env.gh.setBranch("main", base)
	env.gh.setBranch("train/main/4", seg4Head)
	env.seedTarget(t, "main", base, func(row *targetRow) {
		row.NextBase = seg3Head
		row.TargetHead = base
		row.LastLandedHead = base
	})
	seg1 := env.seedSegment(t, "main", "train/main/1", base, seg1Head, "passed", "segment", nil, env.now.Add(-3*time.Minute))
	seg2 := env.seedSegment(t, "main", "train/main/2", seg1Head, seg2Head, "failed", "segment", nil, env.now.Add(-2*time.Minute))
	seg3 := env.seedSegment(t, "main", "train/main/3", seg2Head, seg3Head, "failed", "segment", nil, env.now.Add(-time.Minute))
	failedRun := runRow{
		SegmentID:   seg3.ID,
		GitHubRunID: 701,
		RunAttempt:  1,
		URL:         "https://example.test/runs/701",
		Verdict:     "failed",
		Conclusion:  "failure",
	}
	supportInsertRun(t, env.db, env.st, &failedRun)
	runID := failedRun.ID
	if err := env.st.insertFailure(env.db, seg3.ID, failureRow{
		RunID:      &runID,
		Source:     "check_run",
		CheckName:  "unit",
		AppID:      1,
		Test:       "TestAction",
		Job:        "unit",
		Conclusion: "failure",
		LogURL:     "https://example.test/jobs/1",
		Evidence:   `{"check":"unit","source":"check_run"}`,
	}, `[]`, 0); err != nil {
		t.Fatalf("seeding failure for segment %d: %v", seg3.ID, err)
	}

	release, entered := blockLandingPush(t, env, func() { env.gh.setBranch("main", seg1.Head) }, nil)
	tickDone := startLandingTick(t, env.svc, "main")
	waitLandingSignal(t, entered, "UpdateRef")

	var pauseResp PauseResponse
	var pauseErr error
	runLandingOperationWithin(t, landingOperationLimit, release, "Pause", func() error {
		pauseResp, pauseErr = env.svc.Pause(context.Background(), PauseRequest{Target: "main", Reason: "maintenance", RequestedBy: "ops"})
		return pauseErr
	})
	if pauseErr != nil || pauseResp.State != "paused" {
		t.Fatalf("Pause response = %+v err=%v, want paused", pauseResp, pauseErr)
	}

	var resumeResp ResumeResponse
	var resumeErr error
	runLandingOperationWithin(t, landingOperationLimit, release, "Resume", func() error {
		resumeResp, resumeErr = env.svc.Resume(context.Background(), ResumeRequest{Target: "main", RequestedBy: "ops"})
		return resumeErr
	})
	if resumeErr != nil || resumeResp.State != "running" {
		t.Fatalf("Resume response = %+v err=%v, want running", resumeResp, resumeErr)
	}

	var acceptResp AcceptResponse
	var acceptErr error
	runLandingOperationWithin(t, landingOperationLimit, release, "Accept", func() error {
		acceptResp, acceptErr = env.svc.Accept(context.Background(), AcceptRequest{ID: seg2.ID, Reason: "known failure", RequestedBy: "ops"})
		return acceptErr
	})
	if acceptErr != nil || acceptResp.State != "passed" {
		t.Fatalf("Accept response = %+v err=%v, want passed", acceptResp, acceptErr)
	}

	var retryResp RetryResponse
	var retryErr error
	runLandingOperationWithin(t, landingOperationLimit, release, "Retry", func() error {
		retryResp, retryErr = env.svc.Retry(context.Background(), RetryRequest{ID: seg3.ID, RequestedBy: "ops"})
		return retryErr
	})
	if retryErr != nil || retryResp.State != "checking" {
		t.Fatalf("Retry response = %+v err=%v, want checking", retryResp, retryErr)
	}

	var submitResp SubmitResponse
	var submitErr error
	runLandingOperationWithin(t, landingOperationLimit, release, "Submit", func() error {
		submitResp, submitErr = env.svc.Submit(context.Background(), SubmitRequest{
			Target: "main", Branch: "train/main/4", Head: seg4Head, Base: seg3Head,
			Tag: "last", RequestedBy: "ops",
		})
		return submitErr
	})
	if submitErr != nil {
		t.Fatalf("Submit: %v", submitErr)
	}
	if submitResp.SegmentID <= 0 || submitResp.State != "accepted" {
		t.Fatalf("Submit response = %+v, want accepted", submitResp)
	}

	if target := env.loadTarget(t, "main"); target.Paused {
		t.Fatal("target is still paused before release")
	}
	if got := env.loadSegment(t, seg2.ID); got.State != "passed" {
		t.Fatalf("second segment state = %q, want passed", got.State)
	}
	if got := env.loadSegment(t, seg3.ID); got.State != "checking" {
		t.Fatalf("third segment state = %q, want checking", got.State)
	}
	release()
	if err := waitLandingTick(t, tickDone); err != nil {
		t.Fatalf("TickNow: %v", err)
	}

	if got := env.loadSegment(t, seg1.ID); got.State != "landed" || got.Ended == nil {
		t.Errorf("first segment = state %q ended %v, want landed", got.State, got.Ended)
	}
	for _, id := range []int64{seg2.ID, seg3.ID, submitResp.SegmentID} {
		got := env.loadSegment(t, id)
		if got.State == "voided" || got.Ended != nil {
			t.Errorf("segment %d = state %q ended %v, want open", id, got.State, got.Ended)
		}
	}
	target := env.loadTarget(t, "main")
	if target.Paused {
		t.Error("target is paused after release")
	}
	if target.NextBase != seg4Head {
		t.Errorf("next_base = %q, want %q", target.NextBase, seg4Head)
	}
	if attempts := env.gh.updateRefAttempts(); len(attempts) != 1 || attempts[0].SHA != seg1Head {
		t.Errorf("UpdateRef attempts = %+v, want one %s", attempts, seg1Head)
	}
	for _, event := range env.events(t, "main") {
		if event.Type == "segment_voided" || event.Type == "target_changed_externally" {
			t.Errorf("unexpected event after actions: %+v", event)
		}
	}
}

// TestLandingUrgentSubmitDuringBlockedPush checks an urgent insert that would void the landing segment returns 409 within 2s, one after its head is accepted, and one queued before a pending intent appears.
func TestLandingUrgentSubmitDuringBlockedPush(t *testing.T) {
	t.Run("insertion at target head returns 409", func(t *testing.T) {
		u := newUrgentUnknownEnv(t)
		defer u.releasePush()
		tickDone := u.startBlockedPush(t)
		var submitErr error
		runLandingOperationWithin(t, landingOperationLimit, u.releasePush, "urgent Submit", func() error {
			_, submitErr = u.env.svc.Submit(context.Background(), SubmitRequest{
				Target: "main", Branch: u.urgentBranch, Head: u.urgentHead, Base: u.base,
				RequestedBy: "tester", Mode: "urgent", Reason: "hotfix",
			})
			return submitErr
		})
		requireUrgentLandingUnknownProblem(t, submitErr, u.seg.ID)
		u.releasePush()
		if err := waitLandingTick(t, tickDone); err != nil {
			t.Fatalf("TickNow: %v", err)
		}
	})
	t.Run("pending intent after submit snapshot returns 409", func(t *testing.T) {
		u := newUrgentUnknownEnv(t)
		defer u.releasePush()
		release := blockActorTask(t, u.actor)

		outcomes := make(chan submitAsyncOutcome, 1)
		go func() {
			resp, err := u.env.svc.Submit(context.Background(), SubmitRequest{
				Target: "main", Branch: u.urgentBranch, Head: u.urgentHead, Base: u.base,
				RequestedBy: "tester", Mode: "urgent", Reason: "hotfix",
			})
			outcomes <- submitAsyncOutcome{resp: resp, err: err}
		}()
		waitForActorPending(t, u.actor, 2)
		seedPendingLandActionWithResult(t, u.env, u.seg, u.env.now, nil)
		release()

		outcome := awaitSubmit(t, outcomes, "queued urgent Submit")
		requireUrgentLandingUnknownProblem(t, outcome.err, u.seg.ID)
		if outcome.resp.SegmentID != 0 {
			t.Errorf("urgent Submit response = %+v, want zero response", outcome.resp)
		}
		if got := u.env.loadSegment(t, u.seg.ID); got.State != "passed" || got.Ended != nil {
			t.Errorf("landing segment after refusal = state %q ended %v, want passed", got.State, got.Ended)
		}
		open, err := u.env.st.openSegments(u.env.db, u.env.repo, "main")
		if err != nil {
			t.Fatalf("listing open segments: %v", err)
		}
		if len(open) != 1 || open[0].ID != u.seg.ID {
			t.Errorf("open segments = %+v, want only landing segment %d", open, u.seg.ID)
		}
		if lands := pendingLandActions(t, u.env); len(lands) != 1 {
			t.Errorf("pending land actions = %+v, want one", lands)
		}
		for _, event := range u.env.events(t, "main") {
			if event.Type == "segment_voided" || event.Type == "segment_accepted" {
				t.Errorf("unexpected event after refused urgent Submit: %+v", event)
			}
		}
	})
	t.Run("insertion at segment head is accepted", func(t *testing.T) {
		u := newUrgentUnknownEnv(t)
		defer u.releasePush()
		tickDone := u.startBlockedPush(t)
		var resp SubmitResponse
		var submitErr error
		runLandingOperationWithin(t, landingOperationLimit, u.releasePush, "urgent Submit", func() error {
			resp, submitErr = u.env.svc.Submit(context.Background(), SubmitRequest{
				Target: "main", Branch: u.urgentBranch, Head: u.urgentHead, Base: u.segHead,
				RequestedBy: "tester", Mode: "urgent", Reason: "hotfix",
			})
			return submitErr
		})
		if submitErr != nil {
			t.Fatalf("urgent Submit: %v", submitErr)
		}
		if resp.SegmentID <= 0 || resp.State != "accepted" {
			t.Fatalf("urgent Submit response = %+v, want accepted", resp)
		}
		u.releasePush()
		if err := waitLandingTick(t, tickDone); err != nil {
			t.Fatalf("TickNow: %v", err)
		}
		got := u.env.loadSegment(t, resp.SegmentID)
		if got.Ended != nil || (got.State != "accepted" && got.State != "checking") {
			t.Errorf("urgent segment state = %q ended %v, want open accepted or checking", got.State, got.Ended)
		}
	})
}

// TestLandingExternalPushDuringBlockedPush checks cancel returns 409, the conflict is recorded, and the next tick voids the segment.
func TestLandingExternalPushDuringBlockedPush(t *testing.T) {
	env := newLandingTestEnv(t, nil)
	env.gh.setBranch("main", "base-0")
	env.seedTarget(t, "main", "base-0", func(row *targetRow) { row.NextBase = "head-1" })
	seg := env.seedSegment(t, "main", "train/main/1", "base-0", "head-1", "passed", "segment", nil, env.now)
	release, entered := blockLandingPush(t, env, func() {
		env.gh.setBranch("main", "external-head")
	}, func(ctx context.Context) error {
		return &github.Error{Kind: github.Conflict, Status: 422, Message: "Update is not a fast forward", CurrentHead: "external-head"}
	})
	tickDone := startLandingTick(t, env.svc, "main")
	waitLandingSignal(t, entered, "UpdateRef")

	var cancelErr error
	runLandingOperationWithin(t, landingOperationLimit, release, "Cancel", func() error {
		_, cancelErr = env.svc.Cancel(context.Background(), CancelRequest{ID: seg.ID, Reason: "stop", RequestedBy: "ops"})
		return cancelErr
	})
	requireLandingUnknownProblem(t, cancelErr, seg.ID)
	release()
	if err := waitLandingTick(t, tickDone); err != nil {
		t.Fatalf("first TickNow: %v", err)
	}
	lands := landActions(t, env)
	if len(lands) != 1 || lands[0].Status != string(actionFailed) {
		t.Fatalf("land actions = %+v, want one failed", lands)
	}
	res := landingActionResult(t, lands[0])
	if res.ErrorKind != "conflict" || res.ConflictHead != "external-head" {
		t.Errorf("land result = %+v, want conflict external-head", res)
	}
	if err := env.svc.TickNow(context.Background(), "main"); err != nil {
		t.Fatalf("second TickNow: %v", err)
	}
	requireLandingEventCounts(t, env, "main", 0, 1, 1)
	if got := env.loadSegment(t, seg.ID); got.State != "voided" {
		t.Errorf("segment after second tick = %q, want voided", got.State)
	}
	var voided *Event
	for _, event := range env.events(t, "main") {
		if event.Type == "segment_voided" {
			ev := event
			voided = &ev
		}
	}
	if voided == nil || voided.Reason != "target_changed" {
		t.Errorf("segment_voided = %+v, want reason target_changed", voided)
	}
}

// TestLandingBranchReadBlockedCancelBeforeClaim checks cancel succeeds while a tick is blocked reading the second branch head and no push happens.
func TestLandingBranchReadBlockedCancelBeforeClaim(t *testing.T) {
	env := newLandingTestEnv(t, nil)
	env.gh.setBranch("main", "base-0")
	env.seedTarget(t, "main", "base-0", func(row *targetRow) { row.NextBase = "head-2" })
	seg1 := env.seedSegment(t, "main", "train/main/1", "base-0", "head-1", "passed", "segment", nil, env.now.Add(-2*time.Minute))
	seg2 := env.seedSegment(t, "main", "train/main/2", "head-1", "head-2", "passed", "segment", nil, env.now.Add(-time.Minute))

	entered := make(chan struct{})
	releaseCh := make(chan struct{})
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(releaseCh) }) }
	t.Cleanup(release)
	var mu sync.Mutex
	calls := 0
	env.gh.setBranchHook(func(ctx context.Context, branch string) (string, error, bool) {
		if branch != seg2.Branch {
			return "", nil, false
		}
		mu.Lock()
		calls++
		n := calls
		mu.Unlock()
		if n == 1 {
			close(entered)
			select {
			case <-releaseCh:
				return seg2.Head, nil, true
			case <-ctx.Done():
				return "", ctx.Err(), true
			}
		}
		return seg2.Head, nil, true
	})
	tickDone := startLandingTick(t, env.svc, "main")
	waitLandingSignal(t, entered, "second branch BranchHead")

	var resp CancelResponse
	var cancelErr error
	runLandingOperationWithin(t, landingOperationLimit, release, "Cancel", func() error {
		resp, cancelErr = env.svc.Cancel(context.Background(), CancelRequest{ID: seg1.ID, Reason: "stop", RequestedBy: "ops"})
		return cancelErr
	})
	if cancelErr != nil {
		t.Fatalf("Cancel: %v", cancelErr)
	}
	if len(resp.VoidedSegments) != 2 || resp.VoidedSegments[0] != seg1.ID || resp.VoidedSegments[1] != seg2.ID {
		t.Errorf("voided_segments = %v, want [%d %d]", resp.VoidedSegments, seg1.ID, seg2.ID)
	}
	release()
	if err := waitLandingTick(t, tickDone); err != nil {
		t.Fatalf("TickNow: %v", err)
	}
	if attempts := env.gh.updateRefAttempts(); len(attempts) != 0 {
		t.Errorf("UpdateRef attempts = %+v, want none", attempts)
	}
	if got := env.loadSegment(t, seg1.ID); got.State != "voided" {
		t.Errorf("first segment = %q, want voided", got.State)
	}
	var reasons []string
	for _, event := range env.events(t, "main") {
		if event.Type == "segment_voided" {
			reasons = append(reasons, event.Reason)
		}
	}
	if len(reasons) != 2 || reasons[0] != "cancelled" || reasons[1] != "superseded" {
		t.Errorf("segment_voided reasons = %v, want cancelled then superseded", reasons)
	}
}

// TestLandingSecondTickDuringBlockedPush checks a second TickNow waits for the work lock and the segment lands with one UpdateRef.
func TestLandingSecondTickDuringBlockedPush(t *testing.T) {
	env := newLandingTestEnv(t, nil)
	env.gh.setBranch("main", "base-0")
	env.seedTarget(t, "main", "base-0", func(row *targetRow) { row.NextBase = "head-1" })
	seg := env.seedSegment(t, "main", "train/main/1", "base-0", "head-1", "passed", "segment", nil, env.now)
	release, entered := blockLandingPush(t, env, func() { env.gh.setBranch("main", seg.Head) }, nil)
	firstDone := startLandingTick(t, env.svc, "main")
	waitLandingSignal(t, entered, "UpdateRef")

	secondDone := startLandingTick(t, env.svc, "main")
	lock := env.svc.workLock("main")
	deadline := time.Now().Add(testHangTimeout)
	for lock.waiting() < 1 {
		if time.Now().After(deadline) {
			t.Fatal("second TickNow did not wait for the target work lock")
		}
		time.Sleep(time.Millisecond)
	}
	release()
	if err := waitLandingTick(t, firstDone); err != nil {
		t.Fatalf("first TickNow: %v", err)
	}
	if err := waitLandingTick(t, secondDone); err != nil {
		t.Fatalf("second TickNow: %v", err)
	}
	attempts := env.gh.updateRefAttempts()
	if len(attempts) != 1 || attempts[0].SHA != seg.Head {
		t.Errorf("UpdateRef attempts = %+v, want one %s", attempts, seg.Head)
	}
	requireLandingEventCounts(t, env, "main", 1, 0, 0)
	if got := env.loadSegment(t, seg.ID); got.State != "landed" {
		t.Errorf("segment state = %q, want landed", got.State)
	}
}

// TestLandingWaitIdleDuringBlockedPush checks WaitIdle times out with the context error while a push is blocked.
func TestLandingWaitIdleDuringBlockedPush(t *testing.T) {
	env := newLandingTestEnv(t, nil)
	env.gh.setBranch("main", "base-0")
	env.seedTarget(t, "main", "base-0", func(row *targetRow) { row.NextBase = "head-1" })
	seg := env.seedSegment(t, "main", "train/main/1", "base-0", "head-1", "passed", "segment", nil, env.now)
	release, entered := blockLandingPush(t, env, func() { env.gh.setBranch("main", seg.Head) }, nil)
	tickDone := startLandingTick(t, env.svc, "main")
	waitLandingSignal(t, entered, "UpdateRef")

	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	err := env.svc.WaitIdle(ctx)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("WaitIdle error = %v, want context.DeadlineExceeded", err)
	}
	release()
	if err := waitLandingTick(t, tickDone); err != nil {
		t.Fatalf("TickNow: %v", err)
	}
}

// TestLandingStopDuringBlockedPushRestarts checks Stop returns within 2s during a blocked push and a restarted service verifies or pushes once.
func TestLandingStopDuringBlockedPushRestarts(t *testing.T) {
	for _, tc := range []struct {
		name          string
		remoteAdvance bool
		wantUpdates   int
	}{
		{name: "remote already at segment head", remoteAdvance: true, wantUpdates: 1},
		{name: "remote still at old head", remoteAdvance: false, wantUpdates: 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := supportTestConfig()
			cfg.PollInterval = time.Hour
			gh := &landingFakeGitHub{fakeGitHub: newFakeGitHub()}
			clk := newTestClock(supportTestTime)
			db := newStoreTestDB(t)
			svc1, _ := newSupportTestServiceWithDB(t, cfg, gh, clk, db)
			t.Cleanup(func() {
				ctx, cancel := context.WithTimeout(context.Background(), testHangTimeout)
				defer cancel()
				_ = svc1.Stop(ctx)
			})
			repo := svc1.repoKey()
			now := supportTestTime
			base := targetRow{
				Repo: repo, Target: "main", TargetHead: "base-0", LastLandedHead: "base-0",
				NextBase: "head-1", ObservedAt: supportTimePtr(now), Updated: now,
			}
			if err := svc1.store.createTarget(db, base); err != nil {
				t.Fatalf("creating target: %v", err)
			}
			gh.setBranch("main", "base-0")
			if err := svc1.Start(context.Background()); err != nil {
				t.Fatalf("Start first service: %v", err)
			}
			seg := segmentRow{
				Repo: repo, Target: "main", Branch: "train/main/1", Kind: "segment",
				Base: "base-0", Head: "head-1", RequestedBy: "tester", State: "passed",
				AcceptedAt: now.Add(-time.Minute),
			}
			if err := svc1.store.insertSegment(db, &seg); err != nil {
				t.Fatalf("inserting segment: %v", err)
			}
			gh.setBranch(seg.Branch, seg.Head)

			entered := make(chan struct{})
			releaseCh := make(chan struct{})
			var enterOnce, releaseOnce sync.Once
			release := func() { releaseOnce.Do(func() { close(releaseCh) }) }
			t.Cleanup(release)
			gh.setUpdateRefFn(func(ctx context.Context, branch, sha string) error {
				if tc.remoteAdvance {
					gh.setBranch("main", seg.Head)
				}
				enterOnce.Do(func() { close(entered) })
				select {
				case <-releaseCh:
					return nil
				case <-ctx.Done():
					return ctx.Err()
				}
			})
			tickDone := startLandingTick(t, svc1, "main")
			waitLandingSignal(t, entered, "first service UpdateRef")

			started := time.Now()
			stopCtx, cancelStop := context.WithTimeout(context.Background(), testHangTimeout)
			stopErr := svc1.Stop(stopCtx)
			cancelStop()
			elapsed := time.Since(started)
			if stopErr != nil {
				t.Fatalf("Stop first service: %v", stopErr)
			}
			if elapsed > landingOperationLimit {
				t.Fatalf("Stop took %s, want within %s", elapsed, landingOperationLimit)
			}
			release()
			select {
			case <-tickDone:
			case <-time.After(testHangTimeout):
				t.Fatal("first TickNow did not finish after Stop")
			}
			gh.setUpdateRefFn(nil)
			if pending := pendingLandActionsFor(t, svc1.store, db, repo, "main"); len(pending) != 1 {
				t.Fatalf("pending land intents after Stop = %+v, want one", pending)
			}

			svc2, _ := newSupportTestServiceWithDB(t, cfg, gh, clk, db)
			t.Cleanup(func() {
				ctx, cancel := context.WithTimeout(context.Background(), testHangTimeout)
				defer cancel()
				_ = svc2.Stop(ctx)
			})
			if err := svc2.Start(context.Background()); err != nil {
				t.Fatalf("Start second service: %v", err)
			}
			deadline := time.Now().Add(testHangTimeout)
			for {
				row, found, err := svc2.store.segmentByID(db, seg.ID)
				if err != nil {
					t.Fatalf("loading segment: %v", err)
				}
				if found && row.State == "landed" {
					break
				}
				if time.Now().After(deadline) {
					t.Fatalf("segment after restart = state %q, want landed", row.State)
				}
				time.Sleep(2 * time.Millisecond)
			}
			if attempts := gh.updateRefAttempts(); len(attempts) != tc.wantUpdates {
				t.Errorf("UpdateRef attempts = %+v, want %d", attempts, tc.wantUpdates)
			}
			events, err := svc2.store.eventsAfter(db, repo, "main", 0, 0, 0)
			if err != nil {
				t.Fatalf("loading events: %v", err)
			}
			landed := 0
			for _, event := range events {
				if event.Type == "segment_landed" {
					landed++
				}
			}
			if landed != 1 {
				t.Errorf("segment_landed events = %d, want 1; events = %+v", landed, events)
			}
		})
	}
}

func pendingLandActionsFor(t *testing.T, st *store, db *gorm.DB, repo, target string) []actionRow {
	t.Helper()
	var rows []actionRow
	if err := db.Table("actions").
		Where("repo = ? AND target = ? AND kind = ? AND status = ?", repo, target, actionKindLand, string(actionPending)).
		Order("id ASC").Find(&rows).Error; err != nil {
		t.Fatalf("loading pending land actions: %v", err)
	}
	return rows
}

// TestLandingRecordCommitFailureRetries checks a failed record commit leaves the intent pending and the next tick records landed without another push.
func TestLandingRecordCommitFailureRetries(t *testing.T) {
	env := newLandingTestEnv(t, nil)
	env.gh.setBranch("main", "base-0")
	env.seedTarget(t, "main", "base-0", func(row *targetRow) { row.NextBase = "head-1" })
	seg := env.seedSegment(t, "main", "train/main/1", "base-0", "head-1", "passed", "segment", nil, env.now)

	var fired atomic.Bool
	const callback = "test:fail_landing_record_once"
	if err := env.db.Callback().Update().Before("gorm:update").Register(callback, func(tx *gorm.DB) {
		if tx.Statement.Table == "segments" && !fired.Swap(true) {
			tx.AddError(errors.New("injected record commit failure"))
		}
	}); err != nil {
		t.Fatalf("registering callback: %v", err)
	}
	t.Cleanup(func() { env.db.Callback().Update().Remove(callback) })

	if err := env.svc.TickNow(context.Background(), "main"); err == nil {
		t.Fatal("first TickNow = nil, want record commit error")
	}
	pending := pendingLandActions(t, env)
	if len(pending) != 1 {
		t.Fatalf("pending land actions after record failure = %+v, want one", pending)
	}
	res := landingActionResult(t, pending[0])
	if res.UnknownAt == nil || !res.UnknownAt.Equal(env.now) {
		t.Errorf("pending unknown_at = %v, want %v", res.UnknownAt, env.now)
	}
	if got := env.loadSegment(t, seg.ID); got.State != "passed" || got.Ended != nil {
		t.Fatalf("segment after record failure = state %q ended %v, want passed", got.State, got.Ended)
	}

	if err := env.svc.TickNow(context.Background(), "main"); err != nil {
		t.Fatalf("second TickNow: %v", err)
	}
	if attempts := env.gh.updateRefAttempts(); len(attempts) != 1 || attempts[0].SHA != seg.Head {
		t.Errorf("UpdateRef attempts = %+v, want one %s", attempts, seg.Head)
	}
	if got := env.loadSegment(t, seg.ID); got.State != "landed" || got.Ended == nil {
		t.Errorf("segment after second tick = state %q ended %v, want landed", got.State, got.Ended)
	}
	if lands := landActions(t, env); len(lands) != 1 || lands[0].Status != string(actionDone) {
		t.Errorf("land actions = %+v, want one done", lands)
	}
	requireLandingEventCounts(t, env, "main", 1, 0, 0)
}

// TestLandingCancelTickRace checks concurrent cancel and TickNow produce either a voided segment without a push or a 409 and landed segment.
func TestLandingCancelTickRace(t *testing.T) {
	env := newLandingTestEnvWithDB(t, nil, newWALStoreTestDB(t))
	env.gh.setBranch("main", "base-0")
	env.seedTarget(t, "main", "base-0", func(row *targetRow) { row.NextBase = "base-0" })
	base := "base-0"
	landedRounds := 0
	voidedRounds := 0
	for round := 0; round < 50; round++ {
		head := fmt.Sprintf("head-%02d", round)
		branch := fmt.Sprintf("train/main/race-%02d", round)
		seg := env.seedSegment(t, "main", branch, base, head, "passed", "segment", nil, env.now.Add(time.Duration(round)*time.Second))

		start := make(chan struct{})
		type cancelResult struct {
			resp CancelResponse
			err  error
		}
		cancelDone := make(chan cancelResult, 1)
		tickDone := make(chan error, 1)
		go func() {
			<-start
			resp, err := env.svc.Cancel(context.Background(), CancelRequest{ID: seg.ID, Reason: "race", RequestedBy: "ops"})
			cancelDone <- cancelResult{resp: resp, err: err}
		}()
		go func() {
			<-start
			tickDone <- env.svc.TickNow(context.Background(), "main")
		}()
		close(start)

		var cancel cancelResult
		select {
		case cancel = <-cancelDone:
		case <-time.After(testHangTimeout):
			t.Fatalf("round %d: timed out waiting for Cancel", round)
		}
		select {
		case err := <-tickDone:
			if err != nil {
				t.Fatalf("round %d: TickNow: %v", round, err)
			}
		case <-time.After(testHangTimeout):
			t.Fatalf("round %d: timed out waiting for TickNow", round)
		}
		attemptsWithHead := 0
		for _, attempt := range env.gh.updateRefAttempts() {
			if attempt.SHA == head {
				attemptsWithHead++
			}
		}
		if cancel.err == nil {
			voidedRounds++
			if len(cancel.resp.VoidedSegments) != 1 || cancel.resp.VoidedSegments[0] != seg.ID {
				t.Fatalf("round %d: cancel voided = %v, want [%d]", round, cancel.resp.VoidedSegments, seg.ID)
			}
			if got := env.loadSegment(t, seg.ID); got.State != "voided" {
				t.Fatalf("round %d: segment state = %q, want voided", round, got.State)
			}
			if attemptsWithHead != 0 {
				t.Fatalf("round %d: UpdateRef called %d times with voided segment head %s", round, attemptsWithHead, head)
			}
		} else {
			landedRounds++
			perr := requireProblemStatus(t, cancel.err, http.StatusConflict)
			if perr.Title == "landing result is unknown" {
				if got := landingSegmentIDExtension(t, map[string]any(perr.Ext)); got != seg.ID {
					t.Fatalf("round %d: landing_segment_id = %d, want %d", round, got, seg.ID)
				}
			}
			if got := env.loadSegment(t, seg.ID); got.State != "landed" || got.Ended == nil {
				t.Fatalf("round %d: segment state = %q ended %v, want landed", round, got.State, got.Ended)
			}
			if attemptsWithHead != 1 {
				t.Fatalf("round %d: UpdateRef called %d times with landed segment head %s, want 1", round, attemptsWithHead, head)
			}
			base = head
		}
	}
	requireLandingEventCounts(t, env, "main", landedRounds, voidedRounds, 0)
}
