package train

import (
	"context"
	"encoding/json"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"gorm.io/gorm"

	"github.com/wangzw/merge-train/internal/github"
)

func claimLandingWithLock(t *testing.T, actor *targetActor, st *tickState) (*landingClaim, error) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), testHangTimeout)
	defer cancel()
	unlock, err := actor.lockWork(ctx)
	if err != nil {
		t.Fatalf("acquiring work lock: %v", err)
	}
	defer unlock()
	return actor.claimLanding(context.Background(), st)
}

func recordLandingWithLock(t *testing.T, actor *targetActor, claim landingClaim, pushErr error) error {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), testHangTimeout)
	defer cancel()
	unlock, err := actor.lockWork(ctx)
	if err != nil {
		t.Fatalf("acquiring work lock: %v", err)
	}
	defer unlock()
	return actor.recordLanding(claim, pushErr)
}

func seedPendingLandActionWithResult(t *testing.T, env *landingTestEnv, seg segmentRow, created time.Time, result *actionResult) int64 {
	t.Helper()
	rawIntent, err := json.Marshal(actionIntent{
		Kind:      actionKindLand,
		Target:    seg.Target,
		SegmentID: seg.ID,
		Branch:    seg.Branch,
		Base:      seg.Base,
		Head:      seg.Head,
		SHA:       seg.Head,
	})
	if err != nil {
		t.Fatalf("encoding intent: %v", err)
	}
	resultJSON := ""
	if result != nil {
		raw, err := json.Marshal(result)
		if err != nil {
			t.Fatalf("encoding result: %v", err)
		}
		resultJSON = string(raw)
	}
	id, err := env.st.insertAction(env.db, actionRow{
		Repo:    env.repo,
		Target:  seg.Target,
		Kind:    actionKindLand,
		Intent:  string(rawIntent),
		Result:  resultJSON,
		Status:  string(actionPending),
		Created: utcTime(created),
	})
	if err != nil {
		t.Fatalf("seeding pending land action: %v", err)
	}
	return id
}

func requireClaimSkipped(t *testing.T, env *landingTestEnv, actor *targetActor, st *tickState, seg segmentRow, beforeTarget *targetRow) {
	t.Helper()
	beforeSeg := env.loadSegment(t, seg.ID)
	claim, err := claimLandingWithLock(t, actor, st)
	if err != nil {
		t.Fatalf("claimLanding error = %v, want nil", err)
	}
	if claim != nil {
		t.Fatalf("claimLanding = %+v, want nil", claim)
	}
	if lands := landingActionsByKind(env.actionRows(t, "main"), actionKindLand); len(lands) != 0 {
		t.Fatalf("land actions after skipped claim = %+v, want none", lands)
	}
	afterSeg := env.loadSegment(t, seg.ID)
	if afterSeg.State != beforeSeg.State || !sameTimePtr(afterSeg.Ended, beforeSeg.Ended) {
		t.Errorf("segment changed after skipped claim: before=%+v after=%+v", beforeSeg, afterSeg)
	}
	if beforeTarget != nil {
		afterTarget := env.loadTarget(t, "main")
		if afterTarget.TargetHead != beforeTarget.TargetHead ||
			afterTarget.LastLandedHead != beforeTarget.LastLandedHead ||
			afterTarget.NextBase != beforeTarget.NextBase ||
			afterTarget.Paused != beforeTarget.Paused ||
			!sameTimePtr(afterTarget.InvalidAt, beforeTarget.InvalidAt) {
			t.Errorf("target changed after skipped claim: before=%+v after=%+v", *beforeTarget, afterTarget)
		}
	}
}

func sameTimePtr(a, b *time.Time) bool {
	if a == nil || b == nil {
		return a == nil && b == nil
	}
	return a.Equal(*b)
}

// TestClaimLandingConditions checks each landing precondition skips the claim without writing.
func TestClaimLandingConditions(t *testing.T) {
	t.Run("target missing", func(t *testing.T) {
		env := newLandingTestEnv(t, nil)
		seg := env.seedSegment(t, "main", "train/main/1", "base-0", "head-1", "passed", "segment", nil, env.now)
		actor := env.actor(t, "main")
		requireClaimSkipped(t, env, actor, &tickState{}, seg, nil)
	})
	t.Run("target invalid", func(t *testing.T) {
		env := newLandingTestEnv(t, nil)
		invalid := env.now.Add(-time.Minute)
		env.seedTarget(t, "main", "base-0", func(row *targetRow) { row.InvalidAt = &invalid })
		seg := env.seedSegment(t, "main", "train/main/1", "base-0", "head-1", "passed", "segment", nil, env.now)
		actor := env.actor(t, "main")
		before := env.loadTarget(t, "main")
		requireClaimSkipped(t, env, actor, &tickState{}, seg, &before)
	})
	t.Run("target paused", func(t *testing.T) {
		env := newLandingTestEnv(t, nil)
		since := env.now
		env.seedTarget(t, "main", "base-0", func(row *targetRow) {
			row.Paused = true
			row.PausedSince = &since
			row.PausedReason = "maintenance"
		})
		seg := env.seedSegment(t, "main", "train/main/1", "base-0", "head-1", "passed", "segment", nil, env.now)
		actor := env.actor(t, "main")
		before := env.loadTarget(t, "main")
		requireClaimSkipped(t, env, actor, &tickState{}, seg, &before)
	})
	t.Run("first open segment not passed", func(t *testing.T) {
		env := newLandingTestEnv(t, nil)
		env.seedTarget(t, "main", "base-0", nil)
		seg := env.seedSegment(t, "main", "train/main/1", "base-0", "head-1", "checking", "segment", nil, env.now)
		actor := env.actor(t, "main")
		before := env.loadTarget(t, "main")
		requireClaimSkipped(t, env, actor, &tickState{}, seg, &before)
	})
	t.Run("target head differs from segment base", func(t *testing.T) {
		env := newLandingTestEnv(t, nil)
		env.seedTarget(t, "main", "base-0", nil)
		seg := env.seedSegment(t, "main", "train/main/1", "other-base", "head-1", "passed", "segment", nil, env.now)
		actor := env.actor(t, "main")
		before := env.loadTarget(t, "main")
		requireClaimSkipped(t, env, actor, &tickState{}, seg, &before)
	})
	t.Run("segment branch changed this round", func(t *testing.T) {
		env := newLandingTestEnv(t, nil)
		env.seedTarget(t, "main", "base-0", nil)
		seg := env.seedSegment(t, "main", "train/main/1", "base-0", "head-1", "passed", "segment", nil, env.now)
		actor := env.actor(t, "main")
		before := env.loadTarget(t, "main")
		requireClaimSkipped(t, env, actor, &tickState{BranchChanged: []int64{seg.ID}}, seg, &before)
	})
	t.Run("earlier unlanded blocking segment", func(t *testing.T) {
		env := newLandingTestEnv(t, nil)
		env.seedTarget(t, "main", "base-0", nil)
		earlier := env.seedSegment(t, "main", "train/main/earlier", "base-0", "head-0", "passed", "segment", nil, env.now.Add(-time.Minute))
		earlier.Ended = supportTimePtr(env.now)
		if err := env.st.updateSegment(env.db, earlier); err != nil {
			t.Fatalf("ending earlier segment: %v", err)
		}
		seg := env.seedSegment(t, "main", "train/main/1", "base-0", "head-1", "passed", "segment", nil, env.now)
		actor := env.actor(t, "main")
		before := env.loadTarget(t, "main")
		requireClaimSkipped(t, env, actor, &tickState{}, seg, &before)
	})
	t.Run("missing GitHub client", func(t *testing.T) {
		env := newLandingTestEnv(t, nil)
		env.seedTarget(t, "main", "base-0", nil)
		env.seedSegment(t, "main", "train/main/1", "base-0", "head-1", "passed", "segment", nil, env.now)
		env.svc.githubClient = nil
		env.svc.githubFactory = nil
		actor := env.actor(t, "main")
		claim, err := claimLandingWithLock(t, actor, &tickState{})
		if err == nil || claim != nil {
			t.Fatalf("claimLanding with missing client = (%+v, %v), want error", claim, err)
		}
		if lands := landingActionsByKind(env.actionRows(t, "main"), actionKindLand); len(lands) != 0 {
			t.Errorf("land actions after missing client = %+v, want none", lands)
		}
	})
}

// TestClaimLandingTargetHeadFallsBackToLastLandedHead checks an empty TargetHead claims from LastLandedHead and pushes the segment head.
func TestClaimLandingTargetHeadFallsBackToLastLandedHead(t *testing.T) {
	env := newLandingTestEnv(t, nil)
	env.gh.setBranch("main", "base-0")
	env.seedTarget(t, "main", "", func(row *targetRow) {
		row.LastLandedHead = "base-0"
		row.NextBase = "base-0"
	})
	seg := env.seedSegment(t, "main", "train/main/1", "base-0", "head-1", "passed", "segment", nil, env.now)
	env.gh.setBranch(seg.Branch, seg.Head)
	actor := env.actor(t, "main")

	claim, err := claimLandingWithLock(t, actor, &tickState{})
	if err != nil || claim == nil {
		t.Fatalf("claimLanding = (%+v, %v), want claim", claim, err)
	}
	if claim.SegmentID != seg.ID || claim.Base != "base-0" || claim.Head != "head-1" {
		t.Errorf("claim = %+v, want segment %d base-0 head-1", claim, seg.ID)
	}
	lands := landingActionsByKind(env.actionRows(t, "main"), actionKindLand)
	if len(lands) != 1 || lands[0].ID != claim.ActionID || lands[0].Status != string(actionPending) {
		t.Fatalf("land actions = %+v, want one pending %d", lands, claim.ActionID)
	}
	if err := env.svc.TickNow(context.Background(), "main"); err != nil {
		t.Fatalf("TickNow: %v", err)
	}
	attempts := env.gh.updateRefAttempts()
	if len(attempts) != 1 || attempts[0].Branch != "main" || attempts[0].SHA != seg.Head {
		t.Errorf("UpdateRef attempts = %+v, want one main %s", attempts, seg.Head)
	}
	if got := env.loadSegment(t, seg.ID); got.State != "landed" || got.Ended == nil {
		t.Errorf("segment after tick = state %q ended %v, want landed", got.State, got.Ended)
	}
}

// TestClaimLandingChecksConditionsInTransaction checks cancel and pause queued before a claim run first and make the claim skip.
func TestClaimLandingChecksConditionsInTransaction(t *testing.T) {
	t.Run("cancel", func(t *testing.T) {
		env := newLandingTestEnv(t, nil)
		env.seedTarget(t, "main", "base-0", func(row *targetRow) { row.NextBase = "head-1" })
		seg := env.seedSegment(t, "main", "train/main/1", "base-0", "head-1", "passed", "segment", nil, env.now)
		actor := env.actor(t, "main")
		release := blockActorTask(t, actor)

		cancelDone := make(chan error, 1)
		go func() {
			_, err := env.svc.Cancel(context.Background(), CancelRequest{ID: seg.ID, Reason: "stop", RequestedBy: "ops"})
			cancelDone <- err
		}()
		waitForActorPending(t, actor, 2)

		type claimResult struct {
			claim *landingClaim
			err   error
		}
		claimDone := make(chan claimResult, 1)
		go func() {
			unlock, err := actor.lockWork(context.Background())
			if err != nil {
				claimDone <- claimResult{err: err}
				return
			}
			defer unlock()
			claim, err := actor.claimLanding(context.Background(), &tickState{})
			claimDone <- claimResult{claim: claim, err: err}
		}()
		waitForActorPending(t, actor, 3)
		release()

		if err := <-cancelDone; err != nil {
			t.Fatalf("Cancel: %v", err)
		}
		result := <-claimDone
		if result.err != nil || result.claim != nil {
			t.Fatalf("claimLanding = (%+v, %v), want nil, nil", result.claim, result.err)
		}
		if lands := landingActionsByKind(env.actionRows(t, "main"), actionKindLand); len(lands) != 0 {
			t.Errorf("land actions = %+v, want none", lands)
		}
	})

	t.Run("pause", func(t *testing.T) {
		env := newLandingTestEnv(t, nil)
		env.seedTarget(t, "main", "base-0", func(row *targetRow) { row.NextBase = "head-1" })
		env.seedSegment(t, "main", "train/main/1", "base-0", "head-1", "passed", "segment", nil, env.now)
		actor := env.actor(t, "main")
		release := blockActorTask(t, actor)

		pauseDone := make(chan error, 1)
		go func() {
			_, err := env.svc.Pause(context.Background(), PauseRequest{Target: "main", Reason: "maintenance", RequestedBy: "ops"})
			pauseDone <- err
		}()
		waitForActorPending(t, actor, 2)

		type claimResult struct {
			claim *landingClaim
			err   error
		}
		claimDone := make(chan claimResult, 1)
		go func() {
			unlock, err := actor.lockWork(context.Background())
			if err != nil {
				claimDone <- claimResult{err: err}
				return
			}
			defer unlock()
			claim, err := actor.claimLanding(context.Background(), &tickState{})
			claimDone <- claimResult{claim: claim, err: err}
		}()
		waitForActorPending(t, actor, 3)
		release()

		if err := <-pauseDone; err != nil {
			t.Fatalf("Pause: %v", err)
		}
		result := <-claimDone
		if result.err != nil || result.claim != nil {
			t.Fatalf("claimLanding = (%+v, %v), want nil, nil", result.claim, result.err)
		}
		if !env.loadTarget(t, "main").Paused {
			t.Error("target is not paused after Pause returned")
		}
		if lands := landingActionsByKind(env.actionRows(t, "main"), actionKindLand); len(lands) != 0 {
			t.Errorf("land actions = %+v, want none", lands)
		}
	})
}

// TestClaimLandingSamplesUnknownAtInTransaction checks a queued claim samples the clock when its transaction runs.
func TestClaimLandingSamplesUnknownAtInTransaction(t *testing.T) {
	env := newLandingTestEnv(t, nil)
	env.seedTarget(t, "main", "base-0", func(row *targetRow) { row.NextBase = "head-1" })
	seg := env.seedSegment(t, "main", "train/main/1", "base-0", "head-1", "passed", "segment", nil, env.now)
	actor := env.actor(t, "main")
	release := blockActorTask(t, actor)

	type claimResult struct {
		claim *landingClaim
		err   error
	}
	claimDone := make(chan claimResult, 1)
	go func() {
		unlock, err := actor.lockWork(context.Background())
		if err != nil {
			claimDone <- claimResult{err: err}
			return
		}
		defer unlock()
		claim, err := actor.claimLanding(context.Background(), &tickState{})
		claimDone <- claimResult{claim: claim, err: err}
	}()
	waitForActorPending(t, actor, 2)
	const advance = 7 * time.Second
	env.clk.Advance(advance)
	release()

	result := <-claimDone
	if result.err != nil || result.claim == nil {
		t.Fatalf("claimLanding = (%+v, %v), want claim", result.claim, result.err)
	}
	if result.claim.PrevUnknownAt != nil {
		t.Errorf("PrevUnknownAt = %v, want nil", result.claim.PrevUnknownAt)
	}
	wantAt := env.now.Add(advance)
	row := env.loadActionRow(t, result.claim.ActionID)
	if row.Status != string(actionPending) {
		t.Fatalf("action status = %q, want pending", row.Status)
	}
	res := landingActionResult(t, row)
	if res.UnknownAt == nil || !res.UnknownAt.Equal(wantAt) {
		t.Errorf("unknown_at = %v, want %v", res.UnknownAt, wantAt)
	}
	if !row.Created.Equal(wantAt) {
		t.Errorf("action created = %v, want %v", row.Created, wantAt)
	}
	if result.claim.SegmentID != seg.ID || result.claim.Base != seg.Base || result.claim.Head != seg.Head {
		t.Errorf("claim = %+v, want segment %d base %s head %s", result.claim, seg.ID, seg.Base, seg.Head)
	}
}

// TestClaimLandingUnknownAtAndPrevUnknownAt checks new, reused unknown and reused timestamps-only intents carry the previous unknown time.
func TestClaimLandingUnknownAtAndPrevUnknownAt(t *testing.T) {
	t.Run("new intent", func(t *testing.T) {
		env := newLandingTestEnv(t, nil)
		env.seedTarget(t, "main", "base-0", func(row *targetRow) { row.NextBase = "head-1" })
		seg := env.seedSegment(t, "main", "train/main/1", "base-0", "head-1", "passed", "segment", nil, env.now)
		actor := env.actor(t, "main")
		env.clk.Advance(3 * time.Second)
		claim, err := claimLandingWithLock(t, actor, &tickState{})
		if err != nil || claim == nil {
			t.Fatalf("claimLanding = (%+v, %v), want claim", claim, err)
		}
		if claim.ActionID <= 0 || claim.SegmentID != seg.ID || claim.Base != "base-0" || claim.Head != "head-1" {
			t.Errorf("claim = %+v, want segment %d base-0 head-1", claim, seg.ID)
		}
		if claim.PrevUnknownAt != nil {
			t.Errorf("PrevUnknownAt = %v, want nil", claim.PrevUnknownAt)
		}
		row := env.loadActionRow(t, claim.ActionID)
		if res := landingActionResult(t, row); res.UnknownAt == nil || !res.UnknownAt.Equal(env.now.Add(3*time.Second)) {
			t.Errorf("unknown_at = %v, want %v", res.UnknownAt, env.now.Add(3*time.Second))
		}
	})

	t.Run("reused intent with unknown_at", func(t *testing.T) {
		env := newLandingTestEnv(t, nil)
		env.seedTarget(t, "main", "base-0", func(row *targetRow) { row.NextBase = "head-1" })
		seg := env.seedSegment(t, "main", "train/main/1", "base-0", "head-1", "passed", "segment", nil, env.now)
		actor := env.actor(t, "main")
		oldUnknown := env.now.Add(-25 * time.Second)
		id := seedPendingLandActionWithResult(t, env, seg, env.now.Add(-time.Minute), &actionResult{UnknownAt: &oldUnknown})
		env.clk.Advance(4 * time.Second)
		claim, err := claimLandingWithLock(t, actor, &tickState{})
		if err != nil || claim == nil {
			t.Fatalf("claimLanding = (%+v, %v), want claim", claim, err)
		}
		if claim.ActionID != id {
			t.Errorf("ActionID = %d, want reused %d", claim.ActionID, id)
		}
		if claim.PrevUnknownAt == nil || !claim.PrevUnknownAt.Equal(oldUnknown) {
			t.Errorf("PrevUnknownAt = %v, want %v", claim.PrevUnknownAt, oldUnknown)
		}
		if lands := landingActionsByKind(env.actionRows(t, "main"), actionKindLand); len(lands) != 1 {
			t.Fatalf("land actions = %+v, want one reused", lands)
		}
		row := env.loadActionRow(t, id)
		if res := landingActionResult(t, row); res.UnknownAt == nil || !res.UnknownAt.Equal(env.now.Add(4*time.Second)) {
			t.Errorf("unknown_at = %v, want %v", res.UnknownAt, env.now.Add(4*time.Second))
		}
	})

	t.Run("reused intent without unknown_at uses created", func(t *testing.T) {
		env := newLandingTestEnv(t, nil)
		env.seedTarget(t, "main", "base-0", func(row *targetRow) { row.NextBase = "head-1" })
		seg := env.seedSegment(t, "main", "train/main/1", "base-0", "head-1", "passed", "segment", nil, env.now)
		actor := env.actor(t, "main")
		created := env.now.Add(-40 * time.Second)
		id := seedPendingLandActionWithResult(t, env, seg, created, nil)
		env.clk.Advance(5 * time.Second)
		claim, err := claimLandingWithLock(t, actor, &tickState{})
		if err != nil || claim == nil {
			t.Fatalf("claimLanding = (%+v, %v), want claim", claim, err)
		}
		if claim.ActionID != id {
			t.Errorf("ActionID = %d, want reused %d", claim.ActionID, id)
		}
		if claim.PrevUnknownAt == nil || !claim.PrevUnknownAt.Equal(created) {
			t.Errorf("PrevUnknownAt = %v, want created %v", claim.PrevUnknownAt, created)
		}
		if lands := landingActionsByKind(env.actionRows(t, "main"), actionKindLand); len(lands) != 1 {
			t.Fatalf("land actions = %+v, want one reused", lands)
		}
		row := env.loadActionRow(t, id)
		if res := landingActionResult(t, row); res.UnknownAt == nil || !res.UnknownAt.Equal(env.now.Add(5*time.Second)) {
			t.Errorf("unknown_at = %v, want %v", res.UnknownAt, env.now.Add(5*time.Second))
		}
	})
}

func claimFreshLanding(t *testing.T, env *landingTestEnv) (*targetActor, landingClaim) {
	t.Helper()
	env.seedTarget(t, "main", "base-0", func(row *targetRow) { row.NextBase = "head-1" })
	seg := env.seedSegment(t, "main", "train/main/1", "base-0", "head-1", "passed", "segment", nil, env.now)
	actor := env.actor(t, "main")
	claim, err := claimLandingWithLock(t, actor, &tickState{})
	if err != nil || claim == nil {
		t.Fatalf("claimLanding = (%+v, %v), want claim", claim, err)
	}
	if claim.SegmentID != seg.ID {
		t.Fatalf("claim segment = %d, want %d", claim.SegmentID, seg.ID)
	}
	return actor, *claim
}

// TestRecordLandingRows checks success, determinate failure, restored unknown failure and unknown results.
func TestRecordLandingRows(t *testing.T) {
	t.Run("success records landed", func(t *testing.T) {
		env := newLandingTestEnv(t, nil)
		actor, claim := claimFreshLanding(t, env)
		if err := recordLandingWithLock(t, actor, claim, nil); err != nil {
			t.Fatalf("recordLanding success: %v", err)
		}
		if got := env.loadSegment(t, claim.SegmentID); got.State != "landed" || got.Ended == nil {
			t.Errorf("segment = state %q ended %v, want landed", got.State, got.Ended)
		}
		if target := env.loadTarget(t, "main"); target.TargetHead != "head-1" || target.LastLandedHead != "head-1" {
			t.Errorf("target = %+v, want head-1", target)
		}
		if row := env.loadActionRow(t, claim.ActionID); row.Status != string(actionDone) {
			t.Errorf("intent status = %q, want done", row.Status)
		}
		requireLandingEventCounts(t, env, "main", 1, 0, 0)
	})

	t.Run("success after previous unknown", func(t *testing.T) {
		env := newLandingTestEnv(t, nil)
		env.seedTarget(t, "main", "base-0", func(row *targetRow) { row.NextBase = "head-1" })
		seg := env.seedSegment(t, "main", "train/main/1", "base-0", "head-1", "passed", "segment", nil, env.now)
		actor := env.actor(t, "main")
		oldUnknown := env.now.Add(-20 * time.Second)
		seedPendingLandActionWithResult(t, env, seg, env.now.Add(-time.Minute), &actionResult{UnknownAt: &oldUnknown})
		claim, err := claimLandingWithLock(t, actor, &tickState{})
		if err != nil || claim == nil || claim.PrevUnknownAt == nil {
			t.Fatalf("claimLanding = (%+v, %v), want claim with PrevUnknownAt", claim, err)
		}
		if err := recordLandingWithLock(t, actor, *claim, nil); err != nil {
			t.Fatalf("recordLanding success: %v", err)
		}
		if got := env.loadSegment(t, seg.ID); got.State != "landed" {
			t.Errorf("segment state = %q, want landed", got.State)
		}
		if row := env.loadActionRow(t, claim.ActionID); row.Status != string(actionDone) {
			t.Errorf("intent status = %q, want done", row.Status)
		}
		requireLandingEventCounts(t, env, "main", 1, 0, 0)
	})

	t.Run("determinate failure without previous unknown fails intent", func(t *testing.T) {
		env := newLandingTestEnv(t, nil)
		actor, claim := claimFreshLanding(t, env)
		pushErr := &github.Error{Kind: github.Conflict, Status: 422, Message: "Update is not a fast forward", CurrentHead: "remote-head"}
		if err := recordLandingWithLock(t, actor, claim, pushErr); err != nil {
			t.Fatalf("recordLanding conflict: %v", err)
		}
		row := env.loadActionRow(t, claim.ActionID)
		if row.Status != string(actionFailed) || row.Finished == nil {
			t.Fatalf("intent = status %q finished %v, want failed with finished time", row.Status, row.Finished)
		}
		res := landingActionResult(t, row)
		if res.ErrorKind != "conflict" || res.ConflictHead != "remote-head" || res.UnknownAt != nil {
			t.Errorf("result = %+v, want conflict remote-head without unknown_at", res)
		}
		if got := env.loadSegment(t, claim.SegmentID); got.State != "passed" || got.Ended != nil {
			t.Errorf("segment = state %q ended %v, want passed", got.State, got.Ended)
		}
		requireLandingEventCounts(t, env, "main", 0, 0, 0)
	})

	t.Run("determinate failure after previous unknown restores intent", func(t *testing.T) {
		env := newLandingTestEnv(t, nil)
		env.seedTarget(t, "main", "base-0", func(row *targetRow) { row.NextBase = "head-1" })
		seg := env.seedSegment(t, "main", "train/main/1", "base-0", "head-1", "passed", "segment", nil, env.now)
		actor := env.actor(t, "main")
		oldUnknown := env.now.Add(-30 * time.Second)
		id := seedPendingLandActionWithResult(t, env, seg, env.now.Add(-time.Minute), &actionResult{UnknownAt: &oldUnknown})
		claim, err := claimLandingWithLock(t, actor, &tickState{})
		if err != nil || claim == nil || claim.PrevUnknownAt == nil {
			t.Fatalf("claimLanding = (%+v, %v), want claim with PrevUnknownAt", claim, err)
		}
		pushErr := &github.Error{Kind: github.Auth, Status: 403, Message: "Forbidden"}
		if err := recordLandingWithLock(t, actor, *claim, pushErr); err != nil {
			t.Fatalf("recordLanding failure after unknown: %v", err)
		}
		row := env.loadActionRow(t, id)
		if row.Status != string(actionPending) || row.Finished != nil {
			t.Fatalf("intent = status %q finished %v, want pending", row.Status, row.Finished)
		}
		res := landingActionResult(t, row)
		if res.UnknownAt == nil || !res.UnknownAt.Equal(oldUnknown) {
			t.Errorf("unknown_at = %v, want restored %v", res.UnknownAt, oldUnknown)
		}
		if res.ErrorKind != "" {
			t.Errorf("error_kind = %q, want empty", res.ErrorKind)
		}
		if got := env.loadSegment(t, seg.ID); got.State != "passed" || got.Ended != nil {
			t.Errorf("segment = state %q ended %v, want passed", got.State, got.Ended)
		}
		requireLandingEventCounts(t, env, "main", 0, 0, 0)
	})

	t.Run("unknown result does not commit", func(t *testing.T) {
		env := newLandingTestEnv(t, nil)
		actor, claim := claimFreshLanding(t, env)
		var writes atomic.Int32
		const callback = "test:count_landing_unknown_writes"
		recordWrite := func(tx *gorm.DB) { writes.Add(1) }
		_ = env.db.Callback().Query().Before("gorm:query").Register(callback, recordWrite)
		_ = env.db.Callback().Create().Before("gorm:create").Register(callback, recordWrite)
		_ = env.db.Callback().Update().Before("gorm:update").Register(callback, recordWrite)
		_ = env.db.Callback().Delete().Before("gorm:delete").Register(callback, recordWrite)
		t.Cleanup(func() {
			env.db.Callback().Query().Remove(callback)
			env.db.Callback().Create().Remove(callback)
			env.db.Callback().Update().Remove(callback)
			env.db.Callback().Delete().Remove(callback)
		})
		env.clk.Advance(10 * time.Second)
		pushErr := &github.Error{Kind: github.GitHub, Status: 502, Message: "bad gateway", MayHaveSucceeded: true}
		if err := recordLandingWithLock(t, actor, claim, pushErr); err != nil {
			t.Fatalf("recordLanding unknown: %v", err)
		}
		if writes.Load() != 0 {
			t.Errorf("database writes during unknown result = %d, want 0", writes.Load())
		}
		env.db.Callback().Query().Remove(callback)
		env.db.Callback().Create().Remove(callback)
		env.db.Callback().Update().Remove(callback)
		env.db.Callback().Delete().Remove(callback)
		row := env.loadActionRow(t, claim.ActionID)
		if row.Status != string(actionPending) || row.Finished != nil {
			t.Fatalf("intent = status %q finished %v, want pending", row.Status, row.Finished)
		}
		res := landingActionResult(t, row)
		if res.UnknownAt == nil || !res.UnknownAt.Equal(env.now) {
			t.Errorf("unknown_at = %v, want claim time %v", res.UnknownAt, env.now)
		}
		if got := env.loadSegment(t, claim.SegmentID); got.State != "passed" || got.Ended != nil {
			t.Errorf("segment = state %q ended %v, want passed", got.State, got.Ended)
		}
		requireLandingEventCounts(t, env, "main", 0, 0, 0)
	})
}

// TestRecordLandingRejectsEndedIntentOrSegment checks recording refuses to overwrite an ended intent or a segment that is no longer open passed.
func TestRecordLandingRejectsEndedIntentOrSegment(t *testing.T) {
	t.Run("intent already ended", func(t *testing.T) {
		env := newLandingTestEnv(t, nil)
		env.seedTarget(t, "main", "base-0", func(row *targetRow) { row.NextBase = "head-1" })
		seg := env.seedSegment(t, "main", "train/main/1", "base-0", "head-1", "passed", "segment", nil, env.now)
		actionID := landingSeedLandAction(t, env, seg, string(actionDone), actionResult{HeadSHA: seg.Head})
		actor := env.actor(t, "main")
		claim := landingClaim{ActionID: actionID, SegmentID: seg.ID, Base: seg.Base, Head: seg.Head}
		beforeTarget := env.loadTarget(t, "main")
		if err := recordLandingWithLock(t, actor, claim, nil); err == nil {
			t.Fatal("recordLanding = nil, want error for ended intent")
		}
		if got := env.loadSegment(t, seg.ID); got.State != "passed" || got.Ended != nil {
			t.Errorf("segment = state %q ended %v, want unchanged passed", got.State, got.Ended)
		}
		afterTarget := env.loadTarget(t, "main")
		if afterTarget.TargetHead != beforeTarget.TargetHead || afterTarget.LastLandedHead != beforeTarget.LastLandedHead || afterTarget.NextBase != beforeTarget.NextBase {
			t.Errorf("target changed: before=%+v after=%+v", beforeTarget, afterTarget)
		}
		if row := env.loadActionRow(t, actionID); row.Status != string(actionDone) {
			t.Errorf("intent status = %q, want unchanged done", row.Status)
		}
		requireLandingEventCounts(t, env, "main", 0, 0, 0)
	})

	t.Run("segment no longer open passed", func(t *testing.T) {
		env := newLandingTestEnv(t, nil)
		env.seedTarget(t, "main", "base-0", func(row *targetRow) { row.NextBase = "head-1" })
		seg := env.seedSegment(t, "main", "train/main/1", "base-0", "head-1", "passed", "segment", nil, env.now)
		actionID := seedPendingLandActionWithResult(t, env, seg, env.now, &actionResult{UnknownAt: &env.now})
		segRow := env.loadSegment(t, seg.ID)
		segRow.Ended = supportTimePtr(env.now)
		segRow.State = "voided"
		if err := env.st.updateSegment(env.db, segRow); err != nil {
			t.Fatalf("marking segment voided: %v", err)
		}
		actor := env.actor(t, "main")
		claim := landingClaim{ActionID: actionID, SegmentID: seg.ID, Base: seg.Base, Head: seg.Head}
		beforeTarget := env.loadTarget(t, "main")
		if err := recordLandingWithLock(t, actor, claim, nil); err == nil {
			t.Fatal("recordLanding = nil, want error for ended segment")
		}
		if got := env.loadSegment(t, seg.ID); got.State != "voided" || got.Ended == nil {
			t.Errorf("segment = state %q ended %v, want unchanged voided", got.State, got.Ended)
		}
		afterTarget := env.loadTarget(t, "main")
		if afterTarget.TargetHead != beforeTarget.TargetHead || afterTarget.LastLandedHead != beforeTarget.LastLandedHead {
			t.Errorf("target changed: before=%+v after=%+v", beforeTarget, afterTarget)
		}
		if row := env.loadActionRow(t, actionID); row.Status != string(actionPending) {
			t.Errorf("intent status = %q, want unchanged pending", row.Status)
		}
		requireLandingEventCounts(t, env, "main", 0, 0, 0)
	})
}

// TestClaimLandingIgnoresOtherTickStateFields checks the claim uses only the branch-changed set from tickState.
func TestClaimLandingIgnoresOtherTickStateFields(t *testing.T) {
	env := newLandingTestEnv(t, nil)
	env.seedTarget(t, "main", "base-0", func(row *targetRow) { row.NextBase = "head-1" })
	seg := env.seedSegment(t, "main", "train/main/1", "base-0", "head-1", "passed", "segment", nil, env.now)
	actor := env.actor(t, "main")
	invalid := env.now
	st := &tickState{
		Target: targetRow{InvalidAt: &invalid, Paused: true},
		Open:   nil,
		At:     env.now.Add(-time.Hour),
	}
	claim, err := claimLandingWithLock(t, actor, st)
	if err != nil || claim == nil {
		t.Fatalf("claimLanding = (%+v, %v), want claim", claim, err)
	}
	if claim.SegmentID != seg.ID {
		t.Errorf("claim segment = %d, want %d", claim.SegmentID, seg.ID)
	}
	if lands := landingActionsByKind(env.actionRows(t, "main"), actionKindLand); len(lands) != 1 {
		t.Errorf("land actions = %+v, want one", lands)
	}
}

func TestRecordLandingDeterminateFailureReturnsProblem(t *testing.T) {
	env := newLandingTestEnv(t, nil)
	actor, claim := claimFreshLanding(t, env)
	err := recordLandingWithLock(t, actor, claim, &github.Error{Kind: github.Auth, Status: 403, Message: "Forbidden"})
	if err == nil {
		t.Fatal("recordLanding auth failure = nil, want auth problem")
	}
	if errors.Is(err, context.Canceled) {
		t.Fatalf("recordLanding auth failure = %v, want problem", err)
	}
	if row := env.loadActionRow(t, claim.ActionID); row.Status != string(actionFailed) {
		t.Errorf("intent status = %q, want failed", row.Status)
	}
}
