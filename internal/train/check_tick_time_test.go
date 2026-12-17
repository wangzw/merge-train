package train

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/wangzw/merge-train/internal/github"
)

func updateCheckLifecycleTarget(t *testing.T, env *checkLifecycleEnv, mutate func(*targetRow)) {
	t.Helper()
	row, found, err := env.st.targetByKey(env.db, env.repo, env.target)
	if err != nil || !found {
		t.Fatalf("loading target: found=%v err=%v", found, err)
	}
	mutate(&row)
	if err := env.st.updateTarget(env.db, row); err != nil {
		t.Fatalf("updating target: %v", err)
	}
}

func setCheckLifecycleDisabled(t *testing.T, env *checkLifecycleEnv, broken bool, disabled bool) {
	t.Helper()
	updateCheckLifecycleTarget(t, env, func(row *targetRow) {
		if broken {
			if disabled {
				since := env.now
				row.BrokenAt = &since
				row.BrokenHead = row.TargetHead
			} else {
				row.BrokenAt = nil
				row.BrokenHead = ""
				row.BrokenDetail = ""
				row.FixSegmentID = nil
			}
			return
		}
		if disabled {
			since := env.now
			row.Paused = true
			row.PausedSince = &since
			row.PausedReason = "schedule test"
		} else {
			row.Paused = false
			row.PausedSince = nil
			row.PausedReason = ""
		}
	})
}

// TestStartCheckReservationPausedOrBrokenTarget checks a segment admitted before a pause or breakage keeps its reservation through a rejected scheduling pass and through startCheck once restored.
func TestStartCheckReservationPausedOrBrokenTarget(t *testing.T) {
	cases := []struct {
		name   string
		broken bool
	}{
		{name: "paused", broken: false},
		{name: "broken", broken: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			limit := 1
			env := newCheckLifecycleWALEnv(t, func(cfg *Config, _ *checkLifecycleFakeGitHub) {
				cfg.MaxConcurrentJobs = &limit
			})
			env.seedTarget(nil)
			seg := env.seedSegment("train/main/reserve-"+tc.name, "head-"+tc.name, "segment", "accepted", nil, nil)
			ctx := context.Background()

			admissions, err := env.svc.collectScheduleAdmissions(ctx, env.arb, env.repo, env.now)
			if err != nil {
				t.Fatalf("first collectScheduleAdmissions: %v", err)
			}
			if len(admissions) != 1 || !admissions[0].Granted || admissions[0].Target != "main" || admissions[0].SegmentID != int(seg.ID) {
				t.Fatalf("first admissions = %+v, want one granted for segment %d", admissions, seg.ID)
			}
			if _, ok := arbiterTestReservation(env.arb, "main", int(seg.ID), arbiterHostedPool); !ok {
				t.Fatal("reservation missing after first admission")
			}

			setCheckLifecycleDisabled(t, env, tc.broken, true)
			if _, err := env.svc.collectScheduleAdmissions(ctx, env.arb, env.repo, env.now); err != nil {
				t.Fatalf("collectScheduleAdmissions while disabled: %v", err)
			}
			if _, ok := arbiterTestReservation(env.arb, "main", int(seg.ID), arbiterHostedPool); !ok {
				t.Fatal("reservation was released while target was paused or broken")
			}

			setCheckLifecycleDisabled(t, env, tc.broken, false)
			if err := startCheck(ctx, env.svc, env.arb, env.act, env.actor, admissions[0], env.now); err != nil {
				t.Fatalf("startCheck after restore: %v", err)
			}
			if got := env.segment(seg.ID); got.State != "checking" {
				t.Fatalf("segment state after restored startCheck = %q, want checking", got.State)
			}
			if _, ok := arbiterTestReservation(env.arb, "main", int(seg.ID), arbiterHostedPool); !ok {
				t.Fatal("reservation missing after restored startCheck")
			}
		})

		t.Run(tc.name+"-not-restored", func(t *testing.T) {
			limit := 1
			env := newCheckLifecycleWALEnv(t, func(cfg *Config, _ *checkLifecycleFakeGitHub) {
				cfg.MaxConcurrentJobs = &limit
			})
			env.seedTarget(nil)
			seg := env.seedSegment("train/main/reserve-"+tc.name+"-stay", "head-"+tc.name+"-stay", "segment", "accepted", nil, nil)
			ctx := context.Background()

			admissions, err := env.svc.collectScheduleAdmissions(ctx, env.arb, env.repo, env.now)
			if err != nil || len(admissions) != 1 || !admissions[0].Granted {
				t.Fatalf("first admissions = %+v err=%v, want one granted", admissions, err)
			}
			setCheckLifecycleDisabled(t, env, tc.broken, true)
			if _, err := env.svc.collectScheduleAdmissions(ctx, env.arb, env.repo, env.now); err != nil {
				t.Fatalf("collectScheduleAdmissions while disabled: %v", err)
			}
			if err := startCheck(ctx, env.svc, env.arb, env.act, env.actor, admissions[0], env.now); err != nil {
				t.Fatalf("startCheck while disabled: %v", err)
			}
			if got := env.segment(seg.ID); got.State != "accepted" {
				t.Fatalf("segment state after disabled startCheck = %q, want accepted", got.State)
			}
			if _, ok := arbiterTestReservation(env.arb, "main", int(seg.ID), arbiterHostedPool); ok {
				t.Fatal("reservation remained after disabled startCheck")
			}
			for _, row := range env.actions() {
				if row.Kind == actionKindCreateCheckRequest {
					t.Fatalf("create_check_request action was enqueued while disabled: %+v", row)
				}
			}
		})
	}
}

// TestStageScheduleConcurrentTestAndActorGoroutine checks scheduling from the test goroutine and an actor task yields one action and one reservation per segment.
func TestStageScheduleConcurrentTestAndActorGoroutine(t *testing.T) {
	const rounds = 100
	limit := rounds
	env := newCheckLifecycleWALEnv(t, func(cfg *Config, _ *checkLifecycleFakeGitHub) {
		cfg.MaxConcurrentJobs = &limit
	})
	env.seedTarget(nil)

	segmentIDs := make([]int64, 0, rounds)
	for round := 0; round < rounds; round++ {
		seg := env.seedSegment(
			fmt.Sprintf("train/main/concurrent-%d", round),
			fmt.Sprintf("head-concurrent-%d", round),
			"segment", "accepted", nil, nil,
		)
		segmentIDs = append(segmentIDs, seg.ID)
		ctx, cancel := context.WithTimeout(context.Background(), testHangTimeout)
		errs := make(chan error, 2)
		var wg sync.WaitGroup
		wg.Add(2)
		go func() {
			defer wg.Done()
			errs <- stageSchedule(ctx, env.svc, env.arb, env.act, env.actor, env.tickState(), env.now)
		}()
		go func() {
			defer wg.Done()
			errs <- env.actor.run(ctx, func() error {
				return stageSchedule(context.WithoutCancel(ctx), env.svc, env.arb, env.act, env.actor, env.tickState(), env.now)
			})
		}()
		wg.Wait()
		close(errs)
		cancel()
		for err := range errs {
			if err != nil {
				t.Fatalf("round %d stageSchedule: %v", round, err)
			}
		}
		if got := env.segment(seg.ID); got.State != "checking" {
			t.Fatalf("round %d segment state = %q, want checking", round, got.State)
		}
		if _, ok := arbiterTestReservation(env.arb, "main", int(seg.ID), arbiterHostedPool); !ok {
			t.Fatalf("round %d reservation missing", round)
		}
	}
	env.waitIdle()

	actions := env.actions()
	perSegment := make(map[int64]int)
	for _, row := range actions {
		if row.Kind != actionKindCreateCheckRequest {
			t.Fatalf("unexpected action kind %q", row.Kind)
		}
		var intent actionIntent
		decodeCheckLifecycleJSON(t, row.Intent, &intent)
		perSegment[intent.SegmentID]++
	}
	if len(perSegment) != rounds {
		t.Fatalf("segments with create actions = %d, want %d", len(perSegment), rounds)
	}
	for _, id := range segmentIDs {
		if perSegment[id] != 1 {
			t.Errorf("segment %d create_check_request actions = %d, want 1", id, perSegment[id])
		}
	}
	if got := env.arbiterReservationCount(); got != rounds {
		t.Errorf("arbiter reservations = %d, want %d", got, rounds)
	}
}

// TestTickCommitTimesAfterActorRelease checks tick stages sample event and state times inside the queued transaction.
func TestTickCommitTimesAfterActorRelease(t *testing.T) {
	const advance = 5 * time.Minute

	t.Run("failure timeout", func(t *testing.T) {
		env := newFailureActionsWALEnv(t, nil)
		env.seedTarget(nil)
		failedAt := env.now.Add(-31 * time.Minute)
		seg := env.seedSegment("train/main/commit-ft", "head-commit-ft", "segment", "failed", func(row *segmentRow) {
			row.FailedAt = &failedAt
		})
		st := env.tickStateAt(env.now)
		release := blockFailureActionsActor(t, env)
		defer release()
		done := make(chan error, 1)
		go func() {
			_, err := stageFailureTimeout(context.Background(), env.svc, env.arb, env.act, env.actor, st, env.now, 30*time.Minute)
			done <- err
		}()
		waitForActorPending(t, env.actor, 2)
		env.clk.Advance(advance)
		commitAt := env.now.Add(advance)
		release()
		select {
		case err := <-done:
			if err != nil {
				t.Fatalf("stageFailureTimeout: %v", err)
			}
		case <-time.After(testHangTimeout):
			t.Fatal("stageFailureTimeout did not finish")
		}
		got := env.segment(seg.ID)
		if got.State != "voided" || got.Ended == nil || !got.Ended.Equal(commitAt) {
			t.Fatalf("segment after failure timeout = %+v, want voided ended %v", got, commitAt)
		}
		events := env.events()
		if len(events) != 1 || events[0].Type != "segment_voided" || !events[0].At.Equal(commitAt) {
			t.Fatalf("events after failure timeout = %+v, want segment_voided at %v", events, commitAt)
		}
	})

	t.Run("target missing", func(t *testing.T) {
		env := newFailureActionsWALEnv(t, nil)
		env.seedTarget(nil)
		release := blockFailureActionsActor(t, env)
		defer release()
		done := make(chan error, 1)
		go func() {
			done <- env.actor.tickTargetMissing(context.Background(), newTargetSnapshot(env.targetRow()), env.now)
		}()
		waitForActorPending(t, env.actor, 2)
		env.clk.Advance(advance)
		commitAt := env.now.Add(advance)
		release()
		select {
		case err := <-done:
			if err != nil {
				t.Fatalf("tickTargetMissing: %v", err)
			}
		case <-time.After(testHangTimeout):
			t.Fatal("tickTargetMissing did not finish")
		}
		row := env.targetRow()
		if row.InvalidAt == nil || !row.InvalidAt.Equal(commitAt) {
			t.Fatalf("target invalid_at = %v, want %v", row.InvalidAt, commitAt)
		}
		events := env.events()
		sawMissing := false
		for _, ev := range events {
			if ev.Type == "target_missing" {
				sawMissing = true
				if !ev.At.Equal(commitAt) {
					t.Fatalf("target_missing at = %v, want %v", ev.At, commitAt)
				}
			}
		}
		if !sawMissing {
			t.Fatalf("events = %+v, want target_missing", events)
		}
	})

	t.Run("external change", func(t *testing.T) {
		env := newFailureActionsWALEnv(t, nil)
		env.seedTarget(nil)
		release := blockFailureActionsActor(t, env)
		defer release()
		done := make(chan error, 1)
		go func() {
			_, err := env.actor.judgeTargetHead(context.Background(), env.gh, "new-head", env.now)
			done <- err
		}()
		waitForActorPending(t, env.actor, 2)
		env.clk.Advance(advance)
		commitAt := env.now.Add(advance)
		release()
		select {
		case err := <-done:
			if err != nil {
				t.Fatalf("judgeTargetHead: %v", err)
			}
		case <-time.After(testHangTimeout):
			t.Fatal("judgeTargetHead did not finish")
		}
		row := env.targetRow()
		if row.TargetHead != "new-head" || !row.Updated.Equal(commitAt) {
			t.Fatalf("target after external change = %+v, want head new-head updated %v", row, commitAt)
		}
		events := env.events()
		sawExternal := false
		for _, ev := range events {
			if ev.Type == "target_changed_externally" {
				sawExternal = true
				if !ev.At.Equal(commitAt) {
					t.Fatalf("target_changed_externally at = %v, want %v", ev.At, commitAt)
				}
			}
		}
		if !sawExternal {
			t.Fatalf("events = %+v, want target_changed_externally", events)
		}
	})

	t.Run("branch change", func(t *testing.T) {
		env := newFailureActionsWALEnv(t, nil)
		env.seedTarget(nil)
		seg := env.seedSegment("train/main/commit-branch", "orig-head", "segment", "accepted", nil)
		env.gh.setBranch(seg.Branch, "changed-head")
		release := blockFailureActionsActor(t, env)
		defer release()
		done := make(chan error, 1)
		go func() {
			_, hookErr, err := env.actor.tickBranchHeads(context.Background(), env.gh, "orig-head", env.now)
			done <- errors.Join(hookErr, err)
		}()
		waitForActorPending(t, env.actor, 2)
		env.clk.Advance(advance)
		commitAt := env.now.Add(advance)
		release()
		select {
		case err := <-done:
			if err != nil {
				t.Fatalf("tickBranchHeads: %v", err)
			}
		case <-time.After(testHangTimeout):
			t.Fatal("tickBranchHeads did not finish")
		}
		got := env.segment(seg.ID)
		if got.State != "voided" || got.Ended == nil || !got.Ended.Equal(commitAt) {
			t.Fatalf("segment after branch change = %+v, want voided ended %v", got, commitAt)
		}
		row := env.targetRow()
		if !row.Updated.Equal(commitAt) {
			t.Fatalf("target updated = %v, want %v", row.Updated, commitAt)
		}
		events := env.events()
		if len(events) != 1 || events[0].Type != "segment_voided" || !events[0].At.Equal(commitAt) {
			t.Fatalf("events after branch change = %+v, want segment_voided at %v", events, commitAt)
		}
	})

	t.Run("poll checks", func(t *testing.T) {
		env := newCheckLifecycleWALEnv(t, nil)
		env.seedTarget(func(row *targetRow) {
			row.Paused = true
			row.PausedSince = supportTimePtr(env.now)
			row.PausedReason = "time test"
		})
		pr := 131
		seg := env.seedSegment("train/main/commit-poll", "head-commit-poll", "segment", "checking", &pr, nil)
		env.requireChecks(github.RequiredCheck{Context: "unit", AppID: 1})
		started := supportTestTime.Add(-2 * time.Minute)
		ended := supportTestTime.Add(-time.Minute)
		env.gh.setCheckRuns(seg.Head, github.CheckRun{
			ID: 631, Name: "unit", AppID: 1, Status: "completed", Conclusion: "success",
			CheckSuiteID: 700, HeadSHA: seg.Head, StartedAt: started, CompletedAt: ended,
		})
		run := checkLifecycleSuccessfulRun(seg, pr)
		env.gh.setWorkflowRuns(run)
		env.gh.setJobs(run.ID, github.Job{ID: 131, RunID: run.ID, Name: "unit", Status: "completed", Conclusion: "success", Labels: []string{"ubuntu-latest"}})
		st := env.tickState()
		release := blockActorTask(t, env.actor)
		defer release()
		done := make(chan error, 1)
		go func() {
			done <- stagePollChecks(context.Background(), env.svc, env.arb, env.act, env.actor, st, env.now)
		}()
		waitForActorPending(t, env.actor, 2)
		env.clk.Advance(advance)
		commitAt := env.now.Add(advance)
		release()
		select {
		case err := <-done:
			if err != nil {
				t.Fatalf("stagePollChecks: %v", err)
			}
		case <-time.After(testHangTimeout):
			t.Fatal("stagePollChecks did not finish")
		}
		events := env.events()
		wantTypes := []string{"run_started", "run_finished", "segment_passed"}
		if types := checkLifecycleEventTypes(events); !checkLifecycleEqualStrings(types, wantTypes) {
			t.Fatalf("event types = %v, want %v", types, wantTypes)
		}
		for i, ev := range events {
			if !ev.At.Equal(commitAt) {
				t.Errorf("event %d %s at = %v, want %v", i, ev.Type, ev.At, commitAt)
			}
		}
	})

	t.Run("finalize passed", func(t *testing.T) {
		env := newCheckLifecycleWALEnv(t, nil)
		env.seedTarget(nil)
		pr := 133
		seg := env.seedSegment("train/main/commit-final-pass", "head-final-pass", "segment", "checking", &pr, nil)
		st := env.tickState()
		release := blockActorTask(t, env.actor)
		defer release()
		done := make(chan error, 1)
		go func() {
			done <- finalizeCheckPassed(context.Background(), env.svc, env.arb, env.actor, "main", seg, st, checkEvaluation{State: checkStatePassed}, env.now)
		}()
		waitForActorPending(t, env.actor, 2)
		env.clk.Advance(advance)
		commitAt := env.now.Add(advance)
		release()
		select {
		case err := <-done:
			if err != nil {
				t.Fatalf("finalizeCheckPassed: %v", err)
			}
		case <-time.After(testHangTimeout):
			t.Fatal("finalizeCheckPassed did not finish")
		}
		events := env.events()
		if len(events) != 1 || events[0].Type != "segment_passed" || !events[0].At.Equal(commitAt) {
			t.Fatalf("events after finalizeCheckPassed = %+v, want segment_passed at %v", events, commitAt)
		}
	})

	t.Run("finalize failed", func(t *testing.T) {
		repo := newTestGitRepo(t)
		base := repo.Commit("base", map[string]string{"base.txt": "base\n"})
		head := repo.Commit("head", map[string]string{"change.txt": "change\n"})
		env := newCheckLifecycleWALEnv(t, nil)
		env.svc.repoRoot = repo.Dir()
		env.seedTarget(nil)
		seg := env.seedSegment("train/main/commit-final-fail", head, "segment", "checking", nil, func(row *segmentRow) {
			row.Base = base
			row.Head = head
		})
		st := env.tickState()
		release := blockActorTask(t, env.actor)
		defer release()
		done := make(chan error, 1)
		go func() {
			done <- finalizeCheckFailed(context.Background(), env.svc, env.arb, env.actor, "main", seg, st, checkEvaluation{State: checkStateFailed}, nil, env.now)
		}()
		waitForActorPending(t, env.actor, 2)
		env.clk.Advance(advance)
		commitAt := env.now.Add(advance)
		release()
		select {
		case err := <-done:
			if err != nil {
				t.Fatalf("finalizeCheckFailed: %v", err)
			}
		case <-time.After(testHangTimeout):
			t.Fatal("finalizeCheckFailed did not finish")
		}
		got := env.segment(seg.ID)
		if got.State != "failed" || got.FailedAt == nil || !got.FailedAt.Equal(commitAt) {
			t.Fatalf("segment after finalizeCheckFailed = %+v, want failed_at %v", got, commitAt)
		}
		events := env.events()
		if len(events) != 1 || events[0].Type != "segment_failed" || !events[0].At.Equal(commitAt) {
			t.Fatalf("events after finalizeCheckFailed = %+v, want segment_failed at %v", events, commitAt)
		}
	})
}
