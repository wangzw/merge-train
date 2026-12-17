package train

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"math"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"gorm.io/gorm"

	"github.com/wangzw/merge-train/internal/github"
	"github.com/wangzw/merge-train/internal/metrics"
)

type pipelineTickRecorder struct {
	mu      sync.Mutex
	samples []pipelineRecordedSample
}

type pipelineRecordedSample struct {
	name    string
	labels  metrics.Labels
	seconds float64
}

func (r *pipelineTickRecorder) RecordHistogram(name string, labels metrics.Labels, seconds float64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	copied := make(metrics.Labels, len(labels))
	for key, value := range labels {
		copied[key] = value
	}
	r.samples = append(r.samples, pipelineRecordedSample{name: name, labels: copied, seconds: seconds})
}

func (r *pipelineTickRecorder) snapshot() []pipelineRecordedSample {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]pipelineRecordedSample(nil), r.samples...)
}

type pipelineCountingGitHub struct {
	*fakeGitHub
	mu              sync.Mutex
	runnerCalls     [][]string
	inProgressCalls int
	inProgressBlock chan struct{}
	inProgressStart chan struct{}
}

func newPipelineCountingGitHub() *pipelineCountingGitHub {
	return &pipelineCountingGitHub{fakeGitHub: newFakeGitHub()}
}

func (g *pipelineCountingGitHub) Runners(ctx context.Context, labels []string) (github.RunnerStatus, error) {
	g.mu.Lock()
	g.runnerCalls = append(g.runnerCalls, append([]string(nil), labels...))
	g.mu.Unlock()
	return g.fakeGitHub.Runners(ctx, labels)
}

func (g *pipelineCountingGitHub) InProgressJobs(ctx context.Context) (int, error) {
	g.mu.Lock()
	g.inProgressCalls++
	start := g.inProgressStart
	block := g.inProgressBlock
	g.mu.Unlock()
	if start != nil {
		select {
		case start <- struct{}{}:
		default:
		}
	}
	if block != nil {
		select {
		case <-block:
		case <-ctx.Done():
			return 0, ctx.Err()
		}
	}
	return g.fakeGitHub.InProgressJobs(ctx)
}

func (g *pipelineCountingGitHub) runnerSnapshot() [][]string {
	g.mu.Lock()
	defer g.mu.Unlock()
	return append([][]string(nil), g.runnerCalls...)
}

func (g *pipelineCountingGitHub) inProgressSnapshot() int {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.inProgressCalls
}

func pipelineSeedTargetRow(t *testing.T, env *actorTestEnv, target, head string, mutate func(*targetRow)) targetRow {
	t.Helper()
	row := targetRow{
		Repo:           env.repo,
		Target:         target,
		TargetHead:     head,
		NextBase:       head,
		LastLandedHead: head,
		ObservedAt:     supportTimePtr(env.now.Add(-time.Hour)),
		Updated:        env.now,
	}
	if mutate != nil {
		mutate(&row)
	}
	if err := env.svc.store.createTarget(env.db, row); err != nil {
		t.Fatalf("creating target %s: %v", target, err)
	}
	env.gh.setBranch(target, head)
	return row
}

func pipelineSeedSegmentRow(t *testing.T, env *actorTestEnv, target, branch, base, head, kind, state string, checkPR *int, mutate func(*segmentRow)) segmentRow {
	t.Helper()
	row := segmentRow{
		Repo:        env.repo,
		Target:      target,
		Branch:      branch,
		Kind:        kind,
		Base:        base,
		Head:        head,
		RequestedBy: "tester",
		State:       state,
		CheckPR:     checkPR,
		AcceptedAt:  env.now,
	}
	if mutate != nil {
		mutate(&row)
	}
	if err := env.svc.store.insertSegment(env.db, &row); err != nil {
		t.Fatalf("inserting segment %s: %v", branch, err)
	}
	env.gh.setBranch(branch, head)
	return row
}

func pipelineSeedActionRow(t *testing.T, env *actorTestEnv, target, kind string, intent actionIntent, status string, result actionResult, created time.Time) int64 {
	t.Helper()
	intentRaw, err := json.Marshal(intent)
	if err != nil {
		t.Fatalf("encoding action intent: %v", err)
	}
	resultRaw := ""
	if status != string(actionPending) {
		raw, err := json.Marshal(result)
		if err != nil {
			t.Fatalf("encoding action result: %v", err)
		}
		resultRaw = string(raw)
	}
	id, err := env.svc.store.insertAction(env.db, actionRow{
		Repo:    env.repo,
		Target:  target,
		Kind:    kind,
		Intent:  string(intentRaw),
		Result:  resultRaw,
		Status:  status,
		Created: created,
	})
	if err != nil {
		t.Fatalf("inserting action %s: %v", kind, err)
	}
	return id
}

func pipelineWaitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(testHangTimeout)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(time.Millisecond)
	}
}

func waitForClockTimerCount(t *testing.T, c *testClock, want int) {
	t.Helper()
	deadline := time.Now().Add(testHangTimeout)
	for {
		c.mu.Lock()
		count := len(c.timers)
		c.mu.Unlock()
		if count >= want {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %d timers, have %d", want, count)
		}
		time.Sleep(time.Millisecond)
	}
}

func pipelineGitCommits(t *testing.T) (string, string, string) {
	t.Helper()
	repo := newTestGitRepo(t)
	base := repo.Commit("base", map[string]string{"base.txt": "base\n"})
	head := repo.Commit("change", map[string]string{"change.txt": "change\n"})
	return repo.Dir(), base, head
}

func pipelineSetupFailingCheck(env *actorTestEnv, head string, pr int) {
	env.gh.setRequiredChecks("main", github.RequiredChecks{
		All:    false,
		Checks: []github.RequiredCheck{{Context: "ci"}},
	})
	started := env.now.Add(-2 * time.Minute)
	ended := env.now.Add(-time.Minute)
	env.gh.setCheckRuns(head, github.CheckRun{
		ID: 11, Name: "ci", Status: "completed", Conclusion: "failure",
		CheckSuiteID: 77, HeadSHA: head, StartedAt: started, CompletedAt: ended,
	})
	env.gh.setWorkflowRuns(github.WorkflowRun{
		ID: 900, Name: "ci", Event: "pull_request", Status: "completed", Conclusion: "failure",
		HeadSHA: head, CheckSuiteID: 77, RunAttempt: 1, StartedAt: started, UpdatedAt: ended,
		URL: "https://example.test/runs/900", PullRequests: []int{pr},
	})
	env.gh.setJobs(900, github.Job{ID: 10, RunID: 900, Name: "ci", Status: "completed", Conclusion: "failure", Labels: []string{"ubuntu-latest"}})
	env.gh.setJobLog(10, "--- FAIL: TestFailure\n")
}

type pipelineUpdateRefErrorGitHub struct {
	*fakeGitHub
	err error
}

func (g *pipelineUpdateRefErrorGitHub) UpdateRef(context.Context, string, string) error {
	return g.err
}

// TestTickPipelinePollScheduleAndIdempotentRerun checks the pipeline starts accepted segments after polling and repeated ticks do not duplicate work.
func TestTickPipelinePollScheduleAndIdempotentRerun(t *testing.T) {
	limit := 2
	env := newActorTestEnv(t, func(cfg *Config, _ *fakeGitHub) {
		cfg.MaxConcurrentJobs = &limit
	})
	pipelineSeedTargetRow(t, env, "main", "head-0", nil)
	pr := 101
	checking := pipelineSeedSegmentRow(t, env, "main", "train/main/check", "head-0", "head-1", "segment", "checking", &pr, nil)
	accepted := pipelineSeedSegmentRow(t, env, "main", "train/main/accept", "head-1", "head-2", "segment", "accepted", nil, nil)
	env.start(t)
	ctx, cancel := context.WithTimeout(context.Background(), testHangTimeout)
	defer cancel()
	if err := env.svc.TickNow(ctx, "main"); err != nil {
		t.Fatalf("TickNow: %v", err)
	}
	if err := env.svc.WaitIdle(ctx); err != nil {
		t.Fatalf("WaitIdle: %v", err)
	}
	gotChecking, _, err := env.svc.store.segmentByID(env.db, checking.ID)
	if err != nil || gotChecking.State != "checking" {
		t.Fatalf("checking segment = %+v err=%v, want checking", gotChecking, err)
	}
	gotAccepted, _, err := env.svc.store.segmentByID(env.db, accepted.ID)
	if err != nil || gotAccepted.State != "checking" || gotAccepted.CheckPR == nil {
		t.Fatalf("scheduled segment = %+v err=%v, want checking with check_pr", gotAccepted, err)
	}
	actions := tickActions(t, env, "main")
	if len(actions) != 1 || actions[0].Kind != actionKindCreateCheckRequest || actions[0].Status != string(actionDone) {
		t.Fatalf("actions = %+v, want one done create_check_request", actions)
	}
	if calls := env.gh.ensureCheckRequestCalls(); calls != 1 {
		t.Errorf("EnsureCheckRequest calls = %d, want 1", calls)
	}
	row, _, err := env.svc.store.targetByKey(env.db, env.repo, "main")
	if err != nil || row.ObservedAt == nil || !row.ObservedAt.Equal(env.now) {
		t.Errorf("target observed_at = %v err=%v, want %v", row.ObservedAt, err, env.now)
	}
	eventsBefore := tickEvents(t, env, "main")
	if err := env.svc.TickNow(ctx, "main"); err != nil {
		t.Fatalf("second TickNow: %v", err)
	}
	if err := env.svc.WaitIdle(ctx); err != nil {
		t.Fatalf("second WaitIdle: %v", err)
	}
	if actionsAfter := tickActions(t, env, "main"); len(actionsAfter) != 1 {
		t.Errorf("actions after rerun = %+v, want unchanged", actionsAfter)
	}
	if eventsAfter := tickEvents(t, env, "main"); !reflect.DeepEqual(eventsAfter, eventsBefore) {
		t.Errorf("events after rerun = %+v, want unchanged %+v", eventsAfter, eventsBefore)
	}
	if calls := env.gh.ensureCheckRequestCalls(); calls != 1 {
		t.Errorf("EnsureCheckRequest calls after rerun = %d, want 1", calls)
	}
}

// TestTickPipelineStageOrdering checks poll, timeout, landing and breakage execute in the fixed design order.
func TestTickPipelineStageOrdering(t *testing.T) {
	t.Run("poll runs before timeout", func(t *testing.T) {
		env := newActorTestEnv(t, nil)
		repoRoot, base, head := pipelineGitCommits(t)
		env.svc.repoRoot = repoRoot
		pipelineSeedTargetRow(t, env, "main", base, nil)
		oldFailed := pipelineSeedSegmentRow(t, env, "main", "train/main/old-failed", base, head, "segment", "failed", nil, func(row *segmentRow) {
			failedAt := env.now.Add(-time.Hour)
			row.FailedAt = &failedAt
		})
		pr := 45
		checking := pipelineSeedSegmentRow(t, env, "main", "train/main/checking", base, head, "segment", "checking", &pr, nil)
		pipelineSetupFailingCheck(env, head, pr)
		env.start(t)
		if err := env.svc.TickNow(context.Background(), "main"); err != nil {
			t.Fatalf("TickNow: %v", err)
		}
		events := tickEvents(t, env, "main")
		types := eventTypes(events)
		if len(types) < 5 || types[0] != "run_started" || types[1] != "run_finished" || types[2] != "segment_failed" ||
			types[len(types)-2] != "segment_voided" || types[len(types)-1] != "segment_voided" {
			t.Fatalf("event order = %v, want poll events before timeout void events", types)
		}
		for _, id := range []int64{oldFailed.ID, checking.ID} {
			got, _, err := env.svc.store.segmentByID(env.db, id)
			if err != nil || got.State != "voided" || got.Ended == nil {
				t.Errorf("segment %d = %+v err=%v, want voided", id, got, err)
			}
		}
	})

	t.Run("timeout voids before landing", func(t *testing.T) {
		env := newActorTestEnv(t, nil)
		pipelineSeedTargetRow(t, env, "main", "head-0", nil)
		env.start(t)
		failedSeg := pipelineSeedSegmentRow(t, env, "main", "train/main/fail", "head-0", "head-1", "segment", "failed", nil, func(row *segmentRow) {
			failedAt := env.now.Add(-time.Hour)
			row.FailedAt = &failedAt
		})
		pipelineSeedSegmentRow(t, env, "main", "train/main/pass", "head-1", "head-2", "segment", "passed", nil, nil)
		env.svc.arb.Submit(segmentCandidate{
			Target: "main", SegmentID: int(failedSeg.ID), Kind: "segment",
			AcceptedAt: env.now, Pools: map[string]int{arbiterHostedPool: 1},
		})
		if results := env.svc.arb.Admit(env.now); len(results) != 1 || !results[0].Granted {
			t.Fatalf("initial Admit = %+v, want granted", results)
		}
		if err := env.svc.TickNow(context.Background(), "main"); err != nil {
			t.Fatalf("TickNow: %v", err)
		}
		open, err := env.svc.store.openSegments(env.db, env.repo, "main")
		if err != nil || len(open) != 0 {
			t.Fatalf("open segments = %+v err=%v, want none after timeout", open, err)
		}
		env.svc.arb.mu.Lock()
		held := 0
		for key := range env.svc.arb.reservations {
			if key.Target == "main" && key.SegmentID == int(failedSeg.ID) {
				held++
			}
		}
		env.svc.arb.mu.Unlock()
		if held != 0 {
			t.Errorf("reservations held after timeout void = %d, want 0 via segments-voided hook", held)
		}
		if calls := env.gh.updatedRefCalls(); len(calls) != 0 {
			t.Errorf("UpdateRef calls = %+v, want none", calls)
		}
		events := tickEvents(t, env, "main")
		if len(events) != 2 || events[0].Type != "segment_voided" || events[1].Type != "segment_voided" {
			t.Errorf("events = %+v, want two segment_voided", events)
		}
	})

	t.Run("landing precedes breakage check", func(t *testing.T) {
		env := newActorTestEnv(t, nil)
		pipelineSeedTargetRow(t, env, "main", "head-0", nil)
		seg := pipelineSeedSegmentRow(t, env, "main", "train/main/pass", "head-0", "head-1", "segment", "passed", nil, nil)
		env.gh.setRequiredChecks("main", github.RequiredChecks{
			All:    false,
			Checks: []github.RequiredCheck{{Context: "ci"}},
		})
		started := env.now.Add(-time.Minute)
		ended := env.now
		env.gh.setCheckRuns("head-1", github.CheckRun{
			ID: 21, Name: "ci", Status: "completed", Conclusion: "failure",
			CheckSuiteID: 88, HeadSHA: "head-1", StartedAt: started, CompletedAt: ended,
		})
		env.gh.setWorkflowRuns(github.WorkflowRun{
			ID: 901, Name: "ci", Event: "push", Status: "completed", Conclusion: "failure",
			HeadSHA: "head-1", CheckSuiteID: 88, RunAttempt: 1, StartedAt: started, UpdatedAt: ended,
			URL: "https://example.test/runs/901",
		})
		env.gh.setJobs(901, github.Job{ID: 20, RunID: 901, Name: "ci", Status: "completed", Conclusion: "failure", Labels: []string{"ubuntu-latest"}})
		env.gh.setJobLog(20, "--- FAIL: TestTarget\n")
		env.start(t)
		if err := env.svc.TickNow(context.Background(), "main"); err != nil {
			t.Fatalf("TickNow: %v", err)
		}
		got, _, err := env.svc.store.segmentByID(env.db, seg.ID)
		if err != nil || got.State != "landed" {
			t.Fatalf("segment = %+v err=%v, want landed", got, err)
		}
		target, _, err := env.svc.store.targetByKey(env.db, env.repo, "main")
		if err != nil {
			t.Fatalf("loading target: %v", err)
		}
		if target.TargetHead != "head-1" || target.BrokenAt == nil || !target.BrokenAt.Equal(env.now) || target.BrokenHead != "head-1" {
			t.Errorf("target after landing and breakage = %+v", target)
		}
		events := tickEvents(t, env, "main")
		if len(events) < 2 || events[0].Type != "segment_landed" || events[len(events)-1].Type != "target_breakage_opened" {
			t.Errorf("event types = %+v, want segment_landed then target_breakage_opened", eventTypes(events))
		}
		calls := env.gh.updatedRefCalls()
		if len(calls) != 1 || calls[0].Branch != "main" || calls[0].SHA != "head-1" {
			t.Errorf("UpdateRef calls = %+v, want main to head-1", calls)
		}
	})
}

func eventTypes(events []Event) []string {
	types := make([]string, len(events))
	for i, event := range events {
		types[i] = event.Type
	}
	return types
}

// TestTickPipelinePauseAndBreakageGating checks paused and broken targets gate scheduling and landing while checking continues.
func TestTickPipelinePauseAndBreakageGating(t *testing.T) {
	t.Run("paused target keeps passed accepted and polls checking", func(t *testing.T) {
		env := newActorTestEnv(t, nil)
		repoRoot, base, head := pipelineGitCommits(t)
		env.svc.repoRoot = repoRoot
		pipelineSeedTargetRow(t, env, "main", base, func(row *targetRow) {
			row.Paused = true
			row.PausedSince = supportTimePtr(env.now.Add(-time.Hour))
			row.PausedReason = "maintenance"
		})
		passed := pipelineSeedSegmentRow(t, env, "main", "train/main/passed", base, head, "segment", "passed", nil, nil)
		pr := 55
		checking := pipelineSeedSegmentRow(t, env, "main", "train/main/checking", base, head, "segment", "checking", &pr, nil)
		accepted := pipelineSeedSegmentRow(t, env, "main", "train/main/accepted", base, head, "segment", "accepted", nil, nil)
		pipelineSetupFailingCheck(env, head, pr)
		env.start(t)
		if err := env.svc.TickNow(context.Background(), "main"); err != nil {
			t.Fatalf("TickNow: %v", err)
		}
		for _, tc := range []struct {
			id    int64
			state string
		}{
			{passed.ID, "passed"},
			{checking.ID, "failed"},
			{accepted.ID, "accepted"},
		} {
			got, _, err := env.svc.store.segmentByID(env.db, tc.id)
			if err != nil || got.State != tc.state {
				t.Errorf("segment %d state = %q err=%v, want %q", tc.id, got.State, err, tc.state)
			}
		}
		if calls := env.gh.updatedRefCalls(); len(calls) != 0 {
			t.Errorf("UpdateRef calls = %+v, want none while paused", calls)
		}
		if actions := tickActions(t, env, "main"); len(actions) != 0 {
			t.Errorf("actions = %+v, want none while paused", actions)
		}
	})

	t.Run("broken target skips normal accepted but admits urgent", func(t *testing.T) {
		env := newActorTestEnv(t, nil)
		pipelineSeedTargetRow(t, env, "main", "head-0", func(row *targetRow) {
			since := env.now.Add(-time.Hour)
			row.BrokenAt = &since
			row.BrokenHead = "head-0"
			row.BrokenDetail = `[{"check":"ci","app_id":0,"source":"check_run","tests":[]}]`
		})
		normal := pipelineSeedSegmentRow(t, env, "main", "train/main/normal", "head-0", "head-1", "segment", "accepted", nil, nil)
		urgent := pipelineSeedSegmentRow(t, env, "main", "train/main/urgent", "head-1", "head-2", "urgent", "accepted", nil, nil)
		checking := pipelineSeedSegmentRow(t, env, "main", "train/main/checking", "head-2", "head-3", "segment", "checking", nil, nil)
		env.start(t)
		if err := env.svc.TickNow(context.Background(), "main"); err != nil {
			t.Fatalf("TickNow: %v", err)
		}
		gotNormal, _, _ := env.svc.store.segmentByID(env.db, normal.ID)
		gotUrgent, _, _ := env.svc.store.segmentByID(env.db, urgent.ID)
		gotChecking, _, _ := env.svc.store.segmentByID(env.db, checking.ID)
		if gotNormal.State != "accepted" {
			t.Errorf("normal segment state = %q, want accepted under breakage", gotNormal.State)
		}
		if gotUrgent.State != "checking" {
			t.Errorf("urgent segment state = %q, want checking under breakage", gotUrgent.State)
		}
		if gotChecking.State != "checking" {
			t.Errorf("checking segment state = %q, want checking to continue", gotChecking.State)
		}
		if target, _, _ := env.svc.store.targetByKey(env.db, env.repo, "main"); target.BrokenAt == nil {
			t.Error("breakage state was cleared unexpectedly")
		}
	})
}

// TestTickPipelineCrossTargetAdmission checks granted admissions are delivered to the actor of another target.
func TestTickPipelineCrossTargetAdmission(t *testing.T) {
	env := newActorTestEnv(t, nil)
	pipelineSeedTargetRow(t, env, "main", "head-0", nil)
	pipelineSeedTargetRow(t, env, "integ/a", "head-0", nil)
	mainSeg := pipelineSeedSegmentRow(t, env, "main", "train/main/one", "head-0", "head-1", "segment", "accepted", nil, nil)
	otherSeg := pipelineSeedSegmentRow(t, env, "integ/a", "train/integ/a/two", "head-0", "head-2", "segment", "accepted", nil, nil)
	env.start(t)
	env.svc.arb.Submit(segmentCandidate{
		Target:     "integ/a",
		SegmentID:  int(otherSeg.ID),
		Kind:       "segment",
		AcceptedAt: otherSeg.AcceptedAt,
	})
	if err := env.svc.TickNow(context.Background(), "main"); err != nil {
		t.Fatalf("TickNow: %v", err)
	}
	if err := env.svc.WaitIdle(context.Background()); err != nil {
		t.Fatalf("WaitIdle: %v", err)
	}
	gotMain, _, _ := env.svc.store.segmentByID(env.db, mainSeg.ID)
	gotOther, _, _ := env.svc.store.segmentByID(env.db, otherSeg.ID)
	if gotMain.State != "checking" || gotOther.State != "checking" {
		t.Errorf("segment states main=%q other=%q, want both checking", gotMain.State, gotOther.State)
	}
	if _, ok := env.svc.actorByTarget("integ/a"); !ok {
		t.Error("integ/a actor was not created for the granted admission")
	}
	actions := tickActions(t, env, "integ/a")
	if len(actions) != 1 || actions[0].Kind != actionKindCreateCheckRequest {
		t.Errorf("integ/a actions = %+v, want one create_check_request", actions)
	}
}

// TestTickPipelineStageFailurePreservesCommittedState checks a later landing failure keeps earlier poll commits and the base tick.
func TestTickPipelineStageFailurePreservesCommittedState(t *testing.T) {
	env := newActorTestEnv(t, nil)
	repoRoot, base, head := pipelineGitCommits(t)
	env.svc.repoRoot = repoRoot
	pipelineSeedTargetRow(t, env, "main", base, nil)
	passed := pipelineSeedSegmentRow(t, env, "main", "train/main/passed", base, head, "segment", "passed", nil, nil)
	pr := 65
	checking := pipelineSeedSegmentRow(t, env, "main", "train/main/checking", base, head, "segment", "checking", &pr, nil)
	pipelineSetupFailingCheck(env, head, pr)
	env.svc.githubClient = &pipelineUpdateRefErrorGitHub{
		fakeGitHub: env.gh,
		err:        &github.Error{Kind: github.BranchProtected, Status: 422, Message: "required status checks must pass"},
	}
	env.start(t)
	err := env.svc.TickNow(context.Background(), "main")
	if err == nil {
		t.Fatal("TickNow succeeded, want branch-protected error")
	}
	gotChecking, _, _ := env.svc.store.segmentByID(env.db, checking.ID)
	if gotChecking.State != "failed" {
		t.Errorf("checking segment state = %q, want committed failed state", gotChecking.State)
	}
	gotPassed, _, _ := env.svc.store.segmentByID(env.db, passed.ID)
	if gotPassed.State != "passed" {
		t.Errorf("passed segment state = %q, want passed", gotPassed.State)
	}
	if events := tickEvents(t, env, "main"); len(events) == 0 || events[len(events)-1].Type != "segment_failed" {
		t.Errorf("events = %+v, want committed segment_failed", eventTypes(events))
	}
	target, _, _ := env.svc.store.targetByKey(env.db, env.repo, "main")
	if target.ObservedAt == nil || !target.ObservedAt.Equal(env.now) {
		t.Errorf("base tick observed_at = %v, want %v", target.ObservedAt, env.now)
	}
}

// TestTickPipelineStartupSnapshotRebuildAndReconcile checks startup reads capacity, rebuilds reservations and reconciles pending actions.
func TestTickPipelineStartupSnapshotRebuildAndReconcile(t *testing.T) {
	cfg := supportTestConfig()
	cfg.PollInterval = time.Minute
	limit := 1
	cfg.MaxConcurrentJobs = &limit
	cfg.SelfHostedLabels = []string{"linux"}
	gh := newPipelineCountingGitHub()
	gh.setRunnerStatus(github.RunnerStatus{
		Total:   2,
		ByLabel: map[string]github.LabelCount{"linux": {Online: 2, Busy: 1}},
	})
	gh.setInProgressJobs(1)
	gh.setBranch("main", "head-0")
	gh.setBranch("train/main/old", "old-head")
	clk := newTestClock(supportTestTime)
	db := newStoreTestDB(t)
	svc, err := New(Options{
		Config:   cfg,
		RepoRoot: t.TempDir(),
		DB:       db,
		Logger:   slog.New(slog.NewTextHandler(io.Discard, nil)),
		Clock:    clk,
		GitHub:   gh,
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), testHangTimeout)
		defer cancel()
		_ = svc.Stop(ctx)
	})
	repo := svc.repoKey()
	target := targetRow{
		Repo: repo, Target: "main", TargetHead: "head-0", NextBase: "head-0", LastLandedHead: "head-0",
		ObservedAt: supportTimePtr(supportTestTime), Updated: supportTestTime,
	}
	if err := svc.store.createTarget(db, target); err != nil {
		t.Fatalf("creating target: %v", err)
	}
	pr := 77
	seg := segmentRow{
		Repo: repo, Target: "main", Branch: "train/main/check", Kind: "segment",
		Base: "head-0", Head: "head-1", RequestedBy: "tester", State: "checking", CheckPR: &pr, AcceptedAt: supportTestTime,
	}
	if err := svc.store.insertSegment(db, &seg); err != nil {
		t.Fatalf("inserting segment: %v", err)
	}
	gh.setBranch(seg.Branch, seg.Head)
	gh.setJobs(902,
		github.Job{ID: 1, RunID: 902, Name: "unit", Status: "in_progress", Labels: []string{"ubuntu-latest"}},
		github.Job{ID: 2, RunID: 902, Name: "native", Status: "in_progress", Labels: []string{"self-hosted", "linux"}},
	)
	run := runRow{
		SegmentID: seg.ID, GitHubRunID: 902, RunAttempt: 1, URL: "https://example.test/runs/902",
		Started: supportTimePtr(supportTestTime), DemandJSON: `{"hosted":1,"linux":1}`,
	}
	if err := svc.store.insertRun(db, &run); err != nil {
		t.Fatalf("inserting run: %v", err)
	}
	intent := actionIntent{Kind: actionKindDeleteBranch, Target: "main", Branch: "train/main/old"}
	intentRaw, _ := json.Marshal(intent)
	if _, err := svc.store.insertAction(db, actionRow{
		Repo: repo, Target: "main", Kind: actionKindDeleteBranch, Intent: string(intentRaw),
		Status: string(actionPending), Created: supportTestTime,
	}); err != nil {
		t.Fatalf("inserting pending action: %v", err)
	}
	if err := svc.Start(context.Background()); err != nil {
		t.Fatalf("Start: %v", err)
	}
	if calls := gh.runnerSnapshot(); len(calls) != 1 || !reflect.DeepEqual(calls[0], []string{"linux"}) {
		t.Errorf("Runners calls = %v, want one call with [linux]", calls)
	}
	if calls := gh.inProgressSnapshot(); calls != 1 {
		t.Errorf("InProgressJobs calls = %d, want 1", calls)
	}
	view := svc.arb.ResourceView()
	linux, ok := view["linux"]
	if !ok || linux.Online != 2 || linux.Busy != 1 || linux.Pending != 0 || linux.Available == nil || *linux.Available != 1 {
		t.Errorf("linux resource view = %+v, want online=2 busy=1 pending=0 available=1", linux)
	}
	hosted, ok := view["hosted"]
	if !ok || hosted.MaxConcurrentJobs == nil || *hosted.MaxConcurrentJobs != 1 || hosted.InProgress == nil || *hosted.InProgress != 1 || hosted.Pending != 0 || hosted.Available == nil || *hosted.Available != 0 {
		t.Errorf("hosted resource view = %+v, want max=1 in_progress=1 pending=0 available=0", hosted)
	}
	svc.arb.mu.Lock()
	reservationCount := len(svc.arb.reservations)
	states := make(map[arbiterReservationKey]string)
	runIDs := make(map[arbiterReservationKey]int64)
	for key, reservation := range svc.arb.reservations {
		states[key] = reservation.State
		runIDs[key] = reservation.RunID
	}
	svc.arb.mu.Unlock()
	if reservationCount != 2 {
		t.Errorf("rebuilt reservations = %d, want 2", reservationCount)
	}
	for _, pool := range []string{"hosted", "linux"} {
		key := arbiterReservationKey{Target: "main", SegmentID: int(seg.ID), Pool: pool}
		if states[key] != arbiterVisibleState || runIDs[key] != 902 {
			t.Errorf("reservation %+v state=%q run=%d, want visible/902", key, states[key], runIDs[key])
		}
	}
	if calls := gh.deletedBranchCalls(); len(calls) != 1 || calls[0] != "train/main/old" {
		t.Errorf("DeleteBranch calls = %v, want pending action reconciled on startup", calls)
	}
	var actions []actionRow
	if err := db.Table("actions").Order("id ASC").Find(&actions).Error; err != nil {
		t.Fatalf("reading actions: %v", err)
	}
	if len(actions) != 1 || actions[0].Status != string(actionDone) {
		t.Errorf("actions after startup reconcile = %+v, want done", actions)
	}
}

// TestTickPipelineCapacityPollExpiresPending checks the poller refreshes capacity, releases stale pending reservations and hands segments back to actors.
func TestTickPipelineCapacityPollExpiresPending(t *testing.T) {
	limit := 2
	env := newActorTestEnv(t, func(cfg *Config, gh *fakeGitHub) {
		cfg.PollInterval = time.Minute
		cfg.MaxConcurrentJobs = &limit
		cfg.SelfHostedLabels = []string{"linux"}
		gh.setRunnerStatus(github.RunnerStatus{
			Total:   3,
			ByLabel: map[string]github.LabelCount{"linux": {Online: 3, Busy: 1}},
		})
		gh.setInProgressJobs(1)
	})
	pipelineSeedTargetRow(t, env, "main", "head-0", nil)
	ext := &recordingTickExtension{next: env.svc.tickExtension}
	env.svc.tickExtension = ext
	env.svc.arb.Submit(segmentCandidate{
		Target:     "main",
		SegmentID:  99,
		Kind:       "segment",
		AcceptedAt: env.now,
		Pools:      map[string]int{arbiterHostedPool: 1},
	})
	if admissions := env.svc.arb.Admit(env.now.Add(-4 * time.Minute)); len(admissions) != 1 || !admissions[0].Granted {
		t.Fatalf("initial Admit = %+v, want granted", admissions)
	}
	poller, ok := env.svc.extensions[2].(*capacityPoller)
	if !ok {
		t.Fatalf("extensions[2] = %T, want *capacityPoller", env.svc.extensions[2])
	}
	if err := poller.Start(context.Background()); err != nil {
		t.Fatalf("poller Start: %v", err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), testHangTimeout)
		defer cancel()
		_ = poller.Stop(ctx)
	})
	env.clk.waitForAfter(t)
	env.clk.Advance(time.Minute)
	pipelineWaitFor(t, "expired handoff tick", func() bool {
		calls, _ := ext.snapshot()
		return calls >= 1
	})
	idleCtx, cancelIdle := context.WithTimeout(context.Background(), testHangTimeout)
	defer cancelIdle()
	if err := poller.WaitIdle(idleCtx); err != nil {
		t.Fatalf("poller WaitIdle: %v", err)
	}
	view := env.svc.arb.ResourceView()
	hosted := view["hosted"]
	if hosted.Pending != 0 || hosted.Available == nil || *hosted.Available != 1 || hosted.InProgress == nil || *hosted.InProgress != 1 {
		t.Errorf("hosted view after refresh and expiry = %+v, want pending=0 available=1 in_progress=1", hosted)
	}
	linux := view["linux"]
	if linux.Online != 3 || linux.Busy != 1 || linux.Available == nil || *linux.Available != 2 {
		t.Errorf("linux view after refresh = %+v, want online=3 busy=1 available=2", linux)
	}
	calls, states := ext.snapshot()
	if calls != 1 || states[0].Target.Target != "main" {
		t.Errorf("extension calls = %d states=%+v, want one reconcile for main", calls, states)
	}
	target, _, _ := env.svc.store.targetByKey(env.db, env.repo, "main")
	if target.ObservedAt == nil || !target.ObservedAt.Equal(env.now.Add(time.Minute)) {
		t.Errorf("target observed_at = %v, want %v", target.ObservedAt, env.now.Add(time.Minute))
	}
}

// TestTickDurationHistogramLabelsAndNilRecorder checks tick duration records the target label and skipping a nil recorder is safe.
func TestTickDurationHistogramLabelsAndNilRecorder(t *testing.T) {
	cfg := supportTestConfig()
	gh := newFakeGitHub()
	gh.setBranch("main", "head-0")
	clk := newTestClock(supportTestTime)
	rec := &pipelineTickRecorder{}
	db := newStoreTestDB(t)
	svc, err := New(Options{
		Config:   cfg,
		RepoRoot: t.TempDir(),
		DB:       db,
		Logger:   slog.New(slog.NewTextHandler(io.Discard, nil)),
		Clock:    clk,
		Recorder: rec,
		GitHub:   gh,
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), testHangTimeout)
		defer cancel()
		_ = svc.Stop(ctx)
	})
	repo := svc.repoKey()
	if err := svc.store.createTarget(db, targetRow{
		Repo: repo, Target: "main", TargetHead: "head-0", NextBase: "head-0", LastLandedHead: "head-0",
		ObservedAt: supportTimePtr(supportTestTime), Updated: supportTestTime,
	}); err != nil {
		t.Fatalf("creating target: %v", err)
	}
	svc.tickExtension = &recordingTickExtension{callback: func(context.Context, *targetActor, *tickState) error {
		clk.Advance(2 * time.Second)
		return nil
	}}
	if err := svc.TickNow(context.Background(), "main"); err != nil {
		t.Fatalf("TickNow: %v", err)
	}
	samples := rec.snapshot()
	if len(samples) != 1 {
		t.Fatalf("recorded samples = %+v, want one", samples)
	}
	sample := samples[0]
	if sample.name != "merge_train_tick_duration_seconds" || !reflect.DeepEqual(sample.labels, metrics.Labels{"target": "main"}) {
		t.Errorf("tick sample = %+v, want metric with target main", sample)
	}
	if math.Abs(sample.seconds-2) > 1e-9 {
		t.Errorf("tick duration = %v, want 2 seconds", sample.seconds)
	}
	svc.recorder = nil
	if err := svc.TickNow(context.Background(), "main"); err != nil {
		t.Fatalf("TickNow with nil recorder: %v", err)
	}
	if got := rec.snapshot(); len(got) != 1 {
		t.Errorf("samples after nil recorder = %+v, want unchanged", got)
	}
}

// TestTickPipelineWiring checks the service constructs and exposes the runtime components, hooks and status source.
func TestTickPipelineWiring(t *testing.T) {
	env := newActorTestEnv(t, nil)
	if env.svc.arb == nil || env.svc.act == nil {
		t.Fatalf("runtime components arb=%v act=%v, want both set", env.svc.arb, env.svc.act)
	}
	if _, ok := env.svc.tickExtension.(*pipelineDeps); !ok {
		t.Errorf("tickExtension = %T, want *pipelineDeps", env.svc.tickExtension)
	}
	if _, ok := env.svc.statusSource.(*serviceStatusSource); !ok {
		t.Errorf("statusSource = %T, want *serviceStatusSource", env.svc.statusSource)
	}
	hook, ok := env.svc.voidSegmentHook.(*postCommitHooks)
	if !ok || hook == nil {
		t.Fatalf("voidSegmentHook = %T, want *postCommitHooks", env.svc.voidSegmentHook)
	}
	if env.svc.pendingActionHook != hook || env.svc.targetMissingHook != hook {
		t.Errorf("hook wiring = void:%p pending:%p missing:%p, want shared hook", hook, env.svc.pendingActionHook, env.svc.targetMissingHook)
	}
	if hook.arb != env.svc.arb || hook.act != env.svc.act {
		t.Errorf("hook components = arb:%p act:%p, want %p/%p", hook.arb, hook.act, env.svc.arb, env.svc.act)
	}
	if len(env.svc.extensions) != 4 {
		t.Fatalf("extensions = %d, want 4", len(env.svc.extensions))
	}
	if _, ok := env.svc.extensions[0].(*cleanupLoop); !ok {
		t.Errorf("extensions[0] = %T, want *cleanupLoop", env.svc.extensions[0])
	}
	if _, ok := env.svc.extensions[1].(*actionExecutor); !ok {
		t.Errorf("extensions[1] = %T, want *actionExecutor", env.svc.extensions[1])
	}
	if _, ok := env.svc.extensions[2].(*capacityPoller); !ok {
		t.Errorf("extensions[2] = %T, want *capacityPoller", env.svc.extensions[2])
	}
	if _, ok := env.svc.extensions[3].(*runFollower); !ok {
		t.Errorf("extensions[3] = %T, want *runFollower", env.svc.extensions[3])
	}
	env.start(t)
	ctx, cancel := context.WithTimeout(context.Background(), testHangTimeout)
	defer cancel()
	if err := env.svc.WaitIdle(ctx); err != nil {
		t.Fatalf("WaitIdle after Start: %v", err)
	}
	if err := env.svc.Stop(ctx); err != nil {
		t.Fatalf("Stop: %v", err)
	}
	waitForGoroutineGone(t, "(*Service).tickerLoop")
	waitForGoroutineGone(t, "(*cleanupLoop).loop")
	waitForGoroutineGone(t, "(*capacityPoller).loop")
	waitForGoroutineGone(t, "(*runFollower).loop")
	waitForGoroutineGone(t, "(*actionExecutor).workerLoop")
}

// TestServiceStopStopsHookKickedActionExecutorBeforeStart checks Stop tears down a worker started by post-commit hooks before Start.
func TestServiceStopStopsHookKickedActionExecutorBeforeStart(t *testing.T) {
	env := newActorTestEnv(t, nil)
	if env.svc.pendingActionHook == nil {
		t.Fatal("pendingActionHook is nil")
	}
	if err := env.svc.pendingActionHook.PendingActions(context.Background(), "main", []int64{1}); err != nil {
		t.Fatalf("PendingActions: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), testHangTimeout)
	defer cancel()
	if err := env.svc.Stop(ctx); err != nil {
		t.Fatalf("Stop: %v", err)
	}
	waitForGoroutineGone(t, "(*actionExecutor).workerLoop")
}

// TestWaitIdleWaitsForArbiterQueueActionsAndPoller checks WaitIdle waits for the arbiter queue, executing actions and poller work.
func TestWaitIdleWaitsForArbiterQueueActionsAndPoller(t *testing.T) {
	t.Run("arbiter queue", func(t *testing.T) {
		env := newActorTestEnv(t, nil)
		env.start(t)
		env.svc.arb.Submit(segmentCandidate{Target: "main", SegmentID: 7, Kind: "segment", AcceptedAt: env.now})
		ctx, cancel := context.WithTimeout(context.Background(), 80*time.Millisecond)
		err := env.svc.WaitIdle(ctx)
		cancel()
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("WaitIdle with queued candidate = %v, want deadline exceeded", err)
		}
		env.svc.arb.Admit(env.now)
		ctx2, cancel2 := context.WithTimeout(context.Background(), testHangTimeout)
		defer cancel2()
		if err := env.svc.WaitIdle(ctx2); err != nil {
			t.Fatalf("WaitIdle after draining arbiter: %v", err)
		}
	})

	t.Run("executing action", func(t *testing.T) {
		env := newActorTestEnv(t, nil)
		env.start(t)
		started := make(chan struct{})
		release := make(chan struct{})
		var once sync.Once
		unblock := func() { once.Do(func() { close(release) }) }
		t.Cleanup(unblock)
		env.svc.act.Register(actionKindDeleteBranch, func(context.Context, *gorm.DB, actionRow) (actionResult, actionOutcome, error) {
			close(started)
			<-release
			return actionResult{}, actionDone, nil
		})
		pipelineSeedActionRow(t, env, "main", actionKindDeleteBranch, actionIntent{
			Kind: actionKindDeleteBranch, Target: "main", Branch: "train/main/old",
		}, string(actionPending), actionResult{}, env.now)
		env.svc.act.Kick()
		select {
		case <-started:
		case <-time.After(testHangTimeout):
			t.Fatal("action handler did not start")
		}
		ctx, cancel := context.WithTimeout(context.Background(), 80*time.Millisecond)
		err := env.svc.WaitIdle(ctx)
		cancel()
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("WaitIdle with executing action = %v, want deadline exceeded", err)
		}
		unblock()
		ctx2, cancel2 := context.WithTimeout(context.Background(), testHangTimeout)
		defer cancel2()
		if err := env.svc.WaitIdle(ctx2); err != nil {
			t.Fatalf("WaitIdle after action finished: %v", err)
		}
	})

	t.Run("poller refresh", func(t *testing.T) {
		cfg := supportTestConfig()
		cfg.PollInterval = time.Minute
		gh := newPipelineCountingGitHub()
		gh.setRunnerStatus(github.RunnerStatus{Total: 1, ByLabel: map[string]github.LabelCount{"linux": {Online: 1}}})
		cfg.SelfHostedLabels = []string{"linux"}
		start := make(chan struct{}, 1)
		release := make(chan struct{})
		gh.inProgressStart = start
		gh.inProgressBlock = release
		clk := newTestClock(supportTestTime)
		db := newStoreTestDB(t)
		svc, err := New(Options{
			Config: cfg, RepoRoot: t.TempDir(), DB: db,
			Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
			Clock:  clk, GitHub: gh,
		})
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		poller, ok := svc.extensions[2].(*capacityPoller)
		if !ok {
			t.Fatalf("poller extension = %T", svc.extensions[2])
		}
		done := make(chan error, 1)
		go func() {
			done <- poller.refreshOnce(context.Background())
		}()
		select {
		case <-start:
		case <-time.After(testHangTimeout):
			t.Fatal("poller did not start refresh")
		}
		ctx, cancel := context.WithTimeout(context.Background(), 80*time.Millisecond)
		err = svc.WaitIdle(ctx)
		cancel()
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("WaitIdle during poller refresh = %v, want deadline exceeded", err)
		}
		close(release)
		if err := <-done; err != nil {
			t.Fatalf("poller refresh: %v", err)
		}
		ctx2, cancel2 := context.WithTimeout(context.Background(), testHangTimeout)
		defer cancel2()
		if err := svc.WaitIdle(ctx2); err != nil {
			t.Fatalf("WaitIdle after poller refresh: %v", err)
		}
	})

	t.Run("run follower round", func(t *testing.T) {
		env := newRunFollowupEnv(t, nil)
		env.seedTarget(nil)
		seg := env.seedSegment("train/main/wait-idle-run", "head-wait-idle-run", "segment", "failed", nil, func(row *segmentRow) {
			row.AcceptedAt = supportTestTime.Add(-20 * time.Minute)
			row.Ended = supportTimePtr(supportTestTime.Add(-10 * time.Minute))
		})
		run := env.seedRun(seg.ID, runRow{
			GitHubRunID: 7991,
			Started:     supportTimePtr(supportTestTime.Add(-15 * time.Minute)),
		})
		started := make(chan struct{})
		release := make(chan struct{})
		var once sync.Once
		unblock := func() { once.Do(func() { close(release) }) }
		t.Cleanup(unblock)
		env.client.setAttemptHook(func(ctx context.Context, runID int64, attempt int) (github.WorkflowRun, error, bool) {
			close(started)
			select {
			case <-ctx.Done():
				return github.WorkflowRun{}, ctx.Err(), true
			case <-release:
				return followupAttemptRun(7991, 1, "in_progress", "", supportTestTime.Add(-15*time.Minute), supportTestTime.Add(-15*time.Minute), run.URL), nil, true
			}
		})
		roundDone := make(chan error, 1)
		go func() { roundDone <- env.follower().runRound(context.Background()) }()
		waitForSignal(t, started, "run follower WorkflowRunAttempt call")

		ctx, cancel := context.WithTimeout(context.Background(), 80*time.Millisecond)
		err := env.svc.WaitIdle(ctx)
		cancel()
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("WaitIdle during run follower round = %v, want deadline exceeded", err)
		}
		unblock()
		select {
		case err := <-roundDone:
			if err != nil {
				t.Fatalf("run follower runRound() error = %v", err)
			}
		case <-time.After(testHangTimeout):
			t.Fatal("run follower runRound did not return after release")
		}
		ctx2, cancel2 := context.WithTimeout(context.Background(), testHangTimeout)
		defer cancel2()
		if err := env.svc.WaitIdle(ctx2); err != nil {
			t.Fatalf("WaitIdle after run follower round: %v", err)
		}
	})
}

// TestStatusSnapshotConcreteSourceFields checks status exposes arbiter resources, persisted failure evidence, breakage and blocked details.
func TestStatusSnapshotConcreteSourceFields(t *testing.T) {
	t.Run("resources from arbiter view", func(t *testing.T) {
		limit := 2
		env := newActorTestEnv(t, func(cfg *Config, _ *fakeGitHub) {
			cfg.MaxConcurrentJobs = &limit
			cfg.SelfHostedLabels = []string{"linux"}
		})
		statusTestSeedTarget(t, env, nil)
		env.svc.arb.UpdateSnapshot(capacitySnapshot{
			SelfHosted:        map[string]runnerCapacity{"linux": {Online: 2, Busy: 1}},
			HostedInProgress:  1,
			MaxConcurrentJobs: &limit,
			PoolConflicts:     map[string]bool{},
			ObservedAt:        env.now,
		})
		env.svc.arb.Submit(segmentCandidate{Target: "main", SegmentID: 1, AcceptedAt: env.now, Pools: map[string]int{arbiterHostedPool: 1}})
		if results := env.svc.arb.Admit(env.now); len(results) != 1 || !results[0].Granted {
			t.Fatalf("Admit = %+v, want granted", results)
		}
		resp, err := env.svc.Status(context.Background(), StatusRequest{Target: "main"})
		if err != nil {
			t.Fatalf("Status: %v", err)
		}
		hosted, ok := resp.Resources["hosted"]
		if !ok || hosted.MaxConcurrentJobs == nil || *hosted.MaxConcurrentJobs != 2 ||
			hosted.InProgress == nil || *hosted.InProgress != 1 || hosted.Pending != 1 ||
			hosted.Available == nil || *hosted.Available != 0 {
			t.Errorf("hosted resources = %+v, want max=2 in_progress=1 pending=1 available=0", hosted)
		}
		linux, ok := resp.Resources["linux"]
		if !ok || linux.Online == nil || *linux.Online != 2 || linux.Busy == nil || *linux.Busy != 1 ||
			linux.Pending != 0 || linux.Available == nil || *linux.Available != 1 {
			t.Errorf("linux resources = %+v, want online=2 busy=1 pending=0 available=1", linux)
		}
	})

	t.Run("persisted failure evidence", func(t *testing.T) {
		env := newActorTestEnv(t, nil)
		statusTestSeedTarget(t, env, nil)
		seg := statusTestSeedSegment(t, env, "train/main/failed", func(row *segmentRow) {
			row.State = "failed"
		})
		run := runRow{
			SegmentID: seg.ID, GitHubRunID: 902, RunAttempt: 2, URL: "https://example.test/runs/902",
			Started: supportTimePtr(env.now),
		}
		supportInsertRun(t, env.db, env.svc.store, &run)
		diffJSON := `["a.go","b.go"]`
		internalRunID := run.ID
		for _, testName := range []string{"TestA", "TestB"} {
			if err := env.svc.store.insertFailure(env.db, seg.ID, failureRow{
				RunID: &internalRunID, Source: "check_run", CheckName: "unit", AppID: 15368,
				Test: testName, Job: "unit", Conclusion: "failure", LogURL: "https://example.test/jobs/10",
			}, diffJSON, 2); err != nil {
				t.Fatalf("inserting failure: %v", err)
			}
		}
		if err := env.svc.store.insertFailure(env.db, seg.ID, failureRow{
			Source: "commit_status", CheckName: "deploy", State: "failure", TargetURL: "https://example.test/status",
		}, diffJSON, 2); err != nil {
			t.Fatalf("inserting commit status failure: %v", err)
		}
		resp, err := env.svc.Status(context.Background(), StatusRequest{Target: "main"})
		if err != nil {
			t.Fatalf("Status: %v", err)
		}
		segStatus := resp.Segments[0]
		if segStatus.BlockedBy != "failure_pending" || segStatus.BlockedDetail != nil || segStatus.Failure == nil {
			t.Fatalf("segment status = %+v, want failure evidence", segStatus)
		}
		failure := segStatus.Failure
		if len(failure.Checks) != 2 {
			t.Fatalf("failure checks = %+v, want two", failure.Checks)
		}
		unit := failure.Checks[0]
		if unit.Check != "unit" || unit.Source != "check_run" || unit.RunID == nil || *unit.RunID != 902 ||
			unit.Job == nil || *unit.Job != "unit" || unit.Conclusion == nil || *unit.Conclusion != "failure" ||
			!reflect.DeepEqual(unit.Tests, []string{"TestA", "TestB"}) {
			t.Errorf("unit failure check = %+v", unit)
		}
		deploy := failure.Checks[1]
		if deploy.Check != "deploy" || deploy.Source != "commit_status" || deploy.State == nil || *deploy.State != "failure" ||
			deploy.TargetURL == nil || *deploy.TargetURL != "https://example.test/status" {
			t.Errorf("deploy failure check = %+v", deploy)
		}
		if !reflect.DeepEqual(failure.DiffFiles, []string{"a.go", "b.go"}) || failure.DiffFileCount != 2 || failure.Attempts != 2 {
			t.Errorf("failure metadata = %+v, want diff files a.go b.go count 2 attempts 2", failure)
		}
	})

	t.Run("broken and paused fields", func(t *testing.T) {
		env := newActorTestEnv(t, nil)
		pausedAt := env.now.Add(-30 * time.Minute)
		brokenAt := env.now.Add(-time.Hour)
		statusTestSeedTarget(t, env, func(row *targetRow) {
			row.Paused = true
			row.PausedSince = &pausedAt
			row.PausedReason = "maintenance"
			row.BrokenAt = &brokenAt
			row.BrokenHead = "bad-head"
			row.BrokenLastPassed = "good-head"
			row.BrokenDetail = `[{"check":"ci","app_id":7,"source":"check_run","tests":[]}]`
		})
		statusTestSeedSegment(t, env, "train/main/normal", func(row *segmentRow) {
			row.State = "accepted"
			row.Kind = "segment"
		})
		statusTestSeedSegment(t, env, "train/main/urgent", func(row *segmentRow) {
			row.State = "accepted"
			row.Kind = "urgent"
		})
		resp, err := env.svc.Status(context.Background(), StatusRequest{Target: "main"})
		if err != nil {
			t.Fatalf("Status: %v", err)
		}
		if resp.Broken == nil || !resp.Broken.Since.Equal(brokenAt) || resp.Broken.LastPassed != "good-head" ||
			len(resp.Broken.Failing) != 1 || resp.Broken.Failing[0].Check != "ci" || resp.Broken.Failing[0].AppID != 7 {
			t.Errorf("broken = %+v, want failing ci with app 7", resp.Broken)
		}
		if !resp.Paused.Paused || !resp.Paused.Since.Equal(pausedAt) || resp.Paused.Reason != "maintenance" {
			t.Errorf("paused = %+v, want since %v reason maintenance", resp.Paused, pausedAt)
		}
		normal := resp.Segments[0]
		if normal.BlockedBy != "breakage" || normal.BlockedDetail == nil || !strings.Contains(*normal.BlockedDetail, "broken since") || !strings.Contains(*normal.BlockedDetail, "ci") {
			t.Errorf("normal segment block = %s/%v, want breakage detail with ci", normal.BlockedBy, normal.BlockedDetail)
		}
		urgent := resp.Segments[1]
		if urgent.BlockedBy != "paused" || urgent.BlockedDetail == nil || !strings.Contains(*urgent.BlockedDetail, "maintenance") {
			t.Errorf("urgent segment block = %s/%v, want paused", urgent.BlockedBy, urgent.BlockedDetail)
		}
	})

	t.Run("branch protected resources waiting predecessor and none", func(t *testing.T) {
		t.Run("branch_protected detail from land action", func(t *testing.T) {
			env := newActorTestEnv(t, nil)
			statusTestSeedTarget(t, env, nil)
			seg := statusTestSeedSegment(t, env, "train/main/passed", func(row *segmentRow) {
				row.State = "passed"
			})
			pipelineSeedActionRow(t, env, "main", actionKindLand, actionIntent{
				Kind: actionKindLand, Target: "main", SegmentID: seg.ID, Head: seg.Head, SHA: seg.Head,
			}, string(actionFailed), actionResult{Error: "required status checks must pass", ErrorKind: "branch-protected"}, env.now)
			resp, err := env.svc.Status(context.Background(), StatusRequest{Target: "main"})
			if err != nil {
				t.Fatalf("Status: %v", err)
			}
			got := resp.Segments[0]
			if got.BlockedBy != "branch_protected" || got.BlockedDetail == nil || *got.BlockedDetail != "required status checks must pass" {
				t.Errorf("segment block = %s/%v, want branch_protected detail", got.BlockedBy, got.BlockedDetail)
			}
		})

		t.Run("resources blocked detail from arbiter", func(t *testing.T) {
			limit := 1
			env := newActorTestEnv(t, func(cfg *Config, _ *fakeGitHub) {
				cfg.MaxConcurrentJobs = &limit
			})
			statusTestSeedTarget(t, env, nil)
			statusTestSeedSegment(t, env, "train/main/accepted", func(row *segmentRow) {
				row.State = "accepted"
			})
			env.svc.arb.UpdateSnapshot(capacitySnapshot{
				SelfHosted:        map[string]runnerCapacity{},
				HostedInProgress:  1,
				MaxConcurrentJobs: &limit,
				PoolConflicts:     map[string]bool{},
				ObservedAt:        env.now,
			})
			resp, err := env.svc.Status(context.Background(), StatusRequest{Target: "main"})
			if err != nil {
				t.Fatalf("Status: %v", err)
			}
			got := resp.Segments[0]
			if got.BlockedBy != "resources" || got.BlockedDetail == nil || *got.BlockedDetail != "pool=hosted demand=1 available=0" {
				t.Errorf("segment block = %s/%v, want resources detail", got.BlockedBy, got.BlockedDetail)
			}
		})

		t.Run("waiting_for_check names", func(t *testing.T) {
			env := newActorTestEnv(t, nil)
			statusTestSeedTarget(t, env, nil)
			seg := statusTestSeedSegment(t, env, "train/main/checking", func(row *segmentRow) {
				row.State = "checking"
			})
			run := runRow{SegmentID: seg.ID, GitHubRunID: 903, RunAttempt: 1, Started: supportTimePtr(env.now)}
			supportInsertRun(t, env.db, env.svc.store, &run)
			for _, row := range []*checkRunRow{
				{RunID: int64Ptr(run.ID), SegmentID: seg.ID, CheckRunID: 1, Name: "unit", State: "in_progress"},
				{RunID: int64Ptr(run.ID), SegmentID: seg.ID, CheckRunID: 2, Name: "lint", State: "completed", Conclusion: "success"},
				{RunID: int64Ptr(run.ID), SegmentID: seg.ID, CheckRunID: 3, Name: "race", State: "queued"},
			} {
				if err := env.svc.store.insertCheckRun(env.db, row); err != nil {
					t.Fatalf("inserting check run: %v", err)
				}
			}
			resp, err := env.svc.Status(context.Background(), StatusRequest{Target: "main"})
			if err != nil {
				t.Fatalf("Status: %v", err)
			}
			got := resp.Segments[0]
			if got.BlockedBy != "waiting_for_check" || got.BlockedDetail == nil || *got.BlockedDetail != "2 required checks pending: unit, race" {
				t.Errorf("segment block = %s/%v, want waiting_for_check names", got.BlockedBy, got.BlockedDetail)
			}
		})

		t.Run("predecessor and none", func(t *testing.T) {
			env := newActorTestEnv(t, nil)
			statusTestSeedTarget(t, env, nil)
			first := statusTestSeedSegment(t, env, "train/main/first", func(row *segmentRow) {
				row.State = "passed"
			})
			statusTestSeedSegment(t, env, "train/main/second", func(row *segmentRow) {
				row.State = "passed"
			})
			statusTestSeedSegment(t, env, "train/main/free", func(row *segmentRow) {
				row.State = "accepted"
			})
			resp, err := env.svc.Status(context.Background(), StatusRequest{Target: "main"})
			if err != nil {
				t.Fatalf("Status: %v", err)
			}
			if got := resp.Segments[0]; got.BlockedBy != "none" || got.BlockedDetail != nil {
				t.Errorf("first segment block = %s/%v, want none/null", got.BlockedBy, got.BlockedDetail)
			}
			if got := resp.Segments[1]; got.BlockedBy != "predecessor_not_landed" || got.BlockedDetail == nil || *got.BlockedDetail != "1" {
				t.Errorf("second segment block = %s/%v, want predecessor 1", got.BlockedBy, got.BlockedDetail)
			}
			if got := resp.Segments[2]; got.BlockedBy != "none" || got.BlockedDetail != nil {
				t.Errorf("free accepted segment block = %s/%v, want none/null", got.BlockedBy, got.BlockedDetail)
			}
			if first.ID == 0 {
				t.Fatal("first segment ID missing")
			}
		})
	})
}

// TestStatusSnapshotObservedAtAndCursorUpdate checks a tick refreshes observed_at and cursor after persisted failure events.
func TestStatusSnapshotObservedAtAndCursorUpdate(t *testing.T) {
	env := newActorTestEnv(t, nil)
	repoRoot, base, head := pipelineGitCommits(t)
	env.svc.repoRoot = repoRoot
	statusTestSeedTarget(t, env, func(row *targetRow) {
		row.TargetHead = base
		row.NextBase = base
		row.LastLandedHead = base
		row.ObservedAt = supportTimePtr(env.now.Add(-time.Hour))
	})
	env.gh.setBranch("main", base)
	pr := 55
	seg := statusTestSeedSegment(t, env, "train/main/check", func(row *segmentRow) {
		row.Base = base
		row.Head = head
		row.State = "checking"
		row.CheckPR = &pr
		row.AcceptedAt = env.now
	})
	env.gh.setBranch(seg.Branch, head)
	pipelineSetupFailingCheck(env, head, pr)
	if err := env.svc.TickNow(context.Background(), "main"); err != nil {
		t.Fatalf("TickNow: %v", err)
	}
	events := tickEvents(t, env, "main")
	if len(events) == 0 {
		t.Fatal("tick appended no events")
	}
	resp, err := env.svc.Status(context.Background(), StatusRequest{Target: "main"})
	if err != nil {
		t.Fatalf("Status: %v", err)
	}
	if !resp.ObservedAt.Equal(env.now) {
		t.Errorf("observed_at = %v, want %v", resp.ObservedAt, env.now)
	}
	if resp.Cursor != events[len(events)-1].ID {
		t.Errorf("cursor = %d, want latest event %d", resp.Cursor, events[len(events)-1].ID)
	}
	if len(resp.Segments) != 1 || resp.Segments[0].State != "failed" || resp.Segments[0].Failure == nil {
		t.Fatalf("status segment = %+v, want failed with failure evidence", resp.Segments)
	}
	if len(resp.Segments[0].Failure.Checks) != 1 || resp.Segments[0].Failure.Checks[0].Check != "ci" {
		t.Errorf("failure checks = %+v, want ci", resp.Segments[0].Failure.Checks)
	}
	if !reflect.DeepEqual(resp.Segments[0].Failure.DiffFiles, []string{"change.txt"}) {
		t.Errorf("failure diff files = %v, want [change.txt]", resp.Segments[0].Failure.DiffFiles)
	}
}

// TestStatusWaitingForCheckPersistsRequiredPendingInfo checks waiting_for_check includes missing check runs and pending statuses.
func TestStatusWaitingForCheckPersistsRequiredPendingInfo(t *testing.T) {
	t.Run("missing check run and pending commit status", func(t *testing.T) {
		env := newActorTestEnv(t, nil)
		statusTestSeedTarget(t, env, nil)
		seg := statusTestSeedSegment(t, env, "train/main/wait-status", func(row *segmentRow) {
			row.State = "checking"
		})
		env.gh.setRequiredChecks("main", github.RequiredChecks{
			All: false,
			Checks: []github.RequiredCheck{
				{Context: "unit", AppID: 1},
				{Context: "lint", AppID: 1},
				{Context: "ci/status", AppID: 0},
			},
		})
		started := env.now.Add(-time.Minute)
		ended := env.now.Add(-30 * time.Second)
		env.gh.setCheckRuns(seg.Head, github.CheckRun{
			ID: 6201, Name: "unit", AppID: 1, Status: "completed", Conclusion: "success",
			CheckSuiteID: 8200, HeadSHA: seg.Head, StartedAt: started, CompletedAt: ended,
		})
		env.gh.setCommitStatuses(seg.Head, github.CommitStatus{Context: "ci/status", State: "pending", CreatedAt: env.now})
		actor := env.defaultActor(t)
		st, err := actor.committedTickState(env.now)
		if err != nil {
			t.Fatalf("building tick state: %v", err)
		}
		if err := stagePollChecks(context.Background(), env.svc, env.svc.arb, env.svc.act, actor, st, env.now); err != nil {
			t.Fatalf("stagePollChecks() error = %v", err)
		}
		if got, _, err := env.svc.store.segmentByID(env.db, seg.ID); err != nil || got.State != "checking" {
			t.Fatalf("segment after poll = %+v err=%v, want checking", got, err)
		}
		resp, err := env.svc.Status(context.Background(), StatusRequest{Target: "main"})
		if err != nil {
			t.Fatalf("Status: %v", err)
		}
		if len(resp.Segments) != 1 {
			t.Fatalf("segments = %+v, want one", resp.Segments)
		}
		got := resp.Segments[0]
		detail := ""
		if got.BlockedDetail != nil {
			detail = *got.BlockedDetail
		}
		if got.BlockedBy != "waiting_for_check" || detail != "2 required checks pending: lint, ci/status" {
			t.Fatalf("segment block = %s/%q, want waiting_for_check with lint and ci/status", got.BlockedBy, detail)
		}
	})

	t.Run("pending non-Actions check run", func(t *testing.T) {
		env := newActorTestEnv(t, nil)
		statusTestSeedTarget(t, env, nil)
		seg := statusTestSeedSegment(t, env, "train/main/wait-non-actions", func(row *segmentRow) {
			row.State = "checking"
		})
		env.gh.setRequiredChecks("main", github.RequiredChecks{
			All:    false,
			Checks: []github.RequiredCheck{{Context: "external", AppID: 42}},
		})
		env.gh.setCheckRuns(seg.Head, github.CheckRun{
			ID: 6301, Name: "external", AppID: 42, Status: "in_progress",
			CheckSuiteID: 8300, HeadSHA: seg.Head, StartedAt: env.now.Add(-time.Minute),
		})
		actor := env.defaultActor(t)
		st, err := actor.committedTickState(env.now)
		if err != nil {
			t.Fatalf("building tick state: %v", err)
		}
		if err := stagePollChecks(context.Background(), env.svc, env.svc.arb, env.svc.act, actor, st, env.now); err != nil {
			t.Fatalf("stagePollChecks() error = %v", err)
		}
		row, found, err := env.svc.store.checkRunByID(env.db, 6301)
		if err != nil || !found || row.RunID != nil || row.SegmentID != seg.ID || row.State != "in_progress" {
			t.Fatalf("stored pending non-Actions check run = %+v found=%v err=%v", row, found, err)
		}
		resp, err := env.svc.Status(context.Background(), StatusRequest{Target: "main"})
		if err != nil {
			t.Fatalf("Status: %v", err)
		}
		got := resp.Segments[0]
		detail := ""
		if got.BlockedDetail != nil {
			detail = *got.BlockedDetail
		}
		if got.BlockedBy != "waiting_for_check" || detail != "1 required checks pending: external" {
			t.Fatalf("segment block = %s/%q, want waiting_for_check with external", got.BlockedBy, detail)
		}
	})

	t.Run("required checks not yet created", func(t *testing.T) {
		env := newActorTestEnv(t, nil)
		statusTestSeedTarget(t, env, nil)
		statusTestSeedSegment(t, env, "train/main/wait-missing", func(row *segmentRow) {
			row.State = "checking"
		})
		env.gh.setRequiredChecks("main", github.RequiredChecks{
			All: false,
			Checks: []github.RequiredCheck{
				{Context: "unit", AppID: 1},
				{Context: "lint", AppID: 1},
			},
		})
		actor := env.defaultActor(t)
		st, err := actor.committedTickState(env.now)
		if err != nil {
			t.Fatalf("building tick state: %v", err)
		}
		if err := stagePollChecks(context.Background(), env.svc, env.svc.arb, env.svc.act, actor, st, env.now); err != nil {
			t.Fatalf("stagePollChecks() error = %v", err)
		}
		resp, err := env.svc.Status(context.Background(), StatusRequest{Target: "main"})
		if err != nil {
			t.Fatalf("Status: %v", err)
		}
		if len(resp.Segments) != 1 {
			t.Fatalf("segments = %+v, want one", resp.Segments)
		}
		got := resp.Segments[0]
		detail := ""
		if got.BlockedDetail != nil {
			detail = *got.BlockedDetail
		}
		if got.BlockedBy != "waiting_for_check" || detail != "2 required checks pending: unit, lint" {
			t.Fatalf("segment block = %s/%q, want waiting_for_check with unit and lint", got.BlockedBy, detail)
		}
	})
}

// TestTickPipelineCrossTargetPriority checks one scheduler pass honors global urgent and accepted-time order across targets.
func TestTickPipelineCrossTargetPriority(t *testing.T) {
	tests := []struct {
		name      string
		aKind     string
		aAccepted time.Time
		bKind     string
		bAccepted time.Time
	}{
		{name: "urgent on later target beats normal", aKind: "segment", aAccepted: supportTestTime, bKind: "urgent", bAccepted: supportTestTime},
		{name: "earlier accepted on later target beats normal", aKind: "segment", aAccepted: supportTestTime, bKind: "segment", bAccepted: supportTestTime.Add(-time.Minute)},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			limit := 1
			env := newActorTestEnv(t, func(cfg *Config, _ *fakeGitHub) {
				cfg.MaxConcurrentJobs = &limit
			})
			env.start(t)
			pipelineSeedTargetRow(t, env, "integ/a", "head-a0", nil)
			pipelineSeedTargetRow(t, env, "integ/b", "head-b0", nil)
			segA := pipelineSeedSegmentRow(t, env, "integ/a", "train/integ/a/one", "head-a0", "head-a1", tt.aKind, "accepted", nil, func(row *segmentRow) {
				row.AcceptedAt = tt.aAccepted
			})
			segB := pipelineSeedSegmentRow(t, env, "integ/b", "train/integ/b/one", "head-b0", "head-b1", tt.bKind, "accepted", nil, func(row *segmentRow) {
				row.AcceptedAt = tt.bAccepted
			})
			if err := env.svc.TickNow(context.Background(), "integ/a"); err != nil {
				t.Fatalf("TickNow: %v", err)
			}
			if err := env.svc.WaitIdle(context.Background()); err != nil {
				t.Fatalf("WaitIdle: %v", err)
			}
			gotA, _, err := env.svc.store.segmentByID(env.db, segA.ID)
			if err != nil || gotA.State != "accepted" {
				t.Errorf("first target segment = %+v err=%v; want accepted", gotA, err)
			}
			gotB, _, err := env.svc.store.segmentByID(env.db, segB.ID)
			if err != nil || gotB.State != "checking" || gotB.CheckPR == nil {
				t.Fatalf("priority target segment = %+v err=%v; want checking with check_pr", gotB, err)
			}
			actions := tickActions(t, env, "integ/b")
			if len(actions) != 1 || actions[0].Kind != actionKindCreateCheckRequest || actions[0].Status != string(actionDone) {
				t.Errorf("priority target actions = %+v; want one done create_check_request", actions)
			}
		})
	}
}

// TestTickPipelineBranchProtectedStillSchedulesAccepted checks branch protection during landing still starts later accepted checks.
func TestTickPipelineBranchProtectedStillSchedulesAccepted(t *testing.T) {
	env := newActorTestEnv(t, nil)
	env.start(t)
	pipelineSeedTargetRow(t, env, "integ/p", "head-0", nil)
	passed := pipelineSeedSegmentRow(t, env, "integ/p", "train/integ/p/pass", "head-0", "head-1", "segment", "passed", nil, nil)
	accepted := pipelineSeedSegmentRow(t, env, "integ/p", "train/integ/p/accept", "head-1", "head-2", "segment", "accepted", nil, func(row *segmentRow) {
		row.AcceptedAt = supportTestTime.Add(time.Second)
	})
	env.svc.githubClient = &pipelineUpdateRefErrorGitHub{
		fakeGitHub: env.gh,
		err:        &github.Error{Kind: github.BranchProtected, Status: 422, Message: "required status checks must pass"},
	}
	err := env.svc.TickNow(context.Background(), "integ/p")
	if err == nil {
		t.Fatal("TickNow succeeded; want branch-protected error")
	}
	code, status, _ := problemCode(t, err)
	if code != "urn:merge-train:branch-protected" || status != 409 {
		t.Fatalf("TickNow problem = %s/%d; want branch-protected/409", code, status)
	}
	if err := env.svc.WaitIdle(context.Background()); err != nil {
		t.Fatalf("WaitIdle: %v", err)
	}
	gotPassed, _, err := env.svc.store.segmentByID(env.db, passed.ID)
	if err != nil || gotPassed.State != "passed" {
		t.Errorf("protected segment = %+v err=%v; want passed", gotPassed, err)
	}
	gotAccepted, _, err := env.svc.store.segmentByID(env.db, accepted.ID)
	if err != nil || gotAccepted.State != "checking" || gotAccepted.CheckPR == nil {
		t.Fatalf("accepted segment = %+v err=%v; want checking with check_pr", gotAccepted, err)
	}
	creates := 0
	for _, action := range tickActions(t, env, "integ/p") {
		if action.Kind == actionKindCreateCheckRequest {
			creates++
		}
	}
	if creates != 1 {
		t.Errorf("create_check_request actions = %d; want 1", creates)
	}
}

// TestServiceStartupRunsTickAfterReconcile checks startup executes one complete tick without advancing the clock.
func TestServiceStartupRunsTickAfterReconcile(t *testing.T) {
	env := newActorTestEnv(t, nil)
	pipelineSeedTargetRow(t, env, "main", "head-0", nil)
	seg := pipelineSeedSegmentRow(t, env, "main", "train/main/startup", "head-0", "head-1", "segment", "accepted", nil, nil)
	env.start(t)
	if !env.clk.Now().Equal(env.now) {
		t.Fatalf("clock advanced to %v; want %v", env.clk.Now(), env.now)
	}
	got, _, err := env.svc.store.segmentByID(env.db, seg.ID)
	if err != nil || got.State != "checking" {
		t.Fatalf("segment after startup = %+v err=%v; want checking", got, err)
	}
	creates := 0
	for _, action := range tickActions(t, env, "main") {
		if action.Kind == actionKindCreateCheckRequest {
			creates++
		}
	}
	if creates != 1 {
		t.Errorf("create_check_request actions after startup = %d; want 1", creates)
	}
}

// TestTickPipelineStartupRebuildKeepsUnverifiedSeedPending checks startup keeps a checking reservation pending when only an unrelated job occupies hosted capacity.
func TestTickPipelineStartupRebuildKeepsUnverifiedSeedPending(t *testing.T) {
	cfg := supportTestConfig()
	cfg.PollInterval = time.Minute
	limit := 3
	cfg.MaxConcurrentJobs = &limit
	gh := newFakeGitHub()
	gh.setInProgressJobs(1)
	gh.setBranch("main", "head-0")
	gh.setBranch("train/main/check", "head-1")
	gh.setJobs(904, github.Job{ID: 1, RunID: 904, Name: "ci", Status: "completed", Conclusion: "success", Labels: []string{"ubuntu-latest"}})
	clk := newTestClock(supportTestTime)
	db := newStoreTestDB(t)
	svc, err := New(Options{
		Config:   cfg,
		RepoRoot: t.TempDir(),
		DB:       db,
		Logger:   slog.New(slog.NewTextHandler(io.Discard, nil)),
		Clock:    clk,
		GitHub:   gh,
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), testHangTimeout)
		defer cancel()
		_ = svc.Stop(ctx)
	})
	repo := svc.repoKey()
	if err := svc.store.createTarget(db, targetRow{
		Repo: repo, Target: "main", TargetHead: "head-0", NextBase: "head-0", LastLandedHead: "head-0",
		ObservedAt: supportTimePtr(supportTestTime), Updated: supportTestTime,
	}); err != nil {
		t.Fatalf("creating target: %v", err)
	}
	pr := 88
	seg := segmentRow{
		Repo: repo, Target: "main", Branch: "train/main/check", Kind: "segment",
		Base: "head-0", Head: "head-1", RequestedBy: "tester", State: "checking", CheckPR: &pr, AcceptedAt: supportTestTime,
	}
	if err := svc.store.insertSegment(db, &seg); err != nil {
		t.Fatalf("inserting segment: %v", err)
	}
	if err := svc.store.insertRun(db, &runRow{
		SegmentID: seg.ID, GitHubRunID: 904, RunAttempt: 1, URL: "https://example.test/runs/904",
		Started: supportTimePtr(supportTestTime), DemandJSON: `{"hosted":1}`,
	}); err != nil {
		t.Fatalf("inserting run: %v", err)
	}
	if err := svc.Start(context.Background()); err != nil {
		t.Fatalf("Start: %v", err)
	}
	reservation, ok := arbiterTestReservation(svc.arb, "main", int(seg.ID), arbiterHostedPool)
	if !ok || reservation.State != arbiterPendingState {
		t.Fatalf("startup reservation = %+v ok=%v; want pending", reservation, ok)
	}
	hosted := svc.arb.ResourceView()[arbiterHostedPool]
	if hosted.Pending != 1 || hosted.Available == nil || *hosted.Available != 1 || hosted.InProgress == nil || *hosted.InProgress != 1 {
		t.Fatalf("hosted view after startup = %+v; want pending=1 available=1 in_progress=1", hosted)
	}
	svc.arb.Submit(segmentCandidate{Target: "main", SegmentID: 1001, Kind: "segment", AcceptedAt: supportTestTime.Add(time.Second), Pools: map[string]int{arbiterHostedPool: 1}})
	svc.arb.Submit(segmentCandidate{Target: "main", SegmentID: 1002, Kind: "segment", AcceptedAt: supportTestTime.Add(2 * time.Second), Pools: map[string]int{arbiterHostedPool: 1}})
	results := svc.arb.Admit(supportTestTime.Add(3 * time.Second))
	if len(results) != 2 || !results[0].Granted || results[1].Granted {
		t.Fatalf("Admit() after startup = %+v; want only first granted", results)
	}
}
