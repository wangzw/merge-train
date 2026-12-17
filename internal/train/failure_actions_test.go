package train

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"gorm.io/gorm"

	"github.com/wangzw/merge-train/internal/github"
	"github.com/wangzw/merge-train/internal/problem"
)

type failureActionsEnv struct {
	t      *testing.T
	svc    *Service
	db     *gorm.DB
	st     *store
	gh     *actionsFakeGitHub
	clk    *testClock
	cfg    Config
	repo   string
	target string
	now    time.Time
	arb    *arbiter
	act    *actionExecutor
	actor  *targetActor
}

func newFailureActionsEnv(t *testing.T, configure func(*Config, *actionsFakeGitHub)) *failureActionsEnv {
	t.Helper()
	return newFailureActionsEnvWithDB(t, configure, newStoreTestDB(t))
}

func newFailureActionsWALEnv(t *testing.T, configure func(*Config, *actionsFakeGitHub)) *failureActionsEnv {
	t.Helper()
	return newFailureActionsEnvWithDB(t, configure, newWALStoreTestDB(t))
}

func newFailureActionsEnvWithDB(t *testing.T, configure func(*Config, *actionsFakeGitHub), db *gorm.DB) *failureActionsEnv {
	t.Helper()
	cfg := supportTestConfig()
	gh := newActionsFakeGitHub()
	if configure != nil {
		configure(&cfg, gh)
	}
	clk := newTestClock(supportTestTime)
	svc, db := newSupportTestServiceWithDB(t, cfg, gh, clk, db)
	arb := newArbiter(cfg.SelfHostedLabels, cfg.MaxConcurrentJobs)
	arb.UpdateSnapshot(capacitySnapshot{
		SelfHosted:        map[string]runnerCapacity{},
		MaxConcurrentJobs: cloneInt(cfg.MaxConcurrentJobs),
		PoolConflicts:     map[string]bool{},
		ObservedAt:        supportTestTime,
	})
	act := newActionExecutor(svc)
	registerRerunFailedJobsHandler(svc, act)
	hook := &postCommitHooks{arb: arb, act: act}
	svc.arb = arb
	svc.act = act
	svc.voidSegmentHook = hook
	svc.pendingActionHook = hook
	actor, err := svc.ensureActor(cfg.DefaultTarget)
	if err != nil {
		t.Fatalf("creating default actor: %v", err)
	}
	env := &failureActionsEnv{
		t:      t,
		svc:    svc,
		db:     db,
		st:     svc.store,
		gh:     gh,
		clk:    clk,
		cfg:    cfg,
		repo:   svc.repoKey(),
		target: cfg.DefaultTarget,
		now:    supportTestTime,
		arb:    arb,
		act:    act,
		actor:  actor,
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), testHangTimeout)
		defer cancel()
		_ = act.Stop(ctx)
		_ = svc.Stop(ctx)
	})
	return env
}

func (e *failureActionsEnv) seedTarget(mutate func(*targetRow)) targetRow {
	e.t.Helper()
	row := targetRow{
		Repo:           e.repo,
		Target:         e.target,
		TargetHead:     "target-head",
		NextBase:       "next-base",
		LastLandedHead: "target-head",
		ObservedAt:     supportTimePtr(e.now),
		Updated:        e.now,
	}
	if mutate != nil {
		mutate(&row)
	}
	if err := e.st.createTarget(e.db, row); err != nil {
		e.t.Fatalf("seeding target %s: %v", e.target, err)
	}
	return row
}

func (e *failureActionsEnv) seedSegment(branch, head, kind, state string, mutate func(*segmentRow)) segmentRow {
	e.t.Helper()
	row := segmentRow{
		Repo:        e.repo,
		Target:      e.target,
		Branch:      branch,
		Kind:        kind,
		Base:        "base-" + branch,
		Head:        head,
		RequestedBy: "tester",
		State:       state,
		AcceptedAt:  e.now,
	}
	if mutate != nil {
		mutate(&row)
	}
	if row.State == "failed" && row.FailedAt == nil {
		failedAt := e.now
		row.FailedAt = &failedAt
	}
	if err := e.st.insertSegment(e.db, &row); err != nil {
		e.t.Fatalf("seeding segment %s: %v", branch, err)
	}
	return row
}

func (e *failureActionsEnv) seedRunFailure(segmentID, githubRunID int64, attempt int, demand string) runRow {
	e.t.Helper()
	row := runRow{
		SegmentID:   segmentID,
		GitHubRunID: githubRunID,
		RunAttempt:  attempt,
		URL:         "https://example.test/runs/" + strconv.FormatInt(githubRunID, 10),
		Verdict:     "failed",
		DemandJSON:  demand,
		Conclusion:  "failure",
		FailedJobs:  `["unit"]`,
		FailedTests: `["TestFail"]`,
	}
	ended := e.now
	row.Ended = &ended
	if err := e.st.insertRun(e.db, &row); err != nil {
		e.t.Fatalf("seeding run %d: %v", githubRunID, err)
	}
	runID := row.ID
	failure := failureRow{
		RunID:      &runID,
		Source:     "check_run",
		CheckName:  "unit",
		AppID:      9,
		Context:    "",
		Test:       "TestFail",
		Job:        "unit",
		Conclusion: "failure",
		State:      "",
		LogURL:     "https://example.test/jobs/1",
		TargetURL:  "",
		Evidence:   `{"check":"unit","source":"check_run"}`,
	}
	if err := e.st.insertFailure(e.db, segmentID, failure, `[]`, 0); err != nil {
		e.t.Fatalf("seeding failure for run %d: %v", githubRunID, err)
	}
	return row
}

func (e *failureActionsEnv) seedCommitStatusFailure(segmentID int64) {
	e.t.Helper()
	failure := failureRow{
		Source:    "commit_status",
		CheckName: "ci/status",
		AppID:     0,
		Context:   "ci/status",
		State:     "failure",
		TargetURL: "https://ci.example.test/status/1",
		Evidence:  `{"check":"ci/status","source":"commit_status"}`,
	}
	if err := e.st.insertFailure(e.db, segmentID, failure, `[]`, 0); err != nil {
		e.t.Fatalf("seeding commit status failure: %v", err)
	}
}

func (e *failureActionsEnv) segment(id int64) segmentRow {
	e.t.Helper()
	row, found, err := e.st.segmentByID(e.db, id)
	if err != nil {
		e.t.Fatalf("loading segment %d: %v", id, err)
	}
	if !found {
		e.t.Fatalf("segment %d not found", id)
	}
	return row
}

func (e *failureActionsEnv) targetRow() targetRow {
	e.t.Helper()
	row, found, err := e.st.targetByKey(e.db, e.repo, e.target)
	if err != nil {
		e.t.Fatalf("loading target %s: %v", e.target, err)
	}
	if !found {
		e.t.Fatalf("target %s not found", e.target)
	}
	return row
}

func (e *failureActionsEnv) events() []Event {
	e.t.Helper()
	events, err := e.st.eventsAfter(e.db, e.repo, e.target, 0, 0, 0)
	if err != nil {
		e.t.Fatalf("reading events: %v", err)
	}
	return events
}

func (e *failureActionsEnv) actions() []actionRow {
	e.t.Helper()
	var rows []actionRow
	if err := e.db.Table("actions").Order("id ASC").Find(&rows).Error; err != nil {
		e.t.Fatalf("reading actions: %v", err)
	}
	return rows
}

func (e *failureActionsEnv) runs(segmentID int64) []runRow {
	e.t.Helper()
	rows, err := e.st.runsForSegment(e.db, segmentID)
	if err != nil {
		e.t.Fatalf("reading runs for segment %d: %v", segmentID, err)
	}
	return rows
}

func (e *failureActionsEnv) failures(segmentID int64) []failureRecord {
	e.t.Helper()
	rows, err := e.st.failuresForSegment(e.db, segmentID)
	if err != nil {
		e.t.Fatalf("reading failures for segment %d: %v", segmentID, err)
	}
	return rows
}

func (e *failureActionsEnv) tickStateAt(now time.Time) *tickState {
	e.t.Helper()
	st, err := e.actor.committedTickState(now)
	if err != nil {
		e.t.Fatalf("building tick state: %v", err)
	}
	return st
}

func (e *failureActionsEnv) waitIdle() {
	e.t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), testHangTimeout)
	defer cancel()
	if err := e.act.WaitIdle(ctx); err != nil {
		e.t.Fatalf("waiting for action executor idle: %v", err)
	}
}

func failureActionsProblem(t *testing.T, err error, wantStatus int, wantCode string) *problem.Error {
	t.Helper()
	var perr *problem.Error
	if !errors.As(err, &perr) || perr == nil {
		t.Fatalf("error = %v, want *problem.Error %s", err, wantCode)
	}
	if perr.Status != wantStatus || perr.Type != problem.ProblemTypePrefix+wantCode {
		t.Fatalf("problem = status %d type %q, want %d %s", perr.Status, perr.Type, wantStatus, wantCode)
	}
	return perr
}

type faRunSeed struct {
	RunID   int64
	Attempt int
	Demand  string
}

func failureActionsSeedFailedRuns(e *failureActionsEnv, segID int64, seeds []faRunSeed) {
	e.t.Helper()
	for _, seed := range seeds {
		e.seedRunFailure(segID, seed.RunID, seed.Attempt, seed.Demand)
	}
}

func decodeJSONInto(raw string, target any) error {
	if raw == "" {
		return nil
	}
	return json.Unmarshal([]byte(raw), target)
}

// TestRetryOnlyAcceptsFailedSegments checks retry refuses every non-failed state without changing state or events.
func TestRetryOnlyAcceptsFailedSegments(t *testing.T) {
	states := []string{"accepted", "checking", "passed", "voided", "landed"}
	for _, state := range states {
		t.Run(state, func(t *testing.T) {
			env := newFailureActionsEnv(t, nil)
			env.seedTarget(nil)
			seg := env.seedSegment("train/main/"+state, "head-"+state, "segment", state, nil)
			resp, err := env.svc.Retry(context.Background(), RetryRequest{ID: seg.ID, RequestedBy: "ops"})
			if err == nil || resp.State != "" || resp.Cursor != 0 {
				t.Fatalf("Retry(%s) resp=%+v err=%v, want invalid-state", state, resp, err)
			}
			failureActionsProblem(t, err, 409, errorCodeInvalidState)
			if got := env.segment(seg.ID); got.State != state || got.Ended != nil {
				t.Fatalf("segment after rejected retry = %+v, want state %s", got, state)
			}
			if events := env.events(); len(events) != 0 {
				t.Fatalf("events after rejected retry = %v, want none", events)
			}
			if actions := env.actions(); len(actions) != 0 {
				t.Fatalf("actions after rejected retry = %v, want none", actions)
			}
		})
	}
}

// TestRetryRejectsCommitStatusOnlyFailure checks a failure with no workflow run cannot be retried.
func TestRetryRejectsCommitStatusOnlyFailure(t *testing.T) {
	env := newFailureActionsEnv(t, nil)
	env.seedTarget(nil)
	seg := env.seedSegment("train/main/status", "head-status", "segment", "failed", nil)
	env.seedCommitStatusFailure(seg.ID)
	resp, err := env.svc.Retry(context.Background(), RetryRequest{ID: seg.ID, RequestedBy: "ops"})
	if err == nil || resp.State != "" {
		t.Fatalf("Retry commit-status failure resp=%+v err=%v, want invalid-state", resp, err)
	}
	failureActionsProblem(t, err, 409, errorCodeInvalidState)
	if got := env.segment(seg.ID); got.State != "failed" {
		t.Fatalf("segment state = %q, want failed", got.State)
	}
	if events := env.events(); len(events) != 0 {
		t.Fatalf("events after rejected retry = %v, want none", events)
	}
	if actions := env.actions(); len(actions) != 0 {
		t.Fatalf("actions after rejected retry = %v, want none", actions)
	}
	if target := env.targetRow(); target.LastCursor != 0 {
		t.Fatalf("cursor after rejected retry = %d, want 0", target.LastCursor)
	}
}

// TestRetryRejectsPausedAndBrokenTargetsExceptUrgentUnderBreakage checks pause blocks all retries and breakage blocks normal segments only.
func TestRetryRejectsPausedAndBrokenTargetsExceptUrgentUnderBreakage(t *testing.T) {
	t.Run("paused normal", func(t *testing.T) {
		env := newFailureActionsEnv(t, nil)
		env.seedTarget(func(row *targetRow) { row.Paused = true })
		seg := env.seedSegment("train/main/paused", "head-paused", "segment", "failed", nil)
		env.seedRunFailure(seg.ID, 101, 1, `{"hosted":1}`)
		if _, err := env.svc.Retry(context.Background(), RetryRequest{ID: seg.ID, RequestedBy: "ops"}); err == nil {
			t.Fatal("Retry paused normal succeeded, want invalid-state")
		} else {
			failureActionsProblem(t, err, 409, errorCodeInvalidState)
		}
		if got := env.segment(seg.ID); got.State != "failed" {
			t.Fatalf("segment state = %q, want failed", got.State)
		}
		if len(env.events()) != 0 || len(env.actions()) != 0 {
			t.Fatalf("paused retry wrote events=%v actions=%v", env.events(), env.actions())
		}
	})

	t.Run("paused urgent", func(t *testing.T) {
		env := newFailureActionsEnv(t, nil)
		env.seedTarget(func(row *targetRow) { row.Paused = true })
		seg := env.seedSegment("train/main/paused-urgent", "head-pu", "urgent", "failed", nil)
		env.seedRunFailure(seg.ID, 102, 1, `{"hosted":1}`)
		if _, err := env.svc.Retry(context.Background(), RetryRequest{ID: seg.ID, RequestedBy: "ops"}); err == nil {
			t.Fatal("Retry paused urgent succeeded, want invalid-state")
		} else {
			failureActionsProblem(t, err, 409, errorCodeInvalidState)
		}
		if got := env.segment(seg.ID); got.State != "failed" {
			t.Fatalf("segment state = %q, want failed", got.State)
		}
	})

	t.Run("broken normal", func(t *testing.T) {
		env := newFailureActionsEnv(t, nil)
		brokenAt := env.now
		env.seedTarget(func(row *targetRow) {
			row.BrokenAt = &brokenAt
			row.BrokenHead = "broken-head"
		})
		seg := env.seedSegment("train/main/broken", "head-broken", "segment", "failed", nil)
		env.seedRunFailure(seg.ID, 103, 1, `{"hosted":1}`)
		if _, err := env.svc.Retry(context.Background(), RetryRequest{ID: seg.ID, RequestedBy: "ops"}); err == nil {
			t.Fatal("Retry broken normal succeeded, want invalid-state")
		} else {
			failureActionsProblem(t, err, 409, errorCodeInvalidState)
		}
		if got := env.segment(seg.ID); got.State != "failed" {
			t.Fatalf("segment state = %q, want failed", got.State)
		}
		if len(env.events()) != 0 || len(env.actions()) != 0 {
			t.Fatalf("broken retry wrote events=%v actions=%v", env.events(), env.actions())
		}
	})

	t.Run("broken urgent", func(t *testing.T) {
		env := newFailureActionsEnv(t, nil)
		brokenAt := env.now
		env.seedTarget(func(row *targetRow) {
			row.BrokenAt = &brokenAt
			row.BrokenHead = "broken-head"
		})
		seg := env.seedSegment("train/main/broken-urgent", "head-bu", "urgent", "failed", nil)
		env.seedRunFailure(seg.ID, 104, 1, `{"hosted":1}`)
		resp, err := env.svc.Retry(context.Background(), RetryRequest{ID: seg.ID, RequestedBy: "ops"})
		if err != nil {
			t.Fatalf("Retry broken urgent: %v", err)
		}
		if resp.State != "checking" || resp.Cursor != 1 {
			t.Fatalf("Retry broken urgent resp = %+v, want checking cursor 1", resp)
		}
		env.waitIdle()
		if got := env.segment(seg.ID); got.State != "checking" {
			t.Fatalf("segment state = %q, want checking", got.State)
		}
		if events := env.events(); len(events) != 1 || events[0].Type != "segment_retry_requested" {
			t.Fatalf("events = %v, want one segment_retry_requested", events)
		}
	})
}

// TestRetryValidationErrorsDoNotChangeState checks malformed retry requests and unknown segments are rejected without writes.
func TestRetryValidationErrorsDoNotChangeState(t *testing.T) {
	long := strings.Repeat("a", 1025)
	cases := []struct {
		name string
		req  RetryRequest
	}{
		{name: "missing requested_by", req: RetryRequest{ID: 1}},
		{name: "blank requested_by", req: RetryRequest{ID: 1, RequestedBy: "  "}},
		{name: "long requested_by", req: RetryRequest{ID: 1, RequestedBy: long}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			env := newFailureActionsEnv(t, nil)
			env.seedTarget(nil)
			seg := env.seedSegment("train/main/validation", "head-validation", "segment", "failed", nil)
			env.seedRunFailure(seg.ID, 201, 1, `{"hosted":1}`)
			tc.req.ID = seg.ID
			if _, err := env.svc.Retry(context.Background(), tc.req); err == nil {
				t.Fatal("Retry invalid request succeeded")
			} else {
				failureActionsProblem(t, err, 400, errorCodeInvalidRequest)
			}
			if got := env.segment(seg.ID); got.State != "failed" || got.FailedAt == nil {
				t.Fatalf("segment after invalid retry = %+v, want failed with failed_at", got)
			}
			if len(env.events()) != 0 || len(env.actions()) != 0 {
				t.Fatalf("invalid retry wrote events=%v actions=%v", env.events(), env.actions())
			}
		})
	}

	t.Run("not found", func(t *testing.T) {
		env := newFailureActionsEnv(t, nil)
		env.seedTarget(nil)
		if _, err := env.svc.Retry(context.Background(), RetryRequest{ID: 999, RequestedBy: "ops"}); err == nil {
			t.Fatal("Retry unknown segment succeeded")
		} else {
			failureActionsProblem(t, err, 404, errorCodeNotFound)
		}
	})
}

// TestRetryMultiRunCreatesSingleEventAndPerRunActions checks one retry across many runs emits one event and one action per run.
func TestRetryMultiRunCreatesSingleEventAndPerRunActions(t *testing.T) {
	env := newFailureActionsEnv(t, nil)
	env.seedTarget(nil)
	seg := env.seedSegment("train/main/multi", "head-multi", "segment", "failed", nil)
	failureActionsSeedFailedRuns(env, seg.ID, []faRunSeed{
		{RunID: 202, Attempt: 2, Demand: `{"hosted":1}`},
		{RunID: 101, Attempt: 1, Demand: `{"hosted":1}`},
	})
	before := env.segment(seg.ID)
	if before.FailedAt == nil {
		t.Fatal("seeded failed segment has nil failed_at")
	}
	env.svc.act = nil
	env.svc.pendingActionHook = nil
	env.svc.voidSegmentHook = nil
	resp, err := env.svc.Retry(context.Background(), RetryRequest{ID: seg.ID, RequestedBy: "ops"})
	if err != nil {
		t.Fatalf("Retry: %v", err)
	}
	if resp.State != "checking" {
		t.Fatalf("Retry state = %q, want checking", resp.State)
	}
	events := env.events()
	if len(events) != 1 || events[0].Type != "segment_retry_requested" {
		t.Fatalf("events = %v, want one segment_retry_requested", events)
	}
	if resp.Cursor != events[0].ID {
		t.Fatalf("cursor = %d, want event id %d", resp.Cursor, events[0].ID)
	}
	ev := events[0]
	if ev.SegmentID != seg.ID || ev.RequestedBy != "ops" || ev.Target != env.target ||
		!slices.Equal(ev.RunIDs, []int64{101, 202}) {
		t.Fatalf("segment_retry_requested event = %+v, want run_ids [101 202] and requested_by ops", ev)
	}
	got := env.segment(seg.ID)
	if got.State != "checking" || got.FailedAt != nil {
		t.Fatalf("segment after retry = %+v, want checking with cleared failed_at", got)
	}
	actions := env.actions()
	if len(actions) != 2 {
		t.Fatalf("actions len = %d, want 2", len(actions))
	}
	wantRunIDs := []int64{101, 202}
	wantAttempts := []int{1, 2}
	for i, row := range actions {
		if row.Kind != actionKindRerunFailedJobs || row.Status != string(actionPending) {
			t.Fatalf("action %d = kind %q status %q, want pending rerun_failed_jobs", i, row.Kind, row.Status)
		}
		intent, err := decodeActionIntent(row)
		if err != nil {
			t.Fatalf("decode action %d intent: %v", i, err)
		}
		if intent.Target != env.target || intent.SegmentID != seg.ID || intent.RunID != wantRunIDs[i] || intent.PreviousAttempt != wantAttempts[i] {
			t.Fatalf("action %d intent = %+v, want target %s segment %d run %d previous_attempt %d",
				i, intent, env.target, seg.ID, wantRunIDs[i], wantAttempts[i])
		}
	}
	hosted := env.arb.ResourceView()[arbiterHostedPool]
	if hosted.Pending != 1 {
		t.Fatalf("hosted pending after retry = %d, want 1", hosted.Pending)
	}
	env.arb.mu.Lock()
	segments := len(env.arb.segments)
	env.arb.mu.Unlock()
	if segments != 1 {
		t.Fatalf("arbiter segments after retry = %d, want 1", segments)
	}
}

// TestRetryRerunActionsReconcilePerRun checks partial rerun failure stays pending, reconciliation avoids duplicate calls, and unknown outcomes resolve by attempt.
func TestRetryRerunActionsReconcilePerRun(t *testing.T) {
	env := newFailureActionsEnv(t, nil)
	env.seedTarget(nil)
	seg := env.seedSegment("train/main/reconcile", "head-reconcile", "segment", "failed", nil)
	failureActionsSeedFailedRuns(env, seg.ID, []faRunSeed{
		{RunID: 301, Attempt: 1, Demand: `{"hosted":1}`},
		{RunID: 302, Attempt: 1, Demand: `{"hosted":1}`},
	})
	env.gh.setWorkflowRuns(
		github.WorkflowRun{ID: 301, Status: "in_progress", RunAttempt: 1},
		github.WorkflowRun{ID: 302, Status: "in_progress", RunAttempt: 1},
	)
	var mu sync.Mutex
	calls := map[int64]int{}
	env.gh.configure(func(f *actionsFakeGitHub) {
		f.rerunFn = func(ctx context.Context, runID int64) (github.Rerun, error) {
			mu.Lock()
			calls[runID]++
			n := calls[runID]
			mu.Unlock()
			switch runID {
			case 301:
				env.gh.setRunAttempt(301, 2)
				return github.Rerun{RunID: 301}, nil
			case 302:
				if n == 1 {
					return github.Rerun{}, &github.Error{Kind: github.GitHub, Status: 502, Message: "timeout", MayHaveSucceeded: true}
				}
				return github.Rerun{RunID: 302}, nil
			}
			return github.Rerun{RunID: runID}, nil
		}
	})
	if _, err := env.svc.Retry(context.Background(), RetryRequest{ID: seg.ID, RequestedBy: "ops"}); err != nil {
		t.Fatalf("Retry: %v", err)
	}
	env.waitIdle()
	rows := env.actions()
	if len(rows) != 2 {
		t.Fatalf("actions len = %d, want 2", len(rows))
	}
	byRun := map[int64]actionRow{}
	for _, row := range rows {
		intent, err := decodeActionIntent(row)
		if err != nil {
			t.Fatalf("decode intent: %v", err)
		}
		byRun[intent.RunID] = row
	}
	if byRun[301].Status != string(actionDone) || byRun[302].Status != string(actionPending) {
		t.Fatalf("action statuses = 301:%s 302:%s, want done/pending", byRun[301].Status, byRun[302].Status)
	}
	if byRun[302].Finished != nil {
		t.Fatalf("pending 302 finished = %v, want nil", byRun[302].Finished)
	}
	var res301 actionResult
	if err := decodeJSONInto(byRun[301].Result, &res301); err != nil {
		t.Fatalf("decoding action 301 result: %v", err)
	}
	if res301.RunID != 301 || res301.Attempt != 2 {
		t.Fatalf("action 301 result = %+v, want run 301 attempt 2", res301)
	}
	mu.Lock()
	gotCalls := map[int64]int{301: calls[301], 302: calls[302]}
	mu.Unlock()
	if gotCalls[301] != 1 || gotCalls[302] != 1 {
		t.Fatalf("rerun calls = %v, want one call per run", gotCalls)
	}
	if events := env.events(); len(events) != 1 || events[0].Type != "segment_retry_requested" {
		t.Fatalf("events after partial failure = %v, want one segment_retry_requested", events)
	}
	env.gh.setRunAttempt(302, 2)
	if err := env.act.ReconcilePending(context.Background()); err != nil {
		t.Fatalf("ReconcilePending: %v", err)
	}
	env.waitIdle()
	if row := env.actionRowByRunID(t, 302); row.Status != string(actionDone) {
		t.Fatalf("action 302 after attempt increased = %q, want done", row.Status)
	}
	var res302 actionResult
	if err := decodeJSONInto(env.actionRowByRunID(t, 302).Result, &res302); err != nil {
		t.Fatalf("decoding action 302 result: %v", err)
	}
	if res302.RunID != 302 || res302.Attempt != 2 {
		t.Fatalf("action 302 result = %+v, want run 302 attempt 2", res302)
	}
	mu.Lock()
	afterCalls := map[int64]int{301: calls[301], 302: calls[302]}
	mu.Unlock()
	if afterCalls[301] != 1 || afterCalls[302] != 1 {
		t.Fatalf("rerun calls after reconcile = %v, want no resend", afterCalls)
	}
	if events := env.events(); len(events) != 1 {
		t.Fatalf("events after reconcile = %v, want one segment_retry_requested", events)
	}
}

// TestRetryRerunMayHaveSucceededConfirmedByAttempt checks an unknown rerun outcome completes when the run attempt increased.
func TestRetryRerunMayHaveSucceededConfirmedByAttempt(t *testing.T) {
	env := newFailureActionsEnv(t, nil)
	env.seedTarget(nil)
	seg := env.seedSegment("train/main/maysucceed", "head-ms", "segment", "failed", nil)
	failureActionsSeedFailedRuns(env, seg.ID, []faRunSeed{{RunID: 401, Attempt: 1, Demand: `{"hosted":1}`}})
	env.gh.setWorkflowRuns(github.WorkflowRun{ID: 401, Status: "in_progress", RunAttempt: 1})
	var mu sync.Mutex
	calls := 0
	env.gh.configure(func(f *actionsFakeGitHub) {
		f.rerunFn = func(ctx context.Context, runID int64) (github.Rerun, error) {
			mu.Lock()
			calls++
			mu.Unlock()
			env.gh.setRunAttempt(401, 2)
			return github.Rerun{}, &github.Error{Kind: github.GitHub, Status: 502, Message: "response lost", MayHaveSucceeded: true}
		}
	})
	if _, err := env.svc.Retry(context.Background(), RetryRequest{ID: seg.ID, RequestedBy: "ops"}); err != nil {
		t.Fatalf("Retry: %v", err)
	}
	env.waitIdle()
	rows := env.actions()
	if len(rows) != 1 || rows[0].Status != string(actionDone) {
		t.Fatalf("actions = %+v, want one done action", rows)
	}
	var res actionResult
	if err := decodeJSONInto(rows[0].Result, &res); err != nil {
		t.Fatalf("decode result: %v", err)
	}
	if res.RunID != 401 || res.Attempt != 2 {
		t.Fatalf("result = %+v, want run 401 attempt 2", res)
	}
	mu.Lock()
	got := calls
	mu.Unlock()
	if got != 1 {
		t.Fatalf("rerun handler calls = %d, want 1", got)
	}
}

func (e *failureActionsEnv) actionRowByRunID(t *testing.T, runID int64) actionRow {
	t.Helper()
	for _, row := range e.actions() {
		intent, err := decodeActionIntent(row)
		if err != nil {
			t.Fatalf("decode action %d: %v", row.ID, err)
		}
		if intent.RunID == runID {
			return row
		}
	}
	t.Fatalf("action for run %d not found", runID)
	return actionRow{}
}

// TestRetryThenPollWritesRetryRunStartedAndUpdatedFailure checks a retried run observes a new attempt and a second failure updates evidence and attempts.
func TestRetryThenPollWritesRetryRunStartedAndUpdatedFailure(t *testing.T) {
	repo := newTestGitRepo(t)
	base := repo.Commit("base", map[string]string{"base.txt": "base\n"})
	head := repo.Commit("head", map[string]string{"change.txt": "change\n"})
	env := newFailureActionsEnv(t, nil)
	env.svc.repoRoot = repo.Dir()
	env.seedTarget(nil)
	pr := 55
	seg := env.seedSegment("train/main/poll", head, "segment", "checking", func(row *segmentRow) {
		row.Base = base
		row.Head = head
		row.CheckPR = &pr
	})
	env.gh.setRequiredChecks(env.target, github.RequiredChecks{
		All:    false,
		Checks: []github.RequiredCheck{{Context: "unit", AppID: 9}},
	})
	started := env.now.Add(-2 * time.Minute)
	ended := env.now.Add(-time.Minute)
	env.gh.setCheckRuns(seg.Head, github.CheckRun{
		ID: 11, Name: "unit", AppID: 9, Status: "completed", Conclusion: "failure",
		CheckSuiteID: 77, HeadSHA: seg.Head, StartedAt: started, CompletedAt: ended,
	})
	env.gh.setWorkflowRuns(github.WorkflowRun{
		ID: 500, Name: "ci", Event: "pull_request", Status: "completed", Conclusion: "failure",
		HeadSHA: seg.Head, CheckSuiteID: 77, RunAttempt: 1, StartedAt: started, UpdatedAt: ended,
		URL: "https://example.test/runs/500", PullRequests: []int{pr},
	})
	env.gh.setJobs(500, github.Job{ID: 10, RunID: 500, Name: "unit", Status: "completed", Conclusion: "failure", Labels: []string{"ubuntu-latest"}})
	env.gh.setJobLog(10, "--- FAIL: TestFirst\n")
	if err := stagePollChecks(context.Background(), env.svc, env.arb, env.act, env.actor, env.tickStateAt(env.now), env.now); err != nil {
		t.Fatalf("first stagePollChecks: %v", err)
	}
	if got := env.segment(seg.ID); got.State != "failed" || got.FailedAt == nil {
		t.Fatalf("segment after first poll = %+v, want failed", got)
	}
	resp, err := env.svc.Retry(context.Background(), RetryRequest{ID: seg.ID, RequestedBy: "ops"})
	if err != nil {
		t.Fatalf("Retry: %v", err)
	}
	if resp.State != "checking" {
		t.Fatalf("Retry state = %q, want checking", resp.State)
	}
	env.waitIdle()
	if calls := env.gh.rerunCalls(); len(calls) != 1 || calls[0] != 500 {
		t.Fatalf("rerun calls = %v, want [500]", calls)
	}
	secondNow := env.now.Add(time.Minute)
	env.clk.Advance(time.Minute)
	secondStarted := secondNow.Add(-time.Minute)
	secondEnded := secondNow.Add(-30 * time.Second)
	env.gh.setCheckRuns(seg.Head, github.CheckRun{
		ID: 12, Name: "unit", AppID: 9, Status: "completed", Conclusion: "failure",
		CheckSuiteID: 77, HeadSHA: seg.Head, StartedAt: secondStarted, CompletedAt: secondEnded,
	})
	env.gh.setWorkflowRuns(github.WorkflowRun{
		ID: 500, Name: "ci", Event: "pull_request", Status: "completed", Conclusion: "failure",
		HeadSHA: seg.Head, CheckSuiteID: 77, RunAttempt: 2, StartedAt: secondStarted, UpdatedAt: secondEnded,
		URL: "https://example.test/runs/500", PullRequests: []int{pr},
	})
	env.gh.setJobs(500, github.Job{ID: 11, RunID: 500, Name: "unit", Status: "completed", Conclusion: "failure", Labels: []string{"ubuntu-latest"}})
	env.gh.setJobLog(11, "--- FAIL: TestSecond\n")
	if err := stagePollChecks(context.Background(), env.svc, env.arb, env.act, env.actor, env.tickStateAt(secondNow), secondNow); err != nil {
		t.Fatalf("second stagePollChecks: %v", err)
	}
	got := env.segment(seg.ID)
	if got.State != "failed" || got.FailedAt == nil || !got.FailedAt.Equal(secondNow) {
		t.Fatalf("segment after second poll = %+v, want failed at %v", got, secondNow)
	}
	events := env.events()
	wantTypes := []string{
		"run_started", "run_finished", "segment_failed",
		"segment_retry_requested",
		"run_started", "run_finished", "segment_failed",
	}
	gotTypes := make([]string, 0, len(events))
	for _, ev := range events {
		gotTypes = append(gotTypes, ev.Type)
	}
	if !slices.Equal(gotTypes, wantTypes) {
		t.Fatalf("event types = %v, want %v", gotTypes, wantTypes)
	}
	if events[0].Trigger != "initial" {
		t.Fatalf("first run_started trigger = %q, want initial", events[0].Trigger)
	}
	if events[3].RequestedBy != "ops" || !slices.Equal(events[3].RunIDs, []int64{500}) {
		t.Fatalf("segment_retry_requested = %+v", events[3])
	}
	if events[4].Trigger != "retry" || events[4].RunID != 500 {
		t.Fatalf("second run_started = %+v, want trigger retry run 500", events[4])
	}
	secondFailure := events[6].Failure
	if secondFailure == nil || secondFailure.Attempts != 2 || len(secondFailure.Checks) != 1 ||
		!slices.Equal(secondFailure.Checks[0].Tests, []string{"TestSecond"}) {
		t.Fatalf("second segment_failed failure = %+v, want attempts 2 with TestSecond", secondFailure)
	}
	runs := env.runs(seg.ID)
	if len(runs) != 2 || runs[0].RunAttempt != 1 || runs[1].RunAttempt != 2 || runs[1].Verdict != "failed" {
		t.Fatalf("runs after retry failure = %+v, want attempts 1 and 2", runs)
	}
	failures := env.failures(seg.ID)
	if len(failures) != 1 || failures[0].Test != "TestSecond" || failures[0].RunID == nil || *failures[0].RunID != runs[1].ID {
		t.Fatalf("failures after retry failure = %+v, want one TestSecond row tied to attempt 2", failures)
	}
}

// TestAcceptMovesFailedToPassedAndStopsTimeout checks accept updates state, evidence fields and event, and removes timeout applicability.
func TestAcceptMovesFailedToPassedAndStopsTimeout(t *testing.T) {
	env := newFailureActionsEnv(t, nil)
	brokenAt := env.now
	env.seedTarget(func(row *targetRow) {
		row.Paused = true
		row.BrokenAt = &brokenAt
		row.BrokenHead = "broken-head"
	})
	seg := env.seedSegment("train/main/accept", "head-accept", "segment", "failed", nil)
	failureActionsSeedFailedRuns(env, seg.ID, []faRunSeed{
		{RunID: 602, Attempt: 1, Demand: `{"hosted":1}`},
		{RunID: 601, Attempt: 2, Demand: `{"hosted":1}`},
	})
	reason := "known flaky test, tracked in issue 52"
	resp, err := env.svc.Accept(context.Background(), AcceptRequest{ID: seg.ID, Reason: reason, RequestedBy: "ops"})
	if err != nil {
		t.Fatalf("Accept: %v", err)
	}
	if resp.State != "passed" {
		t.Fatalf("Accept state = %q, want passed", resp.State)
	}
	events := env.events()
	if len(events) != 1 || events[0].Type != "segment_passed" {
		t.Fatalf("events = %v, want one segment_passed", events)
	}
	if resp.Cursor != events[0].ID {
		t.Fatalf("cursor = %d, want event id %d", resp.Cursor, events[0].ID)
	}
	ev := events[0]
	if ev.SegmentID != seg.ID || !ev.AcceptedFailure || ev.Reason != reason ||
		!slices.Equal(ev.RunIDs, []int64{601, 602}) {
		t.Fatalf("segment_passed event = %+v, want accepted_failure and reason and run_ids [601 602]", ev)
	}
	got := env.segment(seg.ID)
	if got.State != "passed" || !got.AcceptedFailure || got.AcceptReason != reason || got.FailedAt != nil {
		t.Fatalf("segment after accept = %+v, want passed with accepted failure and reason", got)
	}
	if actions := env.actions(); len(actions) != 0 {
		t.Fatalf("actions after accept = %v, want none", actions)
	}
	beforeNextBase := env.targetRow().NextBase
	voided, err := stageFailureTimeout(context.Background(), env.svc, env.arb, env.act, env.actor, env.tickStateAt(env.now.Add(time.Hour)), env.now.Add(time.Hour), 30*time.Minute)
	if err != nil {
		t.Fatalf("stageFailureTimeout after accept: %v", err)
	}
	if len(voided) != 0 {
		t.Fatalf("voided after accept = %v, want none", voided)
	}
	if after := env.segment(seg.ID); after.State != "passed" {
		t.Fatalf("segment after timeout stage = %q, want passed", after.State)
	}
	if afterBase := env.targetRow().NextBase; afterBase != beforeNextBase {
		t.Fatalf("next_base after timeout stage = %q, want %q", afterBase, beforeNextBase)
	}
	if _, err := env.svc.Accept(context.Background(), AcceptRequest{ID: seg.ID, Reason: "again", RequestedBy: "ops"}); err == nil {
		t.Fatal("second Accept succeeded, want invalid-state")
	} else {
		failureActionsProblem(t, err, 409, errorCodeInvalidState)
	}
	if events := env.events(); len(events) != 1 {
		t.Fatalf("events after second accept = %v, want one", events)
	}
}

// TestAcceptValidationErrorsDoNotChangeState checks accept field validation and state checks leave the segment untouched.
func TestAcceptValidationErrorsDoNotChangeState(t *testing.T) {
	long := strings.Repeat("a", 1025)
	cases := []struct {
		name   string
		reason string
		by     string
	}{
		{name: "missing requested_by", reason: "ok", by: ""},
		{name: "blank requested_by", reason: "ok", by: "  "},
		{name: "long requested_by", reason: "ok", by: long},
		{name: "missing reason", reason: "", by: "ops"},
		{name: "blank reason", reason: " \t", by: "ops"},
		{name: "long reason", reason: long, by: "ops"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			env := newFailureActionsEnv(t, nil)
			env.seedTarget(nil)
			seg := env.seedSegment("train/main/accept-validation", "head-av", "segment", "failed", nil)
			failureActionsSeedFailedRuns(env, seg.ID, []faRunSeed{{RunID: 701, Attempt: 1, Demand: `{"hosted":1}`}})
			if _, err := env.svc.Accept(context.Background(), AcceptRequest{ID: seg.ID, Reason: tc.reason, RequestedBy: tc.by}); err == nil {
				t.Fatal("Accept invalid request succeeded")
			} else {
				failureActionsProblem(t, err, 400, errorCodeInvalidRequest)
			}
			if got := env.segment(seg.ID); got.State != "failed" || got.AcceptedFailure || got.AcceptReason != "" {
				t.Fatalf("segment after invalid accept = %+v, want unchanged failed", got)
			}
			if len(env.events()) != 0 || len(env.actions()) != 0 {
				t.Fatalf("invalid accept wrote events=%v actions=%v", env.events(), env.actions())
			}
		})
	}

	t.Run("non-failed state", func(t *testing.T) {
		env := newFailureActionsEnv(t, nil)
		env.seedTarget(nil)
		seg := env.seedSegment("train/main/accept-state", "head-as", "segment", "checking", nil)
		if _, err := env.svc.Accept(context.Background(), AcceptRequest{ID: seg.ID, Reason: "ok", RequestedBy: "ops"}); err == nil {
			t.Fatal("Accept checking segment succeeded")
		} else {
			failureActionsProblem(t, err, 409, errorCodeInvalidState)
		}
		if got := env.segment(seg.ID); got.State != "checking" || got.AcceptedFailure {
			t.Fatalf("segment after rejected accept = %+v, want unchanged checking", got)
		}
	})

	t.Run("not found", func(t *testing.T) {
		env := newFailureActionsEnv(t, nil)
		env.seedTarget(nil)
		if _, err := env.svc.Accept(context.Background(), AcceptRequest{ID: 999, Reason: "ok", RequestedBy: "ops"}); err == nil {
			t.Fatal("Accept unknown segment succeeded")
		} else {
			failureActionsProblem(t, err, 404, errorCodeNotFound)
		}
	})

	t.Run("reason at limit", func(t *testing.T) {
		env := newFailureActionsEnv(t, nil)
		env.seedTarget(nil)
		seg := env.seedSegment("train/main/accept-limit", "head-al", "segment", "failed", nil)
		failureActionsSeedFailedRuns(env, seg.ID, []faRunSeed{{RunID: 702, Attempt: 1, Demand: `{"hosted":1}`}})
		reason := strings.Repeat("r", 1024)
		if _, err := env.svc.Accept(context.Background(), AcceptRequest{ID: seg.ID, Reason: reason, RequestedBy: strings.Repeat("b", 1024)}); err != nil {
			t.Fatalf("Accept at 1024-byte limits: %v", err)
		}
		if got := env.segment(seg.ID); got.State != "passed" || got.AcceptReason != reason {
			t.Fatalf("segment after boundary accept = %+v", got)
		}
	})
}

// TestFailureTimeoutVoidsFailedAndLaterSegments checks timeout voids the failed segment and its successors, rolls next_base back, records timeout events and runs hooks.
func TestFailureTimeoutVoidsFailedAndLaterSegments(t *testing.T) {
	env := newFailureActionsEnv(t, nil)
	rec := &recordingVoidHooks{}
	env.svc.voidSegmentHook = rec
	env.svc.pendingActionHook = rec
	env.seedTarget(nil)
	failedAt := env.now.Add(-30 * time.Minute)
	pr1, pr2 := 21, 22
	seg1 := env.seedSegment("train/main/t1", "head-1", "segment", "failed", func(row *segmentRow) {
		row.FailedAt = &failedAt
		row.CheckPR = &pr1
	})
	seg2 := env.seedSegment("train/main/t2", "head-2", "segment", "accepted", func(row *segmentRow) {
		row.CheckPR = &pr2
	})
	seg3 := env.seedSegment("train/main/t3", "head-3", "segment", "checking", nil)
	env.seedRunFailure(seg1.ID, 801, 1, `{"hosted":1}`)
	env.arb.RestoreReservation(env.target, int(seg1.ID), "segment", seg1.AcceptedAt, map[string]int{arbiterHostedPool: 1}, env.now)
	voided, err := stageFailureTimeout(context.Background(), env.svc, env.arb, env.act, env.actor, env.tickStateAt(env.now), env.now, 30*time.Minute)
	if err != nil {
		t.Fatalf("stageFailureTimeout: %v", err)
	}
	if !slices.Equal(voided, []int64{seg1.ID, seg2.ID, seg3.ID}) {
		t.Fatalf("voided = %v, want [%d %d %d]", voided, seg1.ID, seg2.ID, seg3.ID)
	}
	for _, id := range []int64{seg1.ID, seg2.ID, seg3.ID} {
		got := env.segment(id)
		if got.State != "voided" || got.Ended == nil || !got.Ended.Equal(env.now) || got.Why != "" {
			t.Fatalf("segment %d after timeout = %+v, want voided at %v with empty why", id, got, env.now)
		}
	}
	target := env.targetRow()
	if target.NextBase != "target-head" {
		t.Fatalf("target next_base after timeout = %q, want target-head", target.NextBase)
	}
	events := env.events()
	if len(events) != 3 {
		t.Fatalf("events after timeout = %v, want three segment_voided", events)
	}
	for i, ev := range events {
		if ev.Type != "segment_voided" || ev.SegmentID != []int64{seg1.ID, seg2.ID, seg3.ID}[i] ||
			ev.Reason != "timeout" || ev.ReasonDetail != "" || ev.By != "system" || ev.NextBase != "target-head" {
			t.Fatalf("timeout event %d = %+v, want timeout by system next_base target-head", i, ev)
		}
	}
	calls := rec.snapshotCalls()
	if len(calls) == 0 || calls[0].Kind != "segments" || calls[0].Target != env.target ||
		!slices.Equal(calls[0].SegmentIDs, []int64{seg1.ID, seg2.ID, seg3.ID}) {
		t.Fatalf("void hook calls = %+v, want segments %v", calls, []int64{seg1.ID, seg2.ID, seg3.ID})
	}
	actions := env.actions()
	if len(actions) != 2 {
		t.Fatalf("void actions len = %d, want 2 close_check_request actions", len(actions))
	}
	for i, row := range actions {
		if row.Kind != actionKindCloseCheckRequest || row.Status != string(actionPending) {
			t.Fatalf("void action %d = kind %q status %q, want pending close_check_request", i, row.Kind, row.Status)
		}
	}
}

// TestFailureTimeoutRollsBackToPreviousOpenHead checks timeout next_base falls back to the previous open segment head.
func TestFailureTimeoutRollsBackToPreviousOpenHead(t *testing.T) {
	env := newFailureActionsEnv(t, nil)
	env.seedTarget(nil)
	env.seedSegment("train/main/prev", "head-prev", "segment", "passed", nil)
	failedAt := env.now.Add(-31 * time.Minute)
	seg := env.seedSegment("train/main/fail", "head-fail", "segment", "failed", func(row *segmentRow) {
		row.FailedAt = &failedAt
	})
	env.seedSegment("train/main/after", "head-after", "segment", "accepted", nil)
	voided, err := stageFailureTimeout(context.Background(), env.svc, env.arb, env.act, env.actor, env.tickStateAt(env.now), env.now, 30*time.Minute)
	if err != nil {
		t.Fatalf("stageFailureTimeout: %v", err)
	}
	if !slices.Equal(voided, []int64{seg.ID, seg.ID + 1}) {
		t.Fatalf("voided = %v, want [%d %d]", voided, seg.ID, seg.ID+1)
	}
	if target := env.targetRow(); target.NextBase != "head-prev" {
		t.Fatalf("target next_base = %q, want head-prev", target.NextBase)
	}
}

// TestFailureTimeoutDoesNotVoidBeforeDeadline checks timeout keeps segments before the exact deadline.
func TestFailureTimeoutDoesNotVoidBeforeDeadline(t *testing.T) {
	env := newFailureActionsEnv(t, nil)
	env.seedTarget(nil)
	failedAt := env.now.Add(-30*time.Minute + time.Second)
	seg := env.seedSegment("train/main/soon", "head-soon", "segment", "failed", func(row *segmentRow) {
		row.FailedAt = &failedAt
	})
	voided, err := stageFailureTimeout(context.Background(), env.svc, env.arb, env.act, env.actor, env.tickStateAt(env.now), env.now, 30*time.Minute)
	if err != nil {
		t.Fatalf("stageFailureTimeout: %v", err)
	}
	if len(voided) != 0 {
		t.Fatalf("voided before deadline = %v, want none", voided)
	}
	if got := env.segment(seg.ID); got.State != "failed" {
		t.Fatalf("segment before deadline = %q, want failed", got.State)
	}
	if events := env.events(); len(events) != 0 {
		t.Fatalf("events before deadline = %v, want none", events)
	}
}

// TestFailureTimeoutCountsDuringPause checks a paused target still voids timed-out failed segments.
func TestFailureTimeoutCountsDuringPause(t *testing.T) {
	env := newFailureActionsEnv(t, nil)
	env.seedTarget(func(row *targetRow) { row.Paused = true })
	failedAt := env.now.Add(-31 * time.Minute)
	seg := env.seedSegment("train/main/paused-timeout", "head-pt", "segment", "failed", func(row *segmentRow) {
		row.FailedAt = &failedAt
	})
	voided, err := stageFailureTimeout(context.Background(), env.svc, env.arb, env.act, env.actor, env.tickStateAt(env.now), env.now, 30*time.Minute)
	if err != nil {
		t.Fatalf("stageFailureTimeout paused: %v", err)
	}
	if !slices.Equal(voided, []int64{seg.ID}) {
		t.Fatalf("voided during pause = %v, want [%d]", voided, seg.ID)
	}
	if got := env.segment(seg.ID); got.State != "voided" {
		t.Fatalf("segment during pause = %q, want voided", got.State)
	}
	events := env.events()
	if len(events) != 1 || events[0].Type != "segment_voided" || events[0].Reason != "timeout" || events[0].By != "system" {
		t.Fatalf("events during pause = %+v, want timeout segment_voided", events)
	}
}

// TestFailureActionsCancelFailedSegment checks cancel reuses the void cascade for a failed segment.
func TestFailureActionsCancelFailedSegment(t *testing.T) {
	env := newFailureActionsEnv(t, nil)
	env.seedTarget(nil)
	seg1 := env.seedSegment("train/main/cancel1", "head-c1", "segment", "failed", nil)
	seg2 := env.seedSegment("train/main/cancel2", "head-c2", "segment", "accepted", nil)
	env.seedRunFailure(seg1.ID, 901, 1, `{"hosted":1}`)
	resp, err := env.svc.Cancel(context.Background(), CancelRequest{ID: seg1.ID, Reason: "not needed", RequestedBy: "ops"})
	if err != nil {
		t.Fatalf("Cancel failed segment: %v", err)
	}
	if !slices.Equal(resp.VoidedSegments, []int64{seg1.ID, seg2.ID}) || resp.NextBase != "target-head" {
		t.Fatalf("Cancel failed segment resp = %+v, want voided [%d %d] next_base target-head", resp, seg1.ID, seg2.ID)
	}
	events := env.events()
	if len(events) != 2 || events[0].Reason != "cancelled" || events[1].Reason != "superseded" ||
		events[0].By != "ops" || events[0].ReasonDetail != "not needed" {
		t.Fatalf("cancel failed events = %+v", events)
	}
}

// TestRetryPollIgnoresOldFailedAttempt checks polling after retry does not fail the segment again for the old attempt.
func TestRetryPollIgnoresOldFailedAttempt(t *testing.T) {
	repo := newTestGitRepo(t)
	base := repo.Commit("base", map[string]string{"base.txt": "base\n"})
	head := repo.Commit("head", map[string]string{"change.txt": "change\n"})
	env := newFailureActionsEnv(t, nil)
	env.svc.repoRoot = repo.Dir()
	env.seedTarget(nil)
	pr := 56
	seg := env.seedSegment("train/main/old-attempt", head, "segment", "failed", func(row *segmentRow) {
		row.Base = base
		row.Head = head
		row.CheckPR = &pr
	})
	failureActionsSeedFailedRuns(env, seg.ID, []faRunSeed{{RunID: 500, Attempt: 1, Demand: `{"hosted":1}`}})
	env.gh.setRequiredChecks(env.target, github.RequiredChecks{
		All:    false,
		Checks: []github.RequiredCheck{{Context: "unit", AppID: 9}},
	})
	started := env.now.Add(-2 * time.Minute)
	ended := env.now.Add(-time.Minute)
	env.gh.setCheckRuns(seg.Head, github.CheckRun{
		ID: 7001, Name: "unit", AppID: 9, Status: "completed", Conclusion: "failure",
		CheckSuiteID: 77, HeadSHA: seg.Head, StartedAt: started, CompletedAt: ended,
	})
	env.gh.setWorkflowRuns(github.WorkflowRun{
		ID: 500, Name: "ci", Event: "pull_request", Status: "completed", Conclusion: "failure",
		HeadSHA: seg.Head, CheckSuiteID: 77, RunAttempt: 1, StartedAt: started, UpdatedAt: ended,
		URL: "https://example.test/runs/500", PullRequests: []int{pr},
	})
	env.gh.setJobs(500, github.Job{ID: 10, RunID: 500, Name: "unit", Status: "completed", Conclusion: "failure", Labels: []string{"ubuntu-latest"}})
	env.gh.setJobLog(10, "--- FAIL: TestOld\n")
	env.gh.configure(func(f *actionsFakeGitHub) {
		f.rerunFn = func(ctx context.Context, runID int64) (github.Rerun, error) {
			return github.Rerun{}, &github.Error{Kind: github.GitHub, Status: 500, Message: "temporary rerun failure"}
		}
	})
	if _, err := env.svc.Retry(context.Background(), RetryRequest{ID: seg.ID, RequestedBy: "ops"}); err != nil {
		t.Fatalf("Retry: %v", err)
	}
	env.waitIdle()
	if got := env.segment(seg.ID); got.State != "checking" || got.FailedAt != nil {
		t.Fatalf("segment after retry = %+v, want checking", got)
	}
	if rows := env.actions(); len(rows) != 1 || rows[0].Kind != actionKindRerunFailedJobs || rows[0].Status != string(actionPending) {
		t.Fatalf("actions after retry = %+v, want one pending rerun", rows)
	}
	if err := stagePollChecks(context.Background(), env.svc, env.arb, env.act, env.actor, env.tickStateAt(env.now), env.now); err != nil {
		t.Fatalf("stagePollChecks() error = %v", err)
	}
	got := env.segment(seg.ID)
	if got.State != "checking" || got.FailedAt != nil {
		t.Fatalf("segment after polling old attempt = %+v, want checking", got)
	}
	events := env.events()
	for _, ev := range events {
		if ev.Type == "segment_failed" {
			t.Fatalf("polling old attempt appended segment_failed: %+v", events)
		}
	}
	if len(events) != 1 || events[0].Type != "segment_retry_requested" {
		t.Fatalf("events after polling old attempt = %v, want segment_retry_requested only", events)
	}
}

// TestCancelDuringPendingRerunDoesNotRerun checks pending rerun intents stop after cancel and restart.
func TestCancelDuringPendingRerunDoesNotRerun(t *testing.T) {
	t.Run("retry after cancel", func(t *testing.T) {
		env := newFailureActionsEnv(t, nil)
		env.seedTarget(nil)
		seg := env.seedSegment("train/main/cancel-rerun", "head-cancel-rerun", "segment", "failed", nil)
		failureActionsSeedFailedRuns(env, seg.ID, []faRunSeed{{RunID: 510, Attempt: 1, Demand: `{"hosted":1}`}})
		env.gh.setWorkflowRuns(github.WorkflowRun{ID: 510, Status: "failed", Conclusion: "failure", RunAttempt: 1})
		var mu sync.Mutex
		calls := 0
		env.gh.configure(func(f *actionsFakeGitHub) {
			f.rerunFn = func(ctx context.Context, runID int64) (github.Rerun, error) {
				mu.Lock()
				calls++
				n := calls
				mu.Unlock()
				if n == 1 {
					return github.Rerun{}, &github.Error{Kind: github.GitHub, Status: 500, Message: "temporary rerun failure"}
				}
				return github.Rerun{RunID: runID}, nil
			}
		})
		if _, err := env.svc.Retry(context.Background(), RetryRequest{ID: seg.ID, RequestedBy: "ops"}); err != nil {
			t.Fatalf("Retry: %v", err)
		}
		env.waitIdle()
		rows := env.actions()
		if len(rows) != 1 || rows[0].Kind != actionKindRerunFailedJobs || rows[0].Status != string(actionPending) {
			t.Fatalf("actions after transient rerun = %+v, want one pending rerun", rows)
		}
		if _, err := env.svc.Cancel(context.Background(), CancelRequest{ID: seg.ID, Reason: "cancel pending rerun", RequestedBy: "ops"}); err != nil {
			t.Fatalf("Cancel: %v", err)
		}
		if got := env.segment(seg.ID); got.State != "voided" || got.Ended == nil {
			t.Fatalf("segment after cancel = %+v, want voided", got)
		}
		env.clk.Advance(time.Minute)
		env.act.Kick()
		env.waitIdle()
		mu.Lock()
		gotCalls := calls
		mu.Unlock()
		if gotCalls != 1 {
			t.Fatalf("RerunFailedJobs calls after cancel retry = %d, want 1", gotCalls)
		}
		rows = env.actions()
		if len(rows) != 1 || rows[0].Status != string(actionDone) {
			t.Fatalf("actions after cancel retry = %+v, want one done", rows)
		}
	})

	t.Run("restart reconciliation", func(t *testing.T) {
		env := newFailureActionsEnv(t, nil)
		env.seedTarget(nil)
		ended := env.now
		seg := env.seedSegment("train/main/restart-rerun", "head-restart-rerun", "segment", "voided", func(row *segmentRow) {
			row.Ended = &ended
			row.Why = "cancelled"
		})
		env.gh.setWorkflowRuns(github.WorkflowRun{ID: 610, Status: "failed", Conclusion: "failure", RunAttempt: 1})
		var mu sync.Mutex
		calls := 0
		env.gh.configure(func(f *actionsFakeGitHub) {
			f.rerunFn = func(ctx context.Context, runID int64) (github.Rerun, error) {
				mu.Lock()
				calls++
				mu.Unlock()
				return github.Rerun{RunID: runID}, nil
			}
		})
		id, err := env.act.Enqueue(context.Background(), env.db, env.repo, actionIntent{
			Kind:            actionKindRerunFailedJobs,
			Target:          env.target,
			SegmentID:       seg.ID,
			RunID:           610,
			PreviousAttempt: 1,
		})
		if err != nil {
			t.Fatalf("Enqueue rerun action: %v", err)
		}
		if err := env.act.ReconcilePending(context.Background()); err != nil {
			t.Fatalf("ReconcilePending: %v", err)
		}
		mu.Lock()
		gotCalls := calls
		mu.Unlock()
		if gotCalls != 0 {
			t.Fatalf("RerunFailedJobs calls after restart reconcile = %d, want 0", gotCalls)
		}
		rows := env.actions()
		if len(rows) != 1 || rows[0].ID != id || rows[0].Status != string(actionDone) {
			t.Fatalf("actions after restart reconcile = %+v, want one done", rows)
		}
	})
}

// TestActionRetryTimestampsSampledAtCommit checks retry action and event timestamps use the clock at commit even when Retry waits in the actor queue.
func TestActionRetryTimestampsSampledAtCommit(t *testing.T) {
	env := newFailureActionsEnv(t, nil)
	env.seedTarget(nil)
	seg := env.seedSegment("train/main/retry-queue", "head-retry", "segment", "failed", nil)
	failureActionsSeedFailedRuns(env, seg.ID, []faRunSeed{
		{RunID: 601, Attempt: 1, Demand: `{"hosted":1}`},
		{RunID: 602, Attempt: 1, Demand: `{"hosted":1}`},
	})

	blockerEntered := make(chan struct{})
	release := make(chan struct{})
	var releaseOnce sync.Once
	releaseActor := func() {
		releaseOnce.Do(func() { close(release) })
	}
	defer releaseActor()
	blockerDone := make(chan struct{})
	go func() {
		_ = env.actor.run(context.Background(), func() error {
			close(blockerEntered)
			<-release
			return nil
		})
		close(blockerDone)
	}()
	select {
	case <-blockerEntered:
	case <-time.After(testHangTimeout):
		t.Fatal("timed out waiting for actor blocker")
	}

	type retryCall struct {
		resp RetryResponse
		err  error
	}
	retryDone := make(chan retryCall, 1)
	go func() {
		resp, err := env.svc.Retry(context.Background(), RetryRequest{ID: seg.ID, RequestedBy: "ops"})
		retryDone <- retryCall{resp: resp, err: err}
	}()

	deadline := time.After(testHangTimeout)
	for {
		env.actor.mu.Lock()
		pending := env.actor.pending
		change := env.actor.change
		env.actor.mu.Unlock()
		if pending >= 2 {
			break
		}
		select {
		case <-change:
		case <-deadline:
			releaseActor()
			t.Fatal("timed out waiting for Retry to queue behind actor blocker")
		}
	}

	const midAdvance = 2 * time.Second
	const commitAdvance = 2 * time.Second
	env.clk.Advance(midAdvance)
	mid := env.clk.Now()
	priorID, err := env.st.insertAction(env.db, actionRow{
		Repo:     env.repo,
		Target:   env.target,
		Kind:     actionKindCreateCheckRequest,
		Intent:   `{"target":"main","head":"head-prior"}`,
		Status:   string(actionDone),
		Created:  mid,
		Finished: &mid,
		Result:   `{}`,
	})
	if err != nil {
		t.Fatalf("inserting prior action: %v", err)
	}
	env.clk.Advance(commitAdvance)
	commitAt := env.clk.Now()
	releaseActor()

	select {
	case res := <-retryDone:
		if res.err != nil {
			t.Fatalf("Retry: %v", res.err)
		}
		if res.resp.State != "checking" {
			t.Fatalf("Retry state = %q, want checking", res.resp.State)
		}
	case <-time.After(testHangTimeout):
		t.Fatal("timed out waiting for Retry commit")
	}
	select {
	case <-blockerDone:
	case <-time.After(testHangTimeout):
		t.Fatal("timed out waiting for actor blocker to exit")
	}
	env.waitIdle()

	rows := env.actions()
	if len(rows) != 3 {
		t.Fatalf("actions = %+v, want prior action plus two rerun actions", rows)
	}
	if rows[0].ID != priorID || !rows[0].Created.Equal(mid) || rows[0].Finished == nil || !rows[0].Finished.Equal(mid) {
		t.Errorf("prior action = %+v, want id %d created/finished %v", rows[0], priorID, mid)
	}
	for _, row := range rows[1:] {
		if row.ID <= priorID {
			t.Errorf("retry action id %d <= prior action id %d", row.ID, priorID)
		}
		if row.Kind != actionKindRerunFailedJobs || row.Status != string(actionDone) {
			t.Errorf("retry action = kind %q status %q, want done rerun_failed_jobs", row.Kind, row.Status)
		}
		if !row.Created.Equal(commitAt) {
			t.Errorf("retry action %d created = %v, want commit time %v", row.ID, row.Created, commitAt)
		}
		if row.Finished == nil {
			t.Errorf("retry action %d finished = nil, want %v", row.ID, commitAt)
			continue
		}
		if !row.Finished.Equal(commitAt) {
			t.Errorf("retry action %d finished = %v, want %v", row.ID, *row.Finished, commitAt)
		}
		if row.Finished.Before(row.Created) {
			t.Errorf("retry action %d finished %v precedes created %v", row.ID, *row.Finished, row.Created)
		}
	}
	assertActionTimestampsMonotonic(t, rows)
	events := env.events()
	if len(events) != 1 || events[0].Type != "segment_retry_requested" {
		t.Fatalf("events = %+v, want one segment_retry_requested", events)
	}
	if !events[0].At.Equal(commitAt) {
		t.Errorf("segment_retry_requested at = %v, want commit time %v", events[0].At, commitAt)
	}
}

// TestFailureTimeoutUsesCommitTime checks timeout voids stamp commit time while the deadline comparison keeps the passed tick time.
func TestFailureTimeoutUsesCommitTime(t *testing.T) {
	t.Run("void uses commit clock", func(t *testing.T) {
		env := newFailureActionsEnv(t, nil)
		env.svc.pendingActionHook = nil
		env.seedTarget(nil)
		pr := 77
		failedAt := env.now.Add(-30 * time.Minute)
		seg := env.seedSegment("train/main/timeout-commit", "head-to", "segment", "failed", func(row *segmentRow) {
			row.FailedAt = &failedAt
			row.CheckPR = &pr
		})
		const advance = 5 * time.Minute
		env.clk.Advance(advance)
		commitAt := env.now.Add(advance)
		voided, err := stageFailureTimeout(context.Background(), env.svc, env.arb, env.act, env.actor, env.tickStateAt(env.now), env.now, 30*time.Minute)
		if err != nil {
			t.Fatalf("stageFailureTimeout: %v", err)
		}
		if !slices.Equal(voided, []int64{seg.ID}) {
			t.Fatalf("voided = %v, want [%d]", voided, seg.ID)
		}
		got := env.segment(seg.ID)
		if got.State != "voided" || got.Ended == nil || !got.Ended.Equal(commitAt) {
			t.Fatalf("voided segment = %+v, want ended %v", got, commitAt)
		}
		events := env.events()
		if len(events) != 1 || events[0].Type != "segment_voided" || !events[0].At.Equal(commitAt) {
			t.Fatalf("events = %+v, want segment_voided at %v", events, commitAt)
		}
		actions := env.actions()
		if len(actions) != 1 || actions[0].Kind != actionKindCloseCheckRequest || !actions[0].Created.Equal(commitAt) {
			t.Fatalf("actions = %+v, want close_check_request created at %v", actions, commitAt)
		}
	})

	t.Run("deadline comparison keeps passed now", func(t *testing.T) {
		env := newFailureActionsEnv(t, nil)
		env.svc.pendingActionHook = nil
		env.seedTarget(nil)
		failedAt := env.now.Add(-30*time.Minute + time.Second)
		seg := env.seedSegment("train/main/timeout-compare", "head-tc", "segment", "failed", func(row *segmentRow) {
			row.FailedAt = &failedAt
		})
		env.clk.Advance(5 * time.Minute)
		voided, err := stageFailureTimeout(context.Background(), env.svc, env.arb, env.act, env.actor, env.tickStateAt(env.now), env.now, 30*time.Minute)
		if err != nil {
			t.Fatalf("stageFailureTimeout: %v", err)
		}
		if len(voided) != 0 {
			t.Fatalf("voided = %v, want none before tick-time deadline", voided)
		}
		if got := env.segment(seg.ID); got.State != "failed" {
			t.Fatalf("segment state = %q, want failed", got.State)
		}
		if events := env.events(); len(events) != 0 {
			t.Fatalf("events = %+v, want none", events)
		}
	})
}

func blockFailureActionsActor(t *testing.T, env *failureActionsEnv) func() {
	t.Helper()
	entered := make(chan struct{})
	release := make(chan struct{})
	done := make(chan struct{})
	var once sync.Once
	go func() {
		_ = env.actor.run(context.Background(), func() error {
			close(entered)
			<-release
			return nil
		})
		close(done)
	}()
	select {
	case <-entered:
	case <-time.After(testHangTimeout):
		t.Fatal("timed out waiting for actor blocker")
	}
	return func() {
		once.Do(func() { close(release) })
		select {
		case <-done:
		case <-time.After(testHangTimeout):
			t.Fatal("timed out waiting for actor blocker to exit")
		}
	}
}

// TestCancelAndAcceptTimestampsSampledAtCommit checks cancel and accept timestamps use the commit clock after waiting in the actor queue.
func TestCancelAndAcceptTimestampsSampledAtCommit(t *testing.T) {
	const advance = 5 * time.Minute

	t.Run("cancel", func(t *testing.T) {
		env := newFailureActionsEnv(t, nil)
		env.svc.pendingActionHook = nil
		env.seedTarget(nil)
		pr := 61
		seg := env.seedSegment("train/main/cancel-commit-time", "head-cct", "segment", "accepted", func(row *segmentRow) {
			row.CheckPR = &pr
		})
		release := blockFailureActionsActor(t, env)
		defer release()
		type cancelCall struct {
			resp CancelResponse
			err  error
		}
		cancelDone := make(chan cancelCall, 1)
		go func() {
			resp, err := env.svc.Cancel(context.Background(), CancelRequest{ID: seg.ID, Reason: "wait for release", RequestedBy: "ops"})
			cancelDone <- cancelCall{resp: resp, err: err}
		}()
		waitForActorPending(t, env.actor, 2)
		env.clk.Advance(advance)
		commitAt := env.now.Add(advance)
		release()
		select {
		case call := <-cancelDone:
			if call.err != nil {
				t.Fatalf("Cancel: %v", call.err)
			}
		case <-time.After(testHangTimeout):
			t.Fatal("timed out waiting for Cancel commit")
		}
		got := env.segment(seg.ID)
		if got.State != "voided" || got.Ended == nil || !got.Ended.Equal(commitAt) {
			t.Fatalf("segment after cancel = %+v, want ended %v", got, commitAt)
		}
		events := env.events()
		if len(events) != 1 || events[0].Type != "segment_voided" || !events[0].At.Equal(commitAt) {
			t.Fatalf("events after cancel = %+v, want segment_voided at %v", events, commitAt)
		}
		actions := env.actions()
		if len(actions) != 1 || actions[0].Kind != actionKindCloseCheckRequest || !actions[0].Created.Equal(commitAt) {
			t.Fatalf("actions after cancel = %+v, want close_check_request created at %v", actions, commitAt)
		}
	})

	t.Run("accept", func(t *testing.T) {
		env := newFailureActionsEnv(t, nil)
		env.svc.pendingActionHook = nil
		env.seedTarget(nil)
		seg := env.seedSegment("train/main/accept-commit-time", "head-act", "segment", "failed", nil)
		release := blockFailureActionsActor(t, env)
		defer release()
		type acceptCall struct {
			resp AcceptResponse
			err  error
		}
		acceptDone := make(chan acceptCall, 1)
		go func() {
			resp, err := env.svc.Accept(context.Background(), AcceptRequest{ID: seg.ID, Reason: "known flaky", RequestedBy: "ops"})
			acceptDone <- acceptCall{resp: resp, err: err}
		}()
		waitForActorPending(t, env.actor, 2)
		env.clk.Advance(advance)
		commitAt := env.now.Add(advance)
		release()
		select {
		case call := <-acceptDone:
			if call.err != nil {
				t.Fatalf("Accept: %v", call.err)
			}
			if call.resp.State != "passed" {
				t.Fatalf("Accept state = %q, want passed", call.resp.State)
			}
		case <-time.After(testHangTimeout):
			t.Fatal("timed out waiting for Accept commit")
		}
		events := env.events()
		if len(events) != 1 || events[0].Type != "segment_passed" || !events[0].At.Equal(commitAt) {
			t.Fatalf("events after accept = %+v, want segment_passed at %v", events, commitAt)
		}
	})
}

// TestQueuedTickAndCancelEventTimesNeverGoBackwards checks a queued tick event and later cancel event keep non-decreasing at by id.
func TestQueuedTickAndCancelEventTimesNeverGoBackwards(t *testing.T) {
	env := newFailureActionsEnv(t, nil)
	env.svc.pendingActionHook = nil
	env.svc.tickExtension = &recordingTickExtension{callback: func(ctx context.Context, a *targetActor, st *tickState) error {
		return stageLandAndBreakage(ctx, env.svc, env.arb, env.act, env.svc.repoRoot, a, st)
	}}
	env.seedTarget(func(row *targetRow) {
		row.Paused = true
		row.PausedSince = supportTimePtr(env.now)
		row.PausedReason = "maintenance"
	})
	seg := env.seedSegment("train/main/order-cancel", "seg-head-order", "segment", "accepted", nil)
	env.gh.setBranch("main", "target-head")
	env.gh.setBranch(seg.Branch, seg.Head)
	env.gh.setRequiredChecks(env.target, github.RequiredChecks{
		Checks:  []github.RequiredCheck{{Context: "ci"}},
		Sources: []string{"branch_protection"},
	})
	env.gh.setCheckRuns("target-head", github.CheckRun{
		ID: 21, Name: "ci", AppID: 0, Status: "completed", Conclusion: "failure",
		CheckSuiteID: 77, HeadSHA: "target-head", StartedAt: env.now.Add(-time.Minute),
		DetailsURL: "https://example.test/checks/21",
	})
	release := blockFailureActionsActor(t, env)
	defer release()
	tickDone := make(chan error, 1)
	go func() {
		tickDone <- env.actor.run(context.Background(), func() error {
			return env.actor.tick(context.Background())
		})
	}()
	waitForActorPending(t, env.actor, 2)
	cancelDone := make(chan error, 1)
	go func() {
		_, err := env.svc.Cancel(context.Background(), CancelRequest{ID: seg.ID, Reason: "order", RequestedBy: "ops"})
		cancelDone <- err
	}()
	waitForActorPending(t, env.actor, 3)
	const advance = 5 * time.Minute
	env.clk.Advance(advance)
	release()
	select {
	case err := <-tickDone:
		if err != nil {
			t.Fatalf("tick: %v", err)
		}
	case <-time.After(testHangTimeout):
		t.Fatal("timed out waiting for queued tick")
	}
	select {
	case err := <-cancelDone:
		if err != nil {
			t.Fatalf("Cancel: %v", err)
		}
	case <-time.After(testHangTimeout):
		t.Fatal("timed out waiting for queued Cancel")
	}
	events := env.events()
	sawBreakage := false
	sawVoided := false
	for i, ev := range events {
		if i > 0 && ev.At.Before(events[i-1].At) {
			t.Fatalf("event at went backwards: id %d %s at %v follows id %d %s at %v",
				ev.ID, ev.Type, ev.At, events[i-1].ID, events[i-1].Type, events[i-1].At)
		}
		switch ev.Type {
		case "target_breakage_opened":
			sawBreakage = true
		case "segment_voided":
			sawVoided = true
		}
	}
	if !sawBreakage || !sawVoided {
		t.Fatalf("events = %+v, want target_breakage_opened and segment_voided", events)
	}
}
