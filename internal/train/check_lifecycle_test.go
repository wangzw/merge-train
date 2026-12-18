package train

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"gorm.io/gorm"

	"github.com/wangzw/merge-train/internal/github"
)

type checkLifecycleFakeGitHub struct {
	*fakeGitHub

	mu               sync.Mutex
	ensureErr        error
	ensureCalls      int
	ensureRequests   []github.CheckRequest
	ensureHook       func(context.Context, github.CheckRequest, github.CheckRequestRef)
	checkRunCalls    atomic.Int64
	workflowRunCalls atomic.Int64
	runJobCalls      atomic.Int64
}

var _ github.Client = (*checkLifecycleFakeGitHub)(nil)

func newCheckLifecycleFakeGitHub() *checkLifecycleFakeGitHub {
	return &checkLifecycleFakeGitHub{fakeGitHub: newFakeGitHub()}
}

func (f *checkLifecycleFakeGitHub) setEnsureError(err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.ensureErr = err
}

func (f *checkLifecycleFakeGitHub) setEnsureHook(hook func(context.Context, github.CheckRequest, github.CheckRequestRef)) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.ensureHook = hook
}

func (f *checkLifecycleFakeGitHub) ensureSnapshot() (int, []github.CheckRequest) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.ensureCalls, append([]github.CheckRequest(nil), f.ensureRequests...)
}

func (f *checkLifecycleFakeGitHub) CheckRuns(ctx context.Context, sha string, filter github.CheckFilter) ([]github.CheckRun, error) {
	f.checkRunCalls.Add(1)
	runs, err := f.fakeGitHub.CheckRuns(ctx, sha, filter)
	if err != nil || len(filter.Checks) == 0 {
		return runs, err
	}
	return checkTestLatestRunsByIdentity(runs, filter.Checks), nil
}

func (f *checkLifecycleFakeGitHub) checkRunCallCount() int64 {
	return f.checkRunCalls.Load()
}

func (f *checkLifecycleFakeGitHub) WorkflowRuns(ctx context.Context, sha string, filter github.RunFilter) ([]github.WorkflowRun, error) {
	f.workflowRunCalls.Add(1)
	return f.fakeGitHub.WorkflowRuns(ctx, sha, filter)
}

func (f *checkLifecycleFakeGitHub) workflowRunCallCount() int64 {
	return f.workflowRunCalls.Load()
}

func (f *checkLifecycleFakeGitHub) RunJobs(ctx context.Context, runID int64) ([]github.Job, error) {
	f.runJobCalls.Add(1)
	return f.fakeGitHub.RunJobs(ctx, runID)
}

func (f *checkLifecycleFakeGitHub) runJobCallCount() int64 {
	return f.runJobCalls.Load()
}

func (f *checkLifecycleFakeGitHub) EnsureCheckRequest(ctx context.Context, req github.CheckRequest) (github.CheckRequestRef, error) {
	f.mu.Lock()
	f.ensureCalls++
	f.ensureRequests = append(f.ensureRequests, req)
	err := f.ensureErr
	hook := f.ensureHook
	f.mu.Unlock()
	if err != nil {
		return github.CheckRequestRef{}, err
	}
	ref, err := f.fakeGitHub.EnsureCheckRequest(ctx, req)
	if err == nil && hook != nil {
		hook(ctx, req, ref)
	}
	return ref, err
}

type checkLifecycleEnv struct {
	t      *testing.T
	svc    *Service
	db     *gorm.DB
	st     *store
	gh     *checkLifecycleFakeGitHub
	clk    *testClock
	cfg    Config
	repo   string
	target string
	now    time.Time
	arb    *arbiter
	act    *actionExecutor
	actor  *targetActor
}

func newCheckLifecycleEnv(t *testing.T, configure func(*Config, *checkLifecycleFakeGitHub)) *checkLifecycleEnv {
	t.Helper()
	return newCheckLifecycleEnvWithDB(t, configure, newStoreTestDB(t))
}

func newCheckLifecycleWALEnv(t *testing.T, configure func(*Config, *checkLifecycleFakeGitHub)) *checkLifecycleEnv {
	t.Helper()
	return newCheckLifecycleEnvWithDB(t, configure, newWALStoreTestDB(t))
}

func newCheckLifecycleEnvWithDB(t *testing.T, configure func(*Config, *checkLifecycleFakeGitHub), db *gorm.DB) *checkLifecycleEnv {
	t.Helper()
	cfg := supportTestConfig()
	gh := newCheckLifecycleFakeGitHub()
	if configure != nil {
		configure(&cfg, gh)
	}
	clk := newTestClock(supportTestTime)
	svc, err := New(Options{
		Config:   cfg,
		RepoRoot: t.TempDir(),
		DB:       db,
		Logger:   slog.New(slog.NewTextHandler(io.Discard, nil)),
		Clock:    clk,
		GitHub:   gh,
	})
	if err != nil {
		t.Fatalf("creating check lifecycle test service: %v", err)
	}
	arb := newArbiter(cfg.SelfHostedLabels, cfg.MaxConcurrentJobs)
	arb.UpdateSnapshot(capacitySnapshot{
		SelfHosted:        map[string]runnerCapacity{},
		MaxConcurrentJobs: cloneInt(cfg.MaxConcurrentJobs),
		PoolConflicts:     map[string]bool{},
		ObservedAt:        supportTestTime,
	})
	act := newActionExecutor(svc)
	act.Register(actionKindCreateCheckRequest, createCheckRequestHandler(svc, arb))
	svc.arb = arb
	svc.act = act
	actor, err := svc.ensureActor(cfg.DefaultTarget)
	if err != nil {
		t.Fatalf("creating default actor: %v", err)
	}
	env := &checkLifecycleEnv{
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

func (e *checkLifecycleEnv) seedTarget(mutate func(*targetRow)) targetRow {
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

func (e *checkLifecycleEnv) seedSegment(branch, head, kind, state string, checkPR *int, mutate func(*segmentRow)) segmentRow {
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
		CheckPR:     checkPR,
		AcceptedAt:  e.now,
	}
	if mutate != nil {
		mutate(&row)
	}
	if err := e.st.insertSegment(e.db, &row); err != nil {
		e.t.Fatalf("seeding segment %s: %v", branch, err)
	}
	return row
}

func (e *checkLifecycleEnv) tickState() *tickState {
	e.t.Helper()
	st, err := e.actor.committedTickState(e.now)
	if err != nil {
		e.t.Fatalf("building tick state: %v", err)
	}
	return st
}

func (e *checkLifecycleEnv) pollChecks() error {
	e.t.Helper()
	return stagePollChecks(context.Background(), e.svc, e.arb, e.act, e.actor, e.tickState(), e.now)
}

func (e *checkLifecycleEnv) schedule() error {
	e.t.Helper()
	return stageSchedule(context.Background(), e.svc, e.arb, e.act, e.actor, e.tickState(), e.now)
}

func (e *checkLifecycleEnv) waitIdle() {
	e.t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), testHangTimeout)
	defer cancel()
	if err := e.act.WaitIdle(ctx); err != nil {
		e.t.Fatalf("waiting for action executor idle: %v", err)
	}
}

func (e *checkLifecycleEnv) requireChecks(checks ...github.RequiredCheck) {
	e.t.Helper()
	e.gh.setRequiredChecks(e.target, github.RequiredChecks{All: false, Checks: append([]github.RequiredCheck(nil), checks...)})
}

func (e *checkLifecycleEnv) segment(id int64) segmentRow {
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

func (e *checkLifecycleEnv) events() []Event {
	e.t.Helper()
	events, err := e.st.eventsAfter(e.db, e.repo, e.target, 0, 0, 0)
	if err != nil {
		e.t.Fatalf("reading events: %v", err)
	}
	return events
}

func (e *checkLifecycleEnv) allRuns() []runRow {
	e.t.Helper()
	var rows []runRow
	if err := e.db.Table("runs").Order("id ASC").Find(&rows).Error; err != nil {
		e.t.Fatalf("reading runs: %v", err)
	}
	for i := range rows {
		rows[i] = canonicalRun(rows[i])
	}
	return rows
}

func (e *checkLifecycleEnv) allCheckRuns() []checkRunRow {
	e.t.Helper()
	var rows []checkRunRow
	if err := e.db.Table("check_runs").Order("id ASC").Find(&rows).Error; err != nil {
		e.t.Fatalf("reading check_runs: %v", err)
	}
	return rows
}

func (e *checkLifecycleEnv) failures(segmentID int64) []failureRecord {
	e.t.Helper()
	rows, err := e.st.failuresForSegment(e.db, segmentID)
	if err != nil {
		e.t.Fatalf("reading failures for segment %d: %v", segmentID, err)
	}
	return rows
}

func (e *checkLifecycleEnv) actions() []actionRow {
	e.t.Helper()
	var rows []actionRow
	if err := e.db.Table("actions").Order("id ASC").Find(&rows).Error; err != nil {
		e.t.Fatalf("reading actions: %v", err)
	}
	return rows
}

func (e *checkLifecycleEnv) arbiterReservationCount() int {
	e.t.Helper()
	e.arb.mu.Lock()
	defer e.arb.mu.Unlock()
	return len(e.arb.reservations)
}

func (e *checkLifecycleEnv) arbiterReservations() map[string]arbiterReservation {
	e.t.Helper()
	e.arb.mu.Lock()
	defer e.arb.mu.Unlock()
	out := make(map[string]arbiterReservation, len(e.arb.reservations))
	for key, reservation := range e.arb.reservations {
		out[key.Pool] = *reservation
	}
	return out
}

func (e *checkLifecycleEnv) arbiterDemandHistory() map[string]int {
	e.t.Helper()
	e.arb.mu.Lock()
	defer e.arb.mu.Unlock()
	history := e.arb.demandHistory[e.target]
	out := make(map[string]int, len(history))
	for pool, count := range history {
		out[pool] = count
	}
	return out
}

func (e *checkLifecycleEnv) rebuildHostedReservation(segmentID int64, demand int) {
	e.t.Helper()
	e.arb.Rebuild([]reservationSeed{{
		Target:    e.target,
		SegmentID: int(segmentID),
		Pool:      arbiterHostedPool,
		Demand:    demand,
		State:     arbiterPendingState,
		CreatedAt: e.now,
	}}, capacitySnapshot{
		SelfHosted:        map[string]runnerCapacity{},
		MaxConcurrentJobs: cloneInt(e.cfg.MaxConcurrentJobs),
		PoolConflicts:     map[string]bool{},
		ObservedAt:        e.now,
	})
}

func checkLifecycleEventTypes(events []Event) []string {
	types := make([]string, 0, len(events))
	for _, ev := range events {
		types = append(types, ev.Type)
	}
	return types
}

func checkLifecycleEqualStrings(left, right []string) bool {
	if len(left) != len(right) {
		return false
	}
	for i := range left {
		if left[i] != right[i] {
			return false
		}
	}
	return true
}

func decodeCheckLifecycleResult(t *testing.T, raw string) actionResult {
	t.Helper()
	var res actionResult
	if raw == "" {
		return res
	}
	if err := json.Unmarshal([]byte(raw), &res); err != nil {
		t.Fatalf("decoding action result %q: %v", raw, err)
	}
	return res
}

func decodeCheckLifecycleJSON(t *testing.T, raw string, out any) {
	t.Helper()
	if err := json.Unmarshal([]byte(raw), out); err != nil {
		t.Fatalf("decoding %q: %v", raw, err)
	}
}

func checkLifecycleSuccessfulRun(seg segmentRow, pr int) github.WorkflowRun {
	return github.WorkflowRun{
		ID:           900,
		Name:         "ci",
		Event:        "pull_request",
		Status:       "completed",
		Conclusion:   "success",
		HeadSHA:      seg.Head,
		CheckSuiteID: 700,
		RunAttempt:   1,
		StartedAt:    supportTestTime.Add(-2 * time.Minute),
		UpdatedAt:    supportTestTime.Add(-time.Minute),
		URL:          "https://example.test/runs/900",
		PullRequests: []int{pr},
	}
}

// TestStoreChecksRunAndCheckRunUpsert checks run and check-run storage deduplication fields.
func TestStoreChecksRunAndCheckRunUpsert(t *testing.T) {
	db := newStoreTestDB(t)
	st := newStore(db)
	repo := "acme/app"
	if err := st.createTarget(db, targetRow{Repo: repo, Target: "main", Updated: supportTestTime}); err != nil {
		t.Fatalf("creating target: %v", err)
	}
	seg := segmentRow{
		Repo: repo, Target: "main", Branch: "train/main/a", Kind: "segment",
		Base: "base", Head: "head", RequestedBy: "tester", State: "checking", AcceptedAt: supportTestTime,
	}
	if err := st.insertSegment(db, &seg); err != nil {
		t.Fatalf("inserting segment: %v", err)
	}
	started := supportTestTime.Add(-2 * time.Minute)
	ended := supportTestTime.Add(-time.Minute)
	run := runRow{
		SegmentID: seg.ID, GitHubRunID: 901, RunAttempt: 1, URL: "https://example.test/runs/901",
		Started: &started, Ended: &ended, Verdict: "failed", DemandJSON: `{"hosted":1}`,
		Conclusion: "failure", FailedJobs: `["unit"]`, FailedTests: `["TestOne"]`,
	}
	if err := st.insertRun(db, &run); err != nil {
		t.Fatalf("inserting run: %v", err)
	}
	found, ok, err := st.runByGitHubAttempt(db, 901, 1)
	if err != nil || !ok {
		t.Fatalf("runByGitHubAttempt() found=%v err=%v", ok, err)
	}
	if found.ID != run.ID || found.URL != run.URL || found.Verdict != "failed" || found.FailedTests != `["TestOne"]` {
		t.Fatalf("stored run = %+v", found)
	}
	if _, ok, err := st.runByGitHubAttempt(db, 901, 2); err != nil || ok {
		t.Fatalf("runByGitHubAttempt(attempt 2) found=%v err=%v, want false nil", ok, err)
	}
	run.Verdict = "passed"
	run.Conclusion = "success"
	run.Ended = nil
	if err := st.updateRun(db, run); err != nil {
		t.Fatalf("updating run: %v", err)
	}
	updated, ok, err := st.runByGitHubAttempt(db, 901, 1)
	if err != nil || !ok {
		t.Fatalf("loading updated run: found=%v err=%v", ok, err)
	}
	if updated.Verdict != "passed" || updated.Conclusion != "success" || updated.Ended != nil {
		t.Fatalf("updated run = %+v", updated)
	}
	runs, err := st.runsForSegment(db, seg.ID)
	if err != nil || len(runs) != 1 {
		t.Fatalf("runsForSegment() len=%d err=%v, want 1", len(runs), err)
	}

	checkRun := checkRunRow{
		RunID: int64Ptr(run.ID), SegmentID: seg.ID, CheckRunID: 501, Name: "unit", AppID: 7, Conclusion: "failure",
		State: "completed", Started: &started, Completed: &ended,
	}
	if err := st.insertCheckRun(db, &checkRun); err != nil {
		t.Fatalf("inserting check run: %v", err)
	}
	foundCheck, ok, err := st.checkRunByRunAndID(db, run.ID, 501)
	if err != nil || !ok {
		t.Fatalf("checkRunByRunAndID() found=%v err=%v", ok, err)
	}
	if foundCheck.Name != "unit" || foundCheck.AppID != 7 || foundCheck.Conclusion != "failure" || foundCheck.State != "completed" {
		t.Fatalf("stored check run = %+v", foundCheck)
	}
	checkRun.ID = foundCheck.ID
	checkRun.Conclusion = "success"
	checkRun.State = "completed"
	if err := st.updateCheckRun(db, checkRun); err != nil {
		t.Fatalf("updating check run: %v", err)
	}
	if err := st.insertCheckRun(db, &checkRunRow{RunID: int64Ptr(run.ID), SegmentID: seg.ID, CheckRunID: 502, Name: "lint", AppID: 7, State: "in_progress"}); err != nil {
		t.Fatalf("inserting second check run: %v", err)
	}
	checks, err := st.checkRunsForRun(db, run.ID)
	if err != nil || len(checks) != 2 {
		t.Fatalf("checkRunsForRun() len=%d err=%v, want 2", len(checks), err)
	}
	if checks[0].CheckRunID != 501 || checks[0].Conclusion != "success" || checks[1].CheckRunID != 502 {
		t.Fatalf("check runs = %+v", checks)
	}
}

// TestStoreChecksFailuresAndCheckPR checks failure row persistence and check_pr updates.
func TestStoreChecksFailuresAndCheckPR(t *testing.T) {
	db := newStoreTestDB(t)
	st := newStore(db)
	repo := "acme/app"
	if err := st.createTarget(db, targetRow{Repo: repo, Target: "main", Updated: supportTestTime}); err != nil {
		t.Fatalf("creating target: %v", err)
	}
	seg := segmentRow{
		Repo: repo, Target: "main", Branch: "train/main/a", Kind: "segment",
		Base: "base", Head: "head", RequestedBy: "tester", State: "checking", AcceptedAt: supportTestTime,
	}
	if err := st.insertSegment(db, &seg); err != nil {
		t.Fatalf("inserting segment: %v", err)
	}
	if err := st.updateSegmentCheckPR(db, seg.ID, 101); err != nil {
		t.Fatalf("updating check_pr: %v", err)
	}
	updated, _, err := st.segmentByID(db, seg.ID)
	if err != nil || updated.CheckPR == nil || *updated.CheckPR != 101 {
		t.Fatalf("segment check_pr = %v err=%v, want 101", updated.CheckPR, err)
	}
	run := runRow{SegmentID: seg.ID, GitHubRunID: 902, RunAttempt: 1, Started: &supportTestTime}
	if err := st.insertRun(db, &run); err != nil {
		t.Fatalf("inserting run: %v", err)
	}
	rows := []failureRow{
		{
			RunID: &run.ID, Source: "check_run", CheckName: "unit", AppID: 7, Test: "TestA",
			Job: "unit", Conclusion: "failure", LogURL: "https://example.test/log", Evidence: `{"check":"unit"}`,
		},
		{
			RunID: &run.ID, Source: "check_run", CheckName: "unit", AppID: 7, Test: "TestB",
			Job: "unit", Conclusion: "failure", LogURL: "https://example.test/log", Evidence: `{"check":"unit"}`,
		},
	}
	for _, row := range rows {
		if err := st.insertFailure(db, seg.ID, row, `["a.txt","b.txt"]`, 2); err != nil {
			t.Fatalf("inserting failure: %v", err)
		}
	}
	stored, err := st.failuresForSegment(db, seg.ID)
	if err != nil || len(stored) != 2 {
		t.Fatalf("failuresForSegment() len=%d err=%v, want 2", len(stored), err)
	}
	if stored[0].RunID == nil || *stored[0].RunID != run.ID || stored[0].Test != "TestA" || stored[0].DiffFileCount != 2 || stored[0].DiffFilesJSON != `["a.txt","b.txt"]` {
		t.Fatalf("stored failure = %+v", stored[0])
	}
	if err := st.deleteFailuresForSegment(db, seg.ID); err != nil {
		t.Fatalf("deleting failures: %v", err)
	}
	stored, err = st.failuresForSegment(db, seg.ID)
	if err != nil || len(stored) != 0 {
		t.Fatalf("failures after delete len=%d err=%v, want 0", len(stored), err)
	}
}

// TestCheckLifecycleCreateCheckRequestOnAdmission checks check requests are created only after admission.
func TestCheckLifecycleCreateCheckRequestOnAdmission(t *testing.T) {
	env := newCheckLifecycleEnv(t, nil)
	env.seedTarget(nil)
	seg := env.seedSegment("train/main/a", "head-a", "segment", "accepted", nil, nil)
	if len(env.actions()) != 0 || env.gh.ensureCheckRequestCalls() != 0 {
		t.Fatalf("before admission actions=%d ensure=%d, want 0/0", len(env.actions()), env.gh.ensureCheckRequestCalls())
	}
	if err := env.schedule(); err != nil {
		t.Fatalf("stageSchedule() error = %v", err)
	}
	env.waitIdle()
	got := env.segment(seg.ID)
	if got.State != "checking" || got.CheckPR == nil || *got.CheckPR != 101 {
		t.Fatalf("segment after admission = state %q check_pr %v, want checking/101", got.State, got.CheckPR)
	}
	calls, requests := env.gh.ensureSnapshot()
	if calls != 1 || len(requests) != 1 {
		t.Fatalf("EnsureCheckRequest calls=%d requests=%d, want 1/1", calls, len(requests))
	}
	req := requests[0]
	if req.HeadBranch != "train/main/a" || req.BaseBranch != "main" || req.HeadSHA != "head-a" || req.Title == "" || req.Body == "" {
		t.Fatalf("EnsureCheckRequest request = %+v", req)
	}
	actions := env.actions()
	if len(actions) != 1 {
		t.Fatalf("actions len=%d, want 1", len(actions))
	}
	if actions[0].Kind != actionKindCreateCheckRequest || actions[0].Status != string(actionDone) || actions[0].Finished == nil {
		t.Fatalf("create action row = %+v", actions[0])
	}
	res := decodeCheckLifecycleResult(t, actions[0].Result)
	if res.Number != 101 || res.URL == "" || res.HeadSHA != "head-a" {
		t.Fatalf("create action result = %+v", res)
	}
	var intent actionIntent
	decodeCheckLifecycleJSON(t, actions[0].Intent, &intent)
	if intent.Target != "main" || intent.SegmentID != seg.ID || intent.Branch != "train/main/a" || intent.Base != seg.Base || intent.Head != "head-a" || intent.Title == "" || intent.Body == "" {
		t.Fatalf("create action intent = %+v", intent)
	}
	if events := env.events(); len(events) != 0 {
		t.Fatalf("startCheck emitted events %v, want none", checkLifecycleEventTypes(events))
	}
}

// TestCheckLifecycleCreateCheckRequestRecoveryIdempotent checks repeated create_check_request recovery is idempotent.
func TestCheckLifecycleCreateCheckRequestRecoveryIdempotent(t *testing.T) {
	env := newCheckLifecycleEnv(t, nil)
	env.seedTarget(nil)
	seg := env.seedSegment("train/main/recover", "head-recover", "segment", "checking", nil, nil)
	intent := actionIntent{
		Kind:      actionKindCreateCheckRequest,
		Target:    "main",
		SegmentID: seg.ID,
		Branch:    seg.Branch,
		Base:      seg.Base,
		Head:      seg.Head,
		Title:     "Check merge segment train/main/recover",
		Body:      "recover body",
	}
	firstID, err := env.act.Enqueue(context.Background(), env.db, env.repo, intent)
	if err != nil {
		t.Fatalf("enqueueing first create action: %v", err)
	}
	if err := env.act.ReconcilePending(context.Background()); err != nil {
		t.Fatalf("ReconcilePending first: %v", err)
	}
	first := env.segment(seg.ID)
	if first.State != "checking" || first.CheckPR == nil || *first.CheckPR != 101 {
		t.Fatalf("segment after first recovery = state %q check_pr %v", first.State, first.CheckPR)
	}
	firstRow := env.actions()[0]
	if firstRow.ID != firstID || firstRow.Status != string(actionDone) {
		t.Fatalf("first action row = %+v", firstRow)
	}
	firstRes := decodeCheckLifecycleResult(t, firstRow.Result)
	if firstRes.Number != 101 || firstRes.URL == "" || firstRes.HeadSHA != "head-recover" {
		t.Fatalf("first action result = %+v", firstRes)
	}

	secondID, err := env.act.Enqueue(context.Background(), env.db, env.repo, intent)
	if err != nil {
		t.Fatalf("enqueueing second create action: %v", err)
	}
	if err := env.act.ReconcilePending(context.Background()); err != nil {
		t.Fatalf("ReconcilePending second: %v", err)
	}
	second := env.segment(seg.ID)
	if second.CheckPR == nil || *second.CheckPR != *first.CheckPR {
		t.Fatalf("segment after replay check_pr = %v, want %d", second.CheckPR, *first.CheckPR)
	}
	actions := env.actions()
	if len(actions) != 2 {
		t.Fatalf("actions len=%d, want 2", len(actions))
	}
	secondRow := actions[1]
	if secondRow.ID != secondID || secondRow.Status != string(actionDone) {
		t.Fatalf("second action row = %+v", secondRow)
	}
	secondRes := decodeCheckLifecycleResult(t, secondRow.Result)
	if secondRes.Number != firstRes.Number || secondRes.URL != firstRes.URL || secondRes.HeadSHA != firstRes.HeadSHA {
		t.Fatalf("second action result = %+v, want same as %+v", secondRes, firstRes)
	}
	calls, _ := env.gh.ensureSnapshot()
	if calls != 2 {
		t.Fatalf("EnsureCheckRequest calls = %d, want 2", calls)
	}
	env.gh.mu.Lock()
	prCount := len(env.gh.prs)
	env.gh.mu.Unlock()
	if prCount != 1 {
		t.Fatalf("open pull request count = %d, want 1", prCount)
	}
}

// TestCheckLifecycleStartFailureReleasesAndReverts checks permanent start failures release reservations and revert accepted.
func TestCheckLifecycleStartFailureReleasesAndReverts(t *testing.T) {
	env := newCheckLifecycleEnv(t, nil)
	env.seedTarget(nil)
	seg := env.seedSegment("train/main/failstart", "head-failstart", "segment", "accepted", nil, nil)
	env.gh.setEnsureError(&github.Error{Kind: github.Conflict, Status: 422, Message: "pull request head differs", CurrentHead: "other-head"})
	if err := env.schedule(); err != nil {
		t.Fatalf("stageSchedule() error = %v", err)
	}
	env.waitIdle()
	got := env.segment(seg.ID)
	if got.State != "accepted" || got.CheckPR != nil || got.FailedAt != nil {
		t.Fatalf("segment after permanent start failure = %+v", got)
	}
	actions := env.actions()
	if len(actions) != 1 || actions[0].Status != string(actionFailed) || actions[0].Finished == nil {
		t.Fatalf("actions after permanent failure = %+v", actions)
	}
	res := decodeCheckLifecycleResult(t, actions[0].Result)
	if res.ErrorKind != "conflict" || res.ConflictHead != "other-head" || res.Error == "" {
		t.Fatalf("permanent failure result = %+v", res)
	}
	if count := env.arbiterReservationCount(); count != 0 {
		t.Fatalf("arbiter reservations = %d, want 0 after start failure", count)
	}

	env.gh.setEnsureError(nil)
	if err := env.schedule(); err != nil {
		t.Fatalf("stageSchedule() retry error = %v", err)
	}
	env.waitIdle()
	started := env.segment(seg.ID)
	if started.State != "checking" || started.CheckPR == nil || *started.CheckPR != 101 {
		t.Fatalf("segment after retry start = state %q check_pr %v, want checking/101", started.State, started.CheckPR)
	}
	actions = env.actions()
	if len(actions) != 2 || actions[0].Status != string(actionFailed) || actions[1].Status != string(actionDone) {
		t.Fatalf("actions after retry = %+v", actions)
	}
}

// TestCheckLifecycleStartTransientFailureKeepsPending checks transient start failures keep pending actions and retained reservations.
func TestCheckLifecycleStartTransientFailureKeepsPending(t *testing.T) {
	limit := 1
	env := newCheckLifecycleEnv(t, func(cfg *Config, _ *checkLifecycleFakeGitHub) {
		cfg.MaxConcurrentJobs = &limit
	})
	env.seedTarget(nil)
	seg := env.seedSegment("train/main/transient", "head-transient", "segment", "accepted", nil, nil)
	env.gh.setEnsureError(&github.Error{Kind: github.GitHub, Status: 500, Message: "temporary failure"})
	if err := env.schedule(); err != nil {
		t.Fatalf("stageSchedule() error = %v", err)
	}
	env.waitIdle()
	got := env.segment(seg.ID)
	if got.State != "checking" || got.CheckPR != nil {
		t.Fatalf("segment after transient failure = state %q check_pr %v, want checking/nil", got.State, got.CheckPR)
	}
	actions := env.actions()
	if len(actions) != 1 || actions[0].Status != string(actionPending) || actions[0].Finished != nil {
		t.Fatalf("actions after transient failure = %+v, want one pending", actions)
	}
	calls, _ := env.gh.ensureSnapshot()
	if calls != 1 {
		t.Fatalf("EnsureCheckRequest calls = %d, want 1", calls)
	}
	if count := env.arbiterReservationCount(); count != 1 {
		t.Fatalf("arbiter reservations = %d, want 1 retained after transient start failure", count)
	}
	reservation, ok := arbiterTestReservation(env.arb, "main", int(seg.ID), arbiterHostedPool)
	if !ok || reservation.State != arbiterPendingState {
		t.Fatalf("reservation after transient start failure = %+v ok=%v; want pending", reservation, ok)
	}
	view := env.arb.ResourceView()[arbiterHostedPool]
	if view.Pending != 1 || view.Available == nil || *view.Available != 0 {
		t.Fatalf("hosted view after transient start failure = %+v; want pending=1 available=0", view)
	}
}

// TestCheckLifecycleCreateFailureRetainsReservationUntilRelease checks retryable create failures keep checking occupancy while terminal failures release only after reverting.
func TestCheckLifecycleCreateFailureRetainsReservationUntilRelease(t *testing.T) {
	limit := 1
	newEnv := func(t *testing.T) *checkLifecycleEnv {
		t.Helper()
		env := newCheckLifecycleEnv(t, func(cfg *Config, _ *checkLifecycleFakeGitHub) {
			cfg.MaxConcurrentJobs = &limit
			cfg.PollInterval = 2 * time.Second
		})
		env.seedTarget(nil)
		return env
	}
	seedChecking := func(t *testing.T, env *checkLifecycleEnv, branch, head string) segmentRow {
		t.Helper()
		seg := env.seedSegment(branch, head, "segment", "checking", nil, nil)
		env.arb.Submit(segmentCandidate{
			Target:     "main",
			SegmentID:  int(seg.ID),
			Kind:       seg.Kind,
			AcceptedAt: seg.AcceptedAt,
			Pools:      map[string]int{arbiterHostedPool: 1},
		})
		if results := env.arb.Admit(env.now); len(results) != 1 || !results[0].Granted {
			t.Fatalf("Admit() = %+v; want one grant", results)
		}
		return seg
	}
	enqueueCreate := func(t *testing.T, env *checkLifecycleEnv, seg segmentRow, mutate func(*actionIntent)) {
		t.Helper()
		intent := actionIntent{
			Kind:      actionKindCreateCheckRequest,
			Target:    "main",
			SegmentID: seg.ID,
			Branch:    seg.Branch,
			Base:      seg.Base,
			Head:      seg.Head,
			Title:     checkRequestTitle(seg),
			Body:      checkRequestBody(seg),
		}
		if mutate != nil {
			mutate(&intent)
		}
		if _, err := env.act.Enqueue(context.Background(), env.db, env.repo, intent); err != nil {
			t.Fatalf("Enqueue create action: %v", err)
		}
	}
	requirePendingHosted := func(t *testing.T, env *checkLifecycleEnv, seg segmentRow) {
		t.Helper()
		reservation, ok := arbiterTestReservation(env.arb, "main", int(seg.ID), arbiterHostedPool)
		if !ok || reservation.State != arbiterPendingState {
			t.Fatalf("reservation for segment %d = %+v ok=%v; want pending", seg.ID, reservation, ok)
		}
		view := env.arb.ResourceView()[arbiterHostedPool]
		if view.Pending != 1 || view.Available == nil || *view.Available != 0 {
			t.Fatalf("hosted view after retaining segment %d = %+v; want pending=1 available=0", seg.ID, view)
		}
	}

	t.Run("transient error blocks second segment until retry creates check", func(t *testing.T) {
		env := newEnv(t)
		env.gh.setEnsureError(&github.Error{Kind: github.GitHub, Status: 500, Message: "temporary failure"})
		first := env.seedSegment("train/main/transient-block-first", "head-transient-block-first", "segment", "accepted", nil, func(row *segmentRow) {
			row.AcceptedAt = env.now.Add(-2 * time.Minute)
		})
		if err := env.schedule(); err != nil {
			t.Fatalf("initial stageSchedule() error = %v", err)
		}
		env.waitIdle()
		if got := env.segment(first.ID); got.State != "checking" || got.CheckPR != nil {
			t.Fatalf("first segment after transient failure = %+v; want checking without check_pr", got)
		}
		requirePendingHosted(t, env, first)

		second := env.seedSegment("train/main/transient-block-second", "head-transient-block-second", "segment", "accepted", nil, func(row *segmentRow) {
			row.AcceptedAt = env.now.Add(-time.Minute)
		})
		if err := env.schedule(); err != nil {
			t.Fatalf("second stageSchedule() error = %v", err)
		}
		env.waitIdle()
		if got := env.segment(second.ID); got.State != "accepted" || got.CheckPR != nil {
			t.Fatalf("second segment after transient failure = %+v; want accepted", got)
		}
		if actions := env.actions(); len(actions) != 1 || actions[0].Status != string(actionPending) {
			t.Fatalf("actions before retry = %+v; want one pending create", actions)
		}
		if calls, _ := env.gh.ensureSnapshot(); calls != 1 {
			t.Fatalf("EnsureCheckRequest attempts before retry = %d; want 1", calls)
		}
		requirePendingHosted(t, env, first)

		env.gh.setEnsureError(nil)
		env.clk.Advance(time.Minute)
		env.act.Kick()
		env.waitIdle()
		firstAfter := env.segment(first.ID)
		if firstAfter.State != "checking" || firstAfter.CheckPR == nil || *firstAfter.CheckPR != 101 {
			t.Fatalf("first segment after retry = %+v; want checking with check_pr 101", firstAfter)
		}
		if got := env.segment(second.ID); got.State != "accepted" || got.CheckPR != nil {
			t.Fatalf("second segment after retry = %+v; want accepted", got)
		}
		if actions := env.actions(); len(actions) != 1 || actions[0].Status != string(actionDone) {
			t.Fatalf("actions after retry = %+v; want one done create", actions)
		}
		if calls, _ := env.gh.ensureSnapshot(); calls != 2 {
			t.Fatalf("EnsureCheckRequest attempts after retry = %d; want 2", calls)
		}
		if created := env.gh.ensureCheckRequestCalls(); created != 1 {
			t.Fatalf("created check requests after retry = %d; want 1", created)
		}
		requirePendingHosted(t, env, first)
	})

	t.Run("missing github client keeps checking reservation", func(t *testing.T) {
		env := newEnv(t)
		seg := seedChecking(t, env, "train/main/no-gh", "head-no-gh")
		env.svc.githubClient = nil
		enqueueCreate(t, env, seg, nil)
		if err := env.act.ReconcilePending(context.Background()); err != nil {
			t.Fatalf("ReconcilePending() error = %v", err)
		}
		env.waitIdle()
		if got := env.segment(seg.ID); got.State != "checking" || got.CheckPR != nil {
			t.Fatalf("segment without github client = %+v; want checking without check_pr", got)
		}
		if actions := env.actions(); len(actions) != 1 || actions[0].Status != string(actionPending) {
			t.Fatalf("actions without github client = %+v; want one pending", actions)
		}
		requirePendingHosted(t, env, seg)

		env.svc.githubClient = env.gh
		env.clk.Advance(time.Minute)
		env.act.Kick()
		env.waitIdle()
		started := env.segment(seg.ID)
		if started.State != "checking" || started.CheckPR == nil || *started.CheckPR != 101 {
			t.Fatalf("segment after github client restored = %+v; want checking with check_pr 101", started)
		}
		if actions := env.actions(); len(actions) != 1 || actions[0].Status != string(actionDone) {
			t.Fatalf("actions after github client restored = %+v; want one done", actions)
		}
		requirePendingHosted(t, env, seg)
	})

	t.Run("permanent failure with failed revert keeps reservation", func(t *testing.T) {
		env := newEnv(t)
		seg := seedChecking(t, env, "train/main/revert-fail", "head-revert-fail")
		if err := env.db.Exec(`CREATE TRIGGER fail_create_revert BEFORE UPDATE ON segments
WHEN OLD.state = 'checking' AND NEW.state = 'accepted'
BEGIN
  SELECT RAISE(ABORT, 'injected revert failure');
END`).Error; err != nil {
			t.Fatalf("creating revert failure trigger: %v", err)
		}
		env.gh.setEnsureError(&github.Error{Kind: github.Conflict, Status: 422, Message: "pull request head differs", CurrentHead: "other-head"})
		enqueueCreate(t, env, seg, nil)
		if err := env.act.ReconcilePending(context.Background()); err != nil {
			t.Fatalf("ReconcilePending() error = %v", err)
		}
		env.waitIdle()
		if got := env.segment(seg.ID); got.State != "checking" || got.CheckPR != nil {
			t.Fatalf("segment after failed revert = %+v; want checking", got)
		}
		if actions := env.actions(); len(actions) != 1 || actions[0].Status != string(actionPending) {
			t.Fatalf("actions after failed revert = %+v; want one pending", actions)
		}
		requirePendingHosted(t, env, seg)

		if err := env.db.Exec("DROP TRIGGER fail_create_revert").Error; err != nil {
			t.Fatalf("dropping revert failure trigger: %v", err)
		}
		env.clk.Advance(time.Minute)
		env.act.Kick()
		env.waitIdle()
		if got := env.segment(seg.ID); got.State != "accepted" || got.CheckPR != nil {
			t.Fatalf("segment after revert retry = %+v; want accepted", got)
		}
		if actions := env.actions(); len(actions) != 1 || actions[0].Status != string(actionFailed) {
			t.Fatalf("actions after revert retry = %+v; want one failed", actions)
		}
		if count := env.arbiterReservationCount(); count != 0 {
			t.Fatalf("arbiter reservations after revert retry = %d; want 0", count)
		}
	})

	t.Run("invalid intent releases only after revert succeeds", func(t *testing.T) {
		env := newEnv(t)
		seg := seedChecking(t, env, "train/main/invalid-intent", "head-invalid-intent")
		if err := env.db.Exec(`CREATE TRIGGER fail_invalid_intent_revert BEFORE UPDATE ON segments
WHEN OLD.state = 'checking' AND NEW.state = 'accepted'
BEGIN
  SELECT RAISE(ABORT, 'injected invalid intent revert failure');
END`).Error; err != nil {
			t.Fatalf("creating revert failure trigger: %v", err)
		}
		enqueueCreate(t, env, seg, func(intent *actionIntent) {
			intent.Head = ""
		})
		if err := env.act.ReconcilePending(context.Background()); err != nil {
			t.Fatalf("ReconcilePending() error = %v", err)
		}
		env.waitIdle()
		if got := env.segment(seg.ID); got.State != "checking" || got.CheckPR != nil {
			t.Fatalf("segment after invalid intent with failed revert = %+v; want checking", got)
		}
		if actions := env.actions(); len(actions) != 1 || actions[0].Status != string(actionPending) {
			t.Fatalf("actions after invalid intent with failed revert = %+v; want one pending", actions)
		}
		requirePendingHosted(t, env, seg)
		if calls, _ := env.gh.ensureSnapshot(); calls != 0 {
			t.Fatalf("EnsureCheckRequest calls for invalid intent = %d; want 0", calls)
		}

		if err := env.db.Exec("DROP TRIGGER fail_invalid_intent_revert").Error; err != nil {
			t.Fatalf("dropping revert failure trigger: %v", err)
		}
		env.clk.Advance(time.Minute)
		env.act.Kick()
		env.waitIdle()
		if got := env.segment(seg.ID); got.State != "accepted" || got.CheckPR != nil {
			t.Fatalf("segment after invalid intent revert retry = %+v; want accepted", got)
		}
		if actions := env.actions(); len(actions) != 1 || actions[0].Status != string(actionFailed) {
			t.Fatalf("actions after invalid intent revert retry = %+v; want one failed", actions)
		}
		if count := env.arbiterReservationCount(); count != 0 {
			t.Fatalf("arbiter reservations after invalid intent revert retry = %d; want 0", count)
		}
	})
}

// TestScheduleStageStartsAdmittedSegmentsOnly checks capacity admission starts only granted segments.
func TestScheduleStageStartsAdmittedSegmentsOnly(t *testing.T) {
	limit := 1
	env := newCheckLifecycleEnv(t, func(cfg *Config, _ *checkLifecycleFakeGitHub) {
		cfg.MaxConcurrentJobs = &limit
	})
	env.seedTarget(nil)
	first := env.seedSegment("train/main/first", "head-first", "segment", "accepted", nil, func(row *segmentRow) {
		row.AcceptedAt = supportTestTime.Add(-2 * time.Minute)
	})
	second := env.seedSegment("train/main/second", "head-second", "segment", "accepted", nil, func(row *segmentRow) {
		row.AcceptedAt = supportTestTime.Add(-time.Minute)
	})
	if err := env.schedule(); err != nil {
		t.Fatalf("stageSchedule() error = %v", err)
	}
	env.waitIdle()
	firstAfter := env.segment(first.ID)
	if firstAfter.State != "checking" || firstAfter.CheckPR == nil || *firstAfter.CheckPR != 101 {
		t.Fatalf("first segment = state %q check_pr %v, want checking/101", firstAfter.State, firstAfter.CheckPR)
	}
	secondAfter := env.segment(second.ID)
	if secondAfter.State != "accepted" || secondAfter.CheckPR != nil {
		t.Fatalf("second segment = state %q check_pr %v, want accepted/nil", secondAfter.State, secondAfter.CheckPR)
	}
	if calls, _ := env.gh.ensureSnapshot(); calls != 1 {
		t.Fatalf("EnsureCheckRequest calls = %d, want 1", calls)
	}
	actions := env.actions()
	if len(actions) != 1 {
		t.Fatalf("actions len=%d, want 1", len(actions))
	}
	var intent actionIntent
	decodeCheckLifecycleJSON(t, actions[0].Intent, &intent)
	if intent.SegmentID != first.ID {
		t.Fatalf("action intent segment_id = %d, want %d", intent.SegmentID, first.ID)
	}
	view := env.arb.ResourceView()
	hosted := view[arbiterHostedPool]
	if hosted.Pending != 1 || hosted.Available == nil || *hosted.Available != 0 {
		t.Fatalf("hosted resource view = %+v, want pending 1 available 0", hosted)
	}
}

// TestScheduleStageGatesPausedBrokenAndResources checks pause, breakage and resource gating in scheduling.
func TestScheduleStageGatesPausedBrokenAndResources(t *testing.T) {
	t.Run("paused", func(t *testing.T) {
		env := newCheckLifecycleEnv(t, nil)
		env.seedTarget(func(row *targetRow) {
			row.Paused = true
			row.PausedSince = supportTimePtr(env.now)
			row.PausedReason = "maintenance"
		})
		normal := env.seedSegment("train/main/paused", "head-paused", "segment", "accepted", nil, nil)
		urgent := env.seedSegment("train/main/urgent-paused", "head-urgent-paused", "urgent", "accepted", nil, nil)
		if err := env.schedule(); err != nil {
			t.Fatalf("stageSchedule() error = %v", err)
		}
		for _, id := range []int64{normal.ID, urgent.ID} {
			if got := env.segment(id); got.State != "accepted" || got.CheckPR != nil {
				t.Fatalf("paused segment %d = %+v, want accepted", id, got)
			}
		}
		if len(env.actions()) != 0 || env.gh.ensureCheckRequestCalls() != 0 {
			t.Fatalf("paused target created actions=%d ensure=%d, want 0", len(env.actions()), env.gh.ensureCheckRequestCalls())
		}
	})

	t.Run("broken", func(t *testing.T) {
		env := newCheckLifecycleEnv(t, nil)
		brokenAt := env.now.Add(-time.Minute)
		env.seedTarget(func(row *targetRow) {
			row.BrokenAt = &brokenAt
			row.BrokenHead = row.TargetHead
			row.BrokenLastPassed = row.TargetHead
		})
		normal := env.seedSegment("train/main/normal-broken", "head-normal-broken", "segment", "accepted", nil, nil)
		urgent := env.seedSegment("train/main/urgent-broken", "head-urgent-broken", "urgent", "accepted", nil, nil)
		if err := env.schedule(); err != nil {
			t.Fatalf("stageSchedule() error = %v", err)
		}
		env.waitIdle()
		if got := env.segment(normal.ID); got.State != "accepted" || got.CheckPR != nil {
			t.Fatalf("normal segment under breakage = %+v, want accepted", got)
		}
		if got := env.segment(urgent.ID); got.State != "checking" || got.CheckPR == nil || *got.CheckPR != 101 {
			t.Fatalf("urgent segment under breakage = state %q check_pr %v, want checking/101", got.State, got.CheckPR)
		}
		if len(env.actions()) != 1 || env.gh.ensureCheckRequestCalls() != 1 {
			t.Fatalf("broken target actions=%d ensure=%d, want 1/1", len(env.actions()), env.gh.ensureCheckRequestCalls())
		}
	})

	t.Run("resources", func(t *testing.T) {
		env := newCheckLifecycleEnv(t, func(cfg *Config, _ *checkLifecycleFakeGitHub) {
			cfg.SelfHostedLabels = []string{"linux"}
		})
		env.arb.UpdateSnapshot(capacitySnapshot{
			SelfHosted:    map[string]runnerCapacity{"linux": {Online: 0, Busy: 0}},
			PoolConflicts: map[string]bool{},
			ObservedAt:    env.now,
		})
		env.seedTarget(nil)
		seg := env.seedSegment("train/main/blocked", "head-blocked", "segment", "accepted", nil, nil)
		if err := env.schedule(); err != nil {
			t.Fatalf("stageSchedule() error = %v", err)
		}
		if got := env.segment(seg.ID); got.State != "accepted" || got.CheckPR != nil {
			t.Fatalf("resource-blocked segment = %+v, want accepted", got)
		}
		if len(env.actions()) != 0 || env.gh.ensureCheckRequestCalls() != 0 {
			t.Fatalf("resource-blocked target actions=%d ensure=%d, want 0", len(env.actions()), env.gh.ensureCheckRequestCalls())
		}
	})
}

// TestPollChecksPassEventsAndRows checks a passing check run records rows and events in order.
func TestPollChecksPassEventsAndRows(t *testing.T) {
	env := newCheckLifecycleEnv(t, nil)
	env.seedTarget(nil)
	pr := 101
	seg := env.seedSegment("train/main/pass", "head-pass", "segment", "checking", &pr, nil)
	env.rebuildHostedReservation(seg.ID, 1)
	env.requireChecks(github.RequiredCheck{Context: "unit", AppID: 1})
	started := supportTestTime.Add(-2 * time.Minute)
	ended := supportTestTime.Add(-time.Minute)
	env.gh.setCheckRuns(seg.Head, github.CheckRun{
		ID: 501, Name: "unit", AppID: 1, Status: "completed", Conclusion: "success",
		CheckSuiteID: 700, HeadSHA: seg.Head, StartedAt: started, CompletedAt: ended,
		DetailsURL: "https://example.test/check/501",
	})
	run := checkLifecycleSuccessfulRun(seg, pr)
	env.gh.setWorkflowRuns(run)
	env.gh.setJobs(run.ID, github.Job{
		ID: 11, RunID: run.ID, Name: "unit", Status: "completed", Conclusion: "success",
		Labels: []string{"ubuntu-latest"},
	})
	if err := env.pollChecks(); err != nil {
		t.Fatalf("stagePollChecks() error = %v", err)
	}
	got := env.segment(seg.ID)
	if got.State != "passed" || got.FailedAt != nil {
		t.Fatalf("segment after pass = %+v", got)
	}
	events := env.events()
	if types := checkLifecycleEventTypes(events); !checkLifecycleEqualStrings(types, []string{"run_started", "run_finished", "segment_passed"}) {
		t.Fatalf("event types = %v, want run_started, run_finished, segment_passed", types)
	}
	if events[0].SegmentID != seg.ID || events[0].RunID != run.ID || events[0].RunURL != run.URL || events[0].Trigger != "initial" || !events[0].StartedAt.Equal(started) || events[0].SchemaVersion != 1 {
		t.Fatalf("run_started event = %+v", events[0])
	}
	if events[1].SegmentID != seg.ID || events[1].RunID != run.ID || events[1].Verdict != "passed" || events[1].Conclusion != "success" || !events[1].StartedAt.Equal(started) || !events[1].EndedAt.Equal(ended) || len(events[1].FailedJobs) != 0 || len(events[1].FailedTests) != 0 {
		t.Fatalf("run_finished event = %+v", events[1])
	}
	if events[2].SegmentID != seg.ID || len(events[2].RunIDs) != 1 || events[2].RunIDs[0] != run.ID || events[2].AcceptedFailure || events[2].Reason != "" {
		t.Fatalf("segment_passed event = %+v", events[2])
	}
	runs := env.allRuns()
	if len(runs) != 1 {
		t.Fatalf("runs len=%d, want 1", len(runs))
	}
	stored := runs[0]
	if stored.SegmentID != seg.ID || stored.GitHubRunID != run.ID || stored.RunAttempt != 1 || stored.URL != run.URL ||
		stored.Started == nil || !stored.Started.Equal(started) || stored.Ended == nil || !stored.Ended.Equal(ended) ||
		stored.Conclusion != "success" || stored.Verdict != "passed" || stored.FailedJobs != "[]" || stored.FailedTests != "[]" || stored.DemandJSON != `{"hosted":1}` {
		t.Fatalf("stored run = %+v", stored)
	}
	checks, err := env.st.checkRunsForRun(env.db, stored.ID)
	if err != nil || len(checks) != 1 {
		t.Fatalf("check_runs len=%d err=%v, want 1", len(checks), err)
	}
	if checks[0].CheckRunID != 501 || checks[0].Name != "unit" || checks[0].AppID != 1 || checks[0].Conclusion != "success" || checks[0].State != "completed" ||
		checks[0].Started == nil || !checks[0].Started.Equal(started) || checks[0].Completed == nil || !checks[0].Completed.Equal(ended) {
		t.Fatalf("stored check run = %+v", checks[0])
	}
	if count := env.arbiterReservationCount(); count != 0 {
		t.Fatalf("arbiter reservations = %d, want 0 after pass", count)
	}
	history := env.arbiterDemandHistory()
	if history[arbiterHostedPool] != 1 {
		t.Fatalf("demand history = %v, want hosted=1", history)
	}
	if failures := env.failures(seg.ID); len(failures) != 0 {
		t.Fatalf("failures len=%d, want 0", len(failures))
	}
	if err := env.pollChecks(); err != nil {
		t.Fatalf("second stagePollChecks() error = %v", err)
	}
	if eventsAfter := env.events(); len(eventsAfter) != len(events) {
		t.Fatalf("events after repeated poll len=%d, want %d", len(eventsAfter), len(events))
	}
	if runsAfter := env.allRuns(); len(runsAfter) != 1 {
		t.Fatalf("runs after repeated poll len=%d, want 1", len(runsAfter))
	}
}

// TestPollChecksIncompleteKeepsChecking checks pending required checks keep the segment checking.
func TestPollChecksIncompleteKeepsChecking(t *testing.T) {
	env := newCheckLifecycleEnv(t, nil)
	env.seedTarget(nil)
	pr := 102
	seg := env.seedSegment("train/main/pending", "head-pending", "segment", "checking", &pr, nil)
	env.rebuildHostedReservation(seg.ID, 1)
	env.requireChecks(
		github.RequiredCheck{Context: "unit", AppID: 1},
		github.RequiredCheck{Context: "lint", AppID: 1},
	)
	started := supportTestTime.Add(-2 * time.Minute)
	env.gh.setCheckRuns(seg.Head,
		github.CheckRun{ID: 511, Name: "unit", AppID: 1, Status: "completed", Conclusion: "success", CheckSuiteID: 710, HeadSHA: seg.Head, StartedAt: started, CompletedAt: supportTestTime.Add(-time.Minute)},
		github.CheckRun{ID: 512, Name: "lint", AppID: 1, Status: "in_progress", CheckSuiteID: 710, HeadSHA: seg.Head, StartedAt: started},
	)
	run := github.WorkflowRun{
		ID: 910, Name: "ci", Event: "pull_request", Status: "in_progress", HeadSHA: seg.Head,
		CheckSuiteID: 710, RunAttempt: 1, StartedAt: started, URL: "https://example.test/runs/910", PullRequests: []int{pr},
	}
	env.gh.setWorkflowRuns(run)
	env.gh.setJobs(run.ID,
		github.Job{ID: 31, RunID: run.ID, Name: "unit", Status: "completed", Conclusion: "success"},
		github.Job{ID: 32, RunID: run.ID, Name: "lint", Status: "in_progress"},
	)
	if err := env.pollChecks(); err != nil {
		t.Fatalf("stagePollChecks() error = %v", err)
	}
	got := env.segment(seg.ID)
	if got.State != "checking" || got.FailedAt != nil {
		t.Fatalf("segment while checks pending = %+v, want checking", got)
	}
	events := env.events()
	if types := checkLifecycleEventTypes(events); !checkLifecycleEqualStrings(types, []string{"run_started"}) {
		t.Fatalf("event types = %v, want run_started only", types)
	}
	runs := env.allRuns()
	if len(runs) != 1 || runs[0].Ended != nil || runs[0].Verdict != "other" || runs[0].Conclusion != "" || runs[0].DemandJSON != `{"hosted":2}` {
		t.Fatalf("pending run = %+v", runs[0])
	}
	checks, err := env.st.checkRunsForRun(env.db, runs[0].ID)
	if err != nil || len(checks) != 2 {
		t.Fatalf("check_runs len=%d err=%v, want 2", len(checks), err)
	}
	if checks[0].Conclusion != "success" || checks[1].State != "in_progress" || checks[1].Completed != nil {
		t.Fatalf("check runs = %+v", checks)
	}
	reservations := env.arbiterReservations()
	if len(reservations) != 1 || reservations[arbiterHostedPool].Demand != 2 || reservations[arbiterHostedPool].State != arbiterPendingState {
		t.Fatalf("arbiter reservations = %v, want one pending hosted reservation with demand 2", reservations)
	}
	if failures := env.failures(seg.ID); len(failures) != 0 {
		t.Fatalf("failures len=%d, want 0", len(failures))
	}
}

// TestPollChecksIgnoresOtherBranchCheckRuns checks a segment stays checking when only another branch's check succeeded on its head.
func TestPollChecksIgnoresOtherBranchCheckRuns(t *testing.T) {
	env := newCheckLifecycleEnv(t, nil)
	env.seedTarget(nil)
	pr := 140
	seg := env.seedSegment("train/main/branch-filter", "head-branch-filter", "segment", "checking", &pr, nil)
	env.rebuildHostedReservation(seg.ID, 1)
	env.requireChecks(github.RequiredCheck{Context: "check", AppID: 7})
	started := supportTestTime.Add(-2 * time.Minute)
	ended := supportTestTime.Add(-time.Minute)
	env.gh.setCheckRuns(seg.Head, github.CheckRun{
		ID: 601, Name: "check", AppID: 7, Status: "completed", Conclusion: "success",
		CheckSuiteID: 800, HeadSHA: seg.Head, StartedAt: started, CompletedAt: ended,
	})
	run := github.WorkflowRun{
		ID: 980, Name: "ci", Event: "pull_request", Status: "completed", Conclusion: "success",
		HeadSHA: seg.Head, HeadBranch: "feature/other", CheckSuiteID: 800, RunAttempt: 1,
		StartedAt: started, UpdatedAt: ended, URL: "https://example.test/runs/980", PullRequests: []int{pr},
	}
	env.gh.setWorkflowRuns(run)
	env.gh.setJobs(run.ID, github.Job{ID: 601, RunID: run.ID, Name: "check", Status: "completed", Conclusion: "success"})
	if err := env.pollChecks(); err != nil {
		t.Fatalf("stagePollChecks() error = %v", err)
	}
	got := env.segment(seg.ID)
	if got.State != "checking" {
		t.Fatalf("segment state = %q, want checking", got.State)
	}
	if got.CheckWaitCount != 1 || got.CheckWaitNames != `["check"]` {
		t.Fatalf("check wait = %d %s, want 1 [\"check\"]", got.CheckWaitCount, got.CheckWaitNames)
	}
	if failures := env.failures(seg.ID); len(failures) != 0 {
		t.Fatalf("failures len=%d, want 0", len(failures))
	}
	if runs := env.allRuns(); len(runs) != 0 {
		t.Fatalf("runs len=%d, want 0", len(runs))
	}
	if calls := env.gh.workflowRunCallCount(); calls != 1 {
		t.Fatalf("WorkflowRuns calls = %d, want 1", calls)
	}
}

// TestPollChecksCheckRequestBranchEvidence checks failed checks and recorded runs come only from the check request branch.
func TestPollChecksCheckRequestBranchEvidence(t *testing.T) {
	repo := newTestGitRepo(t)
	base := repo.Commit("base", map[string]string{"base.txt": "base\n"})
	head := repo.Commit("head", map[string]string{"change.txt": "change\n"})
	env := newCheckLifecycleEnv(t, nil)
	env.svc.repoRoot = repo.Dir()
	env.seedTarget(nil)
	pr := 141
	seg := env.seedSegment("train/main/own-branch", head, "segment", "checking", &pr, func(row *segmentRow) {
		row.Base = base
		row.Head = head
	})
	env.requireChecks(github.RequiredCheck{Context: "unit", AppID: 9})
	startedOwn := supportTestTime.Add(-2 * time.Minute)
	endedOwn := supportTestTime.Add(-time.Minute)
	startedOther := supportTestTime.Add(-time.Minute)
	endedOther := supportTestTime
	env.gh.setCheckRuns(seg.Head,
		github.CheckRun{ID: 611, Name: "unit", AppID: 9, Status: "completed", Conclusion: "failure", CheckSuiteID: 811, HeadSHA: seg.Head, StartedAt: startedOwn, CompletedAt: endedOwn, DetailsURL: "https://example.test/check/611"},
		github.CheckRun{ID: 612, Name: "unit", AppID: 9, Status: "completed", Conclusion: "failure", CheckSuiteID: 810, HeadSHA: seg.Head, StartedAt: startedOther, CompletedAt: endedOther, DetailsURL: "https://example.test/check/612"},
	)
	otherRun := github.WorkflowRun{
		ID: 981, Name: "ci", Event: "pull_request", Status: "completed", Conclusion: "failure", HeadSHA: seg.Head, HeadBranch: "feature/other",
		CheckSuiteID: 810, RunAttempt: 1, StartedAt: startedOther, UpdatedAt: endedOther, URL: "https://example.test/runs/981", PullRequests: []int{999},
	}
	ownRun := github.WorkflowRun{
		ID: 982, Name: "ci", Event: "pull_request", Status: "completed", Conclusion: "failure", HeadSHA: seg.Head, HeadBranch: seg.Branch,
		CheckSuiteID: 811, RunAttempt: 1, StartedAt: startedOwn, UpdatedAt: endedOwn, URL: "https://example.test/runs/982", PullRequests: []int{pr},
	}
	env.gh.setWorkflowRuns(otherRun, ownRun)
	env.gh.setJobs(otherRun.ID, github.Job{ID: 6111, RunID: otherRun.ID, Name: "unit-other", Status: "completed", Conclusion: "failure", URL: "https://example.test/jobs/6111", Labels: []string{"ubuntu-latest"}})
	env.gh.setJobs(ownRun.ID, github.Job{ID: 6121, RunID: ownRun.ID, Name: "unit", Status: "completed", Conclusion: "failure", URL: "https://example.test/jobs/6121", Labels: []string{"ubuntu-latest"}})
	env.gh.setJobLog(6111, "--- FAIL: TestOtherBranch\n")
	env.gh.setJobLog(6121, "--- FAIL: TestOwnBranch\n")
	if err := env.pollChecks(); err != nil {
		t.Fatalf("stagePollChecks() error = %v", err)
	}
	got := env.segment(seg.ID)
	if got.State != "failed" {
		t.Fatalf("segment state = %q, want failed", got.State)
	}
	runs := env.allRuns()
	if len(runs) != 1 || runs[0].GitHubRunID != ownRun.ID || runs[0].FailedTests != `["TestOwnBranch"]` {
		t.Fatalf("recorded runs = %+v, want only own branch run with own test", runs)
	}
	rows := env.failures(seg.ID)
	if len(rows) != 1 || rows[0].CheckName != "unit" || rows[0].LogURL != "https://example.test/jobs/6121" || rows[0].Job != "unit" {
		t.Fatalf("failures = %+v, want own branch check failure only", rows)
	}
	var evidence FailureCheck
	decodeCheckLifecycleJSON(t, rows[0].Evidence, &evidence)
	if len(evidence.Tests) != 1 || evidence.Tests[0] != "TestOwnBranch" {
		t.Fatalf("failure evidence = %+v, want TestOwnBranch only", evidence)
	}
	checkRuns := env.allCheckRuns()
	if len(checkRuns) != 1 || checkRuns[0].CheckRunID != 611 || checkRuns[0].Name != "unit" || checkRuns[0].AppID != 9 || checkRuns[0].Conclusion != "failure" {
		t.Fatalf("check_runs = %+v, want own branch check-run 611 only", checkRuns)
	}
	events := env.events()
	if types := checkLifecycleEventTypes(events); !checkLifecycleEqualStrings(types, []string{"run_started", "run_finished", "segment_failed"}) {
		t.Fatalf("event types = %v, want run_started, run_finished, segment_failed", types)
	}
	if len(events[2].RunIDs) != 1 || events[2].RunIDs[0] != ownRun.ID {
		t.Fatalf("segment_failed run_ids = %v, want [%d]", events[2].RunIDs, ownRun.ID)
	}
	if calls := env.gh.workflowRunCallCount(); calls != 1 {
		t.Fatalf("WorkflowRuns calls = %d, want 1", calls)
	}
	if calls := env.gh.checkRunCallCount(); calls != 1 {
		t.Fatalf("CheckRuns calls = %d, want 1", calls)
	}
	if calls := env.gh.runJobCallCount(); calls != 1 {
		t.Fatalf("RunJobs calls = %d, want 1", calls)
	}
}

// TestPollChecksAllChecksCheckRequestBranch checks All=true waits for the check request branch's unfinished run and check-run.
func TestPollChecksAllChecksCheckRequestBranch(t *testing.T) {
	env := newCheckLifecycleEnv(t, nil)
	env.seedTarget(nil)
	pr := 142
	seg := env.seedSegment("train/main/all-branch", "head-all-branch", "segment", "checking", &pr, nil)
	env.rebuildHostedReservation(seg.ID, 1)
	started := supportTestTime.Add(-2 * time.Minute)
	ended := supportTestTime.Add(-time.Minute)
	env.gh.setCheckRuns(seg.Head,
		github.CheckRun{ID: 621, Name: "other", AppID: 1, Status: "completed", Conclusion: "success", CheckSuiteID: 820, HeadSHA: seg.Head, StartedAt: started, CompletedAt: ended},
		github.CheckRun{ID: 622, Name: "check", AppID: 1, Status: "in_progress", CheckSuiteID: 821, HeadSHA: seg.Head, StartedAt: started},
	)
	otherRun := github.WorkflowRun{
		ID: 991, Name: "other", Event: "pull_request", Status: "completed", Conclusion: "success", HeadSHA: seg.Head, HeadBranch: "feature/other",
		CheckSuiteID: 820, RunAttempt: 1, StartedAt: started, UpdatedAt: ended, URL: "https://example.test/runs/991", PullRequests: []int{999},
	}
	ownRun := github.WorkflowRun{
		ID: 992, Name: "ci", Event: "pull_request", Status: "in_progress", HeadSHA: seg.Head, HeadBranch: seg.Branch,
		CheckSuiteID: 821, RunAttempt: 1, StartedAt: started, URL: "https://example.test/runs/992", PullRequests: []int{pr},
	}
	env.gh.setWorkflowRuns(otherRun, ownRun)
	env.gh.setJobs(otherRun.ID, github.Job{ID: 6211, RunID: otherRun.ID, Name: "other", Status: "completed", Conclusion: "success", Labels: []string{"ubuntu-latest"}})
	env.gh.setJobs(ownRun.ID, github.Job{ID: 6221, RunID: ownRun.ID, Name: "check", Status: "in_progress", Labels: []string{"ubuntu-latest"}})
	if err := env.pollChecks(); err != nil {
		t.Fatalf("stagePollChecks() error = %v", err)
	}
	got := env.segment(seg.ID)
	if got.State != "checking" || got.CheckWaitCount != 2 || got.CheckWaitNames != `["check","ci"]` {
		t.Fatalf("segment while own run in progress = %+v, wait %d %s; want checking [check ci]", got, got.CheckWaitCount, got.CheckWaitNames)
	}
	runs := env.allRuns()
	if len(runs) != 1 || runs[0].GitHubRunID != ownRun.ID || runs[0].Ended != nil {
		t.Fatalf("recorded runs = %+v, want only unfinished own branch run", runs)
	}

	ownRun.Status = "completed"
	ownRun.Conclusion = "success"
	ownRun.UpdatedAt = ended
	env.gh.setCheckRuns(seg.Head,
		github.CheckRun{ID: 621, Name: "other", AppID: 1, Status: "completed", Conclusion: "success", CheckSuiteID: 820, HeadSHA: seg.Head, StartedAt: started, CompletedAt: ended},
		github.CheckRun{ID: 622, Name: "check", AppID: 1, Status: "completed", Conclusion: "success", CheckSuiteID: 821, HeadSHA: seg.Head, StartedAt: started, CompletedAt: ended},
	)
	env.gh.setWorkflowRuns(otherRun, ownRun)
	env.gh.setJobs(ownRun.ID, github.Job{ID: 6221, RunID: ownRun.ID, Name: "check", Status: "completed", Conclusion: "success", Labels: []string{"ubuntu-latest"}})
	if err := env.pollChecks(); err != nil {
		t.Fatalf("second stagePollChecks() error = %v", err)
	}
	if got := env.segment(seg.ID); got.State != "passed" {
		t.Fatalf("segment after own branch completed = %+v, want passed", got)
	}
	if calls := env.gh.workflowRunCallCount(); calls != 2 {
		t.Fatalf("WorkflowRuns calls = %d, want 2 for two polls", calls)
	}
}

// TestPollChecksAllChecksIgnoresOtherBranchCompletedCheck checks All=true stays checking until the check request branch's check completes.
func TestPollChecksAllChecksIgnoresOtherBranchCompletedCheck(t *testing.T) {
	env := newCheckLifecycleEnv(t, nil)
	env.seedTarget(nil)
	pr := 143
	seg := env.seedSegment("train/main/all-other-branch", "head-all-other-branch", "segment", "checking", &pr, nil)
	env.rebuildHostedReservation(seg.ID, 1)
	env.requireChecks()
	started := supportTestTime.Add(-2 * time.Minute)
	ended := supportTestTime.Add(-time.Minute)
	otherRun := github.WorkflowRun{
		ID: 995, Name: "other", Event: "pull_request", Status: "completed", Conclusion: "success", HeadSHA: seg.Head, HeadBranch: "feature/other",
		CheckSuiteID: 830, RunAttempt: 1, StartedAt: started, UpdatedAt: ended, URL: "https://example.test/runs/995", PullRequests: []int{999},
	}
	env.gh.setCheckRuns(seg.Head, github.CheckRun{
		ID: 631, Name: "check", AppID: 1, Status: "completed", Conclusion: "success",
		CheckSuiteID: 830, HeadSHA: seg.Head, StartedAt: started, CompletedAt: ended,
	})
	env.gh.setWorkflowRuns(otherRun)
	env.gh.setJobs(otherRun.ID, github.Job{ID: 6311, RunID: otherRun.ID, Name: "check", Status: "completed", Conclusion: "success", Labels: []string{"ubuntu-latest"}})
	if err := env.pollChecks(); err != nil {
		t.Fatalf("first stagePollChecks() error = %v", err)
	}
	if got := env.segment(seg.ID); got.State != "checking" {
		t.Fatalf("segment after other branch completed = %q, want checking", got.State)
	}
	if runs := env.allRuns(); len(runs) != 0 {
		t.Fatalf("runs after other branch completed = %+v, want none", runs)
	}
	if checks := env.allCheckRuns(); len(checks) != 0 {
		t.Fatalf("check_runs after other branch completed = %+v, want none", checks)
	}
	if calls := env.gh.checkRunCallCount(); calls != 1 {
		t.Fatalf("CheckRuns calls after first poll = %d, want 1", calls)
	}
	if calls := env.gh.workflowRunCallCount(); calls != 1 {
		t.Fatalf("WorkflowRuns calls after first poll = %d, want 1", calls)
	}
	if calls := env.gh.runJobCallCount(); calls != 0 {
		t.Fatalf("RunJobs calls after first poll = %d, want 0", calls)
	}

	ownRun := github.WorkflowRun{
		ID: 996, Name: "ci", Event: "pull_request", Status: "completed", Conclusion: "success", HeadSHA: seg.Head, HeadBranch: seg.Branch,
		CheckSuiteID: 831, RunAttempt: 1, StartedAt: started, UpdatedAt: ended, URL: "https://example.test/runs/996", PullRequests: []int{pr},
	}
	env.gh.setCheckRuns(seg.Head,
		github.CheckRun{ID: 631, Name: "check", AppID: 1, Status: "completed", Conclusion: "success", CheckSuiteID: 830, HeadSHA: seg.Head, StartedAt: started, CompletedAt: ended},
		github.CheckRun{ID: 632, Name: "check", AppID: 1, Status: "completed", Conclusion: "success", CheckSuiteID: 831, HeadSHA: seg.Head, StartedAt: started, CompletedAt: ended},
	)
	env.gh.setWorkflowRuns(otherRun, ownRun)
	env.gh.setJobs(ownRun.ID, github.Job{ID: 6321, RunID: ownRun.ID, Name: "check", Status: "completed", Conclusion: "success", Labels: []string{"ubuntu-latest"}})
	if err := env.pollChecks(); err != nil {
		t.Fatalf("second stagePollChecks() error = %v", err)
	}
	if got := env.segment(seg.ID); got.State != "passed" {
		t.Fatalf("segment after own branch completed = %q, want passed", got.State)
	}
	runs := env.allRuns()
	if len(runs) != 1 || runs[0].GitHubRunID != ownRun.ID {
		t.Fatalf("runs after own branch completed = %+v, want own run only", runs)
	}
	checks := env.allCheckRuns()
	if len(checks) != 1 || checks[0].CheckRunID != 632 || checks[0].Name != "check" {
		t.Fatalf("check_runs after own branch completed = %+v, want own check-run 632 only", checks)
	}
	if calls := env.gh.checkRunCallCount(); calls != 2 {
		t.Fatalf("CheckRuns calls = %d, want 2", calls)
	}
	if calls := env.gh.workflowRunCallCount(); calls != 2 {
		t.Fatalf("WorkflowRuns calls = %d, want 2", calls)
	}
	if calls := env.gh.runJobCallCount(); calls != 1 {
		t.Fatalf("RunJobs calls = %d, want 1", calls)
	}
}

// TestPollChecksRepeatedObservationNoDuplicates checks repeated observations do not duplicate rows or events.
func TestPollChecksRepeatedObservationNoDuplicates(t *testing.T) {
	env := newCheckLifecycleEnv(t, nil)
	env.seedTarget(nil)
	pr := 103
	seg := env.seedSegment("train/main/repeat", "head-repeat", "segment", "checking", &pr, nil)
	env.requireChecks(github.RequiredCheck{Context: "unit", AppID: 1})
	started := supportTestTime.Add(-3 * time.Minute)
	ended := supportTestTime.Add(-time.Minute)
	checkRun := github.CheckRun{
		ID: 521, Name: "unit", AppID: 1, Status: "in_progress", CheckSuiteID: 720, HeadSHA: seg.Head, StartedAt: started,
	}
	run := github.WorkflowRun{
		ID: 920, Name: "ci", Event: "pull_request", Status: "in_progress", HeadSHA: seg.Head,
		CheckSuiteID: 720, RunAttempt: 1, StartedAt: started, URL: "https://example.test/runs/920", PullRequests: []int{pr},
	}
	env.gh.setCheckRuns(seg.Head, checkRun)
	env.gh.setWorkflowRuns(run)
	env.gh.setJobs(run.ID, github.Job{ID: 41, RunID: run.ID, Name: "unit", Status: "in_progress"})
	if err := env.pollChecks(); err != nil {
		t.Fatalf("first stagePollChecks() error = %v", err)
	}
	firstRuns := env.allRuns()
	if len(firstRuns) != 1 {
		t.Fatalf("first runs len=%d, want 1", len(firstRuns))
	}
	firstRunID := firstRuns[0].ID
	firstChecks, err := env.st.checkRunsForRun(env.db, firstRunID)
	if err != nil || len(firstChecks) != 1 {
		t.Fatalf("first check_runs len=%d err=%v, want 1", len(firstChecks), err)
	}
	firstCheckID := firstChecks[0].ID
	if types := checkLifecycleEventTypes(env.events()); !checkLifecycleEqualStrings(types, []string{"run_started"}) {
		t.Fatalf("first poll event types = %v, want run_started", types)
	}
	if err := env.pollChecks(); err != nil {
		t.Fatalf("second identical stagePollChecks() error = %v", err)
	}
	if runs := env.allRuns(); len(runs) != 1 || runs[0].ID != firstRunID || runs[0].Ended != nil {
		t.Fatalf("runs after repeat = %+v, want one unfinished row %d", runs, firstRunID)
	}
	if checks, err := env.st.checkRunsForRun(env.db, firstRunID); err != nil || len(checks) != 1 || checks[0].ID != firstCheckID {
		t.Fatalf("check_runs after repeat = %+v err=%v, want one row %d", checks, err, firstCheckID)
	}
	if types := checkLifecycleEventTypes(env.events()); !checkLifecycleEqualStrings(types, []string{"run_started"}) {
		t.Fatalf("events after repeat = %v, want one run_started", types)
	}

	checkRun.Status = "completed"
	checkRun.Conclusion = "success"
	checkRun.CompletedAt = ended
	run.Status = "completed"
	run.Conclusion = "success"
	run.UpdatedAt = ended
	env.gh.setCheckRuns(seg.Head, checkRun)
	env.gh.setWorkflowRuns(run)
	env.gh.setJobs(run.ID, github.Job{ID: 41, RunID: run.ID, Name: "unit", Status: "completed", Conclusion: "success"})
	if err := env.pollChecks(); err != nil {
		t.Fatalf("completing stagePollChecks() error = %v", err)
	}
	if got := env.segment(seg.ID); got.State != "passed" {
		t.Fatalf("segment state = %q, want passed", got.State)
	}
	if types := checkLifecycleEventTypes(env.events()); !checkLifecycleEqualStrings(types, []string{"run_started", "run_finished", "segment_passed"}) {
		t.Fatalf("events after completion = %v", types)
	}
	runs := env.allRuns()
	if len(runs) != 1 || runs[0].ID != firstRunID || runs[0].Verdict != "passed" || runs[0].Ended == nil || !runs[0].Ended.Equal(ended) {
		t.Fatalf("completed run = %+v", runs)
	}
	checks, err := env.st.checkRunsForRun(env.db, firstRunID)
	if err != nil || len(checks) != 1 || checks[0].ID != firstCheckID || checks[0].Conclusion != "success" || checks[0].Completed == nil || !checks[0].Completed.Equal(ended) {
		t.Fatalf("completed check runs = %+v err=%v", checks, err)
	}
}

// TestPollChecksRunStartedInitialAndRetry checks first attempts emit initial starts and new attempts emit retry starts.
func TestPollChecksRunStartedInitialAndRetry(t *testing.T) {
	env := newCheckLifecycleEnv(t, nil)
	env.seedTarget(nil)
	pr := 104
	seg := env.seedSegment("train/main/retry", "head-retry", "segment", "checking", &pr, nil)
	env.requireChecks(github.RequiredCheck{Context: "unit", AppID: 1})
	started1 := supportTestTime.Add(-3 * time.Minute)
	started2 := supportTestTime.Add(-90 * time.Second)
	ended2 := supportTestTime.Add(-30 * time.Second)
	env.gh.setCheckRuns(seg.Head, github.CheckRun{
		ID: 531, Name: "unit", AppID: 1, Status: "in_progress", CheckSuiteID: 730, HeadSHA: seg.Head, StartedAt: started1,
	})
	run := github.WorkflowRun{
		ID: 930, Name: "ci", Event: "pull_request", Status: "in_progress", HeadSHA: seg.Head,
		CheckSuiteID: 730, RunAttempt: 1, StartedAt: started1, URL: "https://example.test/runs/930", PullRequests: []int{pr},
	}
	env.gh.setWorkflowRuns(run)
	env.gh.setJobs(run.ID, github.Job{ID: 51, RunID: run.ID, Name: "unit", Status: "in_progress"})
	if err := env.pollChecks(); err != nil {
		t.Fatalf("first stagePollChecks() error = %v", err)
	}
	if types := checkLifecycleEventTypes(env.events()); !checkLifecycleEqualStrings(types, []string{"run_started"}) {
		t.Fatalf("first event types = %v, want run_started", types)
	}
	firstEvents := env.events()
	if firstEvents[0].Trigger != "initial" || firstEvents[0].RunID != run.ID {
		t.Fatalf("initial run_started = %+v", firstEvents[0])
	}

	env.gh.setCheckRuns(seg.Head, github.CheckRun{
		ID: 532, Name: "unit", AppID: 1, Status: "completed", Conclusion: "success", CheckSuiteID: 730, HeadSHA: seg.Head, StartedAt: started2, CompletedAt: ended2,
	})
	run.RunAttempt = 2
	run.Status = "completed"
	run.Conclusion = "success"
	run.StartedAt = started2
	run.UpdatedAt = ended2
	env.gh.setWorkflowRuns(run)
	env.gh.setJobs(run.ID, github.Job{ID: 52, RunID: run.ID, Name: "unit", Status: "completed", Conclusion: "success"})
	if err := env.pollChecks(); err != nil {
		t.Fatalf("retry stagePollChecks() error = %v", err)
	}
	if got := env.segment(seg.ID); got.State != "passed" {
		t.Fatalf("segment after retry pass = %q, want passed", got.State)
	}
	events := env.events()
	wantTypes := []string{"run_started", "run_started", "run_finished", "segment_passed"}
	if types := checkLifecycleEventTypes(events); !checkLifecycleEqualStrings(types, wantTypes) {
		t.Fatalf("event types = %v, want %v", types, wantTypes)
	}
	if events[1].Trigger != "retry" || events[1].RunID != run.ID || !events[1].StartedAt.Equal(started2) {
		t.Fatalf("retry run_started = %+v", events[1])
	}
	runs := env.allRuns()
	if len(runs) != 2 || runs[0].RunAttempt != 1 || runs[1].RunAttempt != 2 || runs[1].Verdict != "passed" {
		t.Fatalf("runs after retry = %+v", runs)
	}
	checks, err := env.st.checkRunsForRun(env.db, runs[1].ID)
	if err != nil || len(checks) != 1 || checks[0].CheckRunID != 532 || checks[0].Conclusion != "success" {
		t.Fatalf("retry attempt check runs = %+v err=%v", checks, err)
	}
}

// TestPollChecksRecoveryQueriesCheckingSegment checks recovery repolls checking segments and reuses recorded runs.
func TestPollChecksRecoveryQueriesCheckingSegment(t *testing.T) {
	env := newCheckLifecycleEnv(t, nil)
	env.seedTarget(nil)
	pr := 105
	seg := env.seedSegment("train/main/recover-poll", "head-recover-poll", "segment", "checking", &pr, nil)
	started := supportTestTime.Add(-2 * time.Minute)
	ended := supportTestTime.Add(-time.Minute)
	existingRun := runRow{
		SegmentID: seg.ID, GitHubRunID: 940, RunAttempt: 1, URL: "https://old.test/runs/940",
		Started: &started, Verdict: checkVerdictOther,
	}
	supportInsertRun(t, env.db, env.st, &existingRun)
	existingCheck := checkRunRow{
		RunID: int64Ptr(existingRun.ID), SegmentID: seg.ID, CheckRunID: 541, Name: "unit", AppID: 1, State: "in_progress", Started: &started,
	}
	if err := env.st.insertCheckRun(env.db, &existingCheck); err != nil {
		t.Fatalf("seeding existing check run: %v", err)
	}
	env.requireChecks(github.RequiredCheck{Context: "unit", AppID: 1})
	env.gh.setCheckRuns(seg.Head, github.CheckRun{
		ID: 541, Name: "unit", AppID: 1, Status: "completed", Conclusion: "success",
		CheckSuiteID: 740, HeadSHA: seg.Head, StartedAt: started, CompletedAt: ended,
	})
	run := github.WorkflowRun{
		ID: 940, Name: "ci", Event: "pull_request", Status: "completed", Conclusion: "success", HeadSHA: seg.Head,
		CheckSuiteID: 740, RunAttempt: 1, StartedAt: started, UpdatedAt: ended,
		URL: "https://example.test/runs/940", PullRequests: []int{pr},
	}
	env.gh.setWorkflowRuns(run)
	env.gh.setJobs(run.ID, github.Job{ID: 61, RunID: run.ID, Name: "unit", Status: "completed", Conclusion: "success"})
	if err := env.pollChecks(); err != nil {
		t.Fatalf("stagePollChecks() error = %v", err)
	}
	if got := env.segment(seg.ID); got.State != "passed" {
		t.Fatalf("segment after recovery poll = %q, want passed", got.State)
	}
	events := env.events()
	if types := checkLifecycleEventTypes(events); !checkLifecycleEqualStrings(types, []string{"run_finished", "segment_passed"}) {
		t.Fatalf("recovery event types = %v, want run_finished, segment_passed", types)
	}
	runs := env.allRuns()
	if len(runs) != 1 || runs[0].ID != existingRun.ID || runs[0].URL != run.URL || runs[0].Verdict != "passed" || runs[0].Ended == nil {
		t.Fatalf("recovered runs = %+v", runs)
	}
	checks, err := env.st.checkRunsForRun(env.db, existingRun.ID)
	if err != nil || len(checks) != 1 || checks[0].ID != existingCheck.ID || checks[0].Conclusion != "success" || checks[0].State != "completed" {
		t.Fatalf("recovered check runs = %+v err=%v", checks, err)
	}
}

// TestPollChecksOnlyRequiredRunsRecorded checks unrelated workflows, check-runs and jobs are not recorded.
func TestPollChecksOnlyRequiredRunsRecorded(t *testing.T) {
	env := newCheckLifecycleEnv(t, nil)
	env.seedTarget(nil)
	pr := 106
	seg := env.seedSegment("train/main/required", "head-required", "segment", "checking", &pr, nil)
	env.requireChecks(github.RequiredCheck{Context: "unit", AppID: 1})
	started := supportTestTime.Add(-2 * time.Minute)
	ended := supportTestTime.Add(-time.Minute)
	env.gh.setCheckRuns(seg.Head,
		github.CheckRun{ID: 551, Name: "unit", AppID: 1, Status: "completed", Conclusion: "success", CheckSuiteID: 750, HeadSHA: seg.Head, StartedAt: started, CompletedAt: ended},
		github.CheckRun{ID: 552, Name: "other", AppID: 2, Status: "completed", Conclusion: "failure", CheckSuiteID: 751, HeadSHA: seg.Head, StartedAt: started, CompletedAt: ended},
	)
	requiredRun := github.WorkflowRun{
		ID: 950, Name: "ci", Event: "pull_request", Status: "completed", Conclusion: "success", HeadSHA: seg.Head,
		CheckSuiteID: 750, RunAttempt: 1, StartedAt: started, UpdatedAt: ended,
		URL: "https://example.test/runs/950", PullRequests: []int{pr},
	}
	unrelatedRun := github.WorkflowRun{
		ID: 951, Name: "other-workflow", Event: "pull_request", Status: "completed", Conclusion: "failure", HeadSHA: seg.Head,
		CheckSuiteID: 751, RunAttempt: 1, StartedAt: started, UpdatedAt: ended,
		URL: "https://example.test/runs/951", PullRequests: []int{pr},
	}
	otherPRRun := github.WorkflowRun{
		ID: 952, Name: "other-pr", Event: "pull_request", Status: "completed", Conclusion: "failure", HeadSHA: seg.Head,
		CheckSuiteID: 750, RunAttempt: 1, StartedAt: started, UpdatedAt: ended,
		URL: "https://example.test/runs/952", PullRequests: []int{999},
	}
	env.gh.setWorkflowRuns(requiredRun, unrelatedRun, otherPRRun)
	env.gh.setJobs(requiredRun.ID, github.Job{ID: 71, RunID: requiredRun.ID, Name: "unit", Status: "completed", Conclusion: "success"})
	env.gh.setJobs(unrelatedRun.ID, github.Job{ID: 72, RunID: unrelatedRun.ID, Name: "unit", Status: "completed", Conclusion: "failure"})
	env.gh.setJobs(otherPRRun.ID, github.Job{ID: 73, RunID: otherPRRun.ID, Name: "unit", Status: "completed", Conclusion: "failure"})
	env.gh.setJobLog(72, "--- FAIL: TestUnrelated\n")
	env.gh.setJobLog(73, "--- FAIL: TestOtherPR\n")
	if err := env.pollChecks(); err != nil {
		t.Fatalf("stagePollChecks() error = %v", err)
	}
	if got := env.segment(seg.ID); got.State != "passed" {
		t.Fatalf("segment state = %q, want passed", got.State)
	}
	runs := env.allRuns()
	if len(runs) != 1 || runs[0].GitHubRunID != requiredRun.ID || runs[0].Verdict != "passed" || runs[0].FailedJobs != "[]" || runs[0].FailedTests != "[]" {
		t.Fatalf("recorded runs = %+v, want required run only", runs)
	}
	checks, err := env.st.checkRunsForRun(env.db, runs[0].ID)
	if err != nil || len(checks) != 1 || checks[0].CheckRunID != 551 || checks[0].Name != "unit" {
		t.Fatalf("recorded check runs = %+v err=%v, want required check only", checks, err)
	}
	if failures := env.failures(seg.ID); len(failures) != 0 {
		t.Fatalf("failures len=%d, want 0", len(failures))
	}
	events := env.events()
	if types := checkLifecycleEventTypes(events); !checkLifecycleEqualStrings(types, []string{"run_started", "run_finished", "segment_passed"}) {
		t.Fatalf("event types = %v", types)
	}
	if len(events[2].RunIDs) != 1 || events[2].RunIDs[0] != requiredRun.ID {
		t.Fatalf("segment_passed run_ids = %v, want [%d]", events[2].RunIDs, requiredRun.ID)
	}
}

// TestPollChecksFailedEvidenceAndAttempts checks failed checks persist evidence, attempts and diff files.
func TestPollChecksFailedEvidenceAndAttempts(t *testing.T) {
	repo := newTestGitRepo(t)
	base := repo.Commit("base", map[string]string{"base.txt": "base\n"})
	head := repo.Commit("head", map[string]string{"a.txt": "a\n", "b.txt": "b\n", "c.txt": "c\n"})
	env := newCheckLifecycleEnv(t, nil)
	env.svc.repoRoot = repo.Dir()
	env.seedTarget(nil)
	pr := 107
	seg := env.seedSegment("train/main/failure", head, "segment", "checking", &pr, func(row *segmentRow) {
		row.Base = base
		row.Head = head
	})
	env.rebuildHostedReservation(seg.ID, 1)
	env.requireChecks(github.RequiredCheck{Context: "unit", AppID: 9})
	started := supportTestTime.Add(-2 * time.Minute)
	ended := supportTestTime.Add(-time.Minute)
	env.gh.setCheckRuns(seg.Head, github.CheckRun{
		ID: 561, Name: "unit", AppID: 9, Status: "completed", Conclusion: "failure",
		CheckSuiteID: 760, HeadSHA: seg.Head, StartedAt: started, CompletedAt: ended,
		DetailsURL: "https://example.test/check/561",
	})
	run := github.WorkflowRun{
		ID: 960, Name: "ci", Event: "pull_request", Status: "completed", Conclusion: "failure", HeadSHA: seg.Head,
		CheckSuiteID: 760, RunAttempt: 2, StartedAt: started, UpdatedAt: ended,
		URL: "https://example.test/runs/960", PullRequests: []int{pr},
	}
	env.gh.setWorkflowRuns(run)
	env.gh.setJobs(run.ID, github.Job{
		ID: 82, RunID: run.ID, Name: "unit", Status: "completed", Conclusion: "failure",
		URL: "https://example.test/jobs/82", Labels: []string{"ubuntu-latest"},
	})
	env.gh.setJobLog(82, "\x1b[31m--- FAIL: TestAlpha (0.01s)\x1b[0m\n--- FAIL: TestBeta (0.02s)\n--- FAIL: TestAlpha (0.03s)\nFAIL: TestGamma - expected\n")
	if err := env.pollChecks(); err != nil {
		t.Fatalf("stagePollChecks() error = %v", err)
	}
	got := env.segment(seg.ID)
	if got.State != "failed" || got.FailedAt == nil || !got.FailedAt.Equal(env.now) {
		t.Fatalf("failed segment = %+v, want failed at %v", got, env.now)
	}
	var fullDiff []string
	decodeCheckLifecycleJSON(t, got.DiffFiles, &fullDiff)
	if !checkLifecycleEqualStrings(fullDiff, []string{"a.txt", "b.txt", "c.txt"}) {
		t.Fatalf("segment diff_files = %v, want a.txt b.txt c.txt", fullDiff)
	}
	events := env.events()
	wantTypes := []string{"run_started", "run_finished", "segment_failed"}
	if types := checkLifecycleEventTypes(events); !checkLifecycleEqualStrings(types, wantTypes) {
		t.Fatalf("event types = %v, want %v", types, wantTypes)
	}
	if events[0].Trigger != "retry" || events[0].RunID != run.ID {
		t.Fatalf("run_started = %+v, want retry trigger", events[0])
	}
	if events[1].Verdict != "failed" || events[1].Conclusion != "failure" ||
		!checkLifecycleEqualStrings(events[1].FailedJobs, []string{"unit"}) ||
		!checkLifecycleEqualStrings(events[1].FailedTests, []string{"TestAlpha", "TestBeta", "TestGamma"}) {
		t.Fatalf("run_finished = %+v", events[1])
	}
	failedEvent := events[2]
	if len(failedEvent.RunIDs) != 1 || failedEvent.RunIDs[0] != run.ID || failedEvent.Failure == nil {
		t.Fatalf("segment_failed event = %+v", failedEvent)
	}
	failure := failedEvent.Failure
	if failure.Attempts != 2 || failure.DiffFileCount != 3 || !checkLifecycleEqualStrings(failure.DiffFiles, []string{"a.txt", "b.txt", "c.txt"}) {
		t.Fatalf("failure summary = %+v", failure)
	}
	if len(failure.Checks) != 1 {
		t.Fatalf("failure checks len=%d, want 1", len(failure.Checks))
	}
	check := failure.Checks[0]
	if check.Check != "unit" || check.AppID != 9 || check.Source != "check_run" ||
		check.RunID == nil || *check.RunID != run.ID ||
		check.Job == nil || *check.Job != "unit" ||
		check.Conclusion == nil || *check.Conclusion != "failure" ||
		check.State != nil ||
		check.LogURL == nil || *check.LogURL != "https://example.test/jobs/82" ||
		check.TargetURL != nil ||
		!checkLifecycleEqualStrings(check.Tests, []string{"TestAlpha", "TestBeta", "TestGamma"}) {
		t.Fatalf("failure check = %+v", check)
	}
	runs := env.allRuns()
	if len(runs) != 1 {
		t.Fatalf("runs len=%d, want 1", len(runs))
	}
	storedRun := runs[0]
	if storedRun.RunAttempt != 2 || storedRun.Verdict != "failed" || storedRun.Conclusion != "failure" ||
		storedRun.FailedJobs != `["unit"]` || storedRun.FailedTests != `["TestAlpha","TestBeta","TestGamma"]` ||
		storedRun.DemandJSON != `{"hosted":1}` {
		t.Fatalf("stored failed run = %+v", storedRun)
	}
	rows := env.failures(seg.ID)
	if len(rows) != 3 {
		t.Fatalf("failure rows len=%d, want 3", len(rows))
	}
	wantTests := []string{"TestAlpha", "TestBeta", "TestGamma"}
	for index, row := range rows {
		if row.RunID == nil || *row.RunID != storedRun.ID || row.Source != "check_run" || row.CheckName != "unit" ||
			row.AppID != 9 || row.Test != wantTests[index] || row.Job != "unit" || row.Conclusion != "failure" ||
			row.LogURL != "https://example.test/jobs/82" || row.Context != "" || row.State != "" || row.TargetURL != "" ||
			row.DiffFileCount != 3 {
			t.Fatalf("failure row %d = %+v", index, row)
		}
		var rowDiff []string
		decodeCheckLifecycleJSON(t, row.DiffFilesJSON, &rowDiff)
		if len(rowDiff) != 3 {
			t.Fatalf("failure row diff files = %v, want 3", rowDiff)
		}
		var evidence FailureCheck
		decodeCheckLifecycleJSON(t, row.Evidence, &evidence)
		if evidence.Check != "unit" || len(evidence.Tests) != 3 {
			t.Fatalf("failure row evidence = %+v", evidence)
		}
	}
	if count := env.arbiterReservationCount(); count != 0 {
		t.Fatalf("arbiter reservations = %d, want 0 after failure", count)
	}
}

// TestPollChecksFailureDiffCapAndFullList checks large diff lists are capped in events but complete in storage.
func TestPollChecksFailureDiffCapAndFullList(t *testing.T) {
	repo := newTestGitRepo(t)
	base := repo.Commit("base", map[string]string{"base.txt": "base\n"})
	files := make(map[string]string, 105)
	for i := 0; i < 105; i++ {
		files[fmt.Sprintf("files/f%03d.txt", i)] = fmt.Sprintf("file %d\n", i)
	}
	head := repo.Commit("head", files)
	env := newCheckLifecycleEnv(t, nil)
	env.svc.repoRoot = repo.Dir()
	env.seedTarget(nil)
	pr := 108
	seg := env.seedSegment("train/main/bigdiff", head, "segment", "checking", &pr, func(row *segmentRow) {
		row.Base = base
		row.Head = head
	})
	env.requireChecks(github.RequiredCheck{Context: "unit", AppID: 1})
	started := supportTestTime.Add(-2 * time.Minute)
	ended := supportTestTime.Add(-time.Minute)
	env.gh.setCheckRuns(seg.Head, github.CheckRun{
		ID: 571, Name: "unit", AppID: 1, Status: "completed", Conclusion: "failure",
		CheckSuiteID: 770, HeadSHA: seg.Head, StartedAt: started, CompletedAt: ended,
	})
	run := github.WorkflowRun{
		ID: 970, Name: "ci", Event: "pull_request", Status: "completed", Conclusion: "failure", HeadSHA: seg.Head,
		CheckSuiteID: 770, RunAttempt: 1, StartedAt: started, UpdatedAt: ended,
		URL: "https://example.test/runs/970", PullRequests: []int{pr},
	}
	env.gh.setWorkflowRuns(run)
	env.gh.setJobs(run.ID, github.Job{ID: 91, RunID: run.ID, Name: "unit", Status: "completed", Conclusion: "failure"})
	env.gh.setJobLog(91, "--- FAIL: TestBigDiff\n")
	if err := env.pollChecks(); err != nil {
		t.Fatalf("stagePollChecks() error = %v", err)
	}
	got := env.segment(seg.ID)
	if got.State != "failed" {
		t.Fatalf("segment state = %q, want failed", got.State)
	}
	var fullDiff []string
	decodeCheckLifecycleJSON(t, got.DiffFiles, &fullDiff)
	if len(fullDiff) != 105 {
		t.Fatalf("segment diff_files len=%d, want 105", len(fullDiff))
	}
	events := env.events()
	if len(events) != 3 || events[2].Type != "segment_failed" || events[2].Failure == nil {
		t.Fatalf("events = %v, want segment_failed with failure", checkLifecycleEventTypes(events))
	}
	failure := events[2].Failure
	if len(failure.DiffFiles) != 100 || failure.DiffFileCount != 105 || failure.Attempts != 1 {
		t.Fatalf("event failure = diff_files %d diff_file_count %d attempts %d, want 100/105/1", len(failure.DiffFiles), failure.DiffFileCount, failure.Attempts)
	}
	rows := env.failures(seg.ID)
	if len(rows) != 1 || rows[0].DiffFileCount != 105 {
		t.Fatalf("failure rows = %+v, want one with diff_file_count 105", rows)
	}
	var rowDiff []string
	decodeCheckLifecycleJSON(t, rows[0].DiffFilesJSON, &rowDiff)
	if len(rowDiff) != 105 {
		t.Fatalf("failure row diff_files_json len=%d, want 105", len(rowDiff))
	}
}

// TestPollChecksCommitStatusFailureEvidence checks commit status failures produce evidence without runs.
func TestPollChecksCommitStatusFailureEvidence(t *testing.T) {
	repo := newTestGitRepo(t)
	base := repo.Commit("base", map[string]string{"base.txt": "base\n"})
	head := repo.Commit("head", map[string]string{"change.txt": "change\n"})
	env := newCheckLifecycleEnv(t, nil)
	env.svc.repoRoot = repo.Dir()
	env.seedTarget(nil)
	pr := 109
	seg := env.seedSegment("train/main/status", head, "segment", "checking", &pr, func(row *segmentRow) {
		row.Base = base
		row.Head = head
	})
	env.rebuildHostedReservation(seg.ID, 1)
	env.requireChecks(github.RequiredCheck{Context: "ci/status", AppID: 0})
	env.gh.setCommitStatuses(seg.Head, github.CommitStatus{
		Context: "ci/status", State: "failure", Description: "failed",
		TargetURL: "https://ci.example.test/status/1", CreatedAt: env.now,
	})
	if err := env.pollChecks(); err != nil {
		t.Fatalf("stagePollChecks() error = %v", err)
	}
	got := env.segment(seg.ID)
	if got.State != "failed" || got.FailedAt == nil {
		t.Fatalf("segment = %+v, want failed", got)
	}
	if runs := env.allRuns(); len(runs) != 0 {
		t.Fatalf("runs len=%d, want 0 for commit status failure", len(runs))
	}
	events := env.events()
	if types := checkLifecycleEventTypes(events); !checkLifecycleEqualStrings(types, []string{"segment_failed"}) {
		t.Fatalf("event types = %v, want segment_failed", types)
	}
	failedEvent := events[0]
	if len(failedEvent.RunIDs) != 0 || failedEvent.Failure == nil {
		t.Fatalf("segment_failed event = %+v", failedEvent)
	}
	failure := failedEvent.Failure
	if failure.Attempts != 1 || failure.DiffFileCount != 1 || !checkLifecycleEqualStrings(failure.DiffFiles, []string{"change.txt"}) || len(failure.Checks) != 1 {
		t.Fatalf("failure summary = %+v", failure)
	}
	check := failure.Checks[0]
	if check.Check != "ci/status" || check.AppID != 0 || check.Source != "commit_status" ||
		check.RunID != nil || check.Job != nil || len(check.Tests) != 0 ||
		check.Conclusion != nil || check.State == nil || *check.State != "failure" ||
		check.LogURL != nil || check.TargetURL == nil || *check.TargetURL != "https://ci.example.test/status/1" {
		t.Fatalf("commit status failure check = %+v", check)
	}
	rows := env.failures(seg.ID)
	if len(rows) != 1 {
		t.Fatalf("failure rows len=%d, want 1", len(rows))
	}
	row := rows[0]
	if row.RunID != nil || row.Source != "commit_status" || row.CheckName != "ci/status" || row.AppID != 0 ||
		row.Context != "ci/status" || row.Test != "" || row.Job != "" || row.Conclusion != "" ||
		row.State != "failure" || row.LogURL != "" || row.TargetURL != "https://ci.example.test/status/1" ||
		row.DiffFileCount != 1 || row.DiffFilesJSON != `["change.txt"]` {
		t.Fatalf("commit status failure row = %+v", row)
	}
	if count := env.arbiterReservationCount(); count != 0 {
		t.Fatalf("arbiter reservations = %d, want 0 after failure", count)
	}
}

// TestPollChecksDemandAndObserveJobs checks observed jobs update demand and reservation visibility before release.
func TestPollChecksDemandAndObserveJobs(t *testing.T) {
	limit := 2
	env := newCheckLifecycleEnv(t, func(cfg *Config, _ *checkLifecycleFakeGitHub) {
		cfg.SelfHostedLabels = []string{"linux"}
		cfg.MaxConcurrentJobs = &limit
	})
	env.arb.UpdateSnapshot(capacitySnapshot{
		SelfHosted:        map[string]runnerCapacity{"linux": {Online: 2, Busy: 0}},
		HostedInProgress:  0,
		MaxConcurrentJobs: &limit,
		PoolConflicts:     map[string]bool{},
		ObservedAt:        env.now,
	})
	env.seedTarget(nil)
	seg := env.seedSegment("train/main/demand", "head-demand", "segment", "accepted", nil, nil)
	if err := env.schedule(); err != nil {
		t.Fatalf("stageSchedule() error = %v", err)
	}
	env.waitIdle()
	startedSeg := env.segment(seg.ID)
	if startedSeg.State != "checking" || startedSeg.CheckPR == nil {
		t.Fatalf("segment after admission = %+v, want checking with check_pr", startedSeg)
	}
	pr := *startedSeg.CheckPR
	env.requireChecks(github.RequiredCheck{Context: "unit", AppID: 1})
	started := supportTestTime.Add(-2 * time.Minute)
	ended := supportTestTime.Add(-time.Minute)
	env.gh.setCheckRuns(seg.Head, github.CheckRun{
		ID: 581, Name: "unit", AppID: 1, Status: "in_progress", CheckSuiteID: 780, HeadSHA: seg.Head, StartedAt: started,
	})
	run := github.WorkflowRun{
		ID: 980, Name: "ci", Event: "pull_request", Status: "in_progress", HeadSHA: seg.Head,
		CheckSuiteID: 780, RunAttempt: 1, StartedAt: started, URL: "https://example.test/runs/980", PullRequests: []int{pr},
	}
	env.gh.setWorkflowRuns(run)
	env.gh.setJobs(run.ID,
		github.Job{ID: 95, RunID: run.ID, Name: "unit", Status: "in_progress", Labels: []string{"ubuntu-latest"}},
		github.Job{ID: 96, RunID: run.ID, Name: "helper", Status: "in_progress", Labels: []string{"self-hosted", "linux"}},
	)
	env.arb.UpdateSnapshot(capacitySnapshot{
		SelfHosted:        map[string]runnerCapacity{"linux": {Online: 2, Busy: 1}},
		HostedInProgress:  1,
		MaxConcurrentJobs: &limit,
		PoolConflicts:     map[string]bool{},
		ObservedAt:        env.now,
	})
	if err := env.pollChecks(); err != nil {
		t.Fatalf("first stagePollChecks() error = %v", err)
	}
	reservations := env.arbiterReservations()
	if len(reservations) != 2 {
		t.Fatalf("reservations = %v, want hosted and linux", reservations)
	}
	for pool, reservation := range reservations {
		if reservation.State != arbiterVisibleState {
			t.Fatalf("reservation %s state = %q, want visible", pool, reservation.State)
		}
		if reservation.Demand != 1 {
			t.Fatalf("reservation %s demand = %d, want 1", pool, reservation.Demand)
		}
	}
	history := env.arbiterDemandHistory()
	if history[arbiterHostedPool] != 1 || history["linux"] != 1 {
		t.Fatalf("demand history = %v, want hosted=1 linux=1", history)
	}
	runs := env.allRuns()
	if len(runs) != 1 || runs[0].DemandJSON != `{"hosted":1,"linux":1}` || runs[0].Ended != nil {
		t.Fatalf("in-progress run = %+v, want demand hosted+linux and no end", runs)
	}
	if got := env.segment(seg.ID); got.State != "checking" {
		t.Fatalf("segment state while jobs running = %q, want checking", got.State)
	}

	env.gh.setCheckRuns(seg.Head, github.CheckRun{
		ID: 581, Name: "unit", AppID: 1, Status: "completed", Conclusion: "success",
		CheckSuiteID: 780, HeadSHA: seg.Head, StartedAt: started, CompletedAt: ended,
	})
	run.Status = "completed"
	run.Conclusion = "success"
	run.UpdatedAt = ended
	env.gh.setWorkflowRuns(run)
	env.gh.setJobs(run.ID,
		github.Job{ID: 95, RunID: run.ID, Name: "unit", Status: "completed", Conclusion: "success", Labels: []string{"ubuntu-latest"}},
		github.Job{ID: 96, RunID: run.ID, Name: "helper", Status: "completed", Conclusion: "success", Labels: []string{"self-hosted", "linux"}},
	)
	if err := env.pollChecks(); err != nil {
		t.Fatalf("second stagePollChecks() error = %v", err)
	}
	if got := env.segment(seg.ID); got.State != "passed" {
		t.Fatalf("segment final state = %q, want passed", got.State)
	}
	if count := env.arbiterReservationCount(); count != 0 {
		t.Fatalf("reservations after pass = %d, want 0", count)
	}
	history = env.arbiterDemandHistory()
	if history[arbiterHostedPool] != 1 || history["linux"] != 1 {
		t.Fatalf("demand history after pass = %v, want hosted=1 linux=1", history)
	}
	runs = env.allRuns()
	if len(runs) != 1 || runs[0].Verdict != "passed" || runs[0].DemandJSON != `{"hosted":1,"linux":1}` {
		t.Fatalf("completed run = %+v", runs)
	}
}

// TestCancelDuringPendingCreateCheckRequestDoesNotCreateOrBackfill checks pending create intents stop after cancel and restart.
func TestCancelDuringPendingCreateCheckRequestDoesNotCreateOrBackfill(t *testing.T) {
	t.Run("retry after cancel", func(t *testing.T) {
		env := newCheckLifecycleEnv(t, nil)
		env.seedTarget(nil)
		seg := env.seedSegment("train/main/cancel-create", "head-cancel-create", "segment", "accepted", nil, nil)
		env.gh.setEnsureError(&github.Error{Kind: github.GitHub, Status: 500, Message: "temporary failure"})
		if err := env.schedule(); err != nil {
			t.Fatalf("stageSchedule() error = %v", err)
		}
		env.waitIdle()
		actions := env.actions()
		if len(actions) != 1 || actions[0].Status != string(actionPending) {
			t.Fatalf("actions after transient create = %+v, want one pending", actions)
		}
		if calls, _ := env.gh.ensureSnapshot(); calls != 1 {
			t.Fatalf("EnsureCheckRequest calls = %d, want 1", calls)
		}
		if _, err := env.svc.Cancel(context.Background(), CancelRequest{ID: seg.ID, Reason: "cancel pending create", RequestedBy: "ops"}); err != nil {
			t.Fatalf("Cancel: %v", err)
		}
		if got := env.segment(seg.ID); got.State != "voided" || got.Ended == nil {
			t.Fatalf("segment after cancel = %+v, want voided", got)
		}
		env.gh.setEnsureError(nil)
		env.clk.Advance(time.Minute)
		env.act.Kick()
		env.waitIdle()
		if calls, _ := env.gh.ensureSnapshot(); calls != 1 {
			t.Fatalf("EnsureCheckRequest calls after cancel retry = %d, want 1", calls)
		}
		env.gh.mu.Lock()
		openPRs := len(env.gh.prs)
		env.gh.mu.Unlock()
		if openPRs != 0 {
			t.Fatalf("open pull requests after cancel retry = %d, want 0", openPRs)
		}
		got := env.segment(seg.ID)
		if got.CheckPR != nil {
			t.Fatalf("voided segment check_pr = %v, want nil", *got.CheckPR)
		}
		actions = env.actions()
		if len(actions) != 1 || actions[0].Status != string(actionDone) {
			t.Fatalf("actions after cancel retry = %+v, want one done", actions)
		}
	})

	t.Run("restart reconciliation", func(t *testing.T) {
		env := newCheckLifecycleEnv(t, nil)
		env.seedTarget(nil)
		seg := env.seedSegment("train/main/restart-create", "head-restart-create", "segment", "accepted", nil, nil)
		env.gh.setEnsureError(&github.Error{Kind: github.GitHub, Status: 500, Message: "temporary failure"})
		if err := env.schedule(); err != nil {
			t.Fatalf("stageSchedule() error = %v", err)
		}
		env.waitIdle()
		if _, err := env.svc.Cancel(context.Background(), CancelRequest{ID: seg.ID, Reason: "restart", RequestedBy: "ops"}); err != nil {
			t.Fatalf("Cancel: %v", err)
		}
		env.gh.setEnsureError(nil)
		if err := env.act.ReconcilePending(context.Background()); err != nil {
			t.Fatalf("ReconcilePending: %v", err)
		}
		env.waitIdle()
		if calls, _ := env.gh.ensureSnapshot(); calls != 1 {
			t.Fatalf("EnsureCheckRequest calls after restart reconcile = %d, want 1", calls)
		}
		env.gh.mu.Lock()
		openPRs := len(env.gh.prs)
		env.gh.mu.Unlock()
		if openPRs != 0 {
			t.Fatalf("open pull requests after restart reconcile = %d, want 0", openPRs)
		}
		got := env.segment(seg.ID)
		if got.State != "voided" || got.CheckPR != nil {
			t.Fatalf("segment after restart reconcile = %+v, want voided with nil check_pr", got)
		}
		if actions := env.actions(); len(actions) != 1 || actions[0].Status != string(actionDone) {
			t.Fatalf("actions after restart reconcile = %+v, want one done", actions)
		}
	})
}

// TestCancelInFlightCreateCheckRequestClosesPR checks a check request created after cancel is closed without backfill.
func TestCancelInFlightCreateCheckRequestClosesPR(t *testing.T) {
	env := newCheckLifecycleEnv(t, nil)
	env.seedTarget(nil)
	seg := env.seedSegment("train/main/inflight-create", "head-inflight-create", "segment", "checking", nil, nil)
	var mu sync.Mutex
	var created int
	var cancelErr error
	env.gh.setEnsureHook(func(ctx context.Context, _ github.CheckRequest, ref github.CheckRequestRef) {
		_, err := env.svc.Cancel(ctx, CancelRequest{ID: seg.ID, Reason: "cancel in flight", RequestedBy: "ops"})
		mu.Lock()
		created = ref.Number
		cancelErr = err
		mu.Unlock()
	})
	id, err := env.act.Enqueue(context.Background(), env.db, env.repo, actionIntent{
		Kind:      actionKindCreateCheckRequest,
		Target:    "main",
		SegmentID: seg.ID,
		Branch:    seg.Branch,
		Base:      seg.Base,
		Head:      seg.Head,
		Title:     "check in flight",
		Body:      "body",
	})
	if err != nil {
		t.Fatalf("Enqueue create action: %v", err)
	}
	if err := env.act.ReconcilePending(context.Background()); err != nil {
		t.Fatalf("ReconcilePending: %v", err)
	}
	env.waitIdle()
	mu.Lock()
	gotCreated, gotCancelErr := created, cancelErr
	mu.Unlock()
	if gotCancelErr != nil {
		t.Fatalf("Cancel during create: %v", gotCancelErr)
	}
	if gotCreated == 0 {
		t.Fatal("EnsureCheckRequest created no pull request")
	}
	if calls, _ := env.gh.ensureSnapshot(); calls != 1 {
		t.Fatalf("EnsureCheckRequest calls = %d, want 1", calls)
	}
	closed := env.gh.closedCheckRequests()
	if len(closed) != 1 || closed[0] != gotCreated {
		t.Fatalf("closed pull requests = %v, want [%d], actions = %+v", closed, gotCreated, env.actions())
	}
	got := env.segment(seg.ID)
	if got.State != "voided" || got.Ended == nil || got.CheckPR != nil {
		t.Fatalf("segment after in-flight cancel = %+v, want voided with nil check_pr", got)
	}
	actions := env.actions()
	if len(actions) != 2 {
		t.Fatalf("actions after in-flight cancel = %+v, want create and close", actions)
	}
	if actions[0].ID != id || actions[0].Kind != actionKindCreateCheckRequest || actions[0].Status != string(actionDone) {
		t.Fatalf("create action after in-flight cancel = %+v, want done", actions[0])
	}
	if actions[1].Kind != actionKindCloseCheckRequest || actions[1].Status != string(actionDone) {
		t.Fatalf("close action after in-flight cancel = %+v, want done", actions[1])
	}
}

// TestCloseCheckRequestSkipsActiveSegmentClaim checks a closure leaves a pull
// request claimed by an unfinished checking segment untouched.
func TestCloseCheckRequestSkipsActiveSegmentClaim(t *testing.T) {
	cases := []struct {
		name         string
		activeBranch string
		activeHead   string
		activePR     int
		closeBranch  string
		closeHead    string
	}{
		{
			name: "check pr claimed", activeBranch: "train/main/reused", activeHead: "head-reused",
			activePR: 77, closeBranch: "train/main/old", closeHead: "head-old",
		},
		{
			name: "same branch and head", activeBranch: "train/main/old", activeHead: "head-old",
			closeBranch: "train/main/old", closeHead: "head-old",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			env := newCheckLifecycleEnv(t, nil)
			env.seedTarget(nil)
			var activePR *int
			if tc.activePR > 0 {
				number := tc.activePR
				activePR = &number
			}
			env.seedSegment(tc.activeBranch, tc.activeHead, "segment", "checking", activePR, nil)
			id, err := env.act.Enqueue(context.Background(), env.db, env.repo, actionIntent{
				Kind: actionKindCloseCheckRequest, Target: "main", Number: 77,
				Branch: tc.closeBranch, Head: tc.closeHead,
			})
			if err != nil {
				t.Fatalf("Enqueue close action: %v", err)
			}
			if err := env.act.ReconcilePending(context.Background()); err != nil {
				t.Fatalf("ReconcilePending: %v", err)
			}
			env.waitIdle()
			if closed := env.gh.closedCheckRequests(); len(closed) != 0 {
				t.Fatalf("closed pull requests = %v, want none", closed)
			}
			actions := env.actions()
			if len(actions) != 1 || actions[0].ID != id || actions[0].Status != string(actionDone) {
				t.Fatalf("actions = %+v, want the close action done", actions)
			}
		})
	}
}

// TestFinalizeCreatedCheckRequestSkipsActiveCheckPR checks a late create result
// does not enqueue a close for a PR already used by another checking segment.
func TestFinalizeCreatedCheckRequestSkipsActiveCheckPR(t *testing.T) {
	env := newCheckLifecycleEnv(t, nil)
	env.seedTarget(nil)
	ended := env.now
	old := env.seedSegment("train/main/old", "head-old", "segment", "voided", nil, func(seg *segmentRow) {
		seg.Ended = &ended
	})
	number := 88
	env.seedSegment("train/main/reused", "head-reused", "segment", "checking", &number, nil)
	if err := finalizeCreatedCheckRequest(context.Background(), env.svc, env.arb, "main", actionIntent{
		Kind: actionKindCreateCheckRequest, Target: "main", SegmentID: old.ID,
		Branch: old.Branch, Head: old.Head,
	}, number); err != nil {
		t.Fatalf("finalizeCreatedCheckRequest: %v", err)
	}
	if actions := env.actions(); len(actions) != 0 {
		t.Fatalf("actions = %+v, want no close action for an in-use pull request", actions)
	}
}

// TestStartCheckRechecksTargetPauseAcrossTargets checks a cross-target admission releases when the queued target became paused.
func TestStartCheckRechecksTargetPauseAcrossTargets(t *testing.T) {
	env := newCheckLifecycleEnv(t, nil)
	mainTarget := env.seedTarget(nil)
	segA := env.seedSegment("train/main/cross-paused", "head-cross-a", "segment", "accepted", nil, nil)
	otherTarget := targetRow{
		Repo:           env.repo,
		Target:         "integ/b",
		TargetHead:     "target-b",
		NextBase:       "next-b",
		LastLandedHead: "target-b",
		ObservedAt:     supportTimePtr(env.now),
		Updated:        env.now,
	}
	if err := env.st.createTarget(env.db, otherTarget); err != nil {
		t.Fatalf("creating second target: %v", err)
	}
	segB := segmentRow{
		Repo:        env.repo,
		Target:      "integ/b",
		Branch:      "train/integ/b/cross",
		Kind:        "segment",
		Base:        "base-b",
		Head:        "head-cross-b",
		RequestedBy: "tester",
		State:       "accepted",
		AcceptedAt:  env.now.Add(time.Second),
	}
	if err := env.st.insertSegment(env.db, &segB); err != nil {
		t.Fatalf("inserting second target segment: %v", err)
	}
	env.arb.Submit(segmentCandidate{Target: mainTarget.Target, SegmentID: int(segA.ID), Kind: segA.Kind, AcceptedAt: segA.AcceptedAt})
	mainTarget.Paused = true
	mainTarget.PausedSince = supportTimePtr(env.now)
	mainTarget.PausedReason = "maintenance"
	if err := env.st.updateTarget(env.db, mainTarget); err != nil {
		t.Fatalf("pausing main target: %v", err)
	}
	actorB, err := env.svc.ensureActor("integ/b")
	if err != nil {
		t.Fatalf("ensuring second actor: %v", err)
	}
	stB := &tickState{Target: otherTarget, At: env.now, ObservedAt: env.now}
	if err := stageSchedule(context.Background(), env.svc, env.arb, env.act, actorB, stB, env.now); err != nil {
		t.Fatalf("stageSchedule() error = %v", err)
	}
	env.waitIdle()
	gotA := env.segment(segA.ID)
	if gotA.State != "accepted" || gotA.CheckPR != nil {
		t.Fatalf("paused target segment = %+v, want accepted with nil check_pr", gotA)
	}
	gotB := env.segment(segB.ID)
	if gotB.State != "checking" || gotB.CheckPR == nil || *gotB.CheckPR != 101 {
		t.Fatalf("second target segment = %+v, want checking with check_pr 101", gotB)
	}
	actions := env.actions()
	if len(actions) != 1 {
		t.Fatalf("actions = %+v, want one create action for second target", actions)
	}
	var intent actionIntent
	decodeCheckLifecycleJSON(t, actions[0].Intent, &intent)
	if intent.Target != "integ/b" || intent.SegmentID != segB.ID {
		t.Fatalf("create action intent = %+v, want target integ/b segment %d", intent, segB.ID)
	}
	if calls, _ := env.gh.ensureSnapshot(); calls != 1 {
		t.Fatalf("EnsureCheckRequest calls = %d, want 1", calls)
	}
	env.arb.mu.Lock()
	defer env.arb.mu.Unlock()
	for key := range env.arb.reservations {
		if key.Target == mainTarget.Target && key.SegmentID == int(segA.ID) {
			t.Fatalf("paused target reservation %+v was not released", key)
		}
	}
}

// TestPollChecksCollectsOnlyRequiredFailedJobs checks failure evidence ignores non-required failed jobs in the run.
func TestPollChecksCollectsOnlyRequiredFailedJobs(t *testing.T) {
	repo := newTestGitRepo(t)
	base := repo.Commit("base", map[string]string{"base.txt": "base\n"})
	head := repo.Commit("head", map[string]string{"change.txt": "change\n"})
	env := newCheckLifecycleEnv(t, nil)
	env.svc.repoRoot = repo.Dir()
	env.seedTarget(nil)
	pr := 110
	seg := env.seedSegment("train/main/required-jobs", head, "segment", "checking", &pr, func(row *segmentRow) {
		row.Base = base
		row.Head = head
	})
	env.requireChecks(github.RequiredCheck{Context: "unit", AppID: 9})
	started := supportTestTime.Add(-2 * time.Minute)
	ended := supportTestTime.Add(-time.Minute)
	env.gh.setCheckRuns(seg.Head, github.CheckRun{
		ID: 6101, Name: "unit", AppID: 9, Status: "completed", Conclusion: "failure",
		CheckSuiteID: 8100, HeadSHA: seg.Head, StartedAt: started, CompletedAt: ended,
	})
	run := github.WorkflowRun{
		ID: 9100, Name: "ci", Event: "pull_request", Status: "completed", Conclusion: "failure", HeadSHA: seg.Head,
		CheckSuiteID: 8100, RunAttempt: 1, StartedAt: started, UpdatedAt: ended,
		URL: "https://example.test/runs/9100", PullRequests: []int{pr},
	}
	env.gh.setWorkflowRuns(run)
	env.gh.setJobs(run.ID,
		github.Job{ID: 8101, RunID: run.ID, Name: "extra", Status: "completed", Conclusion: "failure"},
		github.Job{ID: 8102, RunID: run.ID, Name: "unit", Status: "completed", Conclusion: "failure"},
	)
	var extraLog strings.Builder
	for i := 0; i < evidenceMaxTests; i++ {
		fmt.Fprintf(&extraLog, "--- FAIL: TestExtra%02d\n", i)
	}
	env.gh.setJobLog(8101, extraLog.String())
	env.gh.setJobLog(8102, "--- FAIL: TestUnit\n")
	if err := env.pollChecks(); err != nil {
		t.Fatalf("stagePollChecks() error = %v", err)
	}
	if got := env.segment(seg.ID); got.State != "failed" {
		t.Fatalf("segment state = %q, want failed", got.State)
	}
	runs := env.allRuns()
	if len(runs) != 1 {
		t.Fatalf("runs len = %d, want 1", len(runs))
	}
	if runs[0].FailedJobs != `["unit"]` || runs[0].FailedTests != `["TestUnit"]` {
		t.Fatalf("stored failed jobs/tests = %s/%s, want [\"unit\"]/[\"TestUnit\"]", runs[0].FailedJobs, runs[0].FailedTests)
	}
	events := env.events()
	if types := checkLifecycleEventTypes(events); !checkLifecycleEqualStrings(types, []string{"run_started", "run_finished", "segment_failed"}) {
		t.Fatalf("event types = %v, want run_started, run_finished, segment_failed", types)
	}
	if !checkLifecycleEqualStrings(events[1].FailedJobs, []string{"unit"}) || !checkLifecycleEqualStrings(events[1].FailedTests, []string{"TestUnit"}) {
		t.Fatalf("run_finished failed jobs/tests = %v/%v, want [unit]/[TestUnit]", events[1].FailedJobs, events[1].FailedTests)
	}
}

// TestStartCheckRechecksTargetPauseAfterAdmission checks startCheck leaves a paused target segment accepted and releases its reservation.
func TestStartCheckRechecksTargetPauseAfterAdmission(t *testing.T) {
	limit := 1
	env := newCheckLifecycleEnv(t, func(cfg *Config, _ *checkLifecycleFakeGitHub) {
		cfg.MaxConcurrentJobs = &limit
	})
	target := env.seedTarget(nil)
	seg := env.seedSegment("train/main/pause-after-admit", "head-pause-after-admit", "segment", "accepted", nil, nil)
	env.arb.Submit(segmentCandidate{
		Target:     target.Target,
		SegmentID:  int(seg.ID),
		Kind:       seg.Kind,
		AcceptedAt: seg.AcceptedAt,
	})
	admissions := env.arb.Admit(env.now)
	if len(admissions) != 1 || !admissions[0].Granted || admissions[0].Target != target.Target || admissions[0].SegmentID != int(seg.ID) {
		t.Fatalf("admissions = %+v, want one granted admission for segment %d", admissions, seg.ID)
	}
	if count := env.arbiterReservationCount(); count == 0 {
		t.Fatalf("reservations = %d, want reservation before pause", count)
	}
	target.Paused = true
	target.PausedSince = supportTimePtr(env.now)
	target.PausedReason = "maintenance"
	if err := env.st.updateTarget(env.db, target); err != nil {
		t.Fatalf("pausing target: %v", err)
	}
	if err := startCheck(context.Background(), env.svc, env.arb, env.act, env.actor, admissions[0], env.now); err != nil {
		t.Fatalf("startCheck() error = %v", err)
	}
	env.waitIdle()
	got := env.segment(seg.ID)
	if got.State != "accepted" || got.CheckPR != nil {
		t.Fatalf("segment after paused startCheck = state %q check_pr %v, want accepted/nil", got.State, got.CheckPR)
	}
	if actions := env.actions(); len(actions) != 0 {
		t.Fatalf("actions = %+v, want none", actions)
	}
	if calls, _ := env.gh.ensureSnapshot(); calls != 0 {
		t.Fatalf("EnsureCheckRequest calls = %d, want 0", calls)
	}
	if count := env.arbiterReservationCount(); count != 0 {
		t.Fatalf("reservations = %d, want 0 after paused target recheck", count)
	}
}

// TestCreateCheckRequestFinalizeFailurePreservesPRIdentity checks a created check-request PR survives finalize failure and is closed after cancel.
func TestCreateCheckRequestFinalizeFailurePreservesPRIdentity(t *testing.T) {
	for _, tc := range []struct {
		name      string
		reconcile bool
	}{
		{name: "retry after cancel", reconcile: false},
		{name: "restart reconciliation", reconcile: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			env := newCheckLifecycleEnv(t, nil)
			env.seedTarget(nil)
			seg := env.seedSegment("train/main/finalize-fail", "head-finalize-fail", "segment", "accepted", nil, nil)
			if err := env.db.Exec(`CREATE TRIGGER fail_finalize_check_pr BEFORE UPDATE ON segments
WHEN OLD.check_pr IS NULL AND NEW.check_pr IS NOT NULL
BEGIN
  SELECT RAISE(ABORT, 'injected finalize failure');
END`).Error; err != nil {
				t.Fatalf("creating failure trigger: %v", err)
			}
			if err := env.schedule(); err != nil {
				t.Fatalf("stageSchedule() error = %v", err)
			}
			env.waitIdle()
			actions := env.actions()
			if len(actions) != 1 || actions[0].Status != string(actionPending) {
				t.Fatalf("actions after finalize failure = %+v, want one pending", actions)
			}
			if res := decodeCheckLifecycleResult(t, actions[0].Result); res.Number != 101 || res.URL == "" || res.HeadSHA != seg.Head {
				t.Errorf("pending create result = %+v, want preserved PR 101", res)
			}
			if _, err := env.svc.Cancel(context.Background(), CancelRequest{ID: seg.ID, Reason: "cancel after finalize failure", RequestedBy: "ops"}); err != nil {
				t.Fatalf("Cancel: %v", err)
			}
			if err := env.db.Exec("DROP TRIGGER fail_finalize_check_pr").Error; err != nil {
				t.Fatalf("dropping failure trigger: %v", err)
			}
			if tc.reconcile {
				if err := env.act.ReconcilePending(context.Background()); err != nil {
					t.Fatalf("ReconcilePending: %v", err)
				}
			} else {
				env.clk.Advance(time.Minute)
				env.act.Kick()
			}
			env.waitIdle()
			if calls, _ := env.gh.ensureSnapshot(); calls != 1 {
				t.Errorf("EnsureCheckRequest calls after recovery = %d, want 1", calls)
			}
			if closed := env.gh.closedCheckRequests(); len(closed) != 1 || closed[0] != 101 {
				t.Errorf("closed check requests = %v, want [101]", closed)
			}
			env.gh.mu.Lock()
			openPRs := len(env.gh.prs)
			env.gh.mu.Unlock()
			if openPRs != 0 {
				t.Errorf("open pull requests after recovery = %d, want 0", openPRs)
			}
			got := env.segment(seg.ID)
			if got.State != "voided" || got.Ended == nil || got.CheckPR != nil {
				t.Errorf("segment after recovery = %+v, want voided with nil check_pr", got)
			}
			actions = env.actions()
			if len(actions) != 2 {
				t.Fatalf("actions after recovery = %+v, want create and close", actions)
			}
			if actions[0].Kind != actionKindCreateCheckRequest || actions[0].Status != string(actionDone) {
				t.Errorf("create action after recovery = %+v, want done", actions[0])
			}
			if actions[1].Kind != actionKindCloseCheckRequest || actions[1].Status != string(actionDone) {
				t.Errorf("close action after recovery = %+v, want done", actions[1])
			}
		})
	}
}

// TestCreateCheckRequestReplayAfterTerminalWriteFailureDoesNotDuplicateCloseAction checks replaying a created check request after its terminal write fails reuses the close action.
func TestCreateCheckRequestReplayAfterTerminalWriteFailureDoesNotDuplicateCloseAction(t *testing.T) {
	env := newCheckLifecycleEnv(t, nil)
	env.svc.pendingActionHook = &recordingVoidHooks{}
	env.seedTarget(nil)
	seg := env.seedSegment("train/main/replay-close", "head-replay-close", "segment", "checking", nil, nil)
	if err := env.db.Exec(`CREATE TRIGGER fail_create_terminal BEFORE UPDATE ON actions
WHEN OLD.kind = 'create_check_request' AND OLD.status = 'pending' AND NEW.status = 'done'
BEGIN
  SELECT RAISE(ABORT, 'injected terminal write failure');
END`).Error; err != nil {
		t.Fatalf("creating terminal failure trigger: %v", err)
	}
	var mu sync.Mutex
	var cancelErr error
	env.gh.setEnsureHook(func(ctx context.Context, _ github.CheckRequest, _ github.CheckRequestRef) {
		_, err := env.svc.Cancel(ctx, CancelRequest{ID: seg.ID, Reason: "cancel in flight", RequestedBy: "ops"})
		mu.Lock()
		cancelErr = err
		mu.Unlock()
	})
	if _, err := env.act.Enqueue(context.Background(), env.db, env.repo, actionIntent{
		Kind:      actionKindCreateCheckRequest,
		Target:    "main",
		SegmentID: seg.ID,
		Branch:    seg.Branch,
		Base:      seg.Base,
		Head:      seg.Head,
		Title:     "check replay",
		Body:      "body",
	}); err != nil {
		t.Fatalf("Enqueue create action: %v", err)
	}
	env.act.Kick()
	env.waitIdle()
	mu.Lock()
	gotCancelErr := cancelErr
	mu.Unlock()
	if gotCancelErr != nil {
		t.Fatalf("Cancel during create: %v", gotCancelErr)
	}
	actions := env.actions()
	if len(actions) != 2 {
		t.Fatalf("actions after terminal failure = %+v, want pending create and one close", actions)
	}
	if actions[0].Kind != actionKindCreateCheckRequest || actions[0].Status != string(actionPending) {
		t.Fatalf("create action after terminal failure = %+v, want pending", actions[0])
	}
	if res := decodeCheckLifecycleResult(t, actions[0].Result); res.Number != 101 {
		t.Fatalf("pending create result = %+v, want PR 101", res)
	}
	if actions[1].Kind != actionKindCloseCheckRequest {
		t.Fatalf("second action = %+v, want close_check_request", actions[1])
	}
	if err := env.db.Exec("DROP TRIGGER fail_create_terminal").Error; err != nil {
		t.Fatalf("dropping terminal failure trigger: %v", err)
	}
	env.clk.Advance(time.Minute)
	env.act.Kick()
	env.waitIdle()
	if calls, _ := env.gh.ensureSnapshot(); calls != 1 {
		t.Fatalf("EnsureCheckRequest calls = %d, want 1", calls)
	}
	closed := env.gh.closedCheckRequests()
	if len(closed) != 1 || closed[0] != 101 {
		t.Fatalf("CloseCheckRequest calls = %v, want [101]", closed)
	}
	var closeRows int
	for _, row := range env.actions() {
		if row.Kind == actionKindCloseCheckRequest {
			closeRows++
			if row.Status != string(actionDone) {
				t.Errorf("close action status = %q, want done", row.Status)
			}
		}
	}
	if closeRows != 1 {
		t.Fatalf("close_check_request actions = %d, want 1", closeRows)
	}
	got := env.segment(seg.ID)
	if got.State != "voided" || got.Ended == nil || got.CheckPR != nil {
		t.Fatalf("segment after replay = %+v, want voided with nil check_pr", got)
	}
}

// TestCrossTargetDispatchConcurrentTicksDoNotDeadlock checks concurrent ticks dispatching admissions to each other's targets complete and start checks.
func TestCrossTargetDispatchConcurrentTicksDoNotDeadlock(t *testing.T) {
	limit := 2
	env := newCheckLifecycleEnv(t, func(cfg *Config, _ *checkLifecycleFakeGitHub) {
		cfg.MaxConcurrentJobs = &limit
	})
	env.svc.tickExtension = &pipelineDeps{
		svc:            env.svc,
		arb:            env.arb,
		act:            env.act,
		repoRoot:       env.svc.repoRoot,
		failureTimeout: env.svc.cfg.FailureTimeout,
	}
	mainTarget := env.seedTarget(nil)
	targetB := targetRow{
		Repo:           env.repo,
		Target:         "integ/b",
		TargetHead:     "target-b",
		NextBase:       "next-b",
		LastLandedHead: "target-b",
		Paused:         true,
		PausedSince:    supportTimePtr(env.now),
		PausedReason:   "maintenance",
		ObservedAt:     supportTimePtr(env.now),
		Updated:        env.now,
	}
	if err := env.st.createTarget(env.db, targetB); err != nil {
		t.Fatalf("creating second target: %v", err)
	}
	actorB, err := env.svc.ensureActor(targetB.Target)
	if err != nil {
		t.Fatalf("creating second actor: %v", err)
	}
	segA := env.seedSegment("train/main/deadlock-a", "head-deadlock-a", "segment", "accepted", nil, func(row *segmentRow) {
		row.AcceptedAt = env.now.Add(-2 * time.Minute)
	})
	segB := segmentRow{
		Repo:        env.repo,
		Target:      targetB.Target,
		Branch:      "train/integ/b/deadlock-b",
		Kind:        "segment",
		Base:        "base-deadlock-b",
		Head:        "head-deadlock-b",
		RequestedBy: "tester",
		State:       "accepted",
		AcceptedAt:  env.now.Add(-time.Minute),
	}
	if err := env.st.insertSegment(env.db, &segB); err != nil {
		t.Fatalf("inserting second target segment: %v", err)
	}
	env.gh.setBranch(mainTarget.Target, mainTarget.TargetHead)
	env.gh.setBranch(targetB.Target, targetB.TargetHead)
	env.gh.setBranch(segA.Branch, segA.Head)
	env.gh.setBranch(segB.Branch, segB.Head)

	blocked := make(chan struct{})
	release := make(chan struct{})
	var hookMu sync.Mutex
	blockedMain := false
	env.gh.setBranchHook(func(ctx context.Context, branch string) (string, error, bool) {
		if branch != mainTarget.Target {
			return "", nil, false
		}
		hookMu.Lock()
		first := !blockedMain
		if first {
			blockedMain = true
		}
		hookMu.Unlock()
		if !first {
			return "", nil, false
		}
		close(blocked)
		select {
		case <-release:
			return "", nil, false
		case <-ctx.Done():
			return "", ctx.Err(), true
		}
	})

	ctxA, cancelA := context.WithTimeout(context.Background(), testHangTimeout)
	defer cancelA()
	resA := make(chan error, 1)
	go func() { resA <- env.svc.TickNow(ctxA, mainTarget.Target) }()
	select {
	case <-blocked:
	case <-ctxA.Done():
		t.Fatal("timed out waiting for main tick to block")
	}

	rowB, found, err := env.st.targetByKey(env.db, env.repo, targetB.Target)
	if err != nil || !found {
		t.Fatalf("loading second target: found=%v err=%v", found, err)
	}
	rowB.Paused = false
	rowB.PausedSince = nil
	rowB.PausedReason = ""
	if err := env.st.updateTarget(env.db, rowB); err != nil {
		t.Fatalf("resuming second target: %v", err)
	}

	ctxB, cancelB := context.WithTimeout(context.Background(), testHangTimeout)
	defer cancelB()
	resB := make(chan error, 1)
	go func() { resB <- env.svc.TickNow(ctxB, targetB.Target) }()
	var errB error
	select {
	case errB = <-resB:
		if errB != nil {
			t.Fatalf("second target tick: %v", errB)
		}
	case <-time.After(tickReadWait):
		t.Fatal("second target tick did not finish while the first target's tick was blocked")
	}
	deadline := time.Now().Add(tickReadWait)
	for env.segment(segA.ID).State != "checking" {
		if time.Now().After(deadline) {
			t.Fatalf("first target segment state = %q while its tick is blocked, want checking", env.segment(segA.ID).State)
		}
		time.Sleep(time.Millisecond)
	}
	if calls := env.gh.branchHeadCallCount(mainTarget.Target); calls != 1 {
		t.Fatalf("main target BranchHead calls while blocked = %d, want 1", calls)
	}

	close(release)
	waitResult := func(target string, ch <-chan error) error {
		select {
		case err := <-ch:
			return err
		case <-time.After(testHangTimeout):
			return fmt.Errorf("tick for %s did not finish", target)
		}
	}
	errA := waitResult(mainTarget.Target, resA)
	if errA != nil {
		t.Fatalf("concurrent cross-target ticks failed: main=%v integ/b=%v", errA, errB)
	}

	waitActorIdle := func(actor *targetActor) {
		ctx, cancel := context.WithTimeout(context.Background(), testHangTimeout)
		defer cancel()
		if err := actor.run(ctx, func() error { return nil }); err != nil {
			t.Fatalf("actor %s did not become responsive: %v", actor.target, err)
		}
	}
	waitActorIdle(env.actor)
	waitActorIdle(actorB)
	env.waitIdle()
	waitActorIdle(env.actor)
	waitActorIdle(actorB)

	for _, tc := range []struct {
		name string
		id   int64
	}{
		{name: mainTarget.Target, id: segA.ID},
		{name: targetB.Target, id: segB.ID},
	} {
		got := env.segment(tc.id)
		if got.State != "checking" || got.CheckPR == nil {
			t.Errorf("%s segment after concurrent ticks = %+v, want checking with check_pr", tc.name, got)
		}
	}
	if calls, _ := env.gh.ensureSnapshot(); calls != 2 {
		t.Errorf("EnsureCheckRequest calls = %d, want 2", calls)
	}
	actions := env.actions()
	if len(actions) != 2 {
		t.Fatalf("actions = %+v, want two create actions", actions)
	}
	for _, row := range actions {
		if row.Kind != actionKindCreateCheckRequest || row.Status != string(actionDone) {
			t.Errorf("action row = %+v, want done create_check_request", row)
		}
	}
}

// TestCheckScheduleReconcilesExpiredReservations checks expired reservations are restored for active checking segments and released otherwise.
func TestCheckScheduleReconcilesExpiredReservations(t *testing.T) {
	limit := 1
	poll := 2 * time.Second
	expiredAt := supportTestTime.Add(3*poll + time.Second)
	setup := func(t *testing.T) *checkLifecycleEnv {
		t.Helper()
		env := newCheckLifecycleEnv(t, func(cfg *Config, _ *checkLifecycleFakeGitHub) {
			cfg.MaxConcurrentJobs = &limit
			cfg.PollInterval = poll
		})
		env.seedTarget(nil)
		return env
	}
	expireHosted := func(t *testing.T, env *checkLifecycleEnv, segmentID int) {
		t.Helper()
		env.arb.Submit(segmentCandidate{
			Target:     "main",
			SegmentID:  segmentID,
			Kind:       "segment",
			AcceptedAt: env.now,
			Pools:      map[string]int{arbiterHostedPool: 1},
		})
		results := env.arb.Admit(env.now)
		if len(results) != 1 || !results[0].Granted {
			t.Fatalf("Admit() = %+v; want one grant", results)
		}
		if expired := env.arb.ExpirePending(expiredAt, poll); len(expired) != 1 || expired[0].SegmentID != segmentID {
			t.Fatalf("ExpirePending() = %+v; want segment %d", expired, segmentID)
		}
	}

	t.Run("active checking restores and refreshes window", func(t *testing.T) {
		env := setup(t)
		seg := env.seedSegment("train/main/checking-restore", "head-restore", "segment", "checking", nil, nil)
		expireHosted(t, env, int(seg.ID))
		if reservation, ok := arbiterTestReservation(env.arb, "main", int(seg.ID), arbiterHostedPool); !ok || reservation.State != arbiterPendingState {
			t.Fatalf("expired reservation before reconcile = %+v ok=%v; want pending retained", reservation, ok)
		}
		env.now = expiredAt
		env.clk.Advance(expiredAt.Sub(env.clk.Now()))
		if err := env.schedule(); err != nil {
			t.Fatalf("stageSchedule() error = %v", err)
		}
		reservation, ok := arbiterTestReservation(env.arb, "main", int(seg.ID), arbiterHostedPool)
		if !ok || reservation.State != arbiterPendingState || !reservation.CreatedAt.Equal(expiredAt) {
			t.Fatalf("reservation after reconcile = %+v ok=%v; want pending with refreshed CreatedAt %v", reservation, ok, expiredAt)
		}
		view := env.arb.ResourceView()[arbiterHostedPool]
		if view.Pending != 1 || view.Available == nil || *view.Available != 0 {
			t.Fatalf("hosted view after reconcile = %+v; want pending=1 available=0", view)
		}
		if expired := env.arb.ExpirePending(expiredAt.Add(3*poll), poll); len(expired) != 0 {
			t.Fatalf("ExpirePending after refresh = %+v; want none within refreshed window", expired)
		}
	})

	t.Run("refresh samples clock after slow tick", func(t *testing.T) {
		env := setup(t)
		seg := env.seedSegment("train/main/checking-slow-tick", "head-slow-tick", "segment", "checking", nil, nil)
		expireHosted(t, env, int(seg.ID))
		reconcileAt := expiredAt.Add(5 * time.Second)
		env.now = expiredAt
		env.clk.Advance(reconcileAt.Sub(env.clk.Now()))
		if err := env.schedule(); err != nil {
			t.Fatalf("stageSchedule() error = %v", err)
		}
		reservation, ok := arbiterTestReservation(env.arb, "main", int(seg.ID), arbiterHostedPool)
		if !ok || reservation.State != arbiterPendingState || !reservation.CreatedAt.Equal(reconcileAt) {
			t.Fatalf("reservation after slow tick = %+v ok=%v; want pending refreshed at %v", reservation, ok, reconcileAt)
		}
	})

	t.Run("multiple expired candidates reconcile in one tick", func(t *testing.T) {
		maxTwo := 2
		env := newCheckLifecycleEnv(t, func(cfg *Config, _ *checkLifecycleFakeGitHub) {
			cfg.MaxConcurrentJobs = &maxTwo
			cfg.PollInterval = poll
		})
		env.seedTarget(nil)
		active := env.seedSegment("train/main/multi-active", "head-multi-active", "segment", "checking", nil, nil)
		terminal := env.seedSegment("train/main/multi-terminal", "head-multi-terminal", "segment", "checking", nil, nil)
		for _, seg := range []segmentRow{active, terminal} {
			env.arb.Submit(segmentCandidate{
				Target:     "main",
				SegmentID:  int(seg.ID),
				Kind:       seg.Kind,
				AcceptedAt: seg.AcceptedAt,
				Pools:      map[string]int{arbiterHostedPool: 1},
			})
		}
		if results := env.arb.Admit(env.now); len(results) != 2 || !results[0].Granted || !results[1].Granted {
			t.Fatalf("Admit() = %+v; want two grants", results)
		}
		if expired := env.arb.ExpirePending(expiredAt, poll); len(expired) != 2 {
			t.Fatalf("ExpirePending() = %+v; want two candidates", expired)
		}
		row := env.segment(terminal.ID)
		row.State = "passed"
		if err := env.st.updateSegment(env.db, row); err != nil {
			t.Fatalf("updating terminal segment: %v", err)
		}
		env.now = expiredAt
		env.clk.Advance(expiredAt.Sub(env.clk.Now()))
		if err := env.schedule(); err != nil {
			t.Fatalf("stageSchedule() error = %v", err)
		}
		activeReservation, ok := arbiterTestReservation(env.arb, "main", int(active.ID), arbiterHostedPool)
		if !ok || activeReservation.State != arbiterPendingState || !activeReservation.CreatedAt.Equal(expiredAt) {
			t.Fatalf("active reservation after reconcile = %+v ok=%v; want pending refreshed at %v", activeReservation, ok, expiredAt)
		}
		if terminalReservation, ok := arbiterTestReservation(env.arb, "main", int(terminal.ID), arbiterHostedPool); ok {
			t.Fatalf("terminal reservation after reconcile = %+v; want released", terminalReservation)
		}
		if count := env.arbiterReservationCount(); count != 1 {
			t.Fatalf("arbiter reservations after reconcile = %d; want 1", count)
		}
		view := env.arb.ResourceView()[arbiterHostedPool]
		if view.Pending != 1 || view.Available == nil || *view.Available != 1 {
			t.Fatalf("hosted view after multi-candidate reconcile = %+v; want pending=1 available=1", view)
		}
	})

	for _, state := range []string{"passed", "failed", "voided"} {
		t.Run("non-checking "+state+" releases", func(t *testing.T) {
			env := setup(t)
			seg := env.seedSegment("train/main/terminal-"+state, "head-terminal-"+state, "segment", "checking", nil, nil)
			expireHosted(t, env, int(seg.ID))
			row := env.segment(seg.ID)
			row.State = state
			if state == "voided" {
				ended := expiredAt
				row.Ended = &ended
			}
			if err := env.st.updateSegment(env.db, row); err != nil {
				t.Fatalf("updating segment: %v", err)
			}
			env.now = expiredAt
			if err := env.schedule(); err != nil {
				t.Fatalf("stageSchedule() error = %v", err)
			}
			if count := env.arbiterReservationCount(); count != 0 {
				t.Fatalf("arbiter reservations after %s = %d; want 0", state, count)
			}
			view := env.arb.ResourceView()[arbiterHostedPool]
			if view.Pending != 0 || view.Available == nil || *view.Available != 1 {
				t.Fatalf("hosted view after %s = %+v; want pending=0 available=1", state, view)
			}
		})
	}

	t.Run("missing segment releases", func(t *testing.T) {
		env := setup(t)
		expireHosted(t, env, 4242)
		env.now = expiredAt
		if err := env.schedule(); err != nil {
			t.Fatalf("stageSchedule() error = %v", err)
		}
		if count := env.arbiterReservationCount(); count != 0 {
			t.Fatalf("arbiter reservations after missing segment = %d; want 0", count)
		}
	})

	t.Run("concurrent revert release is not rebuilt and next schedule re-admits", func(t *testing.T) {
		env := setup(t)
		seg := env.seedSegment("train/main/revert-release-race", "head-revert-release-race", "segment", "checking", nil, nil)
		expireHosted(t, env, int(seg.ID))
		candidates := env.arb.ExpiredCandidates("main")
		if len(candidates) != 1 || candidates[0].SegmentID != int(seg.ID) {
			t.Fatalf("ExpiredCandidates() = %+v; want segment %d", candidates, seg.ID)
		}
		if err := revertCheckStart(context.Background(), env.svc, env.arb, "main", seg.ID); err != nil {
			t.Fatalf("revertCheckStart() error = %v", err)
		}
		if got := env.segment(seg.ID); got.State != "accepted" {
			t.Fatalf("segment after revert = %q; want accepted", got.State)
		}
		if count := env.arbiterReservationCount(); count != 0 {
			t.Fatalf("arbiter reservations after revert = %d; want 0", count)
		}
		reconcileAt := expiredAt.Add(time.Second)
		env.now = reconcileAt
		env.clk.Advance(reconcileAt.Sub(env.clk.Now()))
		if err := env.arb.ReconcileExpired("main", candidates, env.svc.clockNow, func(segmentID int) (bool, error) {
			row := env.segment(int64(segmentID))
			return row.Ended == nil && (row.State == "checking" || row.State == "accepted"), nil
		}); err != nil {
			t.Fatalf("ReconcileExpired() error = %v", err)
		}
		if count := env.arbiterReservationCount(); count != 0 {
			t.Fatalf("arbiter reservations after released candidate reconcile = %d; want 0", count)
		}
		if err := env.schedule(); err != nil {
			t.Fatalf("next stageSchedule() error = %v", err)
		}
		env.waitIdle()
		if reservation, ok := arbiterTestReservation(env.arb, "main", int(seg.ID), arbiterHostedPool); !ok || reservation.Expired {
			t.Fatalf("reservation after next schedule = %+v ok=%v; want pending unexpired", reservation, ok)
		}
		if got := env.segment(seg.ID); got.State != "checking" {
			t.Fatalf("segment after next schedule = %q; want checking", got.State)
		}
	})
}

// pipelineGatedEnsureCheckRequest blocks the first EnsureCheckRequest call until released.
type pipelineGatedEnsureCheckRequest struct {
	*checkLifecycleFakeGitHub
	mu         sync.Mutex
	calls      int
	blockFirst bool
	started    chan struct{}
	release    chan struct{}
	firstErr   error
}

func newPipelineGatedEnsureCheckRequest(base *checkLifecycleFakeGitHub) *pipelineGatedEnsureCheckRequest {
	return &pipelineGatedEnsureCheckRequest{
		checkLifecycleFakeGitHub: base,
		blockFirst:               true,
		started:                  make(chan struct{}, 1),
		release:                  make(chan struct{}),
	}
}

func (g *pipelineGatedEnsureCheckRequest) EnsureCheckRequest(ctx context.Context, req github.CheckRequest) (github.CheckRequestRef, error) {
	g.mu.Lock()
	g.calls++
	call := g.calls
	block := g.blockFirst && call == 1
	err := g.firstErr
	g.mu.Unlock()
	if block {
		select {
		case g.started <- struct{}{}:
		default:
		}
		select {
		case <-g.release:
		case <-ctx.Done():
			return github.CheckRequestRef{}, ctx.Err()
		}
	}
	if err != nil {
		return github.CheckRequestRef{}, err
	}
	return g.checkLifecycleFakeGitHub.EnsureCheckRequest(ctx, req)
}

func (g *pipelineGatedEnsureCheckRequest) callCount() int {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.calls
}

// TestCheckLifecyclePendingExpiryBlockedCreate checks a blocked create keeps checking occupancy and the next segment waits until the first completes.
func TestCheckLifecyclePendingExpiryBlockedCreate(t *testing.T) {
	limit := 1
	poll := 2 * time.Second
	env := newCheckLifecycleEnv(t, func(cfg *Config, _ *checkLifecycleFakeGitHub) {
		cfg.MaxConcurrentJobs = &limit
		cfg.PollInterval = poll
	})
	gate := newPipelineGatedEnsureCheckRequest(env.gh)
	t.Cleanup(func() {
		gate.mu.Lock()
		select {
		case <-gate.release:
		default:
			close(gate.release)
		}
		gate.mu.Unlock()
	})
	env.svc.githubClient = gate
	env.svc.tickExtension = &pipelineDeps{
		svc:            env.svc,
		arb:            env.arb,
		act:            env.act,
		repoRoot:       env.svc.repoRoot,
		failureTimeout: env.svc.cfg.FailureTimeout,
	}
	env.requireChecks(github.RequiredCheck{Context: "unit", AppID: 1})
	env.seedTarget(nil)
	env.gh.setBranch("main", "target-head")
	first := env.seedSegment("train/main/blocked-first", "head-blocked-first", "segment", "accepted", nil, func(row *segmentRow) {
		row.AcceptedAt = env.now.Add(-2 * time.Minute)
	})
	second := env.seedSegment("train/main/blocked-second", "head-blocked-second", "segment", "accepted", nil, func(row *segmentRow) {
		row.AcceptedAt = env.now.Add(-time.Minute)
	})
	env.gh.setBranch(first.Branch, first.Head)
	env.gh.setBranch(second.Branch, second.Head)

	if err := env.schedule(); err != nil {
		t.Fatalf("initial stageSchedule() error = %v", err)
	}
	select {
	case <-gate.started:
	case <-time.After(testHangTimeout):
		t.Fatal("timed out waiting for blocked EnsureCheckRequest")
	}
	if got := env.segment(first.ID); got.State != "checking" || got.CheckPR != nil {
		t.Fatalf("first segment before expiry = %+v; want checking without check_pr", got)
	}
	if got := env.segment(second.ID); got.State != "accepted" || got.CheckPR != nil {
		t.Fatalf("second segment before expiry = %+v; want accepted", got)
	}
	if actions := env.actions(); len(actions) != 1 || actions[0].Kind != actionKindCreateCheckRequest || actions[0].Status != string(actionPending) {
		t.Fatalf("actions before expiry = %+v; want one pending create", actions)
	}

	env.clk.Advance(3*poll + time.Second)
	poller := newCapacityPoller(env.svc, env.arb)
	if err := poller.refreshOnce(context.Background()); err != nil {
		t.Fatalf("refreshOnce() error = %v", err)
	}

	if got := env.segment(first.ID); got.State != "checking" || got.CheckPR != nil {
		t.Fatalf("first segment after expiry reconcile = %+v; want checking without check_pr", got)
	}
	if got := env.segment(second.ID); got.State != "accepted" || got.CheckPR != nil {
		t.Fatalf("second segment after expiry reconcile = %+v; want accepted", got)
	}
	if calls := gate.callCount(); calls != 1 {
		t.Fatalf("EnsureCheckRequest calls after expiry reconcile = %d; want 1", calls)
	}
	if calls := env.gh.ensureCheckRequestCalls(); calls != 0 {
		t.Fatalf("completed check request creations after expiry reconcile = %d; want 0", calls)
	}
	if actions := env.actions(); len(actions) != 1 || actions[0].Kind != actionKindCreateCheckRequest {
		t.Fatalf("actions after expiry reconcile = %+v; want one create action", actions)
	}
	reservation, ok := arbiterTestReservation(env.arb, "main", int(first.ID), arbiterHostedPool)
	if !ok || reservation.State != arbiterPendingState || !reservation.CreatedAt.Equal(env.clk.Now().UTC()) {
		t.Fatalf("reservation after expiry reconcile = %+v ok=%v; want pending refreshed at %v", reservation, ok, env.clk.Now().UTC())
	}
	view := env.arb.ResourceView()[arbiterHostedPool]
	if view.Pending != 1 || view.InProgress == nil || *view.InProgress != 0 ||
		view.MaxConcurrentJobs == nil || *view.MaxConcurrentJobs != 1 ||
		view.Available == nil || *view.Available != 0 {
		t.Fatalf("hosted view after expiry reconcile = %+v; want pending=1 in_progress=0 max=1 available=0", view)
	}

	status, err := env.svc.Status(context.Background(), StatusRequest{Target: "main"})
	if err != nil {
		t.Fatalf("Status() error = %v", err)
	}
	hosted, ok := status.Resources[arbiterHostedPool]
	if !ok || hosted.Pending != 1 || hosted.InProgress == nil || *hosted.InProgress != 0 ||
		hosted.MaxConcurrentJobs == nil || *hosted.MaxConcurrentJobs != 1 ||
		hosted.Available == nil || *hosted.Available != 0 {
		t.Fatalf("status hosted resources = %+v ok=%v; want pending=1 in_progress=0 max=1 available=0", hosted, ok)
	}
	segmentsByID := make(map[int64]SegmentStatus, len(status.Segments))
	for _, item := range status.Segments {
		segmentsByID[item.SegmentID] = item
	}
	secondStatus, ok := segmentsByID[second.ID]
	if !ok || secondStatus.State != "accepted" || secondStatus.BlockedBy != "resources" ||
		secondStatus.BlockedDetail == nil || *secondStatus.BlockedDetail != "pool=hosted demand=1 available=0" {
		t.Fatalf("second status = %+v ok=%v; want accepted blocked by resources", secondStatus, ok)
	}

	close(gate.release)
	env.waitIdle()
	firstAfter := env.segment(first.ID)
	if firstAfter.State != "checking" || firstAfter.CheckPR == nil || *firstAfter.CheckPR != 101 {
		t.Fatalf("first segment after create = %+v; want checking with check_pr 101", firstAfter)
	}
	if got := env.segment(second.ID); got.State != "accepted" || got.CheckPR != nil {
		t.Fatalf("second segment after first create = %+v; want accepted", got)
	}
	if calls := env.gh.ensureCheckRequestCalls(); calls != 1 {
		t.Fatalf("EnsureCheckRequest completions after first create = %d; want 1", calls)
	}

	completedAt := env.clk.Now().UTC()
	env.now = completedAt
	env.gh.setCheckRuns(first.Head, github.CheckRun{
		ID: 501, Name: "unit", AppID: 1, Status: "completed", Conclusion: "success",
		CheckSuiteID: 700, HeadSHA: first.Head, StartedAt: completedAt.Add(-2 * time.Minute), CompletedAt: completedAt.Add(-time.Minute),
	})
	run := github.WorkflowRun{
		ID: 900, Name: "ci", Event: "pull_request", Status: "completed", Conclusion: "success",
		HeadSHA: first.Head, CheckSuiteID: 700, RunAttempt: 1,
		StartedAt: completedAt.Add(-2 * time.Minute), UpdatedAt: completedAt.Add(-time.Minute),
		URL: "https://example.test/runs/900", PullRequests: []int{*firstAfter.CheckPR},
	}
	env.gh.setWorkflowRuns(run)
	env.gh.setJobs(run.ID, github.Job{ID: 11, RunID: run.ID, Name: "unit", Status: "completed", Conclusion: "success", Labels: []string{"ubuntu-latest"}})
	if err := env.pollChecks(); err != nil {
		t.Fatalf("stagePollChecks() error = %v", err)
	}
	if got := env.segment(first.ID); got.State != "passed" {
		t.Fatalf("first segment after passing checks = %q; want passed", got.State)
	}
	if count := env.arbiterReservationCount(); count != 0 {
		t.Fatalf("arbiter reservations after first pass = %d; want 0", count)
	}

	if err := env.schedule(); err != nil {
		t.Fatalf("stageSchedule() after first pass error = %v", err)
	}
	env.waitIdle()
	secondAfter := env.segment(second.ID)
	if secondAfter.State != "checking" || secondAfter.CheckPR == nil || *secondAfter.CheckPR != 102 {
		t.Fatalf("second segment after first pass = %+v; want checking with check_pr 102", secondAfter)
	}
	if calls := env.gh.ensureCheckRequestCalls(); calls != 2 {
		t.Fatalf("EnsureCheckRequest completions after second admission = %d; want 2", calls)
	}
	view = env.arb.ResourceView()[arbiterHostedPool]
	if view.Pending != 1 || view.Available == nil || *view.Available != 0 || *view.Available < 0 {
		t.Fatalf("hosted view after second admission = %+v; want pending=1 available=0", view)
	}
}

// TestCheckLifecycleExpiredReservationReleaseOnFailureOrCancel checks expired reservations are released on permanent create failure, cancel, and next scheduling.
func TestCheckLifecycleExpiredReservationReleaseOnFailureOrCancel(t *testing.T) {
	limit := 1
	poll := 2 * time.Second
	expiredAt := supportTestTime.Add(3*poll + time.Second)

	t.Run("permanent create failure releases and reverts", func(t *testing.T) {
		env := newCheckLifecycleEnv(t, func(cfg *Config, _ *checkLifecycleFakeGitHub) {
			cfg.MaxConcurrentJobs = &limit
			cfg.PollInterval = poll
		})
		env.seedTarget(nil)
		seg := env.seedSegment("train/main/create-failure", "head-create-failure", "segment", "checking", nil, nil)
		env.arb.Submit(segmentCandidate{
			Target:     "main",
			SegmentID:  int(seg.ID),
			Kind:       seg.Kind,
			AcceptedAt: seg.AcceptedAt,
			Pools:      map[string]int{arbiterHostedPool: 1},
		})
		if results := env.arb.Admit(env.now); len(results) != 1 || !results[0].Granted {
			t.Fatalf("Admit() = %+v; want one grant", results)
		}
		if expired := env.arb.ExpirePending(expiredAt, poll); len(expired) != 1 {
			t.Fatalf("ExpirePending() = %+v; want one candidate", expired)
		}
		if reservation, ok := arbiterTestReservation(env.arb, "main", int(seg.ID), arbiterHostedPool); !ok || reservation.State != arbiterPendingState {
			t.Fatalf("reservation before failure = %+v ok=%v; want pending retained", reservation, ok)
		}
		env.gh.setEnsureError(&github.Error{Kind: github.Conflict, Status: 422, Message: "pull request head differs", CurrentHead: "other-head"})
		if _, err := env.act.Enqueue(context.Background(), env.db, env.repo, actionIntent{
			Kind:      actionKindCreateCheckRequest,
			Target:    "main",
			SegmentID: seg.ID,
			Branch:    seg.Branch,
			Base:      seg.Base,
			Head:      seg.Head,
			Title:     "Check merge segment " + seg.Branch,
			Body:      "body",
		}); err != nil {
			t.Fatalf("Enqueue create action: %v", err)
		}
		if err := env.act.ReconcilePending(context.Background()); err != nil {
			t.Fatalf("ReconcilePending: %v", err)
		}
		env.waitIdle()
		if count := env.arbiterReservationCount(); count != 0 {
			t.Fatalf("arbiter reservations after permanent failure = %d; want 0", count)
		}
		if got := env.segment(seg.ID); got.State != "accepted" || got.CheckPR != nil {
			t.Fatalf("segment after permanent failure = %+v; want accepted", got)
		}
		actions := env.actions()
		if len(actions) != 1 || actions[0].Status != string(actionFailed) {
			t.Fatalf("actions after permanent failure = %+v; want one failed", actions)
		}
		env.gh.setEnsureError(nil)
		if err := env.schedule(); err != nil {
			t.Fatalf("stageSchedule() after failure error = %v", err)
		}
		env.waitIdle()
		started := env.segment(seg.ID)
		if started.State != "checking" || started.CheckPR == nil || *started.CheckPR != 101 {
			t.Fatalf("segment after retry = %+v; want checking with check_pr 101", started)
		}
	})

	t.Run("cancel releases expired reservation", func(t *testing.T) {
		env := newCheckLifecycleEnv(t, func(cfg *Config, _ *checkLifecycleFakeGitHub) {
			cfg.MaxConcurrentJobs = &limit
			cfg.PollInterval = poll
		})
		env.seedTarget(nil)
		seg := env.seedSegment("train/main/cancel-expired", "head-cancel-expired", "segment", "checking", nil, nil)
		env.arb.Submit(segmentCandidate{
			Target:     "main",
			SegmentID:  int(seg.ID),
			Kind:       seg.Kind,
			AcceptedAt: seg.AcceptedAt,
			Pools:      map[string]int{arbiterHostedPool: 1},
		})
		if results := env.arb.Admit(env.now); len(results) != 1 || !results[0].Granted {
			t.Fatalf("Admit() = %+v; want one grant", results)
		}
		hook := &postCommitHooks{arb: env.arb, act: env.act}
		env.svc.voidSegmentHook = hook
		env.svc.pendingActionHook = hook
		if expired := env.arb.ExpirePending(expiredAt, poll); len(expired) != 1 {
			t.Fatalf("ExpirePending() = %+v; want one candidate", expired)
		}
		if _, err := env.svc.Cancel(context.Background(), CancelRequest{ID: seg.ID, Reason: "cancel expired", RequestedBy: "ops"}); err != nil {
			t.Fatalf("Cancel: %v", err)
		}
		if count := env.arbiterReservationCount(); count != 0 {
			t.Fatalf("arbiter reservations after cancel = %d; want 0", count)
		}
		if got := env.segment(seg.ID); got.State != "voided" || got.Ended == nil {
			t.Fatalf("segment after cancel = %+v; want voided", got)
		}
	})
}

// TestCreateCheckRequestReconcilesPersistedPRWithoutNewRequest checks a pending create action carrying a PR number backfills without another GitHub create.
func TestCreateCheckRequestReconcilesPersistedPRWithoutNewRequest(t *testing.T) {
	env := newCheckLifecycleEnv(t, nil)
	env.seedTarget(nil)
	seg := env.seedSegment("train/main/crash-after-create", "head-crash-after-create", "segment", "checking", nil, nil)
	intent := actionIntent{
		Kind:      actionKindCreateCheckRequest,
		Target:    "main",
		SegmentID: seg.ID,
		Branch:    seg.Branch,
		Base:      seg.Base,
		Head:      seg.Head,
		Title:     "Check merge segment " + seg.Branch,
		Body:      "check request body",
	}
	rawIntent, err := json.Marshal(intent)
	if err != nil {
		t.Fatalf("encoding create intent: %v", err)
	}
	want := actionResult{Number: 101, URL: "https://example.test/pulls/101", HeadSHA: seg.Head}
	rawResult, err := json.Marshal(want)
	if err != nil {
		t.Fatalf("encoding pending result: %v", err)
	}
	if _, err := env.st.insertAction(env.db, actionRow{
		Repo:    env.repo,
		Target:  "main",
		Kind:    actionKindCreateCheckRequest,
		Intent:  string(rawIntent),
		Result:  string(rawResult),
		Status:  string(actionPending),
		Created: env.now,
	}); err != nil {
		t.Fatalf("inserting pending create action: %v", err)
	}
	if err := env.act.ReconcilePending(context.Background()); err != nil {
		t.Fatalf("ReconcilePending: %v", err)
	}
	env.waitIdle()
	if calls, _ := env.gh.ensureSnapshot(); calls != 0 {
		t.Errorf("EnsureCheckRequest calls = %d, want 0", calls)
	}
	got := env.segment(seg.ID)
	if got.State != "checking" || got.CheckPR == nil || *got.CheckPR != 101 {
		t.Errorf("segment after reconciliation = %+v, want checking with check_pr 101", got)
	}
	actions := env.actions()
	if len(actions) != 1 || actions[0].Status != string(actionDone) {
		t.Fatalf("actions after reconciliation = %+v, want one done create action", actions)
	}
	if res := decodeCheckLifecycleResult(t, actions[0].Result); res.Number != 101 || res.URL != want.URL || res.HeadSHA != seg.Head {
		t.Errorf("create action result = %+v, want %+v", res, want)
	}
}

type advancingCheckRunsGitHub struct {
	*checkLifecycleFakeGitHub
	sha     string
	clk     *testClock
	advance time.Duration
	once    sync.Once
}

var _ github.Client = (*advancingCheckRunsGitHub)(nil)

func (g *advancingCheckRunsGitHub) CheckRuns(ctx context.Context, sha string, filter github.CheckFilter) ([]github.CheckRun, error) {
	runs, err := g.checkLifecycleFakeGitHub.CheckRuns(ctx, sha, filter)
	if err == nil && sha == g.sha {
		g.once.Do(func() { g.clk.Advance(g.advance) })
	}
	return runs, err
}

// TestPollChecksEventTimesSampledAtCommit checks poll and finalize events use the commit clock while observed_at stays tick start.
func TestPollChecksEventTimesSampledAtCommit(t *testing.T) {
	const advance = time.Minute
	t.Run("passed", func(t *testing.T) {
		env := newCheckLifecycleEnv(t, nil)
		env.svc.tickExtension = &pipelineDeps{
			svc:            env.svc,
			arb:            env.arb,
			act:            env.act,
			repoRoot:       env.svc.repoRoot,
			failureTimeout: env.svc.cfg.FailureTimeout,
		}
		env.seedTarget(func(row *targetRow) {
			row.Paused = true
			row.PausedSince = supportTimePtr(env.now)
			row.PausedReason = "maintenance"
		})
		pr := 131
		seg := env.seedSegment("train/main/times-pass", "head-times-pass", "segment", "checking", &pr, nil)
		env.gh.setBranch("main", "target-head")
		env.gh.setBranch(seg.Branch, seg.Head)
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
		env.svc.githubClient = &advancingCheckRunsGitHub{checkLifecycleFakeGitHub: env.gh, sha: seg.Head, clk: env.clk, advance: advance}
		tickStart := env.now
		if err := env.svc.TickNow(context.Background(), "main"); err != nil {
			t.Fatalf("TickNow: %v", err)
		}
		commitAt := tickStart.Add(advance)
		row, found, err := env.st.targetByKey(env.db, env.repo, "main")
		if err != nil || !found {
			t.Fatalf("loading target: found=%v err=%v", found, err)
		}
		if row.ObservedAt == nil || !row.ObservedAt.Equal(tickStart) {
			t.Fatalf("observed_at = %v, want tick start %v", row.ObservedAt, tickStart)
		}
		events := env.events()
		wantTypes := []string{"run_started", "run_finished", "segment_passed"}
		if types := checkLifecycleEventTypes(events); !checkLifecycleEqualStrings(types, wantTypes) {
			t.Fatalf("event types = %v, want %v", types, wantTypes)
		}
		for i, ev := range events {
			if !ev.At.Equal(commitAt) {
				t.Errorf("event %d %s at = %v, want commit time %v", i, ev.Type, ev.At, commitAt)
			}
		}
		if got := env.segment(seg.ID); got.State != "passed" {
			t.Fatalf("segment state = %q, want passed", got.State)
		}
	})

	t.Run("failed", func(t *testing.T) {
		repo := newTestGitRepo(t)
		base := repo.Commit("base", map[string]string{"base.txt": "base\n"})
		head := repo.Commit("head", map[string]string{"change.txt": "change\n"})
		env := newCheckLifecycleEnv(t, nil)
		env.svc.repoRoot = repo.Dir()
		env.svc.tickExtension = &pipelineDeps{
			svc:            env.svc,
			arb:            env.arb,
			act:            env.act,
			repoRoot:       env.svc.repoRoot,
			failureTimeout: env.svc.cfg.FailureTimeout,
		}
		env.seedTarget(func(row *targetRow) {
			row.Paused = true
			row.PausedSince = supportTimePtr(env.now)
			row.PausedReason = "maintenance"
		})
		pr := 132
		seg := env.seedSegment("train/main/times-fail", head, "segment", "checking", &pr, func(row *segmentRow) {
			row.Base = base
			row.Head = head
		})
		env.gh.setBranch("main", "target-head")
		env.gh.setBranch(seg.Branch, seg.Head)
		env.requireChecks(github.RequiredCheck{Context: "unit", AppID: 9})
		started := supportTestTime.Add(-2 * time.Minute)
		ended := supportTestTime.Add(-time.Minute)
		env.gh.setCheckRuns(seg.Head, github.CheckRun{
			ID: 632, Name: "unit", AppID: 9, Status: "completed", Conclusion: "failure",
			CheckSuiteID: 761, HeadSHA: seg.Head, StartedAt: started, CompletedAt: ended,
			DetailsURL: "https://example.test/check/632",
		})
		run := github.WorkflowRun{
			ID: 962, Name: "ci", Event: "pull_request", Status: "completed", Conclusion: "failure", HeadSHA: seg.Head,
			CheckSuiteID: 761, RunAttempt: 1, StartedAt: started, UpdatedAt: ended,
			URL: "https://example.test/runs/962", PullRequests: []int{pr},
		}
		env.gh.setWorkflowRuns(run)
		env.gh.setJobs(run.ID, github.Job{ID: 132, RunID: run.ID, Name: "unit", Status: "completed", Conclusion: "failure", Labels: []string{"ubuntu-latest"}})
		env.gh.setJobLog(132, "--- FAIL: TestTimes\n")
		env.svc.githubClient = &advancingCheckRunsGitHub{checkLifecycleFakeGitHub: env.gh, sha: seg.Head, clk: env.clk, advance: advance}
		tickStart := env.now
		if err := env.svc.TickNow(context.Background(), "main"); err != nil {
			t.Fatalf("TickNow: %v", err)
		}
		commitAt := tickStart.Add(advance)
		row, found, err := env.st.targetByKey(env.db, env.repo, "main")
		if err != nil || !found {
			t.Fatalf("loading target: found=%v err=%v", found, err)
		}
		if row.ObservedAt == nil || !row.ObservedAt.Equal(tickStart) {
			t.Fatalf("observed_at = %v, want tick start %v", row.ObservedAt, tickStart)
		}
		got := env.segment(seg.ID)
		if got.State != "failed" || got.FailedAt == nil || !got.FailedAt.Equal(commitAt) {
			t.Fatalf("failed segment = %+v, want failed_at %v", got, commitAt)
		}
		events := env.events()
		wantTypes := []string{"run_started", "run_finished", "segment_failed"}
		if types := checkLifecycleEventTypes(events); !checkLifecycleEqualStrings(types, wantTypes) {
			t.Fatalf("event types = %v, want %v", types, wantTypes)
		}
		for i, ev := range events {
			if !ev.At.Equal(commitAt) {
				t.Errorf("event %d %s at = %v, want commit time %v", i, ev.Type, ev.At, commitAt)
			}
		}
	})
}

type pollReservationSnapshot struct {
	eventType    string
	reservations map[string]arbiterReservation
}

type pollReservationWatcher struct {
	actor     *targetActor
	arb       *arbiter
	target    string
	segmentID int64
	out       chan pollReservationSnapshot
}

func (w *pollReservationWatcher) enqueue(ev Event) bool {
	switch ev.Type {
	case "run_started", "segment_passed", "segment_failed":
		eventType := ev.Type
		_ = w.actor.submit(func() error {
			w.out <- pollReservationSnapshot{
				eventType:    eventType,
				reservations: pollArbiterSegmentReservations(w.arb, w.target, w.segmentID),
			}
			return nil
		})
	}
	return true
}

func (w *pollReservationWatcher) close() {}

func pollArbiterSegmentReservations(arb *arbiter, target string, segmentID int64) map[string]arbiterReservation {
	out := make(map[string]arbiterReservation)
	arb.mu.Lock()
	defer arb.mu.Unlock()
	for key, reservation := range arb.reservations {
		if key.Target == target && key.SegmentID == int(segmentID) {
			out[key.Pool] = *reservation
		}
	}
	return out
}

func waitPollReservationSnapshots(t *testing.T, ch <-chan pollReservationSnapshot, want int) map[string]map[string]arbiterReservation {
	t.Helper()
	out := make(map[string]map[string]arbiterReservation, want)
	deadline := time.After(testHangTimeout)
	for len(out) < want {
		select {
		case snapshot := <-ch:
			out[snapshot.eventType] = snapshot.reservations
		case <-deadline:
			t.Fatalf("timed out waiting for %d reservation snapshots, got %d", want, len(out))
		}
	}
	return out
}

// TestPollChecksReservationAdjustmentsRunBeforeNextActorTask checks reservation changes finish in the commit task before a queued watcher task observes them.
func TestPollChecksReservationAdjustmentsRunBeforeNextActorTask(t *testing.T) {
	t.Run("passed", func(t *testing.T) {
		env := newCheckLifecycleEnv(t, nil)
		env.seedTarget(nil)
		pr := 141
		seg := env.seedSegment("train/main/hook-pass", "head-hook-pass", "segment", "checking", &pr, nil)
		env.rebuildHostedReservation(seg.ID, 1)
		env.requireChecks(github.RequiredCheck{Context: "unit", AppID: 1})
		started := supportTestTime.Add(-2 * time.Minute)
		ended := supportTestTime.Add(-time.Minute)
		env.gh.setCheckRuns(seg.Head, github.CheckRun{
			ID: 641, Name: "unit", AppID: 1, Status: "completed", Conclusion: "success",
			CheckSuiteID: 700, HeadSHA: seg.Head, StartedAt: started, CompletedAt: ended,
		})
		run := checkLifecycleSuccessfulRun(seg, pr)
		env.gh.setWorkflowRuns(run)
		env.gh.setJobs(run.ID,
			github.Job{ID: 141, RunID: run.ID, Name: "unit", Status: "completed", Conclusion: "success", Labels: []string{"ubuntu-latest"}},
			github.Job{ID: 142, RunID: run.ID, Name: "lint", Status: "completed", Conclusion: "success", Labels: []string{"ubuntu-latest"}},
		)
		watcher := &pollReservationWatcher{actor: env.actor, arb: env.arb, target: env.target, segmentID: seg.ID, out: make(chan pollReservationSnapshot, 8)}
		if _, ok := env.actor.subscribeWatch(context.Background(), watcher); !ok {
			t.Fatal("subscribeWatch returned false")
		}
		if err := env.pollChecks(); err != nil {
			t.Fatalf("stagePollChecks() error = %v", err)
		}
		snapshots := waitPollReservationSnapshots(t, watcher.out, 2)
		startedRes := snapshots["run_started"]
		reservation, ok := startedRes[arbiterHostedPool]
		if !ok || reservation.Demand != 2 {
			t.Fatalf("run_started reservation = %+v ok=%v, want hosted demand 2 after job observation", reservation, ok)
		}
		if passedRes := snapshots["segment_passed"]; len(passedRes) != 0 {
			t.Fatalf("segment_passed reservation = %+v, want released", passedRes)
		}
	})

	t.Run("failed", func(t *testing.T) {
		repo := newTestGitRepo(t)
		base := repo.Commit("base", map[string]string{"base.txt": "base\n"})
		head := repo.Commit("head", map[string]string{"change.txt": "change\n"})
		env := newCheckLifecycleEnv(t, nil)
		env.svc.repoRoot = repo.Dir()
		env.seedTarget(nil)
		pr := 142
		seg := env.seedSegment("train/main/hook-fail", head, "segment", "checking", &pr, func(row *segmentRow) {
			row.Base = base
			row.Head = head
		})
		env.rebuildHostedReservation(seg.ID, 1)
		env.requireChecks(github.RequiredCheck{Context: "unit", AppID: 9})
		started := supportTestTime.Add(-2 * time.Minute)
		ended := supportTestTime.Add(-time.Minute)
		env.gh.setCheckRuns(seg.Head, github.CheckRun{
			ID: 642, Name: "unit", AppID: 9, Status: "completed", Conclusion: "failure",
			CheckSuiteID: 771, HeadSHA: seg.Head, StartedAt: started, CompletedAt: ended,
			DetailsURL: "https://example.test/check/642",
		})
		run := github.WorkflowRun{
			ID: 972, Name: "ci", Event: "pull_request", Status: "completed", Conclusion: "failure", HeadSHA: seg.Head,
			CheckSuiteID: 771, RunAttempt: 1, StartedAt: started, UpdatedAt: ended,
			URL: "https://example.test/runs/972", PullRequests: []int{pr},
		}
		env.gh.setWorkflowRuns(run)
		env.gh.setJobs(run.ID,
			github.Job{ID: 143, RunID: run.ID, Name: "unit", Status: "completed", Conclusion: "failure", Labels: []string{"ubuntu-latest"}},
			github.Job{ID: 144, RunID: run.ID, Name: "lint", Status: "completed", Conclusion: "success", Labels: []string{"ubuntu-latest"}},
		)
		env.gh.setJobLog(143, "--- FAIL: TestHook\n")
		watcher := &pollReservationWatcher{actor: env.actor, arb: env.arb, target: env.target, segmentID: seg.ID, out: make(chan pollReservationSnapshot, 8)}
		if _, ok := env.actor.subscribeWatch(context.Background(), watcher); !ok {
			t.Fatal("subscribeWatch returned false")
		}
		if err := env.pollChecks(); err != nil {
			t.Fatalf("stagePollChecks() error = %v", err)
		}
		snapshots := waitPollReservationSnapshots(t, watcher.out, 2)
		startedRes := snapshots["run_started"]
		reservation, ok := startedRes[arbiterHostedPool]
		if !ok || reservation.Demand != 2 {
			t.Fatalf("run_started reservation = %+v ok=%v, want hosted demand 2 after job observation", reservation, ok)
		}
		if failedRes := snapshots["segment_failed"]; len(failedRes) != 0 {
			t.Fatalf("segment_failed reservation = %+v, want released", failedRes)
		}
	})
}

func checkLifecycleCreateActionRow(t *testing.T, env *checkLifecycleEnv, seg segmentRow, prior *actionResult) actionRow {
	t.Helper()
	intent := actionIntent{
		Kind:      actionKindCreateCheckRequest,
		Target:    env.target,
		SegmentID: seg.ID,
		Branch:    seg.Branch,
		Base:      seg.Base,
		Head:      seg.Head,
		Title:     checkRequestTitle(seg),
		Body:      checkRequestBody(seg),
	}
	rawIntent, err := json.Marshal(intent)
	if err != nil {
		t.Fatalf("encoding create intent: %v", err)
	}
	row := actionRow{
		Repo:    env.repo,
		Target:  env.target,
		Kind:    actionKindCreateCheckRequest,
		Intent:  string(rawIntent),
		Status:  string(actionPending),
		Created: env.now,
	}
	if prior != nil {
		rawResult, err := json.Marshal(*prior)
		if err != nil {
			t.Fatalf("encoding create result: %v", err)
		}
		row.Result = string(rawResult)
	}
	return row
}

func checkLifecycleQueryTouchesSegments(db *gorm.DB) bool {
	if db.Statement.Table == "segments" {
		return true
	}
	sqlText := strings.ToLower(db.Statement.SQL.String())
	return strings.Contains(sqlText, "`segments`") || strings.Contains(sqlText, `"segments"`) || strings.Contains(sqlText, " segments")
}

func seedFailedSegmentForRetry(t *testing.T, env *checkLifecycleEnv, branch, head string) segmentRow {
	t.Helper()
	seg := env.seedSegment(branch, head, "segment", "failed", nil, func(row *segmentRow) {
		row.FailedAt = supportTimePtr(env.now)
	})
	run := runRow{
		SegmentID:   seg.ID,
		GitHubRunID: 611,
		RunAttempt:  1,
		URL:         "https://example.test/runs/611",
		Verdict:     "failed",
		DemandJSON:  `{"hosted":1}`,
		Conclusion:  "failure",
		FailedJobs:  `["unit"]`,
		FailedTests: `["TestFail"]`,
	}
	supportInsertRun(t, env.db, env.st, &run)
	runID := run.ID
	if err := env.st.insertFailure(env.db, seg.ID, failureRow{
		RunID:      &runID,
		Source:     "check_run",
		CheckName:  "unit",
		AppID:      9,
		Test:       "TestFail",
		Job:        "unit",
		Conclusion: "failure",
		Evidence:   `{"check":"unit","source":"check_run"}`,
	}, "[]", 0); err != nil {
		t.Fatalf("inserting failure for retryable segment: %v", err)
	}
	env.arb.RestoreReservation(env.target, int(seg.ID), seg.Kind, seg.AcceptedAt, map[string]int{arbiterHostedPool: 1}, env.now)
	return seg
}

// TestCreateCheckRequestRetryDuringInactiveDecisionKeepsReservation checks a retry committed after the inactive read is not undone by the old create action.
func TestCreateCheckRequestRetryDuringInactiveDecisionKeepsReservation(t *testing.T) {
	for _, tc := range []struct {
		name  string
		prior *actionResult
	}{
		{name: "without result"},
		{name: "with recorded pull request", prior: &actionResult{Number: 101, URL: "https://example.test/pulls/101"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			env := newCheckLifecycleEnv(t, nil)
			env.seedTarget(nil)
			env.svc.pendingActionHook = &recordingVoidHooks{}
			seg := seedFailedSegmentForRetry(t, env, "train/main/retry-inactive", "head-retry-inactive")
			row := checkLifecycleCreateActionRow(t, env, seg, tc.prior)
			if _, err := env.st.insertAction(env.db, row); err != nil {
				t.Fatalf("inserting pending create action: %v", err)
			}
			var retryErr error
			var fired atomic.Bool
			const callbackName = "test:retry_after_inactive_segment_read"
			env.db.Callback().Query().After("gorm:query").Register(callbackName, func(queryDB *gorm.DB) {
				if _, ok := queryDB.Statement.ConnPool.(*sql.Tx); ok {
					return
				}
				if !checkLifecycleQueryTouchesSegments(queryDB) {
					return
				}
				if !fired.CompareAndSwap(false, true) {
					return
				}
				done := make(chan error, 1)
				go func() {
					_, err := env.svc.Retry(context.Background(), RetryRequest{ID: seg.ID, RequestedBy: "ops"})
					done <- err
				}()
				select {
				case retryErr = <-done:
				case <-time.After(testHangTimeout):
					retryErr = fmt.Errorf("timed out waiting for Retry during inactive decision")
				}
			})
			t.Cleanup(func() { env.db.Callback().Query().Remove(callbackName) })
			handler := createCheckRequestHandler(env.svc, env.arb)
			res, out, err := handler(context.Background(), nil, row)
			if err != nil {
				t.Fatalf("create check request handler error = %v", err)
			}
			if retryErr != nil {
				t.Fatalf("Retry during inactive decision: %v", retryErr)
			}
			if !fired.Load() {
				t.Fatal("query hook did not trigger after the inactive segment read")
			}
			if out != actionDone {
				t.Fatalf("handler outcome = %q, want done", out)
			}
			got := env.segment(seg.ID)
			if got.State != "checking" || got.FailedAt != nil {
				t.Fatalf("segment after handler = %+v, want retry-restored checking", got)
			}
			if _, ok := arbiterTestReservation(env.arb, env.target, int(seg.ID), arbiterHostedPool); !ok {
				t.Fatal("reservation was released after retry restored it")
			}
			if tc.prior != nil {
				if got.CheckPR == nil || *got.CheckPR != tc.prior.Number {
					t.Fatalf("segment check_pr = %v, want %d backfilled", got.CheckPR, tc.prior.Number)
				}
				if res.Number != tc.prior.Number || res.HeadSHA != seg.Head {
					t.Fatalf("reconciled result = %+v, want number %d head %s", res, tc.prior.Number, seg.Head)
				}
			} else if res != (actionResult{}) {
				t.Fatalf("result = %+v, want empty", res)
			}
		})
	}
}

// TestCreateCheckRequestAcceptedSegmentKeepsAdmittedReservation checks an old create action does not release a reservation for a new admission.
func TestCreateCheckRequestAcceptedSegmentKeepsAdmittedReservation(t *testing.T) {
	env := newCheckLifecycleEnv(t, nil)
	env.seedTarget(nil)
	seg := env.seedSegment("train/main/accepted-reservation", "head-accepted-r", "segment", "accepted", nil, nil)
	env.arb.Submit(segmentCandidate{
		Target:     env.target,
		SegmentID:  int(seg.ID),
		Kind:       seg.Kind,
		AcceptedAt: seg.AcceptedAt,
		Pools:      map[string]int{arbiterHostedPool: 1},
	})
	if results := env.arb.Admit(env.now); len(results) != 1 || !results[0].Granted {
		t.Fatalf("Admit() = %+v, want one granted admission", results)
	}
	row := checkLifecycleCreateActionRow(t, env, seg, nil)
	handler := createCheckRequestHandler(env.svc, env.arb)
	res, out, err := handler(context.Background(), nil, row)
	if err != nil {
		t.Fatalf("create check request handler error = %v", err)
	}
	if out != actionDone || res != (actionResult{}) {
		t.Fatalf("handler result/outcome = %+v/%q, want empty/done", res, out)
	}
	if got := env.segment(seg.ID); got.State != "accepted" {
		t.Fatalf("segment state = %q, want accepted", got.State)
	}
	if _, ok := arbiterTestReservation(env.arb, env.target, int(seg.ID), arbiterHostedPool); !ok {
		t.Fatal("accepted segment's new admission reservation was released")
	}
}

// TestCreateCheckRequestVoidedSegmentReleasesReservation checks an old create action still releases a leftover reservation for a voided segment.
func TestCreateCheckRequestVoidedSegmentReleasesReservation(t *testing.T) {
	env := newCheckLifecycleEnv(t, nil)
	env.seedTarget(nil)
	ended := env.now
	seg := env.seedSegment("train/main/voided-reservation", "head-voided-r", "segment", "voided", nil, func(row *segmentRow) {
		row.Ended = &ended
		row.Why = "cancelled"
	})
	env.arb.RestoreReservation(env.target, int(seg.ID), seg.Kind, seg.AcceptedAt, map[string]int{arbiterHostedPool: 1}, env.now)
	row := checkLifecycleCreateActionRow(t, env, seg, nil)
	handler := createCheckRequestHandler(env.svc, env.arb)
	res, out, err := handler(context.Background(), nil, row)
	if err != nil {
		t.Fatalf("create check request handler error = %v", err)
	}
	if out != actionDone || res != (actionResult{}) {
		t.Fatalf("handler result/outcome = %+v/%q, want empty/done", res, out)
	}
	if _, ok := arbiterTestReservation(env.arb, env.target, int(seg.ID), arbiterHostedPool); ok {
		t.Fatal("voided segment's leftover reservation was not released")
	}
}

// TestCreateCheckRequestCanceledSegmentDoesNotWaitForActor checks the create action and cancel_run complete while the actor is occupied.
func TestCreateCheckRequestCanceledSegmentDoesNotWaitForActor(t *testing.T) {
	env := newCheckLifecycleEnv(t, nil)
	env.seedTarget(nil)
	ended := env.now
	seg := env.seedSegment("train/main/cancel-no-actor-wait", "head-cnaw", "segment", "voided", nil, func(row *segmentRow) {
		row.Ended = &ended
		row.Why = "cancelled"
	})
	createRow := checkLifecycleCreateActionRow(t, env, seg, nil)
	createID, err := env.st.insertAction(env.db, createRow)
	if err != nil {
		t.Fatalf("inserting create action: %v", err)
	}
	cancelIntent := actionIntent{Kind: actionKindCancelRun, Target: env.target, SegmentID: seg.ID, RunID: 777}
	rawCancel, err := json.Marshal(cancelIntent)
	if err != nil {
		t.Fatalf("encoding cancel_run intent: %v", err)
	}
	cancelID, err := env.st.insertAction(env.db, actionRow{
		Repo:    env.repo,
		Target:  env.target,
		Kind:    actionKindCancelRun,
		Intent:  string(rawCancel),
		Status:  string(actionPending),
		Created: env.now,
	})
	if err != nil {
		t.Fatalf("inserting cancel_run action: %v", err)
	}
	env.gh.setWorkflowRuns(github.WorkflowRun{ID: 777, Status: "in_progress"})
	entered := make(chan struct{})
	release := make(chan struct{})
	blockerDone := make(chan struct{})
	var releaseOnce sync.Once
	releaseBlocker := func() {
		releaseOnce.Do(func() { close(release) })
	}
	defer releaseBlocker()
	go func() {
		_ = env.actor.run(context.Background(), func() error {
			close(entered)
			<-release
			return nil
		})
		close(blockerDone)
	}()
	select {
	case <-entered:
	case <-time.After(testHangTimeout):
		t.Fatal("timed out waiting for actor blocker")
	}
	reconcileDone := make(chan error, 1)
	go func() {
		reconcileDone <- env.act.ReconcilePending(context.Background())
	}()
	select {
	case err := <-reconcileDone:
		if err != nil {
			t.Fatalf("ReconcilePending error = %v", err)
		}
	case <-time.After(testHangTimeout):
		t.Fatal("action executor waited for the occupied actor")
	}
	statuses := make(map[int64]string)
	for _, row := range env.actions() {
		statuses[row.ID] = row.Status
	}
	if statuses[createID] != string(actionDone) {
		t.Fatalf("create action status = %q, want done", statuses[createID])
	}
	if statuses[cancelID] != string(actionDone) {
		t.Fatalf("cancel_run action status = %q, want done", statuses[cancelID])
	}
	if calls := env.gh.cancelledRunCalls(); !slicesContainsInt64(calls, 777) {
		t.Fatalf("CancelRun calls = %v, want 777", calls)
	}
	releaseBlocker()
	select {
	case <-blockerDone:
	case <-time.After(testHangTimeout):
		t.Fatal("timed out waiting for actor blocker to exit")
	}
}

func slicesContainsInt64(values []int64, want int64) bool {
	for _, value := range values {
		if value == want {
			return true
		}
	}
	return false
}

// TestCreateCheckRequestInactiveCommitFailureKeepsPendingAndReservation checks a failed release commit keeps the action pending and reservation until retried.
func TestCreateCheckRequestInactiveCommitFailureKeepsPendingAndReservation(t *testing.T) {
	env := newCheckLifecycleEnv(t, nil)
	env.seedTarget(nil)
	env.svc.pendingActionHook = &recordingVoidHooks{}
	seg := env.seedSegment("train/main/inactive-commit-fail", "head-icf", "segment", "failed", nil, func(row *segmentRow) {
		row.FailedAt = supportTimePtr(env.now)
	})
	env.arb.RestoreReservation(env.target, int(seg.ID), seg.Kind, seg.AcceptedAt, map[string]int{arbiterHostedPool: 1}, env.now)
	row := checkLifecycleCreateActionRow(t, env, seg, nil)
	id, err := env.st.insertAction(env.db, row)
	if err != nil {
		t.Fatalf("inserting create action: %v", err)
	}
	row.ID = id

	baseHandler := createCheckRequestHandler(env.svc, env.arb)
	var mu sync.Mutex
	var lastRes actionResult
	var lastOut actionOutcome
	var lastErr error
	env.act.Register(actionKindCreateCheckRequest, func(ctx context.Context, tx *gorm.DB, action actionRow) (actionResult, actionOutcome, error) {
		res, out, err := baseHandler(ctx, tx, action)
		mu.Lock()
		lastRes, lastOut, lastErr = res, out, err
		mu.Unlock()
		return res, out, err
	})

	var failed atomic.Bool
	const callbackName = "test:fail_inactive_release_commit"
	env.db.Callback().Query().Before("gorm:query").Register(callbackName, func(queryDB *gorm.DB) {
		if _, ok := queryDB.Statement.ConnPool.(*sql.Tx); !ok {
			return
		}
		if !failed.CompareAndSwap(false, true) {
			return
		}
		_ = queryDB.AddError(fmt.Errorf("injected inactive release commit failure"))
	})
	t.Cleanup(func() { env.db.Callback().Query().Remove(callbackName) })

	if err := env.act.processRow(context.Background(), row, false); err != nil {
		t.Fatalf("first processRow error = %v", err)
	}
	mu.Lock()
	gotRes, gotOut, gotErr := lastRes, lastOut, lastErr
	mu.Unlock()
	if gotErr == nil {
		t.Fatal("handler did not return the commit failure")
	}
	if gotOut != actionPending {
		t.Fatalf("handler outcome = %q, want pending", gotOut)
	}
	if gotRes != (actionResult{}) {
		t.Fatalf("handler result = %+v, want empty", gotRes)
	}
	if !failed.Load() {
		t.Fatal("injected commit failure did not run")
	}
	var stored actionRow
	if err := env.db.Table("actions").Where("id = ?", row.ID).Take(&stored).Error; err != nil {
		t.Fatalf("loading action after commit failure: %v", err)
	}
	if stored.Status != string(actionPending) {
		t.Fatalf("action status after commit failure = %q, want pending", stored.Status)
	}
	if got := env.segment(seg.ID); got.State != "failed" {
		t.Fatalf("segment state after commit failure = %q, want failed", got.State)
	}
	if _, ok := arbiterTestReservation(env.arb, env.target, int(seg.ID), arbiterHostedPool); !ok {
		t.Fatal("reservation changed on a failed commit")
	}

	env.db.Callback().Query().Remove(callbackName)
	if err := env.act.processRow(context.Background(), row, false); err != nil {
		t.Fatalf("second processRow error = %v", err)
	}
	mu.Lock()
	gotRes, gotOut, gotErr = lastRes, lastOut, lastErr
	mu.Unlock()
	if gotErr != nil || gotOut != actionDone || gotRes != (actionResult{}) {
		t.Fatalf("retry handler result/outcome/error = %+v/%q/%v, want empty/done/nil", gotRes, gotOut, gotErr)
	}
	if err := env.db.Table("actions").Where("id = ?", row.ID).Take(&stored).Error; err != nil {
		t.Fatalf("loading action after retry: %v", err)
	}
	if stored.Status != string(actionDone) {
		t.Fatalf("action status after retry = %q, want done", stored.Status)
	}
	if _, ok := arbiterTestReservation(env.arb, env.target, int(seg.ID), arbiterHostedPool); ok {
		t.Fatal("reservation was not released after the commit succeeded")
	}
}

type releaseHookProbe struct {
	fired atomic.Bool
	seen  chan int
}

func registerReleaseHookProbe(t *testing.T, env *checkLifecycleEnv, name string, current *atomic.Pointer[releaseHookProbe]) {
	t.Helper()
	err := env.db.Callback().Query().After("gorm:query").Register(name, func(q *gorm.DB) {
		if _, ok := q.Statement.ConnPool.(*sql.Tx); !ok || !checkLifecycleQueryTouchesSegments(q) {
			return
		}
		probe := current.Load()
		if probe == nil || !probe.fired.CompareAndSwap(false, true) {
			return
		}
		_ = env.actor.submit(func() error {
			probe.seen <- env.arbiterReservationCount()
			return nil
		})
	})
	if err != nil {
		t.Fatalf("registering release hook probe %s: %v", name, err)
	}
	t.Cleanup(func() { env.db.Callback().Query().Remove(name) })
}

func seedReservedFailedSegment(t *testing.T, env *checkLifecycleEnv, branch, head string, checkPR *int) segmentRow {
	t.Helper()
	seg := env.seedSegment(branch, head, "segment", "failed", checkPR, func(row *segmentRow) {
		row.FailedAt = supportTimePtr(env.now)
	})
	env.arb.RestoreReservation(env.target, int(seg.ID), seg.Kind, seg.AcceptedAt, map[string]int{arbiterHostedPool: 1}, env.now)
	return seg
}

// TestCreateCheckRequestExecutorReleaseRunsInCommitPostHook checks each create action release path runs before a queued actor task observes reservations.
func TestCreateCheckRequestExecutorReleaseRunsInCommitPostHook(t *testing.T) {
	const iterations = 30

	t.Run("inactive branch without result", func(t *testing.T) {
		env := newCheckLifecycleEnv(t, nil)
		env.seedTarget(nil)
		env.svc.pendingActionHook = &recordingVoidHooks{}
		var current atomic.Pointer[releaseHookProbe]
		registerReleaseHookProbe(t, env, "test:release_hook_inactive", &current)
		handler := createCheckRequestHandler(env.svc, env.arb)
		for i := 0; i < iterations; i++ {
			seg := seedReservedFailedSegment(t, env,
				fmt.Sprintf("train/main/release-inactive-%d", i),
				fmt.Sprintf("head-release-inactive-%d", i), nil)
			probe := &releaseHookProbe{seen: make(chan int, 1)}
			current.Store(probe)
			res, out, err := handler(context.Background(), nil, checkLifecycleCreateActionRow(t, env, seg, nil))
			if err != nil || out != actionDone || res != (actionResult{}) {
				t.Fatalf("iteration %d handler result/outcome/error = %+v/%q/%v, want empty/done/nil", i, res, out, err)
			}
			if !probe.fired.Load() {
				t.Fatalf("iteration %d transaction hook did not observe a segments query", i)
			}
			if got := <-probe.seen; got != 0 {
				t.Fatalf("iteration %d next actor task saw %d reservations, want 0", i, got)
			}
		}
	})

	t.Run("inactive branch with recorded pull request", func(t *testing.T) {
		env := newCheckLifecycleEnv(t, nil)
		env.seedTarget(nil)
		env.svc.pendingActionHook = &recordingVoidHooks{}
		var current atomic.Pointer[releaseHookProbe]
		registerReleaseHookProbe(t, env, "test:release_hook_prior_pr", &current)
		handler := createCheckRequestHandler(env.svc, env.arb)
		for i := 0; i < iterations; i++ {
			number := 101 + i
			pr := number
			seg := seedReservedFailedSegment(t, env,
				fmt.Sprintf("train/main/release-prior-%d", i),
				fmt.Sprintf("head-release-prior-%d", i), &pr)
			prior := &actionResult{Number: number, URL: fmt.Sprintf("https://example.test/pulls/%d", number)}
			probe := &releaseHookProbe{seen: make(chan int, 1)}
			current.Store(probe)
			res, out, err := handler(context.Background(), nil, checkLifecycleCreateActionRow(t, env, seg, prior))
			if err != nil || out != actionDone {
				t.Fatalf("iteration %d handler outcome/error = %q/%v, want done/nil", i, out, err)
			}
			if res.Number != number || res.HeadSHA != seg.Head {
				t.Fatalf("iteration %d reconciled result = %+v, want number %d head %s", i, res, number, seg.Head)
			}
			if !probe.fired.Load() {
				t.Fatalf("iteration %d transaction hook did not observe a segments query", i)
			}
			if got := <-probe.seen; got != 0 {
				t.Fatalf("iteration %d next actor task saw %d reservations, want 0", i, got)
			}
		}
	})

	t.Run("revert check start on permanent create failure", func(t *testing.T) {
		env := newCheckLifecycleEnv(t, nil)
		env.seedTarget(nil)
		env.gh.setEnsureError(&github.Error{Kind: github.Auth, Status: 401, Message: "unauthorized"})
		var current atomic.Pointer[releaseHookProbe]
		registerReleaseHookProbe(t, env, "test:release_hook_revert", &current)
		handler := createCheckRequestHandler(env.svc, env.arb)
		for i := 0; i < iterations; i++ {
			branch := fmt.Sprintf("train/main/release-revert-%d", i)
			seg := env.seedSegment(branch, fmt.Sprintf("head-release-revert-%d", i), "segment", "checking", nil, nil)
			env.arb.RestoreReservation(env.target, int(seg.ID), seg.Kind, seg.AcceptedAt, map[string]int{arbiterHostedPool: 1}, env.now)
			probe := &releaseHookProbe{seen: make(chan int, 1)}
			current.Store(probe)
			res, out, err := handler(context.Background(), nil, checkLifecycleCreateActionRow(t, env, seg, nil))
			if err == nil || out != actionFailed || res.ErrorKind != "auth-error" {
				t.Fatalf("iteration %d handler result/outcome/error = %+v/%q/%v, want auth-error/failed/error", i, res, out, err)
			}
			if !probe.fired.Load() {
				t.Fatalf("iteration %d transaction hook did not observe a segments query", i)
			}
			if got := <-probe.seen; got != 0 {
				t.Fatalf("iteration %d next actor task saw %d reservations, want 0", i, got)
			}
			if got := env.segment(seg.ID); got.State != "accepted" || got.CheckPR != nil {
				t.Fatalf("iteration %d segment after revert = state %q check_pr %v, want accepted/nil", i, got.State, got.CheckPR)
			}
		}
	})
}
