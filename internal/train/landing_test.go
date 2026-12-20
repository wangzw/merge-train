package train

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"gorm.io/gorm"

	"github.com/wangzw/merge-train/internal/github"
	"github.com/wangzw/merge-train/internal/problem"
)

type landingRefCall struct {
	Branch string
	SHA    string
}

type landingFakeGitHub struct {
	*fakeGitHub

	refMu         sync.Mutex
	updateRefFn   func(ctx context.Context, branch, sha string) error
	updateAttempt []landingRefCall
	requiredErr   error
}

var _ github.Client = (*landingFakeGitHub)(nil)

func (f *landingFakeGitHub) RequiredChecks(ctx context.Context, branch string) (github.RequiredChecks, error) {
	f.refMu.Lock()
	err := f.requiredErr
	f.refMu.Unlock()
	if err != nil {
		return github.RequiredChecks{}, err
	}
	return f.fakeGitHub.RequiredChecks(ctx, branch)
}

func (f *landingFakeGitHub) setRequiredError(err error) {
	f.refMu.Lock()
	f.requiredErr = err
	f.refMu.Unlock()
}

func (f *landingFakeGitHub) UpdateRef(ctx context.Context, branch, sha string) error {
	f.refMu.Lock()
	f.updateAttempt = append(f.updateAttempt, landingRefCall{Branch: branch, SHA: sha})
	fn := f.updateRefFn
	f.refMu.Unlock()
	if fn != nil {
		if err := fn(ctx, branch, sha); err != nil {
			return err
		}
	}
	return f.fakeGitHub.UpdateRef(ctx, branch, sha)
}

func (f *landingFakeGitHub) setUpdateRefFn(fn func(ctx context.Context, branch, sha string) error) {
	f.refMu.Lock()
	f.updateRefFn = fn
	f.refMu.Unlock()
}

func (f *landingFakeGitHub) updateRefAttempts() []landingRefCall {
	f.refMu.Lock()
	defer f.refMu.Unlock()
	return append([]landingRefCall(nil), f.updateAttempt...)
}

type landingStageExtension struct {
	env *landingTestEnv
}

func (x landingStageExtension) ExtendTick(ctx context.Context, a *targetActor, st *tickState) error {
	return stageLandAndBreakage(ctx, x.env.svc, x.env.arb, x.env.act, x.env.svc.repoRoot, a, st)
}

type landingTestEnv struct {
	svc  *Service
	db   *gorm.DB
	st   *store
	gh   *landingFakeGitHub
	clk  *testClock
	cfg  Config
	repo string
	now  time.Time
	arb  *arbiter
	act  *actionExecutor
	hook *postCommitHooks
}

func newLandingTestEnv(t *testing.T, configure func(*Config, *fakeGitHub)) *landingTestEnv {
	t.Helper()
	return newLandingTestEnvWithDB(t, configure, nil)
}

func newLandingTestEnvWithDB(t *testing.T, configure func(*Config, *fakeGitHub), db *gorm.DB) *landingTestEnv {
	t.Helper()
	cfg := supportTestConfig()
	baseGH := newFakeGitHub()
	if configure != nil {
		configure(&cfg, baseGH)
	}
	gh := &landingFakeGitHub{fakeGitHub: baseGH}
	clk := newTestClock(supportTestTime)
	if db == nil {
		db = newStoreTestDB(t)
	}
	svc, db := newSupportTestServiceWithDB(t, cfg, gh, clk, db)
	arb := newArbiter(cfg.SelfHostedLabels, cfg.MaxConcurrentJobs)
	act := newActionExecutor(svc)
	hook := &postCommitHooks{arb: arb, act: act}
	svc.voidSegmentHook = hook
	svc.pendingActionHook = hook
	svc.targetMissingHook = hook
	env := &landingTestEnv{
		svc:  svc,
		db:   db,
		st:   svc.store,
		gh:   gh,
		clk:  clk,
		cfg:  cfg,
		repo: svc.repoKey(),
		now:  supportTestTime,
		arb:  arb,
		act:  act,
		hook: hook,
	}
	svc.tickExtension = landingStageExtension{env: env}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), testHangTimeout)
		defer cancel()
		_ = act.Stop(ctx)
		_ = svc.Stop(ctx)
	})
	return env
}

func (e *landingTestEnv) actor(t *testing.T, target string) *targetActor {
	t.Helper()
	a, err := e.svc.ensureActor(target)
	if err != nil {
		t.Fatalf("ensuring actor %s: %v", target, err)
	}
	return a
}

func (e *landingTestEnv) seedTarget(t *testing.T, target, head string, mutate func(*targetRow)) targetRow {
	t.Helper()
	row, found, err := e.st.targetByKey(e.db, e.repo, target)
	if err != nil {
		t.Fatalf("loading target %s: %v", target, err)
	}
	if !found {
		row = targetRow{Repo: e.repo, Target: target}
	}
	row.TargetHead = head
	row.NextBase = head
	row.LastLandedHead = head
	row.ObservedAt = supportTimePtr(e.now)
	row.Updated = e.now
	row.InvalidAt = nil
	if mutate != nil {
		mutate(&row)
	}
	if found {
		if err := e.st.updateTarget(e.db, row); err != nil {
			t.Fatalf("updating target %s: %v", target, err)
		}
	} else {
		if err := e.st.createTarget(e.db, row); err != nil {
			t.Fatalf("creating target %s: %v", target, err)
		}
	}
	return row
}

func (e *landingTestEnv) seedSegment(t *testing.T, target, branch, base, head, state, kind string, checkPR *int, acceptedAt time.Time) segmentRow {
	t.Helper()
	if kind == "" {
		kind = "segment"
	}
	if acceptedAt.IsZero() {
		acceptedAt = e.now
	}
	row := segmentRow{
		Repo:        e.repo,
		Target:      target,
		Branch:      branch,
		Kind:        kind,
		Base:        base,
		Head:        head,
		RequestedBy: "tester",
		State:       state,
		CheckPR:     checkPR,
		AcceptedAt:  acceptedAt,
	}
	if err := e.st.insertSegment(e.db, &row); err != nil {
		t.Fatalf("inserting segment %s: %v", branch, err)
	}
	if branch != "" {
		e.gh.setBranch(branch, head)
	}
	return row
}

func (e *landingTestEnv) loadTarget(t *testing.T, target string) targetRow {
	t.Helper()
	row, found, err := e.st.targetByKey(e.db, e.repo, target)
	if err != nil || !found {
		t.Fatalf("loading target %s: found=%v err=%v", target, found, err)
	}
	return row
}

func (e *landingTestEnv) loadSegment(t *testing.T, id int64) segmentRow {
	t.Helper()
	row, found, err := e.st.segmentByID(e.db, id)
	if err != nil || !found {
		t.Fatalf("loading segment %d: found=%v err=%v", id, found, err)
	}
	return row
}

func (e *landingTestEnv) events(t *testing.T, target string) []Event {
	t.Helper()
	events, err := e.st.eventsAfter(e.db, e.repo, target, 0, 0, 0)
	if err != nil {
		t.Fatalf("reading events for %s: %v", target, err)
	}
	return events
}

func (e *landingTestEnv) eventPayloads(t *testing.T, target string) []map[string]any {
	t.Helper()
	var rows []eventRow
	if err := e.db.Table("events").Where("repo = ? AND target = ?", e.repo, target).Order("id ASC").Find(&rows).Error; err != nil {
		t.Fatalf("reading event rows: %v", err)
	}
	payloads := make([]map[string]any, 0, len(rows))
	for _, row := range rows {
		var payload map[string]any
		if err := json.Unmarshal([]byte(row.Payload), &payload); err != nil {
			t.Fatalf("decoding event payload %d: %v", row.ID, err)
		}
		payloads = append(payloads, payload)
	}
	return payloads
}

func (e *landingTestEnv) actionRows(t *testing.T, target string) []actionRow {
	t.Helper()
	var rows []actionRow
	if err := e.db.Table("actions").Where("repo = ? AND target = ?", e.repo, target).Order("id ASC").Find(&rows).Error; err != nil {
		t.Fatalf("reading actions for %s: %v", target, err)
	}
	return rows
}

func (e *landingTestEnv) loadActionRow(t *testing.T, id int64) actionRow {
	t.Helper()
	var row actionRow
	if err := e.db.Table("actions").Where("id = ?", id).Take(&row).Error; err != nil {
		t.Fatalf("loading action %d: %v", id, err)
	}
	return row
}

func (e *landingTestEnv) runStage(t *testing.T, target string) error {
	t.Helper()
	a := e.actor(t, target)
	unlock, err := a.lockWork(context.Background())
	if err != nil {
		return err
	}
	defer unlock()
	st, err := a.committedTickState(e.now)
	if err != nil {
		return err
	}
	return stageLandAndBreakage(context.Background(), e.svc, e.arb, e.act, e.svc.repoRoot, a, st)
}

func (e *landingTestEnv) waitIdle(t *testing.T) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), testHangTimeout)
	defer cancel()
	if err := e.act.WaitIdle(ctx); err != nil {
		t.Fatalf("WaitIdle: %v", err)
	}
}

func landingDecodeAction(t *testing.T, row actionRow) map[string]any {
	t.Helper()
	var decoded map[string]any
	if err := json.Unmarshal([]byte(row.Intent), &decoded); err != nil {
		t.Fatalf("decoding action %d intent %q: %v", row.ID, row.Intent, err)
	}
	return decoded
}

func landingActionResult(t *testing.T, row actionRow) actionResult {
	t.Helper()
	var result actionResult
	if strings.TrimSpace(row.Result) == "" {
		return result
	}
	if err := json.Unmarshal([]byte(row.Result), &result); err != nil {
		t.Fatalf("decoding action %d result %q: %v", row.ID, row.Result, err)
	}
	return result
}

func landingIntentInt(t *testing.T, intent map[string]any, key string) int64 {
	t.Helper()
	value, ok := intent[key].(float64)
	if !ok {
		t.Fatalf("intent %s = %#v, want number", key, intent[key])
	}
	return int64(value)
}

func landingActionsByKind(rows []actionRow, kind string) []actionRow {
	out := make([]actionRow, 0)
	for _, row := range rows {
		if row.Kind == kind {
			out = append(out, row)
		}
	}
	return out
}

func landingFailureChecks(t *testing.T, detail string) []FailureCheck {
	t.Helper()
	var checks []FailureCheck
	if err := json.Unmarshal([]byte(detail), &checks); err != nil {
		t.Fatalf("decoding broken detail %q: %v", detail, err)
	}
	return checks
}

func landingSetRequiredCI(env *landingTestEnv, branch string) {
	env.gh.setRequiredChecks(branch, github.RequiredChecks{
		Checks:  []github.RequiredCheck{{Context: "ci"}},
		Sources: []string{"branch_protection"},
	})
}

func landingSetCheckRun(env *landingTestEnv, sha, status, conclusion string, suiteID int64) {
	env.gh.setCheckRuns(sha, github.CheckRun{
		ID:           11,
		Name:         "ci",
		Status:       status,
		Conclusion:   conclusion,
		CheckSuiteID: suiteID,
		HeadSHA:      sha,
		StartedAt:    env.now.Add(-time.Minute),
		DetailsURL:   "https://example.test/checks/11",
	})
}

func landingSetPushFailure(env *landingTestEnv, sha, logText string) {
	landingSetCheckRun(env, sha, "completed", "failure", 77)
	env.gh.setWorkflowRuns(github.WorkflowRun{
		ID:           900,
		Name:         "ci",
		Event:        "push",
		Status:       "completed",
		Conclusion:   "failure",
		HeadSHA:      sha,
		CheckSuiteID: 77,
		URL:          "https://example.test/runs/900",
	})
	env.gh.setJobs(900, github.Job{
		ID:         77,
		RunID:      900,
		Name:       "ci",
		Status:     "completed",
		Conclusion: "failure",
		Labels:     []string{"ubuntu-latest"},
		URL:        "https://example.test/jobs/77",
	})
	if logText != "" {
		env.gh.setJobLog(77, logText)
	}
}

func landingEnqueueLandAction(t *testing.T, env *landingTestEnv, seg segmentRow) int64 {
	t.Helper()
	id, err := env.act.Enqueue(context.Background(), env.db, env.repo, actionIntent{
		Kind:      actionKindLand,
		Target:    seg.Target,
		SegmentID: seg.ID,
		Branch:    seg.Branch,
		Base:      seg.Base,
		Head:      seg.Head,
		SHA:       seg.Head,
	})
	if err != nil {
		t.Fatalf("enqueuing land action for segment %d: %v", seg.ID, err)
	}
	return id
}

func landingSeedLandAction(t *testing.T, env *landingTestEnv, seg segmentRow, status string, result actionResult) int64 {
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
		t.Fatalf("encoding land intent: %v", err)
	}
	resultJSON := ""
	if status != string(actionPending) {
		rawResult, err := json.Marshal(result)
		if err != nil {
			t.Fatalf("encoding land result: %v", err)
		}
		resultJSON = string(rawResult)
	}
	row := actionRow{
		Repo:    env.repo,
		Target:  seg.Target,
		Kind:    actionKindLand,
		Intent:  string(rawIntent),
		Result:  resultJSON,
		Status:  status,
		Created: env.now,
	}
	if status == string(actionDone) {
		finished := env.now
		row.Finished = &finished
	}
	id, err := env.st.insertAction(env.db, row)
	if err != nil {
		t.Fatalf("seeding land action: %v", err)
	}
	return id
}

// TestLandingSequentialAndWait checks ordered landing, predecessor waiting and the landing preconditions.
func TestLandingSequentialAndWait(t *testing.T) {
	t.Run("lands in order and enqueues cleanup", func(t *testing.T) {
		env := newLandingTestEnv(t, nil)
		env.gh.setBranch("main", "base-0")
		env.seedTarget(t, "main", "base-0", func(row *targetRow) { row.NextBase = "head-2" })
		pr1 := 201
		seg1 := env.seedSegment(t, "main", "train/main/1", "base-0", "head-1", "passed", "segment", &pr1, env.now.Add(-90*time.Second))
		seg2 := env.seedSegment(t, "main", "train/main/2", "head-1", "head-2", "passed", "segment", nil, env.now.Add(-30*time.Second))

		if err := env.svc.TickNow(context.Background(), "main"); err != nil {
			t.Fatalf("first TickNow: %v", err)
		}
		target := env.loadTarget(t, "main")
		if target.TargetHead != "head-1" || target.LastLandedHead != "head-1" || target.NextBase != "head-2" {
			t.Errorf("target after first landing = %+v", target)
		}
		if target.ObservedAt == nil || !target.ObservedAt.Equal(env.now) || !target.Updated.Equal(env.now) {
			t.Errorf("target timestamps observed=%v updated=%v, want %v", target.ObservedAt, target.Updated, env.now)
		}
		got1 := env.loadSegment(t, seg1.ID)
		if got1.State != "landed" || got1.Ended == nil || !got1.Ended.Equal(env.now) {
			t.Errorf("seg1 = state %q ended %v, want landed at %v", got1.State, got1.Ended, env.now)
		}
		got2 := env.loadSegment(t, seg2.ID)
		if got2.State != "passed" || got2.Ended != nil {
			t.Errorf("seg2 = state %q ended %v, want waiting passed", got2.State, got2.Ended)
		}
		events := env.events(t, "main")
		if len(events) != 1 || events[0].Type != "segment_landed" {
			t.Fatalf("events after first landing = %+v", events)
		}
		event := events[0]
		if event.SegmentID != seg1.ID || event.Base != "base-0" || event.Head != "head-1" || event.DurationSeconds != 90 {
			t.Errorf("segment_landed = %+v", event)
		}
		if !event.LandedAt.Equal(env.now) {
			t.Errorf("landed_at = %v, want %v", event.LandedAt, env.now)
		}
		if attempts := env.gh.updateRefAttempts(); len(attempts) != 1 || attempts[0].Branch != "main" || attempts[0].SHA != "head-1" {
			t.Errorf("UpdateRef attempts = %+v, want main->head-1", attempts)
		}
		actions := env.actionRows(t, "main")
		lands := landingActionsByKind(actions, "land")
		if len(lands) != 1 || lands[0].Status != string(actionDone) {
			t.Fatalf("land actions = %+v, want one done", lands)
		}
		intent := landingDecodeAction(t, lands[0])
		if landingIntentInt(t, intent, "segment_id") != seg1.ID || intent["target"] != "main" || intent["branch"] != seg1.Branch || intent["base"] != "base-0" || intent["head"] != "head-1" || intent["sha"] != "head-1" {
			t.Errorf("land intent = %+v", intent)
		}
		if result := landingActionResult(t, lands[0]); result.HeadSHA != "head-1" {
			t.Errorf("land result = %+v, want head_sha head-1", result)
		}
		closes := landingActionsByKind(actions, "close_check_request")
		if len(closes) != 1 {
			t.Fatalf("close_check_request actions = %+v, want one", closes)
		}
		closeIntent := landingDecodeAction(t, closes[0])
		if landingIntentInt(t, closeIntent, "number") != int64(pr1) || closeIntent["branch"] != "train/main/1" || closeIntent["head"] != "head-1" {
			t.Errorf("close intent = %+v", closeIntent)
		}
		deletes := landingActionsByKind(actions, "delete_branch")
		if len(deletes) != 1 {
			t.Fatalf("delete_branch actions = %+v, want one", deletes)
		}
		deleteIntent := landingDecodeAction(t, deletes[0])
		if landingIntentInt(t, deleteIntent, "segment_id") != seg1.ID || deleteIntent["branch"] != "train/main/1" || deleteIntent["target"] != "main" || deleteIntent["head"] != "head-1" {
			t.Errorf("delete branch intent = %+v", deleteIntent)
		}
		env.waitIdle(t)
		if closed := env.gh.closedCheckRequests(); len(closed) != 1 || closed[0] != pr1 {
			t.Errorf("closed check requests = %v, want [%d]", closed, pr1)
		}
		if deleted := env.gh.deletedBranchCalls(); len(deleted) != 1 || deleted[0] != "train/main/1" {
			t.Errorf("deleted branches = %v, want [train/main/1]", deleted)
		}

		if err := env.svc.TickNow(context.Background(), "main"); err != nil {
			t.Fatalf("second TickNow: %v", err)
		}
		target = env.loadTarget(t, "main")
		if target.TargetHead != "head-2" || target.LastLandedHead != "head-2" || target.NextBase != "head-2" {
			t.Errorf("target after second landing = %+v", target)
		}
		if got2 = env.loadSegment(t, seg2.ID); got2.State != "landed" || got2.Ended == nil {
			t.Errorf("seg2 = state %q ended %v, want landed", got2.State, got2.Ended)
		}
		events = env.events(t, "main")
		if len(events) != 2 || events[1].Type != "segment_landed" || events[1].SegmentID != seg2.ID || events[1].DurationSeconds != 30 {
			t.Errorf("events after second landing = %+v", events)
		}
		if attempts := env.gh.updateRefAttempts(); len(attempts) != 2 || attempts[1].SHA != "head-2" {
			t.Errorf("UpdateRef attempts = %+v, want second head-2", attempts)
		}
		env.waitIdle(t)
	})

	for _, blockingState := range []string{"accepted", "checking", "failed"} {
		blockingState := blockingState
		t.Run("later passed segment waits behind "+blockingState, func(t *testing.T) {
			env := newLandingTestEnv(t, nil)
			env.gh.setBranch("main", "base-0")
			env.seedTarget(t, "main", "base-0", func(row *targetRow) { row.NextBase = "head-2" })
			env.seedSegment(t, "main", "train/main/1", "base-0", "head-1", blockingState, "segment", nil, env.now)
			seg2 := env.seedSegment(t, "main", "train/main/2", "head-1", "head-2", "passed", "segment", nil, env.now)

			if err := env.svc.TickNow(context.Background(), "main"); err != nil {
				t.Fatalf("TickNow: %v", err)
			}
			if got := env.loadSegment(t, seg2.ID); got.State != "passed" || got.Ended != nil {
				t.Errorf("later segment = state %q ended %v, want waiting passed", got.State, got.Ended)
			}
			target := env.loadTarget(t, "main")
			if target.TargetHead != "base-0" || target.LastLandedHead != "base-0" {
				t.Errorf("target changed while predecessor open: %+v", target)
			}
			if attempts := env.gh.updateRefAttempts(); len(attempts) != 0 {
				t.Errorf("UpdateRef attempts = %+v, want none", attempts)
			}
			if actions := env.actionRows(t, "main"); len(actions) != 0 {
				t.Errorf("actions = %+v, want none", actions)
			}
			if events := env.events(t, "main"); len(events) != 0 {
				t.Errorf("events = %+v, want none", events)
			}
		})
	}

	t.Run("paused target waits", func(t *testing.T) {
		env := newLandingTestEnv(t, nil)
		env.gh.setBranch("main", "base-0")
		pausedAt := env.now.Add(-time.Minute)
		env.seedTarget(t, "main", "base-0", func(row *targetRow) {
			row.Paused = true
			row.PausedSince = &pausedAt
			row.PausedReason = "maintenance"
		})
		seg := env.seedSegment(t, "main", "train/main/1", "base-0", "head-1", "passed", "segment", nil, env.now)

		if err := env.svc.TickNow(context.Background(), "main"); err != nil {
			t.Fatalf("TickNow: %v", err)
		}
		if got := env.loadSegment(t, seg.ID); got.State != "passed" || got.Ended != nil {
			t.Errorf("paused segment = state %q ended %v, want passed", got.State, got.Ended)
		}
		if attempts := env.gh.updateRefAttempts(); len(attempts) != 0 {
			t.Errorf("UpdateRef attempts = %+v, want none", attempts)
		}
		if events := env.events(t, "main"); len(events) != 0 {
			t.Errorf("events = %+v, want none", events)
		}
	})

	t.Run("target head not equal base waits", func(t *testing.T) {
		env := newLandingTestEnv(t, nil)
		env.gh.setBranch("main", "other-head")
		env.seedTarget(t, "main", "other-head", nil)
		seg := env.seedSegment(t, "main", "train/main/1", "base-0", "head-1", "passed", "segment", nil, env.now)

		if err := env.svc.TickNow(context.Background(), "main"); err != nil {
			t.Fatalf("TickNow: %v", err)
		}
		if got := env.loadSegment(t, seg.ID); got.State != "passed" || got.Ended != nil {
			t.Errorf("segment = state %q ended %v, want passed", got.State, got.Ended)
		}
		if attempts := env.gh.updateRefAttempts(); len(attempts) != 0 {
			t.Errorf("UpdateRef attempts = %+v, want none", attempts)
		}
		if events := env.events(t, "main"); len(events) != 0 {
			t.Errorf("events = %+v, want none", events)
		}
	})
}

// TestLandingIntentPersistedBeforeRemote checks the land intent is committed before UpdateRef runs and landing state follows.
func TestLandingIntentPersistedBeforeRemote(t *testing.T) {
	env := newLandingTestEnv(t, nil)
	env.gh.setBranch("main", "base-0")
	env.seedTarget(t, "main", "base-0", nil)
	pr := 301
	seg := env.seedSegment(t, "main", "train/main/1", "base-0", "head-1", "passed", "segment", &pr, env.now)

	var mu sync.Mutex
	var intentRow actionRow
	var intentErr error
	var segAtCall segmentRow
	var segErr error
	var targetAtCall targetRow
	var targetFound bool
	var targetErr error
	var attemptsAtCall int
	env.gh.setUpdateRefFn(func(ctx context.Context, branch, sha string) error {
		mu.Lock()
		defer mu.Unlock()
		attemptsAtCall = len(env.gh.updateRefAttempts())
		if rows, last, err := func() ([]actionRow, actionRow, error) {
			var rows []actionRow
			if err := env.db.Table("actions").Where("repo = ? AND target = ? AND kind = ?", env.repo, "main", actionKindLand).Order("id ASC").Find(&rows).Error; err != nil {
				return nil, actionRow{}, err
			}
			if len(rows) == 0 {
				return nil, actionRow{}, errors.New("no land action visible")
			}
			return rows, rows[len(rows)-1], nil
		}(); err != nil {
			intentErr = err
		} else if len(rows) != 1 {
			intentErr = errors.New("expected a single land action")
		} else {
			intentRow = last
		}
		segAtCall, _, segErr = env.st.segmentByID(env.db, seg.ID)
		targetAtCall, targetFound, targetErr = env.st.targetByKey(env.db, env.repo, "main")
		return nil
	})

	if err := env.svc.TickNow(context.Background(), "main"); err != nil {
		t.Fatalf("TickNow: %v", err)
	}
	mu.Lock()
	defer mu.Unlock()
	if intentErr != nil {
		t.Fatalf("land intent during UpdateRef: %v", intentErr)
	}
	if attemptsAtCall != 1 {
		t.Errorf("attempts at update call = %d, want 1", attemptsAtCall)
	}
	if intentRow.Status != string(actionPending) {
		t.Errorf("land action status during UpdateRef = %q, want pending", intentRow.Status)
	}
	intent := landingDecodeAction(t, intentRow)
	if landingIntentInt(t, intent, "segment_id") != seg.ID || intent["sha"] != "head-1" || intent["head"] != "head-1" || intent["base"] != "base-0" || intent["branch"] != "train/main/1" {
		t.Errorf("land intent during UpdateRef = %+v", intent)
	}
	if segErr != nil || segAtCall.State != "passed" || segAtCall.Ended != nil {
		t.Errorf("segment during UpdateRef = %+v err=%v, want still passed", segAtCall, segErr)
	}
	if targetErr != nil || !targetFound || targetAtCall.LastLandedHead != "base-0" || targetAtCall.TargetHead != "base-0" {
		t.Errorf("target during UpdateRef = %+v found=%v err=%v, want unchanged base-0", targetAtCall, targetFound, targetErr)
	}
	got := env.loadSegment(t, seg.ID)
	if got.State != "landed" || got.Ended == nil || !got.Ended.Equal(env.now) {
		t.Errorf("segment after landing = %+v", got)
	}
	row := env.loadActionRow(t, intentRow.ID)
	if row.Status != string(actionDone) {
		t.Errorf("land action after success = %q, want done", row.Status)
	}
	if res := landingActionResult(t, row); res.HeadSHA != "head-1" {
		t.Errorf("land result = %+v, want head_sha head-1", res)
	}
	env.waitIdle(t)
	if closed := env.gh.closedCheckRequests(); len(closed) != 1 || closed[0] != pr {
		t.Errorf("closed check requests = %v, want [%d]", closed, pr)
	}
}

// TestLandingNonFastForwardConflict checks a 422 conflict leaves the target untouched and writes a new intent on the next tick.
func TestLandingNonFastForwardConflict(t *testing.T) {
	env := newLandingTestEnv(t, nil)
	env.gh.setBranch("main", "base-0")
	env.seedTarget(t, "main", "base-0", nil)
	seg := env.seedSegment(t, "main", "train/main/1", "base-0", "head-1", "passed", "segment", nil, env.now)
	env.gh.setUpdateRefFn(func(ctx context.Context, branch, sha string) error {
		return &github.Error{Kind: github.Conflict, Status: 422, Message: "Update is not a fast forward", CurrentHead: "remote-head"}
	})

	if err := env.svc.TickNow(context.Background(), "main"); err != nil {
		t.Fatalf("first TickNow: %v", err)
	}
	if got := env.loadSegment(t, seg.ID); got.State != "passed" || got.Ended != nil {
		t.Errorf("segment after conflict = state %q ended %v, want passed", got.State, got.Ended)
	}
	target := env.loadTarget(t, "main")
	if target.TargetHead != "base-0" || target.LastLandedHead != "base-0" || target.NextBase != "base-0" {
		t.Errorf("target after conflict = %+v, want unchanged base-0", target)
	}
	if head := landingBranchHead(t, env, "main"); head != "base-0" {
		t.Errorf("remote target head = %q, want base-0", head)
	}
	if attempts := env.gh.updateRefAttempts(); len(attempts) != 1 {
		t.Fatalf("UpdateRef attempts after conflict = %d, want 1", len(attempts))
	}
	lands := landingActionsByKind(env.actionRows(t, "main"), "land")
	if len(lands) != 1 {
		t.Fatalf("land actions after conflict = %+v, want 1", lands)
	}
	if lands[0].Status != string(actionFailed) {
		t.Errorf("conflict action status = %q, want failed", lands[0].Status)
	}
	result := landingActionResult(t, lands[0])
	if result.ErrorKind != "conflict" || result.ConflictHead != "remote-head" || !strings.Contains(result.Error, "fast forward") {
		t.Errorf("conflict result = %+v", result)
	}
	if events := env.events(t, "main"); len(events) != 0 {
		t.Errorf("events after conflict = %+v, want none", events)
	}

	if err := env.svc.TickNow(context.Background(), "main"); err != nil {
		t.Fatalf("second TickNow: %v", err)
	}
	if attempts := env.gh.updateRefAttempts(); len(attempts) != 2 {
		t.Errorf("UpdateRef attempts after second tick = %d, want 2", len(attempts))
	}
	lands = landingActionsByKind(env.actionRows(t, "main"), "land")
	if len(lands) != 2 || lands[1].Status != string(actionFailed) {
		t.Errorf("land actions after second tick = %+v, want two failed", lands)
	}
	if got := env.loadSegment(t, seg.ID); got.State != "passed" || got.Ended != nil {
		t.Errorf("segment after second tick = state %q ended %v, want passed", got.State, got.Ended)
	}
	if events := env.events(t, "main"); len(events) != 0 {
		t.Errorf("events after second tick = %+v, want none", events)
	}
}

// TestLandingConflictRetriesWhenTargetReturnsToBase checks a conflict is retried when the next tick still reads the base as target head.
func TestLandingConflictRetriesWhenTargetReturnsToBase(t *testing.T) {
	env := newLandingTestEnv(t, nil)
	env.gh.setBranch("main", "base-0")
	env.seedTarget(t, "main", "base-0", nil)
	seg := env.seedSegment(t, "main", "train/main/1", "base-0", "head-1", "passed", "segment", nil, env.now)
	var mu sync.Mutex
	attempts := 0
	env.gh.setUpdateRefFn(func(ctx context.Context, branch, sha string) error {
		mu.Lock()
		attempts++
		n := attempts
		mu.Unlock()
		if n == 1 {
			return &github.Error{Kind: github.Conflict, Status: 422, Message: "Update is not a fast forward", CurrentHead: "remote-head"}
		}
		return nil
	})

	requireTickNoError(t, env.svc.TickNow(context.Background(), "main"))
	first := landingActionsByKind(env.actionRows(t, "main"), "land")
	if len(first) != 1 || first[0].Status != string(actionFailed) {
		t.Fatalf("land actions after conflict = %+v, want one failed", first)
	}
	if res := landingActionResult(t, first[0]); res.ErrorKind != "conflict" || res.ConflictHead != "remote-head" {
		t.Fatalf("conflict result = %+v, want conflict remote-head", res)
	}
	if got := env.loadSegment(t, seg.ID); got.State != "passed" || got.Ended != nil {
		t.Fatalf("segment after conflict = state %q ended %v, want passed", got.State, got.Ended)
	}

	requireTickNoError(t, env.svc.TickNow(context.Background(), "main"))
	if got := env.loadSegment(t, seg.ID); got.State != "landed" || got.Ended == nil {
		t.Fatalf("segment after retry = %+v, want landed", got)
	}
	if attempts := env.gh.updateRefAttempts(); len(attempts) != 2 {
		t.Errorf("UpdateRef attempts = %d, want 2", len(attempts))
	}
	landedEvents := 0
	events := env.events(t, "main")
	for _, event := range events {
		if event.Type == "segment_landed" {
			landedEvents++
		}
	}
	if landedEvents != 1 {
		t.Errorf("segment_landed events = %d, all events = %+v, want exactly one", landedEvents, events)
	}
}

// TestLandingConflictWithExternalHeadVoidsInsteadOfRetry checks an external target head on the next tick voids the segment without another push.
func TestLandingConflictWithExternalHeadVoidsInsteadOfRetry(t *testing.T) {
	env := newLandingTestEnv(t, nil)
	env.gh.setBranch("main", "base-0")
	env.seedTarget(t, "main", "base-0", nil)
	seg := env.seedSegment(t, "main", "train/main/1", "base-0", "head-1", "passed", "segment", nil, env.now)
	var mu sync.Mutex
	attempts := 0
	env.gh.setUpdateRefFn(func(ctx context.Context, branch, sha string) error {
		mu.Lock()
		attempts++
		n := attempts
		mu.Unlock()
		if n == 1 {
			return &github.Error{Kind: github.Conflict, Status: 422, Message: "Update is not a fast forward", CurrentHead: "remote-head"}
		}
		return nil
	})

	requireTickNoError(t, env.svc.TickNow(context.Background(), "main"))
	env.gh.setBranch("main", "remote-head")
	requireTickNoError(t, env.svc.TickNow(context.Background(), "main"))

	if attempts := env.gh.updateRefAttempts(); len(attempts) != 1 {
		t.Errorf("UpdateRef attempts = %d, want 1 when target moved externally", len(attempts))
	}
	if got := env.loadSegment(t, seg.ID); got.State != "voided" {
		t.Errorf("segment after external head = %q, want voided", got.State)
	}
	var voided *Event
	events := env.events(t, "main")
	for i := range events {
		if events[i].Type == "segment_voided" && events[i].SegmentID == seg.ID {
			voided = &events[i]
		}
	}
	if voided == nil || voided.Reason != "target_changed" {
		t.Errorf("segment_voided = %+v, want reason target_changed; events = %+v", voided, events)
	}
}

// TestLandingLegacyConflictRecordAtBaseRetries checks an old conflict record does not block pushing when target head equals base.
func TestLandingLegacyConflictRecordAtBaseRetries(t *testing.T) {
	env := newLandingTestEnv(t, nil)
	env.gh.setBranch("main", "base-0")
	env.seedTarget(t, "main", "base-0", nil)
	seg := env.seedSegment(t, "main", "train/main/1", "base-0", "head-1", "passed", "segment", nil, env.now)
	landingSeedLandAction(t, env, seg, string(actionFailed), actionResult{
		Error:        "Update is not a fast forward",
		ErrorKind:    "conflict",
		ConflictHead: "remote-head",
	})

	requireTickNoError(t, env.svc.TickNow(context.Background(), "main"))
	if attempts := env.gh.updateRefAttempts(); len(attempts) != 1 {
		t.Errorf("UpdateRef attempts = %d, want 1", len(attempts))
	}
	if got := env.loadSegment(t, seg.ID); got.State != "landed" || got.Ended == nil {
		t.Errorf("segment after retry = %+v, want landed", got)
	}
	landedEvents := 0
	for _, event := range env.events(t, "main") {
		if event.Type == "segment_landed" {
			landedEvents++
		}
	}
	if landedEvents != 1 {
		t.Errorf("segment_landed events = %d, want 1", landedEvents)
	}
}

func landingBranchHead(t *testing.T, env *landingTestEnv, branch string) string {
	t.Helper()
	head, err := env.gh.BranchHead(context.Background(), branch)
	if err != nil {
		t.Fatalf("reading branch %s: %v", branch, err)
	}
	return head
}

// TestLandingBranchProtected checks branch protection keeps the segment passed, records the detail and retries later.
func TestLandingBranchProtected(t *testing.T) {
	env := newLandingTestEnv(t, nil)
	env.gh.setBranch("main", "base-0")
	env.seedTarget(t, "main", "base-0", nil)
	seg := env.seedSegment(t, "main", "train/main/1", "base-0", "head-1", "passed", "segment", nil, env.now)
	env.gh.setUpdateRefFn(func(ctx context.Context, branch, sha string) error {
		return &github.Error{Kind: github.BranchProtected, Status: 422, Message: "required status checks must pass"}
	})

	err := env.svc.TickNow(context.Background(), "main")
	if err == nil {
		t.Fatal("TickNow returned nil, want branch-protected problem")
	}
	code, status, _ := problemCode(t, err)
	if code != "urn:merge-train:branch-protected" || status != 409 {
		t.Errorf("problem = %s/%d, want urn:merge-train:branch-protected 409", code, status)
	}
	if got := env.loadSegment(t, seg.ID); got.State != "passed" || got.Ended != nil {
		t.Errorf("segment after protection = state %q ended %v, want passed", got.State, got.Ended)
	}
	target := env.loadTarget(t, "main")
	if target.TargetHead != "base-0" || target.LastLandedHead != "base-0" {
		t.Errorf("target after protection = %+v, want unchanged", target)
	}
	lands := landingActionsByKind(env.actionRows(t, "main"), "land")
	if len(lands) != 1 || lands[0].Status != string(actionFailed) {
		t.Fatalf("land actions after protection = %+v, want one failed", lands)
	}
	result := landingActionResult(t, lands[0])
	if result.ErrorKind != "branch-protected" || !strings.Contains(result.Error, "required status checks must pass") {
		t.Errorf("branch-protected result = %+v", result)
	}
	if events := env.events(t, "main"); len(events) != 0 {
		t.Errorf("events after protection = %+v, want none", events)
	}

	env.gh.setUpdateRefFn(nil)
	if err := env.svc.TickNow(context.Background(), "main"); err != nil {
		t.Fatalf("TickNow after permission fix: %v", err)
	}
	if got := env.loadSegment(t, seg.ID); got.State != "landed" {
		t.Errorf("segment after retry = %q, want landed", got.State)
	}
	lands = landingActionsByKind(env.actionRows(t, "main"), "land")
	if len(lands) != 2 || lands[0].Status != string(actionFailed) || lands[1].Status != string(actionDone) {
		t.Errorf("land actions after retry = %+v, want failed then done", lands)
	}
	if attempts := env.gh.updateRefAttempts(); len(attempts) != 2 {
		t.Errorf("UpdateRef attempts = %d, want 2", len(attempts))
	}
	env.waitIdle(t)
}

// TestLandingRequiredStatusCheckProtected checks a required status check 422 is classified as branch protection during landing.
func TestLandingRequiredStatusCheckProtected(t *testing.T) {
	const message = `Required status check "check" is failing.`
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusUnprocessableEntity)
		_, _ = w.Write([]byte(`{"message":"Required status check \"check\" is failing."}`))
	}))
	t.Cleanup(server.Close)

	env := newLandingTestEnv(t, nil)
	env.gh.setBranch("main", "base-0")
	env.seedTarget(t, "main", "base-0", nil)
	seg := env.seedSegment(t, "main", "train/main/1", "base-0", "head-1", "passed", "segment", nil, env.now)
	factory, err := github.New(github.Config{
		Owner:   env.cfg.GitHub.Owner,
		Repo:    env.cfg.GitHub.Repo,
		BaseURL: server.URL,
		Token:   "test-token",
		Now:     env.clk.Now,
		After:   env.clk.After,
	})
	if err != nil {
		t.Fatalf("creating real GitHub client: %v", err)
	}
	view := factory.View("main")
	env.gh.setUpdateRefFn(func(ctx context.Context, branch, sha string) error {
		return view.UpdateRef(ctx, branch, sha)
	})

	err = env.svc.TickNow(context.Background(), "main")
	if err == nil {
		t.Fatal("TickNow returned nil, want branch-protected problem")
	}
	code, status, _ := problemCode(t, err)
	if code != "urn:merge-train:branch-protected" || status != 409 {
		t.Errorf("problem = %s/%d, want urn:merge-train:branch-protected 409", code, status)
	}
	var perr *problem.Error
	if !errors.As(err, &perr) || perr == nil {
		t.Fatalf("error %v is not *problem.Error", err)
	}
	if !strings.Contains(perr.Detail, message) {
		t.Errorf("problem detail = %q, want it to contain %q", perr.Detail, message)
	}
	if got := env.loadSegment(t, seg.ID); got.State != "passed" || got.Ended != nil {
		t.Errorf("segment after rejection = state %q ended %v, want passed", got.State, got.Ended)
	}
	target := env.loadTarget(t, "main")
	if target.TargetHead != "base-0" || target.LastLandedHead != "base-0" {
		t.Errorf("target after rejection = %+v, want unchanged", target)
	}
	lands := landingActionsByKind(env.actionRows(t, "main"), "land")
	if len(lands) != 1 || lands[0].Status != string(actionFailed) {
		t.Fatalf("land actions after rejection = %+v, want one failed", lands)
	}
	result := landingActionResult(t, lands[0])
	if result.ErrorKind != "branch-protected" || !strings.Contains(result.Error, message) {
		t.Errorf("land result = %+v, want branch-protected with GitHub message", result)
	}
	statusResp, statusErr := env.svc.Status(context.Background(), StatusRequest{Target: "main"})
	if statusErr != nil {
		t.Fatalf("Status: %v", statusErr)
	}
	if len(statusResp.Segments) != 1 {
		t.Fatalf("status segments = %+v, want one", statusResp.Segments)
	}
	blocked := statusResp.Segments[0]
	if blocked.BlockedBy != "branch_protected" || blocked.BlockedDetail == nil || !strings.Contains(*blocked.BlockedDetail, message) {
		t.Errorf("status block = %s/%v, want branch_protected with message", blocked.BlockedBy, blocked.BlockedDetail)
	}
	env.waitIdle(t)
}

// TestLandingIdempotentHeadEqual checks a target head already at the segment head is recorded as landed without UpdateRef.
func TestLandingIdempotentHeadEqual(t *testing.T) {
	t.Run("marks landed and finishes pending intent", func(t *testing.T) {
		env := newLandingTestEnv(t, nil)
		env.gh.setBranch("main", "head-1")
		env.seedTarget(t, "main", "head-1", func(row *targetRow) {
			row.LastLandedHead = "base-0"
			row.NextBase = "head-1"
		})
		pr := 401
		seg := env.seedSegment(t, "main", "train/main/1", "base-0", "head-1", "passed", "segment", &pr, env.now.Add(-12*time.Second))
		rawIntent, err := json.Marshal(actionIntent{Kind: actionKindLand, Target: "main", SegmentID: seg.ID, Branch: seg.Branch, Base: seg.Base, Head: seg.Head, SHA: seg.Head})
		if err != nil {
			t.Fatalf("marshal intent: %v", err)
		}
		pendingID, err := env.st.insertAction(env.db, actionRow{
			Repo:    env.repo,
			Target:  "main",
			Kind:    actionKindLand,
			Intent:  string(rawIntent),
			Status:  string(actionPending),
			Created: env.now,
		})
		if err != nil {
			t.Fatalf("seed pending land action: %v", err)
		}

		if err := env.svc.TickNow(context.Background(), "main"); err != nil {
			t.Fatalf("TickNow: %v", err)
		}
		got := env.loadSegment(t, seg.ID)
		if got.State != "landed" || got.Ended == nil || !got.Ended.Equal(env.now) {
			t.Errorf("segment = state %q ended %v, want landed at %v", got.State, got.Ended, env.now)
		}
		target := env.loadTarget(t, "main")
		if target.TargetHead != "head-1" || target.LastLandedHead != "head-1" || target.NextBase != "head-1" {
			t.Errorf("target = %+v, want head-1/head-1/head-1", target)
		}
		if attempts := env.gh.updateRefAttempts(); len(attempts) != 0 {
			t.Errorf("UpdateRef attempts = %+v, want none", attempts)
		}
		events := env.events(t, "main")
		if len(events) != 1 || events[0].Type != "segment_landed" || events[0].SegmentID != seg.ID || events[0].DurationSeconds != 12 {
			t.Errorf("events = %+v", events)
		}
		lands := landingActionsByKind(env.actionRows(t, "main"), "land")
		if len(lands) != 1 || lands[0].ID != pendingID || lands[0].Status != string(actionDone) {
			t.Errorf("land actions = %+v, want pending action done", lands)
		}
		if res := landingActionResult(t, lands[0]); res.HeadSHA != "head-1" {
			t.Errorf("finished intent result = %+v", res)
		}
		cleanup := env.actionRows(t, "main")
		if len(cleanup) != 3 {
			t.Errorf("actions after idempotent landing = %+v, want land + close + delete", cleanup)
		}
		env.waitIdle(t)
		if closed := env.gh.closedCheckRequests(); len(closed) != 1 || closed[0] != pr {
			t.Errorf("closed check requests = %v, want [%d]", closed, pr)
		}
	})

	t.Run("no pending intent still records landing", func(t *testing.T) {
		env := newLandingTestEnv(t, nil)
		env.gh.setBranch("main", "head-1")
		env.seedTarget(t, "main", "head-1", func(row *targetRow) {
			row.LastLandedHead = "base-0"
			row.NextBase = "head-1"
		})
		seg := env.seedSegment(t, "main", "train/main/1", "base-0", "head-1", "passed", "segment", nil, env.now)

		if err := env.svc.TickNow(context.Background(), "main"); err != nil {
			t.Fatalf("TickNow: %v", err)
		}
		if got := env.loadSegment(t, seg.ID); got.State != "landed" {
			t.Errorf("segment state = %q, want landed", got.State)
		}
		if attempts := env.gh.updateRefAttempts(); len(attempts) != 0 {
			t.Errorf("UpdateRef attempts = %+v, want none", attempts)
		}
		if lands := landingActionsByKind(env.actionRows(t, "main"), "land"); len(lands) != 0 {
			t.Errorf("land actions = %+v, want none created", lands)
		}
	})
}

// TestLandingHandlerRegistration checks pending land intents are completed by tick.
func TestLandingHandlerRegistration(t *testing.T) {
	t.Run("tick completes pending land", func(t *testing.T) {
		env := newLandingTestEnv(t, nil)
		env.gh.setBranch("main", "base-0")
		env.seedTarget(t, "main", "base-0", func(row *targetRow) { row.NextBase = "head-1" })
		pr := 501
		seg := env.seedSegment(t, "main", "train/main/1", "base-0", "head-1", "passed", "segment", &pr, env.now)
		id := landingEnqueueLandAction(t, env, seg)
		if err := env.svc.TickNow(context.Background(), "main"); err != nil {
			t.Fatalf("TickNow: %v", err)
		}
		env.waitIdle(t)

		if attempts := env.gh.updateRefAttempts(); len(attempts) != 1 || attempts[0].Branch != "main" || attempts[0].SHA != "head-1" {
			t.Errorf("UpdateRef attempts = %+v, want main->head-1", attempts)
		}
		got := env.loadSegment(t, seg.ID)
		if got.State != "landed" || got.Ended == nil || !got.Ended.Equal(env.now) {
			t.Errorf("segment = %+v, want landed", got)
		}
		target := env.loadTarget(t, "main")
		if target.TargetHead != "head-1" || target.LastLandedHead != "head-1" || target.NextBase != "head-1" {
			t.Errorf("target = %+v", target)
		}
		events := env.events(t, "main")
		if len(events) != 1 || events[0].Type != "segment_landed" || events[0].SegmentID != seg.ID {
			t.Errorf("events = %+v, want segment_landed", events)
		}
		row := env.loadActionRow(t, id)
		if row.Status != string(actionDone) {
			t.Errorf("land action status = %q, want done", row.Status)
		}
		if res := landingActionResult(t, row); res.HeadSHA != "head-1" {
			t.Errorf("land result = %+v", res)
		}
		actions := env.actionRows(t, "main")
		if closes := landingActionsByKind(actions, "close_check_request"); len(closes) != 1 || closes[0].Status != string(actionDone) {
			t.Errorf("close actions = %+v, want one done", closes)
		}
		if deletes := landingActionsByKind(actions, "delete_branch"); len(deletes) != 1 || deletes[0].Status != string(actionDone) {
			t.Errorf("delete actions = %+v, want one done", deletes)
		}
		if closed := env.gh.closedCheckRequests(); len(closed) != 1 || closed[0] != pr {
			t.Errorf("closed check requests = %v", closed)
		}
		if deleted := env.gh.deletedBranchCalls(); len(deleted) != 1 || deleted[0] != "train/main/1" {
			t.Errorf("deleted branches = %v", deleted)
		}
	})

	t.Run("tick skips UpdateRef when target head matches", func(t *testing.T) {
		env := newLandingTestEnv(t, nil)
		env.gh.setBranch("main", "head-1")
		env.seedTarget(t, "main", "head-1", func(row *targetRow) {
			row.LastLandedHead = "base-0"
			row.NextBase = "head-1"
		})
		seg := env.seedSegment(t, "main", "train/main/1", "base-0", "head-1", "passed", "segment", nil, env.now)
		id := landingEnqueueLandAction(t, env, seg)
		if err := env.svc.TickNow(context.Background(), "main"); err != nil {
			t.Fatalf("TickNow: %v", err)
		}
		env.waitIdle(t)

		if attempts := env.gh.updateRefAttempts(); len(attempts) != 0 {
			t.Errorf("UpdateRef attempts = %+v, want none", attempts)
		}
		if got := env.loadSegment(t, seg.ID); got.State != "landed" {
			t.Errorf("segment state = %q, want landed", got.State)
		}
		if target := env.loadTarget(t, "main"); target.LastLandedHead != "head-1" {
			t.Errorf("target last_landed = %q, want head-1", target.LastLandedHead)
		}
		if row := env.loadActionRow(t, id); row.Status != string(actionDone) {
			t.Errorf("land action status = %q, want done", row.Status)
		}
	})
}

// TestBreakageOpenPendingChecks checks target check failures open breakage, pending checks do not, and detail shape is persisted.
func TestBreakageOpenPendingChecks(t *testing.T) {
	t.Run("pending checks do not open breakage", func(t *testing.T) {
		env := newLandingTestEnv(t, nil)
		env.gh.setBranch("main", "head-1")
		env.seedTarget(t, "main", "head-1", nil)
		landingSetRequiredCI(env, "main")
		landingSetCheckRun(env, "head-1", "in_progress", "", 77)

		if err := env.svc.TickNow(context.Background(), "main"); err != nil {
			t.Fatalf("TickNow: %v", err)
		}
		target := env.loadTarget(t, "main")
		if target.BrokenAt != nil || target.BrokenHead != "" || target.BrokenDetail != "" || target.BrokenLastPassed != "" {
			t.Errorf("target after pending checks = %+v, want healthy", target)
		}
		if events := env.events(t, "main"); len(events) != 0 {
			t.Errorf("events = %+v, want none", events)
		}
	})

	t.Run("completed failure opens breakage with failure detail", func(t *testing.T) {
		env := newLandingTestEnv(t, nil)
		env.gh.setBranch("main", "head-1")
		env.seedTarget(t, "main", "head-1", nil)
		landingSetRequiredCI(env, "main")
		landingSetPushFailure(env, "head-1", "=== RUN   TestTarget\n--- FAIL: TestTarget (0.01s)\n")

		if err := env.svc.TickNow(context.Background(), "main"); err != nil {
			t.Fatalf("TickNow: %v", err)
		}
		target := env.loadTarget(t, "main")
		if target.BrokenAt == nil || !target.BrokenAt.Equal(env.now) || target.BrokenHead != "head-1" {
			t.Fatalf("target breakage fields = %+v", target)
		}
		if target.FixSegmentID != nil || target.BrokenLastPassed != "" {
			t.Errorf("target fix=%v last_passed=%q, want nil/empty", target.FixSegmentID, target.BrokenLastPassed)
		}
		checks := landingFailureChecks(t, target.BrokenDetail)
		if len(checks) != 1 {
			t.Fatalf("broken detail checks = %+v, want 1", checks)
		}
		check := checks[0]
		if check.Check != "ci" || check.Source != "check_run" || check.RunID == nil || *check.RunID != 900 {
			t.Errorf("failure check = %+v", check)
		}
		if check.Job == nil || *check.Job != "ci" || check.Conclusion == nil || *check.Conclusion != "failure" {
			t.Errorf("failure job/conclusion = %+v", check)
		}
		if check.LogURL == nil || *check.LogURL != "https://example.test/jobs/77" {
			t.Errorf("failure log_url = %v", check.LogURL)
		}
		if len(check.Tests) != 1 || check.Tests[0] != "TestTarget" {
			t.Errorf("failure tests = %v, want [TestTarget]", check.Tests)
		}
		events := env.events(t, "main")
		if len(events) != 1 || events[0].Type != "target_breakage_opened" {
			t.Fatalf("events = %+v, want target_breakage_opened", events)
		}
		event := events[0]
		if !event.Since.Equal(env.now) || event.LastPassed != "" || len(event.Failing) != 1 || event.Failing[0].Check != "ci" {
			t.Errorf("breakage opened event = %+v", event)
		}
		payloads := env.eventPayloads(t, "main")
		if payloads[0]["target"] != "main" || payloads[0]["since"] != "2026-12-14T09:00:00Z" {
			t.Errorf("breakage opened payload = %+v", payloads[0])
		}
		if failing, ok := payloads[0]["failing"].([]any); !ok || len(failing) != 1 {
			t.Errorf("breakage opened failing = %#v", payloads[0]["failing"])
		}

		oldDetail := target.BrokenDetail
		landingSetCheckRun(env, "head-1", "in_progress", "", 77)
		if err := env.svc.TickNow(context.Background(), "main"); err != nil {
			t.Fatalf("TickNow with pending checks: %v", err)
		}
		after := env.loadTarget(t, "main")
		if after.BrokenAt == nil || !after.BrokenAt.Equal(env.now) || after.BrokenHead != "head-1" || after.BrokenDetail != oldDetail {
			t.Errorf("breakage changed on pending checks: %+v", after)
		}
		if events := env.events(t, "main"); len(events) != 1 {
			t.Errorf("events after pending checks = %+v, want still one opened", events)
		}
	})
}

// TestBreakageEvidencePushMapping checks target breakage evidence maps only push runs and remains unaffected by PR-only check-runs.
func TestBreakageEvidencePushMapping(t *testing.T) {
	t.Run("PR-only failure opens breakage with null evidence links", func(t *testing.T) {
		env := newLandingTestEnv(t, nil)
		env.gh.setBranch("main", "head-1")
		env.seedTarget(t, "main", "head-1", nil)
		landingSetRequiredCI(env, "main")
		env.gh.setCheckRuns("head-1", github.CheckRun{
			ID:           11,
			Name:         "ci",
			Status:       "completed",
			Conclusion:   "failure",
			CheckSuiteID: 77,
			HeadSHA:      "head-1",
			StartedAt:    env.now.Add(-time.Minute),
			DetailsURL:   "https://example.test/pr-jobs/81",
		})
		env.gh.setWorkflowRuns(github.WorkflowRun{
			ID:           800,
			Name:         "ci",
			Event:        "pull_request",
			Status:       "completed",
			Conclusion:   "failure",
			HeadSHA:      "head-1",
			CheckSuiteID: 77,
			PullRequests: []int{42},
			URL:          "https://example.test/runs/800",
		})
		env.gh.setJobs(800, github.Job{
			ID:         81,
			RunID:      800,
			Name:       "ci",
			Status:     "completed",
			Conclusion: "failure",
			URL:        "https://example.test/pr-jobs/81",
		})
		env.gh.setJobLog(81, "--- FAIL: TestPullRequest (0.01s)\n")

		if err := env.svc.TickNow(context.Background(), "main"); err != nil {
			t.Fatalf("TickNow: %v", err)
		}
		target := env.loadTarget(t, "main")
		if target.BrokenAt == nil || target.BrokenHead != "head-1" {
			t.Fatalf("target breakage fields = %+v, want broken at head-1", target)
		}
		checks := landingFailureChecks(t, target.BrokenDetail)
		if len(checks) != 1 {
			t.Fatalf("broken detail checks = %+v, want 1", checks)
		}
		landingAssertUnmappedTargetCheck(t, "broken detail", checks[0])

		events := env.events(t, "main")
		if len(events) != 1 || events[0].Type != "target_breakage_opened" {
			t.Fatalf("events = %+v, want target_breakage_opened", events)
		}
		if len(events[0].Failing) != 1 {
			t.Fatalf("breakage opened failing = %+v, want 1", events[0].Failing)
		}
		landingAssertUnmappedTargetCheck(t, "breakage opened event", events[0].Failing[0])

		payloads := env.eventPayloads(t, "main")
		failing, ok := payloads[0]["failing"].([]any)
		if !ok || len(failing) != 1 {
			t.Fatalf("breakage opened failing payload = %#v, want 1 entry", payloads[0]["failing"])
		}
		entry, ok := failing[0].(map[string]any)
		if !ok {
			t.Fatalf("breakage opened failing[0] = %#v, want object", failing[0])
		}
		for _, key := range []string{"run_id", "job", "log_url", "target_url"} {
			value, exists := entry[key]
			if !exists || value != nil {
				t.Errorf("target_breakage_opened.failing[0].%s = %#v (exists=%v), want null", key, value, exists)
			}
		}
		testsValue, ok := entry["tests"].([]any)
		if !ok || len(testsValue) != 0 {
			t.Errorf("target_breakage_opened.failing[0].tests = %#v, want []", entry["tests"])
		}
	})

	t.Run("matching push run maps push job over pull_request run", func(t *testing.T) {
		env := newLandingTestEnv(t, nil)
		env.gh.setBranch("main", "head-1")
		env.seedTarget(t, "main", "head-1", nil)
		landingSetRequiredCI(env, "main")
		landingSetCheckRun(env, "head-1", "completed", "failure", 77)
		env.gh.setWorkflowRuns(
			github.WorkflowRun{
				ID:           800,
				Name:         "ci",
				Event:        "pull_request",
				Status:       "completed",
				Conclusion:   "failure",
				HeadSHA:      "head-1",
				CheckSuiteID: 77,
				PullRequests: []int{42},
				URL:          "https://example.test/runs/800",
			},
			github.WorkflowRun{
				ID:           900,
				Name:         "ci",
				Event:        "push",
				Status:       "completed",
				Conclusion:   "failure",
				HeadSHA:      "head-1",
				CheckSuiteID: 77,
				URL:          "https://example.test/runs/900",
			},
		)
		env.gh.setJobs(800, github.Job{
			ID: 81, RunID: 800, Name: "ci", Status: "completed", Conclusion: "failure",
			URL: "https://example.test/pr-jobs/81",
		})
		env.gh.setJobs(900, github.Job{
			ID: 91, RunID: 900, Name: "ci", Status: "completed", Conclusion: "failure",
			URL: "https://example.test/jobs/91",
		})
		env.gh.setJobLog(81, "--- FAIL: TestPullRequest (0.01s)\n")
		env.gh.setJobLog(91, "--- FAIL: TestPush (0.01s)\n")

		if err := env.svc.TickNow(context.Background(), "main"); err != nil {
			t.Fatalf("TickNow: %v", err)
		}
		target := env.loadTarget(t, "main")
		if target.BrokenAt == nil || target.BrokenHead != "head-1" {
			t.Fatalf("target breakage fields = %+v, want broken at head-1", target)
		}
		checks := landingFailureChecks(t, target.BrokenDetail)
		if len(checks) != 1 {
			t.Fatalf("broken detail checks = %+v, want 1", checks)
		}
		check := checks[0]
		evidenceRequireInt64Ptr(t, "target run_id", check.RunID, 900)
		evidenceRequireStringPtr(t, "target job", check.Job, "ci")
		evidenceRequireStringPtr(t, "target log_url", check.LogURL, "https://example.test/jobs/91")
		if len(check.Tests) != 1 || check.Tests[0] != "TestPush" {
			t.Errorf("target tests = %v, want [TestPush]", check.Tests)
		}
		events := env.events(t, "main")
		if len(events) != 1 || events[0].Type != "target_breakage_opened" || len(events[0].Failing) != 1 {
			t.Fatalf("events = %+v, want target_breakage_opened with one failing check", events)
		}
		eventCheck := events[0].Failing[0]
		evidenceRequireInt64Ptr(t, "event run_id", eventCheck.RunID, 900)
		evidenceRequireStringPtr(t, "event log_url", eventCheck.LogURL, "https://example.test/jobs/91")
	})

	t.Run("push run without same-name job falls back to push run URL", func(t *testing.T) {
		const (
			detailsURL = "https://example.test/pr-jobs/81"
			prRunURL   = "https://example.test/runs/800"
			pushRunURL = "https://example.test/runs/900"
		)
		env := newLandingTestEnv(t, nil)
		env.gh.setBranch("main", "head-1")
		env.seedTarget(t, "main", "head-1", nil)
		landingSetRequiredCI(env, "main")
		env.gh.setCheckRuns("head-1", github.CheckRun{
			ID:           21,
			Name:         "ci",
			Status:       "completed",
			Conclusion:   "failure",
			CheckSuiteID: 77,
			HeadSHA:      "head-1",
			StartedAt:    env.now.Add(-time.Minute),
			DetailsURL:   detailsURL,
		})
		env.gh.setWorkflowRuns(
			github.WorkflowRun{
				ID:           800,
				Name:         "ci",
				Event:        "pull_request",
				Status:       "completed",
				Conclusion:   "failure",
				HeadSHA:      "head-1",
				CheckSuiteID: 77,
				PullRequests: []int{42},
				URL:          prRunURL,
			},
			github.WorkflowRun{
				ID:           900,
				Name:         "ci",
				Event:        "push",
				Status:       "completed",
				Conclusion:   "failure",
				HeadSHA:      "head-1",
				CheckSuiteID: 77,
				URL:          pushRunURL,
			},
		)
		env.gh.setJobs(800, github.Job{
			ID: 81, RunID: 800, Name: "ci", Status: "completed", Conclusion: "failure",
			URL: detailsURL,
		})
		env.gh.setJobs(900, github.Job{
			ID: 91, RunID: 900, Name: "build", Status: "completed", Conclusion: "failure",
			URL: "https://example.test/jobs/91",
		})
		env.gh.setJobLog(81, "--- FAIL: TestPullRequest (0.01s)\n")
		env.gh.setJobLog(91, "--- FAIL: TestBuildOnly (0.01s)\n")

		if err := env.svc.TickNow(context.Background(), "main"); err != nil {
			t.Fatalf("TickNow: %v", err)
		}
		target := env.loadTarget(t, "main")
		if target.BrokenAt == nil || target.BrokenHead != "head-1" {
			t.Fatalf("target breakage fields = %+v, want broken at head-1", target)
		}
		checks := landingFailureChecks(t, target.BrokenDetail)
		if len(checks) != 1 {
			t.Fatalf("broken detail checks = %+v, want 1", checks)
		}
		check := checks[0]
		if check.Check != "ci" || check.Source != "check_run" || check.AppID != 0 {
			t.Errorf("target check = %+v, want ci/check_run/app 0", check)
		}
		evidenceRequireStringPtr(t, "target conclusion", check.Conclusion, "failure")
		evidenceRequireInt64Ptr(t, "target run_id", check.RunID, 900)
		evidenceRequireNilString(t, "target job", check.Job)
		evidenceRequireStringPtr(t, "target log_url", check.LogURL, pushRunURL)
		evidenceRequireNilString(t, "target target_url", check.TargetURL)
		if check.Tests == nil || len(check.Tests) != 0 {
			t.Errorf("target tests = %#v, want empty non-nil slice", check.Tests)
		}
		if check.LogURL != nil && (*check.LogURL == detailsURL || *check.LogURL == prRunURL) {
			t.Errorf("target log_url = %q, want push run URL %q, not %q or PR run %q", *check.LogURL, pushRunURL, detailsURL, prRunURL)
		}
		if check.RunID != nil && *check.RunID == 800 {
			t.Errorf("target run_id = %d, want push run 900, not PR run 800", *check.RunID)
		}
		if strings.Contains(target.BrokenDetail, detailsURL) || strings.Contains(target.BrokenDetail, prRunURL) {
			t.Errorf("broken detail leaks non-push links: %s", target.BrokenDetail)
		}
		events := env.events(t, "main")
		if len(events) != 1 || events[0].Type != "target_breakage_opened" || len(events[0].Failing) != 1 {
			t.Fatalf("events = %+v, want target_breakage_opened with one failing check", events)
		}
		eventCheck := events[0].Failing[0]
		evidenceRequireInt64Ptr(t, "event run_id", eventCheck.RunID, 900)
		evidenceRequireNilString(t, "event job", eventCheck.Job)
		evidenceRequireStringPtr(t, "event log_url", eventCheck.LogURL, pushRunURL)
		evidenceRequireNilString(t, "event target_url", eventCheck.TargetURL)
		if eventCheck.Tests == nil || len(eventCheck.Tests) != 0 {
			t.Errorf("event tests = %#v, want empty non-nil slice", eventCheck.Tests)
		}
	})

	t.Run("push run same-name job with empty URL falls back to push run URL", func(t *testing.T) {
		const (
			detailsURL = "https://example.test/pr-jobs/82"
			prRunURL   = "https://example.test/runs/802"
			pushRunURL = "https://example.test/runs/902"
		)
		env := newLandingTestEnv(t, nil)
		env.gh.setBranch("main", "head-1")
		env.seedTarget(t, "main", "head-1", nil)
		landingSetRequiredCI(env, "main")
		env.gh.setCheckRuns("head-1", github.CheckRun{
			ID:           22,
			Name:         "ci",
			Status:       "completed",
			Conclusion:   "failure",
			CheckSuiteID: 77,
			HeadSHA:      "head-1",
			StartedAt:    env.now.Add(-time.Minute),
			DetailsURL:   detailsURL,
		})
		env.gh.setWorkflowRuns(
			github.WorkflowRun{
				ID:           802,
				Name:         "ci",
				Event:        "pull_request",
				Status:       "completed",
				Conclusion:   "failure",
				HeadSHA:      "head-1",
				CheckSuiteID: 77,
				PullRequests: []int{42},
				URL:          prRunURL,
			},
			github.WorkflowRun{
				ID:           902,
				Name:         "ci",
				Event:        "push",
				Status:       "completed",
				Conclusion:   "failure",
				HeadSHA:      "head-1",
				CheckSuiteID: 77,
				URL:          pushRunURL,
			},
		)
		env.gh.setJobs(802, github.Job{
			ID: 82, RunID: 802, Name: "ci", Status: "completed", Conclusion: "failure",
			URL: detailsURL,
		})
		env.gh.setJobs(902, github.Job{
			ID: 92, RunID: 902, Name: "ci", Status: "completed", Conclusion: "failure",
			URL: "",
		})
		env.gh.setJobLog(82, "--- FAIL: TestPullRequest (0.01s)\n")
		env.gh.setJobLog(92, "--- FAIL: TestPush (0.01s)\n")

		if err := env.svc.TickNow(context.Background(), "main"); err != nil {
			t.Fatalf("TickNow: %v", err)
		}
		target := env.loadTarget(t, "main")
		if target.BrokenAt == nil || target.BrokenHead != "head-1" {
			t.Fatalf("target breakage fields = %+v, want broken at head-1", target)
		}
		checks := landingFailureChecks(t, target.BrokenDetail)
		if len(checks) != 1 {
			t.Fatalf("broken detail checks = %+v, want 1", checks)
		}
		check := checks[0]
		if check.Check != "ci" || check.Source != "check_run" || check.AppID != 0 {
			t.Errorf("target check = %+v, want ci/check_run/app 0", check)
		}
		evidenceRequireStringPtr(t, "target conclusion", check.Conclusion, "failure")
		evidenceRequireInt64Ptr(t, "target run_id", check.RunID, 902)
		evidenceRequireStringPtr(t, "target job", check.Job, "ci")
		evidenceRequireStringPtr(t, "target log_url", check.LogURL, pushRunURL)
		evidenceRequireNilString(t, "target target_url", check.TargetURL)
		if len(check.Tests) != 1 || check.Tests[0] != "TestPush" {
			t.Errorf("target tests = %v, want [TestPush]", check.Tests)
		}
		if check.LogURL != nil && (*check.LogURL == detailsURL || *check.LogURL == prRunURL) {
			t.Errorf("target log_url = %q, want push run URL %q, not %q or PR run %q", *check.LogURL, pushRunURL, detailsURL, prRunURL)
		}
		if check.RunID != nil && *check.RunID == 802 {
			t.Errorf("target run_id = %d, want push run 902, not PR run 802", *check.RunID)
		}
		for _, test := range check.Tests {
			if test == "TestPullRequest" {
				t.Errorf("target tests = %v, want push job tests, not PR job test", check.Tests)
			}
		}
		if strings.Contains(target.BrokenDetail, detailsURL) || strings.Contains(target.BrokenDetail, prRunURL) {
			t.Errorf("broken detail leaks non-push links: %s", target.BrokenDetail)
		}
		events := env.events(t, "main")
		if len(events) != 1 || events[0].Type != "target_breakage_opened" || len(events[0].Failing) != 1 {
			t.Fatalf("events = %+v, want target_breakage_opened with one failing check", events)
		}
		eventCheck := events[0].Failing[0]
		evidenceRequireInt64Ptr(t, "event run_id", eventCheck.RunID, 902)
		evidenceRequireStringPtr(t, "event job", eventCheck.Job, "ci")
		evidenceRequireStringPtr(t, "event log_url", eventCheck.LogURL, pushRunURL)
		evidenceRequireNilString(t, "event target_url", eventCheck.TargetURL)
		if len(eventCheck.Tests) != 1 || eventCheck.Tests[0] != "TestPush" {
			t.Errorf("event tests = %v, want [TestPush]", eventCheck.Tests)
		}
	})

	t.Run("PR-only passing checks close breakage after fix landing", func(t *testing.T) {
		env := newLandingTestEnv(t, nil)
		env.gh.setBranch("main", "head-1")
		env.seedTarget(t, "main", "head-1", nil)
		landingSetRequiredCI(env, "main")
		landingSetCheckRun(env, "head-1", "completed", "failure", 77)
		env.gh.setWorkflowRuns(github.WorkflowRun{
			ID:           800,
			Name:         "ci",
			Event:        "pull_request",
			Status:       "completed",
			Conclusion:   "failure",
			HeadSHA:      "head-1",
			CheckSuiteID: 77,
			PullRequests: []int{42},
			URL:          "https://example.test/runs/800",
		})
		if err := env.svc.TickNow(context.Background(), "main"); err != nil {
			t.Fatalf("TickNow opening breakage: %v", err)
		}
		opened := env.loadTarget(t, "main")
		if opened.BrokenAt == nil || opened.BrokenHead != "head-1" {
			t.Fatalf("target after opening = %+v, want broken at head-1", opened)
		}
		openedAt := *opened.BrokenAt

		seg := env.seedSegment(t, "main", "train/main/fix", "head-1", "head-2", "passed", "urgent", nil, env.now)
		env.gh.setWorkflowRuns(github.WorkflowRun{
			ID:           801,
			Name:         "ci",
			Event:        "pull_request",
			Status:       "completed",
			Conclusion:   "success",
			HeadSHA:      "head-2",
			CheckSuiteID: 88,
			PullRequests: []int{43},
			URL:          "https://example.test/runs/801",
		})
		env.gh.setCheckRuns("head-2", github.CheckRun{
			ID:           12,
			Name:         "ci",
			Status:       "completed",
			Conclusion:   "success",
			CheckSuiteID: 88,
			HeadSHA:      "head-2",
			StartedAt:    env.now.Add(-time.Minute),
			DetailsURL:   "https://example.test/checks/12",
		})
		if err := env.svc.TickNow(context.Background(), "main"); err != nil {
			t.Fatalf("TickNow closing breakage: %v", err)
		}
		target := env.loadTarget(t, "main")
		if target.TargetHead != "head-2" {
			t.Fatalf("target head = %q, want head-2", target.TargetHead)
		}
		if target.BrokenAt != nil || target.BrokenHead != "" || target.BrokenDetail != "" || target.FixSegmentID != nil {
			t.Errorf("target after breakage close = %+v, want cleared", target)
		}
		var closed *Event
		events := env.events(t, "main")
		for i := range events {
			if events[i].Type == "target_breakage_closed" {
				closed = &events[i]
			}
		}
		if closed == nil {
			t.Fatalf("events = %+v, want target_breakage_closed", events)
		}
		if !closed.Since.Equal(openedAt) || !closed.ClosedAt.Equal(env.now) || closed.FixedBy == nil {
			t.Errorf("breakage closed event = %+v", closed)
		}
		if closed.FixedBy != nil && (closed.FixedBy.SegmentID != seg.ID || closed.FixedBy.Head != "head-2") {
			t.Errorf("fixed_by = %+v, want %d/head-2", closed.FixedBy, seg.ID)
		}
	})
}

func landingAssertUnmappedTargetCheck(t *testing.T, label string, check FailureCheck) {
	t.Helper()
	if check.Check != "ci" || check.Source != "check_run" || check.AppID != 0 {
		t.Errorf("%s check = %+v, want ci/check_run/app 0", label, check)
	}
	evidenceRequireStringPtr(t, label+" conclusion", check.Conclusion, "failure")
	evidenceRequireNilInt64Ptr(t, label+" run_id", check.RunID)
	evidenceRequireNilString(t, label+" job", check.Job)
	evidenceRequireNilString(t, label+" state", check.State)
	evidenceRequireNilString(t, label+" log_url", check.LogURL)
	evidenceRequireNilString(t, label+" target_url", check.TargetURL)
	if check.Tests == nil || len(check.Tests) != 0 {
		t.Errorf("%s tests = %#v, want empty non-nil slice", label, check.Tests)
	}
}

// TestBreakageLastPassedAndClose checks last_passed updates, pending close gating, ordinary landing and breakage closing.
func TestBreakageLastPassedAndClose(t *testing.T) {
	env := newLandingTestEnv(t, nil)
	env.gh.setBranch("main", "head-1")
	env.seedTarget(t, "main", "head-1", nil)
	landingSetRequiredCI(env, "main")
	landingSetCheckRun(env, "head-1", "completed", "success", 77)

	if err := env.svc.TickNow(context.Background(), "main"); err != nil {
		t.Fatalf("healthy TickNow: %v", err)
	}
	target := env.loadTarget(t, "main")
	if target.BrokenAt != nil || target.BrokenLastPassed != "head-1" {
		t.Fatalf("target after healthy pass = %+v, want last_passed head-1", target)
	}
	if events := env.events(t, "main"); len(events) != 0 {
		t.Errorf("healthy events = %+v, want none", events)
	}

	seg1 := env.seedSegment(t, "main", "train/main/1", "head-1", "head-2", "passed", "segment", nil, env.now)
	landingSetPushFailure(env, "head-2", "--- FAIL: TestHead2\n")
	if err := env.svc.TickNow(context.Background(), "main"); err != nil {
		t.Fatalf("landing TickNow: %v", err)
	}
	if got := env.loadSegment(t, seg1.ID); got.State != "landed" {
		t.Fatalf("seg1 state = %q, want landed", got.State)
	}
	target = env.loadTarget(t, "main")
	if target.BrokenAt == nil || target.BrokenHead != "head-2" || target.BrokenLastPassed != "head-1" {
		t.Errorf("target after breaking landing = %+v", target)
	}
	openedAt := *target.BrokenAt
	events := env.events(t, "main")
	if len(events) != 2 || events[0].Type != "segment_landed" || events[1].Type != "target_breakage_opened" {
		t.Fatalf("events after breaking landing = %+v", events)
	}
	if events[1].LastPassed != "head-1" || len(events[1].Failing) != 1 || events[1].Failing[0].Check != "ci" {
		t.Errorf("breakage opened event = %+v", events[1])
	}

	seg2 := env.seedSegment(t, "main", "train/main/2", "head-2", "head-3", "passed", "urgent", nil, env.now)
	landingSetCheckRun(env, "head-3", "in_progress", "", 77)
	if err := env.svc.TickNow(context.Background(), "main"); err != nil {
		t.Fatalf("fix landing TickNow: %v", err)
	}
	if got := env.loadSegment(t, seg2.ID); got.State != "landed" {
		t.Fatalf("seg2 state = %q, want landed", got.State)
	}
	target = env.loadTarget(t, "main")
	if target.BrokenAt == nil || target.BrokenHead != "head-2" || target.FixSegmentID == nil || *target.FixSegmentID != seg2.ID {
		t.Errorf("target after fix landing with pending checks = %+v, want still broken with fix segment", target)
	}
	if !target.BrokenAt.Equal(openedAt) {
		t.Errorf("breakage since changed to %v, want %v", target.BrokenAt, openedAt)
	}
	events = env.events(t, "main")
	if len(events) != 3 || events[2].Type != "segment_landed" || events[2].SegmentID != seg2.ID {
		t.Fatalf("events after fix landing = %+v, want second segment_landed only", events)
	}

	landingSetCheckRun(env, "head-3", "completed", "success", 77)
	if err := env.svc.TickNow(context.Background(), "main"); err != nil {
		t.Fatalf("closed breakage TickNow: %v", err)
	}
	target = env.loadTarget(t, "main")
	if target.BrokenAt != nil || target.BrokenHead != "" || target.BrokenDetail != "" || target.FixSegmentID != nil {
		t.Errorf("target after breakage close = %+v, want cleared", target)
	}
	if target.BrokenLastPassed != "head-3" {
		t.Errorf("last_passed after close = %q, want head-3", target.BrokenLastPassed)
	}
	events = env.events(t, "main")
	if len(events) != 4 || events[3].Type != "target_breakage_closed" {
		t.Fatalf("events after close = %+v", events)
	}
	closed := events[3]
	if !closed.Since.Equal(openedAt) || !closed.ClosedAt.Equal(env.now) || closed.FixedBy == nil {
		t.Errorf("breakage closed event = %+v", closed)
	}
	if closed.FixedBy != nil && (closed.FixedBy.SegmentID != seg2.ID || closed.FixedBy.Head != "head-3") {
		t.Errorf("fixed_by = %+v, want %d/head-3", closed.FixedBy, seg2.ID)
	}
	payloads := env.eventPayloads(t, "main")
	fixedBy, ok := payloads[3]["fixed_by"].(map[string]any)
	if !ok || landingIntentInt(t, fixedBy, "segment_id") != seg2.ID || fixedBy["head"] != "head-3" {
		t.Errorf("fixed_by payload = %#v", payloads[3]["fixed_by"])
	}
}

// TestBreakageCloseConditions checks close and continued failure conditions and ordinary versus urgent status gating.
func TestBreakageCloseConditions(t *testing.T) {
	t.Run("same broken head passing does not close", func(t *testing.T) {
		env := newLandingTestEnv(t, nil)
		env.gh.setBranch("main", "head-1")
		brokenAt := env.now.Add(-5 * time.Minute)
		env.seedTarget(t, "main", "head-1", func(row *targetRow) {
			row.BrokenAt = &brokenAt
			row.BrokenHead = "head-1"
			row.BrokenDetail = `[{"check":"ci","app_id":0,"source":"check_run","tests":[]}]`
		})
		landingSetRequiredCI(env, "main")
		landingSetCheckRun(env, "head-1", "completed", "success", 77)

		if err := env.svc.TickNow(context.Background(), "main"); err != nil {
			t.Fatalf("TickNow: %v", err)
		}
		target := env.loadTarget(t, "main")
		if target.BrokenAt == nil || !target.BrokenAt.Equal(brokenAt) || target.BrokenHead != "head-1" {
			t.Errorf("breakage cleared without head advance: %+v", target)
		}
		if events := env.events(t, "main"); len(events) != 0 {
			t.Errorf("events = %+v, want none", events)
		}
	})

	t.Run("advanced head failure keeps since and broken head but refreshes detail", func(t *testing.T) {
		env := newLandingTestEnv(t, nil)
		env.gh.setBranch("main", "head-2")
		brokenAt := env.now.Add(-10 * time.Minute)
		fixID := int64(5)
		env.seedTarget(t, "main", "head-2", func(row *targetRow) {
			row.BrokenAt = &brokenAt
			row.BrokenHead = "head-1"
			row.BrokenDetail = `[{"check":"old","app_id":0,"source":"check_run","tests":[]}]`
			row.BrokenLastPassed = "head-0"
			row.FixSegmentID = &fixID
		})
		landingSetRequiredCI(env, "main")
		landingSetPushFailure(env, "head-2", "--- FAIL: TestStillBroken\n")

		if err := env.svc.TickNow(context.Background(), "main"); err != nil {
			t.Fatalf("TickNow: %v", err)
		}
		target := env.loadTarget(t, "main")
		if target.BrokenAt == nil || !target.BrokenAt.Equal(brokenAt) || target.BrokenHead != "head-1" {
			t.Errorf("breakage identity changed = %+v", target)
		}
		if target.BrokenLastPassed != "head-0" {
			t.Errorf("last_passed = %q, want head-0", target.BrokenLastPassed)
		}
		checks := landingFailureChecks(t, target.BrokenDetail)
		if len(checks) != 1 || checks[0].Check != "ci" || len(checks[0].Tests) != 1 || checks[0].Tests[0] != "TestStillBroken" {
			t.Errorf("refreshed detail = %+v", checks)
		}
		if target.FixSegmentID == nil || *target.FixSegmentID != fixID {
			t.Errorf("fix_segment_id = %v, want %d preserved", target.FixSegmentID, fixID)
		}
		if events := env.events(t, "main"); len(events) != 0 {
			t.Errorf("events = %+v, want none (no new opened)", events)
		}
	})

	t.Run("normal segment blocked by breakage while urgent is not", func(t *testing.T) {
		env := newLandingTestEnv(t, nil)
		env.gh.setBranch("main", "head-1")
		brokenAt := env.now.Add(-2 * time.Minute)
		env.seedTarget(t, "main", "head-1", func(row *targetRow) {
			row.BrokenAt = &brokenAt
			row.BrokenHead = "head-1"
			row.BrokenDetail = `[{"check":"ci","app_id":0,"source":"check_run","tests":[]}]`
			row.NextBase = "head-3"
		})
		normal := env.seedSegment(t, "main", "train/main/1", "head-1", "head-2", "accepted", "segment", nil, env.now)
		urgent := env.seedSegment(t, "main", "train/main/2", "head-2", "head-3", "accepted", "urgent", nil, env.now)

		response, err := env.svc.statusSnapshotContext(context.Background(), "main")
		if err != nil {
			t.Fatalf("statusSnapshot: %v", err)
		}
		if response.Broken == nil || !response.Broken.Since.Equal(brokenAt) || response.Broken.LastPassed != "" {
			t.Errorf("status broken = %+v", response.Broken)
		}
		if len(response.Segments) != 2 {
			t.Fatalf("status segments = %+v, want 2", response.Segments)
		}
		if response.Segments[0].SegmentID != normal.ID || response.Segments[0].BlockedBy != "breakage" || response.Segments[0].BlockedDetail == nil {
			t.Errorf("normal segment block = %+v", response.Segments[0])
		}
		if response.Segments[1].SegmentID != urgent.ID || response.Segments[1].BlockedBy == "breakage" {
			t.Errorf("urgent segment = %+v, want not blocked by breakage", response.Segments[1])
		}
	})
}

// TestHookSegmentsVoidedReleasesReservations checks the segments voided hook releases only the listed arbiter reservations.
func TestHookSegmentsVoidedReleasesReservations(t *testing.T) {
	max := 5
	arb := newArbiter(nil, &max)
	now := supportTestTime
	arb.Submit(segmentCandidate{Target: "main", SegmentID: 1, Kind: "segment", AcceptedAt: now, Pools: map[string]int{"hosted": 1}})
	arb.Submit(segmentCandidate{Target: "main", SegmentID: 2, Kind: "segment", AcceptedAt: now, Pools: map[string]int{"hosted": 1}})
	arb.Submit(segmentCandidate{Target: "other", SegmentID: 3, Kind: "segment", AcceptedAt: now, Pools: map[string]int{"hosted": 1}})
	if grants := arb.Admit(now); len(grants) != 3 {
		t.Fatalf("grants = %+v, want 3", grants)
	}
	if pending := arb.ResourceView()["hosted"].Pending; pending != 3 {
		t.Fatalf("hosted pending = %d, want 3", pending)
	}

	hooks := &postCommitHooks{arb: arb}
	if err := hooks.SegmentsVoided(context.Background(), "main", []int64{1}); err != nil {
		t.Fatalf("SegmentsVoided: %v", err)
	}
	if pending := arb.ResourceView()["hosted"].Pending; pending != 2 {
		t.Errorf("hosted pending after first release = %d, want 2", pending)
	}
	arb.mu.Lock()
	_, main2Present := arb.reservations[arbiterReservationKey{Target: "main", SegmentID: 2, Pool: "hosted"}]
	_, otherPresent := arb.reservations[arbiterReservationKey{Target: "other", SegmentID: 3, Pool: "hosted"}]
	arb.mu.Unlock()
	if !main2Present || !otherPresent {
		t.Errorf("reservations after first release main2=%v other=%v, want both present", main2Present, otherPresent)
	}

	if err := hooks.SegmentsVoided(context.Background(), "main", []int64{2}); err != nil {
		t.Fatalf("SegmentsVoided second: %v", err)
	}
	if pending := arb.ResourceView()["hosted"].Pending; pending != 1 {
		t.Errorf("hosted pending after second release = %d, want 1", pending)
	}
}

// TestHookPendingActionsTriggersExecutorAfterCommit checks PendingActions kicks the executor only once the action row is committed.
func TestHookPendingActionsTriggersExecutorAfterCommit(t *testing.T) {
	env := newActionTestEnv(t, 0)
	var mu sync.Mutex
	calls := 0
	var observedStatus string
	env.act.Register(actionKindDeleteBranch, func(ctx context.Context, tx *gorm.DB, a actionRow) (actionResult, actionOutcome, error) {
		var current actionRow
		err := env.db.WithContext(ctx).Table("actions").Where("id = ?", a.ID).Take(&current).Error
		if err != nil {
			return actionResult{}, "", err
		}
		mu.Lock()
		calls++
		observedStatus = current.Status
		mu.Unlock()
		return actionResult{}, actionDone, nil
	})
	hooks := &postCommitHooks{act: env.act}

	tx := env.db.Begin()
	if tx.Error != nil {
		t.Fatalf("begin: %v", tx.Error)
	}
	id, err := env.act.Enqueue(context.Background(), tx, actionsTestRepo, actionIntent{
		Kind:      actionKindDeleteBranch,
		Target:    "main",
		SegmentID: 9,
		Branch:    "train/main/9",
		Head:      "head-9",
	})
	if err != nil {
		tx.Rollback()
		t.Fatalf("enqueue: %v", err)
	}
	if err := hooks.PendingActions(context.Background(), "main", []int64{id}); err != nil {
		tx.Rollback()
		t.Fatalf("PendingActions before commit: %v", err)
	}
	env.waitIdle(t)
	mu.Lock()
	if calls != 0 {
		mu.Unlock()
		t.Fatalf("handler called %d times before commit, want 0", calls)
	}
	mu.Unlock()
	if err := tx.Commit().Error; err != nil {
		t.Fatalf("commit: %v", err)
	}
	if err := hooks.PendingActions(context.Background(), "main", []int64{id}); err != nil {
		t.Fatalf("PendingActions after commit: %v", err)
	}
	env.waitIdle(t)
	mu.Lock()
	if calls != 1 {
		mu.Unlock()
		t.Fatalf("handler calls = %d, want 1", calls)
	}
	if observedStatus != string(actionPending) {
		mu.Unlock()
		t.Errorf("handler observed action status = %q, want pending", observedStatus)
	}
	mu.Unlock()
	row := env.actionRow(t, id)
	if row.Status != string(actionDone) {
		t.Errorf("action status = %q, want done", row.Status)
	}
}

// TestHookCleanupTargetMissingReleasesTargetState checks target_missing cleanup releases all target reservations and runtime maps.
func TestHookCleanupTargetMissingReleasesTargetState(t *testing.T) {
	max := 5
	arb := newArbiter([]string{"linux", "arm"}, &max)
	now := supportTestTime
	for _, candidate := range []segmentCandidate{
		{Target: "main", SegmentID: 1, Kind: "segment", AcceptedAt: now, Pools: map[string]int{"hosted": 1}},
		{Target: "main", SegmentID: 2, Kind: "segment", AcceptedAt: now, Pools: map[string]int{"hosted": 1}},
		{Target: "other", SegmentID: 3, Kind: "segment", AcceptedAt: now, Pools: map[string]int{"hosted": 1}},
	} {
		arb.Submit(candidate)
	}
	if grants := arb.Admit(now); len(grants) != 3 {
		t.Fatalf("grants = %+v, want 3", grants)
	}
	arb.Submit(segmentCandidate{Target: "main", SegmentID: 4, Kind: "segment", AcceptedAt: now, Pools: map[string]int{"hosted": 1}})
	arb.Submit(segmentCandidate{Target: "other", SegmentID: 5, Kind: "segment", AcceptedAt: now, Pools: map[string]int{"hosted": 1}})
	arb.ObserveJobs("main", 1, 101, []github.Job{{ID: 1, Name: "build", Status: "in_progress", Labels: []string{"ubuntu-latest"}}}, now)
	arb.ObserveJobs("other", 3, 103, []github.Job{{ID: 3, Name: "build", Status: "in_progress", Labels: []string{"ubuntu-latest"}}}, now)
	arb.ObserveJobs("main", 77, 0, []github.Job{{ID: 2, Name: "bad", Status: "in_progress", Labels: []string{"self-hosted", "linux", "arm"}}}, now)
	arb.mu.Lock()
	_, conflictSeeded := arb.conflicts[arbiterSegmentKey{Target: "main", SegmentID: 77}]
	arb.mu.Unlock()
	if !conflictSeeded {
		t.Fatal("conflict entry was not seeded")
	}

	actor := &targetActor{target: "main"}
	hooks := &postCommitHooks{arb: arb}
	state := &tickState{Target: targetRow{Target: "main"}}
	if err := hooks.CleanupTargetMissing(context.Background(), actor, state, voidOutcome{}); err != nil {
		t.Fatalf("CleanupTargetMissing: %v", err)
	}
	if pending := arb.ResourceView()["hosted"].Pending; pending != 1 {
		t.Errorf("hosted pending = %d, want 1 (other target only)", pending)
	}
	arb.mu.Lock()
	defer arb.mu.Unlock()
	for key := range arb.reservations {
		if key.Target == "main" {
			t.Errorf("reservation for missing target remains: %+v", key)
		}
	}
	for key := range arb.segments {
		if key.Target == "main" {
			t.Errorf("segment runtime for missing target remains: %+v", key)
		}
	}
	for key := range arb.conflicts {
		if key.Target == "main" {
			t.Errorf("conflict runtime for missing target remains: %+v", key)
		}
	}
	if _, ok := arb.demandHistory["main"]; ok {
		t.Error("demand history for missing target remains")
	}
	if _, ok := arb.demandHistory["other"]; !ok {
		t.Error("demand history for other target was cleared")
	}
	if _, ok := arb.reservations[arbiterReservationKey{Target: "other", SegmentID: 3, Pool: "hosted"}]; !ok {
		t.Error("other target reservation was cleared")
	}
	queueTargets := map[string]int{}
	for _, candidate := range arb.queue {
		queueTargets[candidate.Target]++
	}
	if queueTargets["main"] != 0 || queueTargets["other"] != 1 {
		t.Errorf("queue targets = %v, want only other segment", queueTargets)
	}
}

type landingFailingVoidHook struct {
	err error
}

func (h landingFailingVoidHook) SegmentsVoided(context.Context, string, []int64) error {
	return h.err
}

// TestHookErrorPreservesCommittedState checks a post-commit hook error is returned without rolling back voided state.
func TestHookErrorPreservesCommittedState(t *testing.T) {
	env := newLandingTestEnv(t, nil)
	env.gh.setBranch("main", "head-0")
	env.seedTarget(t, "main", "head-0", nil)
	pr := 601
	seg := env.seedSegment(t, "main", "train/main/1", "head-0", "head-1", "checking", "segment", &pr, env.now)
	run := runRow{SegmentID: seg.ID, GitHubRunID: 701, RunAttempt: 1, URL: "https://example.test/runs/701", Started: supportTimePtr(env.now)}
	supportInsertRun(t, env.db, env.st, &run)
	env.gh.setBranch("main", "new-head")
	hookErr := errors.New("segments hook failed")
	env.svc.voidSegmentHook = landingFailingVoidHook{err: hookErr}

	err := env.svc.TickNow(context.Background(), "main")
	if !errors.Is(err, hookErr) {
		t.Fatalf("TickNow error = %v, want %v", err, hookErr)
	}
	target := env.loadTarget(t, "main")
	if target.TargetHead != "new-head" || target.LastLandedHead != "new-head" || target.NextBase != "new-head" {
		t.Errorf("target rolled back: %+v", target)
	}
	if got := env.loadSegment(t, seg.ID); got.State != "voided" || got.Ended == nil {
		t.Errorf("segment rolled back: state %q ended %v", got.State, got.Ended)
	}
	events := env.events(t, "main")
	if len(events) < 2 || events[len(events)-1].Type != "target_changed_externally" {
		t.Errorf("events = %+v, want committed void and external event", events)
	}
	actions := env.actionRows(t, "main")
	if len(actions) != 2 {
		t.Errorf("actions = %+v, want close_check_request and cancel_run persisted", actions)
	}
	env.waitIdle(t)
}

// TestVoidTargetAfterCommitRunsHooks checks the post-commit void helper dispatches configured hooks.
func TestVoidTargetAfterCommitRunsHooks(t *testing.T) {
	env := newLandingTestEnv(t, nil)
	max := 5
	env.arb = newArbiter(nil, &max)
	now := env.now
	env.arb.Submit(segmentCandidate{Target: "main", SegmentID: 7, Kind: "segment", AcceptedAt: now, Pools: map[string]int{"hosted": 1}})
	env.arb.Admit(now)
	env.gh.setBranch("train/main/7", "head-7")
	actionID, err := env.act.Enqueue(context.Background(), env.db, env.repo, actionIntent{
		Kind:      actionKindDeleteBranch,
		Target:    "main",
		SegmentID: 7,
		Branch:    "train/main/7",
		Head:      "head-7",
	})
	if err != nil {
		t.Fatalf("enqueue delete action: %v", err)
	}
	oldHook := env.hook
	env.svc.voidSegmentHook = oldHook
	env.svc.pendingActionHook = oldHook
	oldHook.arb = env.arb

	outcome := voidOutcome{VoidedSegments: []int64{7}, ActionIDs: []int64{actionID}}
	if err := voidTargetAfterCommit(context.Background(), env.svc, "main", outcome); err != nil {
		t.Fatalf("voidTargetAfterCommit: %v", err)
	}
	if pending := env.arb.ResourceView()["hosted"].Pending; pending != 0 {
		t.Errorf("hosted pending after void hook = %d, want 0", pending)
	}
	env.waitIdle(t)
	row := env.loadActionRow(t, actionID)
	if row.Status != string(actionDone) {
		t.Errorf("action after PendingActions hook = %q, want done", row.Status)
	}
	if deleted := env.gh.deletedBranchCalls(); len(deleted) != 1 || deleted[0] != "train/main/7" {
		t.Errorf("deleted branches = %v, want [train/main/7]", deleted)
	}
}

// TestLandRecoveryReconcileCompletesLanding checks reconciling a pending land action whose remote head already matches completes local landing.
func TestLandRecoveryReconcileCompletesLanding(t *testing.T) {
	env := newLandingTestEnv(t, nil)
	env.gh.setBranch("main", "head-1")
	env.seedTarget(t, "main", "base-0", func(row *targetRow) {
		row.TargetHead = "base-0"
		row.LastLandedHead = "base-0"
		row.NextBase = "head-1"
	})
	pr := 701
	seg := env.seedSegment(t, "main", "train/main/1", "base-0", "head-1", "passed", "segment", &pr, env.now.Add(-15*time.Second))
	actionID := landingEnqueueLandAction(t, env, seg)

	if err := env.act.ReconcilePending(context.Background()); err != nil {
		t.Fatalf("ReconcilePending: %v", err)
	}
	if err := env.svc.TickNow(context.Background(), "main"); err != nil {
		t.Fatalf("TickNow: %v", err)
	}

	got := env.loadSegment(t, seg.ID)
	if got.State != "landed" || got.Ended == nil || !got.Ended.Equal(env.now) {
		t.Errorf("segment = state %q ended %v, want landed at %v", got.State, got.Ended, env.now)
	}
	target := env.loadTarget(t, "main")
	if target.TargetHead != "head-1" || target.LastLandedHead != "head-1" || target.NextBase != "head-1" {
		t.Errorf("target = %q/%q/%q, want head-1", target.TargetHead, target.LastLandedHead, target.NextBase)
	}
	if attempts := env.gh.updateRefAttempts(); len(attempts) != 0 {
		t.Errorf("UpdateRef attempts = %+v, want none", attempts)
	}
	events := env.events(t, "main")
	landedEvents := 0
	for _, ev := range events {
		switch ev.Type {
		case "segment_landed":
			landedEvents++
		case "segment_voided", "target_changed_externally":
			t.Errorf("unexpected %s event: %+v", ev.Type, ev)
		}
	}
	if landedEvents != 1 {
		t.Errorf("segment_landed events = %d, all events = %+v, want exactly one", landedEvents, events)
	}
	if row := env.loadActionRow(t, actionID); row.Status != string(actionDone) {
		t.Errorf("land action status = %q, want done", row.Status)
	}
	actions := env.actionRows(t, "main")
	if closes := landingActionsByKind(actions, actionKindCloseCheckRequest); len(closes) != 1 {
		t.Errorf("close_check_request actions = %+v, want one", closes)
	}
	if deletes := landingActionsByKind(actions, actionKindDeleteBranch); len(deletes) != 1 {
		t.Errorf("delete_branch actions = %+v, want one", deletes)
	}
	env.waitIdle(t)
}

// TestTickLandingIdempotentPathExemptsLandIntent checks pending or recorded land intents avoid external-change classification and complete landing.
func TestTickLandingIdempotentPathExemptsLandIntent(t *testing.T) {
	t.Run("pending land action", func(t *testing.T) {
		env := newLandingTestEnv(t, nil)
		env.gh.setBranch("main", "head-1")
		env.seedTarget(t, "main", "base-0", func(row *targetRow) {
			row.NextBase = "head-1"
		})
		pr := 711
		seg := env.seedSegment(t, "main", "train/main/1", "base-0", "head-1", "passed", "segment", &pr, env.now.Add(-30*time.Second))
		actionID := landingEnqueueLandAction(t, env, seg)

		if err := env.svc.TickNow(context.Background(), "main"); err != nil {
			t.Fatalf("TickNow: %v", err)
		}

		got := env.loadSegment(t, seg.ID)
		if got.State != "landed" || got.Ended == nil || !got.Ended.Equal(env.now) {
			t.Errorf("segment = state %q ended %v, want landed at %v", got.State, got.Ended, env.now)
		}
		target := env.loadTarget(t, "main")
		if target.TargetHead != "head-1" || target.LastLandedHead != "head-1" || target.NextBase != "head-1" {
			t.Errorf("target = %q/%q/%q, want head-1", target.TargetHead, target.LastLandedHead, target.NextBase)
		}
		if attempts := env.gh.updateRefAttempts(); len(attempts) != 0 {
			t.Errorf("UpdateRef attempts = %+v, want none", attempts)
		}
		if row := env.loadActionRow(t, actionID); row.Status != string(actionDone) {
			t.Errorf("land action status = %q, want done", row.Status)
		}
		events := env.events(t, "main")
		landed := 0
		for _, ev := range events {
			switch ev.Type {
			case "segment_landed":
				landed++
			case "segment_voided", "target_changed_externally":
				t.Errorf("unexpected %s event: %+v", ev.Type, ev)
			}
		}
		if landed != 1 {
			t.Errorf("segment_landed events = %d, all events = %+v, want one", landed, events)
		}
		actions := env.actionRows(t, "main")
		if closes := landingActionsByKind(actions, actionKindCloseCheckRequest); len(closes) != 1 {
			t.Errorf("close_check_request actions = %+v, want one", closes)
		}
		if deletes := landingActionsByKind(actions, actionKindDeleteBranch); len(deletes) != 1 {
			t.Errorf("delete_branch actions = %+v, want one", deletes)
		}
		env.waitIdle(t)
	})

	t.Run("passed segment head with completed land intent via sync", func(t *testing.T) {
		env := newLandingTestEnv(t, nil)
		env.gh.setBranch("main", "head-1")
		env.seedTarget(t, "main", "base-0", func(row *targetRow) {
			row.NextBase = "head-1"
		})
		seg := env.seedSegment(t, "main", "train/main/1", "base-0", "head-1", "passed", "segment", nil, env.now.Add(-20*time.Second))
		landingSeedLandAction(t, env, seg, string(actionDone), actionResult{HeadSHA: "head-1"})

		resp, err := env.svc.Sync(context.Background(), SyncRequest{Target: "main"})
		if err != nil {
			t.Fatalf("Sync: %v", err)
		}
		if resp.Cursor == 0 {
			t.Errorf("Sync cursor = %d, want the segment_landed event cursor", resp.Cursor)
		}
		got := env.loadSegment(t, seg.ID)
		if got.State != "landed" || got.Ended == nil || !got.Ended.Equal(env.now) {
			t.Errorf("segment = state %q ended %v, want landed at %v", got.State, got.Ended, env.now)
		}
		target := env.loadTarget(t, "main")
		if target.TargetHead != "head-1" || target.LastLandedHead != "head-1" || target.NextBase != "head-1" {
			t.Errorf("target = %q/%q/%q, want head-1", target.TargetHead, target.LastLandedHead, target.NextBase)
		}
		if attempts := env.gh.updateRefAttempts(); len(attempts) != 0 {
			t.Errorf("UpdateRef attempts = %+v, want none", attempts)
		}
		events := env.events(t, "main")
		landed := 0
		for _, ev := range events {
			switch ev.Type {
			case "segment_landed":
				landed++
			case "segment_voided", "target_changed_externally":
				t.Errorf("unexpected %s event: %+v", ev.Type, ev)
			}
		}
		if landed != 1 {
			t.Errorf("segment_landed events = %d, all events = %+v, want one", landed, events)
		}
		env.waitIdle(t)
	})
}

// TestLandHandlerRefusesPausedAndMismatchedTarget checks tick keeps paused targets pending and voids a diverged target head without an update.
func TestLandHandlerRefusesPausedAndMismatchedTarget(t *testing.T) {
	t.Run("paused target stays pending until resume", func(t *testing.T) {
		env := newLandingTestEnv(t, nil)
		env.gh.setBranch("main", "base-0")
		pausedAt := env.now.Add(-time.Minute)
		env.seedTarget(t, "main", "base-0", func(row *targetRow) {
			row.Paused = true
			row.PausedSince = &pausedAt
			row.PausedReason = "maintenance"
		})
		seg := env.seedSegment(t, "main", "train/main/1", "base-0", "head-1", "passed", "segment", nil, env.now)
		actionID := landingEnqueueLandAction(t, env, seg)

		if err := env.svc.TickNow(context.Background(), "main"); err != nil {
			t.Fatalf("TickNow while paused: %v", err)
		}
		env.waitIdle(t)

		if attempts := env.gh.updateRefAttempts(); len(attempts) != 0 {
			t.Errorf("UpdateRef attempts while paused = %+v, want none", attempts)
		}
		if got := env.loadSegment(t, seg.ID); got.State != "passed" || got.Ended != nil {
			t.Errorf("segment while paused = state %q ended %v, want passed", got.State, got.Ended)
		}
		target := env.loadTarget(t, "main")
		if target.TargetHead != "base-0" || target.LastLandedHead != "base-0" {
			t.Errorf("target while paused = %+v, want unchanged base-0", target)
		}
		if row := env.loadActionRow(t, actionID); row.Status != string(actionPending) || row.Finished != nil {
			t.Errorf("land action while paused = status %q finished %v, want pending", row.Status, row.Finished)
		}
		if events := env.events(t, "main"); len(events) != 0 {
			t.Errorf("events while paused = %+v, want none", events)
		}

		target.Paused = false
		target.PausedSince = nil
		target.PausedReason = ""
		if err := env.st.updateTarget(env.db, target); err != nil {
			t.Fatalf("resuming target: %v", err)
		}
		env.clk.Advance(time.Second)
		if err := env.svc.TickNow(context.Background(), "main"); err != nil {
			t.Fatalf("TickNow after resume: %v", err)
		}
		env.waitIdle(t)

		if got := env.loadSegment(t, seg.ID); got.State != "landed" || got.Ended == nil {
			t.Errorf("segment after resume = state %q ended %v, want landed", got.State, got.Ended)
		}
		if attempts := env.gh.updateRefAttempts(); len(attempts) != 1 || attempts[0].SHA != "head-1" {
			t.Errorf("UpdateRef attempts after resume = %+v, want one head-1", attempts)
		}
		if row := env.loadActionRow(t, actionID); row.Status != string(actionDone) {
			t.Errorf("land action after resume = %q, want done", row.Status)
		}
		events := env.events(t, "main")
		if len(events) != 1 || events[0].Type != "segment_landed" || events[0].SegmentID != seg.ID {
			t.Errorf("events after resume = %+v, want one segment_landed", events)
		}
		env.waitIdle(t)
	})

	t.Run("diverged remote head ends intent and voids without update", func(t *testing.T) {
		env := newLandingTestEnv(t, nil)
		env.gh.setBranch("main", "external-head")
		env.seedTarget(t, "main", "external-head", func(row *targetRow) {
			row.LastLandedHead = "base-0"
			row.NextBase = "head-1"
		})
		seg := env.seedSegment(t, "main", "train/main/1", "base-0", "head-1", "passed", "segment", nil, env.now)
		actionID := landingEnqueueLandAction(t, env, seg)

		if err := env.svc.TickNow(context.Background(), "main"); err != nil {
			t.Fatalf("TickNow: %v", err)
		}
		env.waitIdle(t)

		if attempts := env.gh.updateRefAttempts(); len(attempts) != 0 {
			t.Errorf("UpdateRef attempts = %+v, want none", attempts)
		}
		if got := env.loadSegment(t, seg.ID); got.State != "voided" || got.Ended == nil {
			t.Errorf("segment = state %q ended %v, want voided", got.State, got.Ended)
		}
		target := env.loadTarget(t, "main")
		if target.TargetHead != "external-head" || target.LastLandedHead != "external-head" {
			t.Errorf("target = %+v, want external-head baseline", target)
		}
		row := env.loadActionRow(t, actionID)
		if row.Status != string(actionFailed) {
			t.Fatalf("land action status = %q, want failed", row.Status)
		}
		res := landingActionResult(t, row)
		if res.ErrorKind != "unconfirmed" {
			t.Errorf("land action result = %+v, want unconfirmed", res)
		}
		events := env.events(t, "main")
		if len(events) != 2 || events[0].Type != "segment_voided" || events[1].Type != "target_changed_externally" {
			t.Errorf("events = %+v, want segment_voided then target_changed_externally", events)
		}
	})
}

// TestLandHandlerSerializesWithTick checks concurrent ticks serialize and produce one UpdateRef and consistent landing state.
func TestLandHandlerSerializesWithTick(t *testing.T) {
	env := newLandingTestEnv(t, nil)
	env.gh.setBranch("main", "base-0")
	env.seedTarget(t, "main", "base-0", func(row *targetRow) {
		row.NextBase = "head-1"
	})
	seg := env.seedSegment(t, "main", "train/main/1", "base-0", "head-1", "passed", "segment", nil, env.now)
	env.actor(t, "main")
	actionID := landingEnqueueLandAction(t, env, seg)

	var hookMu sync.Mutex
	hookCalls := 0
	handlerEntered := make(chan struct{})
	releaseHandler := make(chan struct{})
	var releaseOnce sync.Once
	release := func() {
		releaseOnce.Do(func() { close(releaseHandler) })
	}
	defer release()
	env.gh.setBranchHook(func(ctx context.Context, branch string) (string, error, bool) {
		if branch != "main" {
			return "", nil, false
		}
		hookMu.Lock()
		hookCalls++
		n := hookCalls
		hookMu.Unlock()
		if n == 1 {
			close(handlerEntered)
			select {
			case <-releaseHandler:
			case <-ctx.Done():
				return "", ctx.Err(), true
			}
		}
		return "", nil, false
	})

	firstDone := make(chan error, 1)
	go func() {
		firstDone <- env.svc.TickNow(context.Background(), "main")
	}()
	select {
	case <-handlerEntered:
	case <-time.After(testHangTimeout):
		t.Fatal("timed out waiting for first tick to call BranchHead")
	}
	secondDone := make(chan error, 1)
	go func() {
		secondDone <- env.svc.TickNow(context.Background(), "main")
	}()
	lock := env.svc.workLock("main")
	deadline := time.Now().Add(testHangTimeout)
	for lock.waiting() < 1 {
		if time.Now().After(deadline) {
			t.Fatal("second tick did not wait for the target work lock")
		}
		time.Sleep(time.Millisecond)
	}
	release()
	for i, done := range []chan error{firstDone, secondDone} {
		select {
		case err := <-done:
			if err != nil {
				t.Fatalf("TickNow %d: %v", i+1, err)
			}
		case <-time.After(testHangTimeout):
			t.Fatalf("timed out waiting for TickNow %d", i+1)
		}
	}
	env.waitIdle(t)

	if attempts := env.gh.updateRefAttempts(); len(attempts) != 1 || attempts[0].Branch != "main" || attempts[0].SHA != "head-1" {
		t.Errorf("UpdateRef attempts = %+v, want exactly one main->head-1", attempts)
	}
	got := env.loadSegment(t, seg.ID)
	if got.State != "landed" || got.Ended == nil {
		t.Errorf("segment = state %q ended %v, want landed", got.State, got.Ended)
	}
	target := env.loadTarget(t, "main")
	if target.TargetHead != "head-1" || target.LastLandedHead != "head-1" || target.NextBase != "head-1" {
		t.Errorf("target = %q/%q/%q, want head-1", target.TargetHead, target.LastLandedHead, target.NextBase)
	}
	events := env.events(t, "main")
	landed := 0
	for _, ev := range events {
		switch ev.Type {
		case "segment_landed":
			landed++
		case "segment_voided", "target_changed_externally":
			t.Errorf("unexpected %s event: %+v", ev.Type, ev)
		}
	}
	if landed != 1 {
		t.Errorf("segment_landed events = %d, all events = %+v, want one", landed, events)
	}
	if row := env.loadActionRow(t, actionID); row.Status != string(actionDone) {
		t.Errorf("land action status = %q, want done", row.Status)
	}
}

// TestBreakageGitHubErrorsSurface checks non-transient GitHub errors during target check evaluation surface as problem errors.
func TestBreakageGitHubErrorsSurface(t *testing.T) {
	cases := []struct {
		name       string
		err        error
		wantCode   string
		wantStatus int
	}{
		{
			name:       "auth",
			err:        &github.Error{Kind: github.Auth, Status: 401, Message: "bad credentials"},
			wantCode:   errorCodeAuthError,
			wantStatus: 502,
		},
		{
			name:       "rate limited",
			err:        &github.Error{Kind: github.RateLimited, Status: 429, Message: "API rate limit exceeded", RetryAfter: 2 * time.Second},
			wantCode:   errorCodeRateLimited,
			wantStatus: 503,
		},
		{
			name:       "conflict",
			err:        &github.Error{Kind: github.Conflict, Status: 409, Message: "conflict"},
			wantCode:   errorCodeConflict,
			wantStatus: 409,
		},
		{
			name:       "not found",
			err:        &github.Error{Kind: github.NotFound, Status: 404, Message: "missing"},
			wantCode:   errorCodeNotFound,
			wantStatus: 404,
		},
	}
	for _, tc := range cases {
		tc := tc
		t.Run("stageBreakage/"+tc.name, func(t *testing.T) {
			env := newLandingTestEnv(t, nil)
			env.gh.setBranch("main", "head-1")
			env.seedTarget(t, "main", "head-1", nil)
			env.gh.setRequiredError(tc.err)

			err := env.runStage(t, "main")
			if err == nil {
				t.Fatalf("stageBreakage error = nil, want %s", tc.wantCode)
			}
			code, status, _ := problemCode(t, err)
			if code != "urn:merge-train:"+tc.wantCode || status != tc.wantStatus {
				t.Errorf("problem = %s/%d, want urn:merge-train:%s/%d", code, status, tc.wantCode, tc.wantStatus)
			}
		})

		t.Run("sync/"+tc.name, func(t *testing.T) {
			env := newLandingTestEnv(t, nil)
			env.gh.setBranch("main", "head-1")
			env.seedTarget(t, "main", "head-1", nil)
			env.gh.setRequiredError(tc.err)

			_, err := env.svc.Sync(context.Background(), SyncRequest{Target: "main"})
			if err == nil {
				t.Fatalf("Sync error = nil, want %s", tc.wantCode)
			}
			code, status, _ := problemCode(t, err)
			if code != "urn:merge-train:"+tc.wantCode || status != tc.wantStatus {
				t.Errorf("problem = %s/%d, want urn:merge-train:%s/%d", code, status, tc.wantCode, tc.wantStatus)
			}
		})
	}

	t.Run("transient github error is deferred", func(t *testing.T) {
		env := newLandingTestEnv(t, nil)
		env.gh.setBranch("main", "head-1")
		env.seedTarget(t, "main", "head-1", nil)
		env.gh.setRequiredError(&github.Error{Kind: github.GitHub, Status: 503, Message: "unavailable"})

		if err := env.runStage(t, "main"); err != nil {
			t.Fatalf("stageBreakage transient error = %v, want nil", err)
		}
		if events := env.events(t, "main"); len(events) != 0 {
			t.Errorf("events = %+v, want none", events)
		}
	})
}

// TestBreakageStaysOpenAfterExternalHealthyPush checks an external healthy target advance without a landing keeps breakage open.
func TestBreakageStaysOpenAfterExternalHealthyPush(t *testing.T) {
	env := newLandingTestEnv(t, nil)
	env.gh.setBranch("main", "head-2")
	brokenAt := env.now.Add(-10 * time.Minute)
	env.seedTarget(t, "main", "head-1", func(row *targetRow) {
		row.BrokenAt = &brokenAt
		row.BrokenHead = "head-1"
		row.BrokenDetail = `[{"check":"ci","app_id":0,"source":"check_run","tests":[]}]`
	})
	landingSetRequiredCI(env, "main")
	landingSetCheckRun(env, "head-2", "completed", "success", 77)

	if err := env.svc.TickNow(context.Background(), "main"); err != nil {
		t.Fatalf("TickNow: %v", err)
	}
	target := env.loadTarget(t, "main")
	if target.BrokenAt == nil || !target.BrokenAt.Equal(brokenAt) || target.BrokenHead != "head-1" || target.FixSegmentID != nil {
		t.Errorf("target after external healthy push = %+v, want breakage preserved with broken_head head-1", target)
	}
	events := env.events(t, "main")
	if len(events) != 1 || events[0].Type != "target_changed_externally" {
		t.Fatalf("events = %+v, want only target_changed_externally", events)
	}
	for _, ev := range events {
		if ev.Type == "target_breakage_closed" {
			t.Errorf("unexpected target_breakage_closed event: %+v", ev)
		}
	}
}

// TestLandingTimestampsSampledAtCompletion checks landing results use the clock at commit rather than tick start.
func TestLandingTimestampsSampledAtCompletion(t *testing.T) {
	t.Run("fast-forward landing", func(t *testing.T) {
		env := newLandingTestEnv(t, nil)
		env.gh.setBranch("main", "base-0")
		env.seedTarget(t, "main", "base-0", nil)
		pr := 811
		acceptedAt := env.now.Add(-90 * time.Second)
		seg := env.seedSegment(t, "main", "train/main/1", "base-0", "head-1", "passed", "segment", &pr, acceptedAt)

		const tickAdvance = 3 * time.Second
		const remoteAdvance = 2 * time.Second
		landedAt := env.now.Add(tickAdvance + remoteAdvance)
		var advanced sync.Once
		env.gh.setBranchHook(func(ctx context.Context, branch string) (string, error, bool) {
			if branch == "main" {
				advanced.Do(func() { env.clk.Advance(tickAdvance) })
			}
			return "", nil, false
		})
		env.gh.setUpdateRefFn(func(ctx context.Context, branch, sha string) error {
			env.clk.Advance(remoteAdvance)
			return nil
		})

		if err := env.svc.TickNow(context.Background(), "main"); err != nil {
			t.Fatalf("TickNow: %v", err)
		}
		if got := env.clk.Now(); !got.Equal(landedAt) {
			t.Fatalf("clock after landing = %v, want %v", got, landedAt)
		}

		actions := env.actionRows(t, "main")
		lands := landingActionsByKind(actions, actionKindLand)
		if len(lands) != 1 {
			t.Fatalf("land actions = %+v, want 1", lands)
		}
		land := lands[0]
		if land.Status != string(actionDone) {
			t.Errorf("land action status = %q, want done", land.Status)
		}
		if wantCreated := env.now.Add(tickAdvance); !land.Created.Equal(wantCreated) {
			t.Errorf("land action created = %v, want intent commit time %v", land.Created, wantCreated)
		}
		if land.Finished == nil {
			t.Fatal("land action finished = nil, want completion time")
		}
		if !land.Finished.Equal(landedAt) {
			t.Errorf("land action finished = %v, want completion time %v", *land.Finished, landedAt)
		}
		if land.Finished.Before(land.Created) {
			t.Errorf("land action finished %v precedes created %v", *land.Finished, land.Created)
		}

		got := env.loadSegment(t, seg.ID)
		if got.State != "landed" || got.Ended == nil || !got.Ended.Equal(landedAt) {
			t.Errorf("segment state=%q ended=%v, want landed at %v", got.State, got.Ended, landedAt)
		}
		target := env.loadTarget(t, "main")
		if target.ObservedAt == nil || !target.ObservedAt.Equal(landedAt) || !target.Updated.Equal(landedAt) {
			t.Errorf("target timestamps observed=%v updated=%v, want %v", target.ObservedAt, target.Updated, landedAt)
		}
		events := env.events(t, "main")
		if len(events) != 1 || events[0].Type != "segment_landed" {
			t.Fatalf("events = %+v, want one segment_landed", events)
		}
		event := events[0]
		if !event.At.Equal(landedAt) || !event.LandedAt.Equal(landedAt) || event.DurationSeconds != 95 {
			t.Errorf("segment_landed at=%v landed_at=%v duration=%d, want %v/%v/95", event.At, event.LandedAt, event.DurationSeconds, landedAt, landedAt)
		}

		closes := landingActionsByKind(actions, actionKindCloseCheckRequest)
		if len(closes) != 1 || !closes[0].Created.Equal(landedAt) {
			t.Errorf("close_check_request actions = %+v, want created %v", closes, landedAt)
		}
		deletes := landingActionsByKind(actions, actionKindDeleteBranch)
		if len(deletes) != 1 || !deletes[0].Created.Equal(landedAt) {
			t.Errorf("delete_branch actions = %+v, want created %v", deletes, landedAt)
		}
		assertActionTimestampsMonotonic(t, actions)

		env.waitIdle(t)
		assertActionTimestampsMonotonic(t, env.actionRows(t, "main"))
	})

	t.Run("idempotent landing", func(t *testing.T) {
		env := newLandingTestEnv(t, nil)
		env.gh.setBranch("main", "head-1")
		env.seedTarget(t, "main", "head-1", func(row *targetRow) {
			row.LastLandedHead = "base-0"
			row.NextBase = "head-1"
		})
		pr := 812
		seg := env.seedSegment(t, "main", "train/main/1", "base-0", "head-1", "passed", "segment", &pr, env.now.Add(-12*time.Second))
		pendingID := landingEnqueueLandAction(t, env, seg)

		const advance = 4 * time.Second
		landedAt := env.now.Add(advance)
		var advanced sync.Once
		env.gh.setBranchHook(func(ctx context.Context, branch string) (string, error, bool) {
			if branch == "main" {
				advanced.Do(func() { env.clk.Advance(advance) })
			}
			return "", nil, false
		})

		if err := env.svc.TickNow(context.Background(), "main"); err != nil {
			t.Fatalf("TickNow: %v", err)
		}
		got := env.loadSegment(t, seg.ID)
		if got.State != "landed" || got.Ended == nil || !got.Ended.Equal(landedAt) {
			t.Errorf("segment state=%q ended=%v, want landed at %v", got.State, got.Ended, landedAt)
		}
		target := env.loadTarget(t, "main")
		if target.ObservedAt == nil || !target.ObservedAt.Equal(landedAt) || !target.Updated.Equal(landedAt) {
			t.Errorf("target timestamps observed=%v updated=%v, want %v", target.ObservedAt, target.Updated, landedAt)
		}
		events := env.events(t, "main")
		if len(events) != 1 || events[0].Type != "segment_landed" {
			t.Fatalf("events = %+v, want one segment_landed", events)
		}
		if !events[0].At.Equal(landedAt) || !events[0].LandedAt.Equal(landedAt) || events[0].DurationSeconds != 16 {
			t.Errorf("segment_landed at=%v landed_at=%v duration=%d, want %v/%v/16", events[0].At, events[0].LandedAt, events[0].DurationSeconds, landedAt, landedAt)
		}
		land := env.loadActionRow(t, pendingID)
		if land.Status != string(actionDone) {
			t.Errorf("land action status = %q, want done", land.Status)
		}
		if land.Finished == nil || !land.Finished.Equal(landedAt) {
			t.Errorf("land action finished = %v, want completion time %v", land.Finished, landedAt)
		}
		if !land.Created.Equal(env.now) {
			t.Errorf("land action created = %v, want intent time %v", land.Created, env.now)
		}
		actions := env.actionRows(t, "main")
		closes := landingActionsByKind(actions, actionKindCloseCheckRequest)
		if len(closes) != 1 || !closes[0].Created.Equal(landedAt) {
			t.Errorf("close_check_request actions = %+v, want created %v", closes, landedAt)
		}
		deletes := landingActionsByKind(actions, actionKindDeleteBranch)
		if len(deletes) != 1 || !deletes[0].Created.Equal(landedAt) {
			t.Errorf("delete_branch actions = %+v, want created %v", deletes, landedAt)
		}
		assertActionTimestampsMonotonic(t, actions)
		env.waitIdle(t)
		assertActionTimestampsMonotonic(t, env.actionRows(t, "main"))
	})
}

// TestLandingFailureTimestampsSampledAtHandling checks failed land actions record the clock at error handling time.
func TestLandingFailureTimestampsSampledAtHandling(t *testing.T) {
	cases := []struct {
		name          string
		err           error
		wantErrorKind string
		wantTickErr   bool
	}{
		{
			name:          "conflict",
			err:           &github.Error{Kind: github.Conflict, Status: 422, Message: "Update is not a fast forward", CurrentHead: "remote-head"},
			wantErrorKind: "conflict",
		},
		{
			name:          "branch-protected",
			err:           &github.Error{Kind: github.BranchProtected, Status: 422, Message: "required status checks must pass"},
			wantErrorKind: "branch-protected",
			wantTickErr:   true,
		},
		{
			name:          "auth",
			err:           &github.Error{Kind: github.Auth, Status: 401, Message: "bad credentials"},
			wantErrorKind: "auth-error",
			wantTickErr:   true,
		},
		{
			name:          "not-found",
			err:           &github.Error{Kind: github.NotFound, Status: 404, Message: "target branch not found"},
			wantErrorKind: "not-found",
			wantTickErr:   true,
		},
	}
	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			env := newLandingTestEnv(t, nil)
			env.gh.setBranch("main", "base-0")
			env.seedTarget(t, "main", "base-0", nil)
			seg := env.seedSegment(t, "main", "train/main/1", "base-0", "head-1", "passed", "segment", nil, env.now)

			const tickAdvance = 3 * time.Second
			const errorAdvance = 2 * time.Second
			finishedAt := env.now.Add(tickAdvance + errorAdvance)
			var advanced sync.Once
			env.gh.setBranchHook(func(ctx context.Context, branch string) (string, error, bool) {
				if branch == "main" {
					advanced.Do(func() { env.clk.Advance(tickAdvance) })
				}
				return "", nil, false
			})
			env.gh.setUpdateRefFn(func(ctx context.Context, branch, sha string) error {
				env.clk.Advance(errorAdvance)
				return tc.err
			})

			err := env.svc.TickNow(context.Background(), "main")
			if tc.wantTickErr && err == nil {
				t.Fatal("TickNow = nil, want problem error")
			}
			if !tc.wantTickErr && err != nil {
				t.Fatalf("TickNow: %v", err)
			}
			if got := env.clk.Now(); !got.Equal(finishedAt) {
				t.Fatalf("clock after failure = %v, want %v", got, finishedAt)
			}
			lands := landingActionsByKind(env.actionRows(t, "main"), actionKindLand)
			if len(lands) != 1 {
				t.Fatalf("land actions = %+v, want 1", lands)
			}
			land := lands[0]
			if land.Status != string(actionFailed) {
				t.Errorf("land action status = %q, want failed", land.Status)
			}
			if wantCreated := env.now.Add(tickAdvance); !land.Created.Equal(wantCreated) {
				t.Errorf("land action created = %v, want intent commit time %v", land.Created, wantCreated)
			}
			if land.Finished == nil {
				t.Fatal("land action finished = nil, want failure handling time")
			}
			if !land.Finished.Equal(finishedAt) {
				t.Errorf("land action finished = %v, want failure handling time %v", *land.Finished, finishedAt)
			}
			if land.Finished.Before(land.Created) {
				t.Errorf("land action finished %v precedes created %v", *land.Finished, land.Created)
			}
			if res := landingActionResult(t, land); res.ErrorKind != tc.wantErrorKind {
				t.Errorf("land result error_kind = %q, want %q", res.ErrorKind, tc.wantErrorKind)
			}
			if got := env.loadSegment(t, seg.ID); got.State != "passed" || got.Ended != nil {
				t.Errorf("segment = state %q ended %v, want passed", got.State, got.Ended)
			}
			if events := env.events(t, "main"); len(events) != 0 {
				t.Errorf("events = %+v, want none", events)
			}
		})
	}
}

// TestBreakageTimestampsSampledAtCommit checks breakage updates and events use the commit clock after landing rather than tick start.
func TestBreakageTimestampsSampledAtCommit(t *testing.T) {
	t.Run("opens during breaking landing", func(t *testing.T) {
		env := newLandingTestEnv(t, nil)
		env.gh.setBranch("main", "base-0")
		env.seedTarget(t, "main", "base-0", nil)
		seg := env.seedSegment(t, "main", "train/main/1", "base-0", "head-1", "passed", "segment", nil, env.now.Add(-20*time.Second))
		landingSetRequiredCI(env, "main")
		landingSetCheckRun(env, "head-1", "completed", "failure", 77)

		const tickAdvance = 3 * time.Second
		const remoteAdvance = 2 * time.Second
		committedAt := env.now.Add(tickAdvance + remoteAdvance)
		var advanced sync.Once
		env.gh.setBranchHook(func(ctx context.Context, branch string) (string, error, bool) {
			if branch == "main" {
				advanced.Do(func() { env.clk.Advance(tickAdvance) })
			}
			return "", nil, false
		})
		env.gh.setUpdateRefFn(func(ctx context.Context, branch, sha string) error {
			env.clk.Advance(remoteAdvance)
			return nil
		})

		if err := env.svc.TickNow(context.Background(), "main"); err != nil {
			t.Fatalf("TickNow: %v", err)
		}
		got := env.loadSegment(t, seg.ID)
		if got.State != "landed" || got.Ended == nil || !got.Ended.Equal(committedAt) {
			t.Fatalf("segment state=%q ended=%v, want landed at %v", got.State, got.Ended, committedAt)
		}
		target := env.loadTarget(t, "main")
		if target.ObservedAt == nil || !target.ObservedAt.Equal(committedAt) || !target.Updated.Equal(committedAt) {
			t.Fatalf("target timestamps observed=%v updated=%v, want %v", target.ObservedAt, target.Updated, committedAt)
		}
		if target.BrokenAt == nil || !target.BrokenAt.Equal(committedAt) || target.BrokenHead != "head-1" {
			t.Errorf("target breakage at=%v head=%q, want %v/head-1", target.BrokenAt, target.BrokenHead, committedAt)
		}
		if target.Updated.Before(*target.ObservedAt) {
			t.Errorf("target updated %v precedes observed_at %v", target.Updated, *target.ObservedAt)
		}
		if target.BrokenAt != nil && target.BrokenAt.Before(*target.ObservedAt) {
			t.Errorf("target broken_at %v precedes observed_at %v", *target.BrokenAt, *target.ObservedAt)
		}
		events := env.events(t, "main")
		if len(events) != 2 || events[0].Type != "segment_landed" || events[1].Type != "target_breakage_opened" {
			t.Fatalf("events = %+v, want segment_landed then target_breakage_opened", events)
		}
		if !events[0].At.Equal(committedAt) || !events[1].At.Equal(committedAt) {
			t.Errorf("event timestamps landed=%v opened=%v, want %v", events[0].At, events[1].At, committedAt)
		}
		if events[1].At.Before(events[0].At) {
			t.Errorf("target_breakage_opened at %v precedes segment_landed at %v", events[1].At, events[0].At)
		}
		if !events[1].Since.Equal(committedAt) {
			t.Errorf("target_breakage_opened since = %v, want %v", events[1].Since, committedAt)
		}
		env.waitIdle(t)
		assertActionTimestampsMonotonic(t, env.actionRows(t, "main"))
	})

	t.Run("closes during fix landing", func(t *testing.T) {
		env := newLandingTestEnv(t, nil)
		env.gh.setBranch("main", "head-1")
		brokenAt := env.now.Add(-10 * time.Minute)
		env.seedTarget(t, "main", "head-1", func(row *targetRow) {
			row.BrokenAt = &brokenAt
			row.BrokenHead = "head-1"
			row.BrokenDetail = `[{"check":"ci","app_id":0,"source":"check_run","tests":[]}]`
		})
		landingSetRequiredCI(env, "main")
		landingSetCheckRun(env, "head-2", "completed", "success", 77)
		seg := env.seedSegment(t, "main", "train/main/fix", "head-1", "head-2", "passed", "urgent", nil, env.now.Add(-15*time.Second))

		const tickAdvance = 3 * time.Second
		const remoteAdvance = 2 * time.Second
		committedAt := env.now.Add(tickAdvance + remoteAdvance)
		var advanced sync.Once
		env.gh.setBranchHook(func(ctx context.Context, branch string) (string, error, bool) {
			if branch == "main" {
				advanced.Do(func() { env.clk.Advance(tickAdvance) })
			}
			return "", nil, false
		})
		env.gh.setUpdateRefFn(func(ctx context.Context, branch, sha string) error {
			env.clk.Advance(remoteAdvance)
			return nil
		})

		if err := env.svc.TickNow(context.Background(), "main"); err != nil {
			t.Fatalf("TickNow: %v", err)
		}
		got := env.loadSegment(t, seg.ID)
		if got.State != "landed" || got.Ended == nil || !got.Ended.Equal(committedAt) {
			t.Fatalf("segment state=%q ended=%v, want landed at %v", got.State, got.Ended, committedAt)
		}
		target := env.loadTarget(t, "main")
		if target.TargetHead != "head-2" {
			t.Fatalf("target head = %q, want head-2", target.TargetHead)
		}
		if target.BrokenAt != nil || target.BrokenHead != "" || target.BrokenDetail != "" || target.FixSegmentID != nil {
			t.Errorf("target after breakage close = %+v, want cleared", target)
		}
		if target.ObservedAt == nil || !target.ObservedAt.Equal(committedAt) || !target.Updated.Equal(committedAt) {
			t.Errorf("target timestamps observed=%v updated=%v, want %v", target.ObservedAt, target.Updated, committedAt)
		}
		if target.ObservedAt != nil && target.Updated.Before(*target.ObservedAt) {
			t.Errorf("target updated %v precedes observed_at %v", target.Updated, *target.ObservedAt)
		}
		events := env.events(t, "main")
		if len(events) != 2 || events[0].Type != "segment_landed" || events[1].Type != "target_breakage_closed" {
			t.Fatalf("events = %+v, want segment_landed then target_breakage_closed", events)
		}
		if !events[0].At.Equal(committedAt) || !events[1].At.Equal(committedAt) {
			t.Errorf("event timestamps landed=%v closed=%v, want %v", events[0].At, events[1].At, committedAt)
		}
		if events[1].At.Before(events[0].At) {
			t.Errorf("target_breakage_closed at %v precedes segment_landed at %v", events[1].At, events[0].At)
		}
		if !events[1].Since.Equal(brokenAt) || !events[1].ClosedAt.Equal(committedAt) {
			t.Errorf("target_breakage_closed since=%v closed_at=%v, want %v/%v", events[1].Since, events[1].ClosedAt, brokenAt, committedAt)
		}
		if events[1].FixedBy == nil || events[1].FixedBy.SegmentID != seg.ID || events[1].FixedBy.Head != "head-2" {
			t.Errorf("fixed_by = %+v, want %d/head-2", events[1].FixedBy, seg.ID)
		}
		env.waitIdle(t)
		assertActionTimestampsMonotonic(t, env.actionRows(t, "main"))
	})
}
