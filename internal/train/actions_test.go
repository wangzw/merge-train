package train

import (
	"context"
	"encoding/json"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"gorm.io/gorm"

	"github.com/wangzw/merge-train/internal/github"
)

const actionsTestRepo = "acme/app"

type actionsFakeGitHub struct {
	*fakeGitHub

	mu            sync.Mutex
	updateRefFn   func(ctx context.Context, branch, sha string) error
	closeFn       func(ctx context.Context, number int) error
	deleteFn      func(ctx context.Context, branch string) error
	cancelFn      func(ctx context.Context, runID int64) error
	rerunFn       func(ctx context.Context, runID int64) (github.Rerun, error)
	workflowRunFn func(ctx context.Context, runID int64) (github.WorkflowRun, error)
	attemptFn     func(ctx context.Context, runID int64, attempt int) (github.WorkflowRun, error)
}

var _ github.Client = (*actionsFakeGitHub)(nil)

func newActionsFakeGitHub() *actionsFakeGitHub {
	return &actionsFakeGitHub{fakeGitHub: newFakeGitHub()}
}

func (f *actionsFakeGitHub) configure(apply func(*actionsFakeGitHub)) {
	f.mu.Lock()
	defer f.mu.Unlock()
	apply(f)
}

func (f *actionsFakeGitHub) UpdateRef(ctx context.Context, branch, sha string) error {
	f.mu.Lock()
	fn := f.updateRefFn
	f.mu.Unlock()
	if fn != nil {
		return fn(ctx, branch, sha)
	}
	return f.fakeGitHub.UpdateRef(ctx, branch, sha)
}

func (f *actionsFakeGitHub) CloseCheckRequest(ctx context.Context, number int) error {
	f.mu.Lock()
	fn := f.closeFn
	f.mu.Unlock()
	if fn != nil {
		return fn(ctx, number)
	}
	return f.fakeGitHub.CloseCheckRequest(ctx, number)
}

func (f *actionsFakeGitHub) DeleteBranch(ctx context.Context, branch string) error {
	f.mu.Lock()
	fn := f.deleteFn
	f.mu.Unlock()
	if fn != nil {
		return fn(ctx, branch)
	}
	return f.fakeGitHub.DeleteBranch(ctx, branch)
}

func (f *actionsFakeGitHub) CancelRun(ctx context.Context, runID int64) error {
	f.mu.Lock()
	fn := f.cancelFn
	f.mu.Unlock()
	if fn != nil {
		return fn(ctx, runID)
	}
	return f.fakeGitHub.CancelRun(ctx, runID)
}

func (f *actionsFakeGitHub) RerunFailedJobs(ctx context.Context, runID int64) (github.Rerun, error) {
	f.mu.Lock()
	fn := f.rerunFn
	f.mu.Unlock()
	if fn != nil {
		return fn(ctx, runID)
	}
	return f.fakeGitHub.RerunFailedJobs(ctx, runID)
}

func (f *actionsFakeGitHub) WorkflowRun(ctx context.Context, runID int64) (github.WorkflowRun, error) {
	f.mu.Lock()
	fn := f.workflowRunFn
	f.mu.Unlock()
	if fn != nil {
		return fn(ctx, runID)
	}
	return f.fakeGitHub.WorkflowRun(ctx, runID)
}

func (f *actionsFakeGitHub) WorkflowRunAttempt(ctx context.Context, runID int64, attempt int) (github.WorkflowRun, error) {
	f.mu.Lock()
	fn := f.attemptFn
	f.mu.Unlock()
	if fn != nil {
		return fn(ctx, runID, attempt)
	}
	return f.fakeGitHub.WorkflowRunAttempt(ctx, runID, attempt)
}

func (f *actionsFakeGitHub) setRunAttempt(runID int64, attempt int) {
	f.fakeGitHub.mu.Lock()
	defer f.fakeGitHub.mu.Unlock()
	for i := range f.fakeGitHub.runs {
		if f.fakeGitHub.runs[i].ID == runID {
			f.fakeGitHub.runs[i].RunAttempt = attempt
			return
		}
	}
}

type actionTestEnv struct {
	svc *Service
	act *actionExecutor
	gh  *actionsFakeGitHub
	clk *testClock
	db  *gorm.DB
	st  *store
}

func newActionTestEnv(t *testing.T, poll time.Duration) *actionTestEnv {
	t.Helper()
	cfg := supportTestConfig()
	if poll > 0 {
		cfg.PollInterval = poll
	}
	gh := newActionsFakeGitHub()
	clk := newTestClock(supportTestTime)
	svc, db := newSupportTestService(t, cfg, gh, clk)
	act := newActionExecutor(svc)
	t.Cleanup(func() {
		_ = act.Stop(context.Background())
	})
	return &actionTestEnv{svc: svc, act: act, gh: gh, clk: clk, db: db, st: svc.store}
}

func (e *actionTestEnv) seedAction(t *testing.T, row actionRow) int64 {
	t.Helper()
	if row.Repo == "" {
		row.Repo = actionsTestRepo
	}
	if row.Status == "" {
		row.Status = string(actionPending)
	}
	if row.Created.IsZero() {
		row.Created = supportTestTime
	}
	id, err := e.st.insertAction(e.db, row)
	if err != nil {
		t.Fatalf("seeding action %s: %v", row.Kind, err)
	}
	return id
}

func (e *actionTestEnv) enqueueAction(t *testing.T, intent actionIntent) int64 {
	t.Helper()
	id, err := e.act.Enqueue(context.Background(), e.db, actionsTestRepo, intent)
	if err != nil {
		t.Fatalf("enqueueing action %s: %v", intent.Kind, err)
	}
	return id
}

func (e *actionTestEnv) actionRow(t *testing.T, id int64) actionRow {
	t.Helper()
	var row actionRow
	if err := e.db.Table("actions").Where("id = ?", id).Take(&row).Error; err != nil {
		t.Fatalf("loading action %d: %v", id, err)
	}
	return row
}

func (e *actionTestEnv) pendingCount(t *testing.T) int64 {
	t.Helper()
	var count int64
	if err := e.db.Table("actions").Where("status = ?", string(actionPending)).Count(&count).Error; err != nil {
		t.Fatalf("counting pending actions: %v", err)
	}
	return count
}

func (e *actionTestEnv) waitIdle(t *testing.T) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), testHangTimeout)
	defer cancel()
	if err := e.act.WaitIdle(ctx); err != nil {
		t.Fatalf("WaitIdle: %v", err)
	}
}

func (e *actionTestEnv) advanceToIdle(t *testing.T, d time.Duration) {
	t.Helper()
	e.clk.Advance(d)
	e.waitIdle(t)
}

func actionResultOf(t *testing.T, row actionRow) actionResult {
	t.Helper()
	if row.Result == "" {
		return actionResult{}
	}
	var res actionResult
	if err := json.Unmarshal([]byte(row.Result), &res); err != nil {
		t.Fatalf("decoding action %d result %q: %v", row.ID, row.Result, err)
	}
	return res
}

// TestActionIntentPersistedBeforeRemoteAndRunsAfterCommit checks that intent rows commit separately and the handler only runs after Kick.
func TestActionIntentPersistedBeforeRemoteAndRunsAfterCommit(t *testing.T) {
	env := newActionTestEnv(t, 0)
	var mu sync.Mutex
	calls := 0
	var seen actionRow
	seenStatus := ""
	env.act.Register(actionKindDeleteBranch, func(ctx context.Context, tx *gorm.DB, a actionRow) (actionResult, actionOutcome, error) {
		mu.Lock()
		calls++
		seen = a
		mu.Unlock()
		var current actionRow
		if err := env.db.WithContext(ctx).Table("actions").Where("id = ?", a.ID).Take(&current).Error; err != nil {
			return actionResult{}, actionFailed, err
		}
		mu.Lock()
		seenStatus = current.Status
		mu.Unlock()
		return actionResult{}, actionDone, nil
	})

	intent := actionIntent{
		Kind:      actionKindDeleteBranch,
		Target:    "main",
		SegmentID: 7,
		Branch:    "segment/a",
		Head:      "abc123",
	}
	tx := env.db.Begin()
	if tx.Error != nil {
		t.Fatalf("beginning transaction: %v", tx.Error)
	}
	id, err := env.act.Enqueue(context.Background(), tx, actionsTestRepo, intent)
	if err != nil {
		tx.Rollback()
		t.Fatalf("enqueueing in transaction: %v", err)
	}
	env.act.Kick()
	env.waitIdle(t)
	mu.Lock()
	if calls != 0 {
		t.Fatalf("handler called %d times before commit, want 0", calls)
	}
	mu.Unlock()
	if err := tx.Commit().Error; err != nil {
		t.Fatalf("committing transaction: %v", err)
	}

	row := env.actionRow(t, id)
	if row.Status != string(actionPending) {
		t.Fatalf("row status after commit = %q, want pending", row.Status)
	}
	if row.Finished != nil {
		t.Fatalf("pending row finished = %v, want nil", row.Finished)
	}
	var raw map[string]json.RawMessage
	if err := json.Unmarshal([]byte(row.Intent), &raw); err != nil {
		t.Fatalf("decoding stored intent: %v", err)
	}
	if _, ok := raw["kind"]; ok {
		t.Fatalf("stored intent unexpectedly contains kind: %s", row.Intent)
	}
	if string(raw["target"]) != `"main"` || string(raw["segment_id"]) != "7" || string(raw["branch"]) != `"segment/a"` || string(raw["head"]) != `"abc123"` {
		t.Fatalf("stored intent fields = %s", row.Intent)
	}

	env.act.Kick()
	env.waitIdle(t)
	mu.Lock()
	gotCalls, gotStatus, gotRow := calls, seenStatus, seen
	mu.Unlock()
	if gotCalls != 1 {
		t.Fatalf("handler calls = %d, want 1", gotCalls)
	}
	if gotStatus != string(actionPending) {
		t.Fatalf("handler observed status %q, want pending", gotStatus)
	}
	if gotRow.Repo != actionsTestRepo || gotRow.Target != "main" || gotRow.Kind != actionKindDeleteBranch || gotRow.Intent != row.Intent {
		t.Fatalf("handler row = %+v, want committed pending row", gotRow)
	}
	row = env.actionRow(t, id)
	if row.Status != string(actionDone) {
		t.Fatalf("final status = %q, want done", row.Status)
	}
	if row.Finished == nil {
		t.Fatal("finished timestamp is nil for done action")
	}
}

// TestActionCloseCheckRequestReconcileCanonicalIntent checks #5 close intents decode and 404 completes the action.
func TestActionCloseCheckRequestReconcileCanonicalIntent(t *testing.T) {
	env := newActionTestEnv(t, 0)
	var closed []int
	env.gh.configure(func(f *actionsFakeGitHub) {
		f.closeFn = func(ctx context.Context, number int) error {
			closed = append(closed, number)
			return &github.Error{Kind: github.NotFound, Status: 404, Message: "pull request not found"}
		}
	})
	id := env.seedAction(t, actionRow{
		Target: "main",
		Kind:   actionKindCloseCheckRequest,
		Intent: `{"number":42,"branch":"segment/a","head":"head42"}`,
	})
	if err := env.act.ReconcilePending(context.Background()); err != nil {
		t.Fatalf("ReconcilePending: %v", err)
	}
	if len(closed) != 1 || closed[0] != 42 {
		t.Fatalf("CloseCheckRequest calls = %v, want [42]", closed)
	}
	row := env.actionRow(t, id)
	if row.Status != string(actionDone) || row.Finished == nil {
		t.Fatalf("row status=%q finished=%v, want done with finished time", row.Status, row.Finished)
	}
	res := actionResultOf(t, row)
	if res.Number != 42 || res.HeadSHA != "head42" {
		t.Fatalf("result = %+v, want number 42 and head head42", res)
	}
}

// TestActionDeleteBranchReconcileAndNotFound checks remote branch state and idempotent 404 handling for delete_branch.
func TestActionDeleteBranchReconcileAndNotFound(t *testing.T) {
	env := newActionTestEnv(t, 0)
	var deleted []string
	env.gh.configure(func(f *actionsFakeGitHub) {
		f.deleteFn = func(ctx context.Context, branch string) error {
			deleted = append(deleted, branch)
			if branch == "segment/missing-on-delete" {
				return &github.Error{Kind: github.NotFound, Status: 404, Message: "ref not found"}
			}
			return nil
		}
	})
	missingID := env.seedAction(t, actionRow{
		Target: "main",
		Kind:   actionKindDeleteBranch,
		Intent: `{"branch":"segment/gone"}`,
	})
	if err := env.act.ReconcilePending(context.Background()); err != nil {
		t.Fatalf("ReconcilePending for missing branch: %v", err)
	}
	if len(deleted) != 0 {
		t.Fatalf("DeleteBranch called for absent branch: %v", deleted)
	}
	if row := env.actionRow(t, missingID); row.Status != string(actionDone) {
		t.Fatalf("absent branch status = %q, want done", row.Status)
	}

	env.gh.setBranch("segment/live", "head")
	liveID := env.seedAction(t, actionRow{
		Target: "main",
		Kind:   actionKindDeleteBranch,
		Intent: `{"branch":"segment/live"}`,
	})
	if err := env.act.ReconcilePending(context.Background()); err != nil {
		t.Fatalf("ReconcilePending for live branch: %v", err)
	}
	if len(deleted) != 1 || deleted[0] != "segment/live" {
		t.Fatalf("DeleteBranch calls = %v, want [segment/live]", deleted)
	}
	if row := env.actionRow(t, liveID); row.Status != string(actionDone) {
		t.Fatalf("live branch status = %q, want done", row.Status)
	}

	notFoundID := env.seedAction(t, actionRow{
		Target: "main",
		Kind:   actionKindDeleteBranch,
		Intent: `{"branch":"segment/missing-on-delete"}`,
	})
	env.act.Kick()
	env.waitIdle(t)
	if row := env.actionRow(t, notFoundID); row.Status != string(actionDone) {
		t.Fatalf("DeleteBranch 404 status = %q, want done", row.Status)
	}
	if len(deleted) != 2 || deleted[1] != "segment/missing-on-delete" {
		t.Fatalf("DeleteBranch calls = %v, want second call for missing branch", deleted)
	}
}

// TestDeleteBranchRefusesChangedHead checks delete_branch keeps the branch when its head no longer matches the intent.
func TestDeleteBranchRefusesChangedHead(t *testing.T) {
	t.Run("reconcile preserves branch with new commit", func(t *testing.T) {
		env := newActionTestEnv(t, 0)
		logs := &syncBuffer{}
		env.act.logger = slog.New(slog.NewTextHandler(logs, &slog.HandlerOptions{Level: slog.LevelInfo}))
		env.gh.setBranch("segment/live", "new-head")
		id := env.seedAction(t, actionRow{
			Target: "main",
			Kind:   actionKindDeleteBranch,
			Intent: `{"target":"main","segment_id":7,"branch":"segment/live","head":"old-head"}`,
		})
		if err := env.act.ReconcilePending(context.Background()); err != nil {
			t.Fatalf("ReconcilePending: %v", err)
		}
		if row := env.actionRow(t, id); row.Status != string(actionDone) {
			t.Fatalf("delete action status = %q, want done", row.Status)
		}
		if calls := env.gh.branchHeadCallCount("segment/live"); calls != 1 {
			t.Errorf("BranchHead calls = %d, want 1 (reconcile must not read twice)", calls)
		}
		if deleted := env.gh.deletedBranchCalls(); len(deleted) != 0 {
			t.Errorf("DeleteBranch calls = %v, want none", deleted)
		}
		if !strings.Contains(logs.String(), "delete_branch skipped") {
			t.Errorf("logs = %q, want INFO delete_branch skipped", logs.String())
		}
	})

	t.Run("worker preserves branch with new commit", func(t *testing.T) {
		env := newActionTestEnv(t, 0)
		logs := &syncBuffer{}
		env.act.logger = slog.New(slog.NewTextHandler(logs, &slog.HandlerOptions{Level: slog.LevelInfo}))
		env.gh.setBranch("segment/worker", "new-head")
		id := env.seedAction(t, actionRow{
			Target: "main",
			Kind:   actionKindDeleteBranch,
			Intent: `{"target":"main","segment_id":8,"branch":"segment/worker","head":"old-head"}`,
		})
		env.act.Kick()
		env.waitIdle(t)
		if row := env.actionRow(t, id); row.Status != string(actionDone) {
			t.Fatalf("delete action status = %q, want done", row.Status)
		}
		if deleted := env.gh.deletedBranchCalls(); len(deleted) != 0 {
			t.Errorf("DeleteBranch calls = %v, want none", deleted)
		}
		if !strings.Contains(logs.String(), "delete_branch skipped") {
			t.Errorf("logs = %q, want INFO delete_branch skipped", logs.String())
		}
	})
}

// TestActionCancelRunReconcileAndNotFoundConflict checks canonical cancel_run recovery and 404/409 completion.
func TestActionCancelRunReconcileAndNotFoundConflict(t *testing.T) {
	env := newActionTestEnv(t, 0)
	var cancelled []int64
	env.gh.configure(func(f *actionsFakeGitHub) {
		f.cancelFn = func(ctx context.Context, runID int64) error {
			cancelled = append(cancelled, runID)
			switch runID {
			case 78:
				return &github.Error{Kind: github.NotFound, Status: 404, Message: "run not found"}
			case 79:
				return &github.Error{Kind: github.Conflict, Status: 409, Message: "run already completed"}
			}
			return nil
		}
	})
	env.gh.setWorkflowRuns(
		github.WorkflowRun{ID: 77, Status: "in_progress", RunAttempt: 1},
		github.WorkflowRun{ID: 80, Status: "completed", Conclusion: "cancelled", RunAttempt: 1},
		github.WorkflowRun{ID: 81, Status: "in_progress", RunAttempt: 1},
	)
	activeID := env.seedAction(t, actionRow{
		Target: "main",
		Kind:   actionKindCancelRun,
		Intent: `{"run_id":77,"segment_id":9}`,
	})
	if err := env.act.ReconcilePending(context.Background()); err != nil {
		t.Fatalf("ReconcilePending active run: %v", err)
	}
	if len(cancelled) != 1 || cancelled[0] != 77 {
		t.Fatalf("CancelRun calls = %v, want [77]", cancelled)
	}
	if row := env.actionRow(t, activeID); row.Status != string(actionDone) {
		t.Fatalf("active run status = %q, want done", row.Status)
	}
	if res := actionResultOf(t, env.actionRow(t, activeID)); res.RunID != 77 {
		t.Fatalf("active run result = %+v, want run_id 77", res)
	}

	completedID := env.seedAction(t, actionRow{
		Target: "main",
		Kind:   actionKindCancelRun,
		Intent: `{"run_id":80,"segment_id":9}`,
	})
	if err := env.act.ReconcilePending(context.Background()); err != nil {
		t.Fatalf("ReconcilePending completed run: %v", err)
	}
	if len(cancelled) != 1 {
		t.Fatalf("CancelRun called for already completed run: %v", cancelled)
	}
	if row := env.actionRow(t, completedID); row.Status != string(actionDone) {
		t.Fatalf("completed run status = %q, want done", row.Status)
	}

	notFoundID := env.seedAction(t, actionRow{
		Target: "main",
		Kind:   actionKindCancelRun,
		Intent: `{"run_id":78,"segment_id":9}`,
	})
	conflictID := env.seedAction(t, actionRow{
		Target: "main",
		Kind:   actionKindCancelRun,
		Intent: `{"run_id":79,"segment_id":9}`,
	})
	env.act.Kick()
	env.waitIdle(t)
	if row := env.actionRow(t, notFoundID); row.Status != string(actionDone) {
		t.Fatalf("CancelRun 404 status = %q, want done", row.Status)
	}
	if row := env.actionRow(t, conflictID); row.Status != string(actionDone) {
		t.Fatalf("CancelRun 409 status = %q, want done", row.Status)
	}
}

// TestActionPendingRetentionAndBackoff checks transient failures keep pending rows and retry with capped backoff.
func TestActionPendingRetentionAndBackoff(t *testing.T) {
	env := newActionTestEnv(t, 0)
	var mu sync.Mutex
	calls := 0
	env.act.Register(actionKindCreateCheckRequest, func(ctx context.Context, tx *gorm.DB, a actionRow) (actionResult, actionOutcome, error) {
		mu.Lock()
		calls++
		call := calls
		mu.Unlock()
		if call <= 2 {
			return actionResult{}, "", &github.Error{Kind: github.GitHub, Status: 502, Message: "upstream down"}
		}
		return actionResult{Number: 7, URL: "https://example.test/pr/7", HeadSHA: "head7"}, actionDone, nil
	})
	intent := actionIntent{Kind: actionKindCreateCheckRequest, Target: "main", SegmentID: 3, Branch: "segment/a", Base: "main", Head: "head7", Title: "check", Body: "body"}
	id := env.enqueueAction(t, intent)
	env.act.Kick()
	env.waitIdle(t)
	callCount := func() int {
		mu.Lock()
		defer mu.Unlock()
		return calls
	}
	if callCount() != 1 {
		t.Fatalf("calls after first failure = %d, want 1", callCount())
	}
	row := env.actionRow(t, id)
	if row.Status != string(actionPending) || row.Finished != nil {
		t.Fatalf("row after transient failure status=%q finished=%v, want pending and nil finished", row.Status, row.Finished)
	}
	if env.pendingCount(t) != 1 {
		t.Fatalf("pending rows = %d, want 1", env.pendingCount(t))
	}
	stored := row.Intent
	env.advanceToIdle(t, 500*time.Millisecond)
	if callCount() != 1 {
		t.Fatalf("calls before first backoff = %d, want 1", callCount())
	}
	env.advanceToIdle(t, 500*time.Millisecond)
	if callCount() != 2 {
		t.Fatalf("calls at first backoff = %d, want 2", callCount())
	}
	if row := env.actionRow(t, id); row.Status != string(actionPending) || row.Intent != stored {
		t.Fatalf("row after second failure status=%q intent changed=%v, want pending intent preserved", row.Status, row.Intent != stored)
	}
	env.advanceToIdle(t, 1500*time.Millisecond)
	if callCount() != 2 {
		t.Fatalf("calls before second backoff = %d, want 2", callCount())
	}
	env.advanceToIdle(t, 500*time.Millisecond)
	if callCount() != 3 {
		t.Fatalf("calls at second backoff = %d, want 3", callCount())
	}
	row = env.actionRow(t, id)
	if row.Status != string(actionDone) || row.Finished == nil {
		t.Fatalf("final row status=%q finished=%v, want done", row.Status, row.Finished)
	}
	res := actionResultOf(t, row)
	if res.Number != 7 || res.URL != "https://example.test/pr/7" || res.HeadSHA != "head7" {
		t.Fatalf("result = %+v, want handler result", res)
	}
}

// TestActionBackoffCap checks retry delays double and cap at min(poll-interval, 20s).
func TestActionBackoffCap(t *testing.T) {
	env := newActionTestEnv(t, 3*time.Second)
	var mu sync.Mutex
	calls := 0
	env.act.Register(actionKindCreateCheckRequest, func(ctx context.Context, tx *gorm.DB, a actionRow) (actionResult, actionOutcome, error) {
		mu.Lock()
		calls++
		mu.Unlock()
		return actionResult{}, "", &github.Error{Kind: github.GitHub, Status: 500, Message: "still down"}
	})
	callCount := func() int {
		mu.Lock()
		defer mu.Unlock()
		return calls
	}
	id := env.enqueueAction(t, actionIntent{Kind: actionKindCreateCheckRequest, Target: "main", Branch: "segment/a", Head: "head"})
	env.act.Kick()
	env.waitIdle(t)
	if callCount() != 1 {
		t.Fatalf("initial calls = %d, want 1", callCount())
	}
	env.advanceToIdle(t, 1*time.Second)
	if callCount() != 2 {
		t.Fatalf("calls after 1s = %d, want 2", callCount())
	}
	env.advanceToIdle(t, 1*time.Second)
	if callCount() != 2 {
		t.Fatalf("calls after 2s = %d, want 2", callCount())
	}
	env.advanceToIdle(t, 1*time.Second)
	if callCount() != 3 {
		t.Fatalf("calls after 3s = %d, want 3", callCount())
	}
	env.advanceToIdle(t, 2*time.Second)
	if callCount() != 3 {
		t.Fatalf("calls after 5s = %d, want 3 (cap 3s)", callCount())
	}
	env.advanceToIdle(t, 1*time.Second)
	if callCount() != 4 {
		t.Fatalf("calls after 6s = %d, want 4", callCount())
	}
	if row := env.actionRow(t, id); row.Status != string(actionPending) {
		t.Fatalf("status = %q, want pending", row.Status)
	}
	if got := env.act.backoffDelay(6); got != 3*time.Second {
		t.Fatalf("backoffDelay(6) = %v, want 3s", got)
	}
	longPoll := &actionExecutor{pollInterval: 60 * time.Second}
	if got := longPoll.backoffDelay(10); got != 20*time.Second {
		t.Fatalf("backoffDelay with long poll = %v, want 20s", got)
	}
}

// TestActionAuthErrorMarksFailed checks authentication errors terminalize the action as failed without retry.
func TestActionAuthErrorMarksFailed(t *testing.T) {
	env := newActionTestEnv(t, 0)
	var mu sync.Mutex
	calls := 0
	env.act.Register(actionKindCreateCheckRequest, func(ctx context.Context, tx *gorm.DB, a actionRow) (actionResult, actionOutcome, error) {
		mu.Lock()
		calls++
		mu.Unlock()
		return actionResult{}, "", &github.Error{Kind: github.Auth, Status: 401, Message: "bad token"}
	})
	id := env.enqueueAction(t, actionIntent{Kind: actionKindCreateCheckRequest, Target: "main", Branch: "segment/a", Head: "head"})
	env.act.Kick()
	env.waitIdle(t)
	row := env.actionRow(t, id)
	if row.Status != string(actionFailed) || row.Finished == nil {
		t.Fatalf("auth failure status=%q finished=%v, want failed with finished time", row.Status, row.Finished)
	}
	res := actionResultOf(t, row)
	if res.ErrorKind != "auth-error" || !strings.Contains(res.Error, "bad token") {
		t.Fatalf("result = %+v, want auth-error with message", res)
	}
	env.advanceToIdle(t, time.Hour)
	mu.Lock()
	defer mu.Unlock()
	if calls != 1 {
		t.Fatalf("handler calls = %d, want 1 (no retry on auth-error)", calls)
	}
}

// TestActionLandReconcileHeadChecksAndErrors checks pending land outcomes through tick: idempotent completion, push retry, conflict details and branch protection.
func TestActionLandReconcileHeadChecksAndErrors(t *testing.T) {
	t.Run("head equal to segment head completes without update", func(t *testing.T) {
		env := newLandingTestEnv(t, nil)
		env.gh.setBranch("main", "head1")
		env.seedTarget(t, "main", "base-0", func(row *targetRow) { row.NextBase = "head1" })
		seg := env.seedSegment(t, "main", "train/main/1", "base-0", "head1", "passed", "segment", nil, env.now)
		id := landingEnqueueLandAction(t, env, seg)
		if err := env.act.ReconcilePending(context.Background()); err != nil {
			t.Fatalf("ReconcilePending head-equal land: %v", err)
		}
		if row := env.loadActionRow(t, id); row.Status != string(actionPending) {
			t.Fatalf("land status after reconcile = %q, want pending (executor ignores land)", row.Status)
		}
		requireTickNoError(t, env.svc.TickNow(context.Background(), "main"))
		env.waitIdle(t)
		if attempts := env.gh.updateRefAttempts(); len(attempts) != 0 {
			t.Fatalf("UpdateRef attempts = %+v, want none", attempts)
		}
		if got := env.loadSegment(t, seg.ID); got.State != "landed" || got.Ended == nil {
			t.Fatalf("segment = state %q ended %v, want landed", got.State, got.Ended)
		}
		if target := env.loadTarget(t, "main"); target.TargetHead != "head1" || target.LastLandedHead != "head1" {
			t.Fatalf("target = %+v, want head1", target)
		}
		row := env.loadActionRow(t, id)
		if row.Status != string(actionDone) {
			t.Fatalf("head-equal action status = %q, want done", row.Status)
		}
		if res := landingActionResult(t, row); res.HeadSHA != "head1" {
			t.Fatalf("head-equal result = %+v, want head1", res)
		}
	})

	t.Run("tick pushes and completes pending land", func(t *testing.T) {
		env := newLandingTestEnv(t, nil)
		env.gh.setBranch("main", "base-0")
		env.seedTarget(t, "main", "base-0", func(row *targetRow) { row.NextBase = "head3" })
		seg := env.seedSegment(t, "main", "train/main/1", "base-0", "head3", "passed", "segment", nil, env.now)
		id := landingEnqueueLandAction(t, env, seg)
		if err := env.act.ReconcilePending(context.Background()); err != nil {
			t.Fatalf("ReconcilePending land re-execute: %v", err)
		}
		requireTickNoError(t, env.svc.TickNow(context.Background(), "main"))
		env.waitIdle(t)
		if attempts := env.gh.updateRefAttempts(); len(attempts) != 1 || attempts[0].Branch != "main" || attempts[0].SHA != "head3" {
			t.Fatalf("UpdateRef attempts = %+v, want one main->head3", attempts)
		}
		if got := env.loadSegment(t, seg.ID); got.State != "landed" {
			t.Fatalf("segment = %q, want landed", got.State)
		}
		row := env.loadActionRow(t, id)
		if row.Status != string(actionDone) {
			t.Fatalf("re-executed land status = %q, want done", row.Status)
		}
	})

	t.Run("conflict response records conflict head and retries later", func(t *testing.T) {
		env := newLandingTestEnv(t, nil)
		env.gh.setBranch("main", "base-0")
		env.seedTarget(t, "main", "base-0", nil)
		seg := env.seedSegment(t, "main", "train/main/1", "base-0", "head4", "passed", "segment", nil, env.now)
		env.gh.setUpdateRefFn(func(ctx context.Context, branch, sha string) error {
			return &github.Error{Kind: github.Conflict, Status: 422, Message: "not a fast-forward", CurrentHead: "remote-head"}
		})
		requireTickNoError(t, env.svc.TickNow(context.Background(), "main"))
		lands := landActions(t, env)
		if len(lands) != 1 || lands[0].Status != string(actionFailed) || lands[0].Finished == nil {
			t.Fatalf("land actions = %+v, want one failed with finished", lands)
		}
		res := landingActionResult(t, lands[0])
		if res.ErrorKind != "conflict" || res.ConflictHead != "remote-head" {
			t.Fatalf("conflict result = %+v, want conflict and remote-head", res)
		}
		if got := env.loadSegment(t, seg.ID); got.State != "passed" {
			t.Fatalf("segment = %q, want passed", got.State)
		}
		env.clk.Advance(time.Hour)
		requireTickNoError(t, env.svc.TickNow(context.Background(), "main"))
		if attempts := env.gh.updateRefAttempts(); len(attempts) != 2 {
			t.Fatalf("UpdateRef attempts after conflict = %+v, want 2", attempts)
		}
		if lands := landActions(t, env); len(lands) != 2 {
			t.Fatalf("land actions after second tick = %+v, want two", lands)
		}
	})

	t.Run("branch protection fails intent and returns problem", func(t *testing.T) {
		env := newLandingTestEnv(t, nil)
		env.gh.setBranch("main", "base-0")
		env.seedTarget(t, "main", "base-0", nil)
		seg := env.seedSegment(t, "main", "train/main/1", "base-0", "head5", "passed", "segment", nil, env.now)
		env.gh.setUpdateRefFn(func(ctx context.Context, branch, sha string) error {
			return &github.Error{Kind: github.BranchProtected, Status: 422, Message: "protected branch rule", CurrentHead: ""}
		})
		err := env.svc.TickNow(context.Background(), "main")
		if err == nil {
			t.Fatal("TickNow = nil, want branch-protected problem")
		}
		code, status, _ := problemCode(t, err)
		if code != "urn:merge-train:branch-protected" || status != 409 {
			t.Fatalf("TickNow problem = %s/%d, want branch-protected/409", code, status)
		}
		lands := landActions(t, env)
		if len(lands) != 1 || lands[0].Status != string(actionFailed) {
			t.Fatalf("branch-protected land status = %+v, want one failed", lands)
		}
		res := landingActionResult(t, lands[0])
		if res.ErrorKind != "branch-protected" || !strings.Contains(res.Error, "protected branch") {
			t.Fatalf("branch-protected result = %+v", res)
		}
		if got := env.loadSegment(t, seg.ID); got.State != "passed" {
			t.Fatalf("segment = %q, want passed", got.State)
		}
	})
}

// TestActionCreateCheckRequestReconcileIdempotent checks EnsureCheckRequest recovery deduplicates and conflicts fail.
func TestActionCreateCheckRequestReconcileIdempotent(t *testing.T) {
	env := newActionTestEnv(t, 0)
	var mu sync.Mutex
	var requests []github.CheckRequest
	handlerCalls := 0
	env.act.Register(actionKindCreateCheckRequest, func(ctx context.Context, tx *gorm.DB, a actionRow) (actionResult, actionOutcome, error) {
		intent, err := decodeActionIntent(a)
		if err != nil {
			return actionResult{}, actionFailed, err
		}
		req := github.CheckRequest{
			HeadBranch: intent.Branch,
			BaseBranch: intent.Base,
			Title:      intent.Title,
			Body:       intent.Body,
			HeadSHA:    intent.Head,
		}
		mu.Lock()
		handlerCalls++
		requests = append(requests, req)
		mu.Unlock()
		ref, err := env.svc.githubFor(a.Target).EnsureCheckRequest(ctx, req)
		if err != nil {
			return actionResult{}, "", err
		}
		return actionResult{Number: ref.Number, URL: ref.URL, HeadSHA: ref.HeadSHA}, actionDone, nil
	})
	rawIntent, _ := json.Marshal(actionIntent{
		Kind:      actionKindCreateCheckRequest,
		Target:    "main",
		SegmentID: 3,
		Branch:    "segment/a",
		Base:      "main",
		Head:      "headsha",
		Title:     "merge segment/a",
		Body:      "check request body",
	})
	firstID := env.seedAction(t, actionRow{Target: "main", Kind: actionKindCreateCheckRequest, Intent: string(rawIntent)})
	if err := env.act.ReconcilePending(context.Background()); err != nil {
		t.Fatalf("ReconcilePending create: %v", err)
	}
	if env.gh.ensureCheckRequestCalls() != 1 {
		t.Fatalf("EnsureCheckRequest calls = %d, want 1", env.gh.ensureCheckRequestCalls())
	}
	mu.Lock()
	if len(requests) != 1 {
		t.Fatalf("handler requests = %d, want 1", len(requests))
	}
	gotReq := requests[0]
	mu.Unlock()
	if gotReq.HeadBranch != "segment/a" || gotReq.BaseBranch != "main" || gotReq.HeadSHA != "headsha" || gotReq.Title != "merge segment/a" || gotReq.Body != "check request body" {
		t.Fatalf("CheckRequest passed to handler = %+v", gotReq)
	}
	firstRow := env.actionRow(t, firstID)
	if firstRow.Status != string(actionDone) {
		t.Fatalf("first create status = %q, want done", firstRow.Status)
	}
	firstRes := actionResultOf(t, firstRow)
	if firstRes.Number == 0 || firstRes.URL == "" || firstRes.HeadSHA != "headsha" {
		t.Fatalf("first create result = %+v", firstRes)
	}

	secondID := env.seedAction(t, actionRow{Target: "main", Kind: actionKindCreateCheckRequest, Intent: string(rawIntent)})
	if err := env.act.ReconcilePending(context.Background()); err != nil {
		t.Fatalf("ReconcilePending replay create: %v", err)
	}
	if env.gh.ensureCheckRequestCalls() != 2 {
		t.Fatalf("EnsureCheckRequest replay calls = %d, want 2", env.gh.ensureCheckRequestCalls())
	}
	secondRes := actionResultOf(t, env.actionRow(t, secondID))
	if secondRes.Number != firstRes.Number || secondRes.URL != firstRes.URL || secondRes.HeadSHA != firstRes.HeadSHA {
		t.Fatalf("replayed create result = %+v, want same as %+v", secondRes, firstRes)
	}
	env.gh.mu.Lock()
	prCount := len(env.gh.fakeGitHub.prs)
	env.gh.mu.Unlock()
	if prCount != 1 {
		t.Fatalf("open pull request count = %d, want 1 after idempotent recovery", prCount)
	}

	env.act.Register(actionKindCreateCheckRequest, func(ctx context.Context, tx *gorm.DB, a actionRow) (actionResult, actionOutcome, error) {
		return actionResult{}, "", &github.Error{Kind: github.Conflict, Status: 409, Message: "pull request head differs", CurrentHead: "other"}
	})
	conflictID := env.seedAction(t, actionRow{Target: "main", Kind: actionKindCreateCheckRequest, Intent: string(rawIntent)})
	if err := env.act.ReconcilePending(context.Background()); err != nil {
		t.Fatalf("ReconcilePending conflict create: %v", err)
	}
	conflictRow := env.actionRow(t, conflictID)
	if conflictRow.Status != string(actionFailed) {
		t.Fatalf("create conflict status = %q, want failed", conflictRow.Status)
	}
	conflictRes := actionResultOf(t, conflictRow)
	if conflictRes.ErrorKind != "conflict" || conflictRes.ConflictHead != "other" {
		t.Fatalf("create conflict result = %+v, want conflict and other", conflictRes)
	}
}

// TestActionRerunFailedJobsReconcile checks attempt reconciliation and MayHaveSucceeded handling avoid duplicate reruns.
func TestActionRerunFailedJobsReconcile(t *testing.T) {
	t.Run("attempt already increased", func(t *testing.T) {
		env := newActionTestEnv(t, 0)
		env.gh.setWorkflowRuns(github.WorkflowRun{ID: 500, Status: "in_progress", RunAttempt: 2})
		var handlerCalls int
		env.act.Register(actionKindRerunFailedJobs, func(ctx context.Context, tx *gorm.DB, a actionRow) (actionResult, actionOutcome, error) {
			handlerCalls++
			return actionResult{}, actionDone, nil
		})
		id := env.seedAction(t, actionRow{
			Target: "main",
			Kind:   actionKindRerunFailedJobs,
			Intent: `{"target":"main","segment_id":2,"run_id":500,"previous_attempt":1}`,
		})
		if err := env.act.ReconcilePending(context.Background()); err != nil {
			t.Fatalf("ReconcilePending: %v", err)
		}
		if handlerCalls != 0 {
			t.Fatalf("rerun handler calls = %d, want 0 when attempt already increased", handlerCalls)
		}
		if calls := env.gh.rerunCalls(); len(calls) != 0 {
			t.Fatalf("RerunFailedJobs calls = %v, want none", calls)
		}
		row := env.actionRow(t, id)
		if row.Status != string(actionDone) {
			t.Fatalf("status = %q, want done", row.Status)
		}
		if res := actionResultOf(t, row); res.RunID != 500 || res.Attempt != 2 {
			t.Fatalf("result = %+v, want run 500 attempt 2", res)
		}
	})

	t.Run("may have succeeded confirmed by attempt", func(t *testing.T) {
		env := newActionTestEnv(t, 0)
		env.gh.setWorkflowRuns(github.WorkflowRun{ID: 600, Status: "in_progress", RunAttempt: 1})
		calls := 0
		env.act.Register(actionKindRerunFailedJobs, func(ctx context.Context, tx *gorm.DB, a actionRow) (actionResult, actionOutcome, error) {
			calls++
			env.gh.setRunAttempt(600, 2)
			return actionResult{}, "", &github.Error{Kind: github.GitHub, Status: 502, Message: "response lost", MayHaveSucceeded: true}
		})
		id := env.seedAction(t, actionRow{
			Target: "main",
			Kind:   actionKindRerunFailedJobs,
			Intent: `{"target":"main","segment_id":2,"run_id":600,"previous_attempt":1}`,
		})
		if err := env.act.ReconcilePending(context.Background()); err != nil {
			t.Fatalf("ReconcilePending: %v", err)
		}
		if calls != 1 {
			t.Fatalf("handler calls = %d, want 1", calls)
		}
		row := env.actionRow(t, id)
		if row.Status != string(actionDone) {
			t.Fatalf("status = %q, want done after attempt increased", row.Status)
		}
		if res := actionResultOf(t, row); res.Attempt != 2 || res.RunID != 600 {
			t.Fatalf("result = %+v, want attempt 2 run 600", res)
		}
	})

	t.Run("may have succeeded stays pending until attempt resolves", func(t *testing.T) {
		env := newActionTestEnv(t, 0)
		env.gh.setWorkflowRuns(github.WorkflowRun{ID: 700, Status: "in_progress", RunAttempt: 1})
		calls := 0
		env.act.Register(actionKindRerunFailedJobs, func(ctx context.Context, tx *gorm.DB, a actionRow) (actionResult, actionOutcome, error) {
			calls++
			_, err := env.svc.githubFor(a.Target).RerunFailedJobs(ctx, 700)
			if err != nil {
				return actionResult{}, "", err
			}
			return actionResult{}, "", &github.Error{Kind: github.GitHub, Status: 502, Message: "timeout", MayHaveSucceeded: true}
		})
		id := env.seedAction(t, actionRow{
			Target: "main",
			Kind:   actionKindRerunFailedJobs,
			Intent: `{"target":"main","segment_id":2,"run_id":700,"previous_attempt":1}`,
		})
		if err := env.act.ReconcilePending(context.Background()); err != nil {
			t.Fatalf("ReconcilePending first pass: %v", err)
		}
		if calls != 1 || len(env.gh.rerunCalls()) != 1 {
			t.Fatalf("calls=%d rerunCalls=%v, want one attempt", calls, env.gh.rerunCalls())
		}
		if row := env.actionRow(t, id); row.Status != string(actionPending) || row.Finished != nil {
			t.Fatalf("status=%q finished=%v, want pending", row.Status, row.Finished)
		}
		env.gh.setRunAttempt(700, 2)
		if err := env.act.ReconcilePending(context.Background()); err != nil {
			t.Fatalf("ReconcilePending second pass: %v", err)
		}
		if calls != 1 || len(env.gh.rerunCalls()) != 1 {
			t.Fatalf("after attempt increased calls=%d rerunCalls=%v, want no resend", calls, env.gh.rerunCalls())
		}
		row := env.actionRow(t, id)
		if row.Status != string(actionDone) {
			t.Fatalf("status = %q, want done", row.Status)
		}
		if res := actionResultOf(t, row); res.Attempt != 2 {
			t.Fatalf("result = %+v, want attempt 2", res)
		}
	})

	t.Run("definitive failure resends once on retry", func(t *testing.T) {
		env := newActionTestEnv(t, 0)
		env.gh.setWorkflowRuns(github.WorkflowRun{ID: 800, Status: "in_progress", RunAttempt: 1})
		calls := 0
		env.act.Register(actionKindRerunFailedJobs, func(ctx context.Context, tx *gorm.DB, a actionRow) (actionResult, actionOutcome, error) {
			calls++
			if calls == 1 {
				return actionResult{}, "", &github.Error{Kind: github.GitHub, Status: 422, Message: "temporary failure"}
			}
			return actionResult{RunID: 800, Attempt: 2}, actionDone, nil
		})
		id := env.seedAction(t, actionRow{
			Target: "main",
			Kind:   actionKindRerunFailedJobs,
			Intent: `{"target":"main","segment_id":2,"run_id":800,"previous_attempt":1}`,
		})
		env.act.Kick()
		env.waitIdle(t)
		if calls != 1 || env.actionRow(t, id).Status != string(actionPending) {
			t.Fatalf("after first call calls=%d status=%q, want pending", calls, env.actionRow(t, id).Status)
		}
		env.advanceToIdle(t, time.Second)
		if calls != 2 {
			t.Fatalf("handler calls after retry = %d, want 2", calls)
		}
		row := env.actionRow(t, id)
		if row.Status != string(actionDone) {
			t.Fatalf("status after retry = %q, want done", row.Status)
		}
		if res := actionResultOf(t, row); res.RunID != 800 || res.Attempt != 2 {
			t.Fatalf("result = %+v, want run 800 attempt 2", res)
		}
	})
}

// TestActionRerunMayHaveSucceededDoesNotResend checks an unknown rerun outcome with unchanged attempt does not resend on every backoff cycle.
func TestActionRerunMayHaveSucceededDoesNotResend(t *testing.T) {
	env := newActionTestEnv(t, 0)
	env.gh.setWorkflowRuns(github.WorkflowRun{ID: 900, Status: "in_progress", RunAttempt: 1})
	var mu sync.Mutex
	handlerCalls := 0
	env.act.Register(actionKindRerunFailedJobs, func(ctx context.Context, tx *gorm.DB, a actionRow) (actionResult, actionOutcome, error) {
		mu.Lock()
		handlerCalls++
		mu.Unlock()
		if _, err := env.svc.githubFor(a.Target).RerunFailedJobs(ctx, 900); err != nil {
			return actionResult{}, "", err
		}
		return actionResult{}, "", &github.Error{Kind: github.GitHub, Status: 502, Message: "response lost", MayHaveSucceeded: true}
	})
	id := env.seedAction(t, actionRow{
		Target: "main",
		Kind:   actionKindRerunFailedJobs,
		Intent: `{"target":"main","segment_id":2,"run_id":900,"previous_attempt":1}`,
	})

	env.act.Kick()
	env.waitIdle(t)
	if row := env.actionRow(t, id); row.Status != string(actionPending) || row.Finished != nil {
		t.Fatalf("initial unknown outcome status=%q finished=%v, want pending", row.Status, row.Finished)
	}
	for i := 0; i < 4; i++ {
		env.advanceToIdle(t, 20*time.Second)
	}
	mu.Lock()
	callsAfterCycles := handlerCalls
	mu.Unlock()
	rerunsAfterCycles := len(env.gh.rerunCalls())
	if callsAfterCycles > 2 {
		t.Fatalf("rerun handler calls after backoff cycles = %d, want at most initial plus one gated resend", callsAfterCycles)
	}
	if rerunsAfterCycles > 2 {
		t.Fatalf("RerunFailedJobs calls after backoff cycles = %d, want at most initial plus one gated resend", rerunsAfterCycles)
	}
	if callsAfterCycles == 0 || rerunsAfterCycles == 0 {
		t.Fatalf("calls=%d reruns=%d, want the initial attempt", callsAfterCycles, rerunsAfterCycles)
	}
	if row := env.actionRow(t, id); row.Status != string(actionPending) || row.Finished != nil {
		t.Fatalf("after backoff cycles status=%q finished=%v, want pending until attempt changes", row.Status, row.Finished)
	}

	env.gh.setRunAttempt(900, 2)
	env.advanceToIdle(t, 20*time.Second)
	row := env.actionRow(t, id)
	if row.Status != string(actionDone) || row.Finished == nil {
		t.Fatalf("after attempt increased status=%q finished=%v, want done", row.Status, row.Finished)
	}
	if res := actionResultOf(t, row); res.RunID != 900 || res.Attempt != 2 {
		t.Fatalf("result = %+v, want run 900 attempt 2", res)
	}
	mu.Lock()
	finalCalls := handlerCalls
	mu.Unlock()
	if finalCalls != callsAfterCycles {
		t.Fatalf("handler calls after attempt change = %d, want %d (no resend)", finalCalls, callsAfterCycles)
	}
}

// TestActionWaitIdleWaitsForQueueAndSerializes checks WaitIdle blocks until queued actions finish and handlers run one at a time.
func TestActionWaitIdleWaitsForQueueAndSerializes(t *testing.T) {
	env := newActionTestEnv(t, 0)
	started := make(chan int, 2)
	release := make(chan struct{})
	var mu sync.Mutex
	active := 0
	maxActive := 0
	calls := 0
	env.act.Register(actionKindCreateCheckRequest, func(ctx context.Context, tx *gorm.DB, a actionRow) (actionResult, actionOutcome, error) {
		mu.Lock()
		active++
		calls++
		call := calls
		if active > maxActive {
			maxActive = active
		}
		mu.Unlock()
		started <- call
		select {
		case <-release:
		case <-ctx.Done():
			return actionResult{}, actionFailed, ctx.Err()
		}
		mu.Lock()
		active--
		mu.Unlock()
		return actionResult{Number: call}, actionDone, nil
	})
	intent := actionIntent{Kind: actionKindCreateCheckRequest, Target: "main", Branch: "segment/a", Head: "head"}
	firstID := env.seedAction(t, actionRow{Kind: actionKindCreateCheckRequest, Target: "main", Intent: mustIntentJSON(t, intent), Created: supportTestTime})
	secondID := env.seedAction(t, actionRow{Kind: actionKindCreateCheckRequest, Target: "main", Intent: mustIntentJSON(t, intent), Created: supportTestTime.Add(time.Second)})
	env.act.Kick()

	idleCtx, idleCancel := context.WithTimeout(context.Background(), testHangTimeout)
	defer idleCancel()
	idleDone := make(chan error, 1)
	go func() {
		idleDone <- env.act.WaitIdle(idleCtx)
	}()

	select {
	case call := <-started:
		if call != 1 {
			t.Fatalf("first started call = %d, want 1", call)
		}
	case <-time.After(testHangTimeout):
		t.Fatal("timed out waiting for first handler call")
	}
	select {
	case err := <-idleDone:
		t.Fatalf("WaitIdle returned %v while handler was executing", err)
	default:
	}
	release <- struct{}{}
	select {
	case call := <-started:
		if call != 2 {
			t.Fatalf("second started call = %d, want 2", call)
		}
	case <-time.After(testHangTimeout):
		t.Fatal("timed out waiting for second handler call")
	}
	select {
	case err := <-idleDone:
		t.Fatalf("WaitIdle returned %v while second action was queued/executing", err)
	default:
	}
	release <- struct{}{}
	select {
	case err := <-idleDone:
		if err != nil {
			t.Fatalf("WaitIdle returned error: %v", err)
		}
	case <-time.After(testHangTimeout):
		t.Fatal("timed out waiting for WaitIdle to return")
	}
	mu.Lock()
	gotCalls, gotMax := calls, maxActive
	mu.Unlock()
	if gotCalls != 2 {
		t.Fatalf("handler calls = %d, want 2", gotCalls)
	}
	if gotMax != 1 {
		t.Fatalf("max concurrent handlers = %d, want 1", gotMax)
	}
	for _, id := range []int64{firstID, secondID} {
		if row := env.actionRow(t, id); row.Status != string(actionDone) {
			t.Fatalf("action %d status = %q, want done", id, row.Status)
		}
	}
}

// TestActionHandlerPendingKeepsIntent checks a handler-returned pending outcome leaves the pending row and intent intact.
func TestActionHandlerPendingKeepsIntent(t *testing.T) {
	env := newActionTestEnv(t, 0)
	calls := 0
	env.act.Register(actionKindCreateCheckRequest, func(ctx context.Context, tx *gorm.DB, a actionRow) (actionResult, actionOutcome, error) {
		calls++
		return actionResult{Number: 12}, actionPending, nil
	})
	intent := actionIntent{Kind: actionKindCreateCheckRequest, Target: "main", SegmentID: 4, Branch: "segment/a", Head: "head4"}
	id := env.enqueueAction(t, intent)
	env.act.Kick()
	env.waitIdle(t)
	if calls != 1 {
		t.Fatalf("handler calls = %d, want 1", calls)
	}
	row := env.actionRow(t, id)
	if row.Status != string(actionPending) || row.Finished != nil || row.Result != "" {
		t.Fatalf("row status=%q finished=%v result=%q, want untouched pending row", row.Status, row.Finished, row.Result)
	}
	if row.Intent != mustIntentJSON(t, intent) {
		t.Fatalf("intent = %q, want %q", row.Intent, mustIntentJSON(t, intent))
	}
	if env.pendingCount(t) != 1 {
		t.Fatalf("pending rows = %d, want 1", env.pendingCount(t))
	}
	env.advanceToIdle(t, time.Second)
	if calls != 2 {
		t.Fatalf("handler calls after retry = %d, want 2", calls)
	}
	if row := env.actionRow(t, id); row.Status != string(actionPending) || row.Intent != mustIntentJSON(t, intent) {
		t.Fatalf("row after retry status=%q intent changed=%v", row.Status, row.Intent != mustIntentJSON(t, intent))
	}
}

// TestActionRateLimitedStaysPending checks rate-limited errors retain the action for a later retry.
func TestActionRateLimitedStaysPending(t *testing.T) {
	env := newActionTestEnv(t, 0)
	calls := 0
	env.act.Register(actionKindCreateCheckRequest, func(ctx context.Context, tx *gorm.DB, a actionRow) (actionResult, actionOutcome, error) {
		calls++
		if calls == 1 {
			return actionResult{}, "", &github.Error{Kind: github.RateLimited, Status: 429, Message: "slow down", RetryAfter: 2 * time.Second}
		}
		return actionResult{Number: 9}, actionDone, nil
	})
	id := env.enqueueAction(t, actionIntent{Kind: actionKindCreateCheckRequest, Target: "main", Branch: "segment/a", Head: "head"})
	env.act.Kick()
	env.waitIdle(t)
	if calls != 1 || env.actionRow(t, id).Status != string(actionPending) {
		t.Fatalf("after rate limit calls=%d status=%q, want pending", calls, env.actionRow(t, id).Status)
	}
	env.advanceToIdle(t, 2*time.Second)
	if calls != 2 {
		t.Fatalf("calls after RetryAfter = %d, want 2", calls)
	}
	if row := env.actionRow(t, id); row.Status != string(actionDone) {
		t.Fatalf("status after retry = %q, want done", row.Status)
	}
}

func mustIntentJSON(t *testing.T, intent actionIntent) string {
	t.Helper()
	raw, err := json.Marshal(intent)
	if err != nil {
		t.Fatalf("encoding intent: %v", err)
	}
	return string(raw)
}

// TestActionTimestampsMonotonicAfterLanding checks terminal actions finish after they were created and timestamps never regress by id.
func TestActionTimestampsMonotonicAfterLanding(t *testing.T) {
	env := newLandingTestEnv(t, nil)
	env.gh.setBranch("main", "base-0")
	env.seedTarget(t, "main", "base-0", nil)
	pr := 821
	env.seedSegment(t, "main", "train/main/1", "base-0", "head-1", "passed", "segment", &pr, env.now.Add(-30*time.Second))

	var advanced sync.Once
	env.gh.setBranchHook(func(ctx context.Context, branch string) (string, error, bool) {
		if branch == "main" {
			advanced.Do(func() { env.clk.Advance(3 * time.Second) })
		}
		return "", nil, false
	})
	env.gh.setUpdateRefFn(func(ctx context.Context, branch, sha string) error {
		env.clk.Advance(2 * time.Second)
		return nil
	})

	if err := env.svc.TickNow(context.Background(), "main"); err != nil {
		t.Fatalf("TickNow: %v", err)
	}
	env.waitIdle(t)
	rows := env.actionRows(t, "main")
	if len(rows) < 3 {
		t.Fatalf("actions = %+v, want land, close and delete actions", rows)
	}
	assertActionTimestampsMonotonic(t, rows)
}

func assertActionTimestampsMonotonic(t *testing.T, rows []actionRow) {
	t.Helper()
	var prevCreated time.Time
	var prevFinished time.Time
	haveFinished := false
	for _, row := range rows {
		if !prevCreated.IsZero() && row.Created.Before(prevCreated) {
			t.Errorf("action %d (%s) created %v precedes prior action created %v", row.ID, row.Kind, row.Created, prevCreated)
		}
		prevCreated = row.Created
		if row.Status != string(actionDone) && row.Status != string(actionFailed) {
			continue
		}
		if row.Finished == nil {
			t.Errorf("action %d (%s) status %s has nil finished", row.ID, row.Kind, row.Status)
			continue
		}
		if row.Finished.Before(row.Created) {
			t.Errorf("action %d (%s) finished %v precedes created %v", row.ID, row.Kind, *row.Finished, row.Created)
		}
		if haveFinished && row.Finished.Before(prevFinished) {
			t.Errorf("action %d (%s) finished %v precedes prior action finished %v", row.ID, row.Kind, *row.Finished, prevFinished)
		}
		prevFinished = *row.Finished
		haveFinished = true
	}
}
