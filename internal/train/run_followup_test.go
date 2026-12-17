package train

import (
	"bytes"
	"context"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/wangzw/merge-train/internal/github"
)

type lockedBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (b *lockedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.b.Write(p)
}

func (b *lockedBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.b.String()
}

func lockedBufferLines(b *lockedBuffer) []string {
	text := strings.TrimSpace(b.String())
	if text == "" {
		return nil
	}
	return strings.Split(text, "\n")
}

type runAttemptKey struct {
	RunID   int64
	Attempt int
}

type runReference struct {
	RunID   int64
	Attempt int
}

type runWorkflowRunsCall struct {
	SHA    string
	Filter github.RunFilter
}

type runCheckRunsCall struct {
	SHA    string
	Filter github.CheckFilter
}

type runFollowupClient struct {
	*checkLifecycleFakeGitHub

	mu               sync.Mutex
	attempts         map[runAttemptKey]github.WorkflowRun
	attemptErrs      map[runAttemptKey]error
	attemptHook      func(ctx context.Context, runID int64, attempt int) (github.WorkflowRun, error, bool)
	attemptCalls     []runReference
	runJobsHook      func(ctx context.Context, runID int64) ([]github.Job, error, bool)
	runJobsCalled    []int64
	workflowRunHook  func(ctx context.Context, sha string, filter github.RunFilter) ([]github.WorkflowRun, error, bool)
	workflowRunCalls []runWorkflowRunsCall
	checkRunHook     func(ctx context.Context, sha string, filter github.CheckFilter) ([]github.CheckRun, error, bool)
	checkRunCalls    []runCheckRunsCall
}

func newRunFollowupClient(gh *checkLifecycleFakeGitHub) *runFollowupClient {
	return &runFollowupClient{
		checkLifecycleFakeGitHub: gh,
		attempts:                 make(map[runAttemptKey]github.WorkflowRun),
		attemptErrs:              make(map[runAttemptKey]error),
	}
}

func (c *runFollowupClient) setAttempt(runID int64, attempt int, run github.WorkflowRun) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.attempts[runAttemptKey{RunID: runID, Attempt: attempt}] = run
}

func (c *runFollowupClient) setAttemptError(runID int64, attempt int, err error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.attemptErrs[runAttemptKey{RunID: runID, Attempt: attempt}] = err
}

func (c *runFollowupClient) setAttemptHook(hook func(ctx context.Context, runID int64, attempt int) (github.WorkflowRun, error, bool)) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.attemptHook = hook
}

func (c *runFollowupClient) setRunJobsHook(hook func(ctx context.Context, runID int64) ([]github.Job, error, bool)) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.runJobsHook = hook
}

func (c *runFollowupClient) setWorkflowRunsHook(hook func(ctx context.Context, sha string, filter github.RunFilter) ([]github.WorkflowRun, error, bool)) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.workflowRunHook = hook
}

func (c *runFollowupClient) setCheckRunsHook(hook func(ctx context.Context, sha string, filter github.CheckFilter) ([]github.CheckRun, error, bool)) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.checkRunHook = hook
}

func (c *runFollowupClient) checkRunsCallsSnapshot() []runCheckRunsCall {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make([]runCheckRunsCall, len(c.checkRunCalls))
	for i, call := range c.checkRunCalls {
		call.Filter.Checks = append([]github.RequiredCheck(nil), call.Filter.Checks...)
		out[i] = call
	}
	return out
}

func (c *runFollowupClient) workflowRunsCallsSnapshot() []runWorkflowRunsCall {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make([]runWorkflowRunsCall, len(c.workflowRunCalls))
	for i, call := range c.workflowRunCalls {
		call.Filter.Events = append([]string(nil), call.Filter.Events...)
		call.Filter.PullRequests = append([]int(nil), call.Filter.PullRequests...)
		call.Filter.CheckSuites = append([]int64(nil), call.Filter.CheckSuites...)
		out[i] = call
	}
	return out
}

func (c *runFollowupClient) attemptCallsSnapshot() []runReference {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]runReference(nil), c.attemptCalls...)
}

func (c *runFollowupClient) runJobsCallCount() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.runJobsCalled)
}

func (c *runFollowupClient) WorkflowRunAttempt(ctx context.Context, runID int64, attempt int) (github.WorkflowRun, error) {
	c.mu.Lock()
	c.attemptCalls = append(c.attemptCalls, runReference{RunID: runID, Attempt: attempt})
	hook := c.attemptHook
	key := runAttemptKey{RunID: runID, Attempt: attempt}
	run, ok := c.attempts[key]
	err := c.attemptErrs[key]
	c.mu.Unlock()
	if hook != nil {
		if hookedRun, hookedErr, handled := hook(ctx, runID, attempt); handled {
			return hookedRun, hookedErr
		}
	}
	if err != nil {
		return github.WorkflowRun{}, err
	}
	if ok {
		return run, nil
	}
	return c.checkLifecycleFakeGitHub.WorkflowRunAttempt(ctx, runID, attempt)
}

func (c *runFollowupClient) WorkflowRuns(ctx context.Context, sha string, filter github.RunFilter) ([]github.WorkflowRun, error) {
	c.mu.Lock()
	c.workflowRunCalls = append(c.workflowRunCalls, runWorkflowRunsCall{SHA: sha, Filter: filter})
	hook := c.workflowRunHook
	c.mu.Unlock()
	if hook != nil {
		if runs, err, handled := hook(ctx, sha, filter); handled {
			return runs, err
		}
	}
	return c.checkLifecycleFakeGitHub.WorkflowRuns(ctx, sha, filter)
}

func (c *runFollowupClient) RunJobs(ctx context.Context, runID int64) ([]github.Job, error) {
	c.mu.Lock()
	c.runJobsCalled = append(c.runJobsCalled, runID)
	hook := c.runJobsHook
	c.mu.Unlock()
	if hook != nil {
		if jobs, err, handled := hook(ctx, runID); handled {
			return jobs, err
		}
	}
	return c.checkLifecycleFakeGitHub.RunJobs(ctx, runID)
}

func (c *runFollowupClient) CheckRuns(ctx context.Context, sha string, filter github.CheckFilter) ([]github.CheckRun, error) {
	c.mu.Lock()
	c.checkRunCalls = append(c.checkRunCalls, runCheckRunsCall{SHA: sha, Filter: filter})
	hook := c.checkRunHook
	c.mu.Unlock()
	if hook != nil {
		if runs, err, handled := hook(ctx, sha, filter); handled {
			return runs, err
		}
	}
	return c.checkLifecycleFakeGitHub.CheckRuns(ctx, sha, filter)
}

type runFollowupEnv struct {
	*checkLifecycleEnv
	client *runFollowupClient
	logs   *lockedBuffer
}

func newRunFollowupEnv(t *testing.T, configure func(*Config, *runFollowupClient)) *runFollowupEnv {
	t.Helper()
	var client *runFollowupClient
	env := newCheckLifecycleEnv(t, func(cfg *Config, gh *checkLifecycleFakeGitHub) {
		client = newRunFollowupClient(gh)
		if configure != nil {
			configure(cfg, client)
		}
	})
	env.svc.githubClient = client
	logs := &lockedBuffer{}
	logger := slog.New(slog.NewTextHandler(logs, nil))
	env.svc.logger = logger
	env.svc.extensions[3].(*runFollower).logger = logger
	hook := &postCommitHooks{arb: env.arb, act: env.act}
	env.svc.voidSegmentHook = hook
	env.svc.pendingActionHook = hook
	return &runFollowupEnv{checkLifecycleEnv: env, client: client, logs: logs}
}

func (e *runFollowupEnv) follower() *runFollower {
	e.t.Helper()
	f, ok := e.svc.extensions[3].(*runFollower)
	if !ok {
		e.t.Fatalf("extensions[3] = %T, want *runFollower", e.svc.extensions[3])
	}
	return f
}

var followupRunIDSeq atomic.Int64

func (e *runFollowupEnv) seedRun(segmentID int64, row runRow) runRow {
	e.t.Helper()
	row.SegmentID = segmentID
	if row.GitHubRunID == 0 {
		row.GitHubRunID = 7500 + followupRunIDSeq.Add(1)
	}
	if row.RunAttempt == 0 {
		row.RunAttempt = 1
	}
	if row.URL == "" {
		row.URL = fmt.Sprintf("https://example.test/runs/%d/%d", row.GitHubRunID, row.RunAttempt)
	}
	if err := e.st.insertRun(e.db, &row); err != nil {
		e.t.Fatalf("inserting run %d attempt %d: %v", row.GitHubRunID, row.RunAttempt, err)
	}
	return row
}

func (e *runFollowupEnv) loadRun(id int64) runRow {
	e.t.Helper()
	var row runRow
	if err := e.db.Table("runs").Where("id = ?", id).Take(&row).Error; err != nil {
		e.t.Fatalf("loading run row %d: %v", id, err)
	}
	return canonicalRun(row)
}

func (e *runFollowupEnv) allCheckRuns() []checkRunRow {
	e.t.Helper()
	var rows []checkRunRow
	if err := e.db.Table("check_runs").Order("id ASC").Find(&rows).Error; err != nil {
		e.t.Fatalf("reading check_runs: %v", err)
	}
	for i := range rows {
		rows[i] = canonicalCheckRun(rows[i])
	}
	return rows
}

func (e *runFollowupEnv) runFinishedEvents(target string) []Event {
	e.t.Helper()
	events, err := e.st.eventsAfter(e.db, e.repo, target, 0, 0, 0)
	if err != nil {
		e.t.Fatalf("reading events: %v", err)
	}
	out := make([]Event, 0)
	for _, event := range events {
		if event.Type == "run_finished" {
			out = append(out, event)
		}
	}
	return out
}

func (e *runFollowupEnv) reportFor(target string) ReportResponse {
	e.t.Helper()
	response, err := e.svc.Report(context.Background(), ReportRequest{
		Target: target,
		Since:  supportTestTime.Add(-time.Hour).Format(time.RFC3339),
	})
	if err != nil {
		e.t.Fatalf("Report(%s): %v", target, err)
	}
	return response
}

func followupAttemptRun(runID int64, attempt int, status, conclusion string, started, updated time.Time, url string) github.WorkflowRun {
	if url == "" {
		url = fmt.Sprintf("https://example.test/runs/%d/%d", runID, attempt)
	}
	return github.WorkflowRun{
		ID:         runID,
		Name:       "ci",
		Event:      "pull_request",
		Status:     status,
		Conclusion: conclusion,
		RunAttempt: attempt,
		StartedAt:  started,
		UpdatedAt:  updated,
		URL:        url,
	}
}

func followupLogCount(logs *lockedBuffer, level, contains string) int {
	count := 0
	for _, line := range lockedBufferLines(logs) {
		if strings.Contains(line, "level="+level) && strings.Contains(line, contains) {
			count++
		}
	}
	return count
}

func waitForSignal(t *testing.T, ch <-chan struct{}, what string) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(2 * time.Second):
		t.Fatalf("timed out waiting for %s", what)
	}
}

// TestRunFollowupIntervalAndAnchor checks the tracking interval clamps to the poll interval and ten minutes, and an empty run start falls back to segment acceptance time.
func TestRunFollowupIntervalAndAnchor(t *testing.T) {
	const poll = 20 * time.Second
	cases := []struct {
		name    string
		elapsed time.Duration
		poll    time.Duration
		want    time.Duration
	}{
		{name: "minimum poll interval", elapsed: time.Minute, poll: poll, want: poll},
		{name: "ten percent of elapsed", elapsed: 500 * time.Second, poll: poll, want: 50 * time.Second},
		{name: "maximum ten minutes", elapsed: 2 * time.Hour, poll: poll, want: runFollowupMaxInterval},
		{name: "poll interval above maximum", elapsed: time.Hour, poll: 15 * time.Minute, want: 15 * time.Minute},
	}
	base := time.Date(2026, 12, 14, 9, 0, 0, 0, time.UTC)
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := followupInterval(base, base.Add(tc.elapsed), tc.poll); got != tc.want {
				t.Fatalf("followupInterval(%v, %v) = %v, want %v", tc.elapsed, tc.poll, got, tc.want)
			}
		})
	}
	anchor := base.Add(3 * time.Minute)
	if got := followupAnchor(runFollowupCandidate{AcceptedAt: anchor}); !got.Equal(anchor) {
		t.Fatalf("anchor without start = %v, want %v", got, anchor)
	}
	started := base.Add(time.Minute)
	if got := followupAnchor(runFollowupCandidate{Started: &started, AcceptedAt: anchor}); !got.Equal(started) {
		t.Fatalf("anchor with start = %v, want %v", got, started)
	}
}

// TestRunFollowupRecordsRunsEndingAfterSegmentDecision checks finished attempts are backfilled with stored failure details, cancelled runs are excluded from reports, and retry attempts are read individually.
func TestRunFollowupRecordsRunsEndingAfterSegmentDecision(t *testing.T) {
	t.Run("failed segment run finishes failure", func(t *testing.T) {
		env := newRunFollowupEnv(t, nil)
		env.seedTarget(nil)
		seg := env.seedSegment("train/main/after-decision-failed", "head-failed", "segment", "failed", nil, func(row *segmentRow) {
			row.AcceptedAt = supportTestTime.Add(-20 * time.Minute)
			row.Ended = supportTimePtr(supportTestTime.Add(-10 * time.Minute))
		})
		run := env.seedRun(seg.ID, runRow{
			GitHubRunID: 7001,
			Started:     supportTimePtr(supportTestTime.Add(-15 * time.Minute)),
			FailedJobs:  `["unit"]`,
			FailedTests: `["TestA"]`,
		})
		attempt := followupAttemptRun(7001, 1, "completed", "failure", supportTestTime.Add(-15*time.Minute), supportTestTime.Add(-5*time.Minute), run.URL)
		env.client.setAttempt(7001, 1, attempt)
		if err := env.follower().runRound(context.Background()); err != nil {
			t.Fatalf("runRound() error = %v, want nil", err)
		}
		got := env.loadRun(run.ID)
		if got.Ended == nil || !got.Ended.Equal(supportTestTime.Add(-5*time.Minute)) {
			t.Fatalf("run ended = %v, want %v", got.Ended, supportTestTime.Add(-5*time.Minute))
		}
		if got.Verdict != "failed" || got.Conclusion != "failure" {
			t.Fatalf("run verdict/conclusion = %q/%q, want failed/failure", got.Verdict, got.Conclusion)
		}
		if got.FailedJobs != `["unit"]` || got.FailedTests != `["TestA"]` {
			t.Fatalf("stored failures = %q/%q, want unchanged", got.FailedJobs, got.FailedTests)
		}
		if env.client.runJobsCallCount() != 0 {
			t.Fatalf("RunJobs calls = %d, want 0", env.client.runJobsCallCount())
		}
		calls := env.client.attemptCallsSnapshot()
		if len(calls) != 1 || calls[0] != (runReference{RunID: 7001, Attempt: 1}) {
			t.Fatalf("attempt calls = %+v, want one 7001 attempt 1", calls)
		}
		events := env.runFinishedEvents("main")
		if len(events) != 1 {
			t.Fatalf("run_finished events = %d, want 1", len(events))
		}
		event := events[0]
		if event.RunID != 7001 || event.Verdict != "failed" || event.Conclusion != "failure" {
			t.Fatalf("run_finished = %+v, want run 7001 failed failure", event)
		}
		if !event.EndedAt.Equal(supportTestTime.Add(-5 * time.Minute)) {
			t.Fatalf("run_finished ended_at = %v, want %v", event.EndedAt, supportTestTime.Add(-5*time.Minute))
		}
		if len(event.FailedJobs) != 1 || event.FailedJobs[0] != "unit" || len(event.FailedTests) != 1 || event.FailedTests[0] != "TestA" {
			t.Fatalf("run_finished failure lists = %v/%v, want unit/TestA", event.FailedJobs, event.FailedTests)
		}
		report := env.reportFor("main")
		if report.Checks.Runs != 1 || report.Checks.Failed != 1 {
			t.Fatalf("report checks = %+v, want 1 run and 1 failed", report.Checks)
		}
	})

	t.Run("voided cancelled run is excluded from report", func(t *testing.T) {
		env := newRunFollowupEnv(t, nil)
		env.seedTarget(nil)
		seg := env.seedSegment("train/main/after-decision-cancelled", "head-cancelled", "segment", "voided", nil, func(row *segmentRow) {
			row.AcceptedAt = supportTestTime.Add(-10 * time.Minute)
			row.Ended = supportTimePtr(supportTestTime.Add(-8 * time.Minute))
		})
		run := env.seedRun(seg.ID, runRow{
			GitHubRunID: 7002,
			Started:     supportTimePtr(supportTestTime.Add(-12 * time.Minute)),
		})
		if _, err := env.st.insertAction(env.db, actionRow{
			Repo:    env.repo,
			Target:  "main",
			Kind:    actionKindCancelRun,
			Intent:  fmt.Sprintf(`{"run_id":%d,"segment_id":%d}`, 7002, seg.ID),
			Status:  "done",
			Created: supportTestTime.Add(-8 * time.Minute),
		}); err != nil {
			t.Fatalf("inserting cancel_run action: %v", err)
		}
		env.client.setAttempt(7002, 1, followupAttemptRun(7002, 1, "completed", "cancelled", supportTestTime.Add(-12*time.Minute), supportTestTime.Add(-7*time.Minute), run.URL))
		if err := env.follower().runRound(context.Background()); err != nil {
			t.Fatalf("runRound() error = %v", err)
		}
		got := env.loadRun(run.ID)
		if got.Ended == nil || !got.Ended.Equal(supportTestTime.Add(-7*time.Minute)) || got.Conclusion != "cancelled" || got.Verdict != "failed" {
			t.Fatalf("cancelled run = ended %v verdict %q conclusion %q", got.Ended, got.Verdict, got.Conclusion)
		}
		events := env.runFinishedEvents("main")
		if len(events) != 1 || events[0].Conclusion != "cancelled" {
			t.Fatalf("run_finished events = %+v, want one cancelled", events)
		}
		report := env.reportFor("main")
		if report.Checks.Runs != 0 || report.Checks.Failed != 0 {
			t.Fatalf("report checks = %+v, want zero", report.Checks)
		}
	})

	t.Run("retry attempt uses its own end time", func(t *testing.T) {
		env := newRunFollowupEnv(t, nil)
		env.seedTarget(nil)
		seg := env.seedSegment("train/main/after-decision-attempt", "head-attempt", "segment", "failed", nil, func(row *segmentRow) {
			row.AcceptedAt = supportTestTime.Add(-20 * time.Minute)
			row.Ended = supportTimePtr(supportTestTime.Add(-time.Minute))
		})
		attempt1 := env.seedRun(seg.ID, runRow{
			GitHubRunID: 7100,
			RunAttempt:  1,
			Started:     supportTimePtr(supportTestTime.Add(-15 * time.Minute)),
		})
		attempt2End := supportTestTime.Add(-2 * time.Minute)
		attempt2 := env.seedRun(seg.ID, runRow{
			GitHubRunID: 7100,
			RunAttempt:  2,
			Started:     supportTimePtr(supportTestTime.Add(-10 * time.Minute)),
			Ended:       &attempt2End,
			Verdict:     "passed",
			Conclusion:  "success",
		})
		env.client.setAttempt(7100, 1, followupAttemptRun(7100, 1, "completed", "failure", supportTestTime.Add(-15*time.Minute), supportTestTime.Add(-4*time.Minute), attempt1.URL))
		if err := env.follower().runRound(context.Background()); err != nil {
			t.Fatalf("runRound() error = %v", err)
		}
		got1 := env.loadRun(attempt1.ID)
		if got1.Ended == nil || !got1.Ended.Equal(supportTestTime.Add(-4*time.Minute)) || got1.Verdict != "failed" || got1.Conclusion != "failure" {
			t.Fatalf("attempt 1 = ended %v verdict %q conclusion %q, want its own failure end", got1.Ended, got1.Verdict, got1.Conclusion)
		}
		got2 := env.loadRun(attempt2.ID)
		if got2.Ended == nil || !got2.Ended.Equal(attempt2End) || got2.Verdict != "passed" || got2.Conclusion != "success" {
			t.Fatalf("attempt 2 changed to ended %v verdict %q conclusion %q", got2.Ended, got2.Verdict, got2.Conclusion)
		}
		calls := env.client.attemptCallsSnapshot()
		if len(calls) != 1 || calls[0] != (runReference{RunID: 7100, Attempt: 1}) {
			t.Fatalf("attempt calls = %+v, want only attempt 1", calls)
		}
		events := env.runFinishedEvents("main")
		if len(events) != 1 || events[0].RunID != 7100 || !events[0].EndedAt.Equal(supportTestTime.Add(-4*time.Minute)) {
			t.Fatalf("run_finished events = %+v, want one attempt 1 end", events)
		}
	})

	t.Run("attempt two run without end is backfilled by its own attempt", func(t *testing.T) {
		env := newRunFollowupEnv(t, nil)
		env.seedTarget(nil)
		seg := env.seedSegment("train/main/after-decision-attempt-two", "head-attempt-two", "segment", "failed", nil, func(row *segmentRow) {
			row.AcceptedAt = supportTestTime.Add(-20 * time.Minute)
			row.Ended = supportTimePtr(supportTestTime.Add(-10 * time.Minute))
		})
		started := supportTestTime.Add(-12 * time.Minute)
		run := env.seedRun(seg.ID, runRow{
			GitHubRunID: 7260,
			RunAttempt:  2,
			Started:     supportTimePtr(started),
			FailedJobs:  `["unit"]`,
			FailedTests: `["TestAttemptTwo"]`,
		})
		env.client.setAttempt(7260, 1, followupAttemptRun(7260, 1, "completed", "failure", started, supportTestTime.Add(-8*time.Minute), ""))
		ended := supportTestTime.Add(-3 * time.Minute)
		env.client.setAttempt(7260, 2, followupAttemptRun(7260, 2, "completed", "success", started, ended, run.URL))
		if err := env.follower().runRound(context.Background()); err != nil {
			t.Fatalf("runRound() error = %v", err)
		}
		calls := env.client.attemptCallsSnapshot()
		if len(calls) != 1 || calls[0] != (runReference{RunID: 7260, Attempt: 2}) {
			t.Fatalf("attempt calls = %+v, want only attempt 2", calls)
		}
		got := env.loadRun(run.ID)
		if got.Ended == nil || !got.Ended.Equal(ended) || got.Verdict != "passed" || got.Conclusion != "success" {
			t.Fatalf("attempt 2 row = ended %v verdict %q conclusion %q, want %v passed success", got.Ended, got.Verdict, got.Conclusion, ended)
		}
		events := env.runFinishedEvents("main")
		if len(events) != 1 || events[0].RunID != 7260 || events[0].Verdict != "passed" || !events[0].EndedAt.Equal(ended) {
			t.Fatalf("run_finished events = %+v, want one passed end for attempt 2", events)
		}
	})

	t.Run("older attempt tracked while segment checking", func(t *testing.T) {
		env := newRunFollowupEnv(t, nil)
		env.seedTarget(nil)
		seg := env.seedSegment("train/main/checking-old-attempt", "head-old-attempt", "segment", "checking", nil, nil)
		attempt1 := env.seedRun(seg.ID, runRow{
			GitHubRunID: 7200,
			RunAttempt:  1,
			Started:     supportTimePtr(supportTestTime.Add(-15 * time.Minute)),
		})
		attempt2 := env.seedRun(seg.ID, runRow{
			GitHubRunID: 7200,
			RunAttempt:  2,
			Started:     supportTimePtr(supportTestTime.Add(-5 * time.Minute)),
		})
		env.client.setAttempt(7200, 1, followupAttemptRun(7200, 1, "completed", "failure", supportTestTime.Add(-15*time.Minute), supportTestTime.Add(-4*time.Minute), attempt1.URL))
		if err := env.follower().runRound(context.Background()); err != nil {
			t.Fatalf("runRound() error = %v", err)
		}
		got1 := env.loadRun(attempt1.ID)
		if got1.Ended == nil || !got1.Ended.Equal(supportTestTime.Add(-4*time.Minute)) || got1.Conclusion != "failure" {
			t.Fatalf("attempt 1 = %+v, want ended failure", got1)
		}
		got2 := env.loadRun(attempt2.ID)
		if got2.Ended != nil {
			t.Fatalf("attempt 2 ended = %v, want nil", got2.Ended)
		}
		calls := env.client.attemptCallsSnapshot()
		if len(calls) != 1 || calls[0] != (runReference{RunID: 7200, Attempt: 1}) {
			t.Fatalf("attempt calls = %+v, want only attempt 1", calls)
		}
	})
}

// TestRunFollowupFinishesCheckRunsAfterDecision checks a check run left in progress when its segment is voided is completed from GitHub when the run follow-up records the run end.
func TestRunFollowupFinishesCheckRunsAfterDecision(t *testing.T) {
	env := newRunFollowupEnv(t, nil)
	env.seedTarget(nil)
	pr := 121
	seg := env.seedSegment("train/main/finish-checks", "head-finish-checks", "segment", "checking", &pr, func(row *segmentRow) {
		row.AcceptedAt = supportTestTime.Add(-10 * time.Minute)
	})
	env.requireChecks(github.RequiredCheck{Context: "unit", AppID: 1})
	started := supportTestTime.Add(-5 * time.Minute)
	env.gh.setCheckRuns(seg.Head, github.CheckRun{
		ID: 6111, Name: "unit", AppID: 1, Status: "in_progress",
		CheckSuiteID: 8201, HeadSHA: seg.Head, StartedAt: started,
	})
	workflowRun := github.WorkflowRun{
		ID: 7003, Name: "ci", Event: "pull_request", Status: "in_progress", HeadSHA: seg.Head,
		CheckSuiteID: 8201, RunAttempt: 1, StartedAt: started, UpdatedAt: started,
		URL: "https://example.test/runs/7003", PullRequests: []int{pr},
	}
	env.gh.setWorkflowRuns(workflowRun)
	env.gh.setJobs(workflowRun.ID, github.Job{ID: 101, RunID: workflowRun.ID, Name: "unit", Status: "in_progress"})
	if err := env.pollChecks(); err != nil {
		t.Fatalf("pollChecks() error = %v", err)
	}
	runs := env.allRuns()
	if len(runs) != 1 {
		t.Fatalf("runs after poll = %+v, want one", runs)
	}
	run := runs[0]
	before, err := env.st.checkRunsForRun(env.db, run.ID)
	if err != nil || len(before) != 1 || before[0].Completed != nil || before[0].State != "in_progress" {
		t.Fatalf("check_runs before decision = %+v err=%v, want one in_progress row", before, err)
	}
	if _, err := env.svc.Cancel(context.Background(), CancelRequest{ID: seg.ID, Reason: "void while check in progress", RequestedBy: "tester"}); err != nil {
		t.Fatalf("Cancel() error = %v", err)
	}
	if got := env.segment(seg.ID); got.State != "voided" || got.Ended == nil {
		t.Fatalf("segment after cancel = %+v, want voided", got)
	}
	callsBefore := len(env.client.checkRunsCallsSnapshot())
	githubStarted := supportTestTime.Add(-3 * time.Minute)
	completedAt := supportTestTime.Add(-time.Minute)
	env.gh.setCheckRuns(seg.Head, github.CheckRun{
		ID: 6111, Name: "unit-renamed", AppID: 9, Status: "completed", Conclusion: "failure",
		CheckSuiteID: 8201, HeadSHA: seg.Head, StartedAt: githubStarted, CompletedAt: completedAt,
	})
	attempt := followupAttemptRun(7003, 1, "completed", "failure", started, completedAt, workflowRun.URL)
	attempt.HeadSHA = seg.Head
	env.client.setAttempt(7003, 1, attempt)
	if err := env.follower().runRound(context.Background()); err != nil {
		t.Fatalf("runRound() error = %v", err)
	}
	gotRun := env.loadRun(run.ID)
	if gotRun.Ended == nil || !gotRun.Ended.Equal(completedAt) || gotRun.Verdict != "failed" || gotRun.Conclusion != "failure" {
		t.Fatalf("run = ended %v verdict %q conclusion %q, want %v failed failure", gotRun.Ended, gotRun.Verdict, gotRun.Conclusion, completedAt)
	}
	checks, err := env.st.checkRunsForRun(env.db, run.ID)
	if err != nil || len(checks) != 1 {
		t.Fatalf("check_runs after follow-up = %+v err=%v, want one row", checks, err)
	}
	check := checks[0]
	if check.Completed == nil || !check.Completed.Equal(completedAt) {
		t.Fatalf("check run completed = %v, want %v; row=%+v", check.Completed, completedAt, check)
	}
	if check.State != "completed" || check.Conclusion != "failure" {
		t.Fatalf("check run state/conclusion = %q/%q, want completed/failure", check.State, check.Conclusion)
	}
	if check.Started == nil || !check.Started.Equal(githubStarted) {
		t.Fatalf("check run started = %v, want GitHub started_at %v", check.Started, githubStarted)
	}
	if check.Name != "unit" || check.AppID != 1 || check.RunID == nil || *check.RunID != run.ID || check.SegmentID != seg.ID {
		t.Fatalf("check run identity = name %q app %d run_id %v segment_id %d, want unit 1 %d %d", check.Name, check.AppID, check.RunID, check.SegmentID, run.ID, seg.ID)
	}
	report := env.reportFor("main")
	if len(report.Performance.Jobs) != 1 {
		t.Fatalf("report performance jobs = %+v, want one unit job", report.Performance.Jobs)
	}
	job := report.Performance.Jobs[0]
	if job.Name != "unit" || job.Runs != 1 || job.Failed != 1 {
		t.Fatalf("report job = %+v, want unit runs=1 failed=1", job)
	}
	calls := env.client.checkRunsCallsSnapshot()
	if len(calls) != callsBefore+1 {
		t.Fatalf("CheckRuns calls = %+v, want one more than %d", calls, callsBefore)
	}
	followupCall := calls[len(calls)-1]
	if followupCall.SHA != seg.Head || len(followupCall.Filter.Checks) != 0 {
		t.Fatalf("follow-up CheckRuns call = %+v, want unfiltered call for %s", followupCall, seg.Head)
	}
}

// TestRunFollowupSkipsCheckRunsReadWhenAllCompleted checks a run whose check-run rows are all completed backfills its end without reading GitHub check-runs.
func TestRunFollowupSkipsCheckRunsReadWhenAllCompleted(t *testing.T) {
	env := newRunFollowupEnv(t, nil)
	env.seedTarget(nil)
	seg := env.seedSegment("train/main/all-checks-complete", "head-all-checks-complete", "segment", "voided", nil, func(row *segmentRow) {
		row.AcceptedAt = supportTestTime.Add(-10 * time.Minute)
		row.Ended = supportTimePtr(supportTestTime.Add(-5 * time.Minute))
	})
	run := env.seedRun(seg.ID, runRow{
		GitHubRunID: 7011,
		Started:     supportTimePtr(supportTestTime.Add(-8 * time.Minute)),
	})
	started := supportTestTime.Add(-7 * time.Minute)
	completed := supportTestTime.Add(-2 * time.Minute)
	if err := env.st.insertCheckRun(env.db, &checkRunRow{
		RunID: &run.ID, SegmentID: seg.ID, CheckRunID: 6120, Name: "unit", AppID: 1,
		State: "completed", Conclusion: "success", Started: &started, Completed: &completed,
	}); err != nil {
		t.Fatalf("inserting completed check run: %v", err)
	}
	attempt := followupAttemptRun(7011, 1, "completed", "failure", supportTestTime.Add(-8*time.Minute), supportTestTime.Add(-time.Minute), run.URL)
	attempt.HeadSHA = seg.Head
	env.client.setAttempt(7011, 1, attempt)
	if err := env.follower().runRound(context.Background()); err != nil {
		t.Fatalf("runRound() error = %v", err)
	}
	if calls := env.client.checkRunsCallsSnapshot(); len(calls) != 0 {
		t.Fatalf("CheckRuns calls = %+v, want none when all check-run rows are completed", calls)
	}
	got := env.loadRun(run.ID)
	if got.Ended == nil || !got.Ended.Equal(supportTestTime.Add(-time.Minute)) || got.Verdict != "failed" || got.Conclusion != "failure" {
		t.Fatalf("run = ended %v verdict %q conclusion %q, want backfilled failure end", got.Ended, got.Verdict, got.Conclusion)
	}
	checks, err := env.st.checkRunsForRun(env.db, run.ID)
	if err != nil || len(checks) != 1 {
		t.Fatalf("check_runs = %+v err=%v, want one completed row", checks, err)
	}
	if checks[0].Conclusion != "success" || checks[0].Completed == nil || !checks[0].Completed.Equal(completed) {
		t.Fatalf("check run changed = %+v, want completed success at %v", checks[0], completed)
	}
}

// TestRunFollowupSkipsCheckRunsReadWithoutCheckRows checks a run with no stored check-run rows backfills its end without reading GitHub check-runs.
func TestRunFollowupSkipsCheckRunsReadWithoutCheckRows(t *testing.T) {
	env := newRunFollowupEnv(t, nil)
	env.seedTarget(nil)
	seg := env.seedSegment("train/main/no-check-rows", "head-no-check-rows", "segment", "voided", nil, func(row *segmentRow) {
		row.AcceptedAt = supportTestTime.Add(-10 * time.Minute)
		row.Ended = supportTimePtr(supportTestTime.Add(-5 * time.Minute))
	})
	run := env.seedRun(seg.ID, runRow{
		GitHubRunID: 7016,
		Started:     supportTimePtr(supportTestTime.Add(-8 * time.Minute)),
	})
	attempt := followupAttemptRun(7016, 1, "completed", "failure", supportTestTime.Add(-8*time.Minute), supportTestTime.Add(-time.Minute), run.URL)
	attempt.HeadSHA = seg.Head
	env.client.setAttempt(7016, 1, attempt)
	if err := env.follower().runRound(context.Background()); err != nil {
		t.Fatalf("runRound() error = %v", err)
	}
	if calls := env.client.checkRunsCallsSnapshot(); len(calls) != 0 {
		t.Fatalf("CheckRuns calls = %+v, want none without check-run rows", calls)
	}
	got := env.loadRun(run.ID)
	if got.Ended == nil || !got.Ended.Equal(supportTestTime.Add(-time.Minute)) || got.Verdict != "failed" || got.Conclusion != "failure" {
		t.Fatalf("run = ended %v verdict %q conclusion %q, want backfilled failure end", got.Ended, got.Verdict, got.Conclusion)
	}
	if rows := env.allCheckRuns(); len(rows) != 0 {
		t.Fatalf("check_runs = %+v, want none", rows)
	}
}

// TestRunFollowupCheckRunsReadErrorRetriesNextRound checks a CheckRuns read failure skips the run end and retries on the next round.
func TestRunFollowupCheckRunsReadErrorRetriesNextRound(t *testing.T) {
	env := newRunFollowupEnv(t, nil)
	env.seedTarget(nil)
	seg := env.seedSegment("train/main/check-runs-error", "head-check-runs-error", "segment", "voided", nil, func(row *segmentRow) {
		row.AcceptedAt = supportTestTime.Add(-10 * time.Minute)
		row.Ended = supportTimePtr(supportTestTime.Add(-5 * time.Minute))
	})
	run := env.seedRun(seg.ID, runRow{
		GitHubRunID: 7021,
		Started:     supportTimePtr(supportTestTime.Add(-8 * time.Minute)),
	})
	started := supportTestTime.Add(-7 * time.Minute)
	if err := env.st.insertCheckRun(env.db, &checkRunRow{
		RunID: &run.ID, SegmentID: seg.ID, CheckRunID: 6130, Name: "unit", AppID: 1,
		State: "in_progress", Started: &started,
	}); err != nil {
		t.Fatalf("inserting in-progress check run: %v", err)
	}
	attempt := followupAttemptRun(7021, 1, "completed", "failure", supportTestTime.Add(-8*time.Minute), supportTestTime.Add(-time.Minute), run.URL)
	attempt.HeadSHA = seg.Head
	env.client.setAttempt(7021, 1, attempt)
	completedAt := supportTestTime.Add(-2 * time.Minute)
	var calls atomic.Int32
	env.client.setCheckRunsHook(func(ctx context.Context, sha string, filter github.CheckFilter) ([]github.CheckRun, error, bool) {
		if calls.Add(1) == 1 {
			return nil, &github.Error{Kind: github.GitHub, Status: 500, Message: "boom"}, true
		}
		return []github.CheckRun{{
			ID: 6130, Name: "unit", AppID: 1, Status: "completed", Conclusion: "failure",
			CheckSuiteID: 8401, HeadSHA: sha, StartedAt: started, CompletedAt: completedAt,
		}}, nil, true
	})
	err := env.follower().runRound(context.Background())
	if err == nil {
		t.Fatal("first runRound() error = nil, want CheckRuns error")
	}
	if got := env.loadRun(run.ID); got.Ended != nil {
		t.Fatalf("run ended after read error = %v, want nil", got.Ended)
	}
	if events := env.runFinishedEvents("main"); len(events) != 0 {
		t.Fatalf("run_finished events after read error = %+v, want none", events)
	}
	checks, err := env.st.checkRunsForRun(env.db, run.ID)
	if err != nil || len(checks) != 1 || checks[0].Completed != nil || checks[0].State != "in_progress" {
		t.Fatalf("check_runs after read error = %+v err=%v, want unchanged in_progress row", checks, err)
	}
	if warnings := followupLogCount(env.logs, "WARN", "train run follow-up failed"); warnings != 1 {
		t.Fatalf("read failure WARN count = %d, want 1; logs:\n%s", warnings, env.logs.String())
	}
	callsAfterFirst := env.client.checkRunsCallsSnapshot()
	if len(callsAfterFirst) != 1 || callsAfterFirst[0].SHA != seg.Head || len(callsAfterFirst[0].Filter.Checks) != 0 {
		t.Fatalf("CheckRuns calls after first round = %+v, want one unfiltered call for %s", callsAfterFirst, seg.Head)
	}
	item := env.follower().items[runFollowupKey{kind: followupKindRun, runID: 7021, attempt: 1}]
	if item == nil || !item.due.After(env.clk.Now()) {
		t.Fatalf("item due = %v, want rescheduled after %v", item, env.clk.Now())
	}
	env.clk.Advance(2 * time.Minute)
	if err := env.follower().runRound(context.Background()); err != nil {
		t.Fatalf("second runRound() error = %v", err)
	}
	got := env.loadRun(run.ID)
	if got.Ended == nil || !got.Ended.Equal(supportTestTime.Add(-time.Minute)) || got.Verdict != "failed" || got.Conclusion != "failure" {
		t.Fatalf("run after retry = ended %v verdict %q conclusion %q, want backfilled failure end", got.Ended, got.Verdict, got.Conclusion)
	}
	checks, err = env.st.checkRunsForRun(env.db, run.ID)
	if err != nil || len(checks) != 1 {
		t.Fatalf("check_runs after retry = %+v err=%v, want one row", checks, err)
	}
	if checks[0].State != "completed" || checks[0].Conclusion != "failure" || checks[0].Completed == nil || !checks[0].Completed.Equal(completedAt) {
		t.Fatalf("check run after retry = %+v, want completed failure at %v", checks[0], completedAt)
	}
	if got := len(env.client.checkRunsCallsSnapshot()); got != 2 {
		t.Fatalf("CheckRuns calls after retry = %d, want 2", got)
	}
	if warnings := followupLogCount(env.logs, "WARN", "train run follow-up failed"); warnings != 1 {
		t.Fatalf("read failure WARN count after retry = %d, want still 1", warnings)
	}
}

// TestRunFollowupKeepsCheckRunsWithoutMatchOrHead checks missing check-run matches and an empty run head leave check-run rows unchanged while recording the run end.
func TestRunFollowupKeepsCheckRunsWithoutMatchOrHead(t *testing.T) {
	t.Run("missing matching check run", func(t *testing.T) {
		env := newRunFollowupEnv(t, nil)
		env.seedTarget(nil)
		seg := env.seedSegment("train/main/no-check-match", "head-no-check-match", "segment", "voided", nil, func(row *segmentRow) {
			row.AcceptedAt = supportTestTime.Add(-10 * time.Minute)
			row.Ended = supportTimePtr(supportTestTime.Add(-5 * time.Minute))
		})
		run := env.seedRun(seg.ID, runRow{
			GitHubRunID: 7031,
			Started:     supportTimePtr(supportTestTime.Add(-8 * time.Minute)),
		})
		started := supportTestTime.Add(-7 * time.Minute)
		if err := env.st.insertCheckRun(env.db, &checkRunRow{
			RunID: &run.ID, SegmentID: seg.ID, CheckRunID: 6140, Name: "unit", AppID: 1,
			State: "in_progress", Started: &started,
		}); err != nil {
			t.Fatalf("inserting in-progress check run: %v", err)
		}
		completedAt := supportTestTime.Add(-2 * time.Minute)
		env.gh.setCheckRuns(seg.Head, github.CheckRun{
			ID: 6149, Name: "other", AppID: 1, Status: "completed", Conclusion: "success",
			CheckSuiteID: 8501, HeadSHA: seg.Head, StartedAt: started, CompletedAt: completedAt,
		})
		attempt := followupAttemptRun(7031, 1, "completed", "failure", supportTestTime.Add(-8*time.Minute), supportTestTime.Add(-time.Minute), run.URL)
		attempt.HeadSHA = seg.Head
		env.client.setAttempt(7031, 1, attempt)
		if err := env.follower().runRound(context.Background()); err != nil {
			t.Fatalf("runRound() error = %v", err)
		}
		got := env.loadRun(run.ID)
		if got.Ended == nil || !got.Ended.Equal(supportTestTime.Add(-time.Minute)) || got.Verdict != "failed" {
			t.Fatalf("run = ended %v verdict %q, want backfilled failed end", got.Ended, got.Verdict)
		}
		if events := env.runFinishedEvents("main"); len(events) != 1 || events[0].RunID != 7031 {
			t.Fatalf("run_finished events = %+v, want one for 7031", events)
		}
		checks, err := env.st.checkRunsForRun(env.db, run.ID)
		if err != nil || len(checks) != 1 {
			t.Fatalf("check_runs = %+v err=%v, want one row", checks, err)
		}
		check := checks[0]
		if check.State != "in_progress" || check.Conclusion != "" || check.Completed != nil {
			t.Fatalf("check run without match changed = %+v, want unchanged in_progress row", check)
		}
		if calls := env.client.checkRunsCallsSnapshot(); len(calls) != 1 || calls[0].SHA != seg.Head {
			t.Fatalf("CheckRuns calls = %+v, want one call for %s", calls, seg.Head)
		}
	})

	t.Run("same name different check_run_id", func(t *testing.T) {
		env := newRunFollowupEnv(t, nil)
		env.seedTarget(nil)
		seg := env.seedSegment("train/main/same-name-different-id", "head-same-name-different-id", "segment", "voided", nil, func(row *segmentRow) {
			row.AcceptedAt = supportTestTime.Add(-10 * time.Minute)
			row.Ended = supportTimePtr(supportTestTime.Add(-5 * time.Minute))
		})
		run := env.seedRun(seg.ID, runRow{
			GitHubRunID: 7033,
			Started:     supportTimePtr(supportTestTime.Add(-8 * time.Minute)),
		})
		started := supportTestTime.Add(-7 * time.Minute)
		if err := env.st.insertCheckRun(env.db, &checkRunRow{
			RunID: &run.ID, SegmentID: seg.ID, CheckRunID: 6142, Name: "unit", AppID: 1,
			State: "in_progress", Started: &started,
		}); err != nil {
			t.Fatalf("inserting in-progress check run: %v", err)
		}
		completedAt := supportTestTime.Add(-2 * time.Minute)
		env.gh.setCheckRuns(seg.Head, github.CheckRun{
			ID: 6149, Name: "unit", AppID: 1, Status: "completed", Conclusion: "failure",
			CheckSuiteID: 8502, HeadSHA: seg.Head, StartedAt: started, CompletedAt: completedAt,
		})
		attempt := followupAttemptRun(7033, 1, "completed", "failure", supportTestTime.Add(-8*time.Minute), supportTestTime.Add(-time.Minute), run.URL)
		attempt.HeadSHA = seg.Head
		env.client.setAttempt(7033, 1, attempt)
		if err := env.follower().runRound(context.Background()); err != nil {
			t.Fatalf("runRound() error = %v", err)
		}
		got := env.loadRun(run.ID)
		if got.Ended == nil || !got.Ended.Equal(supportTestTime.Add(-time.Minute)) || got.Verdict != "failed" {
			t.Fatalf("run = ended %v verdict %q, want backfilled failed end", got.Ended, got.Verdict)
		}
		checks, err := env.st.checkRunsForRun(env.db, run.ID)
		if err != nil || len(checks) != 1 {
			t.Fatalf("check_runs = %+v err=%v, want one row", checks, err)
		}
		if checks[0].CheckRunID != 6142 || checks[0].State != "in_progress" || checks[0].Completed != nil {
			t.Fatalf("check run matched by name = %+v, want unchanged row 6142", checks[0])
		}
		if calls := env.client.checkRunsCallsSnapshot(); len(calls) != 1 || calls[0].SHA != seg.Head {
			t.Fatalf("CheckRuns calls = %+v, want one call for %s", calls, seg.Head)
		}
	})

	t.Run("empty head sha", func(t *testing.T) {
		env := newRunFollowupEnv(t, nil)
		env.seedTarget(nil)
		seg := env.seedSegment("train/main/empty-head", "head-empty", "segment", "voided", nil, func(row *segmentRow) {
			row.AcceptedAt = supportTestTime.Add(-10 * time.Minute)
			row.Ended = supportTimePtr(supportTestTime.Add(-5 * time.Minute))
		})
		run := env.seedRun(seg.ID, runRow{
			GitHubRunID: 7032,
			Started:     supportTimePtr(supportTestTime.Add(-8 * time.Minute)),
		})
		started := supportTestTime.Add(-7 * time.Minute)
		if err := env.st.insertCheckRun(env.db, &checkRunRow{
			RunID: &run.ID, SegmentID: seg.ID, CheckRunID: 6141, Name: "unit", AppID: 1,
			State: "in_progress", Started: &started,
		}); err != nil {
			t.Fatalf("inserting in-progress check run: %v", err)
		}
		env.client.setAttempt(7032, 1, followupAttemptRun(7032, 1, "completed", "failure", supportTestTime.Add(-8*time.Minute), supportTestTime.Add(-time.Minute), run.URL))
		if err := env.follower().runRound(context.Background()); err != nil {
			t.Fatalf("runRound() error = %v", err)
		}
		got := env.loadRun(run.ID)
		if got.Ended == nil || !got.Ended.Equal(supportTestTime.Add(-time.Minute)) || got.Verdict != "failed" {
			t.Fatalf("run = ended %v verdict %q, want backfilled failed end", got.Ended, got.Verdict)
		}
		if events := env.runFinishedEvents("main"); len(events) != 1 || events[0].RunID != 7032 {
			t.Fatalf("run_finished events = %+v, want one for 7032", events)
		}
		checks, err := env.st.checkRunsForRun(env.db, run.ID)
		if err != nil || len(checks) != 1 || checks[0].State != "in_progress" || checks[0].Completed != nil {
			t.Fatalf("check_runs = %+v err=%v, want unchanged in_progress row", checks, err)
		}
		if calls := env.client.checkRunsCallsSnapshot(); len(calls) != 0 {
			t.Fatalf("CheckRuns calls with empty head = %+v, want none", calls)
		}
	})
}

// TestRunFollowupIgnoresExtraCheckRuns checks check-runs returned by GitHub without a stored row are not inserted.
func TestRunFollowupIgnoresExtraCheckRuns(t *testing.T) {
	env := newRunFollowupEnv(t, nil)
	env.seedTarget(nil)
	seg := env.seedSegment("train/main/extra-check-run", "head-extra-check-run", "segment", "voided", nil, func(row *segmentRow) {
		row.AcceptedAt = supportTestTime.Add(-10 * time.Minute)
		row.Ended = supportTimePtr(supportTestTime.Add(-5 * time.Minute))
	})
	run := env.seedRun(seg.ID, runRow{
		GitHubRunID: 7041,
		Started:     supportTimePtr(supportTestTime.Add(-8 * time.Minute)),
	})
	started := supportTestTime.Add(-7 * time.Minute)
	if err := env.st.insertCheckRun(env.db, &checkRunRow{
		RunID: &run.ID, SegmentID: seg.ID, CheckRunID: 6150, Name: "unit", AppID: 1,
		State: "in_progress", Started: &started,
	}); err != nil {
		t.Fatalf("inserting in-progress check run: %v", err)
	}
	completedAt := supportTestTime.Add(-2 * time.Minute)
	env.gh.setCheckRuns(seg.Head,
		github.CheckRun{
			ID: 6150, Name: "unit", AppID: 1, Status: "completed", Conclusion: "failure",
			CheckSuiteID: 8601, HeadSHA: seg.Head, StartedAt: started, CompletedAt: completedAt,
		},
		github.CheckRun{
			ID: 6151, Name: "extra", AppID: 1, Status: "completed", Conclusion: "success",
			CheckSuiteID: 8601, HeadSHA: seg.Head, StartedAt: started, CompletedAt: completedAt,
		},
	)
	attempt := followupAttemptRun(7041, 1, "completed", "failure", supportTestTime.Add(-8*time.Minute), supportTestTime.Add(-time.Minute), run.URL)
	attempt.HeadSHA = seg.Head
	env.client.setAttempt(7041, 1, attempt)
	if err := env.follower().runRound(context.Background()); err != nil {
		t.Fatalf("runRound() error = %v", err)
	}
	checks, err := env.st.checkRunsForRun(env.db, run.ID)
	if err != nil || len(checks) != 1 {
		t.Fatalf("check_runs = %+v err=%v, want only the stored row", checks, err)
	}
	if checks[0].CheckRunID != 6150 || checks[0].State != "completed" || checks[0].Conclusion != "failure" || checks[0].Completed == nil || !checks[0].Completed.Equal(completedAt) {
		t.Fatalf("stored check run = %+v, want completed failure row without extra insert", checks[0])
	}
	if events := env.events(); len(events) != 1 || events[0].Type != "run_finished" {
		t.Fatalf("events = %+v, want only run_finished", checkLifecycleEventTypes(events))
	}
}

// TestRunFollowupPreservesCompletedCheckRuns checks an already completed check-run row is not rewritten while an incomplete row of the same run is updated.
func TestRunFollowupPreservesCompletedCheckRuns(t *testing.T) {
	env := newRunFollowupEnv(t, nil)
	env.seedTarget(nil)
	seg := env.seedSegment("train/main/preserve-completed-check", "head-preserve-completed-check", "segment", "voided", nil, func(row *segmentRow) {
		row.AcceptedAt = supportTestTime.Add(-10 * time.Minute)
		row.Ended = supportTimePtr(supportTestTime.Add(-5 * time.Minute))
	})
	run := env.seedRun(seg.ID, runRow{
		GitHubRunID: 7051,
		Started:     supportTimePtr(supportTestTime.Add(-8 * time.Minute)),
	})
	oldStarted := supportTestTime.Add(-9 * time.Minute)
	oldCompleted := supportTestTime.Add(-6 * time.Minute)
	if err := env.st.insertCheckRun(env.db, &checkRunRow{
		RunID: &run.ID, SegmentID: seg.ID, CheckRunID: 6160, Name: "unit", AppID: 1,
		State: "completed", Conclusion: "success", Started: &oldStarted, Completed: &oldCompleted,
	}); err != nil {
		t.Fatalf("inserting completed check run: %v", err)
	}
	started := supportTestTime.Add(-7 * time.Minute)
	if err := env.st.insertCheckRun(env.db, &checkRunRow{
		RunID: &run.ID, SegmentID: seg.ID, CheckRunID: 6161, Name: "lint", AppID: 1,
		State: "in_progress", Started: &started,
	}); err != nil {
		t.Fatalf("inserting in-progress check run: %v", err)
	}
	completedAt := supportTestTime.Add(-2 * time.Minute)
	env.gh.setCheckRuns(seg.Head,
		github.CheckRun{
			ID: 6160, Name: "renamed", AppID: 9, Status: "completed", Conclusion: "failure",
			CheckSuiteID: 8701, HeadSHA: seg.Head, StartedAt: completedAt, CompletedAt: completedAt,
		},
		github.CheckRun{
			ID: 6161, Name: "lint", AppID: 1, Status: "completed", Conclusion: "success",
			CheckSuiteID: 8701, HeadSHA: seg.Head, StartedAt: started, CompletedAt: completedAt,
		},
	)
	attempt := followupAttemptRun(7051, 1, "completed", "failure", supportTestTime.Add(-8*time.Minute), supportTestTime.Add(-time.Minute), run.URL)
	attempt.HeadSHA = seg.Head
	env.client.setAttempt(7051, 1, attempt)
	if err := env.follower().runRound(context.Background()); err != nil {
		t.Fatalf("runRound() error = %v", err)
	}
	checks, err := env.st.checkRunsForRun(env.db, run.ID)
	if err != nil || len(checks) != 2 {
		t.Fatalf("check_runs = %+v err=%v, want two rows", checks, err)
	}
	var preserved, updated checkRunRow
	for _, check := range checks {
		switch check.CheckRunID {
		case 6160:
			preserved = check
		case 6161:
			updated = check
		}
	}
	if preserved.CheckRunID != 6160 {
		t.Fatalf("completed check run row missing: %+v", checks)
	}
	if preserved.Name != "unit" || preserved.AppID != 1 || preserved.State != "completed" || preserved.Conclusion != "success" ||
		preserved.Started == nil || !preserved.Started.Equal(oldStarted) ||
		preserved.Completed == nil || !preserved.Completed.Equal(oldCompleted) {
		t.Fatalf("completed check run changed = %+v, want original unit success at %v", preserved, oldCompleted)
	}
	if updated.CheckRunID != 6161 || updated.State != "completed" || updated.Conclusion != "success" ||
		updated.Completed == nil || !updated.Completed.Equal(completedAt) {
		t.Fatalf("incomplete check run = %+v, want completed success at %v", updated, completedAt)
	}
}

// TestRunFollowupFinishesAllIncompleteCheckRunsOfRun checks every incomplete check-run row of the run is completed from the matching GitHub check-run.
func TestRunFollowupFinishesAllIncompleteCheckRunsOfRun(t *testing.T) {
	env := newRunFollowupEnv(t, nil)
	env.seedTarget(nil)
	seg := env.seedSegment("train/main/multiple-incomplete", "head-multiple-incomplete", "segment", "voided", nil, func(row *segmentRow) {
		row.AcceptedAt = supportTestTime.Add(-10 * time.Minute)
		row.Ended = supportTimePtr(supportTestTime.Add(-5 * time.Minute))
	})
	run := env.seedRun(seg.ID, runRow{
		GitHubRunID: 7056,
		Started:     supportTimePtr(supportTestTime.Add(-8 * time.Minute)),
	})
	started := supportTestTime.Add(-7 * time.Minute)
	for _, row := range []struct {
		checkRunID int64
		name       string
	}{
		{checkRunID: 6162, name: "unit"},
		{checkRunID: 6163, name: "lint"},
	} {
		if err := env.st.insertCheckRun(env.db, &checkRunRow{
			RunID: &run.ID, SegmentID: seg.ID, CheckRunID: row.checkRunID, Name: row.name, AppID: 1,
			State: "in_progress", Started: &started,
		}); err != nil {
			t.Fatalf("inserting in-progress check run %d: %v", row.checkRunID, err)
		}
	}
	completedAt := supportTestTime.Add(-2 * time.Minute)
	env.gh.setCheckRuns(seg.Head,
		github.CheckRun{
			ID: 6162, Name: "unit-renamed", AppID: 9, Status: "completed", Conclusion: "failure",
			CheckSuiteID: 8702, HeadSHA: seg.Head, StartedAt: started, CompletedAt: completedAt,
		},
		github.CheckRun{
			ID: 6163, Name: "lint-renamed", AppID: 9, Status: "completed", Conclusion: "success",
			CheckSuiteID: 8702, HeadSHA: seg.Head, StartedAt: started, CompletedAt: completedAt,
		},
	)
	attempt := followupAttemptRun(7056, 1, "completed", "failure", supportTestTime.Add(-8*time.Minute), supportTestTime.Add(-time.Minute), run.URL)
	attempt.HeadSHA = seg.Head
	env.client.setAttempt(7056, 1, attempt)
	if err := env.follower().runRound(context.Background()); err != nil {
		t.Fatalf("runRound() error = %v", err)
	}
	checks, err := env.st.checkRunsForRun(env.db, run.ID)
	if err != nil || len(checks) != 2 {
		t.Fatalf("check_runs = %+v err=%v, want two rows", checks, err)
	}
	want := map[int64]struct {
		name       string
		conclusion string
	}{
		6162: {name: "unit", conclusion: "failure"},
		6163: {name: "lint", conclusion: "success"},
	}
	for _, check := range checks {
		expect := want[check.CheckRunID]
		if check.State != "completed" || check.Conclusion != expect.conclusion ||
			check.Completed == nil || !check.Completed.Equal(completedAt) ||
			check.Name != expect.name || check.AppID != 1 {
			t.Fatalf("check run %d = %+v, want %s %s at %v", check.CheckRunID, check, expect.name, expect.conclusion, completedAt)
		}
	}
}

// TestRunFollowupLeavesOtherRunsIncompleteCheckRun checks an incomplete check-run row belonging to another run of the same segment is not updated.
func TestRunFollowupLeavesOtherRunsIncompleteCheckRun(t *testing.T) {
	env := newRunFollowupEnv(t, nil)
	env.seedTarget(nil)
	seg := env.seedSegment("train/main/other-run-check", "head-other-run-check", "segment", "voided", nil, func(row *segmentRow) {
		row.AcceptedAt = supportTestTime.Add(-10 * time.Minute)
		row.Ended = supportTimePtr(supportTestTime.Add(-5 * time.Minute))
	})
	run := env.seedRun(seg.ID, runRow{
		GitHubRunID: 7061,
		Started:     supportTimePtr(supportTestTime.Add(-8 * time.Minute)),
	})
	otherEnd := supportTestTime.Add(-3 * time.Minute)
	other := env.seedRun(seg.ID, runRow{
		GitHubRunID: 7062,
		Started:     supportTimePtr(supportTestTime.Add(-8 * time.Minute)),
		Ended:       &otherEnd,
		Verdict:     "failed",
		Conclusion:  "failure",
	})
	started := supportTestTime.Add(-7 * time.Minute)
	if err := env.st.insertCheckRun(env.db, &checkRunRow{
		RunID: &run.ID, SegmentID: seg.ID, CheckRunID: 6180, Name: "unit", AppID: 1,
		State: "in_progress", Started: &started,
	}); err != nil {
		t.Fatalf("inserting in-progress check run for tracked run: %v", err)
	}
	if err := env.st.insertCheckRun(env.db, &checkRunRow{
		RunID: &other.ID, SegmentID: seg.ID, CheckRunID: 6190, Name: "lint", AppID: 1,
		State: "in_progress", Started: &started,
	}); err != nil {
		t.Fatalf("inserting in-progress check run for other run: %v", err)
	}
	completedAt := supportTestTime.Add(-2 * time.Minute)
	env.gh.setCheckRuns(seg.Head,
		github.CheckRun{
			ID: 6180, Name: "unit", AppID: 1, Status: "completed", Conclusion: "success",
			CheckSuiteID: 8703, HeadSHA: seg.Head, StartedAt: started, CompletedAt: completedAt,
		},
		github.CheckRun{
			ID: 6190, Name: "lint", AppID: 1, Status: "completed", Conclusion: "failure",
			CheckSuiteID: 8703, HeadSHA: seg.Head, StartedAt: started, CompletedAt: completedAt,
		},
	)
	attempt := followupAttemptRun(7061, 1, "completed", "failure", supportTestTime.Add(-8*time.Minute), supportTestTime.Add(-time.Minute), run.URL)
	attempt.HeadSHA = seg.Head
	env.client.setAttempt(7061, 1, attempt)
	if err := env.follower().runRound(context.Background()); err != nil {
		t.Fatalf("runRound() error = %v", err)
	}
	checks, err := env.st.checkRunsForRun(env.db, run.ID)
	if err != nil || len(checks) != 1 || checks[0].State != "completed" || checks[0].Conclusion != "success" ||
		checks[0].Completed == nil || !checks[0].Completed.Equal(completedAt) {
		t.Fatalf("tracked run check_runs = %+v err=%v, want completed success at %v", checks, err, completedAt)
	}
	otherChecks, err := env.st.checkRunsForRun(env.db, other.ID)
	if err != nil || len(otherChecks) != 1 {
		t.Fatalf("other run check_runs = %+v err=%v, want one row", otherChecks, err)
	}
	if otherChecks[0].State != "in_progress" || otherChecks[0].Conclusion != "" || otherChecks[0].Completed != nil {
		t.Fatalf("other run check run changed = %+v, want unchanged in_progress row", otherChecks[0])
	}
	if got := env.loadRun(other.ID); got.Ended == nil || !got.Ended.Equal(otherEnd) {
		t.Fatalf("other run ended = %v, want %v", got.Ended, otherEnd)
	}
}

// TestRunFollowupRetriesUntilMatchedCheckRunCompleted checks an unfinished or timeless matched check-run defers the run end and is retried next round.
func TestRunFollowupRetriesUntilMatchedCheckRunCompleted(t *testing.T) {
	t.Run("in_progress then completed", func(t *testing.T) {
		env := newRunFollowupEnv(t, nil)
		env.seedTarget(nil)
		seg := env.seedSegment("train/main/unfinished-check-retry", "head-unfinished-check-retry", "segment", "voided", nil, func(row *segmentRow) {
			row.AcceptedAt = supportTestTime.Add(-10 * time.Minute)
			row.Ended = supportTimePtr(supportTestTime.Add(-5 * time.Minute))
		})
		run := env.seedRun(seg.ID, runRow{
			GitHubRunID: 7071,
			Started:     supportTimePtr(supportTestTime.Add(-8 * time.Minute)),
		})
		started := supportTestTime.Add(-7 * time.Minute)
		if err := env.st.insertCheckRun(env.db, &checkRunRow{
			RunID: &run.ID, SegmentID: seg.ID, CheckRunID: 6200, Name: "unit", AppID: 1,
			State: "in_progress", Started: &started,
		}); err != nil {
			t.Fatalf("inserting in-progress check run: %v", err)
		}
		completedAt := supportTestTime.Add(-2 * time.Minute)
		env.gh.setCheckRuns(seg.Head, github.CheckRun{
			ID: 6200, Name: "unit", AppID: 1, Status: "in_progress",
			CheckSuiteID: 9001, HeadSHA: seg.Head, StartedAt: started,
		})
		attempt := followupAttemptRun(7071, 1, "completed", "failure", supportTestTime.Add(-8*time.Minute), supportTestTime.Add(-time.Minute), run.URL)
		attempt.HeadSHA = seg.Head
		env.client.setAttempt(7071, 1, attempt)
		if err := env.follower().runRound(context.Background()); err != nil {
			t.Fatalf("first runRound() error = %v, want nil", err)
		}
		if got := env.loadRun(run.ID); got.Ended != nil {
			t.Fatalf("run ended while check run in_progress = %v, want nil", got.Ended)
		}
		if events := env.runFinishedEvents("main"); len(events) != 0 {
			t.Fatalf("run_finished events while check run in_progress = %+v, want none", events)
		}
		checks, err := env.st.checkRunsForRun(env.db, run.ID)
		if err != nil || len(checks) != 1 {
			t.Fatalf("check_runs after first round = %+v err=%v, want one row", checks, err)
		}
		if checks[0].State != "in_progress" || checks[0].Conclusion != "" || checks[0].Completed != nil {
			t.Fatalf("check run after first round = %+v, want unchanged in_progress row", checks[0])
		}
		item := env.follower().items[runFollowupKey{kind: followupKindRun, runID: 7071, attempt: 1}]
		if item == nil || !item.due.After(env.clk.Now()) {
			t.Fatalf("item after first round = %+v, want rescheduled after %v", item, env.clk.Now())
		}
		if got := len(env.client.checkRunsCallsSnapshot()); got != 1 {
			t.Fatalf("CheckRuns calls after first round = %d, want 1", got)
		}
		if warnings := followupLogCount(env.logs, "WARN", "train run follow-up failed"); warnings != 0 {
			t.Fatalf("WARN count after unfinished snapshot = %d, want 0; logs:\n%s", warnings, env.logs.String())
		}
		env.gh.setCheckRuns(seg.Head, github.CheckRun{
			ID: 6200, Name: "unit", AppID: 1, Status: "completed", Conclusion: "failure",
			CheckSuiteID: 9001, HeadSHA: seg.Head, StartedAt: started, CompletedAt: completedAt,
		})
		env.clk.Advance(2 * time.Minute)
		if err := env.follower().runRound(context.Background()); err != nil {
			t.Fatalf("second runRound() error = %v", err)
		}
		got := env.loadRun(run.ID)
		if got.Ended == nil || !got.Ended.Equal(supportTestTime.Add(-time.Minute)) || got.Verdict != "failed" || got.Conclusion != "failure" {
			t.Fatalf("run after retry = ended %v verdict %q conclusion %q, want backfilled failure end", got.Ended, got.Verdict, got.Conclusion)
		}
		checks, err = env.st.checkRunsForRun(env.db, run.ID)
		if err != nil || len(checks) != 1 || checks[0].State != "completed" || checks[0].Conclusion != "failure" ||
			checks[0].Completed == nil || !checks[0].Completed.Equal(completedAt) {
			t.Fatalf("check run after retry = %+v err=%v, want completed failure at %v", checks, err, completedAt)
		}
		if got := len(env.client.checkRunsCallsSnapshot()); got != 2 {
			t.Fatalf("CheckRuns calls after retry = %d, want 2", got)
		}
	})

	t.Run("missing completed_at then completed", func(t *testing.T) {
		env := newRunFollowupEnv(t, nil)
		env.seedTarget(nil)
		seg := env.seedSegment("train/main/timeless-check-retry", "head-timeless-check-retry", "segment", "voided", nil, func(row *segmentRow) {
			row.AcceptedAt = supportTestTime.Add(-10 * time.Minute)
			row.Ended = supportTimePtr(supportTestTime.Add(-5 * time.Minute))
		})
		run := env.seedRun(seg.ID, runRow{
			GitHubRunID: 7072,
			Started:     supportTimePtr(supportTestTime.Add(-8 * time.Minute)),
		})
		started := supportTestTime.Add(-7 * time.Minute)
		if err := env.st.insertCheckRun(env.db, &checkRunRow{
			RunID: &run.ID, SegmentID: seg.ID, CheckRunID: 6210, Name: "unit", AppID: 1,
			State: "in_progress", Started: &started,
		}); err != nil {
			t.Fatalf("inserting in-progress check run: %v", err)
		}
		completedAt := supportTestTime.Add(-2 * time.Minute)
		env.gh.setCheckRuns(seg.Head, github.CheckRun{
			ID: 6210, Name: "unit", AppID: 1, Status: "completed", Conclusion: "failure",
			CheckSuiteID: 9002, HeadSHA: seg.Head, StartedAt: started,
		})
		attempt := followupAttemptRun(7072, 1, "completed", "failure", supportTestTime.Add(-8*time.Minute), supportTestTime.Add(-time.Minute), run.URL)
		attempt.HeadSHA = seg.Head
		env.client.setAttempt(7072, 1, attempt)
		if err := env.follower().runRound(context.Background()); err != nil {
			t.Fatalf("first runRound() error = %v, want nil", err)
		}
		if got := env.loadRun(run.ID); got.Ended != nil {
			t.Fatalf("run ended while check run lacks completed_at = %v, want nil", got.Ended)
		}
		if events := env.runFinishedEvents("main"); len(events) != 0 {
			t.Fatalf("run_finished events while check run lacks completed_at = %+v, want none", events)
		}
		checks, err := env.st.checkRunsForRun(env.db, run.ID)
		if err != nil || len(checks) != 1 {
			t.Fatalf("check_runs after first round = %+v err=%v, want one row", checks, err)
		}
		if checks[0].State != "in_progress" || checks[0].Conclusion != "" || checks[0].Completed != nil {
			t.Fatalf("check run after first round = %+v, want unchanged in_progress row", checks[0])
		}
		item := env.follower().items[runFollowupKey{kind: followupKindRun, runID: 7072, attempt: 1}]
		if item == nil || !item.due.After(env.clk.Now()) {
			t.Fatalf("item after first round = %+v, want rescheduled after %v", item, env.clk.Now())
		}
		if warnings := followupLogCount(env.logs, "WARN", "train run follow-up failed"); warnings != 0 {
			t.Fatalf("WARN count after timeless snapshot = %d, want 0; logs:\n%s", warnings, env.logs.String())
		}
		env.gh.setCheckRuns(seg.Head, github.CheckRun{
			ID: 6210, Name: "unit", AppID: 1, Status: "completed", Conclusion: "failure",
			CheckSuiteID: 9002, HeadSHA: seg.Head, StartedAt: started, CompletedAt: completedAt,
		})
		env.clk.Advance(2 * time.Minute)
		if err := env.follower().runRound(context.Background()); err != nil {
			t.Fatalf("second runRound() error = %v", err)
		}
		got := env.loadRun(run.ID)
		if got.Ended == nil || !got.Ended.Equal(supportTestTime.Add(-time.Minute)) || got.Verdict != "failed" || got.Conclusion != "failure" {
			t.Fatalf("run after retry = ended %v verdict %q conclusion %q, want backfilled failure end", got.Ended, got.Verdict, got.Conclusion)
		}
		checks, err = env.st.checkRunsForRun(env.db, run.ID)
		if err != nil || len(checks) != 1 || checks[0].State != "completed" || checks[0].Conclusion != "failure" ||
			checks[0].Completed == nil || !checks[0].Completed.Equal(completedAt) {
			t.Fatalf("check run after retry = %+v err=%v, want completed failure at %v", checks, err, completedAt)
		}
		if got := len(env.client.checkRunsCallsSnapshot()); got != 2 {
			t.Fatalf("CheckRuns calls after retry = %d, want 2", got)
		}
	})
}

// TestRunFollowupCheckRunsNotFoundRetriesNextRound checks a not-found CheckRuns read is retried as a read failure rather than dropping the run.
func TestRunFollowupCheckRunsNotFoundRetriesNextRound(t *testing.T) {
	env := newRunFollowupEnv(t, nil)
	env.seedTarget(nil)
	seg := env.seedSegment("train/main/check-runs-not-found", "head-check-runs-not-found", "segment", "voided", nil, func(row *segmentRow) {
		row.AcceptedAt = supportTestTime.Add(-10 * time.Minute)
		row.Ended = supportTimePtr(supportTestTime.Add(-5 * time.Minute))
	})
	run := env.seedRun(seg.ID, runRow{
		GitHubRunID: 7081,
		Started:     supportTimePtr(supportTestTime.Add(-8 * time.Minute)),
	})
	started := supportTestTime.Add(-7 * time.Minute)
	if err := env.st.insertCheckRun(env.db, &checkRunRow{
		RunID: &run.ID, SegmentID: seg.ID, CheckRunID: 6220, Name: "unit", AppID: 1,
		State: "in_progress", Started: &started,
	}); err != nil {
		t.Fatalf("inserting in-progress check run: %v", err)
	}
	completedAt := supportTestTime.Add(-2 * time.Minute)
	var calls atomic.Int32
	env.client.setCheckRunsHook(func(ctx context.Context, sha string, filter github.CheckFilter) ([]github.CheckRun, error, bool) {
		if calls.Add(1) == 1 {
			return nil, &github.Error{Kind: github.NotFound, Status: 404, Message: "check runs not found"}, true
		}
		return []github.CheckRun{{
			ID: 6220, Name: "unit", AppID: 1, Status: "completed", Conclusion: "failure",
			CheckSuiteID: 9101, HeadSHA: sha, StartedAt: started, CompletedAt: completedAt,
		}}, nil, true
	})
	attempt := followupAttemptRun(7081, 1, "completed", "failure", supportTestTime.Add(-8*time.Minute), supportTestTime.Add(-time.Minute), run.URL)
	attempt.HeadSHA = seg.Head
	env.client.setAttempt(7081, 1, attempt)
	checks, err := env.st.checkRunsForRun(env.db, run.ID)
	if err != nil || len(checks) != 1 {
		t.Fatalf("seeding check_runs = %+v err=%v, want one row", checks, err)
	}
	err = env.follower().runRound(context.Background())
	if err == nil {
		t.Fatal("first runRound() error = nil, want CheckRuns not-found error")
	}
	if got := env.loadRun(run.ID); got.Ended != nil {
		t.Fatalf("run ended after CheckRuns not-found = %v, want nil", got.Ended)
	}
	checks, err = env.st.checkRunsForRun(env.db, run.ID)
	if err != nil || len(checks) != 1 || checks[0].State != "in_progress" || checks[0].Completed != nil {
		t.Fatalf("check_runs after CheckRuns not-found = %+v err=%v, want unchanged row", checks, err)
	}
	key := runFollowupKey{kind: followupKindRun, runID: 7081, attempt: 1}
	follower := env.follower()
	item := follower.items[key]
	if item == nil || !item.due.After(env.clk.Now()) {
		t.Fatalf("item after CheckRuns not-found = %+v, want rescheduled after %v", item, env.clk.Now())
	}
	if follower.gone[key] {
		t.Fatal("run marked gone after CheckRuns not-found, want retry")
	}
	if warnings := followupLogCount(env.logs, "WARN", "train run follow-up failed"); warnings != 1 {
		t.Fatalf("WARN count after CheckRuns not-found = %d, want 1; logs:\n%s", warnings, env.logs.String())
	}
	if infos := followupLogCount(env.logs, "INFO", "train run follow-up not found"); infos != 0 {
		t.Fatalf("not-found INFO count after CheckRuns not-found = %d, want 0; logs:\n%s", infos, env.logs.String())
	}
	env.clk.Advance(2 * time.Minute)
	if err := follower.runRound(context.Background()); err != nil {
		t.Fatalf("second runRound() error = %v", err)
	}
	got := env.loadRun(run.ID)
	if got.Ended == nil || !got.Ended.Equal(supportTestTime.Add(-time.Minute)) || got.Verdict != "failed" || got.Conclusion != "failure" {
		t.Fatalf("run after retry = ended %v verdict %q conclusion %q, want backfilled failure end", got.Ended, got.Verdict, got.Conclusion)
	}
	checks, err = env.st.checkRunsForRun(env.db, run.ID)
	if err != nil || len(checks) != 1 || checks[0].State != "completed" || checks[0].Conclusion != "failure" ||
		checks[0].Completed == nil || !checks[0].Completed.Equal(completedAt) {
		t.Fatalf("check run after retry = %+v err=%v, want completed failure at %v", checks, err, completedAt)
	}
}

// TestRunFollowupSkipsCommitWhenRunAlreadyEnded checks a writer finishing the run after the read prevents a duplicate event.
func TestRunFollowupSkipsCommitWhenRunAlreadyEnded(t *testing.T) {
	env := newRunFollowupEnv(t, nil)
	env.seedTarget(nil)
	seg := env.seedSegment("train/main/already-ended", "head-already", "segment", "failed", nil, func(row *segmentRow) {
		row.AcceptedAt = supportTestTime.Add(-20 * time.Minute)
		row.Ended = supportTimePtr(supportTestTime.Add(-10 * time.Minute))
	})
	run := env.seedRun(seg.ID, runRow{
		GitHubRunID: 7250,
		Started:     supportTimePtr(supportTestTime.Add(-15 * time.Minute)),
	})
	started := supportTestTime.Add(-14 * time.Minute)
	if err := env.st.insertCheckRun(env.db, &checkRunRow{
		RunID: &run.ID, SegmentID: seg.ID, CheckRunID: 6260, Name: "unit", AppID: 1,
		State: "in_progress", Started: &started,
	}); err != nil {
		t.Fatalf("inserting in-progress check run: %v", err)
	}
	completedAt := supportTestTime.Add(-5 * time.Minute)
	env.gh.setCheckRuns(seg.Head, github.CheckRun{
		ID: 6260, Name: "unit", AppID: 1, Status: "completed", Conclusion: "failure",
		CheckSuiteID: 9301, HeadSHA: seg.Head, StartedAt: started, CompletedAt: completedAt,
	})
	otherEnd := supportTestTime.Add(-6 * time.Minute)
	env.client.setAttemptHook(func(ctx context.Context, runID int64, attempt int) (github.WorkflowRun, error, bool) {
		if err := env.db.Table("runs").Where("id = ?", run.ID).Updates(map[string]any{
			"ended":      otherEnd,
			"verdict":    "failed",
			"conclusion": "timed_out",
		}).Error; err != nil {
			t.Errorf("other writer updating run: %v", err)
		}
		if _, _, err := env.st.appendEvents(env.db, env.repo, env.target, []EventDraft{{
			Type:    "run_finished",
			At:      supportTestTime,
			Payload: map[string]any{"segment_id": seg.ID, "run_id": 7250},
		}}); err != nil {
			t.Errorf("other writer appending event: %v", err)
		}
		attemptRun := followupAttemptRun(7250, 1, "completed", "failure", supportTestTime.Add(-15*time.Minute), completedAt, run.URL)
		attemptRun.HeadSHA = seg.Head
		return attemptRun, nil, true
	})
	if err := env.follower().runRound(context.Background()); err != nil {
		t.Fatalf("runRound() error = %v", err)
	}
	got := env.loadRun(run.ID)
	if got.Ended == nil || !got.Ended.Equal(otherEnd) || got.Conclusion != "timed_out" {
		t.Fatalf("run = ended %v conclusion %q, want other writer values %v/timed_out", got.Ended, got.Conclusion, otherEnd)
	}
	checks, err := env.st.checkRunsForRun(env.db, run.ID)
	if err != nil || len(checks) != 1 {
		t.Fatalf("check_runs = %+v err=%v, want one row", checks, err)
	}
	if checks[0].State != "in_progress" || checks[0].Conclusion != "" || checks[0].Completed != nil {
		t.Fatalf("check run updated after other writer ended run = %+v, want unchanged row", checks[0])
	}
	if calls := env.client.checkRunsCallsSnapshot(); len(calls) != 1 || calls[0].SHA != seg.Head {
		t.Fatalf("CheckRuns calls = %+v, want one call for %s", calls, seg.Head)
	}
	events := env.runFinishedEvents("main")
	if len(events) != 1 {
		t.Fatalf("run_finished events = %d, want exactly 1", len(events))
	}
}

// TestRunFollowupTickKeepsBackfilledEnd checks a tick commit preserves an ended attempt written after its read.
func TestRunFollowupTickKeepsBackfilledEnd(t *testing.T) {
	env := newRunFollowupEnv(t, nil)
	env.seedTarget(nil)
	pr := 7
	seg := env.seedSegment("train/main/tick-race", "head-tick-race", "segment", "checking", &pr, nil)
	attempt1 := env.seedRun(seg.ID, runRow{
		GitHubRunID: 7300,
		RunAttempt:  1,
		Started:     supportTimePtr(supportTestTime.Add(-15 * time.Minute)),
	})
	attempt2 := env.seedRun(seg.ID, runRow{
		GitHubRunID: 7300,
		RunAttempt:  2,
		Started:     supportTimePtr(supportTestTime.Add(-5 * time.Minute)),
	})
	env.requireChecks(github.RequiredCheck{Context: "unit", AppID: 1})
	env.gh.setCheckRuns(seg.Head, github.CheckRun{
		ID: 6101, Name: "unit", AppID: 1, Status: "in_progress",
		CheckSuiteID: 8001, HeadSHA: seg.Head,
	})
	env.gh.setWorkflowRuns(github.WorkflowRun{
		ID: 7300, Name: "ci", Event: "pull_request", Status: "in_progress",
		HeadSHA: seg.Head, CheckSuiteID: 8001, RunAttempt: 1,
		StartedAt: supportTestTime.Add(-15 * time.Minute), UpdatedAt: supportTestTime.Add(-15 * time.Minute),
		URL: attempt1.URL, PullRequests: []int{7},
	})
	env.client.setAttempt(7300, 1, followupAttemptRun(7300, 1, "completed", "failure", supportTestTime.Add(-15*time.Minute), supportTestTime.Add(-4*time.Minute), attempt1.URL))
	var once sync.Once
	var roundErr error
	env.client.setRunJobsHook(func(ctx context.Context, runID int64) ([]github.Job, error, bool) {
		once.Do(func() {
			roundErr = env.follower().runRound(context.Background())
		})
		return []github.Job{}, nil, true
	})
	if err := env.pollChecks(); err != nil {
		t.Fatalf("pollChecks() error = %v", err)
	}
	if roundErr != nil {
		t.Fatalf("nested runRound() error = %v", roundErr)
	}
	got1 := env.loadRun(attempt1.ID)
	if got1.Ended == nil || !got1.Ended.Equal(supportTestTime.Add(-4*time.Minute)) || got1.Verdict != "failed" || got1.Conclusion != "failure" {
		t.Fatalf("attempt 1 = ended %v verdict %q conclusion %q, want backfilled failure end", got1.Ended, got1.Verdict, got1.Conclusion)
	}
	got2 := env.loadRun(attempt2.ID)
	if got2.Ended != nil {
		t.Fatalf("attempt 2 ended = %v, want nil", got2.Ended)
	}
	events := env.runFinishedEvents("main")
	if len(events) != 1 {
		t.Fatalf("run_finished events = %d, want 1", len(events))
	}
	if !events[0].EndedAt.Equal(supportTestTime.Add(-4 * time.Minute)) {
		t.Fatalf("run_finished ended_at = %v, want backfilled end", events[0].EndedAt)
	}
	checkRows := env.allCheckRuns()
	for _, check := range checkRows {
		if check.Completed == nil {
			t.Fatalf("incomplete check_runs row after late poll = %+v, want none", check)
		}
		if check.RunID != nil && *check.RunID == attempt1.ID {
			t.Fatalf("check_runs row for ended attempt after late poll = %+v, want none", check)
		}
	}
	if len(checkRows) != 0 {
		t.Fatalf("check_runs after late poll = %+v, want none", checkRows)
	}
}

// TestRunFollowupTickKeepsBackfilledCompletedCheckRun checks a late poll observation does not revert a check run completed by the run follow-up.
func TestRunFollowupTickKeepsBackfilledCompletedCheckRun(t *testing.T) {
	env := newRunFollowupEnv(t, nil)
	env.seedTarget(nil)
	pr := 7
	seg := env.seedSegment("train/main/tick-race-completed", "head-tick-race-completed", "segment", "checking", &pr, nil)
	attempt1 := env.seedRun(seg.ID, runRow{
		GitHubRunID: 7310,
		RunAttempt:  1,
		Started:     supportTimePtr(supportTestTime.Add(-15 * time.Minute)),
	})
	attempt2 := env.seedRun(seg.ID, runRow{
		GitHubRunID: 7310,
		RunAttempt:  2,
		Started:     supportTimePtr(supportTestTime.Add(-5 * time.Minute)),
	})
	env.requireChecks(github.RequiredCheck{Context: "unit", AppID: 1})
	started := supportTestTime.Add(-14 * time.Minute)
	if err := env.st.insertCheckRun(env.db, &checkRunRow{
		RunID: &attempt1.ID, SegmentID: seg.ID, CheckRunID: 6111, Name: "unit", AppID: 1,
		State: "in_progress", Started: &started,
	}); err != nil {
		t.Fatalf("inserting in-progress check run: %v", err)
	}
	env.gh.setCheckRuns(seg.Head, github.CheckRun{
		ID: 6111, Name: "unit", AppID: 1, Status: "in_progress",
		CheckSuiteID: 8002, HeadSHA: seg.Head, StartedAt: started,
	})
	env.gh.setWorkflowRuns(github.WorkflowRun{
		ID: 7310, Name: "ci", Event: "pull_request", Status: "in_progress",
		HeadSHA: seg.Head, CheckSuiteID: 8002, RunAttempt: 1,
		StartedAt: supportTestTime.Add(-15 * time.Minute), UpdatedAt: supportTestTime.Add(-15 * time.Minute),
		URL: attempt1.URL, PullRequests: []int{pr},
	})
	completedAt := supportTestTime.Add(-4 * time.Minute)
	attempt := followupAttemptRun(7310, 1, "completed", "failure", supportTestTime.Add(-15*time.Minute), completedAt, attempt1.URL)
	attempt.HeadSHA = seg.Head
	env.client.setAttempt(7310, 1, attempt)
	var once sync.Once
	var roundErr error
	env.client.setRunJobsHook(func(ctx context.Context, runID int64) ([]github.Job, error, bool) {
		once.Do(func() {
			env.gh.setCheckRuns(seg.Head, github.CheckRun{
				ID: 6111, Name: "unit", AppID: 1, Status: "completed", Conclusion: "failure",
				CheckSuiteID: 8002, HeadSHA: seg.Head, StartedAt: started, CompletedAt: completedAt,
			})
			roundErr = env.follower().runRound(context.Background())
		})
		return []github.Job{}, nil, true
	})
	if err := env.pollChecks(); err != nil {
		t.Fatalf("pollChecks() error = %v", err)
	}
	if roundErr != nil {
		t.Fatalf("nested runRound() error = %v", roundErr)
	}
	got1 := env.loadRun(attempt1.ID)
	if got1.Ended == nil || !got1.Ended.Equal(completedAt) || got1.Verdict != "failed" || got1.Conclusion != "failure" {
		t.Fatalf("attempt 1 = ended %v verdict %q conclusion %q, want backfilled failure end", got1.Ended, got1.Verdict, got1.Conclusion)
	}
	checks, err := env.st.checkRunsForRun(env.db, attempt1.ID)
	if err != nil || len(checks) != 1 {
		t.Fatalf("check_runs = %+v err=%v, want one row", checks, err)
	}
	check := checks[0]
	if check.State != "completed" || check.Conclusion != "failure" || check.Completed == nil || !check.Completed.Equal(completedAt) {
		t.Fatalf("check run after late poll = %+v, want completed failure at %v", check, completedAt)
	}
	if check.Name != "unit" || check.AppID != 1 || check.RunID == nil || *check.RunID != attempt1.ID || check.SegmentID != seg.ID {
		t.Fatalf("check run identity after late poll = %+v, want unit 1 run %d segment %d", check, attempt1.ID, seg.ID)
	}
	if got2 := env.loadRun(attempt2.ID); got2.Ended != nil {
		t.Fatalf("attempt 2 ended = %v, want nil", got2.Ended)
	}
	if got := env.segment(seg.ID); got.State != "checking" {
		t.Fatalf("segment state = %q, want checking", got.State)
	}
	if calls := env.client.checkRunsCallsSnapshot(); len(calls) != 2 {
		t.Fatalf("CheckRuns calls = %+v, want one poll call and one follow-up call", calls)
	}
}

// TestPollChecksDoesNotRevertCompletedCheckRun checks a stale in-progress observation does not turn a completed check-run row back into unfinished.
func TestPollChecksDoesNotRevertCompletedCheckRun(t *testing.T) {
	env := newRunFollowupEnv(t, nil)
	env.seedTarget(nil)
	pr := 9
	seg := env.seedSegment("train/main/poll-keeps-completed", "head-poll-keeps-completed", "segment", "checking", &pr, nil)
	env.requireChecks(github.RequiredCheck{Context: "unit", AppID: 1})
	started := supportTestTime.Add(-6 * time.Minute)
	completed := supportTestTime.Add(-2 * time.Minute)
	run := env.seedRun(seg.ID, runRow{GitHubRunID: 7320, URL: "https://example.test/runs/7320"})
	if err := env.st.insertCheckRun(env.db, &checkRunRow{
		RunID: &run.ID, SegmentID: seg.ID, CheckRunID: 6121, Name: "unit", AppID: 1,
		State: "completed", Conclusion: "success", Started: &started, Completed: &completed,
	}); err != nil {
		t.Fatalf("inserting completed check run: %v", err)
	}
	env.gh.setWorkflowRuns(github.WorkflowRun{
		ID: 7320, Name: "ci", Event: "pull_request", Status: "in_progress",
		HeadSHA: seg.Head, CheckSuiteID: 8102, RunAttempt: 1,
		StartedAt: started, UpdatedAt: started, URL: run.URL, PullRequests: []int{pr},
	})
	env.gh.setCheckRuns(seg.Head, github.CheckRun{
		ID: 6121, Name: "unit", AppID: 1, Status: "in_progress",
		CheckSuiteID: 8102, HeadSHA: seg.Head, StartedAt: started,
	})
	if err := env.pollChecks(); err != nil {
		t.Fatalf("pollChecks() error = %v", err)
	}
	checks, err := env.st.checkRunsForRun(env.db, run.ID)
	if err != nil || len(checks) != 1 {
		t.Fatalf("check_runs = %+v err=%v, want one row", checks, err)
	}
	got := checks[0]
	if got.State != "completed" || got.Conclusion != "success" || got.Completed == nil || !got.Completed.Equal(completed) {
		t.Fatalf("completed check run reverted = %+v, want completed success at %v", got, completed)
	}
	if got := env.segment(seg.ID); got.State != "checking" {
		t.Fatalf("segment state = %q, want checking", got.State)
	}
}

// TestRunFollowupBlockedRequestDoesNotBlockOtherOperations checks a stuck attempt read does not stop a tick from passing and landing another segment or cancelling a third.
func TestRunFollowupBlockedRequestDoesNotBlockOtherOperations(t *testing.T) {
	env := newRunFollowupEnv(t, nil)
	env.seedTarget(nil)
	env.requireChecks(github.RequiredCheck{Context: "unit", AppID: 1})
	seg1 := env.seedSegment("train/main/stuck", "head-stuck", "segment", "landed", nil, func(row *segmentRow) {
		row.AcceptedAt = supportTestTime.Add(-20 * time.Minute)
		row.Ended = supportTimePtr(supportTestTime.Add(-10 * time.Minute))
	})
	env.seedRun(seg1.ID, runRow{
		GitHubRunID: 7400,
		Started:     supportTimePtr(supportTestTime.Add(-15 * time.Minute)),
	})
	started := make(chan struct{})
	release := make(chan struct{})
	env.client.setAttemptHook(func(ctx context.Context, runID int64, attempt int) (github.WorkflowRun, error, bool) {
		close(started)
		select {
		case <-ctx.Done():
			return github.WorkflowRun{}, ctx.Err(), true
		case <-release:
			return followupAttemptRun(7400, 1, "in_progress", "", supportTestTime.Add(-15*time.Minute), supportTestTime.Add(-15*time.Minute), ""), nil, true
		}
	})
	roundCtx, cancelRound := context.WithCancel(context.Background())
	defer cancelRound()
	roundDone := make(chan error, 1)
	go func() { roundDone <- env.follower().runRound(roundCtx) }()
	waitForSignal(t, started, "blocked WorkflowRunAttempt call")

	seg2 := env.seedSegment("train/main/other-pass", "head-other", "segment", "checking", nil, func(row *segmentRow) {
		row.Base = "target-head"
	})
	env.gh.setCheckRuns(seg2.Head, github.CheckRun{
		ID: 6201, Name: "unit", AppID: 1, Status: "completed", Conclusion: "success",
		CheckSuiteID: 8101, HeadSHA: seg2.Head,
	})
	pollDone := make(chan error, 1)
	pollStart := time.Now()
	go func() { pollDone <- env.pollChecks() }()
	select {
	case err := <-pollDone:
		if err != nil {
			t.Fatalf("pollChecks() error = %v", err)
		}
		if elapsed := time.Since(pollStart); elapsed >= 2*time.Second {
			t.Fatalf("pollChecks took %v, want less than 2s", elapsed)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("pollChecks did not finish within 2s while run follow-up was blocked")
	}
	if got := env.segment(seg2.ID); got.State != "passed" {
		t.Fatalf("segment 2 state = %q, want passed", got.State)
	}
	landDone := make(chan error, 1)
	landStart := time.Now()
	go func() { landDone <- stageLanding(context.Background(), env.svc, env.arb, env.act, env.actor, nil) }()
	select {
	case err := <-landDone:
		if err != nil {
			t.Fatalf("stageLanding() error = %v", err)
		}
		if elapsed := time.Since(landStart); elapsed >= 2*time.Second {
			t.Fatalf("stageLanding took %v, want less than 2s", elapsed)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("stageLanding did not finish within 2s while run follow-up was blocked")
	}
	if got := env.segment(seg2.ID); got.State != "landed" {
		t.Fatalf("segment 2 state = %q, want landed", got.State)
	}

	seg3 := env.seedSegment("train/main/other-cancel", "head-cancel", "segment", "checking", nil, nil)
	cancelDone := make(chan error, 1)
	cancelStart := time.Now()
	go func() {
		_, err := env.svc.Cancel(context.Background(), CancelRequest{ID: seg3.ID, Reason: "test cancel", RequestedBy: "tester"})
		cancelDone <- err
	}()
	select {
	case err := <-cancelDone:
		if err != nil {
			t.Fatalf("Cancel() error = %v", err)
		}
		if elapsed := time.Since(cancelStart); elapsed >= 2*time.Second {
			t.Fatalf("Cancel took %v, want less than 2s", elapsed)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Cancel did not finish within 2s while run follow-up was blocked")
	}
	if got := env.segment(seg3.ID); got.State != "voided" {
		t.Fatalf("segment 3 state = %q, want voided", got.State)
	}

	cancelRound()
	select {
	case <-roundDone:
	case <-time.After(2 * time.Second):
		t.Fatal("runRound did not return after context cancellation")
	}
}

// TestRunFollowupExpiresAfterTrackingAge checks an unfinished run is queried at growing intervals through 23h59m, warned once at 24 hours, and then left alone.
func TestRunFollowupExpiresAfterTrackingAge(t *testing.T) {
	const (
		step                 = 20 * time.Second
		total                = 24*time.Hour + time.Minute
		wantAttemptCalls     = 175
		atBeforeLastInterval = 23*time.Hour + 50*time.Minute
		atJustBeforeExpiry   = 23*time.Hour + 59*time.Minute
		atExpiry             = 24 * time.Hour
	)
	env := newRunFollowupEnv(t, nil)
	env.seedTarget(nil)
	seg := env.seedSegment("train/main/never-ends", "head-never", "segment", "failed", nil, func(row *segmentRow) {
		row.AcceptedAt = supportTestTime.Add(-10 * time.Minute)
		row.Ended = supportTimePtr(supportTestTime.Add(-5 * time.Minute))
	})
	run := env.seedRun(seg.ID, runRow{
		GitHubRunID: 7501,
		Started:     supportTimePtr(supportTestTime),
	})
	env.client.setAttempt(7501, 1, followupAttemptRun(7501, 1, "in_progress", "", supportTestTime, supportTestTime, run.URL))
	rounds := int(total / step)
	callsAt2350 := 0
	for i := 0; i < rounds; i++ {
		env.clk.Advance(step)
		if err := env.follower().runRound(context.Background()); err != nil {
			t.Fatalf("runRound at round %d: %v", i, err)
		}
		now := env.clk.Now().Sub(supportTestTime)
		switch now {
		case atBeforeLastInterval:
			if warnings := followupLogCount(env.logs, "WARN", "train run follow-up expired"); warnings != 0 {
				t.Fatalf("expiry WARN count at 23h50m = %d, want 0; logs:\n%s", warnings, env.logs.String())
			}
			callsAt2350 = len(env.client.attemptCallsSnapshot())
		case atJustBeforeExpiry:
			if warnings := followupLogCount(env.logs, "WARN", "train run follow-up expired"); warnings != 0 {
				t.Fatalf("expiry WARN count at 23h59m = %d, want 0; logs:\n%s", warnings, env.logs.String())
			}
			calls := env.client.attemptCallsSnapshot()
			if len(calls) != wantAttemptCalls {
				t.Fatalf("attempt calls at 23h59m = %d, want %d", len(calls), wantAttemptCalls)
			}
			if len(calls) <= callsAt2350 {
				t.Fatalf("attempt calls between 23h50m and 23h59m = %d -> %d, want a query in the last ten minutes", callsAt2350, len(calls))
			}
		case atExpiry:
			if warnings := followupLogCount(env.logs, "WARN", "train run follow-up expired"); warnings != 1 {
				t.Fatalf("expiry WARN count at 24h = %d, want 1; logs:\n%s", warnings, env.logs.String())
			}
			if calls := env.client.attemptCallsSnapshot(); len(calls) != wantAttemptCalls {
				t.Fatalf("attempt calls at 24h = %d, want %d", len(calls), wantAttemptCalls)
			}
		}
	}
	calls := env.client.attemptCallsSnapshot()
	if len(calls) != wantAttemptCalls {
		t.Fatalf("attempt calls in 24h = %d, want %d", len(calls), wantAttemptCalls)
	}
	if warnings := followupLogCount(env.logs, "WARN", "train run follow-up expired"); warnings != 1 {
		t.Fatalf("expiry WARN count = %d, want 1; logs:\n%s", warnings, env.logs.String())
	}
	for _, line := range lockedBufferLines(env.logs) {
		if strings.Contains(line, "train run follow-up expired") {
			for _, want := range []string{fmt.Sprintf("segment_id=%d", seg.ID), "run_id=7501", "attempt=1"} {
				if !strings.Contains(line, want) {
					t.Fatalf("expiry WARN %q lacks %s", line, want)
				}
			}
		}
	}
	if got := env.loadRun(run.ID); got.Ended != nil {
		t.Fatalf("expired run ended = %v, want nil", got.Ended)
	}
	beforeHour := len(calls)
	for i := 0; i < int(time.Hour/step); i++ {
		env.clk.Advance(step)
		if err := env.follower().runRound(context.Background()); err != nil {
			t.Fatalf("runRound after expiry: %v", err)
		}
	}
	if after := len(env.client.attemptCallsSnapshot()); after != beforeHour {
		t.Fatalf("attempt calls after expiry grew from %d to %d, want no requests", beforeHour, after)
	}
	if warnings := followupLogCount(env.logs, "WARN", "train run follow-up expired"); warnings != 1 {
		t.Fatalf("expiry WARN count after extra hour = %d, want 1", warnings)
	}
	if report := env.reportFor("main"); report.Checks.Runs != 0 {
		t.Fatalf("report checks = %+v, want 0 runs", report.Checks)
	}
}

// TestRunFollowupLimitsRoundsToFiveItems checks at most five due runs are queried per round across segments and the rest wait for the next round.
func TestRunFollowupLimitsRoundsToFiveItems(t *testing.T) {
	env := newRunFollowupEnv(t, nil)
	env.seedTarget(nil)
	segA := env.seedSegment("train/main/batch-a", "head-batch-a", "segment", "failed", nil, func(row *segmentRow) {
		row.AcceptedAt = supportTestTime.Add(-20 * time.Minute)
		row.Ended = supportTimePtr(supportTestTime.Add(-10 * time.Minute))
	})
	segB := env.seedSegment("train/main/batch-b", "head-batch-b", "segment", "failed", nil, func(row *segmentRow) {
		row.AcceptedAt = supportTestTime.Add(-20 * time.Minute)
		row.Ended = supportTimePtr(supportTestTime.Add(-10 * time.Minute))
	})
	for i := 0; i < 8; i++ {
		segID := segA.ID
		if i >= 4 {
			segID = segB.ID
		}
		runID := int64(7601 + i)
		row := env.seedRun(segID, runRow{
			GitHubRunID: runID,
			Started:     supportTimePtr(supportTestTime.Add(-15 * time.Minute)),
		})
		env.client.setAttempt(runID, 1, followupAttemptRun(runID, 1, "in_progress", "", supportTestTime.Add(-15*time.Minute), supportTestTime.Add(-15*time.Minute), row.URL))
	}
	if err := env.follower().runRound(context.Background()); err != nil {
		t.Fatalf("first runRound: %v", err)
	}
	if got := len(env.client.attemptCallsSnapshot()); got != 5 {
		t.Fatalf("attempt calls after first round = %d, want 5", got)
	}
	if err := env.follower().runRound(context.Background()); err != nil {
		t.Fatalf("second runRound: %v", err)
	}
	if got := len(env.client.attemptCallsSnapshot()); got != 8 {
		t.Fatalf("attempt calls after second round = %d, want 8", got)
	}
	if err := env.follower().runRound(context.Background()); err != nil {
		t.Fatalf("third runRound: %v", err)
	}
	if got := len(env.client.attemptCallsSnapshot()); got != 8 {
		t.Fatalf("attempt calls after third round = %d, want still 8", got)
	}
}

// TestRunFollowupErrorHandling checks not-found skips the run for the process, other errors stop only the current round, and a missing actor skips writing without a log.
func TestRunFollowupErrorHandling(t *testing.T) {
	t.Run("not-found queried once and next run processed", func(t *testing.T) {
		env := newRunFollowupEnv(t, nil)
		env.seedTarget(nil)
		seg := env.seedSegment("train/main/not-found", "head-not-found", "segment", "failed", nil, func(row *segmentRow) {
			row.AcceptedAt = supportTestTime.Add(-20 * time.Minute)
			row.Ended = supportTimePtr(supportTestTime.Add(-10 * time.Minute))
		})
		missing := env.seedRun(seg.ID, runRow{
			GitHubRunID: 7701,
			Started:     supportTimePtr(supportTestTime.Add(-15 * time.Minute)),
		})
		other := env.seedRun(seg.ID, runRow{
			GitHubRunID: 7702,
			Started:     supportTimePtr(supportTestTime.Add(-15 * time.Minute)),
		})
		env.client.setAttemptError(7701, 1, &github.Error{Kind: github.NotFound, Status: 404, Message: "run not found"})
		env.client.setAttempt(7702, 1, followupAttemptRun(7702, 1, "completed", "failure", supportTestTime.Add(-15*time.Minute), supportTestTime.Add(-5*time.Minute), other.URL))
		if err := env.follower().runRound(context.Background()); err != nil {
			t.Fatalf("runRound() error = %v", err)
		}
		if calls := env.client.attemptCallsSnapshot(); len(calls) != 2 {
			t.Fatalf("attempt calls = %+v, want 2", calls)
		}
		if got := env.loadRun(missing.ID); got.Ended != nil {
			t.Fatalf("missing run ended = %v, want nil", got.Ended)
		}
		if got := env.loadRun(other.ID); got.Ended == nil || !got.Ended.Equal(supportTestTime.Add(-5*time.Minute)) {
			t.Fatalf("other run ended = %v, want backfilled", got.Ended)
		}
		if events := env.runFinishedEvents("main"); len(events) != 1 || events[0].RunID != 7702 {
			t.Fatalf("run_finished events = %+v, want one for 7702", events)
		}
		if infos := followupLogCount(env.logs, "INFO", "train run follow-up not found"); infos != 1 {
			t.Fatalf("not-found INFO count = %d, want 1; logs:\n%s", infos, env.logs.String())
		}
		for _, line := range lockedBufferLines(env.logs) {
			if strings.Contains(line, "train run follow-up not found") {
				for _, want := range []string{fmt.Sprintf("segment_id=%d", seg.ID), "run_id=7701", "attempt=1"} {
					if !strings.Contains(line, want) {
						t.Fatalf("not-found INFO %q lacks %s", line, want)
					}
				}
			}
		}
		if err := env.follower().runRound(context.Background()); err != nil {
			t.Fatalf("second runRound: %v", err)
		}
		if calls := env.client.attemptCallsSnapshot(); len(calls) != 2 {
			t.Fatalf("attempt calls after second round = %+v, want still 2", calls)
		}
	})

	t.Run("server error stops round until next round", func(t *testing.T) {
		env := newRunFollowupEnv(t, nil)
		env.seedTarget(nil)
		seg := env.seedSegment("train/main/server-error", "head-server-error", "segment", "failed", nil, func(row *segmentRow) {
			row.AcceptedAt = supportTestTime.Add(-20 * time.Minute)
			row.Ended = supportTimePtr(supportTestTime.Add(-10 * time.Minute))
		})
		runs := make([]runRow, 3)
		for i := range runs {
			runID := int64(7801 + i)
			runs[i] = env.seedRun(seg.ID, runRow{
				GitHubRunID: runID,
				Started:     supportTimePtr(supportTestTime.Add(-15 * time.Minute)),
			})
			if i == 0 {
				env.client.setAttemptError(runID, 1, &github.Error{Kind: github.GitHub, Status: 500, Message: "boom"})
			} else {
				env.client.setAttempt(runID, 1, followupAttemptRun(runID, 1, "in_progress", "", supportTestTime.Add(-15*time.Minute), supportTestTime.Add(-15*time.Minute), runs[i].URL))
			}
		}
		err := env.follower().runRound(context.Background())
		if err == nil {
			t.Fatal("runRound() error = nil, want server error")
		}
		calls := env.client.attemptCallsSnapshot()
		if len(calls) != 1 || calls[0].RunID != 7801 {
			t.Fatalf("attempt calls = %+v, want only 7801", calls)
		}
		if warnings := followupLogCount(env.logs, "WARN", "train run follow-up failed"); warnings != 1 {
			t.Fatalf("server error WARN count = %d, want 1; logs:\n%s", warnings, env.logs.String())
		}
		if err := env.follower().runRound(context.Background()); err != nil {
			t.Fatalf("second runRound error = %v, want nil", err)
		}
		calls = env.client.attemptCallsSnapshot()
		if len(calls) != 3 {
			t.Fatalf("attempt calls after second round = %+v, want 3", calls)
		}
		if calls[1].RunID > calls[2].RunID {
			t.Fatalf("remaining runs not queried in order: %+v", calls)
		}
	})

	t.Run("finished run without actor is skipped silently", func(t *testing.T) {
		env := newRunFollowupEnv(t, nil)
		target := "integ/noactor"
		if err := env.st.createTarget(env.db, targetRow{
			Repo: env.repo, Target: target, TargetHead: "head-target", NextBase: "head-target",
			LastLandedHead: "head-target", ObservedAt: supportTimePtr(supportTestTime), Updated: supportTestTime,
		}); err != nil {
			t.Fatalf("creating target %s: %v", target, err)
		}
		seg := segmentRow{
			Repo: env.repo, Target: target, Branch: "train/integ/noactor",
			Kind: "segment", Base: "base", Head: "head", RequestedBy: "tester",
			State: "failed", AcceptedAt: supportTestTime.Add(-10 * time.Minute),
			Ended: supportTimePtr(supportTestTime.Add(-5 * time.Minute)),
		}
		if err := env.st.insertSegment(env.db, &seg); err != nil {
			t.Fatalf("inserting segment: %v", err)
		}
		run := env.seedRun(seg.ID, runRow{
			GitHubRunID: 7901,
			Started:     supportTimePtr(supportTestTime.Add(-8 * time.Minute)),
		})
		started := supportTestTime.Add(-7 * time.Minute)
		if err := env.st.insertCheckRun(env.db, &checkRunRow{
			RunID: &run.ID, SegmentID: seg.ID, CheckRunID: 6301, Name: "unit", AppID: 1,
			State: "in_progress", Started: &started,
		}); err != nil {
			t.Fatalf("inserting in-progress check run: %v", err)
		}
		attempt := followupAttemptRun(7901, 1, "completed", "failure", supportTestTime.Add(-8*time.Minute), supportTestTime.Add(-4*time.Minute), run.URL)
		attempt.HeadSHA = seg.Head
		env.client.setAttempt(7901, 1, attempt)
		if err := env.follower().runRound(context.Background()); err != nil {
			t.Fatalf("runRound() error = %v", err)
		}
		if got := env.loadRun(run.ID); got.Ended != nil {
			t.Fatalf("run ended = %v, want nil without actor", got.Ended)
		}
		if events := env.runFinishedEvents(target); len(events) != 0 {
			t.Fatalf("run_finished events = %+v, want none", events)
		}
		if lines := lockedBufferLines(env.logs); len(lines) != 0 {
			t.Fatalf("logs = %v, want no log without actor", lines)
		}
		if calls := env.client.checkRunsCallsSnapshot(); len(calls) != 0 {
			t.Fatalf("CheckRuns calls without actor = %+v, want none", calls)
		}
		if calls := env.client.attemptCallsSnapshot(); len(calls) != 0 {
			t.Fatalf("attempt calls without actor = %+v, want none", calls)
		}
		checks, err := env.st.checkRunsForRun(env.db, run.ID)
		if err != nil || len(checks) != 1 || checks[0].State != "in_progress" || checks[0].Completed != nil {
			t.Fatalf("check_runs without actor = %+v err=%v, want unchanged in_progress row", checks, err)
		}
		item := env.follower().items[runFollowupKey{kind: followupKindRun, runID: 7901, attempt: 1}]
		if item == nil || !item.due.After(env.clk.Now()) {
			t.Fatalf("item due = %v, want rescheduled after %v", item, env.clk.Now())
		}
		if _, ok := env.svc.actorByTarget(target); ok {
			t.Fatalf("actor created for %s, want none", target)
		}
	})
}

// TestRunFollowupSkipsInvalidTargetWithoutActor checks invalid targets produce no request and no actor.
func TestRunFollowupSkipsInvalidTargetWithoutActor(t *testing.T) {
	env := newRunFollowupEnv(t, nil)
	target := "integ/gone"
	invalidAt := supportTestTime.Add(-5 * time.Minute)
	if err := env.st.createTarget(env.db, targetRow{
		Repo: env.repo, Target: target, TargetHead: "head-target", NextBase: "head-target",
		LastLandedHead: "head-target", ObservedAt: supportTimePtr(supportTestTime),
		InvalidAt: &invalidAt, Updated: supportTestTime,
	}); err != nil {
		t.Fatalf("creating invalid target: %v", err)
	}
	seg := segmentRow{
		Repo: env.repo, Target: target, Branch: "train/integ/gone",
		Kind: "segment", Base: "base", Head: "head", RequestedBy: "tester",
		State: "failed", AcceptedAt: supportTestTime.Add(-10 * time.Minute),
		Ended: supportTimePtr(supportTestTime.Add(-5 * time.Minute)),
	}
	if err := env.st.insertSegment(env.db, &seg); err != nil {
		t.Fatalf("inserting segment: %v", err)
	}
	env.seedRun(seg.ID, runRow{
		GitHubRunID: 7951,
		Started:     supportTimePtr(supportTestTime.Add(-8 * time.Minute)),
	})
	if err := env.follower().runRound(context.Background()); err != nil {
		t.Fatalf("runRound() error = %v", err)
	}
	if calls := env.client.attemptCallsSnapshot(); len(calls) != 0 {
		t.Fatalf("attempt calls = %+v, want none", calls)
	}
	if _, ok := env.svc.actorByTarget(target); ok {
		t.Fatalf("actor created for invalid target %s", target)
	}
}

// TestRunFollowupRebuiltServiceQueriesFirstRound checks a fresh service queries an unfinished run on its first round.
func TestRunFollowupRebuiltServiceQueriesFirstRound(t *testing.T) {
	env := newRunFollowupEnv(t, nil)
	env.seedTarget(nil)
	seg := env.seedSegment("train/main/rebuilt", "head-rebuilt", "segment", "failed", nil, func(row *segmentRow) {
		row.AcceptedAt = supportTestTime.Add(-20 * time.Minute)
		row.Ended = supportTimePtr(supportTestTime.Add(-10 * time.Minute))
	})
	run := env.seedRun(seg.ID, runRow{
		GitHubRunID: 7961,
		Started:     supportTimePtr(supportTestTime.Add(-15 * time.Minute)),
	})
	env.client.setAttempt(7961, 1, followupAttemptRun(7961, 1, "in_progress", "", supportTestTime.Add(-15*time.Minute), supportTestTime.Add(-15*time.Minute), run.URL))
	cfg := env.cfg
	rebuilt, err := New(Options{
		Config:   cfg,
		RepoRoot: t.TempDir(),
		DB:       env.db,
		Logger:   slog.New(slog.NewTextHandler(&lockedBuffer{}, nil)),
		Clock:    env.clk,
		GitHub:   env.client,
	})
	if err != nil {
		t.Fatalf("creating rebuilt service: %v", err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = rebuilt.Stop(ctx)
	})
	if _, err := rebuilt.ensureActor(env.target); err != nil {
		t.Fatalf("creating rebuilt actor: %v", err)
	}
	follower, ok := rebuilt.extensions[3].(*runFollower)
	if !ok {
		t.Fatalf("rebuilt extensions[3] = %T, want *runFollower", rebuilt.extensions[3])
	}
	if err := follower.runRound(context.Background()); err != nil {
		t.Fatalf("rebuilt runRound() error = %v", err)
	}
	calls := env.client.attemptCallsSnapshot()
	if len(calls) != 1 || calls[0] != (runReference{RunID: 7961, Attempt: 1}) {
		t.Fatalf("attempt calls = %+v, want rebuilt first round to query 7961 attempt 1", calls)
	}
}

// TestRunFollowupSameFollowerRestartRebuildsState checks stopping and starting the same follower clears due items, not-found markers and expiry warnings from the previous run.
func TestRunFollowupSameFollowerRestartRebuildsState(t *testing.T) {
	env := newRunFollowupEnv(t, nil)
	env.seedTarget(nil)
	seg := env.seedSegment("train/main/same-follower-restart", "head-same-follower-restart", "segment", "failed", nil, func(row *segmentRow) {
		row.AcceptedAt = supportTestTime.Add(-2 * time.Hour)
		row.Ended = supportTimePtr(supportTestTime.Add(-10 * time.Minute))
	})
	oldStarted := supportTestTime.Add(-2 * time.Hour)
	openRun := env.seedRun(seg.ID, runRow{
		GitHubRunID: 7962,
		Started:     supportTimePtr(oldStarted),
	})
	missingRun := env.seedRun(seg.ID, runRow{
		GitHubRunID: 7963,
		Started:     supportTimePtr(supportTestTime.Add(-5 * time.Minute)),
	})
	env.seedRun(seg.ID, runRow{
		GitHubRunID: 7964,
		Started:     supportTimePtr(supportTestTime.Add(-25 * time.Hour)),
	})
	env.client.setAttempt(7962, 1, followupAttemptRun(7962, 1, "in_progress", "", oldStarted, oldStarted, openRun.URL))

	follower := env.follower()
	stopFollower := func() {
		ctx, cancel := context.WithTimeout(context.Background(), testHangTimeout)
		defer cancel()
		if err := follower.Stop(ctx); err != nil {
			t.Fatalf("follower.Stop() error = %v", err)
		}
	}
	t.Cleanup(stopFollower)
	if err := follower.Start(context.Background()); err != nil {
		t.Fatalf("first follower.Start() error = %v", err)
	}
	env.clk.waitForAfter(t)
	env.clk.Advance(defaultPollInterval)
	env.clk.waitForAfter(t)
	firstCalls := env.client.attemptCallsSnapshot()
	if len(firstCalls) != 2 {
		t.Fatalf("first round attempt calls = %+v, want open and missing runs", firstCalls)
	}
	if warnings := followupLogCount(env.logs, "WARN", "train run follow-up expired"); warnings != 1 {
		t.Fatalf("first round expiry WARN count = %d, want 1", warnings)
	}
	stopFollower()

	updatedAt := supportTestTime.Add(30 * time.Second)
	env.client.setAttempt(7962, 1, followupAttemptRun(7962, 1, "completed", "success", oldStarted, updatedAt, openRun.URL))
	missingStarted := supportTestTime.Add(-5 * time.Minute)
	env.client.setAttempt(7963, 1, followupAttemptRun(7963, 1, "in_progress", "", missingStarted, missingStarted, missingRun.URL))

	env.clk.Advance(10 * time.Second)
	if err := follower.Start(context.Background()); err != nil {
		t.Fatalf("second follower.Start() error = %v", err)
	}
	env.clk.waitForAfter(t)
	env.clk.Advance(defaultPollInterval)
	env.clk.waitForAfter(t)

	allCalls := env.client.attemptCallsSnapshot()
	if len(allCalls) != 4 {
		t.Fatalf("attempt calls after restart = %+v, want 4", allCalls)
	}
	seen := map[runReference]int{}
	for _, call := range allCalls[2:] {
		seen[call]++
	}
	for _, want := range []runReference{{RunID: 7962, Attempt: 1}, {RunID: 7963, Attempt: 1}} {
		if seen[want] != 1 {
			t.Fatalf("restarted round queried %+v %d times, want once; all calls=%+v", want, seen[want], allCalls)
		}
	}
	got := env.loadRun(openRun.ID)
	if got.Ended == nil || !got.Ended.Equal(updatedAt) || got.Verdict != "passed" || got.Conclusion != "success" {
		t.Fatalf("open run after restart = ended %v verdict %q conclusion %q, want backfilled success", got.Ended, got.Verdict, got.Conclusion)
	}
	if missingEnd := env.loadRun(missingRun.ID).Ended; missingEnd != nil {
		t.Fatalf("still-running run ended = %v, want nil", missingEnd)
	}
	if warnings := followupLogCount(env.logs, "WARN", "train run follow-up expired"); warnings != 2 {
		t.Fatalf("expiry WARN count after restart = %d, want 2", warnings)
	}
	if events := env.runFinishedEvents("main"); len(events) != 1 || events[0].RunID != 7962 {
		t.Fatalf("run_finished events = %+v, want one for 7962", events)
	}
}

// TestRunFollowupWarnsExpiredRunOnFirstScanAfterRestart checks a run already past 24 hours when a process first scans it writes one warning and is not queried.
func TestRunFollowupWarnsExpiredRunOnFirstScanAfterRestart(t *testing.T) {
	env := newRunFollowupEnv(t, nil)
	env.seedTarget(nil)
	seg := env.seedSegment("train/main/expired-first-scan", "head-expired-first-scan", "segment", "failed", nil, func(row *segmentRow) {
		row.AcceptedAt = supportTestTime.Add(-26 * time.Hour)
		row.Ended = supportTimePtr(supportTestTime.Add(-10 * time.Minute))
	})
	run := env.seedRun(seg.ID, runRow{
		GitHubRunID: 7981,
		Started:     supportTimePtr(supportTestTime.Add(-25 * time.Hour)),
	})
	logs := &lockedBuffer{}
	rebuilt, err := New(Options{
		Config:   env.cfg,
		RepoRoot: t.TempDir(),
		DB:       env.db,
		Logger:   slog.New(slog.NewTextHandler(logs, nil)),
		Clock:    env.clk,
		GitHub:   env.client,
	})
	if err != nil {
		t.Fatalf("creating rebuilt service: %v", err)
	}
	follower, ok := rebuilt.extensions[3].(*runFollower)
	if !ok {
		t.Fatalf("rebuilt extensions[3] = %T, want *runFollower", rebuilt.extensions[3])
	}
	if err := follower.runRound(context.Background()); err != nil {
		t.Fatalf("rebuilt runRound() error = %v", err)
	}
	if calls := env.client.attemptCallsSnapshot(); len(calls) != 0 {
		t.Fatalf("attempt calls for already expired run = %+v, want none", calls)
	}
	if warnings := followupLogCount(logs, "WARN", "train run follow-up expired"); warnings != 1 {
		t.Fatalf("expiry WARN count = %d, want 1; logs:\n%s", warnings, logs.String())
	}
	for _, line := range lockedBufferLines(logs) {
		if strings.Contains(line, "train run follow-up expired") {
			for _, want := range []string{fmt.Sprintf("segment_id=%d", seg.ID), "run_id=7981", "attempt=1"} {
				if !strings.Contains(line, want) {
					t.Fatalf("expiry WARN %q lacks %s", line, want)
				}
			}
		}
	}
	if got := env.loadRun(run.ID); got.Ended != nil {
		t.Fatalf("expired run ended = %v, want nil", got.Ended)
	}
	if err := follower.runRound(context.Background()); err != nil {
		t.Fatalf("second rebuilt runRound() error = %v", err)
	}
	if warnings := followupLogCount(logs, "WARN", "train run follow-up expired"); warnings != 1 {
		t.Fatalf("expiry WARN count after second round = %d, want still 1", warnings)
	}
}

// TestRunFollowupPrunesExpiryWarnings checks an expired run warns once while it stays a candidate and its warned entry is removed after it leaves the candidate set.
func TestRunFollowupPrunesExpiryWarnings(t *testing.T) {
	env := newRunFollowupEnv(t, nil)
	env.seedTarget(nil)
	seg := env.seedSegment("train/main/prune-expiry-warn", "head-prune-expiry-warn", "segment", "failed", nil, func(row *segmentRow) {
		row.AcceptedAt = supportTestTime.Add(-26 * time.Hour)
		row.Ended = supportTimePtr(supportTestTime.Add(-10 * time.Minute))
	})
	run := env.seedRun(seg.ID, runRow{
		GitHubRunID: 7982,
		Started:     supportTimePtr(supportTestTime.Add(-25 * time.Hour)),
	})
	follower := env.follower()
	for round := 1; round <= 2; round++ {
		if err := follower.runRound(context.Background()); err != nil {
			t.Fatalf("runRound %d error = %v", round, err)
		}
		if warnings := followupLogCount(env.logs, "WARN", "train run follow-up expired"); warnings != 1 {
			t.Fatalf("expiry WARN count after round %d = %d, want 1; logs:\n%s", round, warnings, env.logs.String())
		}
		if got := len(follower.warned); got != 1 {
			t.Fatalf("warned entries after round %d = %d, want 1", round, got)
		}
	}
	if _, err := env.st.finishRun(env.db, run.ID, supportTestTime, "failed", "failure"); err != nil {
		t.Fatalf("finishing expired run: %v", err)
	}
	if err := follower.runRound(context.Background()); err != nil {
		t.Fatalf("runRound after run left candidates error = %v", err)
	}
	if got := len(follower.warned); got != 0 {
		t.Fatalf("warned entries after run left candidates = %d, want 0", got)
	}
	if warnings := followupLogCount(env.logs, "WARN", "train run follow-up expired"); warnings != 1 {
		t.Fatalf("expiry WARN count after run left candidates = %d, want still 1", warnings)
	}
	if calls := env.client.attemptCallsSnapshot(); len(calls) != 0 {
		t.Fatalf("attempt calls for expired run = %+v, want none", calls)
	}
}

// TestRunFollowupStopCancelsStuckRequest checks stopping cancels an in-flight attempt read quickly without writing.
func TestRunFollowupStopCancelsStuckRequest(t *testing.T) {
	env := newRunFollowupEnv(t, nil)
	env.seedTarget(nil)
	seg := env.seedSegment("train/main/stop-stuck", "head-stop", "segment", "failed", nil, func(row *segmentRow) {
		row.AcceptedAt = supportTestTime.Add(-20 * time.Minute)
		row.Ended = supportTimePtr(supportTestTime.Add(-10 * time.Minute))
	})
	run := env.seedRun(seg.ID, runRow{
		GitHubRunID: 7971,
		Started:     supportTimePtr(supportTestTime.Add(-15 * time.Minute)),
	})
	started := make(chan struct{})
	env.client.setAttemptHook(func(ctx context.Context, runID int64, attempt int) (github.WorkflowRun, error, bool) {
		close(started)
		<-ctx.Done()
		return github.WorkflowRun{}, ctx.Err(), true
	})
	follower := env.follower()
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = follower.Stop(ctx)
	})
	if err := follower.Start(context.Background()); err != nil {
		t.Fatalf("follower.Start() error = %v", err)
	}
	env.clk.waitForAfter(t)
	env.clk.Advance(defaultPollInterval)
	waitForSignal(t, started, "stuck WorkflowRunAttempt call")
	stopCtx, cancelStop := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancelStop()
	stopStart := time.Now()
	if err := follower.Stop(stopCtx); err != nil {
		t.Fatalf("follower.Stop() error = %v", err)
	}
	if elapsed := time.Since(stopStart); elapsed >= 2*time.Second {
		t.Fatalf("follower.Stop took %v, want less than 2s", elapsed)
	}
	if got := env.loadRun(run.ID); got.Ended != nil {
		t.Fatalf("run ended = %v, want nil after stop", got.Ended)
	}
	if events := env.runFinishedEvents("main"); len(events) != 0 {
		t.Fatalf("run_finished events = %+v, want none", events)
	}
	if lines := lockedBufferLines(env.logs); len(lines) != 0 {
		t.Fatalf("logs = %v, want no log on context cancellation", lines)
	}
}
