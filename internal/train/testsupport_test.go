package train

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"gorm.io/gorm"

	"github.com/wangzw/merge-train/internal/clock"
	"github.com/wangzw/merge-train/internal/github"
	testkitrepo "github.com/wangzw/merge-train/internal/testkit/repo"
)

const supportTestTimeText = "2026-12-14T09:00:00Z"

var supportTestTime = time.Date(2026, 12, 14, 9, 0, 0, 0, time.UTC)

func supportTestConfig() Config {
	cfg := defaultConfig()
	cfg.DefaultTarget = "main"
	cfg.AllowedTargets = []string{"main", "integ/*"}
	cfg.GitHub = GitHubConfig{Owner: "acme", Repo: "app", BaseURL: defaultGitHubBaseURL}
	return cfg
}

func newSupportTestService(t *testing.T, cfg Config, gh github.Client, clk clock.Clock) (*Service, *gorm.DB) {
	t.Helper()
	return newSupportTestServiceWithDB(t, cfg, gh, clk, newStoreTestDB(t))
}

func newSupportTestServiceWithDB(t *testing.T, cfg Config, gh github.Client, clk clock.Clock, db *gorm.DB) (*Service, *gorm.DB) {
	t.Helper()
	if clk == nil {
		clk = newTestClock(supportTestTime)
	}
	svc, err := New(Options{
		Config:   cfg,
		RepoRoot: t.TempDir(),
		DB:       db,
		Logger:   slog.New(slog.NewTextHandler(io.Discard, nil)),
		Clock:    clk,
		GitHub:   gh,
	})
	if err != nil {
		t.Fatalf("creating test service: %v", err)
	}
	return svc, db
}

func supportTimePtr(t time.Time) *time.Time {
	u := t.UTC()
	return &u
}

func supportInsertRun(t *testing.T, db *gorm.DB, st *store, row *runRow) {
	t.Helper()
	if err := st.insertRun(db, row); err != nil {
		t.Fatalf("inserting run %d: %v", row.GitHubRunID, err)
	}
}

func supportDeleteEventsThrough(t *testing.T, db *gorm.DB, st *store, repo, target string, maxID int64) {
	t.Helper()
	if err := st.deleteEventsThrough(db, repo, target, maxID); err != nil {
		t.Fatalf("deleting events through %d for %s: %v", maxID, target, err)
	}
}

func supportDeleteEventsForTarget(t *testing.T, db *gorm.DB, st *store, repo, target string) {
	t.Helper()
	if err := st.deleteEventsForTarget(db, repo, target); err != nil {
		t.Fatalf("deleting events for %s: %v", target, err)
	}
}

type testClockTimer struct {
	at time.Time
	ch chan time.Time
}

type testClock struct {
	mu      sync.Mutex
	now     time.Time
	timers  []*testClockTimer
	afterCh chan struct{}
}

func newTestClock(start time.Time) *testClock {
	return &testClock{now: start.UTC(), afterCh: make(chan struct{}, 64)}
}

func (c *testClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *testClock) After(d time.Duration) <-chan time.Time {
	c.mu.Lock()
	ch := make(chan time.Time, 1)
	if d <= 0 {
		ch <- c.now
		c.mu.Unlock()
		c.notifyAfter()
		return ch
	}
	c.timers = append(c.timers, &testClockTimer{at: c.now.Add(d), ch: ch})
	c.mu.Unlock()
	c.notifyAfter()
	return ch
}

func (c *testClock) notifyAfter() {
	select {
	case c.afterCh <- struct{}{}:
	default:
	}
}

func (c *testClock) waitForAfter(t *testing.T) {
	t.Helper()
	select {
	case <-c.afterCh:
	case <-time.After(testHangTimeout):
		t.Fatal("timed out waiting for clock.After")
	}
}

func (c *testClock) Advance(d time.Duration) {
	c.mu.Lock()
	c.now = c.now.Add(d)
	now := c.now
	due := make([]*testClockTimer, 0, len(c.timers))
	remaining := make([]*testClockTimer, 0, len(c.timers))
	for _, timer := range c.timers {
		if !timer.at.After(now) {
			due = append(due, timer)
		} else {
			remaining = append(remaining, timer)
		}
	}
	c.timers = remaining
	c.mu.Unlock()
	for _, timer := range due {
		select {
		case timer.ch <- now:
		default:
		}
	}
}

type testWatcher struct {
	mu       sync.Mutex
	max      int
	events   []Event
	closed   bool
	closedCh chan struct{}
}

func newTestWatcher(max int) *testWatcher {
	if max <= 0 {
		max = 64
	}
	return &testWatcher{max: max, closedCh: make(chan struct{})}
}

func (w *testWatcher) enqueue(event Event) bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed || len(w.events) >= w.max {
		return false
	}
	w.events = append(w.events, event)
	return true
}

func (w *testWatcher) close() {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed {
		return
	}
	w.closed = true
	close(w.closedCh)
}

func (w *testWatcher) isClosed() bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.closed
}

func (w *testWatcher) snapshot() []Event {
	w.mu.Lock()
	defer w.mu.Unlock()
	return append([]Event(nil), w.events...)
}

type voidHookCall struct {
	Kind       string
	Target     string
	SegmentIDs []int64
	ActionIDs  []int64
}

type recordingVoidHooks struct {
	mu         sync.Mutex
	calls      []voidHookCall
	segmentErr error
	actionErr  error
	onCall     func(kind, target string, segmentIDs, actionIDs []int64)
	onCtxCall  func(ctx context.Context, kind, target string, segmentIDs, actionIDs []int64)
}

func (h *recordingVoidHooks) SegmentsVoided(ctx context.Context, target string, segmentIDs []int64) error {
	return h.record(ctx, "segments", target, segmentIDs, nil, h.segmentErr)
}

func (h *recordingVoidHooks) PendingActions(ctx context.Context, target string, actionIDs []int64) error {
	return h.record(ctx, "actions", target, nil, actionIDs, h.actionErr)
}

func (h *recordingVoidHooks) record(ctx context.Context, kind, target string, segmentIDs, actionIDs []int64, err error) error {
	h.mu.Lock()
	h.calls = append(h.calls, voidHookCall{
		Kind:       kind,
		Target:     target,
		SegmentIDs: append([]int64(nil), segmentIDs...),
		ActionIDs:  append([]int64(nil), actionIDs...),
	})
	callback := h.onCall
	ctxCallback := h.onCtxCall
	h.mu.Unlock()
	if ctxCallback != nil {
		ctxCallback(ctx, kind, target, append([]int64(nil), segmentIDs...), append([]int64(nil), actionIDs...))
	}
	if callback != nil {
		callback(kind, target, append([]int64(nil), segmentIDs...), append([]int64(nil), actionIDs...))
	}
	return err
}

func (h *recordingVoidHooks) snapshotCalls() []voidHookCall {
	h.mu.Lock()
	defer h.mu.Unlock()
	calls := make([]voidHookCall, len(h.calls))
	for i, call := range h.calls {
		calls[i] = call
		calls[i].SegmentIDs = append([]int64(nil), call.SegmentIDs...)
		calls[i].ActionIDs = append([]int64(nil), call.ActionIDs...)
	}
	return calls
}

type fakeRefUpdate struct {
	Branch string
	SHA    string
}

type fakeGitHub struct {
	mu sync.Mutex

	branches     map[string]string
	branchErrors map[string]error
	branchHook   func(ctx context.Context, branch string) (string, error, bool)
	branchCalls  []string
	compareFn    func(base, head string) (github.CommitRelation, error)

	checks             map[string][]github.CheckRun
	statuses           map[string][]github.CommitStatus
	runs               []github.WorkflowRun
	jobs               map[int64][]github.Job
	logs               map[int64]string
	inProgress         int
	required           map[string]github.RequiredChecks
	requiredCalls      []string
	runners            []github.Runner
	runnerStatus       github.RunnerStatus
	prs                map[string]github.CheckRequestRef
	nextPR             int
	closedPRs          []int
	deletedBranches    []string
	updatedRefs        []fakeRefUpdate
	cancelledRuns      []int64
	rerunRuns          []int64
	ensureRequestCalls int
	ensureHook         func(ctx context.Context, req github.CheckRequest) (github.CheckRequestRef, error, bool)
}

var _ github.Client = (*fakeGitHub)(nil)

func newFakeGitHub() *fakeGitHub {
	return &fakeGitHub{
		branches:     make(map[string]string),
		branchErrors: make(map[string]error),
		checks:       make(map[string][]github.CheckRun),
		statuses:     make(map[string][]github.CommitStatus),
		jobs:         make(map[int64][]github.Job),
		logs:         make(map[int64]string),
		required:     make(map[string]github.RequiredChecks),
		prs:          make(map[string]github.CheckRequestRef),
		nextPR:       100,
	}
}

func (f *fakeGitHub) setBranch(branch, head string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.branches == nil {
		f.branches = make(map[string]string)
	}
	f.branches[branch] = head
}

func (f *fakeGitHub) removeBranch(branch string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	delete(f.branches, branch)
}

func (f *fakeGitHub) setBranchError(branch string, err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err == nil {
		delete(f.branchErrors, branch)
		return
	}
	f.branchErrors[branch] = err
}

func (f *fakeGitHub) setBranchHook(hook func(ctx context.Context, branch string) (string, error, bool)) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.branchHook = hook
}

func (f *fakeGitHub) setCompareFn(fn func(base, head string) (github.CommitRelation, error)) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.compareFn = fn
}

func (f *fakeGitHub) CompareCommits(ctx context.Context, base, head string) (github.CommitRelation, error) {
	f.mu.Lock()
	fn := f.compareFn
	f.mu.Unlock()
	if fn != nil {
		return fn(base, head)
	}
	if base == head {
		return github.CommitIdentical, nil
	}
	return github.CommitDiverged, nil
}

func (f *fakeGitHub) setEnsureHook(hook func(ctx context.Context, req github.CheckRequest) (github.CheckRequestRef, error, bool)) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.ensureHook = hook
}

func (f *fakeGitHub) setCheckRuns(sha string, runs ...github.CheckRun) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.checks[sha] = append([]github.CheckRun(nil), runs...)
}

func (f *fakeGitHub) setCommitStatuses(sha string, statuses ...github.CommitStatus) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.statuses[sha] = append([]github.CommitStatus(nil), statuses...)
}

func (f *fakeGitHub) setWorkflowRuns(runs ...github.WorkflowRun) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.runs = append([]github.WorkflowRun(nil), runs...)
}

func (f *fakeGitHub) setJobs(runID int64, jobs ...github.Job) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.jobs[runID] = append([]github.Job(nil), jobs...)
}

func (f *fakeGitHub) setJobLog(jobID int64, text string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.logs[jobID] = text
}

func (f *fakeGitHub) setInProgressJobs(n int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.inProgress = n
}

func (f *fakeGitHub) setRequiredChecks(branch string, checks github.RequiredChecks) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.required[branch] = checks
}

func (f *fakeGitHub) setRunnerStatus(status github.RunnerStatus) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.runnerStatus = status
}

func (f *fakeGitHub) branchHeadCalls() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.branchCalls...)
}

func (f *fakeGitHub) requiredChecksCalls() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.requiredCalls...)
}

func (f *fakeGitHub) totalBranchHeadCalls() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.branchCalls)
}

func (f *fakeGitHub) branchHeadCallCount(branch string) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	count := 0
	for _, call := range f.branchCalls {
		if call == branch {
			count++
		}
	}
	return count
}

func (f *fakeGitHub) closedCheckRequests() []int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]int(nil), f.closedPRs...)
}

func (f *fakeGitHub) deletedBranchCalls() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.deletedBranches...)
}

func (f *fakeGitHub) updatedRefCalls() []fakeRefUpdate {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]fakeRefUpdate(nil), f.updatedRefs...)
}

func (f *fakeGitHub) cancelledRunCalls() []int64 {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]int64(nil), f.cancelledRuns...)
}

func (f *fakeGitHub) rerunCalls() []int64 {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]int64(nil), f.rerunRuns...)
}

func (f *fakeGitHub) ensureCheckRequestCalls() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.ensureRequestCalls
}

func (f *fakeGitHub) openCheckRequest(branch string) (github.CheckRequestRef, bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	ref, ok := f.prs[branch]
	return ref, ok
}

func (f *fakeGitHub) BranchHead(ctx context.Context, branch string) (string, error) {
	f.mu.Lock()
	f.branchCalls = append(f.branchCalls, branch)
	hook := f.branchHook
	configuredErr := f.branchErrors[branch]
	head, ok := f.branches[branch]
	f.mu.Unlock()
	if hook != nil {
		if value, err, handled := hook(ctx, branch); handled {
			return value, err
		}
	}
	if configuredErr != nil {
		return "", configuredErr
	}
	if !ok {
		return "", &github.Error{Kind: github.NotFound, Status: 404, Message: "branch " + branch + " not found"}
	}
	return head, nil
}

func (f *fakeGitHub) CheckRuns(ctx context.Context, sha string, filter github.CheckFilter) ([]github.CheckRun, error) {
	f.mu.Lock()
	runs := append([]github.CheckRun(nil), f.checks[sha]...)
	f.mu.Unlock()
	if len(filter.Checks) == 0 {
		return runs, nil
	}
	filtered := make([]github.CheckRun, 0, len(runs))
	for _, run := range runs {
		for _, want := range filter.Checks {
			if run.Name == want.Context && (want.AppID == 0 || run.AppID == want.AppID) {
				filtered = append(filtered, run)
				break
			}
		}
	}
	return filtered, nil
}

func (f *fakeGitHub) CommitStatuses(ctx context.Context, sha string, contexts []string) ([]github.CommitStatus, error) {
	f.mu.Lock()
	statuses := append([]github.CommitStatus(nil), f.statuses[sha]...)
	f.mu.Unlock()
	if len(contexts) == 0 {
		return statuses, nil
	}
	wanted := make(map[string]bool, len(contexts))
	for _, contextName := range contexts {
		wanted[contextName] = true
	}
	filtered := make([]github.CommitStatus, 0, len(statuses))
	for _, status := range statuses {
		if wanted[status.Context] {
			filtered = append(filtered, status)
		}
	}
	return filtered, nil
}

func (f *fakeGitHub) WorkflowRuns(ctx context.Context, sha string, filter github.RunFilter) ([]github.WorkflowRun, error) {
	f.mu.Lock()
	runs := append([]github.WorkflowRun(nil), f.runs...)
	f.mu.Unlock()
	filtered := make([]github.WorkflowRun, 0, len(runs))
	for _, run := range runs {
		if run.HeadSHA != sha {
			continue
		}
		if len(filter.Events) > 0 && !containsString(filter.Events, run.Event) {
			continue
		}
		if len(filter.CheckSuites) > 0 && !containsInt64(filter.CheckSuites, run.CheckSuiteID) {
			continue
		}
		if len(filter.PullRequests) > 0 && !intersectsInt(run.PullRequests, filter.PullRequests) {
			continue
		}
		filtered = append(filtered, run)
	}
	return filtered, nil
}

func (f *fakeGitHub) WorkflowRun(ctx context.Context, runID int64) (github.WorkflowRun, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, run := range f.runs {
		if run.ID == runID {
			return run, nil
		}
	}
	return github.WorkflowRun{}, &github.Error{Kind: github.NotFound, Status: 404, Message: fmt.Sprintf("run %d not found", runID)}
}

func (f *fakeGitHub) WorkflowRunAttempt(ctx context.Context, runID int64, attempt int) (github.WorkflowRun, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, run := range f.runs {
		if run.ID == runID && run.RunAttempt == attempt {
			return run, nil
		}
	}
	return github.WorkflowRun{}, &github.Error{Kind: github.NotFound, Status: 404, Message: fmt.Sprintf("run %d attempt %d not found", runID, attempt)}
}

func (f *fakeGitHub) RunJobs(ctx context.Context, runID int64) ([]github.Job, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]github.Job(nil), f.jobs[runID]...), nil
}

func (f *fakeGitHub) InProgressJobs(ctx context.Context) (int, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.inProgress, nil
}

func (f *fakeGitHub) JobLog(ctx context.Context, jobID int64, maxBytes int64) (string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	text, ok := f.logs[jobID]
	if !ok {
		return "", &github.Error{Kind: github.NotFound, Status: 410, Message: fmt.Sprintf("log for job %d not found", jobID)}
	}
	if maxBytes > 0 && int64(len(text)) > maxBytes {
		text = text[int64(len(text))-maxBytes:]
	}
	return text, nil
}

func (f *fakeGitHub) RequiredChecks(ctx context.Context, branch string) (github.RequiredChecks, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.requiredCalls = append(f.requiredCalls, branch)
	if checks, ok := f.required[branch]; ok {
		return checks, nil
	}
	return github.RequiredChecks{All: true, Sources: []string{"branch_protection"}}, nil
}

func (f *fakeGitHub) Runners(ctx context.Context, labels []string) (github.RunnerStatus, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.runnerStatus.Total != 0 || len(f.runnerStatus.ByLabel) > 0 {
		return f.runnerStatus, nil
	}
	status := github.RunnerStatus{ByLabel: make(map[string]github.LabelCount)}
	for _, runner := range f.runners {
		if runner.Status != "online" {
			continue
		}
		status.Total++
		for _, label := range runner.Labels {
			if len(labels) > 0 && !containsString(labels, label) {
				continue
			}
			count := status.ByLabel[label]
			count.Online++
			if runner.Busy {
				count.Busy++
			}
			status.ByLabel[label] = count
		}
	}
	return status, nil
}

func (f *fakeGitHub) EnsureCheckRequest(ctx context.Context, req github.CheckRequest) (github.CheckRequestRef, error) {
	f.mu.Lock()
	f.ensureRequestCalls++
	hook := f.ensureHook
	f.mu.Unlock()
	if hook != nil {
		if ref, err, handled := hook(ctx, req); handled {
			return ref, err
		}
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if ref, ok := f.prs[req.HeadBranch]; ok {
		return ref, nil
	}
	f.nextPR++
	ref := github.CheckRequestRef{
		Number:  f.nextPR,
		URL:     fmt.Sprintf("https://example.test/pulls/%d", f.nextPR),
		HeadSHA: req.HeadSHA,
	}
	f.prs[req.HeadBranch] = ref
	return ref, nil
}

func (f *fakeGitHub) CloseCheckRequest(ctx context.Context, number int) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.closedPRs = append(f.closedPRs, number)
	for branch, ref := range f.prs {
		if ref.Number == number {
			delete(f.prs, branch)
		}
	}
	return nil
}

func (f *fakeGitHub) DeleteBranch(ctx context.Context, branch string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.deletedBranches = append(f.deletedBranches, branch)
	delete(f.branches, branch)
	return nil
}

func (f *fakeGitHub) UpdateRef(ctx context.Context, branch, sha string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.updatedRefs = append(f.updatedRefs, fakeRefUpdate{Branch: branch, SHA: sha})
	if f.branches == nil {
		f.branches = make(map[string]string)
	}
	f.branches[branch] = sha
	return nil
}

func (f *fakeGitHub) RerunFailedJobs(ctx context.Context, runID int64) (github.Rerun, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.rerunRuns = append(f.rerunRuns, runID)
	return github.Rerun{RunID: runID}, nil
}

func (f *fakeGitHub) CancelRun(ctx context.Context, runID int64) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.cancelledRuns = append(f.cancelledRuns, runID)
	return nil
}

func containsString(values []string, want string) bool {
	for _, value := range values {
		if value == want {
			return true
		}
	}
	return false
}

func containsInt64(values []int64, want int64) bool {
	for _, value := range values {
		if value == want {
			return true
		}
	}
	return false
}

func intersectsInt(left, right []int) bool {
	for _, a := range left {
		for _, b := range right {
			if a == b {
				return true
			}
		}
	}
	return false
}

type testGitRepo struct {
	t   *testing.T
	dir string
}

func newTestGitRepo(t *testing.T) *testGitRepo {
	t.Helper()
	dir := t.TempDir()
	repo := &testGitRepo{t: t, dir: dir}
	repo.MustRun("init", "-b", "main")
	testkitrepo.DisableAutoMaintenance(t, "git", dir, repo.gitEnv())
	return repo
}

func (r *testGitRepo) Dir() string {
	return r.dir
}

func (r *testGitRepo) gitEnv() []string {
	return append(os.Environ(),
		"GIT_CONFIG_NOSYSTEM=1",
		"GIT_CONFIG_GLOBAL=/dev/null",
		"GIT_TERMINAL_PROMPT=0",
		"GIT_AUTHOR_NAME=Merge Train Test",
		"GIT_AUTHOR_EMAIL=test@example.com",
		"GIT_COMMITTER_NAME=Merge Train Test",
		"GIT_COMMITTER_EMAIL=test@example.com",
		"GIT_AUTHOR_DATE="+supportTestTimeText,
		"GIT_COMMITTER_DATE="+supportTestTimeText,
	)
}

func (r *testGitRepo) gitCommand(args ...string) (string, error) {
	cmd := exec.Command("git", args...)
	cmd.Dir = r.dir
	cmd.Env = r.gitEnv()
	out, err := cmd.CombinedOutput()
	return strings.TrimSpace(string(out)), err
}

func (r *testGitRepo) Run(args ...string) (string, error) {
	return r.gitCommand(args...)
}

func (r *testGitRepo) MustRun(args ...string) string {
	r.t.Helper()
	out, err := r.gitCommand(args...)
	if err != nil {
		r.t.Fatalf("git %s: %v: %s", strings.Join(args, " "), err, out)
	}
	return out
}

func (r *testGitRepo) WriteFile(rel, content string) {
	r.t.Helper()
	path := filepath.Join(r.dir, rel)
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		r.t.Fatalf("creating directory for %s: %v", rel, err)
	}
	if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
		r.t.Fatalf("writing %s: %v", rel, err)
	}
}

func (r *testGitRepo) Commit(message string, files map[string]string) string {
	r.t.Helper()
	names := make([]string, 0, len(files))
	for name := range files {
		names = append(names, name)
	}
	sort.Strings(names)
	for _, name := range names {
		r.WriteFile(name, files[name])
	}
	r.MustRun("add", "-A")
	r.MustRun("commit", "--allow-empty", "-m", message)
	return r.Head()
}

func (r *testGitRepo) Head() string {
	r.t.Helper()
	return r.MustRun("rev-parse", "HEAD")
}

func (r *testGitRepo) RevParse(ref string) string {
	r.t.Helper()
	return r.MustRun("rev-parse", ref)
}

func (r *testGitRepo) CreateBranch(name string) {
	r.t.Helper()
	r.MustRun("checkout", "-b", name)
}

func (r *testGitRepo) CheckoutBranch(name string) {
	r.t.Helper()
	r.MustRun("checkout", name)
}

func (r *testGitRepo) MergeNoFF(branch, message string) (string, error) {
	out, err := r.gitCommand("merge", "--no-ff", "-m", message, branch)
	if err != nil {
		return "", fmt.Errorf("git merge %s: %w: %s", branch, err, out)
	}
	return r.Head(), nil
}
