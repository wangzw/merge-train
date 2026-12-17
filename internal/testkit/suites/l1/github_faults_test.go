package l1

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/wangzw/merge-train/internal/problem"
	"github.com/wangzw/merge-train/internal/testkit"
	"github.com/wangzw/merge-train/internal/train"
)

var ghFaultClockStart = time.Date(2026, 2, 3, 4, 5, 6, 0, time.UTC)

func ghFaultContext(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), testkit.HangTimeout)
	t.Cleanup(cancel)
	return ctx
}

func ghFaultHarness(t *testing.T, opts ...testkit.Option) *testkit.Harness {
	t.Helper()
	return ghFaultHarnessWith(t, nil, opts...)
}

func ghFaultHarnessWith(t *testing.T, beforeStart func(*testkit.Harness), opts ...testkit.Option) *testkit.Harness {
	t.Helper()
	base := []testkit.Option{
		testkit.WithTier(testkit.TierL1),
		testkit.WithRepoFixture("linear"),
		testkit.WithClockStart(ghFaultClockStart),
		testkit.WithTimeout(testkit.HangTimeout),
		testkit.WithConfigOverride("train.poll-interval", 10*time.Minute),
	}
	base = append(base, opts...)
	h := testkit.NewHarness(t, base...)
	if beforeStart != nil {
		beforeStart(h)
	}
	h.Start()
	return h
}

func ghFaultInitTarget(t *testing.T, ctx context.Context, h *testkit.Harness) *train.Service {
	t.Helper()
	svc := h.Service()
	if svc == nil {
		t.Fatal("L1 harness service is nil")
	}
	if err := svc.TickNow(ctx, "main"); err != nil {
		t.Fatalf("initial TickNow(main): %v", err)
	}
	return svc
}

func ghFaultProtectMain(t *testing.T, h *testkit.Harness, base string) {
	t.Helper()
	h.GitHub().SetProtection("main", testkit.RequiredCheck{Context: "unit", AppID: 1})
	ghFaultSeedSuccessCheck(h, base, 10, 100)
}

func ghFaultSeedSuccessCheck(h *testkit.Harness, head string, checkID, suiteID int64) {
	h.GitHub().SetChecks(head, testkit.CheckRun{
		ID:           checkID,
		Name:         "unit",
		AppID:        1,
		Status:       "completed",
		Conclusion:   "success",
		CheckSuiteID: suiteID,
	})
}

func ghFaultSeedFailedRun(t *testing.T, h *testkit.Harness, head string, pr int, checkID, suiteID, runID, jobID int64, testName string, labels ...string) {
	t.Helper()
	if labels == nil {
		labels = []string{}
	}
	h.GitHub().SetChecks(head, testkit.CheckRun{
		ID:           checkID,
		Name:         "unit",
		AppID:        1,
		Status:       "completed",
		Conclusion:   "failure",
		CheckSuiteID: suiteID,
		DetailsURL:   "https://example.test/checks/1",
	})
	h.GitHub().SetWorkflowRuns(testkit.WorkflowRun{
		ID:           runID,
		Name:         "ci",
		Event:        "pull_request",
		Status:       "completed",
		Conclusion:   "failure",
		HeadSHA:      head,
		CheckSuiteID: suiteID,
		RunAttempt:   1,
		URL:          "https://example.test/runs/1",
		PullRequests: []int{pr},
	})
	h.GitHub().SetJobs(runID, testkit.Job{
		ID:         jobID,
		RunID:      runID,
		Name:       "unit",
		Status:     "completed",
		Conclusion: "failure",
		Labels:     labels,
		URL:        "https://example.test/jobs/1",
	})
	h.GitHub().SetJobLog(jobID, "    --- FAIL: "+testName+" (0.00s)\n")
}

func ghFaultSubmitSegment(t *testing.T, ctx context.Context, h *testkit.Harness, svc *train.Service, session, branch, base string) (int64, string) {
	t.Helper()
	worktree := h.Repo().Worktree(session)
	head := worktree.Commit(branch, map[string]string{"src/app.txt": session + "\n"})
	worktree.Push(branch)
	resp, err := svc.Submit(ctx, train.SubmitRequest{
		Target:      "main",
		Branch:      branch,
		Head:        head,
		Base:        base,
		Tag:         session,
		RequestedBy: "dev",
	})
	if err != nil {
		t.Fatalf("Submit(%s): %v", branch, err)
	}
	if resp.State != "accepted" {
		t.Fatalf("Submit(%s) state = %q, want accepted", branch, resp.State)
	}
	return resp.SegmentID, head
}

func ghFaultStartChecking(t *testing.T, ctx context.Context, h *testkit.Harness, svc *train.Service, segID int64) int {
	t.Helper()
	if err := svc.TickNow(ctx, "main"); err != nil {
		t.Fatalf("TickNow starting check: %v", err)
	}
	h.WaitIdle()
	var pr sql.NullInt64
	if err := h.ReadOnlyDB().QueryRow("SELECT check_pr FROM segments WHERE id = ?", segID).Scan(&pr); err != nil {
		t.Fatalf("reading check_pr for segment %d: %v", segID, err)
	}
	if !pr.Valid || pr.Int64 <= 0 {
		t.Fatalf("segment %d has no check_pr after starting check", segID)
	}
	return int(pr.Int64)
}

func ghFaultSetupCheckingSegment(t *testing.T, ctx context.Context, h *testkit.Harness, session, branch string) (*train.Service, string, int64, string, int) {
	t.Helper()
	svc := ghFaultInitTarget(t, ctx, h)
	base := h.Repo().Head("main")
	ghFaultProtectMain(t, h, base)
	segID, head := ghFaultSubmitSegment(t, ctx, h, svc, session, branch, base)
	pr := ghFaultStartChecking(t, ctx, h, svc, segID)
	return svc, base, segID, head, pr
}

func ghFaultStatus(t *testing.T, ctx context.Context, svc *train.Service) train.StatusResponse {
	t.Helper()
	status, err := svc.Status(ctx, train.StatusRequest{Target: "main"})
	if err != nil {
		t.Fatalf("Status(main): %v", err)
	}
	return status
}

func ghFaultOpenSegment(t *testing.T, status train.StatusResponse, id int64) train.SegmentStatus {
	t.Helper()
	for _, segment := range status.Segments {
		if segment.SegmentID == id {
			return segment
		}
	}
	t.Fatalf("segment %d not found in status: %+v", id, status.Segments)
	return train.SegmentStatus{}
}

func ghFaultEvents(t *testing.T, ctx context.Context, svc *train.Service) []testkit.Event {
	t.Helper()
	resp, err := svc.Events(ctx, train.EventsRequest{Target: "main", Since: "0"})
	if err != nil {
		t.Fatalf("Events(main): %v", err)
	}
	raw, err := json.Marshal(resp.Events)
	if err != nil {
		t.Fatalf("encoding events: %v", err)
	}
	var events []testkit.Event
	if err := json.Unmarshal(raw, &events); err != nil {
		t.Fatalf("decoding events: %v", err)
	}
	return events
}

func ghFaultEventCount(events []testkit.Event, typ string) int {
	count := 0
	for _, event := range events {
		if event.Type == typ {
			count++
		}
	}
	return count
}

func ghFaultRequireProblem(t *testing.T, err error, status int, code string) *problem.Error {
	t.Helper()
	if err == nil {
		t.Fatalf("error = nil, want problem %s/%d", code, status)
	}
	var perr *problem.Error
	if !errors.As(err, &perr) || perr == nil {
		t.Fatalf("error = %T %v, want *problem.Error %s/%d", err, err, code, status)
	}
	wantType := problem.ProblemTypePrefix + code
	if perr.Status != status || perr.Type != wantType {
		t.Fatalf("problem = status %d type %q, want status %d type %q", perr.Status, perr.Type, status, wantType)
	}
	return perr
}

func ghFaultRequests(f *testkit.FakeGitHub, match func(testkit.Request) bool) []testkit.Request {
	out := []testkit.Request{}
	for _, request := range f.Requests() {
		if match(request) {
			out = append(out, request)
		}
	}
	return out
}

func ghFaultCountRequests(f *testkit.FakeGitHub, match func(testkit.Request) bool) int {
	return len(ghFaultRequests(f, match))
}

func ghFaultSegmentState(t *testing.T, h *testkit.Harness, id int64) string {
	t.Helper()
	var state string
	if err := h.ReadOnlyDB().QueryRow("SELECT state FROM segments WHERE id = ?", id).Scan(&state); err != nil {
		t.Fatalf("reading state of segment %d: %v", id, err)
	}
	return state
}

func ghFaultTargetHead(t *testing.T, h *testkit.Harness) string {
	t.Helper()
	var head string
	if err := h.ReadOnlyDB().QueryRow("SELECT target_head FROM targets WHERE target = ?", "main").Scan(&head); err != nil {
		t.Fatalf("reading target head: %v", err)
	}
	return head
}

type ghFaultActionRow struct {
	ID     int64
	Kind   string
	Status string
	Result string
}

func ghFaultActionRows(t *testing.T, h *testkit.Harness) []ghFaultActionRow {
	t.Helper()
	rows, err := h.ReadOnlyDB().Query("SELECT id, kind, status, result FROM actions ORDER BY id ASC")
	if err != nil {
		t.Fatalf("querying actions: %v", err)
	}
	defer func() { _ = rows.Close() }()
	var out []ghFaultActionRow
	for rows.Next() {
		var row ghFaultActionRow
		if err := rows.Scan(&row.ID, &row.Kind, &row.Status, &row.Result); err != nil {
			t.Fatalf("scanning actions: %v", err)
		}
		out = append(out, row)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("iterating actions: %v", err)
	}
	return out
}

func ghFaultActionsByKind(rows []ghFaultActionRow, kind string) []ghFaultActionRow {
	out := []ghFaultActionRow{}
	for _, row := range rows {
		if row.Kind == kind {
			out = append(out, row)
		}
	}
	return out
}

func ghFaultPendingActions(rows []ghFaultActionRow) []ghFaultActionRow {
	out := []ghFaultActionRow{}
	for _, row := range rows {
		if row.Status == "pending" {
			out = append(out, row)
		}
	}
	return out
}

func ghFaultAdvanceUntilDone(t *testing.T, h *testkit.Harness, done <-chan error, step time.Duration) error {
	t.Helper()
	var result error
	finished := false
	h.Eventually(testkit.HangTimeout, func() bool {
		h.Clock().Advance(step)
		select {
		case result = <-done:
			finished = true
			return true
		default:
			return false
		}
	})
	if !finished {
		t.Fatal("operation did not finish")
	}
	return result
}

func ghFaultWaitSignal(t *testing.T, signal <-chan struct{}, what string) {
	t.Helper()
	select {
	case <-signal:
	case <-time.After(testkit.HangTimeout):
		t.Fatalf("timed out waiting for %s", what)
	}
}

func ghFaultTableDump(t *testing.T, h *testkit.Harness, query string) string {
	t.Helper()
	rows, err := h.ReadOnlyDB().Query(query)
	if err != nil {
		t.Fatalf("querying %q: %v", query, err)
	}
	defer func() { _ = rows.Close() }()
	columns, err := rows.Columns()
	if err != nil {
		t.Fatalf("reading columns of %q: %v", query, err)
	}
	var out strings.Builder
	out.WriteString(strings.Join(columns, "|"))
	out.WriteByte('\n')
	for rows.Next() {
		values := make([]any, len(columns))
		targets := make([]any, len(columns))
		for i := range values {
			targets[i] = &values[i]
		}
		if err := rows.Scan(targets...); err != nil {
			t.Fatalf("scanning %q: %v", query, err)
		}
		for i, value := range values {
			if i > 0 {
				out.WriteByte('|')
			}
			fmt.Fprintf(&out, "%v", value)
		}
		out.WriteByte('\n')
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("iterating %q: %v", query, err)
	}
	return out.String()
}

type ghFaultStateSnapshot struct {
	SegmentState   string
	TargetHead     string
	NextBase       string
	Events         string
	Runs           string
	CheckRuns      string
	Actions        string
	PendingActions int
}

func ghFaultSnapshot(t *testing.T, h *testkit.Harness, segID int64) ghFaultStateSnapshot {
	t.Helper()
	var targetHead, nextBase string
	if err := h.ReadOnlyDB().QueryRow("SELECT target_head, next_base FROM targets WHERE target = ?", "main").Scan(&targetHead, &nextBase); err != nil {
		t.Fatalf("reading main target heads: %v", err)
	}
	return ghFaultStateSnapshot{
		SegmentState:   ghFaultSegmentState(t, h, segID),
		TargetHead:     targetHead,
		NextBase:       nextBase,
		Events:         ghFaultTableDump(t, h, "SELECT * FROM events ORDER BY id ASC"),
		Runs:           ghFaultTableDump(t, h, "SELECT * FROM runs ORDER BY id ASC"),
		CheckRuns:      ghFaultTableDump(t, h, "SELECT * FROM check_runs ORDER BY id ASC"),
		Actions:        ghFaultTableDump(t, h, "SELECT * FROM actions ORDER BY id ASC"),
		PendingActions: len(ghFaultPendingActions(ghFaultActionRows(t, h))),
	}
}

func ghFaultRequireSnapshot(t *testing.T, h *testkit.Harness, segID int64, want ghFaultStateSnapshot, when string) {
	t.Helper()
	got := ghFaultSnapshot(t, h, segID)
	if got != want {
		t.Fatalf("state changed %s:\ngot:  %+v\nwant: %+v", when, got, want)
	}
}

func ghFaultRowCount(t *testing.T, h *testkit.Harness, table string) int {
	t.Helper()
	var count int
	if err := h.ReadOnlyDB().QueryRow("SELECT COUNT(*) FROM " + table).Scan(&count); err != nil {
		t.Fatalf("counting %s rows: %v", table, err)
	}
	return count
}

// TestGitHubFaults5xxRetainsAndResumes checks repeated 5xx responses keep a checking segment intact and a later tick lands it.
func TestGitHubFaults5xxRetainsAndResumes(t *testing.T) {
	ctx := ghFaultContext(t)
	h := ghFaultHarness(t)
	svc, base, segID, head, _ := ghFaultSetupCheckingSegment(t, ctx, h, "session-a", "train/main/seg1")
	ghFaultSeedSuccessCheck(h, head, 20, 200)

	checkRunsPath := "/repos/example/project/commits/" + head + "/check-runs"
	isCheckRun := func(req testkit.Request) bool {
		return req.Method == http.MethodGet && req.Path == checkRunsPath
	}
	h.GitHub().Inject(testkit.Fault{
		Endpoint: "GET " + checkRunsPath,
		Status:   http.StatusServiceUnavailable,
		Body:     `{"message":"service unavailable"}`,
		Times:    3,
	})

	done := make(chan error, 1)
	go func() { done <- svc.TickNow(ctx, "main") }()
	if err := ghFaultAdvanceUntilDone(t, h, done, 250*time.Millisecond); err != nil {
		t.Fatalf("TickNow during transient 5xx = %v, want nil", err)
	}
	if state := ghFaultSegmentState(t, h, segID); state != "checking" {
		t.Fatalf("segment state during 5xx = %q, want checking", state)
	}
	if got := ghFaultTargetHead(t, h); got != base {
		t.Fatalf("target head during 5xx = %q, want %q", got, base)
	}
	status := ghFaultStatus(t, ctx, svc)
	segment := ghFaultOpenSegment(t, status, segID)
	if segment.State != "checking" || segment.Failure != nil {
		t.Fatalf("segment during 5xx = %+v, want checking without failure", segment)
	}
	events := ghFaultEvents(t, ctx, svc)
	if got := ghFaultEventCount(events, "segment_passed"); got != 0 {
		t.Fatalf("segment_passed events during 5xx = %d, want 0", got)
	}
	if got := ghFaultEventCount(events, "segment_failed"); got != 0 {
		t.Fatalf("segment_failed events during 5xx = %d, want 0", got)
	}
	failed := ghFaultRequests(h.GitHub(), isCheckRun)
	if len(failed) != 3 {
		t.Fatalf("check-runs requests during 5xx = %d, want 3", len(failed))
	}
	for i, request := range failed {
		if request.Status != http.StatusServiceUnavailable {
			t.Fatalf("check-runs request %d status = %d, want 503", i+1, request.Status)
		}
	}

	h.Clock().Advance(10 * time.Second)
	if err := svc.TickNow(ctx, "main"); err != nil {
		t.Fatalf("recovery TickNow(main): %v", err)
	}
	h.WaitIdle()
	testkit.RequireSegmentState(t, h, int(segID), "landed")
	status = ghFaultStatus(t, ctx, svc)
	if status.TargetHead != head || status.NextBase != head {
		t.Fatalf("status after recovery = target_head %q next_base %q, want %q", status.TargetHead, status.NextBase, head)
	}
	allCheckRuns := ghFaultRequests(h.GitHub(), isCheckRun)
	if len(allCheckRuns) < 4 {
		t.Fatalf("total check-runs requests = %d, want at least 4", len(allCheckRuns))
	}
	for i := 0; i < 3; i++ {
		if allCheckRuns[i].Status != http.StatusServiceUnavailable {
			t.Fatalf("check-runs request %d status = %d, want 503", i+1, allCheckRuns[i].Status)
		}
	}
	if status := allCheckRuns[3].Status; status != http.StatusOK && status != http.StatusNotModified {
		t.Fatalf("recovered check-runs request status = %d, want 200 or 304", status)
	}
	for i, request := range allCheckRuns[4:] {
		if request.Status != http.StatusOK && request.Status != http.StatusNotModified {
			t.Fatalf("post-recovery check-runs request %d status = %d, want 200 or 304", i+5, request.Status)
		}
	}
	landUpdates := ghFaultRequests(h.GitHub(), func(req testkit.Request) bool {
		return req.Method == http.MethodPatch && req.Path == "/repos/example/project/git/refs/heads/main"
	})
	if len(landUpdates) != 1 || landUpdates[0].Status != http.StatusOK {
		t.Fatalf("landing PATCH requests = %+v, want one 200", landUpdates)
	}
	events = ghFaultEvents(t, ctx, svc)
	if got := ghFaultEventCount(events, "segment_passed"); got != 1 {
		t.Fatalf("segment_passed events after recovery = %d, want 1", got)
	}
	if got := ghFaultEventCount(events, "segment_landed"); got != 1 {
		t.Fatalf("segment_landed events after recovery = %d, want 1", got)
	}
}

// TestGitHubFaults429RateLimitRecoversToFailure checks a 429 with rate-limit headers maps to 503 rate-limited, preserves state and resumes to failure evidence after advancing the clock.
func TestGitHubFaults429RateLimitRecoversToFailure(t *testing.T) {
	ctx := ghFaultContext(t)
	h := ghFaultHarness(t)
	svc, base, segID, head, pr := ghFaultSetupCheckingSegment(t, ctx, h, "session-a", "train/main/seg1")
	ghFaultSeedFailedRun(t, h, head, pr, 20, 200, 900, 9001, "TestWidget")

	branchPath := "/repos/example/project/git/ref/heads/main"
	isBranch := func(req testkit.Request) bool {
		return req.Method == http.MethodGet && req.Path == branchPath
	}
	before := len(h.GitHub().Requests())
	h.GitHub().Inject(testkit.Fault{
		Endpoint: "GET " + branchPath,
		Status:   http.StatusTooManyRequests,
		Body:     `{"message":"slow down"}`,
		Headers: map[string]string{
			"Retry-After":           "7",
			"X-RateLimit-Limit":     "5000",
			"X-RateLimit-Remaining": "4000",
			"X-RateLimit-Reset":     "1770000000",
		},
		Times: 1,
	})

	_, err := svc.Sync(ctx, train.SyncRequest{Target: "main"})
	perr := ghFaultRequireProblem(t, err, http.StatusServiceUnavailable, "rate-limited")
	if got := perr.Headers["Retry-After"]; got != "7" {
		t.Fatalf("rate-limited Retry-After header = %q, want 7", got)
	}
	if got := ghFaultSegmentState(t, h, segID); got != "checking" {
		t.Fatalf("segment state after 429 = %q, want checking", got)
	}
	if got := ghFaultTargetHead(t, h); got != base {
		t.Fatalf("target head after 429 = %q, want %q", got, base)
	}
	status := ghFaultStatus(t, ctx, svc)
	segment := ghFaultOpenSegment(t, status, segID)
	if segment.State != "checking" || segment.Failure != nil {
		t.Fatalf("segment after 429 = %+v, want checking without failure", segment)
	}
	events := ghFaultEvents(t, ctx, svc)
	if got := ghFaultEventCount(events, "segment_failed"); got != 0 {
		t.Fatalf("segment_failed events after 429 = %d, want 0", got)
	}
	requests := ghFaultRequests(h.GitHub(), isBranch)
	newRequests := requests[len(requests)-1:]
	if len(h.GitHub().Requests())-before != 1 || len(newRequests) != 1 || newRequests[0].Status != http.StatusTooManyRequests {
		t.Fatalf("requests during 429 = %d (last %+v), want one 429 BranchHead", len(h.GitHub().Requests())-before, newRequests)
	}

	h.Clock().Advance(7 * time.Second)
	resp, err := svc.Sync(ctx, train.SyncRequest{Target: "main"})
	if err != nil {
		t.Fatalf("Sync after rate limit reset: %v", err)
	}
	if resp.Cursor == 0 {
		t.Fatalf("Sync after rate limit reset cursor = 0, want non-zero")
	}
	h.WaitIdle()
	testkit.RequireSegmentState(t, h, int(segID), "failed")
	status = ghFaultStatus(t, ctx, svc)
	segment = ghFaultOpenSegment(t, status, segID)
	if segment.State != "failed" || segment.Failure == nil {
		t.Fatalf("segment after recovery = %+v, want failed with evidence", segment)
	}
	if len(segment.Failure.Checks) != 1 {
		t.Fatalf("failure checks = %+v, want one check", segment.Failure.Checks)
	}
	check := segment.Failure.Checks[0]
	if check.Check != "unit" || check.Source != "check_run" || check.Conclusion == nil || *check.Conclusion != "failure" {
		t.Fatalf("failure check = %+v, want unit check_run failure", check)
	}
	if check.Job == nil || *check.Job != "unit" {
		t.Fatalf("failure job = %v, want unit", check.Job)
	}
	if len(check.Tests) != 1 || check.Tests[0] != "TestWidget" {
		t.Fatalf("failure tests = %+v, want [TestWidget]", check.Tests)
	}
	events = ghFaultEvents(t, ctx, svc)
	if got := ghFaultEventCount(events, "segment_failed"); got != 1 {
		t.Fatalf("segment_failed events after recovery = %d, want 1", got)
	}
	if got := ghFaultTargetHead(t, h); got != base {
		t.Fatalf("target head after recovery = %q, want %q", got, base)
	}
	checkRunRequests := ghFaultRequests(h.GitHub(), func(req testkit.Request) bool {
		return req.Method == http.MethodGet && req.Path == "/repos/example/project/commits/"+head+"/check-runs"
	})
	if len(checkRunRequests) == 0 || checkRunRequests[len(checkRunRequests)-1].Status != http.StatusOK {
		t.Fatalf("recovered check-runs requests = %+v, want a 200", checkRunRequests)
	}
}

// TestGitHubFaultsTimeoutRetainsAndResumes checks a delayed segment check poll makes Sync time out, preserves state and resumes failure handling once.
func TestGitHubFaultsTimeoutRetainsAndResumes(t *testing.T) {
	ctx := ghFaultContext(t)
	h := ghFaultHarness(t)
	svc, base, segID, head, pr := ghFaultSetupCheckingSegment(t, ctx, h, "session-a", "train/main/seg1")

	const (
		inProgressSuite = int64(200)
		inProgressRun   = int64(900)
		inProgressCheck = int64(20)
		inProgressJob   = int64(9001)
	)
	h.GitHub().SetChecks(head, testkit.CheckRun{
		ID: inProgressCheck, Name: "unit", AppID: 1, Status: "in_progress", CheckSuiteID: inProgressSuite,
	})
	h.GitHub().SetWorkflowRuns(testkit.WorkflowRun{
		ID: inProgressRun, Name: "ci", Event: "pull_request", Status: "in_progress",
		HeadSHA: head, CheckSuiteID: inProgressSuite, RunAttempt: 1,
		URL: "https://example.test/runs/900", PullRequests: []int{pr},
	})
	h.GitHub().SetJobs(inProgressRun, testkit.Job{
		ID: inProgressJob, RunID: inProgressRun, Name: "unit", Status: "in_progress",
	})
	if err := svc.TickNow(ctx, "main"); err != nil {
		t.Fatalf("TickNow recording in-progress run: %v", err)
	}
	h.WaitIdle()
	testkit.RequireSegmentState(t, h, int(segID), "checking")
	if got := ghFaultSegmentState(t, h, segID); got != "checking" {
		t.Fatalf("segment state after in-progress poll = %q, want checking", got)
	}
	if got := ghFaultRowCount(t, h, "runs"); got != 1 {
		t.Fatalf("runs rows after in-progress poll = %d, want 1", got)
	}
	if got := ghFaultRowCount(t, h, "check_runs"); got != 1 {
		t.Fatalf("check_runs rows after in-progress poll = %d, want 1", got)
	}

	h.GitHub().SetChecks(head, testkit.CheckRun{
		ID: inProgressCheck, Name: "unit", AppID: 1, Status: "completed", Conclusion: "failure",
		CheckSuiteID: inProgressSuite, DetailsURL: "https://example.test/checks/20",
	})
	h.GitHub().SetWorkflowRuns(testkit.WorkflowRun{
		ID: inProgressRun, Name: "ci", Event: "pull_request", Status: "completed", Conclusion: "failure",
		HeadSHA: head, CheckSuiteID: inProgressSuite, RunAttempt: 1,
		URL: "https://example.test/runs/900", PullRequests: []int{pr},
	})
	h.GitHub().SetJobs(inProgressRun, testkit.Job{
		ID: inProgressJob, RunID: inProgressRun, Name: "unit", Status: "completed",
		Conclusion: "failure", URL: "https://example.test/jobs/9001",
	})
	h.GitHub().SetJobLog(inProgressJob, "    --- FAIL: TestWidget (0.00s)\n")

	before := ghFaultSnapshot(t, h, segID)
	checkRunsPath := "/repos/example/project/commits/" + head + "/check-runs"
	isCheckRun := func(req testkit.Request) bool {
		return req.Method == http.MethodGet && req.Path == checkRunsPath
	}
	beforeCheckRuns := ghFaultCountRequests(h.GitHub(), isCheckRun)

	entered := make(chan struct{})
	gate := make(chan struct{})
	var enterOnce, gateOnce sync.Once
	releaseGate := func() { gateOnce.Do(func() { close(gate) }) }
	t.Cleanup(releaseGate)
	h.GitHub().KillOn("GET "+checkRunsPath, func() {
		enterOnce.Do(func() { close(entered) })
		<-gate
	})

	type syncOutcome struct {
		resp train.SyncResponse
		err  error
	}
	syncDone := make(chan syncOutcome, 1)
	go func() {
		resp, err := svc.Sync(ctx, train.SyncRequest{Target: "main"})
		syncDone <- syncOutcome{resp: resp, err: err}
	}()
	ghFaultWaitSignal(t, entered, "segment check polling request")
	h.Clock().Advance(30 * time.Second)
	var outcome syncOutcome
	select {
	case outcome = <-syncDone:
	case <-time.After(testkit.HangTimeout):
		t.Fatal("Sync did not return after the reconciliation timeout")
	}
	perr := ghFaultRequireProblem(t, outcome.err, http.StatusGatewayTimeout, "timeout")
	if !strings.Contains(perr.Detail, "did not finish") {
		t.Fatalf("timeout detail = %q, want unfinished reconciliation", perr.Detail)
	}

	releaseGate()
	h.WaitIdle()
	h.Eventually(testkit.HangTimeout, func() bool {
		requests := ghFaultRequests(h.GitHub(), isCheckRun)
		if len(requests) <= beforeCheckRuns {
			return false
		}
		status := requests[beforeCheckRuns].Status
		return status == http.StatusOK || status == http.StatusNotModified
	})
	ghFaultRequireSnapshot(t, h, segID, before, "after timed out segment check poll")
	if got := ghFaultCountRequests(h.GitHub(), isCheckRun); got != beforeCheckRuns+1 {
		t.Fatalf("check-runs requests during timeout = %d, want %d", got, beforeCheckRuns+1)
	}

	if err := svc.TickNow(ctx, "main"); err != nil {
		t.Fatalf("recovery TickNow(main): %v", err)
	}
	h.WaitIdle()
	testkit.RequireSegmentState(t, h, int(segID), "failed")
	status := ghFaultStatus(t, ctx, svc)
	segment := ghFaultOpenSegment(t, status, segID)
	if segment.State != "failed" || segment.Failure == nil || len(segment.Failure.Checks) != 1 {
		t.Fatalf("segment after timeout recovery = %+v, want failed with one failure check", segment)
	}
	check := segment.Failure.Checks[0]
	if check.Check != "unit" || check.Source != "check_run" || check.Conclusion == nil || *check.Conclusion != "failure" {
		t.Fatalf("failure check after timeout recovery = %+v, want unit check_run failure", check)
	}
	if check.Job == nil || *check.Job != "unit" {
		t.Fatalf("failure job after timeout recovery = %v, want unit", check.Job)
	}
	if len(check.Tests) != 1 || check.Tests[0] != "TestWidget" {
		t.Fatalf("failure tests after timeout recovery = %+v, want [TestWidget]", check.Tests)
	}
	if got := ghFaultTargetHead(t, h); got != base {
		t.Fatalf("target head after timeout recovery = %q, want %q", got, base)
	}
	events := ghFaultEvents(t, ctx, svc)
	if got := ghFaultEventCount(events, "segment_failed"); got != 1 {
		t.Fatalf("segment_failed events after timeout recovery = %d, want 1", got)
	}
	if got := ghFaultRowCount(t, h, "runs"); got != 1 {
		t.Fatalf("runs rows after timeout recovery = %d, want 1", got)
	}
	if got := ghFaultRowCount(t, h, "check_runs"); got != 1 {
		t.Fatalf("check_runs rows after timeout recovery = %d, want 1", got)
	}
	checkRunsRequests := ghFaultRequests(h.GitHub(), isCheckRun)
	if len(checkRunsRequests) != beforeCheckRuns+2 {
		t.Fatalf("check-runs requests after recovery = %d, want %d", len(checkRunsRequests), beforeCheckRuns+2)
	}
	lastStatus := checkRunsRequests[len(checkRunsRequests)-1].Status
	if lastStatus != http.StatusOK && lastStatus != http.StatusNotModified {
		t.Fatalf("recovered check-runs request status = %d, want 200 or 304", lastStatus)
	}

	afterRecovery := ghFaultSnapshot(t, h, segID)
	if err := svc.TickNow(ctx, "main"); err != nil {
		t.Fatalf("second post-recovery TickNow(main): %v", err)
	}
	h.WaitIdle()
	ghFaultRequireSnapshot(t, h, segID, afterRecovery, "after recovery settled")
	if got := ghFaultCountRequests(h.GitHub(), isCheckRun); got != beforeCheckRuns+2 {
		t.Fatalf("check-runs requests after settled tick = %d, want %d", got, beforeCheckRuns+2)
	}
}

// TestGitHubFaultsRequiredChecksRunnersAndRerun checks fake required checks, runner capacity and rerun results are read and applied without resending an unknown rerun.
func TestGitHubFaultsRequiredChecksRunnersAndRerun(t *testing.T) {
	ctx := ghFaultContext(t)
	h := ghFaultHarnessWith(t, func(h *testkit.Harness) {
		h.GitHub().SetRunners(testkit.Runner{
			ID:     1,
			Name:   "linux-1",
			Status: "online",
			Busy:   false,
			Labels: []string{"self-hosted", "linux"},
		})
	}, testkit.WithConfigOverride("train.self-hosted-labels", []string{"linux"}))
	svc := ghFaultInitTarget(t, ctx, h)
	base := h.Repo().Head("main")
	ghFaultProtectMain(t, h, base)

	runnerRequests := ghFaultRequests(h.GitHub(), func(req testkit.Request) bool {
		return req.Method == http.MethodGet && req.Path == "/repos/example/project/actions/runners"
	})
	if len(runnerRequests) == 0 || runnerRequests[0].Status != http.StatusOK {
		t.Fatalf("runner requests = %+v, want at least one 200", runnerRequests)
	}
	status := ghFaultStatus(t, ctx, svc)
	linux, ok := status.Resources["linux"]
	if !ok || linux.Online == nil || *linux.Online != 1 || linux.Busy == nil || *linux.Busy != 0 || linux.Available == nil || *linux.Available != 1 {
		t.Fatalf("linux resources = %+v (present %v), want online 1 busy 0 available 1", linux, ok)
	}

	segID, head := ghFaultSubmitSegment(t, ctx, h, svc, "session-a", "train/main/seg1", base)
	pr := ghFaultStartChecking(t, ctx, h, svc, segID)
	ghFaultSeedFailedRun(t, h, head, pr, 20, 200, 900, 9001, "TestWidget", "linux")

	if err := svc.TickNow(ctx, "main"); err != nil {
		t.Fatalf("TickNow polling failed check: %v", err)
	}
	h.WaitIdle()
	testkit.RequireSegmentState(t, h, int(segID), "failed")
	status = ghFaultStatus(t, ctx, svc)
	segment := ghFaultOpenSegment(t, status, segID)
	if segment.Failure == nil || len(segment.Failure.Checks) != 1 {
		t.Fatalf("failure evidence = %+v, want one failed check", segment.Failure)
	}
	check := segment.Failure.Checks[0]
	if check.Check != "unit" || check.Job == nil || *check.Job != "unit" || len(check.Tests) != 1 || check.Tests[0] != "TestWidget" {
		t.Fatalf("failure check = %+v, want unit/unit/[TestWidget]", check)
	}
	protected := ghFaultRequests(h.GitHub(), func(req testkit.Request) bool {
		return req.Method == http.MethodGet && req.Path == "/repos/example/project/branches/main/protection"
	})
	seenProtectedOK := false
	for _, request := range protected {
		if request.Status == http.StatusOK || request.Status == http.StatusNotModified {
			seenProtectedOK = true
		}
	}
	if !seenProtectedOK {
		t.Fatalf("protection requests = %+v, want a 200 or 304", protected)
	}
	ruleset := ghFaultRequests(h.GitHub(), func(req testkit.Request) bool {
		return req.Method == http.MethodGet && req.Path == "/repos/example/project/rules/branches/main"
	})
	if len(ruleset) == 0 {
		t.Fatal("no ruleset request recorded")
	}
	jobs := ghFaultRequests(h.GitHub(), func(req testkit.Request) bool {
		return req.Method == http.MethodGet && req.Path == "/repos/example/project/actions/runs/900/jobs"
	})
	if len(jobs) == 0 || jobs[0].Status != http.StatusOK {
		t.Fatalf("job requests = %+v, want a 200", jobs)
	}
	filtered := ghFaultRequests(h.GitHub(), func(req testkit.Request) bool {
		return req.Method == http.MethodGet && req.Path == "/repos/example/project/commits/"+head+"/check-runs" &&
			req.Query.Get("check_name") == "unit" && req.Query.Get("app_id") == "1" && req.Query.Get("filter") == "latest"
	})
	if len(filtered) == 0 {
		t.Fatal("no required check-run request with check_name, app_id and filter=latest")
	}

	rerunPath := "/repos/example/project/actions/runs/900/rerun-failed-jobs"
	h.GitHub().Inject(testkit.Fault{
		Endpoint:      "POST " + rerunPath,
		Status:        http.StatusInternalServerError,
		Body:          `{"message":"response lost"}`,
		ApplyThenFail: true,
		Times:         1,
	})
	resp, err := svc.Retry(ctx, train.RetryRequest{ID: segID, RequestedBy: "ops"})
	if err != nil {
		t.Fatalf("Retry: %v", err)
	}
	if resp.State != "checking" {
		t.Fatalf("Retry state = %q, want checking", resp.State)
	}
	h.Eventually(testkit.HangTimeout, func() bool {
		h.Clock().Advance(250 * time.Millisecond)
		rows := ghFaultActionsByKind(ghFaultActionRows(t, h), "rerun_failed_jobs")
		return len(rows) == 1 && rows[0].Status == "done"
	})
	h.WaitIdle()
	if state := ghFaultSegmentState(t, h, segID); state != "checking" {
		t.Fatalf("segment state after retry = %q, want checking", state)
	}
	rerunRows := ghFaultActionsByKind(ghFaultActionRows(t, h), "rerun_failed_jobs")
	if len(rerunRows) != 1 || rerunRows[0].Status != "done" {
		t.Fatalf("rerun actions = %+v, want one done", rerunRows)
	}
	var result struct {
		RunID   int64 `json:"run_id"`
		Attempt int   `json:"attempt"`
	}
	if err := json.Unmarshal([]byte(rerunRows[0].Result), &result); err != nil {
		t.Fatalf("decoding rerun action result %q: %v", rerunRows[0].Result, err)
	}
	if result.RunID != 900 || result.Attempt != 2 {
		t.Fatalf("rerun action result = %+v, want run 900 attempt 2", result)
	}
	rerunRequests := ghFaultRequests(h.GitHub(), func(req testkit.Request) bool {
		return req.Method == http.MethodPost && req.Path == rerunPath
	})
	if len(rerunRequests) != 1 || rerunRequests[0].Status != http.StatusInternalServerError {
		t.Fatalf("rerun requests = %+v, want one 500", rerunRequests)
	}
	runReads := ghFaultRequests(h.GitHub(), func(req testkit.Request) bool {
		return req.Method == http.MethodGet && req.Path == "/repos/example/project/actions/runs/900"
	})
	if len(runReads) == 0 {
		t.Fatal("rerun reconciliation did not read attempt from fake workflow run")
	}
	if runReads[0].Seq < rerunRequests[0].Seq {
		t.Fatalf("run read seq %d before rerun request seq %d", runReads[0].Seq, rerunRequests[0].Seq)
	}

	h.Clock().Advance(2 * time.Second)
	h.WaitIdle()
	rerunRequests = ghFaultRequests(h.GitHub(), func(req testkit.Request) bool {
		return req.Method == http.MethodPost && req.Path == rerunPath
	})
	if len(rerunRequests) != 1 {
		t.Fatalf("rerun requests after idle cycles = %d, want 1 (no resend)", len(rerunRequests))
	}
	if faults := h.GitHub().UnconsumedFaults(); len(faults) != 0 {
		t.Fatalf("unconsumed faults = %+v, want none", faults)
	}
}
