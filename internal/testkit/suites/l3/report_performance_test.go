package l3

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/url"
	"reflect"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/merge-train/internal/testkit"
	"github.com/wangzw/merge-train/internal/testkit/mcp"
)

const (
	l3rpPollInterval  = 10 * time.Minute
	l3rpTimeout       = testkit.HangTimeout
	l3rpGitHubToken   = "l3-report-token"
	l3rpRequestedBy   = "report-operator"
	l3rpWatchToken    = "l3-report-watch-token"
	l3rpReportRunTime = 120 * time.Second
)

var (
	l3rpCheckOrder      = []string{"alpha", "beta", "zeta"}
	l3rpCheckDurations  = map[string]time.Duration{"alpha": 60 * time.Second, "beta": 60 * time.Second, "zeta": 90 * time.Second}
	l3rpCheckSuites     = map[string]int64{"alpha": 101, "beta": 102, "zeta": 101}
	l3rpCheckIDOffsets  = map[string]int64{"alpha": 1, "beta": 21, "zeta": 2}
	l3rpFailureActions  = []string{"retry", "accept", "cancel", "timeout", "superseded", "urgent_insert", "target_changed", "branch_changed", "target_missing"}
	l3rpGitHubMethods   = []string{"BranchHead", "CheckRuns", "CommitStatuses", "WorkflowRuns", "WorkflowRun", "RunJobs", "InProgressJobs", "JobLog", "RequiredChecks", "Runners", "CompareCommits", "EnsureCheckRequest", "CloseCheckRequest", "DeleteBranch", "UpdateRef", "RerunFailedJobs", "CancelRun"}
	l3rpProcessHists    = []string{"merge_train_operation_duration_seconds", "merge_train_events_wait_seconds", "merge_train_github_request_duration_seconds", "merge_train_tick_duration_seconds"}
	l3rpLongBounds      = []float64{5, 15, 30, 60, 120, 300, 600, 1200, 1800, 3600, 7200}
	l3rpShortBounds     = []float64{1, 5, 15, 30, 60, 120, 300, 600, 1800}
	l3rpBreakageBounds  = []float64{60, 300, 600, 1800, 3600, 14400, 86400}
	l3rpOperationBounds = []float64{0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30}
	l3rpWaitBounds      = []float64{0.1, 0.5, 1, 2.5, 5, 10, 20, 30}
	l3rpTickBounds      = []float64{0.001, 0.005, 0.01, 0.05, 0.1, 0.5, 1, 5}
)

type l3rpTimeline struct {
	fakeStart time.Time
	since     time.Time
}

type l3rpSubmitResponse struct {
	SegmentID      int64   `json:"segment_id"`
	State          string  `json:"state"`
	Position       int     `json:"position"`
	VoidedSegments []int64 `json:"voided_segments"`
	Cursor         int64   `json:"cursor"`
}

type l3rpReport struct {
	Target        string                `json:"target"`
	From          time.Time             `json:"from"`
	To            time.Time             `json:"to"`
	Landed        []l3rpReportLanded    `json:"landed"`
	Voided        []l3rpReportVoided    `json:"voided"`
	Checks        l3rpReportChecks      `json:"checks"`
	Rates         l3rpReportRates       `json:"rates"`
	Breakages     []json.RawMessage     `json:"breakages"`
	Retries       int                   `json:"retries"`
	UrgentInserts int                   `json:"urgent_inserts"`
	Performance   l3rpReportPerformance `json:"performance"`
	HasMore       l3rpReportHasMore     `json:"has_more"`
}

type l3rpReportLanded struct {
	SegmentID       int64     `json:"segment_id"`
	Tag             string    `json:"tag"`
	Base            string    `json:"base"`
	Head            string    `json:"head"`
	LandedAt        time.Time `json:"landed_at"`
	DurationSeconds int64     `json:"duration_seconds"`
}

type l3rpReportVoided struct {
	SegmentID    int64     `json:"segment_id"`
	Tag          string    `json:"tag"`
	Reason       string    `json:"reason"`
	ReasonDetail string    `json:"reason_detail"`
	VoidedAt     time.Time `json:"voided_at"`
}

type l3rpReportChecks struct {
	Runs             int   `json:"runs"`
	Passed           int   `json:"passed"`
	Failed           int   `json:"failed"`
	MedianRunSeconds int64 `json:"median_run_seconds"`
}

type l3rpReportRates struct {
	FirstPass               *float64 `json:"first_pass"`
	FirstPassNumerator      int64    `json:"first_pass_numerator"`
	FirstPassDenominator    int64    `json:"first_pass_denominator"`
	MedianTimeToLandSeconds int64    `json:"median_time_to_land_seconds"`
}

type l3rpReportPerformance struct {
	Histograms []l3rpReportHistogram `json:"histograms"`
	Jobs       []l3rpReportJob       `json:"jobs"`
}

type l3rpReportHistogram struct {
	Name       string            `json:"name"`
	Labels     map[string]string `json:"labels"`
	Bounds     []float64         `json:"bounds"`
	Counts     []uint64          `json:"counts"`
	SumSeconds float64           `json:"sum_seconds"`
	Count      int64             `json:"count"`
	P50Seconds float64           `json:"p50_seconds"`
	P90Seconds float64           `json:"p90_seconds"`
	P99Seconds float64           `json:"p99_seconds"`
}

type l3rpReportJob struct {
	Name          string `json:"name"`
	Runs          int    `json:"runs"`
	Passed        int    `json:"passed"`
	Failed        int    `json:"failed"`
	MedianSeconds int64  `json:"median_seconds"`
	P90Seconds    int64  `json:"p90_seconds"`
}

type l3rpReportHasMore struct {
	Landed    bool `json:"landed"`
	Voided    bool `json:"voided"`
	Breakages bool `json:"breakages"`
}

type l3rpSegmentRow struct {
	ID              int64
	Tag             string
	Kind            string
	Branch          string
	Base            string
	Head            string
	State           string
	AcceptedAt      time.Time
	Ended           time.Time
	HasEnded        bool
	AcceptedFailure bool
	AcceptReason    string
}

type l3rpRunRow struct {
	ID          int64
	SegmentID   int64
	GitHubRunID int64
	RunAttempt  int
	Started     time.Time
	Ended       time.Time
	HasStarted  bool
	HasEnded    bool
	Verdict     string
	Conclusion  string
}

type l3rpCheckRunRow struct {
	ID           int64
	SegmentID    int64
	CheckRunID   int64
	Name         string
	Conclusion   string
	State        string
	Started      time.Time
	Completed    time.Time
	HasStarted   bool
	HasCompleted bool
}

type l3rpEventRow struct {
	ID      int64
	Type    string
	At      time.Time
	Payload map[string]any
}

type l3rpPromSample struct {
	Name   string
	Labels map[string]string
	Value  float64
}

type l3rpHistAgg struct {
	count uint64
	sum   float64
}

type l3rpHistExpectation struct {
	name   string
	labels map[string]string
	bounds []float64
}

type l3rpResponse struct {
	Status int
	Header http.Header
	Body   []byte
}

// TestReportPerformance exercises train.report metrics, observe.metrics buckets, long-poll accounting, MCP export and restart reset for a real serve process.
func TestReportPerformance(t *testing.T) {
	anchor := time.Now().UTC().Truncate(time.Second)
	timeline := l3rpTimeline{
		fakeStart: anchor.Add(-10 * time.Minute),
		since:     anchor.Add(-40 * time.Minute),
	}
	h := testkit.NewHarness(t,
		testkit.WithTier(testkit.TierL3),
		testkit.WithRepoFixture("linear"),
		testkit.WithClockStart(timeline.fakeStart),
		testkit.WithGitHubToken(l3rpGitHubToken),
		testkit.WithTimeout(l3rpTimeout),
		testkit.WithConfigOverride("train.poll-interval", l3rpPollInterval),
		testkit.WithConfigOverride("train.failure-timeout", 10*time.Minute),
	)
	h.GitHub().SetProtection("main", l3rpRequiredChecks()...)
	base0 := h.Repo().Head("main")
	h.GitHub().SetChecks(base0, l3rpChecks(base0, 9000, timeline.fakeStart, "success")...)

	h.Start()
	h.WaitIdle()

	// Segment A: first attempt fails on two workflow runs, retry reruns both, second attempt lands.
	worktreeA := h.Repo().Worktree("report-session-a")
	branchA := "train/main/report-a"
	headA := worktreeA.Commit(branchA, map[string]string{"src/report-a.txt": "a\n"})
	worktreeA.Push(branchA)
	submitA := l3rpSubmit(t, h, map[string]any{
		"target": "main", "branch": branchA, "head": headA, "base": base0,
		"tag": "report-a", "requested_by": l3rpRequestedBy,
	})
	if submitA.State != "accepted" || submitA.SegmentID == 0 {
		t.Fatalf("submit A = %+v, want accepted segment", submitA)
	}
	h.WaitIdle()
	prA := l3rpCheckPR(t, h, submitA.SegmentID)
	l3rpSeedSegment(t, h, timeline, headA, prA, 1000, 901, 1, true)
	h.WaitIdle()
	testkit.RequireSegmentState(t, h, int(submitA.SegmentID), "failed")

	retryResp := l3rpDo(t, h, http.MethodPost, fmt.Sprintf("/api/v1/trains/segments/%d/retry", submitA.SegmentID),
		l3rpJSONBody(t, map[string]any{"requested_by": l3rpRequestedBy}))
	if retryResp.Status < 200 || retryResp.Status >= 300 {
		t.Fatalf("retry A status = %d body=%s", retryResp.Status, retryResp.Body)
	}
	var retryBody struct {
		State  string `json:"state"`
		Cursor int64  `json:"cursor"`
	}
	l3rpDecode(t, retryResp.Body, &retryBody)
	if retryBody.State != "checking" || retryBody.Cursor <= 0 {
		t.Fatalf("retry A response = %+v, want checking with cursor", retryBody)
	}
	l3rpWaitPendingZero(t, h)
	l3rpAssertReruns(t, h, []int64{901, 902})
	l3rpSeedSegment(t, h, timeline, headA, prA, 1000, 901, 2, false)
	h.WaitIdle()
	testkit.RequireSegmentState(t, h, int(submitA.SegmentID), "landed")

	// Segment B: a first-pass segment that lands.
	worktreeB := h.Repo().Worktree("report-session-b")
	branchB := "train/main/report-b"
	headB := worktreeB.Commit(branchB, map[string]string{"src/report-b.txt": "b\n"})
	worktreeB.Push(branchB)
	submitB := l3rpSubmit(t, h, map[string]any{
		"target": "main", "branch": branchB, "head": headB, "base": headA,
		"tag": "report-b", "requested_by": l3rpRequestedBy,
	})
	h.WaitIdle()
	prB := l3rpCheckPR(t, h, submitB.SegmentID)
	l3rpSeedSegment(t, h, timeline, headB, prB, 2000, 903, 1, false)
	h.WaitIdle()
	testkit.RequireSegmentState(t, h, int(submitB.SegmentID), "landed")

	// Segment C: an urgent insert that lands.
	worktreeC := h.Repo().Worktree("report-session-c")
	branchC := "train/main/report-c"
	headC := worktreeC.Commit(branchC, map[string]string{"src/report-c.txt": "c\n"})
	worktreeC.Push(branchC)
	submitC := l3rpSubmit(t, h, map[string]any{
		"target": "main", "branch": branchC, "head": headC, "base": headB,
		"tag": "report-c", "requested_by": l3rpRequestedBy,
		"mode": "urgent", "reason": "report performance urgent insert",
	})
	if len(submitC.VoidedSegments) != 0 {
		t.Fatalf("urgent submit voided = %v, want none", submitC.VoidedSegments)
	}
	h.WaitIdle()
	prC := l3rpCheckPR(t, h, submitC.SegmentID)
	l3rpSeedSegment(t, h, timeline, headC, prC, 3000, 905, 1, false)
	h.WaitIdle()
	testkit.RequireSegmentState(t, h, int(submitC.SegmentID), "landed")

	// Segments D and E: two queued segments cancelled together for voided history.
	worktreeDE := h.Repo().Worktree("report-session-de")
	branchD := "train/main/report-d"
	branchE := "train/main/report-e"
	headD := worktreeDE.Commit(branchD, map[string]string{"src/report-d.txt": "d\n"})
	worktreeDE.Push(branchD)
	headE := worktreeDE.Commit(branchE, map[string]string{"src/report-e.txt": "e\n"})
	worktreeDE.Push(branchE)
	submitD := l3rpSubmit(t, h, map[string]any{
		"target": "main", "branch": branchD, "head": headD, "base": headC,
		"tag": "report-d", "requested_by": l3rpRequestedBy,
	})
	h.WaitIdle()
	submitE := l3rpSubmit(t, h, map[string]any{
		"target": "main", "branch": branchE, "head": headE, "base": headD,
		"tag": "report-e", "requested_by": l3rpRequestedBy,
	})
	h.WaitIdle()
	cancelBody := l3rpDo(t, h, http.MethodPost, fmt.Sprintf("/api/v1/trains/segments/%d/cancel", submitD.SegmentID),
		l3rpJSONBody(t, map[string]any{"reason": "report performance cancel", "requested_by": l3rpRequestedBy}))
	if cancelBody.Status < 200 || cancelBody.Status >= 300 {
		t.Fatalf("cancel D status = %d body=%s", cancelBody.Status, cancelBody.Body)
	}
	var cancelResp struct {
		VoidedSegments []int64 `json:"voided_segments"`
	}
	l3rpDecode(t, cancelBody.Body, &cancelResp)
	if len(cancelResp.VoidedSegments) != 2 || cancelResp.VoidedSegments[0] != submitD.SegmentID || cancelResp.VoidedSegments[1] != submitE.SegmentID {
		t.Fatalf("cancel voided = %v, want [%d %d]", cancelResp.VoidedSegments, submitD.SegmentID, submitE.SegmentID)
	}
	h.WaitIdle()
	testkit.RequireSegmentState(t, h, int(submitD.SegmentID), "voided")
	testkit.RequireSegmentState(t, h, int(submitE.SegmentID), "voided")

	segments := l3rpReadSegments(t, h)
	runs := l3rpReadRuns(t, h)
	checkRuns := l3rpReadCheckRuns(t, h)
	events := l3rpReadEvents(t, h)

	since := timeline.since.Format(time.RFC3339Nano)
	fullReport, fullBody := l3rpFetchReport(t, h, since, "")
	l3rpAssertFullReport(t, fullReport, segments, runs, checkRuns, events, timeline, map[int64][2]string{
		submitA.SegmentID: {base0, headA},
		submitB.SegmentID: {headA, headB},
		submitC.SegmentID: {headB, headC},
	})

	limitOne, _ := l3rpFetchReport(t, h, since, "1")
	l3rpAssertLimits(t, fullReport, limitOne, 1)
	limitTwo, _ := l3rpFetchReport(t, h, since, "2")
	l3rpAssertLimits(t, fullReport, limitTwo, 2)

	l3rpAssertMCPReportAndWatch(t, h, fullBody, since)

	statusResp := l3rpDo(t, h, http.MethodGet, "/api/v1/trains/main/status", nil)
	if statusResp.Status != http.StatusOK {
		t.Fatalf("train.status status = %d body=%s", statusResp.Status, statusResp.Body)
	}
	var statusBody struct {
		Cursor int64 `json:"cursor"`
	}
	l3rpDecode(t, statusResp.Body, &statusBody)
	if statusBody.Cursor <= 0 {
		t.Fatalf("train.status cursor = %d, want positive", statusBody.Cursor)
	}
	eventsStart := time.Now()
	eventsResp := l3rpDo(t, h, http.MethodGet,
		fmt.Sprintf("/api/v1/trains/main/events?since=%d&wait=2", statusBody.Cursor), nil)
	eventsElapsed := time.Since(eventsStart)
	if eventsResp.Status != http.StatusOK {
		t.Fatalf("train.events status = %d body=%s", eventsResp.Status, eventsResp.Body)
	}
	l3rpAssertEmptyEventsPage(t, eventsResp.Body, statusBody.Cursor)
	if eventsElapsed < 1500*time.Millisecond {
		t.Fatalf("train.events wait=2 elapsed = %s, want at least 1.5s", eventsElapsed)
	}

	viewResp := l3rpDo(t, h, http.MethodGet, "/api/v1/observe/trains/main", nil)
	if viewResp.Status != http.StatusOK {
		t.Fatalf("observe.train status = %d body=%s", viewResp.Status, viewResp.Body)
	}
	var viewBody struct {
		Cursor int64 `json:"cursor"`
	}
	l3rpDecode(t, viewResp.Body, &viewBody)
	if viewBody.Cursor <= 0 {
		t.Fatalf("observe.train cursor = %d, want positive", viewBody.Cursor)
	}
	changesStart := time.Now()
	changesResp := l3rpDo(t, h, http.MethodGet,
		fmt.Sprintf("/api/v1/observe/trains/main/changes?cursor=%d&wait=1", viewBody.Cursor), nil)
	changesElapsed := time.Since(changesStart)
	if changesResp.Status != http.StatusOK {
		t.Fatalf("observe.changes status = %d body=%s", changesResp.Status, changesResp.Body)
	}
	l3rpAssertEmptyEventsPage(t, changesResp.Body, viewBody.Cursor)
	if changesElapsed < 800*time.Millisecond {
		t.Fatalf("observe.changes wait=1 elapsed = %s, want at least 0.8s", changesElapsed)
	}

	expectedChecks := l3rpExpectedChecks(runs, fullReport.From, fullReport.To)
	expectedCheckRunHist := l3rpExpectedCheckRunHist(runs, fullReport.From, fullReport.To)
	expectedCheckHist := l3rpExpectedCheckHist(checkRuns, fullReport.From, fullReport.To)

	metricsResp := l3rpDo(t, h, http.MethodGet, "/api/v1/observe/metrics", nil)
	if metricsResp.Status != http.StatusOK {
		t.Fatalf("observe.metrics status = %d body=%s", metricsResp.Status, metricsResp.Body)
	}
	if ct := metricsResp.Header.Get("Content-Type"); !strings.Contains(ct, "text/plain") {
		t.Fatalf("observe.metrics content-type = %q, want text/plain", ct)
	}
	prom := l3rpParseMetrics(t, metricsResp.Body)
	l3rpAssertPrometheus(t, prom, fullReport, expectedChecks, expectedCheckRunHist, expectedCheckHist)

	beforeTotals := map[string]float64{}
	for _, family := range l3rpProcessHists {
		total := l3rpFamilyCount(prom, family)
		if total <= 0 {
			t.Fatalf("pre-restart process histogram %s count = %v, want > 0", family, total)
		}
		beforeTotals[family] = total
	}
	beforeReportTotal := l3rpFamilyCount(prom, "merge_train_check_run_duration_seconds")
	if beforeReportTotal <= 0 {
		t.Fatalf("pre-restart report histogram total = %v, want > 0", beforeReportTotal)
	}
	fakeRequestsBefore := len(h.GitHub().Requests())

	h.Restart()
	afterResp := l3rpDo(t, h, http.MethodGet, "/api/v1/observe/metrics", nil)
	if afterResp.Status != http.StatusOK {
		t.Fatalf("observe.metrics after restart status = %d body=%s", afterResp.Status, afterResp.Body)
	}
	afterProm := l3rpParseMetrics(t, afterResp.Body)
	for _, family := range l3rpProcessHists {
		total := l3rpFamilyCount(afterProm, family)
		if family == "merge_train_github_request_duration_seconds" {
			postRestartRequests := len(h.GitHub().Requests()) - fakeRequestsBefore
			if total != float64(postRestartRequests) {
				t.Fatalf("github request histogram after restart count = %v, want %d post-restart requests", total, postRestartRequests)
			}
			if total >= beforeTotals[family] {
				t.Fatalf("github request histogram after restart = %v, want below pre-restart %v", total, beforeTotals[family])
			}
			continue
		}
		if total != 0 {
			t.Fatalf("process histogram %s after restart count = %v, want 0", family, total)
		}
	}
	if got := l3rpFamilyCount(afterProm, "merge_train_check_run_duration_seconds"); got != beforeReportTotal {
		t.Fatalf("report histogram total after restart = %v, want unchanged %v", got, beforeReportTotal)
	}
	l3rpAssertGaugeValue(t, afterProm, "merge_train_landed_30d", map[string]string{"target": "main"}, 3)
	l3rpAssertGaugeValue(t, afterProm, "merge_train_retries_30d", map[string]string{"target": "main"}, 1)
	l3rpAssertGaugeValue(t, afterProm, "merge_train_urgent_inserts_30d", map[string]string{"target": "main"}, 1)

	restartedReport, restartedBody := l3rpFetchReport(t, h, since, "")
	l3rpCompareReportBodies(t, fullBody, restartedBody, "pre-restart report vs post-restart report")
	if restartedReport.Target != "main" || len(restartedReport.Landed) != 3 || len(restartedReport.Voided) != 2 {
		t.Fatalf("post-restart report history = target %q landed %d voided %d, want main/3/2",
			restartedReport.Target, len(restartedReport.Landed), len(restartedReport.Voided))
	}

	var freshProm []l3rpPromSample
	h.Eventually(testkit.HangTimeout, func() bool {
		resp := l3rpDo(t, h, http.MethodGet, "/api/v1/observe/metrics", nil)
		if resp.Status != http.StatusOK {
			return false
		}
		freshProm = l3rpParseMetrics(t, resp.Body)
		count, _, ok := l3rpHistogramCountSum(freshProm, "merge_train_operation_duration_seconds", map[string]string{
			"operation": "train.report",
			"status":    "200",
		})
		return ok && count == 1
	})
	if got := l3rpFamilyCount(freshProm, "merge_train_events_wait_seconds"); got != 0 {
		t.Fatalf("events wait histogram after restart report = %v, want 0", got)
	}
	if got := l3rpFamilyCount(freshProm, "merge_train_tick_duration_seconds"); got != 0 {
		t.Fatalf("tick histogram after restart report = %v, want 0", got)
	}
	postRestartRequests := len(h.GitHub().Requests()) - fakeRequestsBefore
	if got := l3rpFamilyCount(freshProm, "merge_train_github_request_duration_seconds"); got != float64(postRestartRequests) {
		t.Fatalf("github request histogram after restart report = %v, want %d", got, postRestartRequests)
	}
	if got := l3rpFamilyCount(freshProm, "merge_train_check_run_duration_seconds"); got != beforeReportTotal {
		t.Fatalf("report histogram after restart report = %v, want %v", got, beforeReportTotal)
	}
}

func l3rpRequiredChecks() []testkit.RequiredCheck {
	return []testkit.RequiredCheck{
		{Context: "alpha", AppID: 1},
		{Context: "beta", AppID: 1},
		{Context: "zeta", AppID: 1},
	}
}

func l3rpChecks(head string, checkBase int64, started time.Time, conclusion string) []testkit.CheckRun {
	checks := make([]testkit.CheckRun, 0, len(l3rpCheckOrder))
	for _, name := range l3rpCheckOrder {
		checks = append(checks, testkit.CheckRun{
			ID:           checkBase + l3rpCheckIDOffsets[name],
			Name:         name,
			AppID:        1,
			Status:       "completed",
			Conclusion:   conclusion,
			CheckSuiteID: l3rpCheckSuites[name],
			HeadSHA:      head,
			StartedAt:    started,
			CompletedAt:  started.Add(l3rpCheckDurations[name]),
		})
	}
	return checks
}

func l3rpSeedSegment(t *testing.T, h *testkit.Harness, timeline l3rpTimeline, head string, pr, checkBase, runBase, attempt int, failed bool) {
	t.Helper()
	conclusion := "success"
	if failed {
		conclusion = "failure"
	}
	checks := make([]testkit.CheckRun, 0, len(l3rpCheckOrder))
	for _, name := range l3rpCheckOrder {
		checks = append(checks, testkit.CheckRun{
			ID:           int64(checkBase) + l3rpCheckIDOffsets[name],
			Name:         name,
			AppID:        1,
			Status:       "completed",
			Conclusion:   conclusion,
			CheckSuiteID: l3rpCheckSuites[name],
			StartedAt:    timeline.fakeStart,
			CompletedAt:  timeline.fakeStart.Add(l3rpCheckDurations[name]),
			DetailsURL:   "https://example.test/checks/" + name,
		})
	}
	h.GitHub().SetChecks(head, checks...)

	suiteIDs := []int64{101, 102}
	runIDs := []int64{int64(runBase), int64(runBase + 1)}
	runs := make([]testkit.WorkflowRun, 0, len(runIDs))
	for i, suiteID := range suiteIDs {
		runs = append(runs, testkit.WorkflowRun{
			ID:           runIDs[i],
			Name:         "ci",
			Event:        "pull_request",
			Status:       "completed",
			Conclusion:   conclusion,
			HeadSHA:      head,
			CheckSuiteID: suiteID,
			RunAttempt:   attempt,
			StartedAt:    timeline.fakeStart,
			UpdatedAt:    timeline.fakeStart.Add(l3rpReportRunTime),
			URL:          fmt.Sprintf("https://example.test/runs/%d", runIDs[i]),
			PullRequests: []int{pr},
		})
	}
	h.GitHub().SetWorkflowRuns(runs...)

	for runIndex, suiteID := range suiteIDs {
		names := make([]string, 0, len(l3rpCheckOrder))
		for _, name := range l3rpCheckOrder {
			if l3rpCheckSuites[name] == suiteID {
				names = append(names, name)
			}
		}
		jobs := make([]testkit.Job, 0, len(names))
		for jobIndex, name := range names {
			jobID := int64(runBase)*10 + int64(runIndex*10) + int64(jobIndex+1)
			jobs = append(jobs, testkit.Job{
				ID:         jobID,
				RunID:      runIDs[runIndex],
				Name:       name,
				Status:     "completed",
				Conclusion: conclusion,
				Labels:     []string{},
				URL:        fmt.Sprintf("https://example.test/jobs/%d", jobID),
			})
			if failed {
				h.GitHub().SetJobLog(jobID, fmt.Sprintf("--- FAIL: Test%sCheck (0.00s)\n", strings.ToUpper(name[:1])+name[1:]))
			}
		}
		h.GitHub().SetJobs(runIDs[runIndex], jobs...)
	}
}

func l3rpSubmit(t *testing.T, h *testkit.Harness, payload map[string]any) l3rpSubmitResponse {
	t.Helper()
	resp := l3rpDo(t, h, http.MethodPost, "/api/v1/trains/submit", l3rpJSONBody(t, payload))
	if resp.Status < 200 || resp.Status >= 300 {
		t.Fatalf("submit %v status = %d body=%s", payload["branch"], resp.Status, resp.Body)
	}
	var out l3rpSubmitResponse
	l3rpDecode(t, resp.Body, &out)
	if out.SegmentID <= 0 {
		t.Fatalf("submit response = %+v, want segment_id", out)
	}
	return out
}

func l3rpCheckPR(t *testing.T, h *testkit.Harness, segmentID int64) int {
	t.Helper()
	var pr sql.NullInt64
	if err := h.ReadOnlyDB().QueryRow("SELECT check_pr FROM segments WHERE id = ?", segmentID).Scan(&pr); err != nil {
		t.Fatalf("reading check_pr for segment %d: %v", segmentID, err)
	}
	if !pr.Valid || pr.Int64 <= 0 {
		t.Fatalf("segment %d check_pr = %+v, want positive", segmentID, pr)
	}
	return int(pr.Int64)
}

func l3rpWaitPendingZero(t *testing.T, h *testkit.Harness) {
	t.Helper()
	var pending int64
	h.Eventually(testkit.HangTimeout, func() bool {
		if err := h.ReadOnlyDB().QueryRow("SELECT COUNT(*) FROM actions WHERE status = 'pending'").Scan(&pending); err != nil {
			return false
		}
		return pending == 0
	})
	if pending != 0 {
		t.Fatalf("pending actions = %d, want 0", pending)
	}
}

func l3rpAssertReruns(t *testing.T, h *testkit.Harness, want []int64) {
	t.Helper()
	seen := map[int64]int{}
	for _, req := range h.GitHub().Requests() {
		if req.Method != http.MethodPost || !strings.HasSuffix(req.Path, "/rerun-failed-jobs") {
			continue
		}
		parts := strings.Split(req.Path, "/")
		if len(parts) < 2 {
			t.Fatalf("unexpected rerun path %q", req.Path)
		}
		runID, err := strconv.ParseInt(parts[len(parts)-2], 10, 64)
		if err != nil {
			t.Fatalf("parsing run id from %q: %v", req.Path, err)
		}
		if req.Status != http.StatusCreated {
			t.Fatalf("rerun request %s status = %d, want 201", req.Path, req.Status)
		}
		seen[runID]++
	}
	if len(seen) != len(want) {
		t.Fatalf("rerun run ids = %v, want %v", seen, want)
	}
	for _, runID := range want {
		if seen[runID] != 1 {
			t.Fatalf("rerun requests for run %d = %d, want 1", runID, seen[runID])
		}
	}
	var actionCount int
	if err := h.ReadOnlyDB().QueryRow("SELECT COUNT(*) FROM actions WHERE kind = 'rerun_failed_jobs' AND status = 'done'").Scan(&actionCount); err != nil {
		t.Fatalf("counting rerun actions: %v", err)
	}
	if actionCount != len(want) {
		t.Fatalf("done rerun_failed_jobs actions = %d, want %d", actionCount, len(want))
	}
}

func l3rpAssertFullReport(t *testing.T, report l3rpReport, segments []l3rpSegmentRow, runs []l3rpRunRow, checkRuns []l3rpCheckRunRow, events []l3rpEventRow, timeline l3rpTimeline, landingRange map[int64][2]string) {
	t.Helper()
	if report.Target != "main" {
		t.Fatalf("report target = %q, want main", report.Target)
	}
	if !report.From.Equal(timeline.since.UTC()) {
		t.Fatalf("report from = %s, want %s", report.From, timeline.since)
	}
	if report.To.Before(report.From) || time.Since(report.To) > 5*time.Minute {
		t.Fatalf("report to = %s, from = %s, want recent window", report.To, report.From)
	}

	expectedLanded := l3rpExpectedLanded(segments, report.From, report.To)
	if len(report.Landed) != len(expectedLanded) || len(report.Landed) != 3 {
		t.Fatalf("report landed = %d, want %d (3)", len(report.Landed), len(expectedLanded))
	}
	if len(report.Voided) != 2 {
		t.Fatalf("report voided = %d, want 2", len(report.Voided))
	}
	if len(report.Breakages) != 0 {
		t.Fatalf("report breakages = %d, want 0", len(report.Breakages))
	}
	if report.HasMore.Landed || report.HasMore.Voided || report.HasMore.Breakages {
		t.Fatalf("report has_more = %+v, want all false", report.HasMore)
	}
	for i, got := range report.Landed {
		want := expectedLanded[i]
		if got.SegmentID != want.SegmentID || got.Tag != want.Tag || got.Base != want.Base || got.Head != want.Head ||
			!got.LandedAt.Equal(want.LandedAt) || got.DurationSeconds != want.DurationSeconds {
			t.Fatalf("landed[%d] = %+v, want %+v", i, got, want)
		}
		if got.DurationSeconds < 0 {
			t.Fatalf("landed[%d] duration = %d, want non-negative", i, got.DurationSeconds)
		}
		if rng, ok := landingRange[got.SegmentID]; ok && (got.Base != rng[0] || got.Head != rng[1]) {
			t.Fatalf("landed segment %d base/head = %s/%s, want %s/%s", got.SegmentID, got.Base, got.Head, rng[0], rng[1])
		}
	}

	expectedVoided := l3rpExpectedVoided(events, segments, report.From, report.To)
	if len(expectedVoided) != len(report.Voided) {
		t.Fatalf("report voided = %d, expected %d from events", len(report.Voided), len(expectedVoided))
	}
	for i, got := range report.Voided {
		want := expectedVoided[i]
		if got.SegmentID != want.SegmentID || got.Tag != want.Tag || got.Reason != want.Reason ||
			got.ReasonDetail != want.ReasonDetail || !got.VoidedAt.Equal(want.VoidedAt) {
			t.Fatalf("voided[%d] = %+v, want %+v", i, got, want)
		}
	}
	if report.Voided[0].Reason != "superseded" || report.Voided[1].Reason != "cancelled" {
		t.Fatalf("voided reasons = %q,%q, want superseded,cancelled", report.Voided[0].Reason, report.Voided[1].Reason)
	}

	expectedChecks := l3rpExpectedChecks(runs, report.From, report.To)
	if report.Checks != expectedChecks {
		t.Fatalf("report checks = %+v, want %+v", report.Checks, expectedChecks)
	}
	if expectedChecks.Runs != 8 || expectedChecks.Passed != 6 || expectedChecks.Failed != 2 {
		t.Fatalf("derived checks = %+v, want runs 8 passed 6 failed 2", expectedChecks)
	}

	retryEvents := l3rpEventsByType(events, "segment_retry_requested")
	if len(retryEvents) != 1 {
		t.Fatalf("segment_retry_requested events = %d, want 1", len(retryEvents))
	}
	retryRuns := l3rpPayloadInt64Slice(t, retryEvents[0].Payload, "run_ids")
	sort.Slice(retryRuns, func(i, j int) bool { return retryRuns[i] < retryRuns[j] })
	if !reflect.DeepEqual(retryRuns, []int64{901, 902}) {
		t.Fatalf("segment_retry_requested run_ids = %v, want [901 902]", retryRuns)
	}
	if got := l3rpPayloadString(t, retryEvents[0].Payload, "requested_by"); got != l3rpRequestedBy {
		t.Fatalf("segment_retry_requested requested_by = %q, want %q", got, l3rpRequestedBy)
	}
	if report.Retries != len(retryEvents) || report.Retries != 1 {
		t.Fatalf("report retries = %d, want %d", report.Retries, len(retryEvents))
	}

	urgentAccepted := 0
	for _, ev := range l3rpEventsByType(events, "segment_accepted") {
		if !l3rpInWindow(ev.At, report.From, report.To) {
			continue
		}
		if l3rpPayloadString(t, ev.Payload, "kind") == "urgent" {
			urgentAccepted++
		}
	}
	if urgentAccepted != 1 || report.UrgentInserts != 1 {
		t.Fatalf("urgent accepted events = %d, report urgent_inserts = %d, want 1/1", urgentAccepted, report.UrgentInserts)
	}

	expectedNum, expectedDen := l3rpExpectedFirstPass(expectedLanded, segments, runs, events)
	if report.Rates.FirstPassDenominator != expectedDen || report.Rates.FirstPassNumerator != expectedNum {
		t.Fatalf("rates = %+v, want numerator %d denominator %d", report.Rates, expectedNum, expectedDen)
	}
	if expectedNum != 2 || expectedDen != 3 {
		t.Fatalf("derived first_pass = %d/%d, want 2/3", expectedNum, expectedDen)
	}
	if report.Rates.FirstPass == nil {
		t.Fatalf("report rates.first_pass is absent, want %v", float64(expectedNum)/float64(expectedDen))
	}
	wantRatio := float64(expectedNum) / float64(expectedDen)
	if math.Abs(*report.Rates.FirstPass-wantRatio) > 1e-9 {
		t.Fatalf("rates.first_pass = %v, want %v", *report.Rates.FirstPass, wantRatio)
	}
	var durations []int64
	for _, item := range expectedLanded {
		durations = append(durations, item.DurationSeconds)
	}
	if wantMedian := l3rpMedianIntSeconds(durations); report.Rates.MedianTimeToLandSeconds != wantMedian {
		t.Fatalf("rates.median_time_to_land_seconds = %d, want %d", report.Rates.MedianTimeToLandSeconds, wantMedian)
	}

	l3rpAssertHistograms(t, report.Performance.Histograms, segments, runs, checkRuns, events, retryEvents, report.From, report.To)
	l3rpAssertJobs(t, report.Performance.Jobs, checkRuns, report.From, report.To)
}

func l3rpAssertLimits(t *testing.T, full, limited l3rpReport, limit int) {
	t.Helper()
	if len(limited.Landed) != min(len(full.Landed), limit) {
		t.Fatalf("limit=%d landed len = %d, want %d", limit, len(limited.Landed), min(len(full.Landed), limit))
	}
	if len(limited.Voided) != min(len(full.Voided), limit) {
		t.Fatalf("limit=%d voided len = %d, want %d", limit, len(limited.Voided), min(len(full.Voided), limit))
	}
	if limited.HasMore.Landed != (len(full.Landed) > limit) {
		t.Fatalf("limit=%d has_more.landed = %v, want %v", limit, limited.HasMore.Landed, len(full.Landed) > limit)
	}
	if limited.HasMore.Voided != (len(full.Voided) > limit) {
		t.Fatalf("limit=%d has_more.voided = %v, want %v", limit, limited.HasMore.Voided, len(full.Voided) > limit)
	}
	if limited.HasMore.Breakages {
		t.Fatalf("limit=%d has_more.breakages = true, want false", limit)
	}
	for i := range limited.Landed {
		if limited.Landed[i] != full.Landed[i] {
			t.Fatalf("limit=%d landed[%d] = %+v, want %+v", limit, i, limited.Landed[i], full.Landed[i])
		}
	}
	for i := range limited.Voided {
		if limited.Voided[i] != full.Voided[i] {
			t.Fatalf("limit=%d voided[%d] = %+v, want %+v", limit, i, limited.Voided[i], full.Voided[i])
		}
	}
	if limited.Checks != full.Checks || limited.Retries != full.Retries || limited.UrgentInserts != full.UrgentInserts {
		t.Fatalf("limit=%d aggregates changed: checks %+v vs %+v, retries %d vs %d, urgent %d vs %d",
			limit, limited.Checks, full.Checks, limited.Retries, full.Retries, limited.UrgentInserts, full.UrgentInserts)
	}
	if !reflect.DeepEqual(limited.Rates, full.Rates) {
		t.Fatalf("limit=%d rates = %+v, want %+v", limit, limited.Rates, full.Rates)
	}
	if !reflect.DeepEqual(limited.Performance, full.Performance) {
		t.Fatalf("limit=%d performance differs from full report", limit)
	}
}

func l3rpAssertMCPReportAndWatch(t *testing.T, h *testkit.Harness, httpBody []byte, since string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), testkit.HangTimeout)
	defer cancel()
	session, err := h.MCP().Connect(ctx, mcp.ConnectOptions{})
	if err != nil {
		t.Fatalf("MCP Connect: %v", err)
	}
	defer func() { _ = session.Close() }()

	result, err := session.Call(ctx, "train.report", map[string]any{"target": "main", "since": since})
	if err != nil {
		t.Fatalf("MCP train.report: %v", err)
	}
	if result.IsError {
		t.Fatalf("MCP train.report returned error result: %v", result.Content)
	}
	var mcpBody []byte
	switch {
	case len(result.Content) > 0:
		mcpBody = []byte(result.Content[0])
	case result.Structured != nil:
		encoded, err := json.Marshal(result.Structured)
		if err != nil {
			t.Fatalf("encoding MCP structured result: %v", err)
		}
		mcpBody = encoded
	default:
		t.Fatal("MCP train.report returned no content")
	}
	l3rpCompareReportBodies(t, httpBody, mcpBody, "HTTP report vs MCP report")

	stream, err := session.CallPush(ctx, "train.watch", map[string]any{"target": "main"}, mcp.CallOptions{
		ProgressToken: l3rpWatchToken,
	})
	if err != nil {
		t.Fatalf("MCP train.watch: %v", err)
	}
	progress, err := stream.Recv(ctx)
	if err != nil {
		_ = stream.Close()
		t.Fatalf("receiving train.watch ready progress: %v", err)
	}
	if progress.Token != l3rpWatchToken {
		_ = stream.Close()
		t.Fatalf("train.watch progress token = %#v, want %q", progress.Token, l3rpWatchToken)
	}
	if progress.SSEEvent != "message" {
		_ = stream.Close()
		t.Fatalf("train.watch progress SSE event = %q, want message", progress.SSEEvent)
	}
	var ready map[string]any
	if err := json.Unmarshal([]byte(progress.Message), &ready); err != nil {
		_ = stream.Close()
		t.Fatalf("decoding train.watch ready frame %q: %v", progress.Message, err)
	}
	if ready["type"] != "ready" || ready["target"] != "main" {
		_ = stream.Close()
		t.Fatalf("train.watch ready frame = %v, want ready for main", ready)
	}
	if err := stream.Close(); err != nil {
		t.Fatalf("closing train.watch stream: %v", err)
	}
}

func l3rpAssertEmptyEventsPage(t *testing.T, body []byte, cursor int64) {
	t.Helper()
	var page struct {
		Events     []json.RawMessage `json:"events"`
		NextCursor int64             `json:"next_cursor"`
		HasMore    bool              `json:"has_more"`
	}
	l3rpDecode(t, body, &page)
	if len(page.Events) != 0 || page.NextCursor != cursor || page.HasMore {
		t.Fatalf("empty events page = events %d next_cursor %d has_more %v, want empty with cursor %d",
			len(page.Events), page.NextCursor, page.HasMore, cursor)
	}
}

func l3rpAssertPrometheus(t *testing.T, samples []l3rpPromSample, report l3rpReport, checks l3rpReportChecks, checkRunHist, checkHist map[string]l3rpHistAgg) {
	t.Helper()
	for _, sample := range samples {
		if sample.Labels["operation"] == "train.watch" {
			t.Fatalf("metrics sample %s has train.watch operation label: %v", sample.Name, sample.Labels)
		}
	}

	longCount, longSum, ok := l3rpHistogramCountSum(samples, "merge_train_check_run_duration_seconds", map[string]string{
		"target": "main", "result": "passed",
	})
	if !ok {
		t.Fatal("metrics lacks merge_train_check_run_duration_seconds for target main result passed")
	}
	if longCount != checkRunHist["passed"].count {
		t.Fatalf("check_run_duration passed count = %d, want %d", longCount, checkRunHist["passed"].count)
	}
	if math.Abs(longSum-checkRunHist["passed"].sum) > 1e-6 {
		t.Fatalf("check_run_duration passed sum = %v, want %v", longSum, checkRunHist["passed"].sum)
	}
	l3rpAssertBucketLEs(t, samples, "merge_train_check_run_duration_seconds", map[string]string{
		"target": "main", "result": "passed",
	}, l3rpLongBounds)
	l3rpAssertInfBucketCount(t, samples, "merge_train_check_run_duration_seconds", map[string]string{
		"target": "main", "result": "passed",
	}, longCount)

	checkCount, checkSum, ok := l3rpHistogramCountSum(samples, "merge_train_check_duration_seconds", map[string]string{
		"target": "main", "result": "passed",
	})
	if !ok || checkCount != checkHist["passed"].count || math.Abs(checkSum-checkHist["passed"].sum) > 1e-6 {
		t.Fatalf("check_duration passed = count %d sum %v present %v, want count %d sum %v",
			checkCount, checkSum, ok, checkHist["passed"].count, checkHist["passed"].sum)
	}
	l3rpAssertBucketLEs(t, samples, "merge_train_check_duration_seconds", map[string]string{
		"target": "main", "result": "passed",
	}, l3rpLongBounds)
	l3rpAssertInfBucketCount(t, samples, "merge_train_check_duration_seconds", map[string]string{
		"target": "main", "result": "passed",
	}, checkCount)

	opCount, opSum, ok := l3rpHistogramCountSum(samples, "merge_train_operation_duration_seconds", map[string]string{
		"operation": "train.report", "status": "200",
	})
	if !ok || opCount == 0 {
		t.Fatalf("operation duration train.report count = %d present %v, want > 0", opCount, ok)
	}
	if opSum < 0 {
		t.Fatalf("operation duration sum = %v, want non-negative", opSum)
	}
	l3rpAssertBucketLEs(t, samples, "merge_train_operation_duration_seconds", map[string]string{
		"operation": "train.report", "status": "200",
	}, l3rpOperationBounds)

	waitCount, waitSum, ok := l3rpHistogramCountSum(samples, "merge_train_events_wait_seconds", map[string]string{
		"operation": "train.events",
	})
	if !ok || waitCount != 1 || waitSum < 1.5 {
		t.Fatalf("train.events wait count=%d sum=%v present=%v, want 1 and >=1.5s", waitCount, waitSum, ok)
	}
	l3rpAssertBucketLEs(t, samples, "merge_train_events_wait_seconds", map[string]string{
		"operation": "train.events",
	}, l3rpWaitBounds)
	eventsOpCount, eventsOpSum, ok := l3rpHistogramCountSum(samples, "merge_train_operation_duration_seconds", map[string]string{
		"operation": "train.events", "status": "200",
	})
	if !ok || eventsOpCount != 1 {
		t.Fatalf("train.events operation count=%d present=%v, want 1", eventsOpCount, ok)
	}
	if eventsOpSum >= waitSum*0.5 {
		t.Fatalf("train.events operation duration sum %v includes wait %v", eventsOpSum, waitSum)
	}

	changesWaitCount, changesWaitSum, ok := l3rpHistogramCountSum(samples, "merge_train_events_wait_seconds", map[string]string{
		"operation": "observe.changes",
	})
	if !ok || changesWaitCount != 1 || changesWaitSum < 0.8 {
		t.Fatalf("observe.changes wait count=%d sum=%v present=%v, want 1 and >=0.8s", changesWaitCount, changesWaitSum, ok)
	}
	changesOpCount, changesOpSum, ok := l3rpHistogramCountSum(samples, "merge_train_operation_duration_seconds", map[string]string{
		"operation": "observe.changes", "status": "200",
	})
	if !ok || changesOpCount != 1 {
		t.Fatalf("observe.changes operation count=%d present=%v, want 1", changesOpCount, ok)
	}
	if changesOpSum >= changesWaitSum*0.5 {
		t.Fatalf("observe.changes operation duration sum %v includes wait %v", changesOpSum, changesWaitSum)
	}

	methods := map[string]bool{}
	for _, method := range l3rpGitHubMethods {
		methods[method] = true
	}
	for _, sample := range samples {
		if !strings.HasPrefix(sample.Name, "merge_train_github_request_duration_seconds") {
			continue
		}
		method := sample.Labels["method"]
		outcome := sample.Labels["outcome"]
		if method == "" || !methods[method] {
			t.Fatalf("github metric sample has invalid method label: %v", sample.Labels)
		}
		if outcome != "ok" && outcome != "error" {
			t.Fatalf("github metric sample has invalid outcome label: %v", sample.Labels)
		}
	}
	for _, method := range []string{"BranchHead", "CheckRuns", "WorkflowRuns", "RunJobs", "JobLog", "RequiredChecks", "EnsureCheckRequest", "CloseCheckRequest", "DeleteBranch", "UpdateRef", "RerunFailedJobs"} {
		count, _, ok := l3rpHistogramCountSum(samples, "merge_train_github_request_duration_seconds", map[string]string{
			"method": method, "outcome": "ok",
		})
		if !ok || count == 0 {
			t.Fatalf("github request metric method=%s outcome=ok count=%d present=%v, want >0", method, count, ok)
		}
	}

	tickCount, _, ok := l3rpHistogramCountSum(samples, "merge_train_tick_duration_seconds", map[string]string{"target": "main"})
	if !ok || tickCount == 0 {
		t.Fatalf("tick duration count = %d present=%v, want >0", tickCount, ok)
	}
	l3rpAssertBucketLEs(t, samples, "merge_train_tick_duration_seconds", map[string]string{"target": "main"}, l3rpTickBounds)

	l3rpAssertGaugeValue(t, samples, "merge_train_landed_30d", map[string]string{"target": "main"}, float64(len(report.Landed)))
	l3rpAssertGaugeValue(t, samples, "merge_train_retries_30d", map[string]string{"target": "main"}, float64(report.Retries))
	l3rpAssertGaugeValue(t, samples, "merge_train_urgent_inserts_30d", map[string]string{"target": "main"}, float64(report.UrgentInserts))
	l3rpAssertGaugeValue(t, samples, "merge_train_check_runs_30d", map[string]string{"target": "main", "result": "passed"}, float64(checks.Passed))
	l3rpAssertGaugeValue(t, samples, "merge_train_check_runs_30d", map[string]string{"target": "main", "result": "failed"}, float64(checks.Failed))
	if checkHist["passed"].count == 0 {
		t.Fatalf("check histogram passed count = 0, want > 0")
	}
}

func l3rpAssertGaugeValue(t *testing.T, samples []l3rpPromSample, name string, labels map[string]string, want float64) {
	t.Helper()
	found := false
	for _, sample := range samples {
		if sample.Name != name || !l3rpLabelsMatch(sample.Labels, labels) {
			continue
		}
		if math.Abs(sample.Value-want) > 1e-9 {
			t.Fatalf("%s%v = %v, want %v", name, sample.Labels, sample.Value, want)
		}
		found = true
	}
	if !found {
		t.Fatalf("metrics missing %s with labels %v", name, labels)
	}
}

func l3rpAssertBucketLEs(t *testing.T, samples []l3rpPromSample, base string, match map[string]string, want []float64) {
	t.Helper()
	got := l3rpHBucketLEs(t, samples, base, match)
	if len(got) != len(want)+1 {
		t.Fatalf("%s bucket count = %d, want %d (%v plus +Inf)", base, len(got), len(want)+1, want)
	}
	for i, bound := range want {
		if got[i] != bound {
			t.Fatalf("%s bucket le[%d] = %v, want %v", base, i, got[i], bound)
		}
	}
	if !math.IsInf(got[len(got)-1], 1) {
		t.Fatalf("%s last bucket le = %v, want +Inf", base, got[len(got)-1])
	}
}

func l3rpAssertInfBucketCount(t *testing.T, samples []l3rpPromSample, base string, match map[string]string, want uint64) {
	t.Helper()
	for _, sample := range samples {
		if sample.Name != base+"_bucket" || sample.Labels["le"] != "+Inf" {
			continue
		}
		labels := map[string]string{}
		for key, value := range sample.Labels {
			if key != "le" {
				labels[key] = value
			}
		}
		if !l3rpLabelsMatch(labels, match) {
			continue
		}
		if uint64(sample.Value) != want {
			t.Fatalf("%s +Inf bucket = %v, want %d", base, sample.Value, want)
		}
		return
	}
	t.Fatalf("%s missing +Inf bucket with labels %v", base, match)
}

func l3rpAssertHistograms(t *testing.T, got []l3rpReportHistogram, segments []l3rpSegmentRow, runs []l3rpRunRow, checkRuns []l3rpCheckRunRow, events []l3rpEventRow, retryEvents []l3rpEventRow, from, to time.Time) {
	t.Helper()
	defs := l3rpFixedHistogramDefs()
	if len(got) != len(defs) {
		t.Fatalf("report histograms len = %d, want %d", len(got), len(defs))
	}
	expected := map[string]l3rpHistExpectation{}
	for _, def := range defs {
		expected[l3rpHistogramKey(def.name, def.labels)] = def
	}
	seen := map[string]bool{}
	for _, hist := range got {
		key := l3rpHistogramKey(hist.Name, hist.Labels)
		def, ok := expected[key]
		if !ok {
			t.Fatalf("unexpected report histogram %s %v", hist.Name, hist.Labels)
		}
		if seen[key] {
			t.Fatalf("duplicate report histogram %s %v", hist.Name, hist.Labels)
		}
		seen[key] = true
		if !reflect.DeepEqual(hist.Bounds, def.bounds) {
			t.Fatalf("histogram %s bounds = %v, want %v", key, hist.Bounds, def.bounds)
		}
		if len(hist.Counts) != len(hist.Bounds)+1 {
			t.Fatalf("histogram %s counts len = %d, want %d", key, len(hist.Counts), len(hist.Bounds)+1)
		}
		for i := 1; i < len(hist.Counts); i++ {
			if hist.Counts[i] < hist.Counts[i-1] {
				t.Fatalf("histogram %s counts not cumulative: %v", key, hist.Counts)
			}
		}
		if uint64(hist.Count) != hist.Counts[len(hist.Counts)-1] {
			t.Fatalf("histogram %s count = %d, want +Inf bucket %d", key, hist.Count, hist.Counts[len(hist.Counts)-1])
		}
		if hist.SumSeconds < 0 || math.IsNaN(hist.SumSeconds) || math.IsInf(hist.SumSeconds, 0) {
			t.Fatalf("histogram %s sum = %v, want finite non-negative", key, hist.SumSeconds)
		}
		if hist.P50Seconds < 0 || hist.P90Seconds < 0 || hist.P99Seconds < 0 {
			t.Fatalf("histogram %s quantiles = %v/%v/%v, want non-negative", key, hist.P50Seconds, hist.P90Seconds, hist.P99Seconds)
		}
	}
	if len(seen) != len(expected) {
		t.Fatalf("report histograms matched %d of %d fixed definitions", len(seen), len(expected))
	}

	for _, agg := range []struct {
		labels map[string]string
		want   l3rpHistAgg
	}{
		{map[string]string{"kind": "segment", "outcome": "landed"}, l3rpExpectedSegmentHist(segments, from, to)["segment|landed"]},
		{map[string]string{"kind": "urgent", "outcome": "landed"}, l3rpExpectedSegmentHist(segments, from, to)["urgent|landed"]},
		{map[string]string{"kind": "segment", "outcome": "voided"}, l3rpExpectedSegmentHist(segments, from, to)["segment|voided"]},
		{map[string]string{"kind": "urgent", "outcome": "voided"}, l3rpExpectedSegmentHist(segments, from, to)["urgent|voided"]},
	} {
		hist := l3rpFindHistogram(t, got, "merge_train_segment_duration_seconds", agg.labels)
		if uint64(hist.Count) != agg.want.count || math.Abs(hist.SumSeconds-agg.want.sum) > 1e-6 {
			t.Fatalf("segment_duration histogram %v = count %d sum %v, want count %d sum %v",
				agg.labels, hist.Count, hist.SumSeconds, agg.want.count, agg.want.sum)
		}
	}

	expectedCheckHist := l3rpExpectedCheckHist(checkRuns, from, to)
	expectedCheckRunHist := l3rpExpectedCheckRunHist(runs, from, to)
	for _, result := range []string{"passed", "failed", "other"} {
		hist := l3rpFindHistogram(t, got, "merge_train_check_duration_seconds", map[string]string{"result": result})
		want := expectedCheckHist[result]
		if uint64(hist.Count) != want.count || math.Abs(hist.SumSeconds-want.sum) > 1e-6 {
			t.Fatalf("check_duration result=%s = count %d sum %v, want count %d sum %v",
				result, hist.Count, hist.SumSeconds, want.count, want.sum)
		}
		runHist := l3rpFindHistogram(t, got, "merge_train_check_run_duration_seconds", map[string]string{"result": result})
		runWant := expectedCheckRunHist[result]
		if uint64(runHist.Count) != runWant.count || math.Abs(runHist.SumSeconds-runWant.sum) > 1e-6 {
			t.Fatalf("check_run_duration result=%s = count %d sum %v, want count %d sum %v",
				result, runHist.Count, runHist.SumSeconds, runWant.count, runWant.sum)
		}
	}

	var retryDuration time.Duration
	for _, failedEvent := range l3rpEventsByType(events, "segment_failed") {
		if !l3rpInWindow(failedEvent.At, from, to) {
			continue
		}
		for _, retryEvent := range retryEvents {
			if retryEvent.At.Before(failedEvent.At) {
				continue
			}
			if l3rpPayloadInt64(t, retryEvent.Payload, "segment_id") != l3rpPayloadInt64(t, failedEvent.Payload, "segment_id") {
				continue
			}
			duration := retryEvent.At.Sub(failedEvent.At)
			if duration < 0 {
				duration = 0
			}
			retryDuration = duration
		}
	}
	retryHist := l3rpFindHistogram(t, got, "merge_train_failure_wait_seconds", map[string]string{"action": "retry"})
	if uint64(retryHist.Count) != 1 || math.Abs(retryHist.SumSeconds-retryDuration.Seconds()) > 1e-6 {
		t.Fatalf("failure_wait retry = count %d sum %v, want count 1 sum %v", retryHist.Count, retryHist.SumSeconds, retryDuration.Seconds())
	}
}

func l3rpAssertJobs(t *testing.T, got []l3rpReportJob, checkRuns []l3rpCheckRunRow, from, to time.Time) {
	t.Helper()
	expected := l3rpExpectedJobs(checkRuns, from, to)
	if len(got) != len(expected) {
		t.Fatalf("report jobs = %+v, want %+v", got, expected)
	}
	for i := range expected {
		if got[i] != expected[i] {
			t.Fatalf("jobs[%d] = %+v, want %+v", i, got[i], expected[i])
		}
	}
	if len(got) != 3 {
		t.Fatalf("jobs len = %d, want 3", len(got))
	}
	if got[0].Name != "zeta" || got[1].Name != "alpha" || got[2].Name != "beta" {
		t.Fatalf("job order = %s,%s,%s, want zeta,alpha,beta by median descending then name ascending",
			got[0].Name, got[1].Name, got[2].Name)
	}
	if got[0].MedianSeconds < got[1].MedianSeconds {
		t.Fatalf("jobs not sorted by median descending: %+v", got)
	}
	if got[1].MedianSeconds == got[2].MedianSeconds && got[1].Name > got[2].Name {
		t.Fatalf("jobs tie order = %s,%s, want name ascending", got[1].Name, got[2].Name)
	}
}

func l3rpFetchReport(t *testing.T, h *testkit.Harness, since, limit string) (l3rpReport, []byte) {
	t.Helper()
	query := url.Values{}
	if since != "" {
		query.Set("since", since)
	}
	if limit != "" {
		query.Set("limit", limit)
	}
	path := "/api/v1/trains/main/report"
	if encoded := query.Encode(); encoded != "" {
		path += "?" + encoded
	}
	resp := l3rpDo(t, h, http.MethodGet, path, nil)
	if resp.Status != http.StatusOK {
		t.Fatalf("train.report %s status = %d body=%s", path, resp.Status, resp.Body)
	}
	var report l3rpReport
	l3rpDecode(t, resp.Body, &report)
	return report, resp.Body
}

func l3rpCompareReportBodies(t *testing.T, a, b []byte, label string) {
	t.Helper()
	ma := l3rpDecodeMap(t, a, label+" first")
	mb := l3rpDecodeMap(t, b, label+" second")
	ta, ok := ma["to"].(string)
	if !ok {
		t.Fatalf("%s: first report has no string to field: %v", label, ma["to"])
	}
	tb, ok := mb["to"].(string)
	if !ok {
		t.Fatalf("%s: second report has no string to field: %v", label, mb["to"])
	}
	parsedA, err := time.Parse(time.RFC3339Nano, ta)
	if err != nil {
		t.Fatalf("%s: parsing first to %q: %v", label, ta, err)
	}
	parsedB, err := time.Parse(time.RFC3339Nano, tb)
	if err != nil {
		t.Fatalf("%s: parsing second to %q: %v", label, tb, err)
	}
	if diff := parsedA.Sub(parsedB); diff > 30*time.Second || diff < -30*time.Second {
		t.Fatalf("%s: report to times differ by %s (%s vs %s)", label, diff, ta, tb)
	}
	ma["to"] = "<report-to>"
	mb["to"] = "<report-to>"
	if !reflect.DeepEqual(ma, mb) {
		first, _ := json.MarshalIndent(ma, "", "  ")
		second, _ := json.MarshalIndent(mb, "", "  ")
		t.Fatalf("%s: reports differ\nfirst:\n%s\nsecond:\n%s", label, first, second)
	}
}

func l3rpDecodeMap(t *testing.T, body []byte, label string) map[string]any {
	t.Helper()
	var out map[string]any
	if err := json.Unmarshal(body, &out); err != nil {
		t.Fatalf("%s: decoding JSON %q: %v", label, body, err)
	}
	if out == nil {
		t.Fatalf("%s: JSON is not an object", label)
	}
	return out
}

func l3rpFixedHistogramDefs() []l3rpHistExpectation {
	defs := make([]l3rpHistExpectation, 0, 23)
	add := func(name string, labels map[string]string, bounds []float64) {
		defs = append(defs, l3rpHistExpectation{name: name, labels: labels, bounds: append([]float64(nil), bounds...)})
	}
	for _, result := range []string{"passed", "failed", "other"} {
		add("merge_train_check_run_duration_seconds", map[string]string{"result": result}, l3rpLongBounds)
	}
	for _, result := range []string{"passed", "failed", "other"} {
		add("merge_train_check_duration_seconds", map[string]string{"result": result}, l3rpLongBounds)
	}
	for _, kind := range []string{"segment", "urgent"} {
		add("merge_train_check_wait_seconds", map[string]string{"kind": kind}, l3rpShortBounds)
	}
	add("merge_train_land_wait_seconds", map[string]string{}, l3rpShortBounds)
	for _, action := range l3rpFailureActions {
		add("merge_train_failure_wait_seconds", map[string]string{"action": action}, l3rpShortBounds)
	}
	for _, kind := range []string{"segment", "urgent"} {
		for _, outcome := range []string{"landed", "voided"} {
			add("merge_train_segment_duration_seconds", map[string]string{"kind": kind, "outcome": outcome}, l3rpLongBounds)
		}
	}
	add("merge_train_breakage_duration_seconds", map[string]string{}, l3rpBreakageBounds)
	return defs
}

func l3rpFindHistogram(t *testing.T, hists []l3rpReportHistogram, name string, labels map[string]string) l3rpReportHistogram {
	t.Helper()
	key := l3rpHistogramKey(name, labels)
	for _, hist := range hists {
		if l3rpHistogramKey(hist.Name, hist.Labels) == key {
			return hist
		}
	}
	t.Fatalf("missing histogram %s", key)
	return l3rpReportHistogram{}
}

func l3rpHistogramKey(name string, labels map[string]string) string {
	keys := make([]string, 0, len(labels))
	for key := range labels {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	var b strings.Builder
	b.WriteString(name)
	for _, key := range keys {
		b.WriteByte(0)
		b.WriteString(key)
		b.WriteByte('=')
		b.WriteString(labels[key])
	}
	return b.String()
}

func l3rpExpectedLanded(segments []l3rpSegmentRow, from, to time.Time) []l3rpReportLanded {
	out := make([]l3rpReportLanded, 0)
	for _, seg := range segments {
		if seg.State != "landed" || !seg.HasEnded || !l3rpInWindow(seg.Ended, from, to) {
			continue
		}
		out = append(out, l3rpReportLanded{
			SegmentID:       seg.ID,
			Tag:             seg.Tag,
			Base:            seg.Base,
			Head:            seg.Head,
			LandedAt:        seg.Ended.UTC(),
			DurationSeconds: l3rpFloorSeconds(seg.Ended.Sub(seg.AcceptedAt)),
		})
	}
	sort.SliceStable(out, func(i, j int) bool {
		if !out[i].LandedAt.Equal(out[j].LandedAt) {
			return out[i].LandedAt.After(out[j].LandedAt)
		}
		return out[i].SegmentID > out[j].SegmentID
	})
	return out
}

func l3rpExpectedVoided(events []l3rpEventRow, segments []l3rpSegmentRow, from, to time.Time) []l3rpReportVoided {
	tags := make(map[int64]string, len(segments))
	for _, seg := range segments {
		tags[seg.ID] = seg.Tag
	}
	type item struct {
		event l3rpEventRow
		value l3rpReportVoided
	}
	var items []item
	for _, ev := range events {
		if ev.Type != "segment_voided" || !l3rpInWindow(ev.At, from, to) {
			continue
		}
		segmentID := l3rpPayloadInt64Payload(ev.Payload, "segment_id")
		items = append(items, item{event: ev, value: l3rpReportVoided{
			SegmentID:    segmentID,
			Tag:          tags[segmentID],
			Reason:       l3rpPayloadStringPayload(ev.Payload, "reason"),
			ReasonDetail: l3rpPayloadStringPayload(ev.Payload, "reason_detail"),
			VoidedAt:     ev.At.UTC(),
		}})
	}
	sort.SliceStable(items, func(i, j int) bool {
		if !items[i].event.At.Equal(items[j].event.At) {
			return items[i].event.At.After(items[j].event.At)
		}
		return items[i].event.ID > items[j].event.ID
	})
	out := make([]l3rpReportVoided, 0, len(items))
	for _, item := range items {
		out = append(out, item.value)
	}
	return out
}

func l3rpExpectedChecks(runs []l3rpRunRow, from, to time.Time) l3rpReportChecks {
	out := l3rpReportChecks{}
	var durations []float64
	for _, run := range runs {
		if !run.HasEnded || !l3rpInWindow(run.Ended, from, to) {
			continue
		}
		result := l3rpRunResult(run)
		out.Runs++
		switch result {
		case "passed":
			out.Passed++
		case "failed":
			out.Failed++
		}
		if run.HasStarted {
			seconds := run.Ended.Sub(run.Started).Seconds()
			if seconds < 0 {
				seconds = 0
			}
			durations = append(durations, seconds)
		}
	}
	out.MedianRunSeconds = l3rpFloorFloat(l3rpLinearPercentile(durations, 0.5))
	return out
}

func l3rpExpectedJobs(checkRuns []l3rpCheckRunRow, from, to time.Time) []l3rpReportJob {
	type aggregate struct {
		name      string
		durations []float64
		runs      int
		passed    int
		failed    int
	}
	byName := map[string]*aggregate{}
	var names []string
	for _, row := range checkRuns {
		if !row.HasCompleted || !l3rpInWindow(row.Completed, from, to) {
			continue
		}
		agg := byName[row.Name]
		if agg == nil {
			agg = &aggregate{name: row.Name}
			byName[row.Name] = agg
			names = append(names, row.Name)
		}
		agg.runs++
		switch l3rpCheckResult(row.Conclusion, row.State) {
		case "passed":
			agg.passed++
		case "failed":
			agg.failed++
		}
		if row.HasStarted {
			seconds := row.Completed.Sub(row.Started).Seconds()
			if seconds < 0 {
				seconds = 0
			}
			agg.durations = append(agg.durations, seconds)
		}
	}
	out := make([]l3rpReportJob, 0, len(names))
	for _, name := range names {
		agg := byName[name]
		out = append(out, l3rpReportJob{
			Name:          agg.name,
			Runs:          agg.runs,
			Passed:        agg.passed,
			Failed:        agg.failed,
			MedianSeconds: l3rpFloorFloat(l3rpLinearPercentile(agg.durations, 0.5)),
			P90Seconds:    l3rpFloorFloat(l3rpLinearPercentile(agg.durations, 0.9)),
		})
	}
	sort.SliceStable(out, func(i, j int) bool {
		if out[i].MedianSeconds != out[j].MedianSeconds {
			return out[i].MedianSeconds > out[j].MedianSeconds
		}
		return out[i].Name < out[j].Name
	})
	return out
}

func l3rpExpectedFirstPass(landed []l3rpReportLanded, segments []l3rpSegmentRow, runs []l3rpRunRow, events []l3rpEventRow) (int64, int64) {
	retried := map[int64]bool{}
	accepted := map[int64]bool{}
	for _, ev := range events {
		id := l3rpPayloadInt64Payload(ev.Payload, "segment_id")
		switch ev.Type {
		case "segment_retry_requested":
			if id != 0 {
				retried[id] = true
			}
		case "run_started":
			if l3rpPayloadStringPayload(ev.Payload, "trigger") == "retry" && id != 0 {
				retried[id] = true
			}
		case "segment_passed":
			if raw, ok := ev.Payload["accepted_failure"].(bool); ok && raw && id != 0 {
				accepted[id] = true
			}
		}
	}
	runsBySegment := map[int64][]l3rpRunRow{}
	for _, run := range runs {
		runsBySegment[run.SegmentID] = append(runsBySegment[run.SegmentID], run)
	}
	segmentByID := map[int64]l3rpSegmentRow{}
	for _, seg := range segments {
		segmentByID[seg.ID] = seg
	}
	numerator := int64(0)
	for _, item := range landed {
		seg := segmentByID[item.SegmentID]
		if l3rpSegmentFirstPass(seg, runsBySegment[item.SegmentID], retried[item.SegmentID], accepted[item.SegmentID]) {
			numerator++
		}
	}
	return numerator, int64(len(landed))
}

func l3rpSegmentFirstPass(seg l3rpSegmentRow, runs []l3rpRunRow, retried, accepted bool) bool {
	if accepted || seg.AcceptedFailure || seg.AcceptReason != "" || retried {
		return false
	}
	if len(runs) == 0 {
		return false
	}
	for _, run := range runs {
		if run.RunAttempt > 1 {
			return false
		}
	}
	sawPassed := false
	for _, run := range runs {
		switch l3rpRunResult(run) {
		case "failed":
			return false
		case "passed":
			sawPassed = true
		}
	}
	return sawPassed
}

func l3rpExpectedSegmentHist(segments []l3rpSegmentRow, from, to time.Time) map[string]l3rpHistAgg {
	out := map[string]l3rpHistAgg{
		"segment|landed": {}, "segment|voided": {}, "urgent|landed": {}, "urgent|voided": {},
	}
	for _, seg := range segments {
		if !seg.HasEnded || !l3rpInWindow(seg.Ended, from, to) || (seg.State != "landed" && seg.State != "voided") {
			continue
		}
		kind := "segment"
		if seg.Kind == "urgent" {
			kind = "urgent"
		}
		seconds := seg.Ended.Sub(seg.AcceptedAt).Seconds()
		if seconds < 0 {
			seconds = 0
		}
		key := kind + "|" + seg.State
		agg := out[key]
		agg.count++
		agg.sum += seconds
		out[key] = agg
	}
	return out
}

func l3rpExpectedCheckHist(checkRuns []l3rpCheckRunRow, from, to time.Time) map[string]l3rpHistAgg {
	out := map[string]l3rpHistAgg{"passed": {}, "failed": {}, "other": {}}
	for _, row := range checkRuns {
		if !row.HasCompleted || !l3rpInWindow(row.Completed, from, to) || !row.HasStarted {
			continue
		}
		result := l3rpCheckResult(row.Conclusion, row.State)
		seconds := row.Completed.Sub(row.Started).Seconds()
		if seconds < 0 {
			seconds = 0
		}
		agg := out[result]
		agg.count++
		agg.sum += seconds
		out[result] = agg
	}
	return out
}

func l3rpExpectedCheckRunHist(runs []l3rpRunRow, from, to time.Time) map[string]l3rpHistAgg {
	out := map[string]l3rpHistAgg{"passed": {}, "failed": {}, "other": {}}
	for _, run := range runs {
		if !run.HasEnded || !l3rpInWindow(run.Ended, from, to) || !run.HasStarted {
			continue
		}
		result := l3rpRunResult(run)
		seconds := run.Ended.Sub(run.Started).Seconds()
		if seconds < 0 {
			seconds = 0
		}
		agg := out[result]
		agg.count++
		agg.sum += seconds
		out[result] = agg
	}
	return out
}

func l3rpRunResult(run l3rpRunRow) string {
	raw := run.Verdict
	if strings.TrimSpace(raw) == "" {
		raw = run.Conclusion
	}
	return l3rpClassifyResult(raw)
}

func l3rpCheckResult(conclusion, state string) string {
	raw := conclusion
	if strings.TrimSpace(raw) == "" {
		raw = state
	}
	return l3rpClassifyResult(raw)
}

func l3rpClassifyResult(raw string) string {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "passed", "pass", "success":
		return "passed"
	case "failed", "fail", "failure", "timed_out", "cancelled", "startup_failure", "action_required", "error":
		return "failed"
	default:
		return "other"
	}
}

func l3rpLinearPercentile(values []float64, q float64) float64 {
	if len(values) == 0 {
		return 0
	}
	sorted := append([]float64(nil), values...)
	sort.Float64s(sorted)
	if len(sorted) == 1 {
		return sorted[0]
	}
	if q < 0 {
		q = 0
	}
	if q > 1 {
		q = 1
	}
	position := q * float64(len(sorted)-1)
	lower := int(math.Floor(position))
	upper := int(math.Ceil(position))
	if lower == upper {
		return sorted[lower]
	}
	fraction := position - float64(lower)
	return sorted[lower] + (sorted[upper]-sorted[lower])*fraction
}

func l3rpFloorFloat(value float64) int64 {
	if math.IsNaN(value) || value <= 0 {
		return 0
	}
	return int64(math.Floor(value))
}

func l3rpFloorSeconds(duration time.Duration) int64 {
	seconds := int64(duration / time.Second)
	if duration%time.Second < 0 {
		seconds--
	}
	return seconds
}

func l3rpMedianIntSeconds(values []int64) int64 {
	if len(values) == 0 {
		return 0
	}
	sorted := append([]int64(nil), values...)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i] < sorted[j] })
	middle := len(sorted) / 2
	if len(sorted)%2 == 1 {
		return sorted[middle]
	}
	sum := sorted[middle-1] + sorted[middle]
	if sum < 0 && sum%2 != 0 {
		return sum/2 - 1
	}
	return sum / 2
}

func l3rpReadSegments(t *testing.T, h *testkit.Harness) []l3rpSegmentRow {
	t.Helper()
	rows, err := h.ReadOnlyDB().Query("SELECT id, tag, kind, branch, base, head, state, accepted_at, ended, accepted_failure, accept_reason FROM segments WHERE target = ? ORDER BY id ASC", "main")
	if err != nil {
		t.Fatalf("querying segments: %v", err)
	}
	defer func() { _ = rows.Close() }()
	var out []l3rpSegmentRow
	for rows.Next() {
		var (
			row         l3rpSegmentRow
			acceptedRaw any
			endedRaw    any
		)
		if err := rows.Scan(&row.ID, &row.Tag, &row.Kind, &row.Branch, &row.Base, &row.Head, &row.State,
			&acceptedRaw, &endedRaw, &row.AcceptedFailure, &row.AcceptReason); err != nil {
			t.Fatalf("scanning segment: %v", err)
		}
		row.AcceptedAt = l3rpParseDBTime(t, acceptedRaw)
		if endedRaw != nil {
			row.Ended = l3rpParseDBTime(t, endedRaw)
			row.HasEnded = true
		}
		out = append(out, row)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("iterating segments: %v", err)
	}
	return out
}

func l3rpReadRuns(t *testing.T, h *testkit.Harness) []l3rpRunRow {
	t.Helper()
	rows, err := h.ReadOnlyDB().Query("SELECT id, segment_id, github_run_id, run_attempt, started, ended, verdict, conclusion FROM runs ORDER BY id ASC")
	if err != nil {
		t.Fatalf("querying runs: %v", err)
	}
	defer func() { _ = rows.Close() }()
	var out []l3rpRunRow
	for rows.Next() {
		var (
			row        l3rpRunRow
			startedRaw any
			endedRaw   any
		)
		if err := rows.Scan(&row.ID, &row.SegmentID, &row.GitHubRunID, &row.RunAttempt,
			&startedRaw, &endedRaw, &row.Verdict, &row.Conclusion); err != nil {
			t.Fatalf("scanning run: %v", err)
		}
		if startedRaw != nil {
			row.Started = l3rpParseDBTime(t, startedRaw)
			row.HasStarted = !row.Started.IsZero()
		}
		if endedRaw != nil {
			row.Ended = l3rpParseDBTime(t, endedRaw)
			row.HasEnded = !row.Ended.IsZero()
		}
		out = append(out, row)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("iterating runs: %v", err)
	}
	return out
}

func l3rpReadCheckRuns(t *testing.T, h *testkit.Harness) []l3rpCheckRunRow {
	t.Helper()
	rows, err := h.ReadOnlyDB().Query("SELECT id, segment_id, check_run_id, name, conclusion, state, started, completed FROM check_runs ORDER BY id ASC")
	if err != nil {
		t.Fatalf("querying check_runs: %v", err)
	}
	defer func() { _ = rows.Close() }()
	var out []l3rpCheckRunRow
	for rows.Next() {
		var (
			row          l3rpCheckRunRow
			startedRaw   any
			completedRaw any
		)
		if err := rows.Scan(&row.ID, &row.SegmentID, &row.CheckRunID, &row.Name,
			&row.Conclusion, &row.State, &startedRaw, &completedRaw); err != nil {
			t.Fatalf("scanning check_run: %v", err)
		}
		if startedRaw != nil {
			row.Started = l3rpParseDBTime(t, startedRaw)
			row.HasStarted = !row.Started.IsZero()
		}
		if completedRaw != nil {
			row.Completed = l3rpParseDBTime(t, completedRaw)
			row.HasCompleted = !row.Completed.IsZero()
		}
		out = append(out, row)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("iterating check_runs: %v", err)
	}
	return out
}

func l3rpReadEvents(t *testing.T, h *testkit.Harness) []l3rpEventRow {
	t.Helper()
	rows, err := h.ReadOnlyDB().Query("SELECT id, type, at, payload FROM events WHERE target = ? ORDER BY id ASC", "main")
	if err != nil {
		t.Fatalf("querying events: %v", err)
	}
	defer func() { _ = rows.Close() }()
	var out []l3rpEventRow
	for rows.Next() {
		var (
			row     l3rpEventRow
			atRaw   any
			payload []byte
		)
		if err := rows.Scan(&row.ID, &row.Type, &atRaw, &payload); err != nil {
			t.Fatalf("scanning event: %v", err)
		}
		row.At = l3rpParseDBTime(t, atRaw)
		decoder := json.NewDecoder(bytes.NewReader(bytes.TrimSpace(payload)))
		decoder.UseNumber()
		if err := decoder.Decode(&row.Payload); err != nil {
			t.Fatalf("decoding event %d payload %q: %v", row.ID, payload, err)
		}
		out = append(out, row)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("iterating events: %v", err)
	}
	return out
}

func l3rpEventsByType(events []l3rpEventRow, typ string) []l3rpEventRow {
	out := make([]l3rpEventRow, 0)
	for _, ev := range events {
		if ev.Type == typ {
			out = append(out, ev)
		}
	}
	return out
}

func l3rpPayloadInt64(t *testing.T, payload map[string]any, key string) int64 {
	t.Helper()
	value, ok := payload[key]
	if !ok {
		t.Fatalf("event payload missing %q: %v", key, payload)
	}
	parsed, ok := l3rpAnyInt64(value)
	if !ok {
		t.Fatalf("event payload %q = %#v, want integer", key, value)
	}
	return parsed
}

func l3rpPayloadInt64Payload(payload map[string]any, key string) int64 {
	parsed, _ := l3rpAnyInt64(payload[key])
	return parsed
}

func l3rpAnyInt64(value any) (int64, bool) {
	switch typed := value.(type) {
	case json.Number:
		parsed, err := strconv.ParseInt(typed.String(), 10, 64)
		return parsed, err == nil
	case float64:
		if typed != math.Trunc(typed) {
			return 0, false
		}
		return int64(typed), true
	case int:
		return int64(typed), true
	case int64:
		return typed, true
	default:
		return 0, false
	}
}

func l3rpPayloadString(t *testing.T, payload map[string]any, key string) string {
	t.Helper()
	value, ok := payload[key]
	if !ok {
		t.Fatalf("event payload missing %q: %v", key, payload)
	}
	text, ok := value.(string)
	if !ok {
		t.Fatalf("event payload %q = %#v, want string", key, value)
	}
	return text
}

func l3rpPayloadStringPayload(payload map[string]any, key string) string {
	text, _ := payload[key].(string)
	return text
}

func l3rpPayloadInt64Slice(t *testing.T, payload map[string]any, key string) []int64 {
	t.Helper()
	value, ok := payload[key]
	if !ok {
		t.Fatalf("event payload missing %q: %v", key, payload)
	}
	raw, ok := value.([]any)
	if !ok {
		t.Fatalf("event payload %q = %#v, want array", key, value)
	}
	out := make([]int64, 0, len(raw))
	for _, item := range raw {
		parsed, ok := l3rpAnyInt64(item)
		if !ok {
			t.Fatalf("event payload %q item = %#v, want integer", key, item)
		}
		out = append(out, parsed)
	}
	return out
}

func l3rpParseDBTime(t *testing.T, raw any) time.Time {
	t.Helper()
	switch value := raw.(type) {
	case nil:
		return time.Time{}
	case time.Time:
		return value.UTC()
	case string:
		return l3rpParseDBTimeString(t, value)
	case []byte:
		return l3rpParseDBTimeString(t, string(value))
	default:
		t.Fatalf("unsupported database time value %T", raw)
		return time.Time{}
	}
}

func l3rpParseDBTimeString(t *testing.T, text string) time.Time {
	t.Helper()
	text = strings.TrimSpace(text)
	if text == "" {
		return time.Time{}
	}
	layouts := []string{
		time.RFC3339Nano,
		"2006-01-02 15:04:05.999999999-07:00",
		"2006-01-02 15:04:05-07:00",
		"2006-01-02 15:04:05.999999999Z07:00",
		"2006-01-02T15:04:05.999999999",
		"2006-01-02 15:04:05.999999999",
		"2006-01-02 15:04:05",
	}
	for _, layout := range layouts {
		if parsed, err := time.Parse(layout, text); err == nil {
			return parsed.UTC()
		}
	}
	t.Fatalf("unrecognized database timestamp %q", text)
	return time.Time{}
}

func l3rpInWindow(at, from, to time.Time) bool {
	at = at.UTC()
	return !at.Before(from.UTC()) && !at.After(to.UTC())
}

func l3rpDo(t *testing.T, h *testkit.Harness, method, path string, body []byte) l3rpResponse {
	t.Helper()
	var reader io.Reader
	if body != nil {
		reader = bytes.NewReader(body)
	}
	request, err := http.NewRequest(method, h.BaseURL()+path, reader)
	if err != nil {
		t.Fatalf("building %s %s: %v", method, path, err)
	}
	if body != nil {
		request.Header.Set("Content-Type", "application/json")
	}
	client := &http.Client{
		Timeout:   l3rpTimeout,
		Transport: &http.Transport{Proxy: nil},
	}
	defer client.CloseIdleConnections()
	response, err := client.Do(request)
	if err != nil {
		t.Fatalf("%s %s: %v", method, path, err)
	}
	defer func() { _ = response.Body.Close() }()
	data, err := io.ReadAll(response.Body)
	if err != nil {
		t.Fatalf("reading %s %s response: %v", method, path, err)
	}
	return l3rpResponse{Status: response.StatusCode, Header: response.Header.Clone(), Body: data}
}

func l3rpJSONBody(t *testing.T, payload any) []byte {
	t.Helper()
	data, err := json.Marshal(payload)
	if err != nil {
		t.Fatalf("encoding JSON payload: %v", err)
	}
	return data
}

func l3rpDecode(t *testing.T, body []byte, out any) {
	t.Helper()
	if err := json.Unmarshal(body, out); err != nil {
		t.Fatalf("decoding %q: %v", body, err)
	}
}

func l3rpParseMetrics(t *testing.T, body []byte) []l3rpPromSample {
	t.Helper()
	var out []l3rpPromSample
	for _, raw := range strings.Split(string(body), "\n") {
		line := strings.TrimSpace(raw)
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		sep := strings.LastIndexAny(line, " \t")
		if sep < 0 {
			t.Fatalf("metrics line has no value: %q", line)
		}
		metricPart := strings.TrimSpace(line[:sep])
		valuePart := strings.TrimSpace(line[sep+1:])
		value, err := strconv.ParseFloat(valuePart, 64)
		if err != nil {
			t.Fatalf("metrics line value %q: %v", line, err)
		}
		name := metricPart
		labels := map[string]string{}
		if idx := strings.Index(metricPart, "{"); idx >= 0 {
			if !strings.HasSuffix(metricPart, "}") {
				t.Fatalf("metrics line has malformed labels: %q", line)
			}
			name = metricPart[:idx]
			labels = l3rpParsePromLabels(t, metricPart[idx+1:len(metricPart)-1])
		}
		out = append(out, l3rpPromSample{Name: name, Labels: labels, Value: value})
	}
	return out
}

func l3rpParsePromLabels(t *testing.T, text string) map[string]string {
	t.Helper()
	out := map[string]string{}
	for len(text) > 0 {
		eq := strings.IndexByte(text, '=')
		if eq <= 0 {
			t.Fatalf("malformed metrics labels %q", text)
		}
		key := strings.TrimSpace(text[:eq])
		rest := text[eq+1:]
		if len(rest) == 0 || rest[0] != '"' {
			t.Fatalf("malformed metrics label value in %q", text)
		}
		var value strings.Builder
		i := 1
		closed := false
		for i < len(rest) {
			c := rest[i]
			if c == '\\' && i+1 < len(rest) {
				switch rest[i+1] {
				case '\\':
					value.WriteByte('\\')
				case '"':
					value.WriteByte('"')
				case 'n':
					value.WriteByte('\n')
				default:
					value.WriteByte(rest[i+1])
				}
				i += 2
				continue
			}
			if c == '"' {
				closed = true
				i++
				break
			}
			value.WriteByte(c)
			i++
		}
		if !closed {
			t.Fatalf("unterminated metrics label value in %q", text)
		}
		out[key] = value.String()
		text = rest[i:]
		if len(text) == 0 {
			break
		}
		if text[0] != ',' {
			t.Fatalf("malformed metrics label separator in %q", text)
		}
		text = text[1:]
	}
	return out
}

func l3rpLabelsMatch(labels map[string]string, match map[string]string) bool {
	for key, value := range match {
		if labels[key] != value {
			return false
		}
	}
	return true
}

func l3rpHistogramCountSum(samples []l3rpPromSample, base string, match map[string]string) (uint64, float64, bool) {
	var count uint64
	var sum float64
	foundCount := false
	foundSum := false
	for _, sample := range samples {
		if !l3rpLabelsMatch(sample.Labels, match) {
			continue
		}
		switch sample.Name {
		case base + "_count":
			if sample.Value < 0 {
				continue
			}
			count = uint64(sample.Value)
			foundCount = true
		case base + "_sum":
			sum = sample.Value
			foundSum = true
		}
	}
	return count, sum, foundCount && foundSum
}

func l3rpFamilyCount(samples []l3rpPromSample, base string) float64 {
	total := 0.0
	for _, sample := range samples {
		if sample.Name == base+"_count" {
			total += sample.Value
		}
	}
	return total
}

func l3rpHBucketLEs(t *testing.T, samples []l3rpPromSample, base string, match map[string]string) []float64 {
	t.Helper()
	var out []float64
	for _, sample := range samples {
		if sample.Name != base+"_bucket" {
			continue
		}
		labels := map[string]string{}
		leRaw := ""
		for key, value := range sample.Labels {
			if key == "le" {
				leRaw = value
				continue
			}
			labels[key] = value
		}
		if !l3rpLabelsMatch(labels, match) {
			continue
		}
		if leRaw == "" {
			t.Fatalf("%s bucket sample missing le label: %v", base, sample.Labels)
		}
		le, err := strconv.ParseFloat(leRaw, 64)
		if err != nil {
			t.Fatalf("%s bucket le %q: %v", base, leRaw, err)
		}
		out = append(out, le)
	}
	return out
}
