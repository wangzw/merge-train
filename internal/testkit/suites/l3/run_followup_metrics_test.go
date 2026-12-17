package l3

import (
	"fmt"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/merge-train/internal/testkit"
)

// TestRunFollowupMetricsAllowWorkflowRunAttempt checks the run follow-up loop queries an unfinished run within the test duration and observe.metrics accepts its method label.
func TestRunFollowupMetricsAllowWorkflowRunAttempt(t *testing.T) {
	const poll = 2 * time.Second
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
		testkit.WithConfigOverride("train.poll-interval", poll),
		testkit.WithConfigOverride("train.failure-timeout", 10*time.Minute),
	)
	h.GitHub().SetProtection("main", testkit.RequiredCheck{Context: "unit", AppID: 1})
	base := h.Repo().Head("main")
	h.GitHub().SetChecks(base, testkit.CheckRun{
		ID: 9000, Name: "unit", AppID: 1, Status: "completed", Conclusion: "success",
		CheckSuiteID: 101, HeadSHA: base,
	})
	h.Start()
	h.WaitIdle()

	wt := h.Repo().Worktree("report-run-attempt")
	branch := "train/main/report-run-attempt"
	head := wt.Commit(branch, map[string]string{"src/report-run-attempt.txt": "ok\n"})
	wt.Push(branch)
	submit := l3rpSubmit(t, h, map[string]any{
		"target": "main", "branch": branch, "head": head, "base": base,
		"tag": "report-run-attempt", "requested_by": l3rpRequestedBy,
	})
	h.WaitIdle()
	pr := l3rpCheckPR(t, h, submit.SegmentID)

	const (
		runID   int64 = 7001
		suiteID int64 = 7001
	)
	h.GitHub().SetChecks(head, testkit.CheckRun{
		ID: 70001, Name: "unit", AppID: 1, Status: "completed", Conclusion: "failure",
		CheckSuiteID: suiteID, HeadSHA: head,
		StartedAt: timeline.fakeStart, CompletedAt: timeline.fakeStart.Add(60 * time.Second),
		DetailsURL: "https://example.test/checks/unit",
	})
	h.GitHub().SetWorkflowRuns(testkit.WorkflowRun{
		ID: runID, Name: "ci", Event: "pull_request", Status: "in_progress",
		HeadSHA: head, HeadBranch: branch, CheckSuiteID: suiteID, RunAttempt: 1,
		StartedAt: timeline.fakeStart, UpdatedAt: timeline.fakeStart,
		URL: fmt.Sprintf("https://example.test/runs/%d", runID), PullRequests: []int{pr},
	})
	h.GitHub().SetJobs(runID, testkit.Job{
		ID: 71001, RunID: runID, Name: "unit", Status: "completed", Conclusion: "failure",
		Labels: []string{}, URL: "https://example.test/jobs/71001",
	})
	h.GitHub().SetJobLog(71001, "--- FAIL: TestUnit (0.00s)\n")
	h.WaitIdle()
	testkit.RequireSegmentState(t, h, int(submit.SegmentID), "failed")

	attemptPath := fmt.Sprintf("/actions/runs/%d/attempts/1", runID)
	h.Eventually(testkit.HangTimeout, func() bool {
		for _, request := range h.GitHub().Requests() {
			if request.Method == http.MethodGet && strings.HasSuffix(request.Path, attemptPath) {
				return true
			}
		}
		return false
	})

	var samples []l3rpPromSample
	h.Eventually(testkit.HangTimeout, func() bool {
		metricsResp := l3rpDo(t, h, http.MethodGet, "/api/v1/observe/metrics", nil)
		if metricsResp.Status != http.StatusOK {
			return false
		}
		samples = l3rpParseMetrics(t, metricsResp.Body)
		count, _, ok := l3rpHistogramCountSum(samples, "merge_train_github_request_duration_seconds", map[string]string{
			"method": "WorkflowRunAttempt", "outcome": "ok",
		})
		return ok && count > 0
	})
	methods := make(map[string]bool, len(l3rpGitHubMethods))
	for _, method := range l3rpGitHubMethods {
		methods[method] = true
	}
	for _, sample := range samples {
		if !strings.HasPrefix(sample.Name, "merge_train_github_request_duration_seconds") {
			continue
		}
		method := sample.Labels["method"]
		if method == "" || !methods[method] {
			t.Fatalf("github metric sample has invalid method label: %v", sample.Labels)
		}
	}
	count, _, ok := l3rpHistogramCountSum(samples, "merge_train_github_request_duration_seconds", map[string]string{
		"method": "WorkflowRunAttempt", "outcome": "ok",
	})
	if !ok || count == 0 {
		t.Fatalf("github request metric method=WorkflowRunAttempt outcome=ok count=%d present=%v, want >0", count, ok)
	}
}
