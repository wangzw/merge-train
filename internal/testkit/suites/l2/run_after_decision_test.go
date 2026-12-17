package l2

import (
	"context"
	"fmt"
	"net/http"
	"testing"
	"time"

	"github.com/wangzw/merge-train/internal/testkit"
)

func runAfterWaitForPollTimers(t *testing.T, h *testkit.Harness, poll time.Duration, what string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), testkit.HangTimeout)
	defer cancel()
	deadline := h.Clock().Now().Add(poll)
	if err := h.Clock().WaitForWaiters(ctx, deadline, 3); err != nil {
		t.Fatalf("waiting for %s timers at %v: %v", what, deadline, err)
	}
}

func runAfterAdvancePoll(t *testing.T, h *testkit.Harness, poll time.Duration) {
	t.Helper()
	runAfterWaitForPollTimers(t, h, poll, "poll")
	h.Clock().Advance(poll)
	runAfterWaitForPollTimers(t, h, poll, "next poll")
	h.WaitIdle()
}

// TestRunEndingAfterDecision checks a workflow run finishing after its segment landed is backfilled, reported once and emits one run_finished event.
func TestRunEndingAfterDecision(t *testing.T) {
	poll := 20 * time.Second
	h := frStartHarness(t, testkit.WithConfigOverride("train.poll-interval", poll.String()))
	base := frPrepareTarget(t, h, "main")

	wt := h.Repo().Worktree("after-decision")
	branch := "train/main/after-decision"
	head := wt.Commit(branch, map[string]string{"after-decision.txt": "ok\n"})
	wt.Push(branch)
	segID := frSubmitSegment(t, h, "main", branch, head, base, "after-decision")
	frSync(t, h, "main")

	segment := frFindSegment(t, frStatus(t, h, "main"), segID)
	if segment.State != "checking" {
		t.Fatalf("segment %d state = %q, want checking", segID, segment.State)
	}
	if segment.CheckPR == nil {
		t.Fatalf("segment %d has no check request", segID)
	}
	pr := *segment.CheckPR

	runStarted := frClockStart.Add(-2 * time.Minute)
	updatedAt := frClockStart.Add(-time.Minute)
	const (
		runID   int64 = 9101
		suiteID int64 = 9002
	)
	h.GitHub().SetChecks(head, testkit.CheckRun{
		ID: 9001, Name: "unit", AppID: 1, Status: "completed", Conclusion: "success",
		CheckSuiteID: suiteID, HeadSHA: head,
	})
	h.GitHub().SetWorkflowRuns(testkit.WorkflowRun{
		ID: runID, Name: "ci", Event: "pull_request", Status: "in_progress",
		HeadSHA: head, CheckSuiteID: suiteID, RunAttempt: 1,
		StartedAt: runStarted, UpdatedAt: runStarted,
		URL: fmt.Sprintf("https://example.test/runs/%d", runID), PullRequests: []int{pr},
	})
	for i := 0; i < 5; i++ {
		frSync(t, h, "main")
		if frDBState(t, h, segID) == "landed" {
			break
		}
	}
	if state := frDBState(t, h, segID); state != "landed" {
		t.Fatalf("segment %d state = %q, want landed", segID, state)
	}
	initial, _ := obsGetReport(t, h, "main", nil)
	if initial.Checks.Runs != 0 {
		t.Fatalf("checks.runs before run ends = %d, want 0", initial.Checks.Runs)
	}

	h.GitHub().SetWorkflowRuns(testkit.WorkflowRun{
		ID: runID, Name: "ci", Event: "pull_request", Status: "completed", Conclusion: "success",
		HeadSHA: head, CheckSuiteID: suiteID, RunAttempt: 1,
		StartedAt: runStarted, UpdatedAt: updatedAt,
		URL: fmt.Sprintf("https://example.test/runs/%d", runID), PullRequests: []int{pr},
	})
	runAfterAdvancePoll(t, h, poll)
	report, _ := obsGetReport(t, h, "main", nil)
	wantMedian := int64(updatedAt.Sub(runStarted) / time.Second)
	if report.Checks.Runs != 1 || report.Checks.Passed != 1 || report.Checks.Failed != 0 {
		t.Fatalf("checks = %+v, want 1 passed run", report.Checks)
	}
	if report.Checks.MedianRunSeconds != wantMedian {
		t.Fatalf("median_run_seconds = %d, want %d", report.Checks.MedianRunSeconds, wantMedian)
	}
	if report.Rates.FirstPassNumerator != 1 || report.Rates.FirstPassDenominator != 1 {
		t.Fatalf("first pass = %d/%d, want 1/1", report.Rates.FirstPassNumerator, report.Rates.FirstPassDenominator)
	}

	status, events, problem := frGetEvents(t, h, "main", "0")
	if status != http.StatusOK {
		t.Fatalf("GET train.events status = %d, problem=%v", status, problem)
	}
	var runFinished []testkit.Event
	for _, event := range events.Events {
		if event.Type == "run_finished" {
			runFinished = append(runFinished, event)
		}
	}
	if len(runFinished) != 1 {
		t.Fatalf("run_finished events = %d, want 1", len(runFinished))
	}
	event := runFinished[0]
	rawEnded, ok := event.Fields["ended_at"]
	if !ok {
		t.Fatalf("run_finished event lacks ended_at: %+v", event)
	}
	endedText, ok := rawEnded.(string)
	if !ok {
		t.Fatalf("run_finished ended_at = %#v, want RFC3339 string", rawEnded)
	}
	endedAt, err := time.Parse(time.RFC3339Nano, endedText)
	if err != nil {
		t.Fatalf("parsing ended_at %q: %v", endedText, err)
	}
	if !endedAt.Equal(updatedAt) {
		t.Fatalf("run_finished ended_at = %v, want %v", endedAt, updatedAt)
	}
	if got := fmt.Sprint(event.Fields["conclusion"]); got != "success" {
		t.Fatalf("run_finished conclusion = %q, want success", got)
	}
}
