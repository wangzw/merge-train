package l2

import (
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/merge-train/internal/testkit"
)

func runAfterVoidCancelRequestCount(h *testkit.Harness, runID int64) int {
	suffix := fmt.Sprintf("/actions/runs/%d/cancel", runID)
	count := 0
	for _, request := range h.GitHub().Requests() {
		if request.Method == http.MethodPost && strings.HasSuffix(request.Path, suffix) {
			count++
		}
	}
	return count
}

// TestRunAppearingAfterVoid checks a workflow run that appears after its segment was voided is recorded, cancelled once, reported as zero runs and excluded from the check wait histogram.
func TestRunAppearingAfterVoid(t *testing.T) {
	poll := 20 * time.Second
	h := frStartHarness(t, testkit.WithConfigOverride("train.poll-interval", poll.String()))
	base := frPrepareTarget(t, h, "main")

	wt := h.Repo().Worktree("appearing-after-void")
	branch := "train/main/appearing-after-void"
	head := wt.Commit(branch, map[string]string{"appearing-after-void.txt": "ok\n"})
	wt.Push(branch)
	segID := frSubmitSegment(t, h, "main", branch, head, base, "appearing-after-void")
	frSync(t, h, "main")

	segment := frFindSegment(t, frStatus(t, h, "main"), segID)
	if segment.State != "checking" {
		t.Fatalf("segment %d state = %q, want checking", segID, segment.State)
	}
	if segment.CheckPR == nil {
		t.Fatalf("segment %d has no check request", segID)
	}

	frPostOK(t, h, http.MethodPost, fmt.Sprintf("/api/v1/trains/segments/%d/cancel", segID), map[string]any{
		"reason":       "void before run appears",
		"requested_by": "ops",
	})
	h.WaitIdle()
	if state := frDBState(t, h, segID); state != "voided" {
		t.Fatalf("segment %d state = %q, want voided", segID, state)
	}
	if closed := frDBInt(t, h, "SELECT COUNT(*) FROM actions WHERE kind = 'close_check_request' AND status = 'done'"); closed < 1 {
		t.Fatalf("closed check_request actions = %d, want at least 1", closed)
	}

	const (
		runID   int64 = 9301
		suiteID int64 = 9102
	)
	runStarted := h.Clock().Now()
	h.GitHub().SetChecks(head, testkit.CheckRun{
		ID: 9101, Name: "unit", AppID: 1, Status: "in_progress",
		CheckSuiteID: suiteID, HeadSHA: head,
	})
	h.GitHub().SetWorkflowRuns(testkit.WorkflowRun{
		ID: runID, Name: "ci", Event: "pull_request", Status: "in_progress",
		HeadSHA: head, HeadBranch: branch, CheckSuiteID: suiteID, RunAttempt: 1,
		StartedAt: runStarted, UpdatedAt: runStarted,
		URL: fmt.Sprintf("https://example.test/runs/%d", runID),
	})

	runAfterAdvancePoll(t, h, poll)
	runAfterAdvancePoll(t, h, poll)
	status, events, problem := frGetEvents(t, h, "main", "0")
	if status != http.StatusOK {
		t.Fatalf("GET train.events status = %d, problem=%v", status, problem)
	}

	if count := runAfterVoidCancelRequestCount(h, runID); count != 1 {
		t.Fatalf("cancel requests for run %d = %d, want exactly 1", runID, count)
	}
	sequence := make([]string, 0, 3)
	for _, event := range events.Events {
		if event.SegmentID == nil || *event.SegmentID != segID {
			continue
		}
		switch event.Type {
		case "segment_voided", "run_started", "run_finished":
			sequence = append(sequence, event.Type)
		}
	}
	wantSequence := []string{"segment_voided", "run_started", "run_finished"}
	if len(sequence) != len(wantSequence) {
		t.Fatalf("segment %d event sequence = %v, want %v; all events=%+v", segID, sequence, wantSequence, events.Events)
	}
	for i := range wantSequence {
		if sequence[i] != wantSequence[i] {
			t.Fatalf("segment %d event sequence = %v, want %v", segID, sequence, wantSequence)
		}
	}

	report, raw := obsGetReport(t, h, "main", nil)
	if report.Checks.Runs != 0 || report.Checks.Failed != 0 {
		t.Fatalf("report checks = %+v, want zero runs; report=%s", report.Checks, raw)
	}
	var performance struct {
		Histograms []struct {
			Name   string            `json:"name"`
			Labels map[string]string `json:"labels"`
			Count  int64             `json:"count"`
		} `json:"histograms"`
	}
	if err := json.Unmarshal(report.Performance, &performance); err != nil {
		t.Fatalf("decoding report performance %s: %v", report.Performance, err)
	}
	foundWait := false
	for _, histogram := range performance.Histograms {
		if histogram.Name == "merge_train_check_wait_seconds" && histogram.Labels["kind"] == "segment" {
			foundWait = true
			if histogram.Count != 0 {
				t.Fatalf("merge_train_check_wait_seconds{kind=segment} count = %d, want 0", histogram.Count)
			}
		}
	}
	if !foundWait {
		t.Fatalf("report performance lacks merge_train_check_wait_seconds{kind=segment}: %s", report.Performance)
	}
}
