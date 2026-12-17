package l3

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"slices"
	"testing"
	"time"

	"github.com/wangzw/merge-train/internal/testkit"
)

const (
	cancelTestTimeout    = testkit.HangTimeout
	cancelRequestTimeout = testkit.HangTimeout
	cancelPollInterval   = 200 * time.Millisecond
	cancelOwnerRepo      = "example/project"
)

type cancelStatus struct {
	TargetHead string          `json:"target_head"`
	NextBase   string          `json:"next_base"`
	Segments   []cancelSegment `json:"segments"`
}

type cancelSegment struct {
	SegmentID int64  `json:"segment_id"`
	State     string `json:"state"`
	CheckPR   *int   `json:"check_pr"`
	BlockedBy string `json:"blocked_by"`
}

type cancelSubmitResponse struct {
	SegmentID int64  `json:"segment_id"`
	State     string `json:"state"`
	Position  int    `json:"position"`
}

type cancelResponse struct {
	VoidedSegments []int64 `json:"voided_segments"`
	NextBase       string  `json:"next_base"`
	Cursor         int64   `json:"cursor"`
}

type cancelEventsResponse struct {
	Events []testkit.Event `json:"events"`
}

type cancelRunInfo struct {
	Status     string `json:"status"`
	Conclusion string `json:"conclusion"`
}

func cancelHTTPRequest(t *testing.T, method, target string, payload any) (int, []byte) {
	t.Helper()
	var body io.Reader
	if payload != nil {
		encoded, err := json.Marshal(payload)
		if err != nil {
			t.Fatalf("encoding %s %s body: %v", method, target, err)
		}
		body = bytes.NewReader(encoded)
	}
	request, err := http.NewRequest(method, target, body)
	if err != nil {
		t.Fatalf("building %s %s: %v", method, target, err)
	}
	if payload != nil {
		request.Header.Set("Content-Type", "application/json")
	}
	transport := &http.Transport{Proxy: nil}
	client := &http.Client{Timeout: cancelRequestTimeout, Transport: transport}
	defer transport.CloseIdleConnections()
	response, err := client.Do(request)
	if err != nil {
		t.Fatalf("%s %s: %v", method, target, err)
	}
	defer func() { _ = response.Body.Close() }()
	data, err := io.ReadAll(response.Body)
	if err != nil {
		t.Fatalf("reading %s %s response: %v", method, target, err)
	}
	return response.StatusCode, data
}

func cancelMustRequest(t *testing.T, method, target string, payload any) []byte {
	t.Helper()
	status, body := cancelHTTPRequest(t, method, target, payload)
	if status < 200 || status >= 300 {
		t.Fatalf("%s %s returned %d: %s", method, target, status, body)
	}
	return body
}

func cancelStart(t *testing.T) (*testkit.Harness, string) {
	t.Helper()
	h := testkit.NewHarness(t,
		testkit.WithTier(testkit.TierL3),
		testkit.WithRepoFixture("linear"),
		testkit.WithTimeout(cancelTestTimeout),
		testkit.WithConfigOverride("train.poll-interval", cancelPollInterval),
	)
	base := h.Repo().Head("main")
	h.GitHub().SetProtection("main", testkit.RequiredCheck{Context: "unit", AppID: 1})
	h.GitHub().SetChecks(base, testkit.CheckRun{
		ID: 4101, Name: "unit", AppID: 1, Status: "completed", Conclusion: "success", CheckSuiteID: 4102, HeadSHA: base,
	})
	h.Start()
	cancelSync(t, h)
	return h, base
}

func cancelSync(t *testing.T, h *testkit.Harness) {
	t.Helper()
	cancelMustRequest(t, http.MethodPost, h.BaseURL()+"/api/v1/trains/main/sync", nil)
	h.WaitIdle()
}

func cancelFetchStatus(h *testkit.Harness) (cancelStatus, error) {
	transport := &http.Transport{Proxy: nil}
	client := &http.Client{Timeout: cancelRequestTimeout, Transport: transport}
	defer transport.CloseIdleConnections()
	response, err := client.Get(h.BaseURL() + "/api/v1/trains/main/status")
	if err != nil {
		return cancelStatus{}, err
	}
	defer func() { _ = response.Body.Close() }()
	data, err := io.ReadAll(response.Body)
	if err != nil {
		return cancelStatus{}, err
	}
	if response.StatusCode < 200 || response.StatusCode >= 300 {
		return cancelStatus{}, fmt.Errorf("train.status returned %d: %s", response.StatusCode, data)
	}
	var status cancelStatus
	if err := json.Unmarshal(data, &status); err != nil {
		return cancelStatus{}, fmt.Errorf("decoding train.status: %w", err)
	}
	return status, nil
}

func cancelStatusNow(t *testing.T, h *testkit.Harness) cancelStatus {
	t.Helper()
	status, err := cancelFetchStatus(h)
	if err != nil {
		t.Fatalf("%v", err)
	}
	return status
}

func cancelLookup(status cancelStatus, id int64) (cancelSegment, bool) {
	for _, segment := range status.Segments {
		if segment.SegmentID == id {
			return segment, true
		}
	}
	return cancelSegment{}, false
}

func cancelSegmentNow(t *testing.T, h *testkit.Harness, id int64) cancelSegment {
	t.Helper()
	status := cancelStatusNow(t, h)
	segment, ok := cancelLookup(status, id)
	if !ok {
		t.Fatalf("segment %d not found in status %+v", id, status)
	}
	return segment
}

func cancelWaitSegment(t *testing.T, h *testkit.Harness, id int64, cond func(cancelSegment) bool) cancelSegment {
	t.Helper()
	var got cancelSegment
	h.Eventually(cancelTestTimeout, func() bool {
		status, err := cancelFetchStatus(h)
		if err != nil {
			return false
		}
		segment, ok := cancelLookup(status, id)
		if !ok {
			return false
		}
		if cond == nil || cond(segment) {
			got = segment
			return true
		}
		return false
	})
	return got
}

func cancelWaitChecking(t *testing.T, h *testkit.Harness, id int64) cancelSegment {
	t.Helper()
	h.WaitIdle()
	return cancelWaitSegment(t, h, id, func(segment cancelSegment) bool {
		return segment.State == "checking" && segment.CheckPR != nil
	})
}

func cancelSubmit(t *testing.T, h *testkit.Harness, branch, head, base, tag, requestedBy string) cancelSubmitResponse {
	t.Helper()
	body := cancelMustRequest(t, http.MethodPost, h.BaseURL()+"/api/v1/trains/submit", map[string]any{
		"target":       "main",
		"branch":       branch,
		"head":         head,
		"base":         base,
		"tag":          tag,
		"requested_by": requestedBy,
	})
	var response cancelSubmitResponse
	if err := json.Unmarshal(body, &response); err != nil {
		t.Fatalf("decoding submit response %s: %v", body, err)
	}
	return response
}

func cancelCommitSubmit(t *testing.T, h *testkit.Harness, worktree *testkit.Worktree, branch, base, tag, requestedBy, file string) (cancelSubmitResponse, string) {
	t.Helper()
	head := worktree.Commit(branch, map[string]string{file: branch + "\n"})
	worktree.Push(branch)
	submitted := cancelSubmit(t, h, branch, head, base, tag, requestedBy)
	if submitted.SegmentID <= 0 || submitted.State != "accepted" {
		t.Fatalf("submit %s = %+v, want accepted", branch, submitted)
	}
	return submitted, head
}

func cancelEvents(t *testing.T, h *testkit.Harness) []testkit.Event {
	t.Helper()
	body := cancelMustRequest(t, http.MethodGet, h.BaseURL()+"/api/v1/trains/main/events?since=0&limit=1000", nil)
	var response cancelEventsResponse
	if err := json.Unmarshal(body, &response); err != nil {
		t.Fatalf("decoding events response %s: %v", body, err)
	}
	return response.Events
}

func cancelRequireEvent(t *testing.T, events []testkit.Event, typ string, match func(testkit.Event) bool) testkit.Event {
	t.Helper()
	testkit.RequireEvent(t, events, typ, match)
	for _, event := range events {
		if event.Type == typ && (match == nil || match(event)) {
			return event
		}
	}
	t.Fatalf("event %q not found after RequireEvent", typ)
	return testkit.Event{}
}

func cancelFieldString(t *testing.T, event testkit.Event, key string) string {
	t.Helper()
	value, ok := event.Fields[key]
	if !ok {
		t.Fatalf("event %s missing field %q: %+v", event.Type, key, event.Fields)
	}
	text, ok := value.(string)
	if !ok {
		t.Fatalf("event %s field %q = %#v, want string", event.Type, key, value)
	}
	return text
}

func cancelRequestCount(h *testkit.Harness, method, path string) int {
	count := 0
	for _, request := range h.GitHub().Requests() {
		if request.Method == method && request.Path == path {
			count++
		}
	}
	return count
}

func cancelPullCloseRequested(h *testkit.Harness, number int) bool {
	path := fmt.Sprintf("/repos/%s/pulls/%d", cancelOwnerRepo, number)
	for _, request := range h.GitHub().Requests() {
		if request.Method != http.MethodPatch || request.Path != path {
			continue
		}
		var payload struct {
			State string `json:"state"`
		}
		if err := json.Unmarshal(request.Body, &payload); err != nil {
			continue
		}
		if payload.State == "closed" {
			return true
		}
	}
	return false
}

func cancelFakePulls(t *testing.T, h *testkit.Harness) map[int]string {
	t.Helper()
	body := cancelMustRequest(t, http.MethodGet, h.GitHub().URL()+"/repos/"+cancelOwnerRepo+"/pulls?state=all", nil)
	var pulls []struct {
		Number int    `json:"number"`
		State  string `json:"state"`
	}
	if err := json.Unmarshal(body, &pulls); err != nil {
		t.Fatalf("decoding fake pulls %s: %v", body, err)
	}
	states := make(map[int]string, len(pulls))
	for _, pull := range pulls {
		states[pull.Number] = pull.State
	}
	return states
}

func cancelFakeRun(t *testing.T, h *testkit.Harness, runID int64) cancelRunInfo {
	t.Helper()
	body := cancelMustRequest(t, http.MethodGet, fmt.Sprintf("%s/repos/%s/actions/runs/%d", h.GitHub().URL(), cancelOwnerRepo, runID), nil)
	var info cancelRunInfo
	if err := json.Unmarshal(body, &info); err != nil {
		t.Fatalf("decoding fake run %d %s: %v", runID, body, err)
	}
	return info
}

// TestCancelCascade covers cancelling middle and failed segments with cascade voiding, next_base rollback and cleanup actions.
func TestCancelCascade(t *testing.T) {
	t.Run("cancel middle segment", func(t *testing.T) {
		h, base := cancelStart(t)
		worktree := h.Repo().Worktree("cancel-middle-session")
		branch1 := "train/main/cancel-middle-one"
		branch2 := "train/main/cancel-middle-two"
		branch3 := "train/main/cancel-middle-three"
		submitted1, head1 := cancelCommitSubmit(t, h, worktree, branch1, base, "issue-91", "engineer/session-a", "cancel/one.txt")
		submitted2, head2 := cancelCommitSubmit(t, h, worktree, branch2, head1, "issue-92", "engineer/session-b", "cancel/two.txt")
		submitted3, head3 := cancelCommitSubmit(t, h, worktree, branch3, head2, "issue-93", "engineer/session-c", "cancel/three.txt")
		id1, id2, id3 := submitted1.SegmentID, submitted2.SegmentID, submitted3.SegmentID

		seg1 := cancelWaitChecking(t, h, id1)
		seg2 := cancelWaitChecking(t, h, id2)
		seg3 := cancelWaitChecking(t, h, id3)
		if seg1.CheckPR == nil || seg2.CheckPR == nil || seg3.CheckPR == nil {
			t.Fatalf("missing check requests: %+v %+v %+v", seg1.CheckPR, seg2.CheckPR, seg3.CheckPR)
		}
		pr1, pr2, pr3 := *seg1.CheckPR, *seg2.CheckPR, *seg3.CheckPR

		h.GitHub().SetChecks(head1, testkit.CheckRun{
			ID: 5101, Name: "unit", AppID: 1, Status: "in_progress", CheckSuiteID: 5201, HeadSHA: head1,
		})
		h.GitHub().SetChecks(head2, testkit.CheckRun{
			ID: 5102, Name: "unit", AppID: 1, Status: "in_progress", CheckSuiteID: 5202, HeadSHA: head2,
		})
		h.GitHub().SetChecks(head3, testkit.CheckRun{
			ID: 5103, Name: "unit", AppID: 1, Status: "in_progress", CheckSuiteID: 5203, HeadSHA: head3,
		})
		h.GitHub().SetWorkflowRuns(
			testkit.WorkflowRun{
				ID: 5301, Name: "ci", Event: "pull_request", Status: "in_progress", HeadSHA: head1,
				CheckSuiteID: 5201, RunAttempt: 1, URL: "https://example.test/runs/5301", PullRequests: []int{pr1},
			},
			testkit.WorkflowRun{
				ID: 5302, Name: "ci", Event: "pull_request", Status: "in_progress", HeadSHA: head2,
				CheckSuiteID: 5202, RunAttempt: 1, URL: "https://example.test/runs/5302", PullRequests: []int{pr2},
			},
			testkit.WorkflowRun{
				ID: 5303, Name: "ci", Event: "pull_request", Status: "in_progress", HeadSHA: head3,
				CheckSuiteID: 5203, RunAttempt: 1, URL: "https://example.test/runs/5303", PullRequests: []int{pr3},
			},
		)
		h.GitHub().SetJobs(5301, testkit.Job{ID: 5401, RunID: 5301, Name: "unit", Status: "in_progress"})
		h.GitHub().SetJobs(5302, testkit.Job{ID: 5402, RunID: 5302, Name: "unit", Status: "in_progress"})
		h.GitHub().SetJobs(5303, testkit.Job{ID: 5403, RunID: 5303, Name: "unit", Status: "in_progress"})
		cancelSync(t, h)

		reason := "withdrawing the middle segment"
		cancelBody := cancelMustRequest(t, http.MethodPost,
			fmt.Sprintf("%s/api/v1/trains/segments/%d/cancel", h.BaseURL(), id2),
			map[string]any{"reason": reason, "requested_by": "engineer/session-b"})
		var cancelled cancelResponse
		if err := json.Unmarshal(cancelBody, &cancelled); err != nil {
			t.Fatalf("decoding cancel response %s: %v", cancelBody, err)
		}
		if !slices.Equal(cancelled.VoidedSegments, []int64{id2, id3}) {
			t.Fatalf("cancel voided_segments = %v, want [%d %d]", cancelled.VoidedSegments, id2, id3)
		}
		if cancelled.NextBase != head1 || cancelled.Cursor <= 0 {
			t.Fatalf("cancel response = %+v, want next_base %s", cancelled, head1)
		}
		h.WaitIdle()

		testkit.RequireSegmentState(t, h, int(id1), "checking")
		testkit.RequireSegmentState(t, h, int(id2), "voided")
		testkit.RequireSegmentState(t, h, int(id3), "voided")

		events := cancelEvents(t, h)
		for _, item := range []struct {
			id     int64
			reason string
			branch string
			head   string
		}{
			{id2, "cancelled", branch2, head2},
			{id3, "superseded", branch3, head3},
		} {
			event := cancelRequireEvent(t, events, "segment_voided", func(event testkit.Event) bool {
				return event.SegmentID != nil && *event.SegmentID == item.id
			})
			if cancelFieldString(t, event, "reason") != item.reason ||
				cancelFieldString(t, event, "reason_detail") != reason ||
				cancelFieldString(t, event, "by") != "engineer/session-b" ||
				cancelFieldString(t, event, "next_base") != head1 ||
				cancelFieldString(t, event, "branch") != item.branch ||
				cancelFieldString(t, event, "head") != item.head {
				t.Fatalf("segment_voided for %d = %+v, want reason %s", item.id, event.Fields, item.reason)
			}
		}

		if count := cancelRequestCount(h, http.MethodPost, "/repos/"+cancelOwnerRepo+"/actions/runs/5302/cancel"); count != 1 {
			t.Fatalf("cancel requests for run 5302 = %d, want 1", count)
		}
		if count := cancelRequestCount(h, http.MethodPost, "/repos/"+cancelOwnerRepo+"/actions/runs/5303/cancel"); count != 1 {
			t.Fatalf("cancel requests for run 5303 = %d, want 1", count)
		}
		if count := cancelRequestCount(h, http.MethodPost, "/repos/"+cancelOwnerRepo+"/actions/runs/5301/cancel"); count != 0 {
			t.Fatalf("cancel requests for untouched run 5301 = %d, want 0", count)
		}
		for _, runID := range []int64{5302, 5303} {
			info := cancelFakeRun(t, h, runID)
			if info.Status != "completed" || info.Conclusion != "cancelled" {
				t.Fatalf("fake run %d after cancel = %+v, want completed cancelled", runID, info)
			}
		}
		if info := cancelFakeRun(t, h, 5301); info.Status != "in_progress" {
			t.Fatalf("fake run 5301 after cancel = %+v, want in_progress", info)
		}
		for _, pr := range []int{pr2, pr3} {
			if !cancelPullCloseRequested(h, pr) {
				t.Fatalf("check request %d was not closed", pr)
			}
		}
		if cancelPullCloseRequested(h, pr1) {
			t.Fatalf("check request %d for unaffected segment 1 was closed", pr1)
		}
		pulls := cancelFakePulls(t, h)
		if pulls[pr1] != "open" || pulls[pr2] != "closed" || pulls[pr3] != "closed" {
			t.Fatalf("fake pull states = %v, want %d open and %d/%d closed", pulls, pr1, pr2, pr3)
		}
		for _, item := range []struct {
			branch string
			head   string
		}{{branch1, head1}, {branch2, head2}, {branch3, head3}} {
			if sha, ok := h.Repo().RemoteHead(item.branch); !ok || sha != item.head {
				t.Fatalf("remote branch %s = %s (ok=%t), want preserved %s", item.branch, sha, ok, item.head)
			}
			if count := cancelRequestCount(h, http.MethodDelete, "/repos/"+cancelOwnerRepo+"/git/refs/heads/"+item.branch); count != 0 {
				t.Fatalf("branch delete requests for %s = %d, want 0 on cancel", item.branch, count)
			}
		}

		h.GitHub().SetChecks(head1, testkit.CheckRun{
			ID: 5104, Name: "unit", AppID: 1, Status: "completed", Conclusion: "success", CheckSuiteID: 5201, HeadSHA: head1,
		})
		h.GitHub().SetWorkflowRuns(testkit.WorkflowRun{
			ID: 5301, Name: "ci", Event: "pull_request", Status: "completed", Conclusion: "success", HeadSHA: head1,
			CheckSuiteID: 5201, RunAttempt: 1, URL: "https://example.test/runs/5301", PullRequests: []int{pr1},
		})
		cancelSync(t, h)
		testkit.RequireSegmentState(t, h, int(id1), "landed")

		final := cancelStatusNow(t, h)
		if final.TargetHead != head1 || final.NextBase != head1 || len(final.Segments) != 0 {
			t.Fatalf("final status = %+v, want target/next_base %s with empty queue", final, head1)
		}
		if remote, ok := h.Repo().RemoteHead("main"); !ok || remote != head1 {
			t.Fatalf("remote main after landing segment 1 = %s (ok=%t), want %s", remote, ok, head1)
		}
		testkit.RequireSegmentState(t, h, int(id2), "voided")
		testkit.RequireSegmentState(t, h, int(id3), "voided")
		if sha, ok := h.Repo().RemoteHead(branch2); !ok || sha != head2 {
			t.Fatalf("remote branch %s after predecessor landed = %s (ok=%t), want preserved %s", branch2, sha, ok, head2)
		}
		if sha, ok := h.Repo().RemoteHead(branch3); !ok || sha != head3 {
			t.Fatalf("remote branch %s after predecessor landed = %s (ok=%t), want preserved %s", branch3, sha, ok, head3)
		}
		if sha, ok := h.Repo().RemoteHead(branch1); ok {
			t.Fatalf("remote branch %s still exists at %s after landing", branch1, sha)
		}
		if !cancelPullCloseRequested(h, pr1) {
			t.Fatalf("check request %d was not closed after segment 1 landed", pr1)
		}
		events = cancelEvents(t, h)
		var landedEvents []testkit.Event
		for _, event := range events {
			if event.Type == "segment_landed" {
				landedEvents = append(landedEvents, event)
			}
		}
		if len(landedEvents) != 1 || landedEvents[0].SegmentID == nil || *landedEvents[0].SegmentID != id1 {
			t.Fatalf("segment_landed events = %+v, want only segment %d", landedEvents, id1)
		}
	})

	t.Run("cancel failed segment", func(t *testing.T) {
		h, base := cancelStart(t)
		worktree := h.Repo().Worktree("cancel-failed-session")
		branch1 := "train/main/cancel-failed-one"
		branch2 := "train/main/cancel-failed-two"
		branch3 := "train/main/cancel-failed-three"
		submitted1, head1 := cancelCommitSubmit(t, h, worktree, branch1, base, "issue-94", "engineer/session-a", "cancel/fail-one.txt")
		submitted2, head2 := cancelCommitSubmit(t, h, worktree, branch2, head1, "issue-95", "engineer/session-b", "cancel/fail-two.txt")
		submitted3, head3 := cancelCommitSubmit(t, h, worktree, branch3, head2, "issue-96", "engineer/session-c", "cancel/fail-three.txt")
		id1, id2, id3 := submitted1.SegmentID, submitted2.SegmentID, submitted3.SegmentID

		seg1 := cancelWaitChecking(t, h, id1)
		seg2 := cancelWaitChecking(t, h, id2)
		seg3 := cancelWaitChecking(t, h, id3)
		if seg1.CheckPR == nil || seg2.CheckPR == nil || seg3.CheckPR == nil {
			t.Fatalf("missing check requests: %+v %+v %+v", seg1.CheckPR, seg2.CheckPR, seg3.CheckPR)
		}
		pr1, pr2, pr3 := *seg1.CheckPR, *seg2.CheckPR, *seg3.CheckPR

		h.GitHub().SetChecks(head1, testkit.CheckRun{
			ID: 5601, Name: "unit", AppID: 1, Status: "completed", Conclusion: "failure", CheckSuiteID: 5701, HeadSHA: head1,
		})
		h.GitHub().SetChecks(head2, testkit.CheckRun{
			ID: 5602, Name: "unit", AppID: 1, Status: "completed", Conclusion: "success", CheckSuiteID: 5702, HeadSHA: head2,
		})
		h.GitHub().SetChecks(head3, testkit.CheckRun{
			ID: 5603, Name: "unit", AppID: 1, Status: "in_progress", CheckSuiteID: 5703, HeadSHA: head3,
		})
		h.GitHub().SetWorkflowRuns(
			testkit.WorkflowRun{
				ID: 5801, Name: "ci", Event: "pull_request", Status: "completed", Conclusion: "failure", HeadSHA: head1,
				CheckSuiteID: 5701, RunAttempt: 1, URL: "https://example.test/runs/5801", PullRequests: []int{pr1},
			},
			testkit.WorkflowRun{
				ID: 5802, Name: "ci", Event: "pull_request", Status: "completed", Conclusion: "success", HeadSHA: head2,
				CheckSuiteID: 5702, RunAttempt: 1, URL: "https://example.test/runs/5802", PullRequests: []int{pr2},
			},
			testkit.WorkflowRun{
				ID: 5803, Name: "ci", Event: "pull_request", Status: "in_progress", HeadSHA: head3,
				CheckSuiteID: 5703, RunAttempt: 1, URL: "https://example.test/runs/5803", PullRequests: []int{pr3},
			},
		)
		h.GitHub().SetJobs(5801, testkit.Job{
			ID: 5901, RunID: 5801, Name: "unit", Status: "completed", Conclusion: "failure", URL: "https://example.test/jobs/5901",
		})
		h.GitHub().SetJobs(5802, testkit.Job{ID: 5902, RunID: 5802, Name: "unit", Status: "completed", Conclusion: "success"})
		h.GitHub().SetJobs(5803, testkit.Job{ID: 5903, RunID: 5803, Name: "unit", Status: "in_progress"})
		h.GitHub().SetJobLog(5901, "--- FAIL: TestCancelFailed\n")
		cancelSync(t, h)

		if first := cancelSegmentNow(t, h, id1); first.State != "failed" || first.BlockedBy != "failure_pending" {
			t.Fatalf("segment 1 before cancel = %+v, want failed/failure_pending", first)
		}
		if second := cancelSegmentNow(t, h, id2); second.State != "passed" || second.BlockedBy != "predecessor_not_landed" {
			t.Fatalf("segment 2 before cancel = %+v, want passed/predecessor_not_landed", second)
		}
		if third := cancelSegmentNow(t, h, id3); third.State != "checking" || third.BlockedBy != "waiting_for_check" {
			t.Fatalf("segment 3 before cancel = %+v, want checking/waiting_for_check", third)
		}
		firstStatus := cancelStatusNow(t, h)
		if firstStatus.TargetHead != base || firstStatus.NextBase != head3 {
			t.Fatalf("status before cancel = %+v, want target %s next_base %s", firstStatus, base, head3)
		}

		reason := "predecessor failed; rebuilding from target head"
		cancelBody := cancelMustRequest(t, http.MethodPost,
			fmt.Sprintf("%s/api/v1/trains/segments/%d/cancel", h.BaseURL(), id1),
			map[string]any{"reason": reason, "requested_by": "engineer/session-b"})
		var cancelled cancelResponse
		if err := json.Unmarshal(cancelBody, &cancelled); err != nil {
			t.Fatalf("decoding cancel response %s: %v", cancelBody, err)
		}
		if !slices.Equal(cancelled.VoidedSegments, []int64{id1, id2, id3}) {
			t.Fatalf("cancel voided_segments = %v, want [%d %d %d]", cancelled.VoidedSegments, id1, id2, id3)
		}
		if cancelled.NextBase != base || cancelled.Cursor <= 0 {
			t.Fatalf("cancel response = %+v, want next_base target head %s", cancelled, base)
		}
		h.WaitIdle()

		for _, id := range []int64{id1, id2, id3} {
			testkit.RequireSegmentState(t, h, int(id), "voided")
		}
		events := cancelEvents(t, h)
		for _, item := range []struct {
			id     int64
			reason string
			branch string
			head   string
		}{
			{id1, "cancelled", branch1, head1},
			{id2, "superseded", branch2, head2},
			{id3, "superseded", branch3, head3},
		} {
			event := cancelRequireEvent(t, events, "segment_voided", func(event testkit.Event) bool {
				return event.SegmentID != nil && *event.SegmentID == item.id
			})
			if cancelFieldString(t, event, "reason") != item.reason ||
				cancelFieldString(t, event, "reason_detail") != reason ||
				cancelFieldString(t, event, "by") != "engineer/session-b" ||
				cancelFieldString(t, event, "next_base") != base ||
				cancelFieldString(t, event, "branch") != item.branch ||
				cancelFieldString(t, event, "head") != item.head {
				t.Fatalf("segment_voided for %d = %+v, want reason %s", item.id, event.Fields, item.reason)
			}
		}
		for _, event := range events {
			if event.Type == "segment_landed" {
				t.Fatalf("unexpected segment_landed after cancelling failed predecessor: %+v", event)
			}
		}

		final := cancelStatusNow(t, h)
		if final.TargetHead != base || final.NextBase != base || len(final.Segments) != 0 {
			t.Fatalf("final status = %+v, want target/next_base %s with empty queue", final, base)
		}
		if remote, ok := h.Repo().RemoteHead("main"); !ok || remote != base {
			t.Fatalf("remote main after failed cancel = %s (ok=%t), want %s", remote, ok, base)
		}
		for _, item := range []struct {
			branch string
			head   string
		}{{branch1, head1}, {branch2, head2}, {branch3, head3}} {
			if sha, ok := h.Repo().RemoteHead(item.branch); !ok || sha != item.head {
				t.Fatalf("remote branch %s = %s (ok=%t), want preserved %s", item.branch, sha, ok, item.head)
			}
			if count := cancelRequestCount(h, http.MethodDelete, "/repos/"+cancelOwnerRepo+"/git/refs/heads/"+item.branch); count != 0 {
				t.Fatalf("branch delete requests for %s = %d, want 0", item.branch, count)
			}
		}
		for _, pr := range []int{pr1, pr2, pr3} {
			if !cancelPullCloseRequested(h, pr) {
				t.Fatalf("check request %d was not closed after failed segment cancel", pr)
			}
		}
		pulls := cancelFakePulls(t, h)
		for _, pr := range []int{pr1, pr2, pr3} {
			if pulls[pr] != "closed" {
				t.Fatalf("fake pull %d state = %q, want closed", pr, pulls[pr])
			}
		}
		if count := cancelRequestCount(h, http.MethodPost, "/repos/"+cancelOwnerRepo+"/actions/runs/5803/cancel"); count != 1 {
			t.Fatalf("cancel requests for running run 5803 = %d, want 1", count)
		}
		for _, runID := range []int64{5801, 5802} {
			path := fmt.Sprintf("/repos/%s/actions/runs/%d/cancel", cancelOwnerRepo, runID)
			if count := cancelRequestCount(h, http.MethodPost, path); count != 0 {
				t.Fatalf("cancel requests for finished run %d = %d, want 0", runID, count)
			}
		}
		if info := cancelFakeRun(t, h, 5803); info.Status != "completed" || info.Conclusion != "cancelled" {
			t.Fatalf("fake run 5803 after cancel = %+v, want completed cancelled", info)
		}
	})
}
