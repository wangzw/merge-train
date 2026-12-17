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
	acceptTestTimeout    = testkit.HangTimeout
	acceptRequestTimeout = testkit.HangTimeout
	acceptPollInterval   = time.Hour
	acceptOwnerRepo      = "example/project"
)

type acceptStatus struct {
	TargetHead string          `json:"target_head"`
	NextBase   string          `json:"next_base"`
	Segments   []acceptSegment `json:"segments"`
}

type acceptSegment struct {
	SegmentID int64                  `json:"segment_id"`
	State     string                 `json:"state"`
	CheckPR   *int                   `json:"check_pr"`
	BlockedBy string                 `json:"blocked_by"`
	Failure   *acceptFailureEvidence `json:"failure"`
}

type acceptFailureEvidence struct {
	Checks        []acceptFailureCheck `json:"checks"`
	DiffFiles     []string             `json:"diff_files"`
	DiffFileCount int                  `json:"diff_file_count"`
	Attempts      int                  `json:"attempts"`
}

type acceptFailureCheck struct {
	Check string   `json:"check"`
	Tests []string `json:"tests"`
}

type acceptSubmitResponse struct {
	SegmentID int64  `json:"segment_id"`
	State     string `json:"state"`
	Position  int    `json:"position"`
}

type acceptResponse struct {
	State  string `json:"state"`
	Cursor int64  `json:"cursor"`
}

type acceptEventsResponse struct {
	Events []testkit.Event `json:"events"`
}

func acceptHTTPRequest(t *testing.T, method, target string, payload any) (int, []byte) {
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
	client := &http.Client{Timeout: acceptRequestTimeout, Transport: transport}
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

func acceptMustRequest(t *testing.T, method, target string, payload any) []byte {
	t.Helper()
	status, body := acceptHTTPRequest(t, method, target, payload)
	if status < 200 || status >= 300 {
		t.Fatalf("%s %s returned %d: %s", method, target, status, body)
	}
	return body
}

func acceptStart(t *testing.T) *testkit.Harness {
	t.Helper()
	h := testkit.NewHarness(t,
		testkit.WithTier(testkit.TierL3),
		testkit.WithRepoFixture("linear"),
		testkit.WithTimeout(acceptTestTimeout),
		testkit.WithConfigOverride("train.poll-interval", acceptPollInterval),
	)
	base := h.Repo().Head("main")
	h.GitHub().SetProtection("main", testkit.RequiredCheck{Context: "unit", AppID: 1})
	h.GitHub().SetChecks(base, testkit.CheckRun{
		ID: 6101, Name: "unit", AppID: 1, Status: "completed", Conclusion: "success", CheckSuiteID: 6102, HeadSHA: base,
	})
	h.Start()
	acceptSync(t, h)
	return h
}

func acceptSync(t *testing.T, h *testkit.Harness) {
	t.Helper()
	acceptMustRequest(t, http.MethodPost, h.BaseURL()+"/api/v1/trains/main/sync", nil)
	h.WaitIdle()
}

func acceptFetchStatus(h *testkit.Harness) (acceptStatus, error) {
	transport := &http.Transport{Proxy: nil}
	client := &http.Client{Timeout: acceptRequestTimeout, Transport: transport}
	defer transport.CloseIdleConnections()
	response, err := client.Get(h.BaseURL() + "/api/v1/trains/main/status")
	if err != nil {
		return acceptStatus{}, err
	}
	defer func() { _ = response.Body.Close() }()
	data, err := io.ReadAll(response.Body)
	if err != nil {
		return acceptStatus{}, err
	}
	if response.StatusCode < 200 || response.StatusCode >= 300 {
		return acceptStatus{}, fmt.Errorf("train.status returned %d: %s", response.StatusCode, data)
	}
	var status acceptStatus
	if err := json.Unmarshal(data, &status); err != nil {
		return acceptStatus{}, fmt.Errorf("decoding train.status: %w", err)
	}
	return status, nil
}

func acceptStatusNow(t *testing.T, h *testkit.Harness) acceptStatus {
	t.Helper()
	status, err := acceptFetchStatus(h)
	if err != nil {
		t.Fatalf("%v", err)
	}
	return status
}

func acceptLookup(status acceptStatus, id int64) (acceptSegment, bool) {
	for _, segment := range status.Segments {
		if segment.SegmentID == id {
			return segment, true
		}
	}
	return acceptSegment{}, false
}

func acceptWaitSegment(t *testing.T, h *testkit.Harness, id int64, cond func(acceptSegment) bool) acceptSegment {
	t.Helper()
	var got acceptSegment
	h.Eventually(acceptTestTimeout, func() bool {
		status, err := acceptFetchStatus(h)
		if err != nil {
			return false
		}
		segment, ok := acceptLookup(status, id)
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

func acceptSegmentNow(t *testing.T, h *testkit.Harness, id int64) acceptSegment {
	t.Helper()
	status := acceptStatusNow(t, h)
	segment, ok := acceptLookup(status, id)
	if !ok {
		t.Fatalf("segment %d not found in status %+v", id, status)
	}
	return segment
}

func acceptSubmit(t *testing.T, h *testkit.Harness, branch, head, base, tag, requestedBy string) acceptSubmitResponse {
	t.Helper()
	body := acceptMustRequest(t, http.MethodPost, h.BaseURL()+"/api/v1/trains/submit", map[string]any{
		"target":       "main",
		"branch":       branch,
		"head":         head,
		"base":         base,
		"tag":          tag,
		"requested_by": requestedBy,
	})
	var response acceptSubmitResponse
	if err := json.Unmarshal(body, &response); err != nil {
		t.Fatalf("decoding submit response %s: %v", body, err)
	}
	return response
}

func acceptWaitChecking(t *testing.T, h *testkit.Harness, id int64) acceptSegment {
	t.Helper()
	h.WaitIdle()
	return acceptWaitSegment(t, h, id, func(segment acceptSegment) bool {
		return segment.State == "checking" && segment.CheckPR != nil
	})
}

func acceptEvents(t *testing.T, h *testkit.Harness) []testkit.Event {
	t.Helper()
	body := acceptMustRequest(t, http.MethodGet, h.BaseURL()+"/api/v1/trains/main/events?since=0&limit=1000", nil)
	var response acceptEventsResponse
	if err := json.Unmarshal(body, &response); err != nil {
		t.Fatalf("decoding events response %s: %v", body, err)
	}
	return response.Events
}

func acceptRequireEvent(t *testing.T, events []testkit.Event, typ string, match func(testkit.Event) bool) testkit.Event {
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

func acceptFieldString(t *testing.T, event testkit.Event, key string) string {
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

func acceptFieldBool(t *testing.T, event testkit.Event, key string) bool {
	t.Helper()
	value, ok := event.Fields[key]
	if !ok {
		t.Fatalf("event %s missing field %q: %+v", event.Type, key, event.Fields)
	}
	flag, ok := value.(bool)
	if !ok {
		t.Fatalf("event %s field %q = %#v, want bool", event.Type, key, value)
	}
	return flag
}

func acceptRequestCount(h *testkit.Harness, method, path string) int {
	count := 0
	for _, request := range h.GitHub().Requests() {
		if request.Method == method && request.Path == path {
			count++
		}
	}
	return count
}

func acceptPullCloseRequested(h *testkit.Harness, number int) bool {
	path := fmt.Sprintf("/repos/%s/pulls/%d", acceptOwnerRepo, number)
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

func acceptFakePulls(t *testing.T, h *testkit.Harness) map[int]string {
	t.Helper()
	body := acceptMustRequest(t, http.MethodGet, h.GitHub().URL()+"/repos/"+acceptOwnerRepo+"/pulls?state=all", nil)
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

// TestAcceptFailure covers accepting a failed segment, recording the reason and landing in order.
func TestAcceptFailure(t *testing.T) {
	h := acceptStart(t)
	base := h.Repo().Head("main")
	worktree := h.Repo().Worktree("accept-session")

	branch1 := "train/main/accept-one"
	head1 := worktree.Commit(branch1, map[string]string{"accept/one.txt": "one\n"})
	worktree.Push(branch1)
	submitted1 := acceptSubmit(t, h, branch1, head1, base, "issue-81", "engineer/session-a")
	if submitted1.SegmentID <= 0 || submitted1.State != "accepted" || submitted1.Position != 1 {
		t.Fatalf("first submit = %+v, want accepted at position 1", submitted1)
	}
	checking1 := acceptWaitChecking(t, h, submitted1.SegmentID)
	if checking1.CheckPR == nil {
		t.Fatalf("segment %d has no check request", submitted1.SegmentID)
	}
	pr1 := *checking1.CheckPR
	const acceptJobURL = "https://example.test/jobs/8101"
	h.GitHub().SetChecks(head1, testkit.CheckRun{
		ID: 8111, Name: "unit", AppID: 1, Status: "completed", Conclusion: "failure",
		CheckSuiteID: 8211, HeadSHA: head1, DetailsURL: "https://example.test/checks/8111",
	})
	h.GitHub().SetWorkflowRuns(testkit.WorkflowRun{
		ID: 8311, Name: "ci", Event: "pull_request", Status: "completed", Conclusion: "failure", HeadSHA: head1,
		CheckSuiteID: 8211, RunAttempt: 1, URL: "https://example.test/runs/8311", PullRequests: []int{pr1},
	})
	h.GitHub().SetJobs(8311, testkit.Job{
		ID: 8101, RunID: 8311, Name: "unit", Status: "completed", Conclusion: "failure",
		Labels: []string{"ubuntu-latest"}, URL: acceptJobURL,
	})
	h.GitHub().SetJobLog(8101, "=== RUN   TestAcceptedFailure\n--- FAIL: TestAcceptedFailure (0.01s)\n")
	acceptSync(t, h)
	failed := acceptWaitSegment(t, h, submitted1.SegmentID, func(segment acceptSegment) bool {
		return segment.State == "failed"
	})
	if failed.Failure == nil || len(failed.Failure.Checks) != 1 ||
		!slices.Equal(failed.Failure.Checks[0].Tests, []string{"TestAcceptedFailure"}) ||
		failed.Failure.Attempts != 1 {
		t.Fatalf("segment 1 failure evidence = %+v", failed.Failure)
	}

	branch2 := "train/main/accept-two"
	head2 := worktree.Commit(branch2, map[string]string{"accept/two.txt": "two\n"})
	worktree.Push(branch2)
	submitted2 := acceptSubmit(t, h, branch2, head2, head1, "issue-82", "engineer/session-b")
	if submitted2.SegmentID <= submitted1.SegmentID || submitted2.State != "accepted" || submitted2.Position != 2 {
		t.Fatalf("second submit = %+v, want accepted at position 2", submitted2)
	}
	checking2 := acceptWaitChecking(t, h, submitted2.SegmentID)
	if checking2.CheckPR == nil {
		t.Fatalf("segment %d has no check request", submitted2.SegmentID)
	}
	pr2 := *checking2.CheckPR
	h.GitHub().SetChecks(head2, testkit.CheckRun{
		ID: 8121, Name: "unit", AppID: 1, Status: "completed", Conclusion: "success",
		CheckSuiteID: 8221, HeadSHA: head2,
	})
	h.GitHub().SetWorkflowRuns(
		testkit.WorkflowRun{
			ID: 8311, Name: "ci", Event: "pull_request", Status: "completed", Conclusion: "failure", HeadSHA: head1,
			CheckSuiteID: 8211, RunAttempt: 1, URL: "https://example.test/runs/8311", PullRequests: []int{pr1},
		},
		testkit.WorkflowRun{
			ID: 8321, Name: "ci", Event: "pull_request", Status: "completed", Conclusion: "success", HeadSHA: head2,
			CheckSuiteID: 8221, RunAttempt: 1, URL: "https://example.test/runs/8321", PullRequests: []int{pr2},
		},
	)
	acceptSync(t, h)

	beforeAccept := acceptStatusNow(t, h)
	first := beforeAccept.Segments[0]
	second := beforeAccept.Segments[1]
	if first.SegmentID != submitted1.SegmentID || first.State != "failed" || first.BlockedBy != "failure_pending" {
		t.Fatalf("segment 1 before accept = %+v, want failed/failure_pending", first)
	}
	if second.SegmentID != submitted2.SegmentID || second.State != "passed" || second.BlockedBy != "predecessor_not_landed" {
		t.Fatalf("segment 2 before accept = %+v, want passed blocked by predecessor", second)
	}
	if remote, ok := h.Repo().RemoteHead("main"); !ok || remote != base {
		t.Fatalf("remote main before accept = %s (ok=%t), want %s", remote, ok, base)
	}

	reason := "known flaky test, tracked in issue 52"
	acceptBody := acceptMustRequest(t, http.MethodPost,
		fmt.Sprintf("%s/api/v1/trains/segments/%d/accept", h.BaseURL(), submitted1.SegmentID),
		map[string]any{"reason": reason, "requested_by": "engineer/session-b"})
	var accepted acceptResponse
	if err := json.Unmarshal(acceptBody, &accepted); err != nil {
		t.Fatalf("decoding accept response %s: %v", acceptBody, err)
	}
	if accepted.State != "passed" || accepted.Cursor <= 0 {
		t.Fatalf("accept response = %+v, want passed", accepted)
	}

	events := acceptEvents(t, h)
	passedEvent := acceptRequireEvent(t, events, "segment_passed", func(event testkit.Event) bool {
		return event.SegmentID != nil && *event.SegmentID == submitted1.SegmentID
	})
	if !acceptFieldBool(t, passedEvent, "accepted_failure") || acceptFieldString(t, passedEvent, "reason") != reason {
		t.Fatalf("segment_passed after accept = %+v, want accepted_failure reason %q", passedEvent.Fields, reason)
	}
	if count := acceptRequestCount(h, http.MethodPost, "/repos/"+acceptOwnerRepo+"/actions/runs/8311/rerun-failed-jobs"); count != 0 {
		t.Fatalf("rerun-failed-jobs requests after accept = %d, want 0", count)
	}

	acceptSync(t, h)
	acceptSync(t, h)
	testkit.RequireSegmentState(t, h, int(submitted1.SegmentID), "landed")
	testkit.RequireSegmentState(t, h, int(submitted2.SegmentID), "landed")

	final := acceptStatusNow(t, h)
	if final.TargetHead != head2 || final.NextBase != head2 || len(final.Segments) != 0 {
		t.Fatalf("final status = %+v, want target/next_base %s with empty queue", final, head2)
	}
	if remote, ok := h.Repo().RemoteHead("main"); !ok || remote != head2 {
		t.Fatalf("remote main after landing = %s (ok=%t), want %s", remote, ok, head2)
	}

	events = acceptEvents(t, h)
	var landedEvents []testkit.Event
	for _, event := range events {
		if event.Type == "segment_landed" {
			landedEvents = append(landedEvents, event)
		}
	}
	if len(landedEvents) != 2 {
		t.Fatalf("segment_landed events = %d, want 2", len(landedEvents))
	}
	if landedEvents[0].SegmentID == nil || *landedEvents[0].SegmentID != submitted1.SegmentID ||
		acceptFieldString(t, landedEvents[0], "base") != base ||
		acceptFieldString(t, landedEvents[0], "head") != head1 {
		t.Fatalf("first landed event = %+v, want segment 1 %s..%s", landedEvents[0].Fields, base, head1)
	}
	if landedEvents[1].SegmentID == nil || *landedEvents[1].SegmentID != submitted2.SegmentID ||
		acceptFieldString(t, landedEvents[1], "base") != head1 ||
		acceptFieldString(t, landedEvents[1], "head") != head2 {
		t.Fatalf("second landed event = %+v, want segment 2 %s..%s", landedEvents[1].Fields, head1, head2)
	}
	for _, event := range events {
		if event.Type == "segment_retry_requested" {
			t.Fatalf("unexpected segment_retry_requested after accept: %+v", event)
		}
	}

	for _, item := range []struct {
		branch string
		head   string
		pr     int
	}{{branch1, head1, pr1}, {branch2, head2, pr2}} {
		if !acceptPullCloseRequested(h, item.pr) {
			t.Fatalf("check request %d for %s was not closed", item.pr, item.branch)
		}
		path := "/repos/" + acceptOwnerRepo + "/git/refs/heads/" + item.branch
		if count := acceptRequestCount(h, http.MethodDelete, path); count != 1 {
			t.Fatalf("branch delete requests for %s = %d, want 1", item.branch, count)
		}
		if sha, ok := h.Repo().RemoteHead(item.branch); ok {
			t.Fatalf("remote branch %s still exists at %s", item.branch, sha)
		}
	}
	for number, state := range acceptFakePulls(t, h) {
		if state != "closed" {
			t.Fatalf("fake pull %d state = %q, want closed", number, state)
		}
	}
}
