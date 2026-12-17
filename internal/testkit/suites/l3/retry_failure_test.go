package l3

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/merge-train/internal/testkit"
)

const (
	retryTestTimeout    = testkit.HangTimeout
	retryRequestTimeout = testkit.HangTimeout
	retryPollInterval   = time.Hour
	retryOwnerRepo      = "example/project"
)

type retryStatus struct {
	Target     string         `json:"target"`
	TargetHead string         `json:"target_head"`
	NextBase   string         `json:"next_base"`
	Segments   []retrySegment `json:"segments"`
}

type retrySegment struct {
	SegmentID int64                 `json:"segment_id"`
	State     string                `json:"state"`
	CheckPR   *int                  `json:"check_pr"`
	BlockedBy string                `json:"blocked_by"`
	Failure   *retryFailureEvidence `json:"failure"`
}

type retryFailureEvidence struct {
	Checks        []retryFailureCheck `json:"checks"`
	DiffFiles     []string            `json:"diff_files"`
	DiffFileCount int                 `json:"diff_file_count"`
	Attempts      int                 `json:"attempts"`
}

type retryFailureCheck struct {
	Check      string   `json:"check"`
	AppID      int64    `json:"app_id"`
	Source     string   `json:"source"`
	RunID      *int64   `json:"run_id"`
	Job        *string  `json:"job"`
	Tests      []string `json:"tests"`
	Conclusion *string  `json:"conclusion"`
	State      *string  `json:"state"`
	LogURL     *string  `json:"log_url"`
	TargetURL  *string  `json:"target_url"`
}

type retrySubmitResponse struct {
	SegmentID int64  `json:"segment_id"`
	State     string `json:"state"`
	Position  int    `json:"position"`
}

type retryResponse struct {
	State  string `json:"state"`
	Cursor int64  `json:"cursor"`
}

type retryEventsResponse struct {
	Events []testkit.Event `json:"events"`
}

type retryRunInfo struct {
	RunAttempt int    `json:"run_attempt"`
	Status     string `json:"status"`
	Conclusion string `json:"conclusion"`
}

type retryJobInfo struct {
	ID         int64  `json:"id"`
	Name       string `json:"name"`
	Status     string `json:"status"`
	Conclusion string `json:"conclusion"`
}

type retryJobsEnvelope struct {
	Jobs []retryJobInfo `json:"jobs"`
}

func retryHTTPRequest(t *testing.T, method, target string, payload any) (int, []byte) {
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
	client := &http.Client{Timeout: retryRequestTimeout, Transport: transport}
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

func retryMustRequest(t *testing.T, method, target string, payload any) []byte {
	t.Helper()
	status, body := retryHTTPRequest(t, method, target, payload)
	if status < 200 || status >= 300 {
		t.Fatalf("%s %s returned %d: %s", method, target, status, body)
	}
	return body
}

func retryStart(t *testing.T) *testkit.Harness {
	t.Helper()
	h := testkit.NewHarness(t,
		testkit.WithTier(testkit.TierL3),
		testkit.WithRepoFixture("linear"),
		testkit.WithTimeout(retryTestTimeout),
		testkit.WithConfigOverride("train.poll-interval", retryPollInterval),
	)
	base := h.Repo().Head("main")
	h.GitHub().SetProtection("main",
		testkit.RequiredCheck{Context: "unit", AppID: 1},
		testkit.RequiredCheck{Context: "lint", AppID: 1},
	)
	h.GitHub().SetChecks(base,
		testkit.CheckRun{ID: 8101, Name: "unit", AppID: 1, Status: "completed", Conclusion: "success", CheckSuiteID: 8102},
		testkit.CheckRun{ID: 8103, Name: "lint", AppID: 1, Status: "completed", Conclusion: "success", CheckSuiteID: 8104},
	)
	h.Start()
	retrySync(t, h)
	return h
}

func retrySync(t *testing.T, h *testkit.Harness) {
	t.Helper()
	retryMustRequest(t, http.MethodPost, h.BaseURL()+"/api/v1/trains/main/sync", nil)
	h.WaitIdle()
}

func retryFetchStatus(h *testkit.Harness) (retryStatus, error) {
	transport := &http.Transport{Proxy: nil}
	client := &http.Client{Timeout: retryRequestTimeout, Transport: transport}
	defer transport.CloseIdleConnections()
	response, err := client.Get(h.BaseURL() + "/api/v1/trains/main/status")
	if err != nil {
		return retryStatus{}, err
	}
	defer func() { _ = response.Body.Close() }()
	data, err := io.ReadAll(response.Body)
	if err != nil {
		return retryStatus{}, err
	}
	if response.StatusCode < 200 || response.StatusCode >= 300 {
		return retryStatus{}, fmt.Errorf("train.status returned %d: %s", response.StatusCode, data)
	}
	var status retryStatus
	if err := json.Unmarshal(data, &status); err != nil {
		return retryStatus{}, fmt.Errorf("decoding train.status: %w", err)
	}
	return status, nil
}

func retryStatusNow(t *testing.T, h *testkit.Harness) retryStatus {
	t.Helper()
	status, err := retryFetchStatus(h)
	if err != nil {
		t.Fatalf("%v", err)
	}
	return status
}

func retryLookup(status retryStatus, id int64) (retrySegment, bool) {
	for _, segment := range status.Segments {
		if segment.SegmentID == id {
			return segment, true
		}
	}
	return retrySegment{}, false
}

func retrySegmentNow(t *testing.T, h *testkit.Harness, id int64) retrySegment {
	t.Helper()
	status := retryStatusNow(t, h)
	segment, ok := retryLookup(status, id)
	if !ok {
		t.Fatalf("segment %d not found in status %+v", id, status)
	}
	return segment
}

func retryWaitSegment(t *testing.T, h *testkit.Harness, id int64, cond func(retrySegment) bool) retrySegment {
	t.Helper()
	var got retrySegment
	h.Eventually(retryTestTimeout, func() bool {
		status, err := retryFetchStatus(h)
		if err != nil {
			return false
		}
		segment, ok := retryLookup(status, id)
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

func retrySubmit(t *testing.T, h *testkit.Harness, branch, head, base, tag, requestedBy string) retrySubmitResponse {
	t.Helper()
	body := retryMustRequest(t, http.MethodPost, h.BaseURL()+"/api/v1/trains/submit", map[string]any{
		"target":       "main",
		"branch":       branch,
		"head":         head,
		"base":         base,
		"tag":          tag,
		"requested_by": requestedBy,
	})
	var response retrySubmitResponse
	if err := json.Unmarshal(body, &response); err != nil {
		t.Fatalf("decoding submit response %s: %v", body, err)
	}
	return response
}

func retryWaitChecking(t *testing.T, h *testkit.Harness, id int64) retrySegment {
	t.Helper()
	h.WaitIdle()
	return retryWaitSegment(t, h, id, func(segment retrySegment) bool {
		return segment.State == "checking" && segment.CheckPR != nil
	})
}

func retryEvents(t *testing.T, h *testkit.Harness) []testkit.Event {
	t.Helper()
	body := retryMustRequest(t, http.MethodGet, h.BaseURL()+"/api/v1/trains/main/events?since=0&limit=1000", nil)
	var response retryEventsResponse
	if err := json.Unmarshal(body, &response); err != nil {
		t.Fatalf("decoding events response %s: %v", body, err)
	}
	return response.Events
}

func retryRequireEvent(t *testing.T, events []testkit.Event, typ string, match func(testkit.Event) bool) testkit.Event {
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

func retryFieldString(t *testing.T, event testkit.Event, key string) string {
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

func retryRequestCount(h *testkit.Harness, method, suffix string) int {
	count := 0
	for _, request := range h.GitHub().Requests() {
		if request.Method == method && strings.HasSuffix(request.Path, suffix) {
			count++
		}
	}
	return count
}

func retryFakeRun(t *testing.T, h *testkit.Harness, runID int64) retryRunInfo {
	t.Helper()
	body := retryMustRequest(t, http.MethodGet, fmt.Sprintf("%s/repos/%s/actions/runs/%d", h.GitHub().URL(), retryOwnerRepo, runID), nil)
	var info retryRunInfo
	if err := json.Unmarshal(body, &info); err != nil {
		t.Fatalf("decoding fake run %d %s: %v", runID, body, err)
	}
	return info
}

func retryFakeJobs(t *testing.T, h *testkit.Harness, runID int64) map[int64]retryJobInfo {
	t.Helper()
	body := retryMustRequest(t, http.MethodGet, fmt.Sprintf("%s/repos/%s/actions/runs/%d/jobs", h.GitHub().URL(), retryOwnerRepo, runID), nil)
	var envelope retryJobsEnvelope
	if err := json.Unmarshal(body, &envelope); err != nil {
		t.Fatalf("decoding fake jobs for run %d %s: %v", runID, body, err)
	}
	jobs := make(map[int64]retryJobInfo, len(envelope.Jobs))
	for _, job := range envelope.Jobs {
		jobs[job.ID] = job
	}
	return jobs
}

// TestRetryFailure covers failed segment evidence, retry rerunning only failed jobs and updated evidence on a second failure.
func TestRetryFailure(t *testing.T) {
	h := retryStart(t)
	base := h.Repo().Head("main")
	worktree := h.Repo().Worktree("retry-session")
	branch := "train/main/retry"
	head := worktree.Commit(branch, map[string]string{"internal/cache/eviction.go": "package cache\n"})
	worktree.Push(branch)
	submitted := retrySubmit(t, h, branch, head, base, "issue-52", "engineer/session-a")
	if submitted.SegmentID <= 0 || submitted.State != "accepted" || submitted.Position != 1 {
		t.Fatalf("submit = %+v, want accepted at position 1", submitted)
	}
	checking := retryWaitChecking(t, h, submitted.SegmentID)
	if checking.CheckPR == nil {
		t.Fatalf("segment %d has no check request", submitted.SegmentID)
	}
	pr := *checking.CheckPR

	const (
		runID  = int64(9401)
		runURL = "https://example.test/runs/9401"
		jobURL = "https://example.test/jobs/9501"
	)
	h.GitHub().SetChecks(head,
		testkit.CheckRun{ID: 9201, Name: "unit", AppID: 1, Status: "completed", Conclusion: "failure", CheckSuiteID: 9301, HeadSHA: head, DetailsURL: "https://example.test/checks/9201"},
		testkit.CheckRun{ID: 9202, Name: "lint", AppID: 1, Status: "completed", Conclusion: "success", CheckSuiteID: 9301, HeadSHA: head},
	)
	h.GitHub().SetWorkflowRuns(testkit.WorkflowRun{
		ID: runID, Name: "ci", Event: "pull_request", Status: "completed", Conclusion: "failure", HeadSHA: head,
		CheckSuiteID: 9301, RunAttempt: 1, URL: runURL, PullRequests: []int{pr},
	})
	h.GitHub().SetJobs(runID,
		testkit.Job{ID: 9501, RunID: runID, Name: "unit", Status: "completed", Conclusion: "failure", Labels: []string{"ubuntu-latest"}, URL: jobURL},
		testkit.Job{ID: 9502, RunID: runID, Name: "lint", Status: "completed", Conclusion: "success", Labels: []string{"ubuntu-latest"}, URL: "https://example.test/jobs/9502"},
	)
	h.GitHub().SetJobLog(9501, "=== RUN   TestCacheEviction\n--- FAIL: TestCacheEviction (0.01s)\n")
	retrySync(t, h)

	failed := retryWaitSegment(t, h, submitted.SegmentID, func(segment retrySegment) bool {
		return segment.State == "failed"
	})
	if failed.BlockedBy != "failure_pending" {
		t.Fatalf("failed segment blocked_by = %q, want failure_pending", failed.BlockedBy)
	}
	if failed.Failure == nil || len(failed.Failure.Checks) != 1 {
		t.Fatalf("failed segment evidence = %+v, want one failed check", failed.Failure)
	}
	check := failed.Failure.Checks[0]
	if check.Check != "unit" || check.AppID != 1 || check.Source != "check_run" ||
		check.RunID == nil || *check.RunID != runID ||
		check.Job == nil || *check.Job != "unit" ||
		check.Conclusion == nil || *check.Conclusion != "failure" ||
		check.LogURL == nil || *check.LogURL != jobURL ||
		check.State != nil || check.TargetURL != nil ||
		!slices.Equal(check.Tests, []string{"TestCacheEviction"}) {
		t.Fatalf("initial failure check = %+v", check)
	}
	if !slices.Equal(failed.Failure.DiffFiles, []string{"internal/cache/eviction.go"}) ||
		failed.Failure.DiffFileCount != 1 || failed.Failure.Attempts != 1 {
		t.Fatalf("initial failure diff/attempts = %+v", failed.Failure)
	}
	if count := retryRequestCount(h, http.MethodGet, "/actions/jobs/9501/logs"); count == 0 {
		t.Fatalf("service did not read failed job log 9501")
	}

	retrySync(t, h)
	stillFailed := retrySegmentNow(t, h, submitted.SegmentID)
	if stillFailed.State != "failed" || stillFailed.BlockedBy != "failure_pending" {
		t.Fatalf("failed segment after another tick = %+v, want failed/failure_pending", stillFailed)
	}
	status := retryStatusNow(t, h)
	if status.TargetHead != base {
		t.Fatalf("target head while segment failed = %s, want %s", status.TargetHead, base)
	}
	if remote, ok := h.Repo().RemoteHead("main"); !ok || remote != base {
		t.Fatalf("remote main while segment failed = %s (ok=%t), want %s", remote, ok, base)
	}

	retryBody := retryMustRequest(t, http.MethodPost,
		fmt.Sprintf("%s/api/v1/trains/segments/%d/retry", h.BaseURL(), submitted.SegmentID),
		map[string]any{"requested_by": "engineer/session-a"})
	var retried retryResponse
	if err := json.Unmarshal(retryBody, &retried); err != nil {
		t.Fatalf("decoding retry response %s: %v", retryBody, err)
	}
	if retried.State != "checking" || retried.Cursor <= 0 {
		t.Fatalf("retry response = %+v, want checking", retried)
	}
	h.WaitIdle()

	if count := retryRequestCount(h, http.MethodPost, "/actions/runs/9401/rerun-failed-jobs"); count != 1 {
		t.Fatalf("rerun-failed-jobs requests for run %d = %d, want 1", runID, count)
	}
	if count := retryRequestCount(h, http.MethodPost, "/rerun-failed-jobs"); count != 1 {
		t.Fatalf("total rerun-failed-jobs requests = %d, want 1", count)
	}
	runInfo := retryFakeRun(t, h, runID)
	if runInfo.RunAttempt != 2 || runInfo.Status != "queued" {
		t.Fatalf("fake run after retry = %+v, want attempt 2 queued", runInfo)
	}
	jobs := retryFakeJobs(t, h, runID)
	if job := jobs[9501]; job.Status != "queued" || job.Conclusion != "" {
		t.Fatalf("failed job 9501 after rerun = %+v, want queued", job)
	}
	if job := jobs[9502]; job.Status != "completed" || job.Conclusion != "success" {
		t.Fatalf("successful job 9502 after rerun = %+v, want untouched completed success", job)
	}

	events := retryEvents(t, h)
	retryEvent := retryRequireEvent(t, events, "segment_retry_requested", func(event testkit.Event) bool {
		return event.SegmentID != nil && *event.SegmentID == submitted.SegmentID
	})
	if retryFieldString(t, retryEvent, "requested_by") != "engineer/session-a" {
		t.Fatalf("segment_retry_requested requested_by = %+v", retryEvent.Fields)
	}
	runIDs, ok := retryEvent.Fields["run_ids"].([]any)
	if !ok || len(runIDs) != 1 || runIDs[0] != float64(runID) {
		t.Fatalf("segment_retry_requested run_ids = %#v, want [%d]", retryEvent.Fields["run_ids"], runID)
	}

	h.GitHub().SetChecks(head,
		testkit.CheckRun{ID: 9203, Name: "unit", AppID: 1, Status: "completed", Conclusion: "failure", CheckSuiteID: 9301, HeadSHA: head},
		testkit.CheckRun{ID: 9204, Name: "lint", AppID: 1, Status: "completed", Conclusion: "success", CheckSuiteID: 9301, HeadSHA: head},
	)
	h.GitHub().SetWorkflowRuns(testkit.WorkflowRun{
		ID: runID, Name: "ci", Event: "pull_request", Status: "completed", Conclusion: "failure", HeadSHA: head,
		CheckSuiteID: 9301, RunAttempt: 2, URL: runURL, PullRequests: []int{pr},
	})
	h.GitHub().SetJobs(runID,
		testkit.Job{ID: 9501, RunID: runID, Name: "unit", Status: "completed", Conclusion: "failure", Labels: []string{"ubuntu-latest"}, URL: jobURL},
		testkit.Job{ID: 9502, RunID: runID, Name: "lint", Status: "completed", Conclusion: "success", Labels: []string{"ubuntu-latest"}, URL: "https://example.test/jobs/9502"},
	)
	h.GitHub().SetJobLog(9501, "=== RUN   TestCacheEvictionSecond\n--- FAIL: TestCacheEvictionSecond (0.02s)\n")
	retrySync(t, h)

	second := retryWaitSegment(t, h, submitted.SegmentID, func(segment retrySegment) bool {
		return segment.State == "failed" && segment.Failure != nil && segment.Failure.Attempts == 2
	})
	if second.Failure == nil || len(second.Failure.Checks) != 1 {
		t.Fatalf("second failure evidence = %+v, want one failed check", second.Failure)
	}
	secondCheck := second.Failure.Checks[0]
	if secondCheck.Check != "unit" || secondCheck.Source != "check_run" ||
		secondCheck.RunID == nil || *secondCheck.RunID != runID ||
		secondCheck.Job == nil || *secondCheck.Job != "unit" ||
		secondCheck.Conclusion == nil || *secondCheck.Conclusion != "failure" ||
		secondCheck.LogURL == nil || *secondCheck.LogURL != jobURL ||
		!slices.Equal(secondCheck.Tests, []string{"TestCacheEvictionSecond"}) {
		t.Fatalf("second failure check = %+v", secondCheck)
	}
	if second.Failure.Attempts != 2 || !slices.Equal(second.Failure.DiffFiles, []string{"internal/cache/eviction.go"}) || second.Failure.DiffFileCount != 1 {
		t.Fatalf("second failure summary = %+v", second.Failure)
	}
	if count := retryRequestCount(h, http.MethodPost, "/rerun-failed-jobs"); count != 1 {
		t.Fatalf("rerun-failed-jobs requests after second failure = %d, want still 1", count)
	}

	events = retryEvents(t, h)
	var failedEvents []testkit.Event
	for _, event := range events {
		if event.Type == "segment_failed" && event.SegmentID != nil && *event.SegmentID == submitted.SegmentID {
			failedEvents = append(failedEvents, event)
		}
	}
	if len(failedEvents) != 2 {
		t.Fatalf("segment_failed events = %d, want 2", len(failedEvents))
	}
	failureField, ok := failedEvents[1].Fields["failure"].(map[string]any)
	if !ok || failureField["attempts"] != float64(2) {
		t.Fatalf("latest segment_failed failure = %#v, want attempts 2", failedEvents[1].Fields["failure"])
	}

	rows, err := h.ReadOnlyDB().Query("SELECT test, conclusion, job, log_url FROM failures WHERE segment_id = ? ORDER BY id", submitted.SegmentID)
	if err != nil {
		t.Fatalf("querying failures table: %v", err)
	}
	defer func() { _ = rows.Close() }()
	var failureRowCount int
	for rows.Next() {
		var testName, conclusion, job, logURL string
		if err := rows.Scan(&testName, &conclusion, &job, &logURL); err != nil {
			t.Fatalf("scanning failure row: %v", err)
		}
		failureRowCount++
		if testName != "TestCacheEvictionSecond" || conclusion != "failure" || job != "unit" || logURL != jobURL {
			t.Fatalf("failure row = test %q conclusion %q job %q log_url %q, want updated evidence", testName, conclusion, job, logURL)
		}
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("iterating failure rows: %v", err)
	}
	if failureRowCount != 1 {
		t.Fatalf("failure rows = %d, want 1 updated row", failureRowCount)
	}
}
