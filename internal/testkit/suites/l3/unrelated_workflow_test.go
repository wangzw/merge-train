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
	unrelatedTestTimeout    = testkit.HangTimeout
	unrelatedRequestTimeout = testkit.HangTimeout
	unrelatedPollInterval   = time.Hour
	unrelatedOwnerRepo      = "example/project"
)

type unrelatedStatus struct {
	Target     string             `json:"target"`
	TargetHead string             `json:"target_head"`
	NextBase   string             `json:"next_base"`
	Segments   []unrelatedSegment `json:"segments"`
	Broken     *unrelatedBreakage `json:"broken"`
}

type unrelatedBreakage struct {
	Since   time.Time               `json:"since"`
	Failing []unrelatedFailureCheck `json:"failing"`
}

type unrelatedSegment struct {
	SegmentID int64                     `json:"segment_id"`
	State     string                    `json:"state"`
	CheckPR   *int                      `json:"check_pr"`
	Failure   *unrelatedFailureEvidence `json:"failure"`
}

type unrelatedFailureEvidence struct {
	Checks        []unrelatedFailureCheck `json:"checks"`
	DiffFiles     []string                `json:"diff_files"`
	DiffFileCount int                     `json:"diff_file_count"`
	Attempts      int                     `json:"attempts"`
}

type unrelatedFailureCheck struct {
	Check      string   `json:"check"`
	AppID      int64    `json:"app_id"`
	Source     string   `json:"source"`
	RunID      *int64   `json:"run_id"`
	Job        *string  `json:"job"`
	Tests      []string `json:"tests"`
	Conclusion *string  `json:"conclusion"`
	LogURL     *string  `json:"log_url"`
}

type unrelatedSubmitResponse struct {
	SegmentID int64  `json:"segment_id"`
	State     string `json:"state"`
	Position  int    `json:"position"`
}

type unrelatedRetryResponse struct {
	State string `json:"state"`
}

type unrelatedEventsResponse struct {
	Events []testkit.Event `json:"events"`
}

type unrelatedRunInfo struct {
	RunAttempt int    `json:"run_attempt"`
	Status     string `json:"status"`
}

type unrelatedJobInfo struct {
	ID         int64  `json:"id"`
	Status     string `json:"status"`
	Conclusion string `json:"conclusion"`
}

func unrelatedHTTPRequest(t *testing.T, method, target string, payload any) (int, []byte) {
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
	client := &http.Client{Timeout: unrelatedRequestTimeout, Transport: transport}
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

func unrelatedMustRequest(t *testing.T, method, target string, payload any) []byte {
	t.Helper()
	status, body := unrelatedHTTPRequest(t, method, target, payload)
	if status < 200 || status >= 300 {
		t.Fatalf("%s %s returned %d: %s", method, target, status, body)
	}
	return body
}

func unrelatedHarness(t *testing.T) *testkit.Harness {
	t.Helper()
	return testkit.NewHarness(t,
		testkit.WithTier(testkit.TierL3),
		testkit.WithRepoFixture("linear"),
		testkit.WithTimeout(unrelatedTestTimeout),
		testkit.WithConfigOverride("train.poll-interval", unrelatedPollInterval),
	)
}

func unrelatedSync(t *testing.T, h *testkit.Harness) {
	t.Helper()
	unrelatedMustRequest(t, http.MethodPost, h.BaseURL()+"/api/v1/trains/main/sync", nil)
	h.WaitIdle()
}

func unrelatedFetchStatus(h *testkit.Harness) (unrelatedStatus, error) {
	transport := &http.Transport{Proxy: nil}
	client := &http.Client{Timeout: unrelatedRequestTimeout, Transport: transport}
	defer transport.CloseIdleConnections()
	response, err := client.Get(h.BaseURL() + "/api/v1/trains/main/status")
	if err != nil {
		return unrelatedStatus{}, err
	}
	defer func() { _ = response.Body.Close() }()
	data, err := io.ReadAll(response.Body)
	if err != nil {
		return unrelatedStatus{}, err
	}
	if response.StatusCode < 200 || response.StatusCode >= 300 {
		return unrelatedStatus{}, fmt.Errorf("train.status returned %d: %s", response.StatusCode, data)
	}
	var status unrelatedStatus
	if err := json.Unmarshal(data, &status); err != nil {
		return unrelatedStatus{}, fmt.Errorf("decoding train.status: %w", err)
	}
	return status, nil
}

func unrelatedStatusNow(t *testing.T, h *testkit.Harness) unrelatedStatus {
	t.Helper()
	status, err := unrelatedFetchStatus(h)
	if err != nil {
		t.Fatalf("%v", err)
	}
	return status
}

func unrelatedLookup(status unrelatedStatus, id int64) (unrelatedSegment, bool) {
	for _, segment := range status.Segments {
		if segment.SegmentID == id {
			return segment, true
		}
	}
	return unrelatedSegment{}, false
}

func unrelatedWaitSegment(t *testing.T, h *testkit.Harness, id int64, cond func(unrelatedSegment) bool) unrelatedSegment {
	t.Helper()
	var got unrelatedSegment
	h.Eventually(unrelatedTestTimeout, func() bool {
		status, err := unrelatedFetchStatus(h)
		if err != nil {
			return false
		}
		segment, ok := unrelatedLookup(status, id)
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

func unrelatedSubmit(t *testing.T, h *testkit.Harness, branch, head, base, tag, requestedBy string) unrelatedSubmitResponse {
	t.Helper()
	body := unrelatedMustRequest(t, http.MethodPost, h.BaseURL()+"/api/v1/trains/submit", map[string]any{
		"target":       "main",
		"branch":       branch,
		"head":         head,
		"base":         base,
		"tag":          tag,
		"requested_by": requestedBy,
	})
	var response unrelatedSubmitResponse
	if err := json.Unmarshal(body, &response); err != nil {
		t.Fatalf("decoding submit response %s: %v", body, err)
	}
	return response
}

func unrelatedWaitChecking(t *testing.T, h *testkit.Harness, id int64) unrelatedSegment {
	t.Helper()
	h.WaitIdle()
	return unrelatedWaitSegment(t, h, id, func(segment unrelatedSegment) bool {
		return segment.State == "checking" && segment.CheckPR != nil
	})
}

func unrelatedEvents(t *testing.T, h *testkit.Harness) []testkit.Event {
	t.Helper()
	body := unrelatedMustRequest(t, http.MethodGet, h.BaseURL()+"/api/v1/trains/main/events?since=0&limit=1000", nil)
	var response unrelatedEventsResponse
	if err := json.Unmarshal(body, &response); err != nil {
		t.Fatalf("decoding events response %s: %v", body, err)
	}
	return response.Events
}

func unrelatedRequireEvent(t *testing.T, events []testkit.Event, typ string, match func(testkit.Event) bool) testkit.Event {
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

func unrelatedRequestCount(h *testkit.Harness, method, pathPart string) int {
	count := 0
	for _, request := range h.GitHub().Requests() {
		if request.Method == method && strings.Contains(request.Path, pathPart) {
			count++
		}
	}
	return count
}

func unrelatedSegmentRunIDs(t *testing.T, h *testkit.Harness, segmentID int64) []int64 {
	t.Helper()
	rows, err := h.ReadOnlyDB().Query("SELECT github_run_id FROM runs WHERE segment_id = ? ORDER BY id", segmentID)
	if err != nil {
		t.Fatalf("querying runs for segment %d: %v", segmentID, err)
	}
	defer func() { _ = rows.Close() }()
	var ids []int64
	for rows.Next() {
		var id int64
		if err := rows.Scan(&id); err != nil {
			t.Fatalf("scanning run id: %v", err)
		}
		ids = append(ids, id)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("iterating runs: %v", err)
	}
	return ids
}

func unrelatedSegmentCheckNames(t *testing.T, h *testkit.Harness, segmentID int64) []string {
	t.Helper()
	rows, err := h.ReadOnlyDB().Query("SELECT name FROM check_runs WHERE segment_id = ? ORDER BY id", segmentID)
	if err != nil {
		t.Fatalf("querying check_runs for segment %d: %v", segmentID, err)
	}
	defer func() { _ = rows.Close() }()
	var names []string
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			t.Fatalf("scanning check name: %v", err)
		}
		names = append(names, name)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("iterating check_runs: %v", err)
	}
	return names
}

func unrelatedFailureTests(t *testing.T, h *testkit.Harness, segmentID int64) []string {
	t.Helper()
	rows, err := h.ReadOnlyDB().Query("SELECT test FROM failures WHERE segment_id = ? ORDER BY id", segmentID)
	if err != nil {
		t.Fatalf("querying failures for segment %d: %v", segmentID, err)
	}
	defer func() { _ = rows.Close() }()
	var tests []string
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			t.Fatalf("scanning failure test: %v", err)
		}
		tests = append(tests, name)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("iterating failures: %v", err)
	}
	return tests
}

func unrelatedFakeRun(t *testing.T, h *testkit.Harness, runID int64) unrelatedRunInfo {
	t.Helper()
	body := unrelatedMustRequest(t, http.MethodGet, fmt.Sprintf("%s/repos/%s/actions/runs/%d", h.GitHub().URL(), unrelatedOwnerRepo, runID), nil)
	var info unrelatedRunInfo
	if err := json.Unmarshal(body, &info); err != nil {
		t.Fatalf("decoding fake run %d %s: %v", runID, body, err)
	}
	return info
}

func unrelatedFakeJobs(t *testing.T, h *testkit.Harness, runID int64) map[int64]unrelatedJobInfo {
	t.Helper()
	body := unrelatedMustRequest(t, http.MethodGet, fmt.Sprintf("%s/repos/%s/actions/runs/%d/jobs", h.GitHub().URL(), unrelatedOwnerRepo, runID), nil)
	var envelope struct {
		Jobs []unrelatedJobInfo `json:"jobs"`
	}
	if err := json.Unmarshal(body, &envelope); err != nil {
		t.Fatalf("decoding fake jobs for run %d %s: %v", runID, body, err)
	}
	jobs := make(map[int64]unrelatedJobInfo, len(envelope.Jobs))
	for _, job := range envelope.Jobs {
		jobs[job.ID] = job
	}
	return jobs
}

func unrelatedEventCheckNames(t *testing.T, event testkit.Event) []string {
	t.Helper()
	raw, ok := event.Fields["failing"].([]any)
	if !ok {
		t.Fatalf("event %s failing = %#v, want array", event.Type, event.Fields["failing"])
	}
	names := make([]string, 0, len(raw))
	for _, item := range raw {
		entry, ok := item.(map[string]any)
		if !ok {
			t.Fatalf("event %s failing entry = %#v, want object", event.Type, item)
		}
		name, _ := entry["check"].(string)
		names = append(names, name)
	}
	return names
}

func unrelatedPullCreateCount(h *testkit.Harness) int {
	count := 0
	for _, request := range h.GitHub().Requests() {
		if request.Method == http.MethodPost && request.Path == "/repos/"+unrelatedOwnerRepo+"/pulls" {
			count++
		}
	}
	return count
}

// TestUnrelatedWorkflow covers required-check workflow filtering and push-only target filtering.
func TestUnrelatedWorkflow(t *testing.T) {
	t.Run("declared required checks ignore unrelated segment workflow", func(t *testing.T) {
		h := unrelatedHarness(t)
		base := h.Repo().Head("main")
		h.GitHub().SetProtection("main", testkit.RequiredCheck{Context: "unit", AppID: 1})
		h.GitHub().SetChecks(base, testkit.CheckRun{
			ID: 7111, Name: "unit", AppID: 1, Status: "completed", Conclusion: "success", CheckSuiteID: 7101,
		})
		h.Start()
		unrelatedSync(t, h)

		worktree := h.Repo().Worktree("unrelated-pass-session")
		branch := "train/main/unrelated-pass"
		head := worktree.Commit(branch, map[string]string{"unrelated/pass.txt": "ok\n"})
		worktree.Push(branch)
		submitted := unrelatedSubmit(t, h, branch, head, base, "issue-71", "engineer/session-a")
		checking := unrelatedWaitChecking(t, h, submitted.SegmentID)
		if checking.CheckPR == nil {
			t.Fatalf("segment %d has no check request", submitted.SegmentID)
		}
		pr := *checking.CheckPR

		h.GitHub().SetChecks(head,
			testkit.CheckRun{ID: 7201, Name: "unit", AppID: 1, Status: "completed", Conclusion: "success", CheckSuiteID: 9301, HeadSHA: head},
			testkit.CheckRun{ID: 7202, Name: "deploy", AppID: 2, Status: "completed", Conclusion: "failure", CheckSuiteID: 9601, HeadSHA: head},
		)
		h.GitHub().SetWorkflowRuns(
			testkit.WorkflowRun{
				ID: 9401, Name: "ci", Event: "pull_request", Status: "completed", Conclusion: "success", HeadSHA: head,
				CheckSuiteID: 9301, RunAttempt: 1, URL: "https://example.test/runs/9401", PullRequests: []int{pr},
			},
			testkit.WorkflowRun{
				ID: 9500, Name: "deploy-prod", Event: "pull_request", Status: "completed", Conclusion: "failure", HeadSHA: head,
				CheckSuiteID: 9601, RunAttempt: 1, URL: "https://example.test/runs/9500", PullRequests: []int{pr},
			},
		)
		h.GitHub().SetJobs(9401, testkit.Job{ID: 9501, RunID: 9401, Name: "unit", Status: "completed", Conclusion: "success"})
		h.GitHub().SetJobs(9500, testkit.Job{ID: 9510, RunID: 9500, Name: "unit", Status: "completed", Conclusion: "failure"})
		h.GitHub().SetJobLog(9510, "--- FAIL: TestUnrelatedDeploy\n")
		unrelatedSync(t, h)
		testkit.RequireSegmentState(t, h, int(submitted.SegmentID), "landed")

		if ids := unrelatedSegmentRunIDs(t, h, submitted.SegmentID); !slices.Equal(ids, []int64{9401}) {
			t.Fatalf("recorded runs = %v, want only required run 9401", ids)
		}
		if names := unrelatedSegmentCheckNames(t, h, submitted.SegmentID); !slices.Equal(names, []string{"unit"}) {
			t.Fatalf("recorded check names = %v, want only unit", names)
		}
		if tests := unrelatedFailureTests(t, h, submitted.SegmentID); len(tests) != 0 {
			t.Fatalf("failure rows = %v, want none for unrelated failure", tests)
		}
		if count := unrelatedRequestCount(h, http.MethodGet, "/actions/jobs/9510/logs"); count != 0 {
			t.Fatalf("unrelated job log requests = %d, want 0", count)
		}
		if count := unrelatedRequestCount(h, http.MethodPost, "/rerun-failed-jobs"); count != 0 {
			t.Fatalf("rerun-failed-jobs requests = %d, want 0", count)
		}

		events := unrelatedEvents(t, h)
		for _, event := range events {
			if event.Type == "segment_failed" && event.SegmentID != nil && *event.SegmentID == submitted.SegmentID {
				t.Fatalf("unexpected segment_failed for unrelated workflow: %+v", event)
			}
		}
		unrelatedRequireEvent(t, events, "segment_passed", func(event testkit.Event) bool {
			return event.SegmentID != nil && *event.SegmentID == submitted.SegmentID
		})
		status := unrelatedStatusNow(t, h)
		if status.TargetHead != head || status.Broken != nil {
			t.Fatalf("final status = %+v, want healthy target at %s", status, head)
		}
	})

	t.Run("declared required checks ignore unrelated target workflow", func(t *testing.T) {
		h := unrelatedHarness(t)
		base := h.Repo().Head("main")
		h.GitHub().SetProtection("main", testkit.RequiredCheck{Context: "unit", AppID: 1})
		h.GitHub().SetChecks(base,
			testkit.CheckRun{ID: 7301, Name: "unit", AppID: 1, Status: "completed", Conclusion: "success", CheckSuiteID: 7302, HeadSHA: base},
			testkit.CheckRun{ID: 7303, Name: "deploy", AppID: 2, Status: "completed", Conclusion: "failure", CheckSuiteID: 9601, HeadSHA: base},
		)
		h.GitHub().SetWorkflowRuns(
			testkit.WorkflowRun{
				ID: 9100, Name: "ci", Event: "push", Status: "completed", Conclusion: "success", HeadSHA: base,
				CheckSuiteID: 7302, RunAttempt: 1, URL: "https://example.test/runs/9100",
			},
			testkit.WorkflowRun{
				ID: 9500, Name: "deploy-prod", Event: "push", Status: "completed", Conclusion: "failure", HeadSHA: base,
				CheckSuiteID: 9601, RunAttempt: 1, URL: "https://example.test/runs/9500",
			},
		)
		h.GitHub().SetJobs(9100, testkit.Job{ID: 9101, RunID: 9100, Name: "unit", Status: "completed", Conclusion: "success"})
		h.GitHub().SetJobs(9500, testkit.Job{ID: 9510, RunID: 9500, Name: "unit", Status: "completed", Conclusion: "failure"})
		h.GitHub().SetJobLog(9510, "--- FAIL: TestTargetUnrelated\n")
		h.Start()
		unrelatedSync(t, h)

		status := unrelatedStatusNow(t, h)
		if status.Broken != nil {
			t.Fatalf("target broken by unrelated workflow: %+v", status.Broken)
		}
		events := unrelatedEvents(t, h)
		for _, event := range events {
			if event.Type == "target_breakage_opened" {
				t.Fatalf("unexpected target_breakage_opened from unrelated workflow: %+v", event)
			}
		}
		if count := unrelatedRequestCount(h, http.MethodGet, "/actions/jobs/9510/logs"); count != 0 {
			t.Fatalf("unrelated target job log requests = %d, want 0", count)
		}

		worktree := h.Repo().Worktree("unrelated-target-session")
		branch := "train/main/unrelated-target"
		head := worktree.Commit(branch, map[string]string{"unrelated/target.txt": "ok\n"})
		worktree.Push(branch)
		submitted := unrelatedSubmit(t, h, branch, head, base, "issue-72", "engineer/session-a")
		if submitted.SegmentID <= 0 || submitted.State != "accepted" || submitted.Position != 1 {
			t.Fatalf("ordinary submit under healthy target = %+v, want accepted at position 1", submitted)
		}
	})

	t.Run("unrelated run with same job name is not evidence or rerun target", func(t *testing.T) {
		h := unrelatedHarness(t)
		base := h.Repo().Head("main")
		h.GitHub().SetProtection("main", testkit.RequiredCheck{Context: "unit", AppID: 1})
		h.GitHub().SetChecks(base, testkit.CheckRun{
			ID: 7401, Name: "unit", AppID: 1, Status: "completed", Conclusion: "success", CheckSuiteID: 7402, HeadSHA: base,
		})
		h.Start()
		unrelatedSync(t, h)

		worktree := h.Repo().Worktree("unrelated-same-job-session")
		branch := "train/main/unrelated-same-job"
		head := worktree.Commit(branch, map[string]string{"unrelated/same-job.txt": "change\n"})
		worktree.Push(branch)
		submitted := unrelatedSubmit(t, h, branch, head, base, "issue-73", "engineer/session-a")
		checking := unrelatedWaitChecking(t, h, submitted.SegmentID)
		if checking.CheckPR == nil {
			t.Fatalf("segment %d has no check request", submitted.SegmentID)
		}
		pr := *checking.CheckPR
		const requiredJobURL = "https://example.test/jobs/required-unit"
		const unrelatedJobURL = "https://example.test/jobs/unrelated-unit"

		h.GitHub().SetChecks(head,
			testkit.CheckRun{ID: 7501, Name: "unit", AppID: 1, Status: "completed", Conclusion: "failure", CheckSuiteID: 9301, HeadSHA: head},
			testkit.CheckRun{ID: 7502, Name: "deploy", AppID: 2, Status: "completed", Conclusion: "failure", CheckSuiteID: 9601, HeadSHA: head},
		)
		h.GitHub().SetWorkflowRuns(
			testkit.WorkflowRun{
				ID: 9401, Name: "ci", Event: "pull_request", Status: "completed", Conclusion: "failure", HeadSHA: head,
				CheckSuiteID: 9301, RunAttempt: 1, URL: "https://example.test/runs/9401", PullRequests: []int{pr},
			},
			testkit.WorkflowRun{
				ID: 9500, Name: "deploy-prod", Event: "pull_request", Status: "completed", Conclusion: "failure", HeadSHA: head,
				CheckSuiteID: 9601, RunAttempt: 1, URL: "https://example.test/runs/9500", PullRequests: []int{pr},
			},
		)
		h.GitHub().SetJobs(9401, testkit.Job{ID: 9501, RunID: 9401, Name: "unit", Status: "completed", Conclusion: "failure", URL: requiredJobURL})
		h.GitHub().SetJobs(9500, testkit.Job{ID: 9510, RunID: 9500, Name: "unit", Status: "completed", Conclusion: "failure", URL: unrelatedJobURL})
		h.GitHub().SetJobLog(9501, "--- FAIL: TestRequiredUnit\n")
		h.GitHub().SetJobLog(9510, "--- FAIL: TestUnrelatedUnit\n")
		unrelatedSync(t, h)

		failed := unrelatedWaitSegment(t, h, submitted.SegmentID, func(segment unrelatedSegment) bool {
			return segment.State == "failed"
		})
		if failed.Failure == nil || len(failed.Failure.Checks) != 1 {
			t.Fatalf("failure evidence = %+v, want one required check", failed.Failure)
		}
		check := failed.Failure.Checks[0]
		if check.Check != "unit" || check.RunID == nil || *check.RunID != 9401 ||
			check.Job == nil || *check.Job != "unit" ||
			check.LogURL == nil || *check.LogURL != requiredJobURL ||
			!slices.Equal(check.Tests, []string{"TestRequiredUnit"}) {
			t.Fatalf("failure check = %+v, want evidence from required run 9401", check)
		}
		if ids := unrelatedSegmentRunIDs(t, h, submitted.SegmentID); !slices.Equal(ids, []int64{9401}) {
			t.Fatalf("recorded runs = %v, want only required run 9401", ids)
		}
		if tests := unrelatedFailureTests(t, h, submitted.SegmentID); !slices.Equal(tests, []string{"TestRequiredUnit"}) {
			t.Fatalf("failure rows = %v, want only required test", tests)
		}
		if count := unrelatedRequestCount(h, http.MethodGet, "/actions/jobs/9510/logs"); count != 0 {
			t.Fatalf("unrelated job log requests = %d, want 0", count)
		}

		retryBody := unrelatedMustRequest(t, http.MethodPost,
			fmt.Sprintf("%s/api/v1/trains/segments/%d/retry", h.BaseURL(), submitted.SegmentID),
			map[string]any{"requested_by": "engineer/session-a"})
		var retried unrelatedRetryResponse
		if err := json.Unmarshal(retryBody, &retried); err != nil {
			t.Fatalf("decoding retry response %s: %v", retryBody, err)
		}
		if retried.State != "checking" {
			t.Fatalf("retry state = %q, want checking", retried.State)
		}
		h.WaitIdle()

		requiredReruns := 0
		unrelatedReruns := 0
		for _, request := range h.GitHub().Requests() {
			if request.Method != http.MethodPost || !strings.HasSuffix(request.Path, "/rerun-failed-jobs") {
				continue
			}
			switch {
			case strings.Contains(request.Path, "/actions/runs/9401/"):
				requiredReruns++
			case strings.Contains(request.Path, "/actions/runs/9500/"):
				unrelatedReruns++
			default:
				t.Fatalf("unexpected rerun request %s %s", request.Method, request.Path)
			}
		}
		if requiredReruns != 1 || unrelatedReruns != 0 {
			t.Fatalf("rerun requests required/unrelated = %d/%d, want 1/0", requiredReruns, unrelatedReruns)
		}
		requiredRun := unrelatedFakeRun(t, h, 9401)
		if requiredRun.RunAttempt != 2 {
			t.Fatalf("required run attempt = %d, want 2", requiredRun.RunAttempt)
		}
		unrelatedRun := unrelatedFakeRun(t, h, 9500)
		if unrelatedRun.RunAttempt != 1 {
			t.Fatalf("unrelated run attempt = %d, want unchanged 1", unrelatedRun.RunAttempt)
		}
		if job := unrelatedFakeJobs(t, h, 9401)[9501]; job.Status != "queued" {
			t.Fatalf("required job status = %q, want queued", job.Status)
		}
		if job := unrelatedFakeJobs(t, h, 9500)[9510]; job.Status != "completed" || job.Conclusion != "failure" {
			t.Fatalf("unrelated job after retry = %+v, want untouched failure", job)
		}
	})

	t.Run("no protection ignores non-push target workflows and checks every push check", func(t *testing.T) {
		h := unrelatedHarness(t)
		base := h.Repo().Head("main")
		h.GitHub().SetChecks(base,
			testkit.CheckRun{ID: 9711, Name: "unit", AppID: 1, Status: "completed", Conclusion: "success", CheckSuiteID: 9701, HeadSHA: base},
			testkit.CheckRun{ID: 9712, Name: "lint", AppID: 1, Status: "completed", Conclusion: "success", CheckSuiteID: 9702, HeadSHA: base},
			testkit.CheckRun{ID: 9713, Name: "nightly", AppID: 1, Status: "completed", Conclusion: "failure", CheckSuiteID: 9703, HeadSHA: base},
			testkit.CheckRun{ID: 9714, Name: "manual", AppID: 1, Status: "completed", Conclusion: "failure", CheckSuiteID: 9704, HeadSHA: base},
		)
		h.GitHub().SetWorkflowRuns(
			testkit.WorkflowRun{ID: 9801, Name: "ci", Event: "push", Status: "completed", Conclusion: "success", HeadSHA: base, CheckSuiteID: 9701, RunAttempt: 1, URL: "https://example.test/runs/9801"},
			testkit.WorkflowRun{ID: 9802, Name: "lint", Event: "push", Status: "completed", Conclusion: "success", HeadSHA: base, CheckSuiteID: 9702, RunAttempt: 1, URL: "https://example.test/runs/9802"},
			testkit.WorkflowRun{ID: 9803, Name: "nightly", Event: "schedule", Status: "completed", Conclusion: "failure", HeadSHA: base, CheckSuiteID: 9703, RunAttempt: 1, URL: "https://example.test/runs/9803"},
			testkit.WorkflowRun{ID: 9804, Name: "manual", Event: "workflow_dispatch", Status: "completed", Conclusion: "failure", HeadSHA: base, CheckSuiteID: 9704, RunAttempt: 1, URL: "https://example.test/runs/9804"},
		)
		h.GitHub().SetJobs(9801, testkit.Job{ID: 9811, RunID: 9801, Name: "unit", Status: "completed", Conclusion: "success"})
		h.GitHub().SetJobs(9802, testkit.Job{ID: 9812, RunID: 9802, Name: "lint", Status: "completed", Conclusion: "success"})
		h.GitHub().SetJobs(9803, testkit.Job{ID: 9813, RunID: 9803, Name: "nightly", Status: "completed", Conclusion: "failure", URL: "https://example.test/jobs/9813"})
		h.GitHub().SetJobs(9804, testkit.Job{ID: 9814, RunID: 9804, Name: "manual", Status: "completed", Conclusion: "failure", URL: "https://example.test/jobs/9814"})
		h.GitHub().SetJobLog(9813, "--- FAIL: TestNightly\n")
		h.GitHub().SetJobLog(9814, "--- FAIL: TestManual\n")
		h.Start()
		unrelatedSync(t, h)

		status := unrelatedStatusNow(t, h)
		if status.Broken != nil {
			t.Fatalf("target broken by schedule or workflow_dispatch failure: %+v", status.Broken)
		}
		events := unrelatedEvents(t, h)
		for _, event := range events {
			if event.Type == "target_breakage_opened" {
				t.Fatalf("unexpected target_breakage_opened from non-push workflows: %+v", event)
			}
		}

		h.GitHub().SetChecks(base,
			testkit.CheckRun{ID: 9711, Name: "unit", AppID: 1, Status: "completed", Conclusion: "success", CheckSuiteID: 9701, HeadSHA: base},
			testkit.CheckRun{ID: 9722, Name: "lint", AppID: 1, Status: "completed", Conclusion: "failure", CheckSuiteID: 9702, HeadSHA: base},
			testkit.CheckRun{ID: 9713, Name: "nightly", AppID: 1, Status: "completed", Conclusion: "failure", CheckSuiteID: 9703, HeadSHA: base},
			testkit.CheckRun{ID: 9714, Name: "manual", AppID: 1, Status: "completed", Conclusion: "failure", CheckSuiteID: 9704, HeadSHA: base},
		)
		h.GitHub().SetWorkflowRuns(
			testkit.WorkflowRun{ID: 9801, Name: "ci", Event: "push", Status: "completed", Conclusion: "success", HeadSHA: base, CheckSuiteID: 9701, RunAttempt: 1, URL: "https://example.test/runs/9801"},
			testkit.WorkflowRun{ID: 9802, Name: "lint", Event: "push", Status: "completed", Conclusion: "failure", HeadSHA: base, CheckSuiteID: 9702, RunAttempt: 1, URL: "https://example.test/runs/9802"},
			testkit.WorkflowRun{ID: 9803, Name: "nightly", Event: "schedule", Status: "completed", Conclusion: "failure", HeadSHA: base, CheckSuiteID: 9703, RunAttempt: 1, URL: "https://example.test/runs/9803"},
			testkit.WorkflowRun{ID: 9804, Name: "manual", Event: "workflow_dispatch", Status: "completed", Conclusion: "failure", HeadSHA: base, CheckSuiteID: 9704, RunAttempt: 1, URL: "https://example.test/runs/9804"},
		)
		h.GitHub().SetJobs(9802, testkit.Job{ID: 9812, RunID: 9802, Name: "lint", Status: "completed", Conclusion: "failure", URL: "https://example.test/jobs/9812"})
		h.GitHub().SetJobLog(9812, "--- FAIL: TestLint\n")
		unrelatedSync(t, h)

		h.Eventually(unrelatedTestTimeout, func() bool {
			current, err := unrelatedFetchStatus(h)
			return err == nil && current.Broken != nil
		})
		broken := unrelatedStatusNow(t, h)
		if broken.Broken == nil {
			t.Fatalf("target not broken after push check failure: %+v", broken)
		}
		var failingNames []string
		for _, failing := range broken.Broken.Failing {
			failingNames = append(failingNames, failing.Check)
		}
		if !slices.Equal(failingNames, []string{"lint"}) {
			t.Fatalf("broken failing checks = %v, want only push check lint", failingNames)
		}
		events = unrelatedEvents(t, h)
		opened := unrelatedRequireEvent(t, events, "target_breakage_opened", nil)
		if names := unrelatedEventCheckNames(t, opened); !slices.Equal(names, []string{"lint"}) {
			t.Fatalf("target_breakage_opened failing = %v, want only lint", names)
		}
		if count := unrelatedPullCreateCount(h); count != 0 {
			t.Fatalf("check request create requests = %d, want 0 for target-only checks", count)
		}
	})
}
