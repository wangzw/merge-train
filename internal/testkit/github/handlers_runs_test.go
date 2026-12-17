package github

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"reflect"
	"regexp"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/wangzw/merge-train/internal/testkit/clock"
)

type runsTestPullRequestRef struct {
	Number int `json:"number"`
}

type runsTestWorkflowRun struct {
	ID           int64                    `json:"id"`
	Name         string                   `json:"name"`
	Event        string                   `json:"event"`
	Status       string                   `json:"status"`
	Conclusion   *string                  `json:"conclusion"`
	HeadSHA      string                   `json:"head_sha"`
	HeadBranch   *string                  `json:"head_branch"`
	CheckSuiteID int64                    `json:"check_suite_id"`
	RunAttempt   int                      `json:"run_attempt"`
	RunStartedAt *string                  `json:"run_started_at"`
	UpdatedAt    *string                  `json:"updated_at"`
	HTMLURL      string                   `json:"html_url"`
	PullRequests []runsTestPullRequestRef `json:"pull_requests"`
}

type runsTestRunsResponse struct {
	TotalCount   int                   `json:"total_count"`
	WorkflowRuns []runsTestWorkflowRun `json:"workflow_runs"`
}

type runsTestStep struct {
	Name       string  `json:"name"`
	Status     string  `json:"status"`
	Conclusion *string `json:"conclusion"`
}

type runsTestJob struct {
	ID         int64          `json:"id"`
	RunID      int64          `json:"run_id"`
	Name       string         `json:"name"`
	Status     string         `json:"status"`
	Conclusion *string        `json:"conclusion"`
	Labels     []string       `json:"labels"`
	Steps      []runsTestStep `json:"steps"`
	HTMLURL    string         `json:"html_url"`
}

type runsTestJobsResponse struct {
	TotalCount int           `json:"total_count"`
	Jobs       []runsTestJob `json:"jobs"`
}

type runsTestRunnerLabel struct {
	Name string `json:"name"`
}

type runsTestRunner struct {
	ID     int64                 `json:"id"`
	Name   string                `json:"name"`
	Status string                `json:"status"`
	Busy   bool                  `json:"busy"`
	Labels []runsTestRunnerLabel `json:"labels"`
}

type runsTestRunnersResponse struct {
	TotalCount int              `json:"total_count"`
	Runners    []runsTestRunner `json:"runners"`
}

var runsTestStrongETag = regexp.MustCompile(`^"[0-9a-f]{64}"$`)

func runsTestDecodeWorkflowRuns(t *testing.T, f *FakeGitHub, path string) (runsTestRunsResponse, *http.Response) {
	t.Helper()
	resp, body := coreDoRequest(t, f, http.MethodGet, path, nil, nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("GET %s status = %d, body = %q", path, resp.StatusCode, body)
	}
	var decoded runsTestRunsResponse
	coreDecodeBody(t, body, &decoded)
	return decoded, resp
}

func runsTestDecodeJobs(t *testing.T, f *FakeGitHub, path string) (runsTestJobsResponse, *http.Response) {
	t.Helper()
	resp, body := coreDoRequest(t, f, http.MethodGet, path, nil, nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("GET %s status = %d, body = %q", path, resp.StatusCode, body)
	}
	var decoded runsTestJobsResponse
	coreDecodeBody(t, body, &decoded)
	return decoded, resp
}

func runsTestDecodeRunners(t *testing.T, f *FakeGitHub, path string) (runsTestRunnersResponse, *http.Response) {
	t.Helper()
	resp, body := coreDoRequest(t, f, http.MethodGet, path, nil, nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("GET %s status = %d, body = %q", path, resp.StatusCode, body)
	}
	var decoded runsTestRunnersResponse
	coreDecodeBody(t, body, &decoded)
	return decoded, resp
}

func runsTestRunIDs(runs []runsTestWorkflowRun) []int64 {
	ids := make([]int64, len(runs))
	for i, run := range runs {
		ids[i] = run.ID
	}
	return ids
}

func runsTestJobIDs(jobs []runsTestJob) []int64 {
	ids := make([]int64, len(jobs))
	for i, job := range jobs {
		ids[i] = job.ID
	}
	return ids
}

func runsTestFindRun(t *testing.T, runs []runsTestWorkflowRun, id int64) runsTestWorkflowRun {
	t.Helper()
	for _, run := range runs {
		if run.ID == id {
			return run
		}
	}
	t.Fatalf("workflow run %d not found in %+v", id, runs)
	return runsTestWorkflowRun{}
}

func runsTestFindJob(t *testing.T, jobs []runsTestJob, id int64) runsTestJob {
	t.Helper()
	for _, job := range jobs {
		if job.ID == id {
			return job
		}
	}
	t.Fatalf("job %d not found in %+v", id, jobs)
	return runsTestJob{}
}

func runsTestRequireRunIDs(t *testing.T, got runsTestRunsResponse, want []int64) {
	t.Helper()
	if got.TotalCount != len(want) {
		t.Fatalf("total_count = %d, want %d (runs=%v)", got.TotalCount, len(want), runsTestRunIDs(got.WorkflowRuns))
	}
	if !reflect.DeepEqual(runsTestRunIDs(got.WorkflowRuns), want) {
		t.Fatalf("run ids = %v, want %v", runsTestRunIDs(got.WorkflowRuns), want)
	}
}

func runsTestTail(s string, n int) string {
	if n >= len(s) {
		return s
	}
	return s[len(s)-n:]
}

// TestWorkflowRunListFiltersOnlineShapeAndPagination checks workflow run filtering, wire shape, defaults, pagination and request recording.
func TestWorkflowRunListFiltersOnlineShapeAndPagination(t *testing.T) {
	start := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	clk := clock.NewClock(start)
	f := newCoreTestFake(t, func(cfg *Config) { cfg.Clock = clk })
	base, err := url.Parse(f.URL())
	if err != nil {
		t.Fatalf("parse fake URL: %v", err)
	}
	input := []WorkflowRun{
		{
			ID:           1001,
			Name:         "ci",
			Event:        "pull_request",
			Status:       "completed",
			Conclusion:   "failure",
			HeadSHA:      "head-a",
			CheckSuiteID: 501,
			RunAttempt:   2,
			StartedAt:    start.Add(-10 * time.Minute),
			UpdatedAt:    start.Add(-5 * time.Minute),
			URL:          "https://example.test/runs/1001",
			PullRequests: []int{12, 13},
		},
		{
			ID:           1002,
			Name:         "ci",
			Event:        "push",
			Status:       "completed",
			Conclusion:   "success",
			HeadSHA:      "head-b",
			CheckSuiteID: 502,
			RunAttempt:   1,
			URL:          "https://example.test/runs/1002",
			PullRequests: []int{},
		},
		{
			ID:           1003,
			Name:         "nightly",
			Event:        "schedule",
			Status:       "in_progress",
			HeadSHA:      "head-a",
			CheckSuiteID: 503,
			RunAttempt:   1,
			StartedAt:    start.Add(-2 * time.Minute),
			URL:          "https://example.test/runs/1003",
		},
		{
			ID:           1004,
			Name:         "ci",
			Event:        "pull_request",
			Status:       "queued",
			HeadSHA:      "head-a",
			CheckSuiteID: 504,
			RunAttempt:   1,
			URL:          "https://example.test/runs/1004",
		},
	}
	f.SetWorkflowRuns(input...)
	input[0].Name = "mutated"
	input[0].PullRequests[0] = 999

	all, _ := runsTestDecodeWorkflowRuns(t, f, "/repos/acme/project/actions/runs")
	runsTestRequireRunIDs(t, all, []int64{1001, 1002, 1003, 1004})
	run1001 := runsTestFindRun(t, all.WorkflowRuns, 1001)
	if run1001.Name != "ci" || run1001.Event != "pull_request" || run1001.Status != "completed" {
		t.Fatalf("run1001 basic fields = %+v", run1001)
	}
	if run1001.Conclusion == nil || *run1001.Conclusion != "failure" {
		t.Fatalf("run1001 conclusion = %v", run1001.Conclusion)
	}
	if run1001.HeadSHA != "head-a" || run1001.CheckSuiteID != 501 || run1001.RunAttempt != 2 {
		t.Fatalf("run1001 identity fields = %+v", run1001)
	}
	if run1001.RunStartedAt == nil || *run1001.RunStartedAt != formatTimestamp(start.Add(-10*time.Minute)) {
		t.Fatalf("run1001 run_started_at = %v", run1001.RunStartedAt)
	}
	if run1001.UpdatedAt == nil || *run1001.UpdatedAt != formatTimestamp(start.Add(-5*time.Minute)) {
		t.Fatalf("run1001 updated_at = %v", run1001.UpdatedAt)
	}
	if run1001.HTMLURL != "https://example.test/runs/1001" {
		t.Fatalf("run1001 html_url = %q", run1001.HTMLURL)
	}
	wantPRs := []runsTestPullRequestRef{{Number: 12}, {Number: 13}}
	if !reflect.DeepEqual(run1001.PullRequests, wantPRs) {
		t.Fatalf("run1001 pull_requests = %+v, want %+v", run1001.PullRequests, wantPRs)
	}

	run1002 := runsTestFindRun(t, all.WorkflowRuns, 1002)
	if run1002.RunStartedAt == nil || *run1002.RunStartedAt != formatTimestamp(start) || run1002.UpdatedAt == nil || *run1002.UpdatedAt != formatTimestamp(start) {
		t.Fatalf("run1002 default times = %v/%v", run1002.RunStartedAt, run1002.UpdatedAt)
	}
	if run1002.PullRequests == nil || len(run1002.PullRequests) != 0 {
		t.Fatalf("run1002 pull_requests = %#v, want []", run1002.PullRequests)
	}
	run1003 := runsTestFindRun(t, all.WorkflowRuns, 1003)
	if run1003.Conclusion != nil {
		t.Fatalf("run1003 conclusion = %v, want nil", run1003.Conclusion)
	}
	if run1003.RunStartedAt == nil || *run1003.RunStartedAt != formatTimestamp(start.Add(-2*time.Minute)) || run1003.UpdatedAt == nil || *run1003.UpdatedAt != formatTimestamp(start) {
		t.Fatalf("run1003 explicit/default times = %v/%v", run1003.RunStartedAt, run1003.UpdatedAt)
	}
	if run1003.PullRequests == nil || len(run1003.PullRequests) != 0 {
		t.Fatalf("run1003 pull_requests = %#v, want []", run1003.PullRequests)
	}
	run1004 := runsTestFindRun(t, all.WorkflowRuns, 1004)
	if run1004.Status != "queued" || run1004.RunStartedAt == nil || *run1004.RunStartedAt != formatTimestamp(start) {
		t.Fatalf("run1004 queued fields = %+v", run1004)
	}

	byHead, _ := runsTestDecodeWorkflowRuns(t, f, "/repos/acme/project/actions/runs?head_sha=head-a")
	runsTestRequireRunIDs(t, byHead, []int64{1001, 1003, 1004})
	byEvent, _ := runsTestDecodeWorkflowRuns(t, f, "/repos/acme/project/actions/runs?event=pull_request")
	runsTestRequireRunIDs(t, byEvent, []int64{1001, 1004})
	byCompleted, _ := runsTestDecodeWorkflowRuns(t, f, "/repos/acme/project/actions/runs?status=completed")
	runsTestRequireRunIDs(t, byCompleted, []int64{1001, 1002})
	byInProgress, _ := runsTestDecodeWorkflowRuns(t, f, "/repos/acme/project/actions/runs?status=in_progress")
	runsTestRequireRunIDs(t, byInProgress, []int64{1003})
	byQueued, _ := runsTestDecodeWorkflowRuns(t, f, "/repos/acme/project/actions/runs?status=queued")
	runsTestRequireRunIDs(t, byQueued, []int64{1004})
	byCombo, _ := runsTestDecodeWorkflowRuns(t, f, "/repos/acme/project/actions/runs?head_sha=head-a&event=pull_request&status=queued")
	runsTestRequireRunIDs(t, byCombo, []int64{1004})
	byComboOther, _ := runsTestDecodeWorkflowRuns(t, f, "/repos/acme/project/actions/runs?head_sha=head-b&event=pull_request")
	runsTestRequireRunIDs(t, byComboOther, []int64{})
	if byComboOther.WorkflowRuns == nil {
		t.Fatal("empty workflow_runs decoded as null, want []")
	}

	pagePath1 := "/repos/acme/project/actions/runs?tag=run&per_page=2&page=1"
	page1, resp1 := runsTestDecodeWorkflowRuns(t, f, pagePath1)
	if page1.TotalCount != 4 || !reflect.DeepEqual(runsTestRunIDs(page1.WorkflowRuns), []int64{1001, 1002}) {
		t.Fatalf("runs page1 = %+v", page1)
	}
	etag := resp1.Header.Get("ETag")
	if !runsTestStrongETag.MatchString(etag) {
		t.Fatalf("runs ETag = %q", etag)
	}
	links1 := coreParseLinks(t, resp1.Header.Get("Link"))
	if _, ok := links1["prev"]; ok {
		t.Fatalf("runs page1 has prev link: %v", links1)
	}
	coreRequireLinkQuery(t, links1["next"], base, map[string]string{"tag": "run", "per_page": "2", "page": "2"})

	notModified, body304 := coreDoRequest(t, f, http.MethodGet, pagePath1, nil, http.Header{"If-None-Match": []string{etag}})
	if notModified.StatusCode != http.StatusNotModified || len(body304) != 0 {
		t.Fatalf("conditional runs status=%d body=%q", notModified.StatusCode, body304)
	}
	if got := notModified.Header.Get("ETag"); got != etag {
		t.Fatalf("runs 304 ETag = %q, want %q", got, etag)
	}
	if got := notModified.Header.Get("Link"); got != resp1.Header.Get("Link") {
		t.Fatalf("runs 304 Link = %q, want %q", got, resp1.Header.Get("Link"))
	}

	page2, resp2 := runsTestDecodeWorkflowRuns(t, f, "/repos/acme/project/actions/runs?tag=run&per_page=2&page=2")
	if page2.TotalCount != 4 || !reflect.DeepEqual(runsTestRunIDs(page2.WorkflowRuns), []int64{1003, 1004}) {
		t.Fatalf("runs page2 = %+v", page2)
	}
	links2 := coreParseLinks(t, resp2.Header.Get("Link"))
	if _, ok := links2["next"]; ok {
		t.Fatalf("runs last page has next link: %v", links2)
	}
	coreRequireLinkQuery(t, links2["prev"], base, map[string]string{"tag": "run", "per_page": "2", "page": "1"})

	requests := f.Requests()
	found := false
	for _, request := range requests {
		if request.Path == "/repos/acme/project/actions/runs" && request.Route == "/repos/acme/project/actions/runs" {
			if !request.Modelled || request.Status != http.StatusOK {
				t.Fatalf("runs request metadata = %+v", request)
			}
			found = true
			break
		}
	}
	if !found {
		t.Fatalf("runs request not recorded in %+v", requests)
	}
}

// TestInProgressJobsSyntheticRunOnlyInStatusListAndCounts checks that the synthetic in-progress run appears only in status-filtered lists and contributes implied jobs.
func TestInProgressJobsSyntheticRunOnlyInStatusListAndCounts(t *testing.T) {
	start := time.Date(2026, 2, 3, 4, 5, 6, 0, time.UTC)
	clk := clock.NewClock(start)
	f := newCoreTestFake(t, func(cfg *Config) { cfg.Clock = clk })
	f.SetWorkflowRuns(
		WorkflowRun{ID: 2001, Name: "ci", Event: "push", Status: "in_progress", HeadSHA: "head-x", CheckSuiteID: 601, RunAttempt: 1, StartedAt: start, UpdatedAt: start},
		WorkflowRun{ID: 2002, Name: "ci", Event: "push", Status: "queued", HeadSHA: "head-x", CheckSuiteID: 602, RunAttempt: 1, StartedAt: start, UpdatedAt: start},
		WorkflowRun{ID: 2003, Name: "ci", Event: "push", Status: "completed", Conclusion: "success", HeadSHA: "head-x", CheckSuiteID: 603, RunAttempt: 1, StartedAt: start, UpdatedAt: start},
	)
	f.SetJobs(2001,
		Job{ID: 2101, RunID: 2001, Name: "running", Status: "in_progress", Labels: []string{}},
		Job{ID: 2102, RunID: 2001, Name: "waiting", Status: "queued", Labels: []string{}},
	)
	f.SetJobs(2002, Job{ID: 2201, RunID: 2002, Name: "queued-job", Status: "queued", Labels: []string{}})
	f.SetInProgressJobs(3)

	unfiltered, _ := runsTestDecodeWorkflowRuns(t, f, "/repos/acme/project/actions/runs")
	runsTestRequireRunIDs(t, unfiltered, []int64{2001, 2002, 2003})
	for _, run := range unfiltered.WorkflowRuns {
		if run.Name == "in-progress" {
			t.Fatalf("synthetic run appeared in unfiltered list: %+v", run)
		}
	}
	byHead, _ := runsTestDecodeWorkflowRuns(t, f, "/repos/acme/project/actions/runs?head_sha=head-x&status=in_progress")
	runsTestRequireRunIDs(t, byHead, []int64{2001})
	byEvent, _ := runsTestDecodeWorkflowRuns(t, f, "/repos/acme/project/actions/runs?event=push&status=in_progress")
	runsTestRequireRunIDs(t, byEvent, []int64{2001})

	inProgress, _ := runsTestDecodeWorkflowRuns(t, f, "/repos/acme/project/actions/runs?status=in_progress")
	if inProgress.TotalCount != 2 || len(inProgress.WorkflowRuns) != 2 {
		t.Fatalf("in_progress runs = %+v", inProgress)
	}
	if inProgress.WorkflowRuns[0].ID != 2001 {
		t.Fatalf("first in_progress run = %+v, want scripted 2001 first", inProgress.WorkflowRuns[0])
	}
	synthetic := inProgress.WorkflowRuns[1]
	if synthetic.Name != "in-progress" || synthetic.Status != "in_progress" || synthetic.Conclusion != nil {
		t.Fatalf("synthetic run fields = %+v", synthetic)
	}
	if synthetic.HeadSHA != "" || synthetic.RunAttempt != 1 || synthetic.CheckSuiteID == 0 {
		t.Fatalf("synthetic run identity fields = %+v", synthetic)
	}
	if synthetic.RunStartedAt == nil || *synthetic.RunStartedAt != formatTimestamp(start) || synthetic.UpdatedAt == nil || *synthetic.UpdatedAt != formatTimestamp(start) {
		t.Fatalf("synthetic run times = %v/%v", synthetic.RunStartedAt, synthetic.UpdatedAt)
	}
	if synthetic.PullRequests == nil || len(synthetic.PullRequests) != 0 {
		t.Fatalf("synthetic run pull_requests = %#v, want []", synthetic.PullRequests)
	}
	queued, _ := runsTestDecodeWorkflowRuns(t, f, "/repos/acme/project/actions/runs?status=queued")
	runsTestRequireRunIDs(t, queued, []int64{2002})

	countActive := func(jobs []runsTestJob) int {
		count := 0
		for _, job := range jobs {
			if job.Status == "queued" || job.Status == "in_progress" {
				count++
			}
		}
		return count
	}
	activeInProgress := 0
	for _, run := range inProgress.WorkflowRuns {
		jobs, _ := runsTestDecodeJobs(t, f, fmt.Sprintf("/repos/acme/project/actions/runs/%d/jobs", run.ID))
		activeInProgress += countActive(jobs.Jobs)
		if run.ID == synthetic.ID {
			if jobs.TotalCount != 3 || len(jobs.Jobs) != 3 {
				t.Fatalf("synthetic run jobs = %+v, want 3", jobs)
			}
			for _, job := range jobs.Jobs {
				if job.RunID != synthetic.ID || job.Status != "in_progress" || job.Conclusion != nil {
					t.Fatalf("synthetic job = %+v", job)
				}
			}
		}
	}
	activeQueued := 0
	for _, run := range queued.WorkflowRuns {
		jobs, _ := runsTestDecodeJobs(t, f, fmt.Sprintf("/repos/acme/project/actions/runs/%d/jobs", run.ID))
		activeQueued += countActive(jobs.Jobs)
	}
	if activeInProgress+activeQueued != 6 {
		t.Fatalf("active job count = %d (in_progress runs=%d, queued runs=%d), want 6 (3 scripted + 3 synthetic)", activeInProgress+activeQueued, activeInProgress, activeQueued)
	}

	syntheticRead, _ := runsTestDecodeWorkflowRuns(t, f, "/repos/acme/project/actions/runs?status=in_progress")
	syntheticID := syntheticRead.WorkflowRuns[1].ID
	resp, body := coreDoRequest(t, f, http.MethodGet, fmt.Sprintf("/repos/acme/project/actions/runs/%d", syntheticID), nil, nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("single synthetic run status = %d, body=%q", resp.StatusCode, body)
	}
	var single runsTestWorkflowRun
	coreDecodeBody(t, body, &single)
	if single.ID != syntheticID || single.Status != "in_progress" || single.Name != "in-progress" {
		t.Fatalf("single synthetic run = %+v", single)
	}

	f.SetInProgressJobs(0)
	afterClear, _ := runsTestDecodeWorkflowRuns(t, f, "/repos/acme/project/actions/runs?status=in_progress")
	runsTestRequireRunIDs(t, afterClear, []int64{2001})
	resp, body = coreDoRequest(t, f, http.MethodGet, fmt.Sprintf("/repos/acme/project/actions/runs/%d", syntheticID), nil, nil)
	if resp.StatusCode != http.StatusNotFound {
		t.Fatalf("cleared synthetic run status = %d, want 404, body=%q", resp.StatusCode, body)
	}
	resp, body = coreDoRequest(t, f, http.MethodGet, fmt.Sprintf("/repos/acme/project/actions/runs/%d/jobs", syntheticID), nil, nil)
	if resp.StatusCode != http.StatusNotFound {
		t.Fatalf("cleared synthetic run jobs status = %d, want 404, body=%q", resp.StatusCode, body)
	}
}

// TestSingleWorkflowRunRead404AndConditional checks single run reads, 404 responses and conditional GETs.
func TestSingleWorkflowRunRead404AndConditional(t *testing.T) {
	start := time.Date(2026, 3, 4, 5, 6, 7, 0, time.UTC)
	clk := clock.NewClock(start)
	f := newCoreTestFake(t, func(cfg *Config) { cfg.Clock = clk })
	f.SetWorkflowRuns(WorkflowRun{
		ID:           3001,
		Name:         "ci",
		Event:        "pull_request",
		Status:       "completed",
		Conclusion:   "success",
		HeadSHA:      "head-z",
		CheckSuiteID: 701,
		RunAttempt:   3,
		StartedAt:    start,
		UpdatedAt:    start.Add(time.Minute),
		URL:          "https://example.test/runs/3001",
		PullRequests: []int{5},
	})
	path := "/repos/acme/project/actions/runs/3001"
	resp, body := coreDoRequest(t, f, http.MethodGet, path, nil, nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("single run status = %d, body=%q", resp.StatusCode, body)
	}
	var run runsTestWorkflowRun
	coreDecodeBody(t, body, &run)
	if run.ID != 3001 || run.Name != "ci" || run.Event != "pull_request" || run.Status != "completed" {
		t.Fatalf("single run basic fields = %+v", run)
	}
	if run.Conclusion == nil || *run.Conclusion != "success" || run.HeadSHA != "head-z" || run.CheckSuiteID != 701 || run.RunAttempt != 3 {
		t.Fatalf("single run identity fields = %+v", run)
	}
	if run.RunStartedAt == nil || *run.RunStartedAt != formatTimestamp(start) || run.UpdatedAt == nil || *run.UpdatedAt != formatTimestamp(start.Add(time.Minute)) {
		t.Fatalf("single run times = %v/%v", run.RunStartedAt, run.UpdatedAt)
	}
	if run.HTMLURL != "https://example.test/runs/3001" || !reflect.DeepEqual(run.PullRequests, []runsTestPullRequestRef{{Number: 5}}) {
		t.Fatalf("single run url/prs = %+v", run)
	}
	etag := resp.Header.Get("ETag")
	if !runsTestStrongETag.MatchString(etag) {
		t.Fatalf("single run ETag = %q", etag)
	}
	notModified, body304 := coreDoRequest(t, f, http.MethodGet, path, nil, http.Header{"If-None-Match": []string{etag}})
	if notModified.StatusCode != http.StatusNotModified || len(body304) != 0 || notModified.Header.Get("ETag") != etag {
		t.Fatalf("conditional single run status=%d ETag=%q body=%q", notModified.StatusCode, notModified.Header.Get("ETag"), body304)
	}

	for _, missing := range []string{"/repos/acme/project/actions/runs/9999", "/repos/acme/project/actions/runs/not-a-number"} {
		resp, body := coreDoRequest(t, f, http.MethodGet, missing, nil, nil)
		if resp.StatusCode != http.StatusNotFound {
			t.Fatalf("GET %s status = %d, want 404, body=%q", missing, resp.StatusCode, body)
		}
		var errBody map[string]string
		coreDecodeBody(t, body, &errBody)
		if errBody["message"] == "" {
			t.Fatalf("GET %s 404 body = %q, want message", missing, body)
		}
	}
}

// TestWorkflowRunAttemptEndpointRerunHistoryAndHeadBranch checks attempt routing, rerun snapshots, missing attempts, conditionals and head_branch serialization.
func TestWorkflowRunAttemptEndpointRerunHistoryAndHeadBranch(t *testing.T) {
	start := time.Date(2026, 7, 8, 9, 10, 11, 0, time.UTC)
	clk := clock.NewClock(start)
	f := newCoreTestFake(t, func(cfg *Config) { cfg.Clock = clk })
	f.SetWorkflowRuns(
		WorkflowRun{
			ID: 7001, Name: "ci", Event: "pull_request", Status: "completed", Conclusion: "failure",
			HeadSHA: "head-a", HeadBranch: "train/main/seg-1", CheckSuiteID: 701, RunAttempt: 1,
			StartedAt: start.Add(-10 * time.Minute), UpdatedAt: start.Add(-2 * time.Minute),
			URL: "https://example.test/runs/7001", PullRequests: []int{12},
		},
		WorkflowRun{
			ID: 7002, Name: "ci", Event: "push", Status: "completed", Conclusion: "success",
			HeadSHA: "head-b", CheckSuiteID: 702, RunAttempt: 1,
			StartedAt: start, UpdatedAt: start,
		},
	)

	attempt1Path := "/repos/acme/project/actions/runs/7001/attempts/1"
	resp, body := coreDoRequest(t, f, http.MethodGet, attempt1Path, nil, nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("attempt 1 read status = %d, body=%q", resp.StatusCode, body)
	}
	var attempt1 runsTestWorkflowRun
	coreDecodeBody(t, body, &attempt1)
	if attempt1.ID != 7001 || attempt1.RunAttempt != 1 || attempt1.Status != "completed" || attempt1.Conclusion == nil || *attempt1.Conclusion != "failure" {
		t.Fatalf("attempt 1 = %+v", attempt1)
	}
	if attempt1.UpdatedAt == nil || *attempt1.UpdatedAt != formatTimestamp(start.Add(-2*time.Minute)) {
		t.Fatalf("attempt 1 updated_at = %v, want %s", attempt1.UpdatedAt, formatTimestamp(start.Add(-2*time.Minute)))
	}
	if attempt1.HeadBranch == nil || *attempt1.HeadBranch != "train/main/seg-1" {
		t.Fatalf("attempt 1 head_branch = %v, want train/main/seg-1", attempt1.HeadBranch)
	}
	etag := resp.Header.Get("ETag")
	if !runsTestStrongETag.MatchString(etag) {
		t.Fatalf("attempt ETag = %q", etag)
	}
	notModified, body304 := coreDoRequest(t, f, http.MethodGet, attempt1Path, nil, http.Header{"If-None-Match": []string{etag}})
	if notModified.StatusCode != http.StatusNotModified || len(body304) != 0 || notModified.Header.Get("ETag") != etag {
		t.Fatalf("conditional attempt status=%d ETag=%q body=%q", notModified.StatusCode, notModified.Header.Get("ETag"), body304)
	}

	t1 := start.Add(10 * time.Minute)
	clk.Advance(10 * time.Minute)
	resp, body = coreDoRequest(t, f, http.MethodPost, "/repos/acme/project/actions/runs/7001/rerun-failed-jobs", nil, nil)
	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("rerun status = %d, body=%q", resp.StatusCode, body)
	}

	resp, body = coreDoRequest(t, f, http.MethodGet, attempt1Path, nil, nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("attempt 1 after rerun status = %d, body=%q", resp.StatusCode, body)
	}
	var saved runsTestWorkflowRun
	coreDecodeBody(t, body, &saved)
	if saved.RunAttempt != 1 || saved.Status != "completed" || saved.Conclusion == nil || *saved.Conclusion != "failure" {
		t.Fatalf("saved attempt 1 = %+v", saved)
	}
	if saved.UpdatedAt == nil || *saved.UpdatedAt != formatTimestamp(start.Add(-2*time.Minute)) {
		t.Fatalf("saved attempt 1 updated_at = %v, want its own end time", saved.UpdatedAt)
	}

	attempt2Path := "/repos/acme/project/actions/runs/7001/attempts/2"
	resp, body = coreDoRequest(t, f, http.MethodGet, attempt2Path, nil, nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("attempt 2 read status = %d, body=%q", resp.StatusCode, body)
	}
	var attempt2 runsTestWorkflowRun
	coreDecodeBody(t, body, &attempt2)
	if attempt2.RunAttempt != 2 || attempt2.Status != "queued" || attempt2.Conclusion != nil {
		t.Fatalf("attempt 2 = %+v, want queued without conclusion", attempt2)
	}
	if attempt2.RunStartedAt == nil || *attempt2.RunStartedAt != formatTimestamp(t1) {
		t.Fatalf("attempt 2 started_at = %v, want %s", attempt2.RunStartedAt, formatTimestamp(t1))
	}

	f.SetWorkflowRuns(
		WorkflowRun{
			ID: 7001, Name: "ci", Event: "pull_request", Status: "in_progress",
			HeadSHA: "head-a", HeadBranch: "train/main/seg-1", CheckSuiteID: 701, RunAttempt: 2,
			StartedAt: t1, UpdatedAt: t1, URL: "https://example.test/runs/7001", PullRequests: []int{12},
		},
		WorkflowRun{
			ID: 7002, Name: "ci", Event: "push", Status: "completed", Conclusion: "success",
			HeadSHA: "head-b", CheckSuiteID: 702, RunAttempt: 1,
			StartedAt: start, UpdatedAt: start,
		},
	)
	resp, body = coreDoRequest(t, f, http.MethodGet, attempt2Path, nil, nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("attempt 2 in-progress read status = %d, body=%q", resp.StatusCode, body)
	}
	coreDecodeBody(t, body, &attempt2)
	if attempt2.RunAttempt != 2 || attempt2.Status != "in_progress" || attempt2.Conclusion != nil {
		t.Fatalf("attempt 2 in progress = %+v", attempt2)
	}
	resp, body = coreDoRequest(t, f, http.MethodGet, attempt1Path, nil, nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("saved attempt 1 after update status = %d, body=%q", resp.StatusCode, body)
	}
	coreDecodeBody(t, body, &saved)
	if saved.RunAttempt != 1 || saved.Conclusion == nil || *saved.Conclusion != "failure" || saved.UpdatedAt == nil || *saved.UpdatedAt != formatTimestamp(start.Add(-2*time.Minute)) {
		t.Fatalf("saved attempt 1 after update = %+v", saved)
	}

	for _, missing := range []string{
		"/repos/acme/project/actions/runs/7001/attempts/0",
		"/repos/acme/project/actions/runs/7001/attempts/3",
		"/repos/acme/project/actions/runs/9999/attempts/1",
		"/repos/acme/project/actions/runs/7001/attempts/bad",
		"/repos/acme/project/actions/runs/bad/attempts/1",
	} {
		resp, body := coreDoRequest(t, f, http.MethodGet, missing, nil, nil)
		if resp.StatusCode != http.StatusNotFound {
			t.Fatalf("GET %s status = %d, want 404, body=%q", missing, resp.StatusCode, body)
		}
	}

	resp, body = coreDoRequest(t, f, http.MethodGet, "/repos/acme/project/actions/runs/7002/attempts/1", nil, nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("null head_branch read status = %d, body=%q", resp.StatusCode, body)
	}
	var raw map[string]json.RawMessage
	if err := json.Unmarshal(body, &raw); err != nil {
		t.Fatalf("decoding attempt body: %v", err)
	}
	if value, ok := raw["head_branch"]; !ok || string(value) != "null" {
		t.Fatalf("head_branch = %q present=%v, want null", value, ok)
	}
	var nullRun runsTestWorkflowRun
	coreDecodeBody(t, body, &nullRun)
	if nullRun.HeadBranch != nil {
		t.Fatalf("head_branch = %v, want nil", nullRun.HeadBranch)
	}
}

// TestJobListFieldsPaginationAndMissingRun checks job wire fields, pagination, missing runs and request recording.
func TestJobListFieldsPaginationAndMissingRun(t *testing.T) {
	start := time.Date(2026, 4, 5, 6, 7, 8, 0, time.UTC)
	clk := clock.NewClock(start)
	f := newCoreTestFake(t, func(cfg *Config) { cfg.Clock = clk })
	base, err := url.Parse(f.URL())
	if err != nil {
		t.Fatalf("parse fake URL: %v", err)
	}
	f.SetWorkflowRuns(
		WorkflowRun{ID: 4001, Name: "ci", Event: "push", Status: "completed", Conclusion: "failure", HeadSHA: "head-j", CheckSuiteID: 801, RunAttempt: 1, StartedAt: start, UpdatedAt: start},
		WorkflowRun{ID: 4002, Name: "ci", Event: "push", Status: "queued", HeadSHA: "head-j", CheckSuiteID: 802, RunAttempt: 1, StartedAt: start, UpdatedAt: start},
	)
	jobsInput := []Job{
		{
			ID:         4101,
			RunID:      4001,
			Name:       "unit",
			Status:     "completed",
			Conclusion: "failure",
			Labels:     []string{"self-hosted", "linux"},
			Steps: []Step{
				{Name: "checkout", Status: "completed", Conclusion: "success"},
				{Name: "test", Status: "completed", Conclusion: "failure"},
			},
			URL: "https://example.test/jobs/4101",
		},
		{
			ID:         4102,
			RunID:      4001,
			Name:       "lint",
			Status:     "completed",
			Conclusion: "success",
			Labels:     []string{},
			Steps:      []Step{},
			URL:        "https://example.test/jobs/4102",
		},
		{
			ID:     4103,
			RunID:  4001,
			Name:   "build",
			Status: "in_progress",
			Labels: []string{"ubuntu-latest"},
			Steps:  []Step{{Name: "compile", Status: "in_progress"}},
			URL:    "https://example.test/jobs/4103",
		},
		{
			ID:     4104,
			RunID:  4001,
			Name:   "e2e",
			Status: "queued",
			URL:    "https://example.test/jobs/4104",
		},
		{
			ID:         4105,
			RunID:      4001,
			Name:       "docs",
			Status:     "completed",
			Conclusion: "skipped",
			Labels:     []string{"linux"},
			Steps:      []Step{{Name: "docs", Status: "completed", Conclusion: "skipped"}},
			URL:        "https://example.test/jobs/4105",
		},
	}
	f.SetJobs(4001, jobsInput...)
	jobsInput[0].Name = "mutated"
	jobsInput[0].Labels[0] = "mutated"
	jobsInput[0].Steps[0].Name = "mutated"

	page1Path := "/repos/acme/project/actions/runs/4001/jobs?tag=jobs&per_page=2&page=1"
	page1, resp1 := runsTestDecodeJobs(t, f, page1Path)
	if page1.TotalCount != 5 || !reflect.DeepEqual(runsTestJobIDs(page1.Jobs), []int64{4101, 4102}) {
		t.Fatalf("jobs page1 = %+v", page1)
	}
	job4101 := runsTestFindJob(t, page1.Jobs, 4101)
	if job4101.RunID != 4001 || job4101.Name != "unit" || job4101.Status != "completed" {
		t.Fatalf("job4101 basic fields = %+v", job4101)
	}
	if job4101.Conclusion == nil || *job4101.Conclusion != "failure" {
		t.Fatalf("job4101 conclusion = %v", job4101.Conclusion)
	}
	if !reflect.DeepEqual(job4101.Labels, []string{"self-hosted", "linux"}) {
		t.Fatalf("job4101 labels = %+v", job4101.Labels)
	}
	if len(job4101.Steps) != 2 || job4101.Steps[0].Name != "checkout" || job4101.Steps[0].Conclusion == nil || *job4101.Steps[0].Conclusion != "success" {
		t.Fatalf("job4101 steps = %+v", job4101.Steps)
	}
	if job4101.Steps[1].Name != "test" || job4101.Steps[1].Conclusion == nil || *job4101.Steps[1].Conclusion != "failure" {
		t.Fatalf("job4101 second step = %+v", job4101.Steps[1])
	}
	if job4101.HTMLURL != "https://example.test/jobs/4101" {
		t.Fatalf("job4101 html_url = %q", job4101.HTMLURL)
	}
	job4102 := runsTestFindJob(t, page1.Jobs, 4102)
	if job4102.Conclusion == nil || *job4102.Conclusion != "success" || job4102.Labels == nil || len(job4102.Labels) != 0 || job4102.Steps == nil || len(job4102.Steps) != 0 {
		t.Fatalf("job4102 explicit empty fields = %+v", job4102)
	}
	etag := resp1.Header.Get("ETag")
	if !runsTestStrongETag.MatchString(etag) {
		t.Fatalf("jobs ETag = %q", etag)
	}
	links1 := coreParseLinks(t, resp1.Header.Get("Link"))
	if _, ok := links1["prev"]; ok {
		t.Fatalf("jobs page1 has prev link: %v", links1)
	}
	coreRequireLinkQuery(t, links1["next"], base, map[string]string{"tag": "jobs", "per_page": "2", "page": "2"})
	notModified, body304 := coreDoRequest(t, f, http.MethodGet, page1Path, nil, http.Header{"If-None-Match": []string{etag}})
	if notModified.StatusCode != http.StatusNotModified || len(body304) != 0 {
		t.Fatalf("conditional jobs status=%d body=%q", notModified.StatusCode, body304)
	}
	if got := notModified.Header.Get("ETag"); got != etag {
		t.Fatalf("jobs 304 ETag = %q, want %q", got, etag)
	}
	if got := notModified.Header.Get("Link"); got != resp1.Header.Get("Link") {
		t.Fatalf("jobs 304 Link = %q, want %q", got, resp1.Header.Get("Link"))
	}

	page2, resp2 := runsTestDecodeJobs(t, f, "/repos/acme/project/actions/runs/4001/jobs?tag=jobs&per_page=2&page=2")
	if page2.TotalCount != 5 || !reflect.DeepEqual(runsTestJobIDs(page2.Jobs), []int64{4103, 4104}) {
		t.Fatalf("jobs page2 = %+v", page2)
	}
	job4103 := runsTestFindJob(t, page2.Jobs, 4103)
	if job4103.Conclusion != nil || len(job4103.Steps) != 1 || job4103.Steps[0].Name != "compile" || job4103.Steps[0].Conclusion != nil {
		t.Fatalf("job4103 fields = %+v", job4103)
	}
	job4104 := runsTestFindJob(t, page2.Jobs, 4104)
	if job4104.Conclusion != nil || job4104.Labels == nil || len(job4104.Labels) != 0 || job4104.Steps == nil || len(job4104.Steps) != 0 {
		t.Fatalf("job4104 nil-slice fields = %+v", job4104)
	}
	links2 := coreParseLinks(t, resp2.Header.Get("Link"))
	coreRequireLinkQuery(t, links2["next"], base, map[string]string{"tag": "jobs", "per_page": "2", "page": "3"})
	coreRequireLinkQuery(t, links2["prev"], base, map[string]string{"tag": "jobs", "per_page": "2", "page": "1"})

	page3, resp3 := runsTestDecodeJobs(t, f, "/repos/acme/project/actions/runs/4001/jobs?tag=jobs&per_page=2&page=3")
	if page3.TotalCount != 5 || !reflect.DeepEqual(runsTestJobIDs(page3.Jobs), []int64{4105}) {
		t.Fatalf("jobs page3 = %+v", page3)
	}
	if _, ok := coreParseLinks(t, resp3.Header.Get("Link"))["next"]; ok {
		t.Fatalf("jobs last page has next link: %v", resp3.Header.Get("Link"))
	}

	empty, _ := runsTestDecodeJobs(t, f, "/repos/acme/project/actions/runs/4002/jobs")
	if empty.TotalCount != 0 || empty.Jobs == nil || len(empty.Jobs) != 0 {
		t.Fatalf("run without jobs = %+v, want total 0 and []", empty)
	}
	f.SetJobs(9998, Job{ID: 99001, RunID: 9998, Name: "orphan", Status: "queued"})
	for _, missing := range []string{"/repos/acme/project/actions/runs/9999/jobs", "/repos/acme/project/actions/runs/9998/jobs", "/repos/acme/project/actions/runs/bad/jobs"} {
		resp, body := coreDoRequest(t, f, http.MethodGet, missing, nil, nil)
		if resp.StatusCode != http.StatusNotFound {
			t.Fatalf("GET %s status = %d, want 404, body=%q", missing, resp.StatusCode, body)
		}
	}
	requests := f.Requests()
	found := false
	for _, request := range requests {
		if request.Path == "/repos/acme/project/actions/runs/4001/jobs" && request.Route == "/repos/acme/project/actions/runs/{run_id}/jobs" {
			if !request.Modelled || request.Status != http.StatusOK {
				t.Fatalf("jobs request metadata = %+v", request)
			}
			found = true
			break
		}
	}
	if !found {
		t.Fatalf("jobs request not recorded in %+v", requests)
	}
}

// TestJobLogsRedirectContentTruncationAndConditional checks log redirects, content truncation, ETags, conditionals and missing log errors.
func TestJobLogsRedirectContentTruncationAndConditional(t *testing.T) {
	start := time.Date(2026, 5, 6, 7, 8, 9, 0, time.UTC)
	clk := clock.NewClock(start)
	f := newCoreTestFake(t, func(cfg *Config) { cfg.Clock = clk })
	logText := "alpha\nbeta\ngamma\ndelta\n"
	f.SetJobLog(5001, logText)
	logsPath := "/repos/acme/project/actions/jobs/5001/logs"
	contentPath := "/repos/acme/project/actions/jobs/5001/logs/content"

	resp, body := coreDoRequest(t, f, http.MethodGet, logsPath, nil, nil)
	if resp.StatusCode != http.StatusFound {
		t.Fatalf("logs status = %d, want 302, body=%q", resp.StatusCode, body)
	}
	if got := resp.Header.Get("Location"); got != contentPath {
		t.Fatalf("logs Location = %q, want %q", got, contentPath)
	}
	if len(body) != 0 {
		t.Fatalf("logs redirect body = %q, want empty", body)
	}
	redirectETag := resp.Header.Get("ETag")
	if !runsTestStrongETag.MatchString(redirectETag) {
		t.Fatalf("logs redirect ETag = %q", redirectETag)
	}
	redirect304, redirectBody := coreDoRequest(t, f, http.MethodGet, logsPath, nil, http.Header{"If-None-Match": []string{redirectETag}})
	if redirect304.StatusCode != http.StatusNotModified || len(redirectBody) != 0 {
		t.Fatalf("conditional logs redirect status=%d body=%q", redirect304.StatusCode, redirectBody)
	}
	if got := redirect304.Header.Get("ETag"); got != redirectETag {
		t.Fatalf("logs 304 ETag = %q, want %q", got, redirectETag)
	}

	followResp, err := (&http.Client{Timeout: githubTestHangTimeout}).Get(f.URL() + logsPath)
	if err != nil {
		t.Fatalf("follow logs redirect: %v", err)
	}
	followBody, err := io.ReadAll(followResp.Body)
	followResp.Body.Close()
	if err != nil {
		t.Fatalf("read followed logs: %v", err)
	}
	if followResp.StatusCode != http.StatusOK || string(followBody) != logText {
		t.Fatalf("followed logs status=%d body=%q", followResp.StatusCode, followBody)
	}
	if followResp.Request.URL.Path != contentPath {
		t.Fatalf("followed logs final path = %q, want %q", followResp.Request.URL.Path, contentPath)
	}

	contentResp, contentBody := coreDoRequest(t, f, http.MethodGet, contentPath, nil, nil)
	if contentResp.StatusCode != http.StatusOK || string(contentBody) != logText {
		t.Fatalf("content status=%d body=%q", contentResp.StatusCode, contentBody)
	}
	if got := contentResp.Header.Get("Content-Type"); got != "text/plain" {
		t.Fatalf("content Content-Type = %q, want text/plain", got)
	}
	contentETag := contentResp.Header.Get("ETag")
	if !runsTestStrongETag.MatchString(contentETag) {
		t.Fatalf("content ETag = %q", contentETag)
	}
	content304, body304 := coreDoRequest(t, f, http.MethodGet, contentPath, nil, http.Header{"If-None-Match": []string{contentETag}})
	if content304.StatusCode != http.StatusNotModified || len(body304) != 0 || content304.Header.Get("ETag") != contentETag {
		t.Fatalf("conditional content status=%d ETag=%q body=%q", content304.StatusCode, content304.Header.Get("ETag"), body304)
	}

	truncatedPath := contentPath + "?max_bytes=6"
	truncatedResp, truncatedBody := coreDoRequest(t, f, http.MethodGet, truncatedPath, nil, nil)
	if truncatedResp.StatusCode != http.StatusOK || string(truncatedBody) != runsTestTail(logText, 6) {
		t.Fatalf("max_bytes=6 status=%d body=%q, want %q", truncatedResp.StatusCode, truncatedBody, runsTestTail(logText, 6))
	}
	truncatedETag := truncatedResp.Header.Get("ETag")
	if truncatedETag == contentETag {
		t.Fatalf("truncated ETag equals full ETag: %q", truncatedETag)
	}
	truncated304, truncated304Body := coreDoRequest(t, f, http.MethodGet, truncatedPath, nil, http.Header{"If-None-Match": []string{truncatedETag}})
	if truncated304.StatusCode != http.StatusNotModified || len(truncated304Body) != 0 {
		t.Fatalf("conditional truncated status=%d body=%q", truncated304.StatusCode, truncated304Body)
	}
	fullWithTruncatedTag, fullBody := coreDoRequest(t, f, http.MethodGet, contentPath, nil, http.Header{"If-None-Match": []string{truncatedETag}})
	if fullWithTruncatedTag.StatusCode != http.StatusOK || string(fullBody) != logText || fullWithTruncatedTag.Header.Get("ETag") == truncatedETag {
		t.Fatalf("full with truncated tag status=%d ETag=%q body=%q", fullWithTruncatedTag.StatusCode, fullWithTruncatedTag.Header.Get("ETag"), fullBody)
	}

	truncationCases := []struct {
		name   string
		path   string
		header http.Header
		want   string
	}{
		{name: "max_bytes larger", path: contentPath + "?max_bytes=100", want: logText},
		{name: "max_bytes zero", path: contentPath + "?max_bytes=0", want: ""},
		{name: "max_bytes negative", path: contentPath + "?max_bytes=-3", want: logText},
		{name: "max_bytes invalid", path: contentPath + "?max_bytes=abc", want: logText},
		{name: "range suffix", path: contentPath, header: http.Header{"Range": []string{"bytes=-5"}}, want: runsTestTail(logText, 5)},
		{name: "range suffix exact", path: contentPath, header: http.Header{"Range": []string{"bytes=-3"}}, want: runsTestTail(logText, 3)},
		{name: "range larger", path: contentPath, header: http.Header{"Range": []string{"bytes=-999"}}, want: logText},
		{name: "range unsupported", path: contentPath, header: http.Header{"Range": []string{"bytes=0-3"}}, want: logText},
		{name: "max_bytes and range min", path: contentPath + "?max_bytes=10", header: http.Header{"Range": []string{"bytes=-4"}}, want: runsTestTail(logText, 4)},
	}
	for _, tc := range truncationCases {
		t.Run("truncate/"+tc.name, func(t *testing.T) {
			resp, body := coreDoRequest(t, f, http.MethodGet, tc.path, nil, tc.header)
			if resp.StatusCode != http.StatusOK {
				t.Fatalf("status = %d, want 200, body=%q", resp.StatusCode, body)
			}
			if string(body) != tc.want {
				t.Fatalf("body = %q, want %q", body, tc.want)
			}
		})
	}

	f.SetJobLog(5001, "new-log")
	updatedRedirectResp, updatedRedirectBody := coreDoRequest(t, f, http.MethodGet, logsPath, nil, nil)
	if updatedRedirectResp.StatusCode != http.StatusFound || len(updatedRedirectBody) != 0 {
		t.Fatalf("updated redirect status=%d body=%q, want 302 empty", updatedRedirectResp.StatusCode, updatedRedirectBody)
	}
	if got := updatedRedirectResp.Header.Get("Location"); got != contentPath {
		t.Fatalf("updated redirect Location = %q, want %q", got, contentPath)
	}
	updatedRedirectETag := updatedRedirectResp.Header.Get("ETag")
	if !runsTestStrongETag.MatchString(updatedRedirectETag) || updatedRedirectETag == redirectETag {
		t.Fatalf("redirect ETag after SetJobLog = %q, old = %q", updatedRedirectETag, redirectETag)
	}
	staleRedirect, staleRedirectBody := coreDoRequest(t, f, http.MethodGet, logsPath, nil, http.Header{"If-None-Match": []string{redirectETag}})
	if staleRedirect.StatusCode != http.StatusFound || len(staleRedirectBody) != 0 || staleRedirect.Header.Get("ETag") != updatedRedirectETag {
		t.Fatalf("conditional stale redirect status=%d body=%q ETag=%q, want 302 with new ETag %q", staleRedirect.StatusCode, staleRedirectBody, staleRedirect.Header.Get("ETag"), updatedRedirectETag)
	}
	updatedRedirect304, updatedRedirect304Body := coreDoRequest(t, f, http.MethodGet, logsPath, nil, http.Header{"If-None-Match": []string{updatedRedirectETag}})
	if updatedRedirect304.StatusCode != http.StatusNotModified || len(updatedRedirect304Body) != 0 || updatedRedirect304.Header.Get("ETag") != updatedRedirectETag {
		t.Fatalf("conditional updated redirect status=%d body=%q ETag=%q", updatedRedirect304.StatusCode, updatedRedirect304Body, updatedRedirect304.Header.Get("ETag"))
	}
	updatedResp, updatedBody := coreDoRequest(t, f, http.MethodGet, contentPath, nil, nil)
	if updatedResp.StatusCode != http.StatusOK || string(updatedBody) != "new-log" {
		t.Fatalf("updated content status=%d body=%q", updatedResp.StatusCode, updatedBody)
	}
	if updatedETag := updatedResp.Header.Get("ETag"); updatedETag == contentETag {
		t.Fatalf("content ETag did not change after SetJobLog: %q", updatedETag)
	}

	f.SetJobLog(5002, "")
	emptyLogsResp, _ := coreDoRequest(t, f, http.MethodGet, "/repos/acme/project/actions/jobs/5002/logs", nil, nil)
	if emptyLogsResp.StatusCode != http.StatusFound {
		t.Fatalf("empty log redirect status = %d, want 302", emptyLogsResp.StatusCode)
	}
	emptyContentResp, emptyContentBody := coreDoRequest(t, f, http.MethodGet, "/repos/acme/project/actions/jobs/5002/logs/content", nil, nil)
	if emptyContentResp.StatusCode != http.StatusOK || len(emptyContentBody) != 0 {
		t.Fatalf("empty log content status=%d body=%q", emptyContentResp.StatusCode, emptyContentBody)
	}

	for _, missing := range []string{
		"/repos/acme/project/actions/jobs/9999/logs",
		"/repos/acme/project/actions/jobs/9999/logs/content",
		"/repos/acme/project/actions/jobs/not-a-number/logs",
		"/repos/acme/project/actions/jobs/not-a-number/logs/content",
	} {
		resp, body := coreDoRequest(t, f, http.MethodGet, missing, nil, nil)
		if resp.StatusCode != http.StatusGone {
			t.Fatalf("GET %s status = %d, want 410, body=%q", missing, resp.StatusCode, body)
		}
		var errBody map[string]string
		coreDecodeBody(t, body, &errBody)
		if errBody["message"] == "" {
			t.Fatalf("GET %s 410 body = %q, want message", missing, body)
		}
	}
}

// TestRerunFailedJobsEndpointSemanticsAndCompleteRestoresLatest checks rerun attempt advancement, failed item resets, unchanged items and latest check restoration.
func TestRerunFailedJobsEndpointSemanticsAndCompleteRestoresLatest(t *testing.T) {
	start := time.Date(2026, 5, 6, 7, 8, 9, 0, time.UTC)
	clk := clock.NewClock(start)
	f := newCoreTestFake(t, func(cfg *Config) { cfg.Clock = clk })
	suiteID := int64(8001)
	f.SetWorkflowRuns(
		WorkflowRun{
			ID:           6001,
			Name:         "ci",
			Event:        "pull_request",
			Status:       "completed",
			Conclusion:   "failure",
			HeadSHA:      "head-r",
			CheckSuiteID: suiteID,
			RunAttempt:   1,
			StartedAt:    start.Add(-time.Hour),
			UpdatedAt:    start.Add(-30 * time.Minute),
			URL:          "https://example.test/runs/6001",
		},
		WorkflowRun{
			ID:           6002,
			Name:         "other",
			Event:        "push",
			Status:       "completed",
			Conclusion:   "success",
			HeadSHA:      "head-r",
			CheckSuiteID: 8999,
			RunAttempt:   1,
			StartedAt:    start,
			UpdatedAt:    start,
		},
	)
	f.SetJobs(6001,
		Job{ID: 6101, RunID: 6001, Name: "failed", Status: "completed", Conclusion: "failure", Labels: []string{"linux"}, Steps: []Step{{Name: "run", Status: "completed", Conclusion: "failure"}}},
		Job{ID: 6102, RunID: 6001, Name: "timed", Status: "completed", Conclusion: "timed_out"},
		Job{ID: 6103, RunID: 6001, Name: "cancelled", Status: "completed", Conclusion: "cancelled"},
		Job{ID: 6104, RunID: 6001, Name: "passed", Status: "completed", Conclusion: "success", Labels: []string{"linux"}},
		Job{ID: 6105, RunID: 6001, Name: "skipped", Status: "completed", Conclusion: "skipped"},
	)
	head := "head-r"
	f.SetChecks(head,
		CheckRun{ID: 7101, Name: "build", Status: "completed", Conclusion: "success", AppID: 1, CheckSuiteID: suiteID, StartedAt: start.Add(-2 * time.Hour), CompletedAt: start.Add(-90 * time.Minute)},
		CheckRun{ID: 7102, Name: "build", Status: "completed", Conclusion: "failure", AppID: 1, CheckSuiteID: suiteID, StartedAt: start.Add(-50 * time.Minute), CompletedAt: start.Add(-40 * time.Minute), Output: CheckRunOutput{Title: "failed"}},
		CheckRun{ID: 7103, Name: "test", Status: "completed", Conclusion: "success", AppID: 1, CheckSuiteID: suiteID, StartedAt: start.Add(-50 * time.Minute), CompletedAt: start.Add(-45 * time.Minute)},
		CheckRun{ID: 7104, Name: "lint", Status: "completed", Conclusion: "timed_out", AppID: 1, CheckSuiteID: suiteID, StartedAt: start.Add(-50 * time.Minute), CompletedAt: start.Add(-45 * time.Minute)},
		CheckRun{ID: 7105, Name: "other-suite", Status: "completed", Conclusion: "failure", AppID: 1, CheckSuiteID: 9999, StartedAt: start.Add(-50 * time.Minute), CompletedAt: start.Add(-45 * time.Minute)},
		CheckRun{ID: 7106, Name: "cancelled", Status: "completed", Conclusion: "cancelled", AppID: 1, CheckSuiteID: suiteID, StartedAt: start.Add(-50 * time.Minute), CompletedAt: start.Add(-45 * time.Minute)},
	)

	initialLatest, _ := checksTestDecodeCheckRuns(t, f, "/repos/acme/project/commits/"+head+"/check-runs?check_name=build&filter=latest")
	checksTestRequireIDs(t, initialLatest, []int64{7102})
	if initialLatest.CheckRuns[0].Status != "completed" || initialLatest.CheckRuns[0].Conclusion == nil || *initialLatest.CheckRuns[0].Conclusion != "failure" {
		t.Fatalf("initial latest build = %+v", initialLatest.CheckRuns[0])
	}

	t1 := start.Add(10 * time.Minute)
	clk.Advance(10 * time.Minute)
	rerunPath := "/repos/acme/project/actions/runs/6001/rerun-failed-jobs"
	resp, body := coreDoRequest(t, f, http.MethodPost, rerunPath, nil, nil)
	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("rerun status = %d, want 201, body=%q", resp.StatusCode, body)
	}
	if len(body) != 0 {
		t.Fatalf("rerun body = %q, want empty", body)
	}
	requests := f.Requests()
	lastRequest := requests[len(requests)-1]
	if lastRequest.Method != http.MethodPost || lastRequest.Path != rerunPath || lastRequest.Route != "/repos/acme/project/actions/runs/{run_id}/rerun-failed-jobs" || lastRequest.Status != http.StatusCreated {
		t.Fatalf("rerun request record = %+v", lastRequest)
	}

	resp, body = coreDoRequest(t, f, http.MethodGet, "/repos/acme/project/actions/runs/6001", nil, nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("run read status = %d", resp.StatusCode)
	}
	var rerunRun runsTestWorkflowRun
	coreDecodeBody(t, body, &rerunRun)
	if rerunRun.RunAttempt != 2 || rerunRun.Status != "queued" || rerunRun.Conclusion != nil {
		t.Fatalf("rerun run = %+v", rerunRun)
	}
	if rerunRun.RunStartedAt == nil || *rerunRun.RunStartedAt != formatTimestamp(t1) || rerunRun.UpdatedAt == nil || *rerunRun.UpdatedAt != formatTimestamp(t1) {
		t.Fatalf("rerun run times = %v/%v, want %s", rerunRun.RunStartedAt, rerunRun.UpdatedAt, formatTimestamp(t1))
	}
	if rerunRun.HeadSHA != head || rerunRun.CheckSuiteID != suiteID || rerunRun.HTMLURL != "https://example.test/runs/6001" {
		t.Fatalf("rerun run identity changed: %+v", rerunRun)
	}
	otherRun, _ := runsTestDecodeWorkflowRuns(t, f, "/repos/acme/project/actions/runs?head_sha="+head)
	if got := runsTestFindRun(t, otherRun.WorkflowRuns, 6002); got.RunAttempt != 1 || got.Status != "completed" || got.Conclusion == nil || *got.Conclusion != "success" {
		t.Fatalf("unrelated run changed: %+v", got)
	}

	jobs, _ := runsTestDecodeJobs(t, f, "/repos/acme/project/actions/runs/6001/jobs")
	if jobs.TotalCount != 5 {
		t.Fatalf("jobs total after rerun = %d", jobs.TotalCount)
	}
	wantJobStatus := map[int64]string{6101: "queued", 6102: "queued", 6103: "queued", 6104: "completed", 6105: "completed"}
	wantJobConclusion := map[int64]string{6104: "success", 6105: "skipped"}
	for id, wantStatus := range wantJobStatus {
		job := runsTestFindJob(t, jobs.Jobs, id)
		if job.Status != wantStatus {
			t.Fatalf("job %d status = %q, want %q", id, job.Status, wantStatus)
		}
		if wantConclusion, has := wantJobConclusion[id]; has {
			if job.Conclusion == nil || *job.Conclusion != wantConclusion {
				t.Fatalf("job %d conclusion = %v, want %q", id, job.Conclusion, wantConclusion)
			}
		} else if job.Conclusion != nil {
			t.Fatalf("failed job %d conclusion = %q, want nil", id, *job.Conclusion)
		}
	}
	job6101 := runsTestFindJob(t, jobs.Jobs, 6101)
	if len(job6101.Labels) != 1 || job6101.Labels[0] != "linux" || len(job6101.Steps) != 1 || job6101.Steps[0].Name != "run" || job6101.Steps[0].Conclusion == nil || *job6101.Steps[0].Conclusion != "failure" {
		t.Fatalf("failed job details changed: %+v", job6101)
	}

	checks, _ := checksTestDecodeCheckRuns(t, f, "/repos/acme/project/commits/"+head+"/check-runs")
	if checks.TotalCount != 6 {
		t.Fatalf("checks total after rerun = %d, want 6", checks.TotalCount)
	}
	for _, id := range []int64{7102, 7104, 7106} {
		check := checksTestFindRun(t, checks.CheckRuns, id)
		if check.Status != "queued" || check.Conclusion != nil || check.CompletedAt != nil {
			t.Fatalf("failed check %d not reset: %+v", id, check)
		}
		if check.StartedAt == nil || *check.StartedAt != formatTimestamp(t1) {
			t.Fatalf("failed check %d started_at = %v, want %s", id, check.StartedAt, formatTimestamp(t1))
		}
	}
	check7102 := checksTestFindRun(t, checks.CheckRuns, 7102)
	if check7102.Name != "build" || check7102.Output.Title != "failed" {
		t.Fatalf("failed check details changed: %+v", check7102)
	}
	check7101 := checksTestFindRun(t, checks.CheckRuns, 7101)
	if check7101.Status != "completed" || check7101.Conclusion == nil || *check7101.Conclusion != "success" || check7101.CompletedAt == nil || *check7101.CompletedAt != formatTimestamp(start.Add(-90*time.Minute)) {
		t.Fatalf("successful check changed: %+v", check7101)
	}
	check7103 := checksTestFindRun(t, checks.CheckRuns, 7103)
	if check7103.Status != "completed" || check7103.Conclusion == nil || *check7103.Conclusion != "success" {
		t.Fatalf("successful test check changed: %+v", check7103)
	}
	check7105 := checksTestFindRun(t, checks.CheckRuns, 7105)
	if check7105.Status != "completed" || check7105.Conclusion == nil || *check7105.Conclusion != "failure" || check7105.CompletedAt == nil || *check7105.CompletedAt != formatTimestamp(start.Add(-45*time.Minute)) {
		t.Fatalf("other-suite check changed: %+v", check7105)
	}

	latestAfterRerun, _ := checksTestDecodeCheckRuns(t, f, "/repos/acme/project/commits/"+head+"/check-runs?filter=latest")
	checksTestRequireIDs(t, latestAfterRerun, []int64{7102, 7103, 7104, 7105, 7106})
	latestBuild := checksTestFindRun(t, latestAfterRerun.CheckRuns, 7102)
	if latestBuild.Status != "queued" || latestBuild.Conclusion != nil {
		t.Fatalf("latest build after rerun = %+v", latestBuild)
	}

	t2 := t1.Add(2 * time.Minute)
	clk.Advance(2 * time.Minute)
	f.CompleteCheck(head, 7102, "success")
	latestRestored, _ := checksTestDecodeCheckRuns(t, f, "/repos/acme/project/commits/"+head+"/check-runs?check_name=build&filter=latest")
	checksTestRequireIDs(t, latestRestored, []int64{7102})
	restored := latestRestored.CheckRuns[0]
	if restored.Status != "completed" || restored.Conclusion == nil || *restored.Conclusion != "success" {
		t.Fatalf("restored latest build = %+v", restored)
	}
	if restored.StartedAt == nil || *restored.StartedAt != formatTimestamp(t1) || restored.CompletedAt == nil || *restored.CompletedAt != formatTimestamp(t2) {
		t.Fatalf("restored latest build times = %v/%v, want %s/%s", restored.StartedAt, restored.CompletedAt, formatTimestamp(t1), formatTimestamp(t2))
	}

	for _, missing := range []string{"/repos/acme/project/actions/runs/9999/rerun-failed-jobs", "/repos/acme/project/actions/runs/bad/rerun-failed-jobs"} {
		resp, body := coreDoRequest(t, f, http.MethodPost, missing, nil, nil)
		if resp.StatusCode != http.StatusNotFound {
			t.Fatalf("POST %s status = %d, want 404, body=%q", missing, resp.StatusCode, body)
		}
	}
}

// TestRerunApplyThenFailAndHookOrder checks hook ordering and side effects for apply-then-fail and plain failed reruns.
func TestRerunApplyThenFailAndHookOrder(t *testing.T) {
	t.Run("apply-then-fail", func(t *testing.T) {
		start := time.Date(2026, 6, 7, 8, 9, 10, 0, time.UTC)
		clk := clock.NewClock(start)
		f := newCoreTestFake(t, func(cfg *Config) { cfg.Clock = clk })
		f.SetWorkflowRuns(WorkflowRun{ID: 6501, Name: "ci", Event: "push", Status: "completed", Conclusion: "failure", HeadSHA: "head-6501", CheckSuiteID: 650, RunAttempt: 1, StartedAt: start, UpdatedAt: start.Add(time.Minute)})
		f.SetJobs(6501, Job{ID: 6511, RunID: 6501, Name: "failed", Status: "completed", Conclusion: "failure"})
		f.SetChecks("head-6501", CheckRun{ID: 6601, Name: "build", Status: "completed", Conclusion: "failure", AppID: 1, CheckSuiteID: 650, StartedAt: start, CompletedAt: start.Add(time.Minute)})

		var mu sync.Mutex
		var events []string
		f.KillOn("POST /repos/{owner}/{repo}/actions/runs/{run_id}/rerun-failed-jobs", func() {
			run, _ := f.store.runByID(6501)
			mu.Lock()
			events = append(events, fmt.Sprintf("before:%d:%s:%s", run.RunAttempt, run.Status, run.Conclusion))
			mu.Unlock()
		})
		f.KillAt("POST /repos/acme/project/actions/runs/6501/rerun-failed-jobs", HookAfter, func() {
			run, _ := f.store.runByID(6501)
			mu.Lock()
			events = append(events, fmt.Sprintf("after:%d:%s:%s", run.RunAttempt, run.Status, run.Conclusion))
			mu.Unlock()
		})
		f.Inject(Fault{
			Endpoint:      "POST /repos/{owner}/{repo}/actions/runs/{run_id}/rerun-failed-jobs",
			Status:        http.StatusServiceUnavailable,
			Body:          `{"message":"rerun failed"}`,
			Headers:       map[string]string{"Retry-After": "5"},
			Times:         1,
			ApplyThenFail: true,
		})

		t1 := start.Add(3 * time.Minute)
		clk.Advance(3 * time.Minute)
		resp, body := coreDoRequest(t, f, http.MethodPost, "/repos/acme/project/actions/runs/6501/rerun-failed-jobs", nil, nil)
		if resp.StatusCode != http.StatusServiceUnavailable || string(body) != `{"message":"rerun failed"}` {
			t.Fatalf("apply-then-fail status=%d body=%q", resp.StatusCode, body)
		}
		if got := resp.Header.Get("Retry-After"); got != "5" {
			t.Fatalf("apply-then-fail Retry-After = %q, want 5", got)
		}
		requests := f.Requests()
		postRequest := requests[len(requests)-1]
		if postRequest.Method != http.MethodPost || postRequest.Route != "/repos/acme/project/actions/runs/{run_id}/rerun-failed-jobs" || postRequest.Status != http.StatusServiceUnavailable {
			t.Fatalf("recorded apply-then-fail request = %+v", postRequest)
		}
		mu.Lock()
		gotEvents := append([]string(nil), events...)
		mu.Unlock()
		wantEvents := []string{"before:1:completed:failure", "after:2:queued:"}
		if !reflect.DeepEqual(gotEvents, wantEvents) {
			t.Fatalf("hook events = %v, want %v", gotEvents, wantEvents)
		}

		run, _ := runsTestDecodeWorkflowRuns(t, f, "/repos/acme/project/actions/runs?head_sha=head-6501")
		gotRun := runsTestFindRun(t, run.WorkflowRuns, 6501)
		if gotRun.RunAttempt != 2 || gotRun.Status != "queued" || gotRun.Conclusion != nil || gotRun.RunStartedAt == nil || *gotRun.RunStartedAt != formatTimestamp(t1) {
			t.Fatalf("apply-then-fail run state = %+v", gotRun)
		}
		jobs, _ := runsTestDecodeJobs(t, f, "/repos/acme/project/actions/runs/6501/jobs")
		job := runsTestFindJob(t, jobs.Jobs, 6511)
		if job.Status != "queued" || job.Conclusion != nil {
			t.Fatalf("apply-then-fail job state = %+v", job)
		}
		checks, _ := checksTestDecodeCheckRuns(t, f, "/repos/acme/project/commits/head-6501/check-runs")
		check := checksTestFindRun(t, checks.CheckRuns, 6601)
		if check.Status != "queued" || check.Conclusion != nil || check.CompletedAt != nil || check.StartedAt == nil || *check.StartedAt != formatTimestamp(t1) {
			t.Fatalf("apply-then-fail check state = %+v", check)
		}
		if left := f.UnconsumedFaults(); len(left) != 0 {
			t.Fatalf("unconsumed faults = %+v", left)
		}
	})

	t.Run("plain-failure-skips-rerun", func(t *testing.T) {
		start := time.Date(2026, 6, 7, 8, 9, 10, 0, time.UTC)
		clk := clock.NewClock(start)
		f := newCoreTestFake(t, func(cfg *Config) { cfg.Clock = clk })
		f.SetWorkflowRuns(WorkflowRun{ID: 6502, Name: "ci", Event: "push", Status: "completed", Conclusion: "failure", HeadSHA: "head-6502", CheckSuiteID: 652, RunAttempt: 1, StartedAt: start, UpdatedAt: start.Add(time.Minute)})
		f.SetJobs(6502, Job{ID: 6521, RunID: 6502, Name: "failed", Status: "completed", Conclusion: "failure"})
		f.SetChecks("head-6502", CheckRun{ID: 6621, Name: "build", Status: "completed", Conclusion: "failure", AppID: 1, CheckSuiteID: 652, StartedAt: start, CompletedAt: start.Add(time.Minute)})
		f.Inject(Fault{
			Endpoint: "POST /repos/{owner}/{repo}/actions/runs/{run_id}/rerun-failed-jobs",
			Status:   http.StatusInternalServerError,
			Body:     `{"message":"plain"}`,
			Times:    1,
		})
		resp, body := coreDoRequest(t, f, http.MethodPost, "/repos/acme/project/actions/runs/6502/rerun-failed-jobs", nil, nil)
		if resp.StatusCode != http.StatusInternalServerError || string(body) != `{"message":"plain"}` {
			t.Fatalf("plain failure status=%d body=%q", resp.StatusCode, body)
		}
		runs, _ := runsTestDecodeWorkflowRuns(t, f, "/repos/acme/project/actions/runs?head_sha=head-6502")
		run := runsTestFindRun(t, runs.WorkflowRuns, 6502)
		if run.RunAttempt != 1 || run.Status != "completed" || run.Conclusion == nil || *run.Conclusion != "failure" || run.RunStartedAt == nil || *run.RunStartedAt != formatTimestamp(start) {
			t.Fatalf("plain failure changed run: %+v", run)
		}
		jobs, _ := runsTestDecodeJobs(t, f, "/repos/acme/project/actions/runs/6502/jobs")
		job := runsTestFindJob(t, jobs.Jobs, 6521)
		if job.Status != "completed" || job.Conclusion == nil || *job.Conclusion != "failure" {
			t.Fatalf("plain failure changed job: %+v", job)
		}
		checks, _ := checksTestDecodeCheckRuns(t, f, "/repos/acme/project/commits/head-6502/check-runs")
		check := checksTestFindRun(t, checks.CheckRuns, 6621)
		if check.Status != "completed" || check.Conclusion == nil || *check.Conclusion != "failure" || check.CompletedAt == nil || *check.CompletedAt != formatTimestamp(start.Add(time.Minute)) {
			t.Fatalf("plain failure changed check: %+v", check)
		}
	})
}

// TestCancelRunEndpointStatesAndErrors checks cancellation of in-progress runs, conflict and missing run responses and mutation guards.
func TestCancelRunEndpointStatesAndErrors(t *testing.T) {
	start := time.Date(2026, 7, 8, 9, 10, 11, 0, time.UTC)
	clk := clock.NewClock(start)
	f := newCoreTestFake(t, func(cfg *Config) { cfg.Clock = clk })
	f.SetWorkflowRuns(
		WorkflowRun{ID: 7001, Name: "ci", Event: "pull_request", Status: "in_progress", HeadSHA: "head-c", CheckSuiteID: 700, RunAttempt: 1, StartedAt: start.Add(-2 * time.Minute), UpdatedAt: start.Add(-time.Minute), URL: "https://example.test/runs/7001"},
		WorkflowRun{ID: 7002, Name: "ci", Event: "push", Status: "completed", Conclusion: "success", HeadSHA: "head-d", CheckSuiteID: 701, RunAttempt: 1, StartedAt: start.Add(-2 * time.Minute), UpdatedAt: start.Add(-time.Minute)},
	)
	f.SetJobs(7001,
		Job{ID: 7101, RunID: 7001, Name: "running", Status: "in_progress", Labels: []string{"linux"}},
		Job{ID: 7102, RunID: 7001, Name: "waiting", Status: "queued", Labels: []string{"linux"}},
		Job{ID: 7103, RunID: 7001, Name: "passed", Status: "completed", Conclusion: "success"},
		Job{ID: 7104, RunID: 7001, Name: "failed", Status: "completed", Conclusion: "failure"},
	)

	t1 := start.Add(5 * time.Minute)
	clk.Advance(5 * time.Minute)
	cancelPath := "/repos/acme/project/actions/runs/7001/cancel"
	resp, body := coreDoRequest(t, f, http.MethodPost, cancelPath, nil, nil)
	if resp.StatusCode != http.StatusAccepted {
		t.Fatalf("cancel status = %d, want 202, body=%q", resp.StatusCode, body)
	}
	if len(body) != 0 {
		t.Fatalf("cancel body = %q, want empty", body)
	}
	requests := f.Requests()
	lastRequest := requests[len(requests)-1]
	if lastRequest.Method != http.MethodPost || lastRequest.Path != cancelPath || lastRequest.Route != "/repos/acme/project/actions/runs/{run_id}/cancel" || lastRequest.Status != http.StatusAccepted {
		t.Fatalf("cancel request record = %+v", lastRequest)
	}

	runs, _ := runsTestDecodeWorkflowRuns(t, f, "/repos/acme/project/actions/runs?head_sha=head-c")
	run := runsTestFindRun(t, runs.WorkflowRuns, 7001)
	if run.Status != "completed" || run.Conclusion == nil || *run.Conclusion != "cancelled" {
		t.Fatalf("cancelled run = %+v", run)
	}
	if run.UpdatedAt == nil || *run.UpdatedAt != formatTimestamp(t1) {
		t.Fatalf("cancelled run updated_at = %v, want %s", run.UpdatedAt, formatTimestamp(t1))
	}
	if run.RunStartedAt == nil || *run.RunStartedAt != formatTimestamp(start.Add(-2*time.Minute)) || run.RunAttempt != 1 || run.HeadSHA != "head-c" {
		t.Fatalf("cancelled run changed unrelated fields: %+v", run)
	}

	jobs, _ := runsTestDecodeJobs(t, f, "/repos/acme/project/actions/runs/7001/jobs")
	running := runsTestFindJob(t, jobs.Jobs, 7101)
	if running.Status != "completed" || running.Conclusion == nil || *running.Conclusion != "cancelled" || len(running.Labels) != 1 || running.Labels[0] != "linux" {
		t.Fatalf("cancelled in_progress job = %+v", running)
	}
	waiting := runsTestFindJob(t, jobs.Jobs, 7102)
	if waiting.Status != "queued" || waiting.Conclusion != nil {
		t.Fatalf("queued job after cancel = %+v", waiting)
	}
	passed := runsTestFindJob(t, jobs.Jobs, 7103)
	if passed.Status != "completed" || passed.Conclusion == nil || *passed.Conclusion != "success" {
		t.Fatalf("passed job after cancel = %+v", passed)
	}
	failed := runsTestFindJob(t, jobs.Jobs, 7104)
	if failed.Status != "completed" || failed.Conclusion == nil || *failed.Conclusion != "failure" {
		t.Fatalf("failed job after cancel = %+v", failed)
	}

	for _, path := range []string{cancelPath, "/repos/acme/project/actions/runs/7002/cancel"} {
		resp, body := coreDoRequest(t, f, http.MethodPost, path, nil, nil)
		if resp.StatusCode != http.StatusConflict {
			t.Fatalf("POST %s status = %d, want 409, body=%q", path, resp.StatusCode, body)
		}
		var errBody map[string]string
		coreDecodeBody(t, body, &errBody)
		if errBody["message"] == "" {
			t.Fatalf("POST %s 409 body = %q, want message", path, body)
		}
	}
	runAfterConflict, _ := runsTestDecodeWorkflowRuns(t, f, "/repos/acme/project/actions/runs?head_sha=head-c")
	reloaded := runsTestFindRun(t, runAfterConflict.WorkflowRuns, 7001)
	if reloaded.Status != "completed" || reloaded.Conclusion == nil || *reloaded.Conclusion != "cancelled" || reloaded.UpdatedAt == nil || *reloaded.UpdatedAt != formatTimestamp(t1) {
		t.Fatalf("conflict changed completed run: %+v", reloaded)
	}
	finished, _ := runsTestDecodeWorkflowRuns(t, f, "/repos/acme/project/actions/runs?head_sha=head-d")
	finishedRun := runsTestFindRun(t, finished.WorkflowRuns, 7002)
	if finishedRun.Status != "completed" || finishedRun.Conclusion == nil || *finishedRun.Conclusion != "success" || finishedRun.UpdatedAt == nil || *finishedRun.UpdatedAt != formatTimestamp(start.Add(-time.Minute)) {
		t.Fatalf("cancelling finished run changed it: %+v", finishedRun)
	}

	for _, missing := range []string{"/repos/acme/project/actions/runs/9999/cancel", "/repos/acme/project/actions/runs/not-a-number/cancel"} {
		resp, body := coreDoRequest(t, f, http.MethodPost, missing, nil, nil)
		if resp.StatusCode != http.StatusNotFound {
			t.Fatalf("POST %s status = %d, want 404, body=%q", missing, resp.StatusCode, body)
		}
	}
	if got := f.Unmodelled(); len(got) != 0 {
		t.Fatalf("unmodelled requests = %+v, want none", got)
	}
}

// TestRunnersListFieldsPaginationAndConditional checks runner wire fields, pagination, ETags, conditional GETs and replacement invalidation.
func TestRunnersListFieldsPaginationAndConditional(t *testing.T) {
	start := time.Date(2026, 8, 9, 10, 11, 12, 0, time.UTC)
	clk := clock.NewClock(start)
	f := newCoreTestFake(t, func(cfg *Config) { cfg.Clock = clk })
	base, err := url.Parse(f.URL())
	if err != nil {
		t.Fatalf("parse fake URL: %v", err)
	}
	runnersInput := []Runner{
		{ID: 1, Name: "self-hosted-1", Status: "online", Busy: false, Labels: []string{"self-hosted", "linux"}},
		{ID: 2, Name: "self-hosted-2", Status: "online", Busy: true, Labels: []string{"self-hosted", "gpu"}},
		{ID: 3, Name: "hosted-gh", Status: "offline", Busy: false, Labels: []string{"ubuntu-latest"}},
		{ID: 4, Name: "minimal", Status: "online", Labels: nil},
		{ID: 5, Name: "fifth", Status: "online", Busy: true, Labels: []string{"linux"}},
	}
	f.SetRunners(runnersInput...)
	runnersInput[0].Name = "mutated"
	runnersInput[0].Labels[0] = "mutated"

	page1Path := "/repos/acme/project/actions/runners?tag=r&per_page=2&page=1"
	page1, resp1 := runsTestDecodeRunners(t, f, page1Path)
	if page1.TotalCount != 5 || len(page1.Runners) != 2 || page1.Runners[0].ID != 1 || page1.Runners[1].ID != 2 {
		t.Fatalf("runners page1 = %+v", page1)
	}
	r1 := page1.Runners[0]
	if r1.Name != "self-hosted-1" || r1.Status != "online" || r1.Busy {
		t.Fatalf("runner1 fields = %+v", r1)
	}
	if !reflect.DeepEqual(r1.Labels, []runsTestRunnerLabel{{Name: "self-hosted"}, {Name: "linux"}}) {
		t.Fatalf("runner1 labels = %+v", r1.Labels)
	}
	r2 := page1.Runners[1]
	if r2.Name != "self-hosted-2" || r2.Status != "online" || !r2.Busy || !reflect.DeepEqual(r2.Labels, []runsTestRunnerLabel{{Name: "self-hosted"}, {Name: "gpu"}}) {
		t.Fatalf("runner2 fields = %+v", r2)
	}
	etag := resp1.Header.Get("ETag")
	if !runsTestStrongETag.MatchString(etag) {
		t.Fatalf("runners ETag = %q", etag)
	}
	links1 := coreParseLinks(t, resp1.Header.Get("Link"))
	if _, ok := links1["prev"]; ok {
		t.Fatalf("runners page1 has prev link: %v", links1)
	}
	coreRequireLinkQuery(t, links1["next"], base, map[string]string{"tag": "r", "per_page": "2", "page": "2"})
	notModified, body304 := coreDoRequest(t, f, http.MethodGet, page1Path, nil, http.Header{"If-None-Match": []string{etag}})
	if notModified.StatusCode != http.StatusNotModified || len(body304) != 0 {
		t.Fatalf("conditional runners status=%d body=%q", notModified.StatusCode, body304)
	}
	if got := notModified.Header.Get("ETag"); got != etag {
		t.Fatalf("runners 304 ETag = %q, want %q", got, etag)
	}
	if got := notModified.Header.Get("Link"); got != resp1.Header.Get("Link") {
		t.Fatalf("runners 304 Link = %q, want %q", got, resp1.Header.Get("Link"))
	}

	page2, resp2 := runsTestDecodeRunners(t, f, "/repos/acme/project/actions/runners?tag=r&per_page=2&page=2")
	if page2.TotalCount != 5 || len(page2.Runners) != 2 || page2.Runners[0].ID != 3 || page2.Runners[1].ID != 4 {
		t.Fatalf("runners page2 = %+v", page2)
	}
	r3 := page2.Runners[0]
	if r3.Name != "hosted-gh" || r3.Status != "offline" || r3.Busy || !reflect.DeepEqual(r3.Labels, []runsTestRunnerLabel{{Name: "ubuntu-latest"}}) {
		t.Fatalf("runner3 fields = %+v", r3)
	}
	r4 := page2.Runners[1]
	if r4.Name != "minimal" || r4.Status != "online" || r4.Busy || r4.Labels == nil || len(r4.Labels) != 0 {
		t.Fatalf("runner4 empty labels = %+v", r4)
	}
	links2 := coreParseLinks(t, resp2.Header.Get("Link"))
	coreRequireLinkQuery(t, links2["next"], base, map[string]string{"tag": "r", "per_page": "2", "page": "3"})
	coreRequireLinkQuery(t, links2["prev"], base, map[string]string{"tag": "r", "per_page": "2", "page": "1"})

	page3, resp3 := runsTestDecodeRunners(t, f, "/repos/acme/project/actions/runners?tag=r&per_page=2&page=3")
	if page3.TotalCount != 5 || len(page3.Runners) != 1 || page3.Runners[0].ID != 5 || !page3.Runners[0].Busy {
		t.Fatalf("runners page3 = %+v", page3)
	}
	if _, ok := coreParseLinks(t, resp3.Header.Get("Link"))["next"]; ok {
		t.Fatalf("runners last page has next link: %v", resp3.Header.Get("Link"))
	}

	requests := f.Requests()
	found := false
	for _, request := range requests {
		if request.Path == "/repos/acme/project/actions/runners" && request.Route == "/repos/acme/project/actions/runners" {
			if !request.Modelled || request.Status != http.StatusOK {
				t.Fatalf("runners request metadata = %+v", request)
			}
			found = true
			break
		}
	}
	if !found {
		t.Fatalf("runners request not recorded in %+v", requests)
	}

	f.SetRunners(Runner{ID: 9, Name: "changed", Status: "online", Busy: true, Labels: []string{"linux"}})
	_, changedResp := runsTestDecodeRunners(t, f, page1Path)
	if changedETag := changedResp.Header.Get("ETag"); changedETag == etag {
		t.Fatalf("runners ETag did not change after replacement: %q", changedETag)
	}
	f.SetRunners()
	empty, _ := runsTestDecodeRunners(t, f, "/repos/acme/project/actions/runners")
	if empty.TotalCount != 0 || empty.Runners == nil || len(empty.Runners) != 0 {
		t.Fatalf("empty runners = %+v, want total 0 and []", empty)
	}
}

// TestRunsEndpointsFaultInjectionAndUnmodelled checks run endpoint fault injection, cancellation and unmodelled request recording.
func TestRunsEndpointsFaultInjectionAndUnmodelled(t *testing.T) {
	t.Run("faults", func(t *testing.T) {
		start := time.Date(2026, 9, 10, 11, 12, 13, 0, time.UTC)
		clk := clock.NewClock(start)
		f := newCoreTestFake(t, func(cfg *Config) { cfg.Clock = clk })
		f.SetWorkflowRuns(WorkflowRun{ID: 8001, Name: "ci", Event: "push", Status: "in_progress", HeadSHA: "head-f", CheckSuiteID: 800, RunAttempt: 1, StartedAt: start, UpdatedAt: start})
		f.SetJobs(8001,
			Job{ID: 8101, RunID: 8001, Name: "a", Status: "in_progress"},
			Job{ID: 8102, RunID: 8001, Name: "b", Status: "queued"},
		)
		jobsPath := "/repos/acme/project/actions/runs/8001/jobs"
		f.Inject(Fault{
			Endpoint: "GET " + jobsPath,
			Status:   http.StatusTooManyRequests,
			Body:     `{"message":"slow down"}`,
			Headers: map[string]string{
				"Retry-After":           "9",
				"X-RateLimit-Reset":     "1800000001",
				"X-RateLimit-Remaining": "0",
			},
			Times: 1,
		})
		resp, body := coreDoRequest(t, f, http.MethodGet, jobsPath, nil, nil)
		if resp.StatusCode != http.StatusTooManyRequests || string(body) != `{"message":"slow down"}` {
			t.Fatalf("jobs fault status=%d body=%q", resp.StatusCode, body)
		}
		if resp.Header.Get("Retry-After") != "9" || resp.Header.Get("X-RateLimit-Reset") != "1800000001" || resp.Header.Get("X-RateLimit-Remaining") != "0" {
			t.Fatalf("jobs fault headers = %v", resp.Header)
		}
		jobs, _ := runsTestDecodeJobs(t, f, jobsPath)
		if jobs.TotalCount != 2 {
			t.Fatalf("jobs after fault total = %d, want 2", jobs.TotalCount)
		}

		cancelPath := "/repos/acme/project/actions/runs/8001/cancel"
		f.Inject(Fault{
			Endpoint: "POST /repos/{owner}/{repo}/actions/runs/{run_id}/cancel",
			Status:   http.StatusServiceUnavailable,
			Times:    1,
		})
		resp, _ = coreDoRequest(t, f, http.MethodPost, cancelPath, nil, nil)
		if resp.StatusCode != http.StatusServiceUnavailable {
			t.Fatalf("cancel fault status = %d, want 503", resp.StatusCode)
		}
		runs, _ := runsTestDecodeWorkflowRuns(t, f, "/repos/acme/project/actions/runs?head_sha=head-f")
		if run := runsTestFindRun(t, runs.WorkflowRuns, 8001); run.Status != "in_progress" {
			t.Fatalf("non-apply cancel fault changed run: %+v", run)
		}
		resp, _ = coreDoRequest(t, f, http.MethodPost, cancelPath, nil, nil)
		if resp.StatusCode != http.StatusAccepted {
			t.Fatalf("cancel after fault status = %d, want 202", resp.StatusCode)
		}
		if left := f.UnconsumedFaults(); len(left) != 0 {
			t.Fatalf("unconsumed faults = %+v", left)
		}
	})

	t.Run("unmodelled", func(t *testing.T) {
		f := newCoreTestFake(t, nil)
		f.SetWorkflowRuns(WorkflowRun{ID: 8001, Name: "ci", Event: "push", Status: "in_progress", HeadSHA: "head-f", CheckSuiteID: 800, RunAttempt: 1})
		for _, tc := range []struct {
			method string
			path   string
		}{
			{method: http.MethodGet, path: "/repos/acme/project/actions/runs/8001/artifacts"},
			{method: http.MethodPost, path: "/repos/acme/project/actions/runs"},
			{method: http.MethodGet, path: "/repos/other/project/actions/runs"},
			{method: http.MethodGet, path: "/repos/acme/project/actions/jobs/8001"},
		} {
			resp, _ := coreDoRequest(t, f, tc.method, tc.path, nil, nil)
			if resp.StatusCode != http.StatusNotImplemented {
				t.Fatalf("%s %s status = %d, want 501", tc.method, tc.path, resp.StatusCode)
			}
		}
		resp, _ := coreDoRequest(t, f, http.MethodGet, "/repos/acme/project/actions/runs/8001/jobs", nil, nil)
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("modelled jobs status = %d, want 200", resp.StatusCode)
		}
		unmodelled := f.Unmodelled()
		if len(unmodelled) != 4 {
			t.Fatalf("unmodelled count = %d, want 4: %+v", len(unmodelled), unmodelled)
		}
		for i, request := range unmodelled {
			if request.Modelled || request.Route != "" || request.Status != http.StatusNotImplemented {
				t.Fatalf("unmodelled request %d = %+v", i, request)
			}
		}
		if unmodelled[0].Path != "/repos/acme/project/actions/runs/8001/artifacts" || unmodelled[1].Method != http.MethodPost || unmodelled[2].Path != "/repos/other/project/actions/runs" {
			t.Fatalf("unmodelled request fields = %+v", unmodelled)
		}
	})
}

// TestInProgressJobsSyntheticIDsAvoidScriptedCollisions checks that synthetic run and job identifiers returned by endpoints do not collide with scripted identifiers.
func TestInProgressJobsSyntheticIDsAvoidScriptedCollisions(t *testing.T) {
	start := time.Date(2026, 10, 11, 12, 13, 14, 0, time.UTC)
	clk := clock.NewClock(start)
	f := newCoreTestFake(t, func(cfg *Config) { cfg.Clock = clk })
	const scriptedRunID int64 = 1_000_000_000
	const scriptedJobID int64 = 1_000_000_001
	f.SetWorkflowRuns(WorkflowRun{ID: scriptedRunID, Name: "scripted", Event: "push", Status: "in_progress", HeadSHA: "head-s", CheckSuiteID: 900, RunAttempt: 1, StartedAt: start, UpdatedAt: start})
	f.SetJobs(scriptedRunID, Job{ID: scriptedJobID, RunID: scriptedRunID, Name: "scripted-job", Status: "in_progress", Labels: []string{}})
	f.SetInProgressJobs(2)

	inProgress, _ := runsTestDecodeWorkflowRuns(t, f, "/repos/acme/project/actions/runs?status=in_progress")
	if inProgress.TotalCount != 2 || len(inProgress.WorkflowRuns) != 2 {
		t.Fatalf("in_progress runs = %+v, want 2", inProgress)
	}
	if inProgress.WorkflowRuns[0].ID != scriptedRunID || inProgress.WorkflowRuns[0].Name != "scripted" {
		t.Fatalf("scripted in_progress run = %+v", inProgress.WorkflowRuns[0])
	}
	synthetic := inProgress.WorkflowRuns[1]
	if synthetic.ID == scriptedRunID || synthetic.ID == scriptedJobID {
		t.Fatalf("synthetic run ID %d collides with scripted IDs %d/%d", synthetic.ID, scriptedRunID, scriptedJobID)
	}
	if synthetic.Name != "in-progress" || synthetic.Status != "in_progress" {
		t.Fatalf("synthetic run = %+v", synthetic)
	}

	resp, body := coreDoRequest(t, f, http.MethodGet, fmt.Sprintf("/repos/acme/project/actions/runs/%d", synthetic.ID), nil, nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("GET synthetic run status = %d, body=%q", resp.StatusCode, body)
	}
	var single runsTestWorkflowRun
	coreDecodeBody(t, body, &single)
	if single.ID != synthetic.ID || single.Name != "in-progress" || single.Status != "in_progress" {
		t.Fatalf("single synthetic run = %+v", single)
	}
	resp, body = coreDoRequest(t, f, http.MethodGet, fmt.Sprintf("/repos/acme/project/actions/runs/%d", scriptedRunID), nil, nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("GET scripted run status = %d, body=%q", resp.StatusCode, body)
	}
	single = runsTestWorkflowRun{}
	coreDecodeBody(t, body, &single)
	if single.ID != scriptedRunID || single.Name != "scripted" {
		t.Fatalf("single scripted run = %+v", single)
	}

	scriptedJobs, _ := runsTestDecodeJobs(t, f, fmt.Sprintf("/repos/acme/project/actions/runs/%d/jobs", scriptedRunID))
	if scriptedJobs.TotalCount != 1 || len(scriptedJobs.Jobs) != 1 || scriptedJobs.Jobs[0].ID != scriptedJobID || scriptedJobs.Jobs[0].Name != "scripted-job" {
		t.Fatalf("scripted jobs = %+v", scriptedJobs)
	}
	syntheticJobs, _ := runsTestDecodeJobs(t, f, fmt.Sprintf("/repos/acme/project/actions/runs/%d/jobs", synthetic.ID))
	if syntheticJobs.TotalCount != 2 || len(syntheticJobs.Jobs) != 2 {
		t.Fatalf("synthetic jobs = %+v, want 2", syntheticJobs)
	}
	seenJobIDs := map[int64]bool{}
	for _, job := range syntheticJobs.Jobs {
		if job.RunID != synthetic.ID || job.ID == scriptedRunID || job.ID == scriptedJobID || seenJobIDs[job.ID] {
			t.Fatalf("synthetic job = %+v collides or has wrong run", job)
		}
		seenJobIDs[job.ID] = true
	}
}

// TestCancelQueuedRunAcceptedAndApplyThenFailApplies checks that cancelling a queued run returns 202 and apply-then-fail cancellation still stops the run.
func TestCancelQueuedRunAcceptedAndApplyThenFailApplies(t *testing.T) {
	start := time.Date(2026, 11, 12, 13, 14, 15, 0, time.UTC)
	clk := clock.NewClock(start)
	f := newCoreTestFake(t, func(cfg *Config) { cfg.Clock = clk })
	f.SetWorkflowRuns(
		WorkflowRun{ID: 7201, Name: "queued", Event: "pull_request", Status: "queued", HeadSHA: "head-q", CheckSuiteID: 720, RunAttempt: 1, StartedAt: start, UpdatedAt: start},
		WorkflowRun{ID: 7202, Name: "running", Event: "pull_request", Status: "in_progress", HeadSHA: "head-r", CheckSuiteID: 721, RunAttempt: 1, StartedAt: start, UpdatedAt: start},
	)
	f.SetJobs(7201, Job{ID: 7301, RunID: 7201, Name: "waiting", Status: "queued", Labels: []string{}})
	f.SetJobs(7202, Job{ID: 7302, RunID: 7202, Name: "running-job", Status: "in_progress", Labels: []string{}})

	cancelQueuedPath := "/repos/acme/project/actions/runs/7201/cancel"
	resp, body := coreDoRequest(t, f, http.MethodPost, cancelQueuedPath, nil, nil)
	if resp.StatusCode != http.StatusAccepted || len(body) != 0 {
		t.Fatalf("queued cancel status=%d body=%q, want 202 empty", resp.StatusCode, body)
	}
	requests := f.Requests()
	lastRequest := requests[len(requests)-1]
	if lastRequest.Status != http.StatusAccepted || lastRequest.Route != "/repos/acme/project/actions/runs/{run_id}/cancel" {
		t.Fatalf("queued cancel request = %+v", lastRequest)
	}
	resp, body = coreDoRequest(t, f, http.MethodGet, "/repos/acme/project/actions/runs/7201", nil, nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("GET queued run after cancel status = %d, body=%q", resp.StatusCode, body)
	}
	var queuedRun runsTestWorkflowRun
	coreDecodeBody(t, body, &queuedRun)
	if queuedRun.Status != "completed" || queuedRun.Conclusion == nil || *queuedRun.Conclusion != "cancelled" || queuedRun.UpdatedAt == nil || *queuedRun.UpdatedAt != formatTimestamp(start) {
		t.Fatalf("cancelled queued run = %+v", queuedRun)
	}

	var mu sync.Mutex
	var events []string
	f.KillOn("POST /repos/{owner}/{repo}/actions/runs/{run_id}/cancel", func() {
		run, _ := f.store.runByID(7202)
		mu.Lock()
		events = append(events, fmt.Sprintf("before:%s:%s", run.Status, run.Conclusion))
		mu.Unlock()
	})
	f.KillAt("POST /repos/{owner}/{repo}/actions/runs/{run_id}/cancel", HookAfter, func() {
		run, _ := f.store.runByID(7202)
		mu.Lock()
		events = append(events, fmt.Sprintf("after:%s:%s", run.Status, run.Conclusion))
		mu.Unlock()
	})
	f.Inject(Fault{
		Endpoint:      "POST /repos/{owner}/{repo}/actions/runs/{run_id}/cancel",
		Status:        http.StatusServiceUnavailable,
		Body:          `{"message":"cancel failed"}`,
		Headers:       map[string]string{"Retry-After": "3"},
		Times:         1,
		ApplyThenFail: true,
	})
	t1 := start.Add(time.Minute)
	clk.Advance(time.Minute)
	cancelRunningPath := "/repos/acme/project/actions/runs/7202/cancel"
	resp, body = coreDoRequest(t, f, http.MethodPost, cancelRunningPath, nil, nil)
	if resp.StatusCode != http.StatusServiceUnavailable || string(body) != `{"message":"cancel failed"}` {
		t.Fatalf("apply-then-fail cancel status=%d body=%q", resp.StatusCode, body)
	}
	if got := resp.Header.Get("Retry-After"); got != "3" {
		t.Fatalf("apply-then-fail cancel Retry-After = %q, want 3", got)
	}
	mu.Lock()
	gotEvents := append([]string(nil), events...)
	mu.Unlock()
	if want := []string{"before:in_progress:", "after:completed:cancelled"}; !reflect.DeepEqual(gotEvents, want) {
		t.Fatalf("cancel hook events = %v, want %v", gotEvents, want)
	}
	resp, body = coreDoRequest(t, f, http.MethodGet, "/repos/acme/project/actions/runs/7202", nil, nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("GET apply-then-fail run status = %d, body=%q", resp.StatusCode, body)
	}
	var cancelledRun runsTestWorkflowRun
	coreDecodeBody(t, body, &cancelledRun)
	if cancelledRun.Status != "completed" || cancelledRun.Conclusion == nil || *cancelledRun.Conclusion != "cancelled" || cancelledRun.UpdatedAt == nil || *cancelledRun.UpdatedAt != formatTimestamp(t1) {
		t.Fatalf("apply-then-fail cancelled run = %+v", cancelledRun)
	}
	jobs, _ := runsTestDecodeJobs(t, f, "/repos/acme/project/actions/runs/7202/jobs")
	job := runsTestFindJob(t, jobs.Jobs, 7302)
	if job.Status != "completed" || job.Conclusion == nil || *job.Conclusion != "cancelled" {
		t.Fatalf("apply-then-fail cancelled job = %+v", job)
	}
	if left := f.UnconsumedFaults(); len(left) != 0 {
		t.Fatalf("unconsumed faults = %+v", left)
	}
}

// TestHookAfterSkippedForMissingRunRequests checks that after-hooks do not run when rerun or cancel targets a missing run.
func TestHookAfterSkippedForMissingRunRequests(t *testing.T) {
	f := newCoreTestFake(t, nil)
	var after int32
	f.KillAt("", HookAfter, func() {
		atomic.AddInt32(&after, 1)
	})
	for _, path := range []string{
		"/repos/acme/project/actions/runs/9999/rerun-failed-jobs",
		"/repos/acme/project/actions/runs/9999/cancel",
	} {
		resp, body := coreDoRequest(t, f, http.MethodPost, path, nil, nil)
		if resp.StatusCode != http.StatusNotFound {
			t.Fatalf("POST %s status = %d, want 404, body=%q", path, resp.StatusCode, body)
		}
	}
	if got := atomic.LoadInt32(&after); got != 0 {
		t.Fatalf("after-hook ran %d times for missing run requests", got)
	}
}
