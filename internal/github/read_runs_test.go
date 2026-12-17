package github

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"reflect"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func readRunsTestRequireErrorKind(t *testing.T, err error, want Kind) *Error {
	t.Helper()
	if err == nil {
		t.Fatalf("error = nil, want %s", want)
	}
	var classified *Error
	if !errors.As(err, &classified) {
		t.Fatalf("error = %T (%v), want *Error", err, err)
	}
	if classified.Kind != want {
		t.Fatalf("error kind = %q, want %q (%v)", classified.Kind, want, err)
	}
	return classified
}

func readRunsTestRequireIDs(t *testing.T, runs []WorkflowRun, want ...int64) {
	t.Helper()
	got := make([]int64, 0, len(runs))
	for _, run := range runs {
		got = append(got, run.ID)
	}
	if len(got) != len(want) {
		t.Fatalf("run IDs = %v, want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("run IDs = %v, want %v", got, want)
		}
	}
}

func readRunsTestNextLink(r *http.Request) string {
	q := r.URL.Query()
	page, err := strconv.Atoi(q.Get("page"))
	if err != nil || page < 1 {
		page = 1
	}
	q.Set("page", strconv.Itoa(page+1))
	return fmt.Sprintf("<%s?%s>; rel=\"next\"", r.URL.Path, q.Encode())
}

func readRunsTestRunsPayload(ids ...int64) string {
	var b strings.Builder
	b.WriteString(`{"workflow_runs":[`)
	for i, id := range ids {
		if i > 0 {
			b.WriteByte(',')
		}
		_, _ = fmt.Fprintf(&b, `{"id":%d}`, id)
	}
	b.WriteString("]}")
	return b.String()
}

func readRunsTestJobsPayload(jobs ...string) string {
	return `{"jobs":[` + strings.Join(jobs, ",") + `]}`
}

func readRunsTestJobSummary(id, runID int64, status string, labels ...string) string {
	quoted := make([]string, 0, len(labels))
	for _, label := range labels {
		quoted = append(quoted, strconv.Quote(label))
	}
	return fmt.Sprintf(`{"id":%d,"run_id":%d,"status":%s,"labels":[%s]}`,
		id, runID, strconv.Quote(status), strings.Join(quoted, ","))
}

func readRunsTestIDRange(start, end int64) []int64 {
	ids := make([]int64, 0, end-start+1)
	for id := start; id <= end; id++ {
		ids = append(ids, id)
	}
	return ids
}

func readRunsTestRunJobsID(path string) (int64, bool) {
	const prefix = "/repos/owner/repo/actions/runs/"
	if !strings.HasPrefix(path, prefix) || !strings.HasSuffix(path, "/jobs") {
		return 0, false
	}
	raw := strings.TrimSuffix(strings.TrimPrefix(path, prefix), "/jobs")
	id, err := strconv.ParseInt(raw, 10, 64)
	if err != nil {
		return 0, false
	}
	return id, true
}

// TestWorkflowRunsQueryAndFilter checks head_sha and event query parameters and the decoded filter conditions.
func TestWorkflowRunsQueryAndFilter(t *testing.T) {
	const allRunsJSON = `{"workflow_runs":[
		{"id":1,"name":"CI","event":"push","status":"completed","conclusion":"success","head_sha":"sha-match","check_suite_id":10,"run_attempt":1,"pull_requests":[{"number":7},{"number":8}]},
		{"id":2,"name":"CI","event":"pull_request","status":"completed","conclusion":"success","head_sha":"sha-match","check_suite_id":10,"run_attempt":1,"pull_requests":[{"number":7}]},
		{"id":3,"name":"CI","event":"push","status":"completed","conclusion":"success","head_sha":"sha-match","check_suite_id":20,"run_attempt":1,"pull_requests":[{"number":9}]},
		{"id":4,"name":"CI","event":"push","status":"completed","conclusion":"success","head_sha":"other-sha","check_suite_id":10,"run_attempt":1,"pull_requests":[{"number":7}]},
		{"id":5,"name":"CI","event":"push","status":"completed","conclusion":"success","head_sha":"sha-match","check_suite_id":15,"run_attempt":1,"pull_requests":[]}
	]}`
	cases := []struct {
		name      string
		filter    RunFilter
		wantIDs   []int64
		wantEvent string
	}{
		{
			name:    "empty filter returns only matching head",
			filter:  RunFilter{},
			wantIDs: []int64{1, 2, 3, 5},
		},
		{
			name: "single event with all conditions",
			filter: RunFilter{
				PullRequests: []int{7},
				Events:       []string{"push"},
				CheckSuites:  []int64{10},
			},
			wantIDs:   []int64{1},
			wantEvent: "push",
		},
		{
			name: "multiple events omit query parameter",
			filter: RunFilter{
				PullRequests: []int{7},
				Events:       []string{"push", "pull_request"},
				CheckSuites:  []int64{10},
			},
			wantIDs: []int64{1, 2},
		},
		{
			name:    "pull request intersection matches second number",
			filter:  RunFilter{PullRequests: []int{8}},
			wantIDs: []int64{1},
		},
		{
			name: "pull request intersection and check suite both apply",
			filter: RunFilter{
				PullRequests: []int{8, 9},
				CheckSuites:  []int64{20},
			},
			wantIDs: []int64{3},
		},
		{
			name: "all three conditions must hold",
			filter: RunFilter{
				PullRequests: []int{7},
				Events:       []string{"pull_request"},
				CheckSuites:  []int64{10},
			},
			wantIDs:   []int64{2},
			wantEvent: "pull_request",
		},
		{
			name:    "check suite alone",
			filter:  RunFilter{CheckSuites: []int64{15}},
			wantIDs: []int64{5},
		},
		{
			name:    "no matching pull request",
			filter:  RunFilter{PullRequests: []int{99}},
			wantIDs: nil,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var (
				mu   sync.Mutex
				seen []pipeTestSeen
			)
			h := newPipeTestHarness(t, func(w http.ResponseWriter, r *http.Request) {
				capture := pipeTestCapture(r)
				mu.Lock()
				seen = append(seen, capture)
				mu.Unlock()
				pipeTestWriteJSON(w, http.StatusOK, allRunsJSON)
			}, nil)
			runs, err := h.view.WorkflowRuns(context.Background(), "sha-match", tc.filter)
			if err != nil {
				t.Fatalf("WorkflowRuns() error = %v, want nil", err)
			}
			readRunsTestRequireIDs(t, runs, tc.wantIDs...)

			mu.Lock()
			captured := append([]pipeTestSeen(nil), seen...)
			mu.Unlock()
			if len(captured) != 1 {
				t.Fatalf("requests = %d, want 1", len(captured))
			}
			req := captured[0]
			if req.method != http.MethodGet {
				t.Fatalf("method = %q, want GET", req.method)
			}
			if req.path != "/repos/owner/repo/actions/runs" {
				t.Fatalf("path = %q, want /repos/owner/repo/actions/runs", req.path)
			}
			query, err := url.ParseQuery(req.query)
			if err != nil {
				t.Fatalf("parse query %q: %v", req.query, err)
			}
			if query.Get("head_sha") != "sha-match" {
				t.Fatalf("head_sha = %q, want sha-match", query.Get("head_sha"))
			}
			if query.Get("per_page") != "100" {
				t.Fatalf("per_page = %q, want 100", query.Get("per_page"))
			}
			if tc.wantEvent == "" {
				if _, ok := query["event"]; ok {
					t.Fatalf("event = %q, want absent", query.Get("event"))
				}
			} else if query.Get("event") != tc.wantEvent {
				t.Fatalf("event = %q, want %q", query.Get("event"), tc.wantEvent)
			}
		})
	}
}

// TestWorkflowRunsPagination checks workflow run pagination collects every page in order.
func TestWorkflowRunsPagination(t *testing.T) {
	t.Run("concatenates pages", func(t *testing.T) {
		var (
			mu   sync.Mutex
			seen []pipeTestSeen
		)
		h := newPipeTestHarness(t, func(w http.ResponseWriter, r *http.Request) {
			capture := pipeTestCapture(r)
			mu.Lock()
			seen = append(seen, capture)
			mu.Unlock()
			switch r.URL.Query().Get("page") {
			case "", "1":
				w.Header().Set("Link", readRunsTestNextLink(r))
				pipeTestWriteJSON(w, http.StatusOK, `{"workflow_runs":[
					{"id":1,"event":"push","head_sha":"sha-page"},
					{"id":2,"event":"pull_request","head_sha":"sha-page"},
					{"id":3,"event":"push","head_sha":"other-sha"}
				]}`)
			case "2":
				pipeTestWriteJSON(w, http.StatusOK, `{"workflow_runs":[
					{"id":4,"event":"push","head_sha":"sha-page"},
					{"id":5,"event":"pull_request","head_sha":"sha-page"}
				]}`)
			default:
				pipeTestWriteJSON(w, http.StatusNotFound, `{"message":"Not Found"}`)
			}
		}, nil)
		runs, err := h.view.WorkflowRuns(context.Background(), "sha-page", RunFilter{Events: []string{"push"}})
		if err != nil {
			t.Fatalf("WorkflowRuns() error = %v, want nil", err)
		}
		readRunsTestRequireIDs(t, runs, 1, 4)

		mu.Lock()
		captured := append([]pipeTestSeen(nil), seen...)
		mu.Unlock()
		if len(captured) != 2 {
			t.Fatalf("requests = %d, want 2", len(captured))
		}
		wantPages := []string{"", "2"}
		for i, req := range captured {
			if req.method != http.MethodGet {
				t.Errorf("request %d method = %q, want GET", i, req.method)
			}
			if req.path != "/repos/owner/repo/actions/runs" {
				t.Errorf("request %d path = %q, want actions/runs", i, req.path)
			}
			query, err := url.ParseQuery(req.query)
			if err != nil {
				t.Fatalf("request %d parse query: %v", i, err)
			}
			if query.Get("head_sha") != "sha-page" {
				t.Errorf("request %d head_sha = %q, want sha-page", i, query.Get("head_sha"))
			}
			if query.Get("event") != "push" {
				t.Errorf("request %d event = %q, want push", i, query.Get("event"))
			}
			if query.Get("per_page") != "100" {
				t.Errorf("request %d per_page = %q, want 100", i, query.Get("per_page"))
			}
			if query.Get("page") != wantPages[i] {
				t.Errorf("request %d page = %q, want %q", i, query.Get("page"), wantPages[i])
			}
		}
	})

	t.Run("later page failure returns no partial result", func(t *testing.T) {
		var requests atomic.Int32
		h := newPipeTestHarness(t, func(w http.ResponseWriter, r *http.Request) {
			requests.Add(1)
			if r.URL.Query().Get("page") == "2" {
				pipeTestWriteJSON(w, http.StatusForbidden, `{"message":"Forbidden"}`)
				return
			}
			w.Header().Set("Link", readRunsTestNextLink(r))
			pipeTestWriteJSON(w, http.StatusOK, `{"workflow_runs":[
				{"id":1,"event":"push","head_sha":"sha-page"}
			]}`)
		}, nil)
		runs, err := h.view.WorkflowRuns(context.Background(), "sha-page", RunFilter{Events: []string{"push"}})
		classified := readRunsTestRequireErrorKind(t, err, Auth)
		if classified.Status != http.StatusForbidden {
			t.Fatalf("status = %d, want 403", classified.Status)
		}
		if len(runs) != 0 {
			t.Fatalf("runs = %+v, want no partial result", runs)
		}
		if requests.Load() != 2 {
			t.Fatalf("requests = %d, want 2", requests.Load())
		}
	})
}

// TestWorkflowRunsConditionalCache checks workflow run pages use conditional requests and 304 cache reuse.
func TestWorkflowRunsConditionalCache(t *testing.T) {
	const (
		etagPage1 = `"runs-page-1"`
		etagPage2 = `"runs-page-2"`
	)
	var (
		mu       sync.Mutex
		seen     []pipeTestSeen
		statuses []int
	)
	h := newPipeTestHarness(t, func(w http.ResponseWriter, r *http.Request) {
		capture := pipeTestCapture(r)
		page := r.URL.Query().Get("page")
		if page == "" {
			page = "1"
		}
		etag := etagPage1
		if page == "2" {
			etag = etagPage2
		}
		mu.Lock()
		seen = append(seen, capture)
		if r.Header.Get("If-None-Match") == etag {
			statuses = append(statuses, http.StatusNotModified)
			mu.Unlock()
			w.Header().Set("ETag", etag)
			w.WriteHeader(http.StatusNotModified)
			return
		}
		statuses = append(statuses, http.StatusOK)
		mu.Unlock()
		w.Header().Set("ETag", etag)
		switch page {
		case "1":
			w.Header().Set("Link", readRunsTestNextLink(r))
			pipeTestWriteJSON(w, http.StatusOK, `{"workflow_runs":[
				{"id":10,"event":"push","head_sha":"sha-cache"}
			]}`)
		case "2":
			pipeTestWriteJSON(w, http.StatusOK, `{"workflow_runs":[
				{"id":11,"event":"push","head_sha":"sha-cache"}
			]}`)
		default:
			pipeTestWriteJSON(w, http.StatusNotFound, `{"message":"Not Found"}`)
		}
	}, nil)
	filter := RunFilter{Events: []string{"push"}}
	first, err := h.view.WorkflowRuns(context.Background(), "sha-cache", filter)
	if err != nil {
		t.Fatalf("first WorkflowRuns() error = %v, want nil", err)
	}
	readRunsTestRequireIDs(t, first, 10, 11)
	second, err := h.view.WorkflowRuns(context.Background(), "sha-cache", filter)
	if err != nil {
		t.Fatalf("second WorkflowRuns() error = %v, want nil", err)
	}
	readRunsTestRequireIDs(t, second, 10, 11)

	mu.Lock()
	captured := append([]pipeTestSeen(nil), seen...)
	gotStatuses := append([]int(nil), statuses...)
	mu.Unlock()
	if len(captured) != 4 {
		t.Fatalf("requests = %d, want 4", len(captured))
	}
	wantStatuses := []int{http.StatusOK, http.StatusOK, http.StatusNotModified, http.StatusNotModified}
	if !reflect.DeepEqual(gotStatuses, wantStatuses) {
		t.Fatalf("statuses = %v, want %v", gotStatuses, wantStatuses)
	}
	wantConditional := []string{"", "", etagPage1, etagPage2}
	for i, req := range captured {
		if got := req.header.Get("If-None-Match"); got != wantConditional[i] {
			t.Errorf("request %d If-None-Match = %q, want %q", i, got, wantConditional[i])
		}
		query, err := url.ParseQuery(req.query)
		if err != nil {
			t.Fatalf("request %d parse query: %v", i, err)
		}
		if query.Get("head_sha") != "sha-cache" || query.Get("event") != "push" || query.Get("per_page") != "100" {
			t.Errorf("request %d query = %q, want head_sha/event/per_page", i, req.query)
		}
	}
}

// TestWorkflowRun checks single workflow run decoding, cache reuse, and error mapping.
func TestWorkflowRun(t *testing.T) {
	t.Run("maps fields", func(t *testing.T) {
		const runBody = `{
			"id": 4242,
			"name": "Build and test",
			"event": "pull_request",
			"status": "completed",
			"conclusion": "failure",
			"head_sha": "abc123def",
			"check_suite_id": 777,
			"run_attempt": 3,
			"created_at": "2020-01-01T00:00:00Z",
			"run_started_at": "2024-03-04T05:06:07Z",
			"updated_at": "2024-03-04T05:20:00Z",
			"html_url": "https://github.example/owner/repo/actions/runs/4242",
			"pull_requests": [{"number": 5}, {"number": 9}]
		}`
		var (
			mu   sync.Mutex
			seen []pipeTestSeen
		)
		h := newPipeTestHarness(t, func(w http.ResponseWriter, r *http.Request) {
			capture := pipeTestCapture(r)
			mu.Lock()
			seen = append(seen, capture)
			mu.Unlock()
			pipeTestWriteJSON(w, http.StatusOK, runBody)
		}, nil)
		got, err := h.view.WorkflowRun(context.Background(), 4242)
		if err != nil {
			t.Fatalf("WorkflowRun() error = %v, want nil", err)
		}
		if got.ID != 4242 {
			t.Errorf("ID = %d, want 4242", got.ID)
		}
		if got.Name != "Build and test" {
			t.Errorf("Name = %q, want Build and test", got.Name)
		}
		if got.Event != "pull_request" {
			t.Errorf("Event = %q, want pull_request", got.Event)
		}
		if got.Status != "completed" {
			t.Errorf("Status = %q, want completed", got.Status)
		}
		if got.Conclusion != "failure" {
			t.Errorf("Conclusion = %q, want failure", got.Conclusion)
		}
		if got.HeadSHA != "abc123def" {
			t.Errorf("HeadSHA = %q, want abc123def", got.HeadSHA)
		}
		if got.CheckSuiteID != 777 {
			t.Errorf("CheckSuiteID = %d, want 777", got.CheckSuiteID)
		}
		if got.RunAttempt != 3 {
			t.Errorf("RunAttempt = %d, want 3", got.RunAttempt)
		}
		wantStarted := time.Date(2024, 3, 4, 5, 6, 7, 0, time.UTC)
		wantUpdated := time.Date(2024, 3, 4, 5, 20, 0, 0, time.UTC)
		if !got.StartedAt.Equal(wantStarted) {
			t.Errorf("StartedAt = %v, want %v", got.StartedAt, wantStarted)
		}
		if !got.UpdatedAt.Equal(wantUpdated) {
			t.Errorf("UpdatedAt = %v, want %v", got.UpdatedAt, wantUpdated)
		}
		if got.URL != "https://github.example/owner/repo/actions/runs/4242" {
			t.Errorf("URL = %q, want run HTML URL", got.URL)
		}
		if !reflect.DeepEqual(got.PullRequests, []int{5, 9}) {
			t.Errorf("PullRequests = %v, want [5 9]", got.PullRequests)
		}
		mu.Lock()
		captured := append([]pipeTestSeen(nil), seen...)
		mu.Unlock()
		if len(captured) != 1 {
			t.Fatalf("requests = %d, want 1", len(captured))
		}
		if captured[0].method != http.MethodGet || captured[0].path != "/repos/owner/repo/actions/runs/4242" {
			t.Fatalf("request = %s %s, want GET /repos/owner/repo/actions/runs/4242", captured[0].method, captured[0].path)
		}
	})

	t.Run("404 is not-found", func(t *testing.T) {
		var requests atomic.Int32
		h := newPipeTestHarness(t, func(w http.ResponseWriter, r *http.Request) {
			requests.Add(1)
			pipeTestWriteJSON(w, http.StatusNotFound, `{"message":"Not Found"}`)
		}, nil)
		got, err := h.view.WorkflowRun(context.Background(), 999)
		classified := readRunsTestRequireErrorKind(t, err, NotFound)
		if classified.Status != http.StatusNotFound {
			t.Fatalf("status = %d, want 404", classified.Status)
		}
		if got.ID != 0 || got.HeadSHA != "" {
			t.Fatalf("run = %+v, want zero value", got)
		}
		if requests.Load() != 1 {
			t.Fatalf("requests = %d, want 1", requests.Load())
		}
	})

	t.Run("304 reuses cached run", func(t *testing.T) {
		const (
			body = `{"id":7,"head_sha":"sha-run","run_attempt":2}`
			etag = `"run-7-v1"`
		)
		var (
			mu           sync.Mutex
			conditionals []string
			signals      []int
		)
		h := newPipeTestHarness(t, func(w http.ResponseWriter, r *http.Request) {
			cond := r.Header.Get("If-None-Match")
			mu.Lock()
			conditionals = append(conditionals, cond)
			if cond == etag {
				signals = append(signals, http.StatusNotModified)
				mu.Unlock()
				w.Header().Set("ETag", etag)
				w.WriteHeader(http.StatusNotModified)
				return
			}
			signals = append(signals, http.StatusOK)
			mu.Unlock()
			w.Header().Set("ETag", etag)
			pipeTestWriteJSON(w, http.StatusOK, body)
		}, nil)
		first, err := h.view.WorkflowRun(context.Background(), 7)
		if err != nil {
			t.Fatalf("first WorkflowRun() error = %v, want nil", err)
		}
		second, err := h.view.WorkflowRun(context.Background(), 7)
		if err != nil {
			t.Fatalf("second WorkflowRun() error = %v, want nil", err)
		}
		for _, got := range []WorkflowRun{first, second} {
			if got.ID != 7 || got.HeadSHA != "sha-run" || got.RunAttempt != 2 {
				t.Fatalf("run = %+v, want id 7 head sha-run attempt 2", got)
			}
		}
		mu.Lock()
		gotConditionals := append([]string(nil), conditionals...)
		gotSignals := append([]int(nil), signals...)
		mu.Unlock()
		if !reflect.DeepEqual(gotConditionals, []string{"", etag}) {
			t.Fatalf("If-None-Match = %v, want [\"\" %q]", gotConditionals, etag)
		}
		if !reflect.DeepEqual(gotSignals, []int{http.StatusOK, http.StatusNotModified}) {
			t.Fatalf("statuses = %v, want [200 304]", gotSignals)
		}
	})
}

// TestWorkflowRunAttempt checks attempt path construction, field mapping, not-found mapping, conditional cache reuse and discovery budget behavior.
func TestWorkflowRunAttempt(t *testing.T) {
	t.Run("maps fields path and discovery budget", func(t *testing.T) {
		const runBody = `{
			"id": 4242,
			"name": "Build and test",
			"event": "pull_request",
			"status": "completed",
			"conclusion": "failure",
			"head_sha": "abc123def",
			"head_branch": "feature/attempt",
			"check_suite_id": 777,
			"run_attempt": 2,
			"run_started_at": "2024-03-04T05:06:07Z",
			"updated_at": "2024-03-04T05:20:00Z",
			"html_url": "https://github.example/owner/repo/actions/runs/4242"
		}`
		var (
			mu   sync.Mutex
			seen []pipeTestSeen
		)
		h := newPipeTestHarness(t, func(w http.ResponseWriter, r *http.Request) {
			capture := pipeTestCapture(r)
			mu.Lock()
			seen = append(seen, capture)
			mu.Unlock()
			pipeTestWriteJSON(w, http.StatusOK, runBody)
		}, func(cfg *Config) {
			cfg.Budget = Budget{perTick: 1, limit: 5000, reserve: 500}
		})
		for i := 0; i < 2; i++ {
			got, err := h.view.WorkflowRunAttempt(context.Background(), 4242, 2)
			if err != nil {
				t.Fatalf("WorkflowRunAttempt() error = %v, want nil", err)
			}
			if got.ID != 4242 || got.Name != "Build and test" || got.Event != "pull_request" ||
				got.Status != "completed" || got.Conclusion != "failure" ||
				got.HeadSHA != "abc123def" || got.HeadBranch != "feature/attempt" ||
				got.CheckSuiteID != 777 || got.RunAttempt != 2 {
				t.Fatalf("WorkflowRunAttempt() = %+v, want decoded attempt fields", got)
			}
			wantStarted := time.Date(2024, 3, 4, 5, 6, 7, 0, time.UTC)
			wantUpdated := time.Date(2024, 3, 4, 5, 20, 0, 0, time.UTC)
			if !got.StartedAt.Equal(wantStarted) || !got.UpdatedAt.Equal(wantUpdated) {
				t.Fatalf("times = %v/%v, want %v/%v", got.StartedAt, got.UpdatedAt, wantStarted, wantUpdated)
			}
			if got.URL != "https://github.example/owner/repo/actions/runs/4242" {
				t.Fatalf("URL = %q, want run HTML URL", got.URL)
			}
		}
		if used := h.view.tick.count(); used != 0 {
			t.Fatalf("tick count after discovery = %d, want 0", used)
		}
		mu.Lock()
		captured := append([]pipeTestSeen(nil), seen...)
		mu.Unlock()
		if len(captured) != 2 {
			t.Fatalf("requests = %d, want 2", len(captured))
		}
		for i, req := range captured {
			if req.method != http.MethodGet || req.path != "/repos/owner/repo/actions/runs/4242/attempts/2" {
				t.Fatalf("request %d = %s %s, want GET /repos/owner/repo/actions/runs/4242/attempts/2", i, req.method, req.path)
			}
		}
	})

	t.Run("404 is not-found", func(t *testing.T) {
		var requests atomic.Int32
		h := newPipeTestHarness(t, func(w http.ResponseWriter, r *http.Request) {
			requests.Add(1)
			pipeTestWriteJSON(w, http.StatusNotFound, `{"message":"Not Found"}`)
		}, nil)
		got, err := h.view.WorkflowRunAttempt(context.Background(), 999, 1)
		classified := readRunsTestRequireErrorKind(t, err, NotFound)
		if classified.Status != http.StatusNotFound {
			t.Fatalf("status = %d, want 404", classified.Status)
		}
		if got.ID != 0 || got.HeadBranch != "" {
			t.Fatalf("run = %+v, want zero value", got)
		}
		if requests.Load() != 1 {
			t.Fatalf("requests = %d, want 1", requests.Load())
		}
	})

	t.Run("304 reuses cached attempt", func(t *testing.T) {
		const (
			body = `{"id":7,"head_sha":"sha-run","head_branch":"feature/cache","run_attempt":2}`
			etag = `"run-attempt-7-2-v1"`
		)
		var (
			mu           sync.Mutex
			conditionals []string
			signals      []int
		)
		h := newPipeTestHarness(t, func(w http.ResponseWriter, r *http.Request) {
			cond := r.Header.Get("If-None-Match")
			mu.Lock()
			conditionals = append(conditionals, cond)
			if cond == etag {
				signals = append(signals, http.StatusNotModified)
				mu.Unlock()
				w.Header().Set("ETag", etag)
				w.WriteHeader(http.StatusNotModified)
				return
			}
			signals = append(signals, http.StatusOK)
			mu.Unlock()
			w.Header().Set("ETag", etag)
			pipeTestWriteJSON(w, http.StatusOK, body)
		}, nil)
		first, err := h.view.WorkflowRunAttempt(context.Background(), 7, 2)
		if err != nil {
			t.Fatalf("first WorkflowRunAttempt() error = %v, want nil", err)
		}
		second, err := h.view.WorkflowRunAttempt(context.Background(), 7, 2)
		if err != nil {
			t.Fatalf("second WorkflowRunAttempt() error = %v, want nil", err)
		}
		for _, got := range []WorkflowRun{first, second} {
			if got.ID != 7 || got.HeadSHA != "sha-run" || got.HeadBranch != "feature/cache" || got.RunAttempt != 2 {
				t.Fatalf("attempt = %+v, want id 7 head sha-run branch feature/cache attempt 2", got)
			}
		}
		mu.Lock()
		gotConditionals := append([]string(nil), conditionals...)
		gotSignals := append([]int(nil), signals...)
		mu.Unlock()
		if !reflect.DeepEqual(gotConditionals, []string{"", etag}) {
			t.Fatalf("If-None-Match = %v, want [\"\" %q]", gotConditionals, etag)
		}
		if !reflect.DeepEqual(gotSignals, []int{http.StatusOK, http.StatusNotModified}) {
			t.Fatalf("statuses = %v, want [200 304]", gotSignals)
		}
	})
}

// TestWorkflowRunHeadBranch checks head_branch decoding is present, null and missing across run list, single run and attempt reads.
func TestWorkflowRunHeadBranch(t *testing.T) {
	h := newPipeTestHarness(t, func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/repos/owner/repo/actions/runs":
			pipeTestWriteJSON(w, http.StatusOK, `{"workflow_runs":[
				{"id":1,"head_sha":"sha-h","head_branch":"feature/one"},
				{"id":2,"head_sha":"sha-h","head_branch":null},
				{"id":3,"head_sha":"sha-h"}
			]}`)
		case "/repos/owner/repo/actions/runs/1":
			pipeTestWriteJSON(w, http.StatusOK, `{"id":1,"head_branch":"feature/one"}`)
		case "/repos/owner/repo/actions/runs/2":
			pipeTestWriteJSON(w, http.StatusOK, `{"id":2,"head_branch":null}`)
		case "/repos/owner/repo/actions/runs/3":
			pipeTestWriteJSON(w, http.StatusOK, `{"id":3}`)
		case "/repos/owner/repo/actions/runs/1/attempts/2":
			pipeTestWriteJSON(w, http.StatusOK, `{"id":1,"run_attempt":2,"head_branch":"feature/one"}`)
		case "/repos/owner/repo/actions/runs/2/attempts/1":
			pipeTestWriteJSON(w, http.StatusOK, `{"id":2,"run_attempt":1,"head_branch":null}`)
		case "/repos/owner/repo/actions/runs/3/attempts/1":
			pipeTestWriteJSON(w, http.StatusOK, `{"id":3,"run_attempt":1}`)
		default:
			pipeTestWriteJSON(w, http.StatusNotFound, `{"message":"Not Found"}`)
		}
	}, nil)
	ctx := context.Background()
	runs, err := h.view.WorkflowRuns(ctx, "sha-h", RunFilter{})
	if err != nil {
		t.Fatalf("WorkflowRuns() error = %v", err)
	}
	if len(runs) != 3 || runs[0].HeadBranch != "feature/one" || runs[1].HeadBranch != "" || runs[2].HeadBranch != "" {
		t.Fatalf("WorkflowRuns() branches = %+v, want feature/one, empty, empty", runs)
	}
	for _, tc := range []struct {
		id      int64
		attempt int
		want    string
	}{
		{1, 0, "feature/one"},
		{2, 0, ""},
		{3, 0, ""},
		{1, 2, "feature/one"},
		{2, 1, ""},
		{3, 1, ""},
	} {
		var got WorkflowRun
		if tc.attempt == 0 {
			got, err = h.view.WorkflowRun(ctx, tc.id)
		} else {
			got, err = h.view.WorkflowRunAttempt(ctx, tc.id, tc.attempt)
		}
		if err != nil {
			t.Fatalf("read run %d attempt %d: %v", tc.id, tc.attempt, err)
		}
		if got.HeadBranch != tc.want {
			t.Fatalf("run %d attempt %d HeadBranch = %q, want %q", tc.id, tc.attempt, got.HeadBranch, tc.want)
		}
	}
}

// TestRunJobs checks job pagination, step and label mapping, cache reuse, and errors.
func TestRunJobs(t *testing.T) {
	t.Run("maps jobs steps labels and concatenates pages", func(t *testing.T) {
		const (
			page1 = `{"total_count":3,"jobs":[
				{"id":101,"run_id":42,"name":"unit","status":"completed","conclusion":"failure","labels":["ubuntu-latest"],"steps":[{"name":"checkout","status":"completed","conclusion":"success"},{"name":"test","status":"completed","conclusion":"failure"}],"html_url":"https://github.example/owner/repo/actions/runs/42/job/101"},
				{"id":102,"run_id":42,"name":"lint","status":"queued","conclusion":null,"labels":["ubuntu-latest","lint"],"steps":[],"html_url":"https://github.example/owner/repo/actions/runs/42/job/102"}
			]}`
			page2 = `{"total_count":3,"jobs":[
				{"id":103,"run_id":42,"name":"deploy","status":"in_progress","conclusion":null,"labels":["self-hosted"],"steps":null,"html_url":"https://github.example/owner/repo/actions/runs/42/job/103"}
			]}`
		)
		var (
			mu   sync.Mutex
			seen []pipeTestSeen
		)
		h := newPipeTestHarness(t, func(w http.ResponseWriter, r *http.Request) {
			capture := pipeTestCapture(r)
			mu.Lock()
			seen = append(seen, capture)
			mu.Unlock()
			switch r.URL.Query().Get("page") {
			case "", "1":
				w.Header().Set("Link", readRunsTestNextLink(r))
				pipeTestWriteJSON(w, http.StatusOK, page1)
			case "2":
				pipeTestWriteJSON(w, http.StatusOK, page2)
			default:
				pipeTestWriteJSON(w, http.StatusNotFound, `{"message":"Not Found"}`)
			}
		}, nil)
		jobs, err := h.view.RunJobs(context.Background(), 42)
		if err != nil {
			t.Fatalf("RunJobs() error = %v, want nil", err)
		}
		want := []Job{
			{
				ID:         101,
				RunID:      42,
				Name:       "unit",
				Status:     "completed",
				Conclusion: "failure",
				Labels:     []string{"ubuntu-latest"},
				Steps: []Step{
					{Name: "checkout", Status: "completed", Conclusion: "success"},
					{Name: "test", Status: "completed", Conclusion: "failure"},
				},
				URL: "https://github.example/owner/repo/actions/runs/42/job/101",
			},
			{
				ID:         102,
				RunID:      42,
				Name:       "lint",
				Status:     "queued",
				Conclusion: "",
				Labels:     []string{"ubuntu-latest", "lint"},
				Steps:      []Step{},
				URL:        "https://github.example/owner/repo/actions/runs/42/job/102",
			},
			{
				ID:         103,
				RunID:      42,
				Name:       "deploy",
				Status:     "in_progress",
				Conclusion: "",
				Labels:     []string{"self-hosted"},
				Steps:      nil,
				URL:        "https://github.example/owner/repo/actions/runs/42/job/103",
			},
		}
		if !reflect.DeepEqual(jobs, want) {
			t.Fatalf("jobs = %+v, want %+v", jobs, want)
		}

		mu.Lock()
		captured := append([]pipeTestSeen(nil), seen...)
		mu.Unlock()
		if len(captured) != 2 {
			t.Fatalf("requests = %d, want 2", len(captured))
		}
		wantPages := []string{"", "2"}
		for i, req := range captured {
			if req.method != http.MethodGet {
				t.Errorf("request %d method = %q, want GET", i, req.method)
			}
			if req.path != "/repos/owner/repo/actions/runs/42/jobs" {
				t.Errorf("request %d path = %q, want jobs path", i, req.path)
			}
			query, err := url.ParseQuery(req.query)
			if err != nil {
				t.Fatalf("request %d parse query: %v", i, err)
			}
			if query.Get("per_page") != "100" {
				t.Errorf("request %d per_page = %q, want 100", i, query.Get("per_page"))
			}
			if query.Get("page") != wantPages[i] {
				t.Errorf("request %d page = %q, want %q", i, query.Get("page"), wantPages[i])
			}
		}
	})

	t.Run("later page failure returns no partial result", func(t *testing.T) {
		var requests atomic.Int32
		h := newPipeTestHarness(t, func(w http.ResponseWriter, r *http.Request) {
			requests.Add(1)
			if r.URL.Query().Get("page") == "2" {
				pipeTestWriteJSON(w, http.StatusForbidden, `{"message":"Forbidden"}`)
				return
			}
			w.Header().Set("Link", readRunsTestNextLink(r))
			pipeTestWriteJSON(w, http.StatusOK, `{"total_count":2,"jobs":[
				{"id":101,"run_id":42,"name":"unit","status":"queued","labels":["ubuntu-latest"]}
			]}`)
		}, nil)
		jobs, err := h.view.RunJobs(context.Background(), 42)
		classified := readRunsTestRequireErrorKind(t, err, Auth)
		if classified.Status != http.StatusForbidden {
			t.Fatalf("status = %d, want 403", classified.Status)
		}
		if len(jobs) != 0 {
			t.Fatalf("jobs = %+v, want no partial result", jobs)
		}
		if requests.Load() != 2 {
			t.Fatalf("requests = %d, want 2", requests.Load())
		}
	})
}

// TestJobLog checks redirect handling, credential stripping, tail truncation boundaries, and not-found mapping.
func TestJobLog(t *testing.T) {
	t.Run("follows redirect and truncates tail at boundaries", func(t *testing.T) {
		var (
			mu   sync.Mutex
			seen []pipeTestSeen
		)
		h := newPipeTestHarness(t, func(w http.ResponseWriter, r *http.Request) {
			capture := pipeTestCapture(r)
			mu.Lock()
			seen = append(seen, capture)
			mu.Unlock()
			switch r.URL.Path {
			case "/repos/owner/repo/actions/jobs/77/logs":
				w.Header().Set("Location", "/downloads/job-77.log")
				w.WriteHeader(http.StatusFound)
			case "/downloads/job-77.log":
				w.Header().Set("ETag", `"log-v1"`)
				_, _ = io.WriteString(w, "0123456789")
			default:
				pipeTestWriteJSON(w, http.StatusNotFound, `{"message":"Not Found"}`)
			}
		}, nil)
		cases := []struct {
			name     string
			maxBytes int64
			want     string
		}{
			{name: "body shorter than maxBytes", maxBytes: 20, want: "0123456789"},
			{name: "body equal to maxBytes", maxBytes: 10, want: "0123456789"},
			{name: "body longer than maxBytes", maxBytes: 4, want: "6789"},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				got, err := h.view.JobLog(context.Background(), 77, tc.maxBytes)
				if err != nil {
					t.Fatalf("JobLog(%d) error = %v, want nil", tc.maxBytes, err)
				}
				if got != tc.want {
					t.Fatalf("JobLog(%d) = %q, want %q", tc.maxBytes, got, tc.want)
				}
			})
		}
		mu.Lock()
		captured := append([]pipeTestSeen(nil), seen...)
		mu.Unlock()
		if len(captured) != len(cases)*2 {
			t.Fatalf("requests = %d, want %d", len(captured), len(cases)*2)
		}
		for i, req := range captured {
			if req.method != http.MethodGet {
				t.Errorf("request %d method = %q, want GET", i, req.method)
			}
			if req.header.Get("If-None-Match") != "" {
				t.Errorf("request %d If-None-Match = %q, want empty", i, req.header.Get("If-None-Match"))
			}
			wantPath := "/downloads/job-77.log"
			if i%2 == 0 {
				wantPath = "/repos/owner/repo/actions/jobs/77/logs"
				if got := req.header.Get("Authorization"); got != "Bearer secret-token" {
					t.Errorf("request %d Authorization = %q, want bearer token", i, got)
				}
			}
			if req.path != wantPath {
				t.Errorf("request %d path = %q, want %q", i, req.path, wantPath)
			}
		}
	})

	t.Run("non-positive maxBytes sends no request", func(t *testing.T) {
		var requests atomic.Int32
		h := newPipeTestHarness(t, func(w http.ResponseWriter, r *http.Request) {
			requests.Add(1)
			pipeTestWriteJSON(w, http.StatusOK, "unexpected")
		}, nil)
		for _, maxBytes := range []int64{0, -5} {
			got, err := h.view.JobLog(context.Background(), 77, maxBytes)
			if err != nil || got != "" {
				t.Fatalf("JobLog(%d) = (%q, %v), want (empty, nil)", maxBytes, got, err)
			}
		}
		if requests.Load() != 0 {
			t.Fatalf("requests = %d, want 0", requests.Load())
		}
		if count := h.view.tick.count(); count != 0 {
			t.Fatalf("tick count = %d, want 0", count)
		}
	})

	t.Run("404 and 410 are not-found", func(t *testing.T) {
		var requests atomic.Int32
		h := newPipeTestHarness(t, func(w http.ResponseWriter, r *http.Request) {
			requests.Add(1)
			switch r.URL.Path {
			case "/repos/owner/repo/actions/jobs/404/logs":
				pipeTestWriteJSON(w, http.StatusNotFound, `{"message":"Not Found"}`)
			case "/repos/owner/repo/actions/jobs/410/logs":
				pipeTestWriteJSON(w, http.StatusGone, `{"message":"Gone"}`)
			default:
				pipeTestWriteJSON(w, http.StatusOK, "unexpected")
			}
		}, nil)
		got, err := h.view.JobLog(context.Background(), 404, 16)
		classified := readRunsTestRequireErrorKind(t, err, NotFound)
		if classified.Status != http.StatusNotFound {
			t.Fatalf("status = %d, want 404", classified.Status)
		}
		if got != "" {
			t.Fatalf("JobLog(404) = %q, want empty", got)
		}
		got, err = h.view.JobLog(context.Background(), 410, 16)
		classified = readRunsTestRequireErrorKind(t, err, NotFound)
		if classified.Status != http.StatusGone {
			t.Fatalf("status = %d, want 410", classified.Status)
		}
		if got != "" {
			t.Fatalf("JobLog(410) = %q, want empty", got)
		}
		if requests.Load() != 2 {
			t.Fatalf("requests = %d, want 2", requests.Load())
		}
	})

	t.Run("multi chunk tail over 32 KiB and exact boundaries", func(t *testing.T) {
		const chunk = 32 * 1024
		bodyBytes := make([]byte, 3*chunk+123)
		for i := range bodyBytes {
			bodyBytes[i] = byte('a' + i%26)
		}
		body := string(bodyBytes)
		h := newPipeTestHarness(t, func(w http.ResponseWriter, r *http.Request) {
			_, _ = io.WriteString(w, body)
		}, nil)
		cases := []struct {
			name     string
			maxBytes int64
			want     string
		}{
			{name: "larger than body", maxBytes: int64(len(body) + 100), want: body},
			{name: "exact body length", maxBytes: int64(len(body)), want: body},
			{name: "body length minus one", maxBytes: int64(len(body) - 1), want: body[1:]},
			{name: "chunk minus one", maxBytes: chunk - 1, want: body[len(body)-(chunk-1):]},
			{name: "exact one chunk", maxBytes: chunk, want: body[len(body)-chunk:]},
			{name: "chunk plus one", maxBytes: chunk + 1, want: body[len(body)-(chunk+1):]},
			{name: "exact two chunks", maxBytes: 2 * chunk, want: body[len(body)-2*chunk:]},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				got, err := h.view.JobLog(context.Background(), 77, tc.maxBytes)
				if err != nil {
					t.Fatalf("JobLog(%d) error = %v, want nil", tc.maxBytes, err)
				}
				if got != tc.want {
					t.Fatalf("JobLog(%d) length = %d, want %d and matching tail", tc.maxBytes, len(got), len(tc.want))
				}
			})
		}
	})
}

// TestInProgressJobs checks active run listing, hosted job counting, run limits, and discovery budget behavior.
func TestInProgressJobs(t *testing.T) {
	t.Run("lists both statuses and counts hosted active jobs", func(t *testing.T) {
		var (
			mu             sync.Mutex
			seen           []pipeTestSeen
			statusRequests = map[string]int{}
			jobRequests    = map[int64]int{}
		)
		h := newPipeTestHarness(t, func(w http.ResponseWriter, r *http.Request) {
			capture := pipeTestCapture(r)
			mu.Lock()
			seen = append(seen, capture)
			mu.Unlock()
			if runID, ok := readRunsTestRunJobsID(r.URL.Path); ok {
				mu.Lock()
				jobRequests[runID]++
				mu.Unlock()
				page := r.URL.Query().Get("page")
				switch runID {
				case 10:
					switch page {
					case "", "1":
						w.Header().Set("Link", readRunsTestNextLink(r))
						pipeTestWriteJSON(w, http.StatusOK, readRunsTestJobsPayload(
							readRunsTestJobSummary(1001, 10, "queued", "ubuntu-latest"),
							readRunsTestJobSummary(1002, 10, "in_progress", "ubuntu-latest", "linux"),
							readRunsTestJobSummary(1003, 10, "in_progress", "self-hosted", "linux"),
							readRunsTestJobSummary(1004, 10, "completed", "ubuntu-latest"),
						))
					case "2":
						pipeTestWriteJSON(w, http.StatusOK, readRunsTestJobsPayload(
							readRunsTestJobSummary(1005, 10, "queued"),
							readRunsTestJobSummary(1006, 10, "queued", "self-hosted"),
						))
					default:
						pipeTestWriteJSON(w, http.StatusNotFound, `{"message":"Not Found"}`)
					}
				case 11:
					pipeTestWriteJSON(w, http.StatusOK, readRunsTestJobsPayload(
						readRunsTestJobSummary(1101, 11, "in_progress", "windows-latest"),
						readRunsTestJobSummary(1102, 11, "queued", "self-hosted"),
						readRunsTestJobSummary(1103, 11, "completed", "windows-latest"),
					))
				case 12:
					pipeTestWriteJSON(w, http.StatusOK, readRunsTestJobsPayload(
						readRunsTestJobSummary(1201, 12, "queued", "ubuntu-latest"),
						readRunsTestJobSummary(1202, 12, "in_progress", "self-hosted"),
						readRunsTestJobSummary(1203, 12, "in_progress", "ubuntu-latest"),
					))
				case 20:
					pipeTestWriteJSON(w, http.StatusOK, readRunsTestJobsPayload(
						readRunsTestJobSummary(2001, 20, "completed", "ubuntu-latest"),
						readRunsTestJobSummary(2002, 20, "queued", "self-hosted"),
					))
				case 21:
					pipeTestWriteJSON(w, http.StatusOK, readRunsTestJobsPayload(
						readRunsTestJobSummary(2101, 21, "queued", "ubuntu-latest"),
					))
				case 22:
					pipeTestWriteJSON(w, http.StatusOK, readRunsTestJobsPayload(
						readRunsTestJobSummary(2201, 22, "in_progress", "ubuntu-latest"),
						readRunsTestJobSummary(2202, 22, "queued", "ubuntu-latest"),
					))
				default:
					pipeTestWriteJSON(w, http.StatusNotFound, `{"message":"unknown run"}`)
				}
				return
			}
			if r.URL.Path != "/repos/owner/repo/actions/runs" {
				pipeTestWriteJSON(w, http.StatusNotFound, `{"message":"unknown path"}`)
				return
			}
			query := r.URL.Query()
			status := query.Get("status")
			page := query.Get("page")
			mu.Lock()
			statusRequests[status]++
			mu.Unlock()
			switch status {
			case "queued":
				switch page {
				case "", "1":
					w.Header().Set("Link", readRunsTestNextLink(r))
					pipeTestWriteJSON(w, http.StatusOK, readRunsTestRunsPayload(10, 11))
				case "2":
					pipeTestWriteJSON(w, http.StatusOK, readRunsTestRunsPayload(12))
				default:
					pipeTestWriteJSON(w, http.StatusNotFound, `{"message":"Not Found"}`)
				}
			case "in_progress":
				switch page {
				case "", "1":
					w.Header().Set("Link", readRunsTestNextLink(r))
					pipeTestWriteJSON(w, http.StatusOK, readRunsTestRunsPayload(20, 21))
				case "2":
					pipeTestWriteJSON(w, http.StatusOK, readRunsTestRunsPayload(22))
				default:
					pipeTestWriteJSON(w, http.StatusNotFound, `{"message":"Not Found"}`)
				}
			default:
				pipeTestWriteJSON(w, http.StatusBadRequest, `{"message":"bad status"}`)
			}
		}, nil)
		got, err := h.view.InProgressJobs(context.Background())
		if err != nil {
			t.Fatalf("InProgressJobs() error = %v, want nil", err)
		}
		if got != 9 {
			t.Fatalf("InProgressJobs() = %d, want 9", got)
		}

		mu.Lock()
		captured := append([]pipeTestSeen(nil), seen...)
		gotStatusRequests := make(map[string]int, len(statusRequests))
		for k, v := range statusRequests {
			gotStatusRequests[k] = v
		}
		gotJobRequests := make(map[int64]int, len(jobRequests))
		for k, v := range jobRequests {
			gotJobRequests[k] = v
		}
		mu.Unlock()
		if !reflect.DeepEqual(gotStatusRequests, map[string]int{"queued": 2, "in_progress": 2}) {
			t.Fatalf("status requests = %v, want queued 2 and in_progress 2", gotStatusRequests)
		}
		wantJobRequests := map[int64]int{10: 2, 11: 1, 12: 1, 20: 1, 21: 1, 22: 1}
		if !reflect.DeepEqual(gotJobRequests, wantJobRequests) {
			t.Fatalf("job requests = %v, want %v", gotJobRequests, wantJobRequests)
		}
		if len(captured) != 11 {
			t.Fatalf("requests = %d, want 11", len(captured))
		}
		for i, req := range captured {
			if req.method != http.MethodGet {
				t.Errorf("request %d method = %q, want GET", i, req.method)
			}
			query, err := url.ParseQuery(req.query)
			if err != nil {
				t.Fatalf("request %d parse query: %v", i, err)
			}
			if query.Get("per_page") != "100" {
				t.Errorf("request %d per_page = %q, want 100", i, query.Get("per_page"))
			}
		}
		if count := h.view.tick.count(); count != 0 {
			t.Fatalf("tick count = %d, want 0", count)
		}
	})

	t.Run("deduplicates run listed in both statuses", func(t *testing.T) {
		var (
			mu      sync.Mutex
			jobHits int
		)
		h := newPipeTestHarness(t, func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == "/repos/owner/repo/actions/runs" {
				pipeTestWriteJSON(w, http.StatusOK, readRunsTestRunsPayload(10))
				return
			}
			if _, ok := readRunsTestRunJobsID(r.URL.Path); ok {
				mu.Lock()
				jobHits++
				mu.Unlock()
				pipeTestWriteJSON(w, http.StatusOK, readRunsTestJobsPayload(
					readRunsTestJobSummary(1001, 10, "queued", "ubuntu-latest"),
				))
				return
			}
			pipeTestWriteJSON(w, http.StatusNotFound, `{"message":"unknown path"}`)
		}, nil)
		count, err := h.view.InProgressJobs(context.Background())
		if err != nil {
			t.Fatalf("InProgressJobs() error = %v, want nil", err)
		}
		if count != 1 {
			t.Fatalf("InProgressJobs() = %d, want 1", count)
		}
		mu.Lock()
		gotHits := jobHits
		mu.Unlock()
		if gotHits != 1 {
			t.Fatalf("job requests = %d, want 1", gotHits)
		}
	})

	t.Run("over 200 runs fails without reading jobs", func(t *testing.T) {
		queuedPage1 := readRunsTestRunsPayload(readRunsTestIDRange(1, 100)...)
		queuedPage2 := readRunsTestRunsPayload(readRunsTestIDRange(101, 150)...)
		inProgressPage1 := readRunsTestRunsPayload(readRunsTestIDRange(151, 201)...)
		var (
			mu             sync.Mutex
			runListCount   int
			jobCount       int
			statusRequests = map[string]int{}
		)
		h := newPipeTestHarness(t, func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == "/repos/owner/repo/actions/runs" {
				status := r.URL.Query().Get("status")
				page := r.URL.Query().Get("page")
				mu.Lock()
				runListCount++
				statusRequests[status]++
				mu.Unlock()
				switch {
				case status == "queued" && (page == "" || page == "1"):
					w.Header().Set("Link", readRunsTestNextLink(r))
					pipeTestWriteJSON(w, http.StatusOK, queuedPage1)
				case status == "queued" && page == "2":
					pipeTestWriteJSON(w, http.StatusOK, queuedPage2)
				case status == "in_progress" && (page == "" || page == "1"):
					pipeTestWriteJSON(w, http.StatusOK, inProgressPage1)
				default:
					pipeTestWriteJSON(w, http.StatusBadRequest, `{"message":"unexpected request"}`)
				}
				return
			}
			if _, ok := readRunsTestRunJobsID(r.URL.Path); ok {
				mu.Lock()
				jobCount++
				mu.Unlock()
				pipeTestWriteJSON(w, http.StatusNotFound, `{"message":"jobs should not be read"}`)
				return
			}
			pipeTestWriteJSON(w, http.StatusNotFound, `{"message":"unknown path"}`)
		}, nil)
		count, err := h.view.InProgressJobs(context.Background())
		readRunsTestRequireErrorKind(t, err, GitHub)
		if count != 0 {
			t.Fatalf("InProgressJobs() = %d, want 0", count)
		}
		mu.Lock()
		gotRunList := runListCount
		gotJobCount := jobCount
		gotStatusRequests := make(map[string]int, len(statusRequests))
		for k, v := range statusRequests {
			gotStatusRequests[k] = v
		}
		mu.Unlock()
		if gotJobCount != 0 {
			t.Fatalf("job requests = %d, want 0", gotJobCount)
		}
		if gotRunList != 3 {
			t.Fatalf("run list requests = %d, want 3", gotRunList)
		}
		if !reflect.DeepEqual(gotStatusRequests, map[string]int{"queued": 2, "in_progress": 1}) {
			t.Fatalf("status requests = %v, want queued 2 and in_progress 1", gotStatusRequests)
		}
		if count := h.view.tick.count(); count != 0 {
			t.Fatalf("tick count = %d, want 0", count)
		}
	})

	t.Run("exactly 200 runs are allowed", func(t *testing.T) {
		queuedPage1 := readRunsTestRunsPayload(readRunsTestIDRange(1, 100)...)
		queuedPage2 := readRunsTestRunsPayload(readRunsTestIDRange(101, 200)...)
		var (
			mu        sync.Mutex
			listCount int
			jobCount  int
		)
		h := newPipeTestHarness(t, func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == "/repos/owner/repo/actions/runs" {
				status := r.URL.Query().Get("status")
				page := r.URL.Query().Get("page")
				mu.Lock()
				listCount++
				mu.Unlock()
				switch {
				case status == "queued" && (page == "" || page == "1"):
					w.Header().Set("Link", readRunsTestNextLink(r))
					pipeTestWriteJSON(w, http.StatusOK, queuedPage1)
				case status == "queued" && page == "2":
					pipeTestWriteJSON(w, http.StatusOK, queuedPage2)
				case status == "in_progress":
					pipeTestWriteJSON(w, http.StatusOK, `{"workflow_runs":[]}`)
				default:
					pipeTestWriteJSON(w, http.StatusBadRequest, `{"message":"unexpected request"}`)
				}
				return
			}
			if _, ok := readRunsTestRunJobsID(r.URL.Path); ok {
				mu.Lock()
				jobCount++
				mu.Unlock()
				pipeTestWriteJSON(w, http.StatusOK, `{"jobs":[]}`)
				return
			}
			pipeTestWriteJSON(w, http.StatusNotFound, `{"message":"unknown path"}`)
		}, nil)
		count, err := h.view.InProgressJobs(context.Background())
		if err != nil {
			t.Fatalf("InProgressJobs() error = %v, want nil", err)
		}
		if count != 0 {
			t.Fatalf("InProgressJobs() = %d, want 0", count)
		}
		mu.Lock()
		gotListCount := listCount
		gotJobCount := jobCount
		mu.Unlock()
		if gotListCount != 3 {
			t.Fatalf("run list requests = %d, want 3", gotListCount)
		}
		if gotJobCount != 200 {
			t.Fatalf("job requests = %d, want 200", gotJobCount)
		}
	})

	t.Run("any run job list failure fails whole call", func(t *testing.T) {
		var (
			mu      sync.Mutex
			jobHits = map[int64]int{}
		)
		h := newPipeTestHarness(t, func(w http.ResponseWriter, r *http.Request) {
			switch {
			case r.URL.Path == "/repos/owner/repo/actions/runs":
				if r.URL.Query().Get("status") == "queued" {
					pipeTestWriteJSON(w, http.StatusOK, readRunsTestRunsPayload(10, 20))
					return
				}
				pipeTestWriteJSON(w, http.StatusOK, `{"workflow_runs":[]}`)
			default:
				if runID, ok := readRunsTestRunJobsID(r.URL.Path); ok {
					mu.Lock()
					jobHits[runID]++
					mu.Unlock()
					if runID == 20 {
						pipeTestWriteJSON(w, http.StatusNotFound, `{"message":"Not Found"}`)
						return
					}
					pipeTestWriteJSON(w, http.StatusOK, readRunsTestJobsPayload(
						readRunsTestJobSummary(1001, 10, "queued", "ubuntu-latest"),
					))
					return
				}
				pipeTestWriteJSON(w, http.StatusNotFound, `{"message":"unknown path"}`)
			}
		}, nil)
		count, err := h.view.InProgressJobs(context.Background())
		classified := readRunsTestRequireErrorKind(t, err, NotFound)
		if classified.Status != http.StatusNotFound {
			t.Fatalf("status = %d, want 404", classified.Status)
		}
		if count != 0 {
			t.Fatalf("InProgressJobs() = %d, want 0", count)
		}
		mu.Lock()
		gotHits := make(map[int64]int, len(jobHits))
		for k, v := range jobHits {
			gotHits[k] = v
		}
		mu.Unlock()
		if !reflect.DeepEqual(gotHits, map[int64]int{10: 1, 20: 1}) {
			t.Fatalf("job requests = %v, want one request for runs 10 and 20", gotHits)
		}
	})

	t.Run("discovery does not consume per-tick budget", func(t *testing.T) {
		var (
			mu            sync.Mutex
			run42Requests int
			totalRequests int
		)
		h := newPipeTestHarness(t, func(w http.ResponseWriter, r *http.Request) {
			mu.Lock()
			totalRequests++
			mu.Unlock()
			switch r.URL.Path {
			case "/repos/owner/repo/actions/runs":
				if r.URL.Query().Get("status") == "queued" {
					pipeTestWriteJSON(w, http.StatusOK, readRunsTestRunsPayload(10))
					return
				}
				pipeTestWriteJSON(w, http.StatusOK, `{"workflow_runs":[]}`)
			case "/repos/owner/repo/actions/runs/10/jobs":
				pipeTestWriteJSON(w, http.StatusOK, readRunsTestJobsPayload(
					readRunsTestJobSummary(1001, 10, "queued", "ubuntu-latest"),
				))
			case "/repos/owner/repo/actions/runs/42":
				mu.Lock()
				run42Requests++
				mu.Unlock()
				pipeTestWriteJSON(w, http.StatusOK, `{"id":42,"head_sha":"sha-42"}`)
			default:
				pipeTestWriteJSON(w, http.StatusNotFound, `{"message":"unknown path"}`)
			}
		}, func(cfg *Config) {
			cfg.Budget = Budget{perTick: 1}
		})
		count, err := h.view.InProgressJobs(context.Background())
		if err != nil {
			t.Fatalf("InProgressJobs() error = %v, want nil", err)
		}
		if count != 1 {
			t.Fatalf("InProgressJobs() = %d, want 1", count)
		}
		if used := h.view.tick.count(); used != 0 {
			t.Fatalf("tick count after discovery = %d, want 0", used)
		}
		got, err := h.view.WorkflowRun(context.Background(), 42)
		if err != nil {
			t.Fatalf("first WorkflowRun() error = %v, want nil", err)
		}
		if got.ID != 42 {
			t.Fatalf("WorkflowRun() ID = %d, want 42", got.ID)
		}
		if used := h.view.tick.count(); used != 1 {
			t.Fatalf("tick count after judgment = %d, want 1", used)
		}
		_, err = h.view.WorkflowRun(context.Background(), 42)
		readRunsTestRequireErrorKind(t, err, RateLimited)
		mu.Lock()
		gotRun42 := run42Requests
		gotTotal := totalRequests
		mu.Unlock()
		if gotRun42 != 1 {
			t.Fatalf("WorkflowRun requests = %d, want 1", gotRun42)
		}
		if gotTotal != 4 {
			t.Fatalf("total requests = %d, want 4", gotTotal)
		}
		if used := h.view.tick.count(); used != 1 {
			t.Fatalf("tick count after rejected call = %d, want 1", used)
		}
	})

	t.Run("shares ETag cache across views without TTL cache", func(t *testing.T) {
		const (
			queuedETag     = `"inprog-queued-v1"`
			inProgressETag = `"inprog-in-progress-v1"`
			jobsETag       = `"inprog-job-10-v1"`
		)
		var (
			mu          sync.Mutex
			seen        []pipeTestSeen
			okResponses int
			notModified int
		)
		writeETag := func(w http.ResponseWriter, r *http.Request, etag, body string) {
			if r.Header.Get("If-None-Match") == etag {
				mu.Lock()
				notModified++
				mu.Unlock()
				w.Header().Set("ETag", etag)
				w.WriteHeader(http.StatusNotModified)
				return
			}
			mu.Lock()
			okResponses++
			mu.Unlock()
			w.Header().Set("ETag", etag)
			pipeTestWriteJSON(w, http.StatusOK, body)
		}
		h := newPipeTestHarness(t, func(w http.ResponseWriter, r *http.Request) {
			capture := pipeTestCapture(r)
			mu.Lock()
			seen = append(seen, capture)
			mu.Unlock()
			switch {
			case r.URL.Path == "/repos/owner/repo/actions/runs":
				switch r.URL.Query().Get("status") {
				case "queued":
					writeETag(w, r, queuedETag, readRunsTestRunsPayload(10))
				case "in_progress":
					writeETag(w, r, inProgressETag, `{"workflow_runs":[]}`)
				default:
					pipeTestWriteJSON(w, http.StatusBadRequest, `{"message":"bad status"}`)
				}
			case r.URL.Path == "/repos/owner/repo/actions/runs/10/jobs":
				writeETag(w, r, jobsETag, readRunsTestJobsPayload(
					readRunsTestJobSummary(1001, 10, "in_progress", "ubuntu-latest"),
				))
			default:
				pipeTestWriteJSON(w, http.StatusNotFound, `{"message":"unknown path"}`)
			}
		}, nil)
		first, err := h.view.InProgressJobs(context.Background())
		if err != nil {
			t.Fatalf("first InProgressJobs() error = %v, want nil", err)
		}
		if first != 1 {
			t.Fatalf("first InProgressJobs() = %d, want 1", first)
		}
		secondView, ok := h.factory.View("second").(*clientView)
		if !ok {
			t.Fatalf("View() did not return *clientView")
		}
		second, err := secondView.InProgressJobs(context.Background())
		if err != nil {
			t.Fatalf("second InProgressJobs() error = %v, want nil", err)
		}
		if second != 1 {
			t.Fatalf("second InProgressJobs() = %d, want 1", second)
		}
		mu.Lock()
		captured := append([]pipeTestSeen(nil), seen...)
		gotOK := okResponses
		gotNotModified := notModified
		mu.Unlock()
		if len(captured) != 6 {
			t.Fatalf("requests = %d, want 6", len(captured))
		}
		if gotOK != 3 || gotNotModified != 3 {
			t.Fatalf("responses = %d ok and %d not-modified, want 3 and 3", gotOK, gotNotModified)
		}
		wantConditional := []string{"", "", "", queuedETag, inProgressETag, jobsETag}
		for i, req := range captured {
			if got := req.header.Get("If-None-Match"); got != wantConditional[i] {
				t.Errorf("request %d If-None-Match = %q, want %q", i, got, wantConditional[i])
			}
		}
		if used := h.view.tick.count(); used != 0 {
			t.Fatalf("first view tick count = %d, want 0", used)
		}
		if used := secondView.tick.count(); used != 0 {
			t.Fatalf("second view tick count = %d, want 0", used)
		}
	})

	t.Run("shares quota across views", func(t *testing.T) {
		var (
			mu            sync.Mutex
			totalRequests int
			run42Requests int
		)
		h := newPipeTestHarness(t, func(w http.ResponseWriter, r *http.Request) {
			mu.Lock()
			totalRequests++
			mu.Unlock()
			switch r.URL.Path {
			case "/repos/owner/repo/actions/runs":
				if r.URL.Query().Get("status") == "queued" {
					pipeTestWriteJSON(w, http.StatusOK, readRunsTestRunsPayload(10))
					return
				}
				pipeTestWriteJSON(w, http.StatusOK, `{"workflow_runs":[]}`)
			case "/repos/owner/repo/actions/runs/10/jobs":
				pipeTestWriteJSON(w, http.StatusOK, readRunsTestJobsPayload(
					readRunsTestJobSummary(1001, 10, "queued", "ubuntu-latest"),
				))
			case "/repos/owner/repo/actions/runs/42":
				mu.Lock()
				run42Requests++
				mu.Unlock()
				pipeTestWriteJSON(w, http.StatusOK, `{"id":42}`)
			default:
				pipeTestWriteJSON(w, http.StatusNotFound, `{"message":"unknown path"}`)
			}
		}, func(cfg *Config) {
			cfg.Budget = Budget{perTick: 10, limit: 5, reserve: 2}
		})
		count, err := h.view.InProgressJobs(context.Background())
		if err != nil {
			t.Fatalf("InProgressJobs() error = %v, want nil", err)
		}
		if count != 1 {
			t.Fatalf("InProgressJobs() = %d, want 1", count)
		}
		secondView, ok := h.factory.View("second").(*clientView)
		if !ok {
			t.Fatalf("View() did not return *clientView")
		}
		got, err := secondView.WorkflowRun(context.Background(), 42)
		readRunsTestRequireErrorKind(t, err, RateLimited)
		if got.ID != 0 {
			t.Fatalf("WorkflowRun() = %+v, want zero value", got)
		}
		mu.Lock()
		gotTotal := totalRequests
		gotRun42 := run42Requests
		mu.Unlock()
		if gotTotal != 3 {
			t.Fatalf("total requests = %d, want 3", gotTotal)
		}
		if gotRun42 != 0 {
			t.Fatalf("WorkflowRun requests = %d, want 0", gotRun42)
		}
		if used := h.view.tick.count(); used != 0 {
			t.Fatalf("first view tick count = %d, want 0", used)
		}
		if used := secondView.tick.count(); used != 0 {
			t.Fatalf("second view tick count = %d, want 0", used)
		}
	})
}
