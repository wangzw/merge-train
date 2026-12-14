package github

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/url"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type checksTestRawApp struct {
	ID int64 `json:"id"`
}

type checksTestRawRun struct {
	ID         int64             `json:"id"`
	Name       string            `json:"name"`
	Status     string            `json:"status,omitempty"`
	Conclusion string            `json:"conclusion,omitempty"`
	HeadSHA    string            `json:"head_sha,omitempty"`
	StartedAt  string            `json:"started_at,omitempty"`
	DetailsURL string            `json:"details_url,omitempty"`
	App        *checksTestRawApp `json:"app,omitempty"`
}

type checksTestRawStatus struct {
	ID          int64  `json:"id"`
	Context     string `json:"context"`
	State       string `json:"state"`
	Description string `json:"description,omitempty"`
	TargetURL   string `json:"target_url,omitempty"`
	CreatedAt   string `json:"created_at,omitempty"`
}

func checksTestRunsPage(total int, runs []checksTestRawRun) map[string]any {
	return map[string]any{"total_count": total, "check_runs": runs}
}

func checksTestStatusesPage(statuses []checksTestRawStatus) map[string]any {
	return map[string]any{"statuses": statuses, "total_count": len(statuses)}
}

func checksTestWriteJSON(w http.ResponseWriter, status int, payload any) {
	data, err := json.Marshal(payload)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	pipeTestWriteJSON(w, status, string(data))
}

type checksTestRequestLog struct {
	mu   sync.Mutex
	seen []pipeTestSeen
}

func (l *checksTestRequestLog) add(r *http.Request) {
	captured := pipeTestCapture(r)
	l.mu.Lock()
	l.seen = append(l.seen, captured)
	l.mu.Unlock()
}

func (l *checksTestRequestLog) all() []pipeTestSeen {
	l.mu.Lock()
	defer l.mu.Unlock()
	return append([]pipeTestSeen(nil), l.seen...)
}

func checksTestRunIDs(runs []CheckRun) []int64 {
	ids := make([]int64, 0, len(runs))
	for _, run := range runs {
		ids = append(ids, run.ID)
	}
	return ids
}

func checksTestRuns(count int, firstID int64, name string, appID int64) []checksTestRawRun {
	runs := make([]checksTestRawRun, count)
	for i := range runs {
		run := checksTestRawRun{
			ID:        firstID + int64(i),
			Name:      name,
			StartedAt: "2024-01-01T01:00:00Z",
		}
		if appID != 0 {
			run.App = &checksTestRawApp{ID: appID}
		}
		runs[i] = run
	}
	return runs
}

// TestBranchHead checks branch paths, decoding, conditional 304 reuse, not-found mapping, and decode errors.
func TestBranchHead(t *testing.T) {
	t.Run("object sha with slash branch path", func(t *testing.T) {
		log := &checksTestRequestLog{}
		h := newPipeTestHarness(t, func(w http.ResponseWriter, r *http.Request) {
			log.add(r)
			pipeTestWriteJSON(w, http.StatusOK, `{"ref":"refs/heads/release/v1.2","object":{"type":"commit","sha":"abc123def456"}}`)
		}, nil)
		got, err := h.view.BranchHead(context.Background(), "release/v1.2")
		if err != nil {
			t.Fatalf("BranchHead() error = %v, want nil", err)
		}
		if got != "abc123def456" {
			t.Fatalf("BranchHead() = %q, want abc123def456", got)
		}
		seen := log.all()
		if len(seen) != 1 {
			t.Fatalf("requests = %d, want 1", len(seen))
		}
		if seen[0].method != http.MethodGet || seen[0].path != "/repos/owner/repo/git/ref/heads/release/v1.2" {
			t.Fatalf("request = %s %s, want GET /repos/owner/repo/git/ref/heads/release/v1.2", seen[0].method, seen[0].path)
		}
		if seen[0].query != "" {
			t.Fatalf("query = %q, want empty", seen[0].query)
		}
	})

	t.Run("commit sha and escaped branch segments", func(t *testing.T) {
		var (
			mu          sync.Mutex
			escapedPath string
			seen        []pipeTestSeen
		)
		h := newPipeTestHarness(t, func(w http.ResponseWriter, r *http.Request) {
			mu.Lock()
			seen = append(seen, pipeTestCapture(r))
			escapedPath = r.URL.EscapedPath()
			mu.Unlock()
			pipeTestWriteJSON(w, http.StatusOK, `{"object":{"sha":"def456abc123"}}`)
		}, nil)
		got, err := h.view.BranchHead(context.Background(), "feature/a b#1")
		if err != nil {
			t.Fatalf("BranchHead() error = %v, want nil", err)
		}
		if got != "def456abc123" {
			t.Fatalf("BranchHead() = %q, want def456abc123", got)
		}
		mu.Lock()
		gotSeen := append([]pipeTestSeen(nil), seen...)
		gotEscaped := escapedPath
		mu.Unlock()
		if len(gotSeen) != 1 {
			t.Fatalf("requests = %d, want 1", len(gotSeen))
		}
		if gotSeen[0].path != "/repos/owner/repo/git/ref/heads/feature/a b#1" {
			t.Fatalf("path = %q, want /repos/owner/repo/git/ref/heads/feature/a b#1", gotSeen[0].path)
		}
		wantEscaped := "/repos/owner/repo/git/ref/heads/feature/a%20b%231"
		if gotEscaped != wantEscaped {
			t.Fatalf("escaped path = %q, want %q", gotEscaped, wantEscaped)
		}
	})

	t.Run("conditional get reuses cached head on 304", func(t *testing.T) {
		var (
			mu         sync.Mutex
			ifNone     []string
			requests   int
			statusSeen []int
		)
		h := newPipeTestHarness(t, func(w http.ResponseWriter, r *http.Request) {
			mu.Lock()
			requests++
			ifNone = append(ifNone, r.Header.Get("If-None-Match"))
			mu.Unlock()
			if r.Header.Get("If-None-Match") == `"branch-etag"` {
				mu.Lock()
				statusSeen = append(statusSeen, http.StatusNotModified)
				mu.Unlock()
				w.WriteHeader(http.StatusNotModified)
				return
			}
			mu.Lock()
			statusSeen = append(statusSeen, http.StatusOK)
			mu.Unlock()
			w.Header().Set("ETag", `"branch-etag"`)
			pipeTestWriteJSON(w, http.StatusOK, `{"object":{"sha":"cached-sha"}}`)
		}, nil)
		for round := 0; round < 2; round++ {
			got, err := h.view.BranchHead(context.Background(), "main")
			if err != nil {
				t.Fatalf("round %d BranchHead() error = %v, want nil", round+1, err)
			}
			if got != "cached-sha" {
				t.Fatalf("round %d BranchHead() = %q, want cached-sha", round+1, got)
			}
		}
		mu.Lock()
		gotIfNone := append([]string(nil), ifNone...)
		gotStatus := append([]int(nil), statusSeen...)
		gotRequests := requests
		mu.Unlock()
		if gotRequests != 2 {
			t.Fatalf("requests = %d, want 2", gotRequests)
		}
		wantIfNone := []string{"", `"branch-etag"`}
		if len(gotIfNone) != 2 || gotIfNone[0] != wantIfNone[0] || gotIfNone[1] != wantIfNone[1] {
			t.Fatalf("If-None-Match = %v, want %v", gotIfNone, wantIfNone)
		}
		if len(gotStatus) != 2 || gotStatus[0] != http.StatusOK || gotStatus[1] != http.StatusNotModified {
			t.Fatalf("statuses = %v, want [200 304]", gotStatus)
		}
	})

	t.Run("maps 404 to not-found", func(t *testing.T) {
		h := newPipeTestHarness(t, func(w http.ResponseWriter, r *http.Request) {
			pipeTestWriteJSON(w, http.StatusNotFound, `{"message":"Not Found"}`)
		}, nil)
		got, err := h.view.BranchHead(context.Background(), "missing")
		if got != "" {
			t.Fatalf("BranchHead() = %q, want empty", got)
		}
		kind, ok := KindOf(err)
		if !ok || kind != NotFound {
			t.Fatalf("BranchHead() error = %v, want not-found", err)
		}
		var apiErr *Error
		if !errors.As(err, &apiErr) || apiErr.Status != http.StatusNotFound {
			t.Fatalf("BranchHead() error = %v, want status 404", err)
		}
	})

	t.Run("decode failure is github-error", func(t *testing.T) {
		h := newPipeTestHarness(t, func(w http.ResponseWriter, r *http.Request) {
			pipeTestWriteJSON(w, http.StatusOK, `{"ref":"refs/heads/main","object":{}}`)
		}, nil)
		got, err := h.view.BranchHead(context.Background(), "main")
		if got != "" {
			t.Fatalf("BranchHead() = %q, want empty", got)
		}
		if kind, ok := KindOf(err); !ok || kind != GitHub {
			t.Fatalf("BranchHead() error = %v, want github-error", err)
		}
	})
}

// TestCheckRuns checks empty and filtered check-run reads: pagination, query encoding, identity rules, limits, errors, and 304 reuse.
func TestCheckRuns(t *testing.T) {
	t.Run("empty filter paginates in API order", func(t *testing.T) {
		log := &checksTestRequestLog{}
		h := newPipeTestHarness(t, func(w http.ResponseWriter, r *http.Request) {
			log.add(r)
			page := r.URL.Query().Get("page")
			if page == "" || page == "1" {
				w.Header().Set("Link", `</repos/owner/repo/commits/abc123/check-runs?page=2>; rel="next"`)
				checksTestWriteJSON(w, http.StatusOK, checksTestRunsPage(3, []checksTestRawRun{
					{ID: 3, Name: "lint", App: &checksTestRawApp{ID: 11}, StartedAt: "2024-01-01T03:00:00Z"},
					{ID: 1, Name: "unit", App: &checksTestRawApp{ID: 7}, StartedAt: "2024-01-01T01:00:00Z"},
				}))
				return
			}
			checksTestWriteJSON(w, http.StatusOK, checksTestRunsPage(3, []checksTestRawRun{
				{ID: 2, Name: "unit", App: &checksTestRawApp{ID: 7}, StartedAt: "2024-01-01T02:00:00Z"},
			}))
		}, nil)
		got, err := h.view.CheckRuns(context.Background(), "abc123", CheckFilter{})
		if err != nil {
			t.Fatalf("CheckRuns() error = %v, want nil", err)
		}
		wantIDs := []int64{3, 1, 2}
		gotIDs := checksTestRunIDs(got)
		if len(gotIDs) != len(wantIDs) {
			t.Fatalf("IDs = %v, want %v", gotIDs, wantIDs)
		}
		for i := range wantIDs {
			if gotIDs[i] != wantIDs[i] {
				t.Fatalf("IDs = %v, want %v", gotIDs, wantIDs)
			}
		}
		seen := log.all()
		if len(seen) != 2 {
			t.Fatalf("requests = %d, want 2", len(seen))
		}
		for i, req := range seen {
			if req.method != http.MethodGet || req.path != "/repos/owner/repo/commits/abc123/check-runs" {
				t.Fatalf("request %d = %s %s, want GET check-runs path", i+1, req.method, req.path)
			}
			query, err := url.ParseQuery(req.query)
			if err != nil {
				t.Fatalf("request %d query parse error = %v", i+1, err)
			}
			if query.Get("per_page") != "100" {
				t.Fatalf("request %d per_page = %q, want 100", i+1, query.Get("per_page"))
			}
		}
		secondQuery, err := url.ParseQuery(seen[1].query)
		if err != nil {
			t.Fatalf("second query parse error = %v", err)
		}
		if secondQuery.Get("page") != "2" {
			t.Fatalf("second page = %q, want 2", secondQuery.Get("page"))
		}
	})

	t.Run("empty filter rejects total_count over 1000", func(t *testing.T) {
		var requests atomic.Int32
		h := newPipeTestHarness(t, func(w http.ResponseWriter, r *http.Request) {
			requests.Add(1)
			w.Header().Set("Link", `</repos/owner/repo/commits/abc123/check-runs?page=2>; rel="next"`)
			checksTestWriteJSON(w, http.StatusOK, checksTestRunsPage(1001, []checksTestRawRun{{ID: 1, Name: "unit"}}))
		}, nil)
		got, err := h.view.CheckRuns(context.Background(), "abc123", CheckFilter{})
		if got != nil {
			t.Fatalf("CheckRuns() = %v, want nil", got)
		}
		if kind, ok := KindOf(err); !ok || kind != GitHub {
			t.Fatalf("CheckRuns() error = %v, want github-error", err)
		}
		if requests.Load() != 1 {
			t.Fatalf("requests = %d, want 1", requests.Load())
		}
	})

	t.Run("empty filter rejects collected entries over 1000 across pages", func(t *testing.T) {
		var requests atomic.Int32
		h := newPipeTestHarness(t, func(w http.ResponseWriter, r *http.Request) {
			requests.Add(1)
			if r.URL.Query().Get("page") == "2" {
				checksTestWriteJSON(w, http.StatusOK, checksTestRunsPage(1000, []checksTestRawRun{{ID: 1001, Name: "unit"}}))
				return
			}
			w.Header().Set("Link", `</repos/owner/repo/commits/abc123/check-runs?page=2>; rel="next"`)
			checksTestWriteJSON(w, http.StatusOK, checksTestRunsPage(1000, checksTestRuns(1000, 1, "unit", 7)))
		}, nil)
		got, err := h.view.CheckRuns(context.Background(), "abc123", CheckFilter{})
		if got != nil {
			t.Fatalf("CheckRuns() = %v, want nil", got)
		}
		if kind, ok := KindOf(err); !ok || kind != GitHub {
			t.Fatalf("CheckRuns() error = %v, want github-error", err)
		}
		if requests.Load() != 2 {
			t.Fatalf("requests = %d, want 2", requests.Load())
		}
	})

	t.Run("empty filter accepts exactly 1000 entries", func(t *testing.T) {
		h := newPipeTestHarness(t, func(w http.ResponseWriter, r *http.Request) {
			checksTestWriteJSON(w, http.StatusOK, checksTestRunsPage(1000, checksTestRuns(1000, 1, "unit", 7)))
		}, nil)
		got, err := h.view.CheckRuns(context.Background(), "abc123", CheckFilter{})
		if err != nil {
			t.Fatalf("CheckRuns() error = %v, want nil", err)
		}
		if len(got) != 1000 {
			t.Fatalf("len(CheckRuns()) = %d, want 1000", len(got))
		}
	})

	t.Run("bound and unbound identities query and select latest", func(t *testing.T) {
		log := &checksTestRequestLog{}
		h := newPipeTestHarness(t, func(w http.ResponseWriter, r *http.Request) {
			log.add(r)
			query := r.URL.Query()
			switch query.Get("check_name") {
			case "unit":
				if query.Get("app_id") != "7" {
					checksTestWriteJSON(w, http.StatusBadRequest, `{"message":"missing app_id"}`)
					return
				}
				checksTestWriteJSON(w, http.StatusOK, checksTestRunsPage(3, []checksTestRawRun{
					{ID: 10, Name: "unit", App: &checksTestRawApp{ID: 8}, StartedAt: "2024-01-01T05:00:00Z"},
					{ID: 11, Name: "unit", App: &checksTestRawApp{ID: 7}, StartedAt: "2024-01-01T01:00:00Z"},
					{ID: 12, Name: "unit", App: &checksTestRawApp{ID: 7}, StartedAt: "2024-01-01T03:00:00Z"},
				}))
			case "lint":
				if _, has := query["app_id"]; has {
					checksTestWriteJSON(w, http.StatusBadRequest, `{"message":"unexpected app_id"}`)
					return
				}
				checksTestWriteJSON(w, http.StatusOK, checksTestRunsPage(3, []checksTestRawRun{
					{ID: 500, Name: "lint", App: &checksTestRawApp{ID: 5}, StartedAt: "2024-01-01T01:00:00Z"},
					{ID: 100, Name: "lint", App: &checksTestRawApp{ID: 6}, StartedAt: "2024-01-01T02:00:00Z"},
				}))
			case "other":
				checksTestWriteJSON(w, http.StatusOK, checksTestRunsPage(3, []checksTestRawRun{
					{ID: 20, Name: "other", App: &checksTestRawApp{ID: 5}, StartedAt: "2024-01-01T02:00:00Z"},
					{ID: 21, Name: "other", App: &checksTestRawApp{ID: 6}, StartedAt: "2024-01-01T02:00:00Z"},
					{ID: 19, Name: "other", App: &checksTestRawApp{ID: 5}, StartedAt: "2024-01-01T01:00:00Z"},
				}))
			default:
				checksTestWriteJSON(w, http.StatusNotFound, `{"message":"unexpected check_name"}`)
			}
		}, nil)
		filter := CheckFilter{Checks: []RequiredCheck{
			{Context: "unit", AppID: 7},
			{Context: "lint"},
			{Context: "other"},
		}}
		got, err := h.view.CheckRuns(context.Background(), "abc123", filter)
		if err != nil {
			t.Fatalf("CheckRuns() error = %v, want nil", err)
		}
		wantIDs := []int64{12, 100, 21}
		gotIDs := checksTestRunIDs(got)
		if len(gotIDs) != len(wantIDs) {
			t.Fatalf("IDs = %v, want %v", gotIDs, wantIDs)
		}
		for i := range wantIDs {
			if gotIDs[i] != wantIDs[i] {
				t.Fatalf("IDs = %v, want %v", gotIDs, wantIDs)
			}
		}
		seen := log.all()
		if len(seen) != 3 {
			t.Fatalf("requests = %d, want 3", len(seen))
		}
		wantQueries := []string{
			"app_id=7&check_name=unit&filter=latest&per_page=100",
			"check_name=lint&filter=latest&per_page=100",
			"check_name=other&filter=latest&per_page=100",
		}
		for i, want := range wantQueries {
			if seen[i].path != "/repos/owner/repo/commits/abc123/check-runs" {
				t.Fatalf("request %d path = %q, want check-runs path", i+1, seen[i].path)
			}
			if seen[i].query != want {
				t.Fatalf("request %d query = %q, want %q", i+1, seen[i].query, want)
			}
		}
	})

	t.Run("encodes query values with url.Values", func(t *testing.T) {
		log := &checksTestRequestLog{}
		h := newPipeTestHarness(t, func(w http.ResponseWriter, r *http.Request) {
			log.add(r)
			query := r.URL.Query()
			switch query.Get("check_name") {
			case "ci/test build":
				if _, has := query["app_id"]; has {
					checksTestWriteJSON(w, http.StatusBadRequest, `{"message":"unexpected app_id"}`)
					return
				}
				checksTestWriteJSON(w, http.StatusOK, checksTestRunsPage(1, []checksTestRawRun{
					{ID: 1, Name: "ci/test build", App: &checksTestRawApp{ID: 3}},
				}))
			case "unit/tests":
				if query.Get("app_id") != "42" {
					checksTestWriteJSON(w, http.StatusBadRequest, `{"message":"missing app_id"}`)
					return
				}
				checksTestWriteJSON(w, http.StatusOK, checksTestRunsPage(1, []checksTestRawRun{
					{ID: 2, Name: "unit/tests", App: &checksTestRawApp{ID: 42}},
				}))
			default:
				checksTestWriteJSON(w, http.StatusNotFound, `{"message":"unexpected check_name"}`)
			}
		}, nil)
		filter := CheckFilter{Checks: []RequiredCheck{
			{Context: "ci/test build"},
			{Context: "unit/tests", AppID: 42},
		}}
		got, err := h.view.CheckRuns(context.Background(), "deadbeef", filter)
		if err != nil {
			t.Fatalf("CheckRuns() error = %v, want nil", err)
		}
		gotIDs := checksTestRunIDs(got)
		if len(gotIDs) != 2 || gotIDs[0] != 1 || gotIDs[1] != 2 {
			t.Fatalf("IDs = %v, want [1 2]", gotIDs)
		}
		seen := log.all()
		if len(seen) != 2 {
			t.Fatalf("requests = %d, want 2", len(seen))
		}
		wantQueries := []string{
			"check_name=ci%2Ftest+build&filter=latest&per_page=100",
			"app_id=42&check_name=unit%2Ftests&filter=latest&per_page=100",
		}
		for i, want := range wantQueries {
			if seen[i].path != "/repos/owner/repo/commits/deadbeef/check-runs" {
				t.Fatalf("request %d path = %q, want commits/deadbeef/check-runs", i+1, seen[i].path)
			}
			if seen[i].query != want {
				t.Fatalf("request %d query = %q, want %q", i+1, seen[i].query, want)
			}
		}
	})

	t.Run("duplicate identities request once in first appearance order", func(t *testing.T) {
		var (
			mu      sync.Mutex
			queries []string
		)
		h := newPipeTestHarness(t, func(w http.ResponseWriter, r *http.Request) {
			query := r.URL.Query()
			mu.Lock()
			queries = append(queries, r.URL.RawQuery)
			mu.Unlock()
			switch query.Get("check_name") {
			case "unit":
				if query.Get("app_id") == "7" {
					checksTestWriteJSON(w, http.StatusOK, checksTestRunsPage(1, []checksTestRawRun{
						{ID: 107, Name: "unit", App: &checksTestRawApp{ID: 7}},
					}))
					return
				}
				if _, has := query["app_id"]; has {
					checksTestWriteJSON(w, http.StatusBadRequest, `{"message":"unexpected app_id"}`)
					return
				}
				checksTestWriteJSON(w, http.StatusOK, checksTestRunsPage(1, []checksTestRawRun{
					{ID: 101, Name: "unit", App: &checksTestRawApp{ID: 5}},
				}))
			case "lint":
				checksTestWriteJSON(w, http.StatusOK, checksTestRunsPage(1, []checksTestRawRun{
					{ID: 200, Name: "lint", App: &checksTestRawApp{ID: 1}},
				}))
			default:
				checksTestWriteJSON(w, http.StatusNotFound, `{"message":"unexpected check_name"}`)
			}
		}, nil)
		filter := CheckFilter{Checks: []RequiredCheck{
			{Context: "unit"},
			{Context: "unit"},
			{Context: "unit", AppID: 7},
			{Context: "lint"},
			{Context: "unit", AppID: 7},
		}}
		got, err := h.view.CheckRuns(context.Background(), "abc123", filter)
		if err != nil {
			t.Fatalf("CheckRuns() error = %v, want nil", err)
		}
		wantIDs := []int64{101, 107, 200}
		gotIDs := checksTestRunIDs(got)
		if len(gotIDs) != len(wantIDs) {
			t.Fatalf("IDs = %v, want %v", gotIDs, wantIDs)
		}
		for i := range wantIDs {
			if gotIDs[i] != wantIDs[i] {
				t.Fatalf("IDs = %v, want %v", gotIDs, wantIDs)
			}
		}
		mu.Lock()
		gotQueries := append([]string(nil), queries...)
		mu.Unlock()
		wantQueries := []string{
			"check_name=unit&filter=latest&per_page=100",
			"app_id=7&check_name=unit&filter=latest&per_page=100",
			"check_name=lint&filter=latest&per_page=100",
		}
		if len(gotQueries) != len(wantQueries) {
			t.Fatalf("queries = %v, want %v", gotQueries, wantQueries)
		}
		for i := range wantQueries {
			if gotQueries[i] != wantQueries[i] {
				t.Fatalf("queries = %v, want %v", gotQueries, wantQueries)
			}
		}
	})

	t.Run("omits identities without match", func(t *testing.T) {
		var requests atomic.Int32
		h := newPipeTestHarness(t, func(w http.ResponseWriter, r *http.Request) {
			requests.Add(1)
			switch r.URL.Query().Get("check_name") {
			case "unit":
				checksTestWriteJSON(w, http.StatusOK, checksTestRunsPage(1, []checksTestRawRun{
					{ID: 1, Name: "unit", App: &checksTestRawApp{ID: 8}},
				}))
			case "lint":
				checksTestWriteJSON(w, http.StatusOK, checksTestRunsPage(0, []checksTestRawRun{}))
			default:
				checksTestWriteJSON(w, http.StatusNotFound, `{"message":"unexpected check_name"}`)
			}
		}, nil)
		filter := CheckFilter{Checks: []RequiredCheck{
			{Context: "unit", AppID: 7},
			{Context: "lint"},
		}}
		got, err := h.view.CheckRuns(context.Background(), "abc123", filter)
		if err != nil {
			t.Fatalf("CheckRuns() error = %v, want nil", err)
		}
		if len(got) != 0 {
			t.Fatalf("CheckRuns() = %v, want empty", got)
		}
		if requests.Load() != 2 {
			t.Fatalf("requests = %d, want 2", requests.Load())
		}
	})

	t.Run("unbound identity rejects total_count over 1000 before next identity", func(t *testing.T) {
		var requests atomic.Int32
		var cleanRequests atomic.Int32
		h := newPipeTestHarness(t, func(w http.ResponseWriter, r *http.Request) {
			requests.Add(1)
			if r.URL.Query().Get("check_name") == "clean" {
				cleanRequests.Add(1)
			}
			checksTestWriteJSON(w, http.StatusOK, checksTestRunsPage(1001, []checksTestRawRun{
				{ID: 1, Name: "many"},
			}))
		}, nil)
		filter := CheckFilter{Checks: []RequiredCheck{
			{Context: "many"},
			{Context: "clean"},
		}}
		got, err := h.view.CheckRuns(context.Background(), "abc123", filter)
		if got != nil {
			t.Fatalf("CheckRuns() = %v, want nil", got)
		}
		if kind, ok := KindOf(err); !ok || kind != GitHub {
			t.Fatalf("CheckRuns() error = %v, want github-error", err)
		}
		if requests.Load() != 1 || cleanRequests.Load() != 0 {
			t.Fatalf("requests = %d clean = %d, want 1 and 0", requests.Load(), cleanRequests.Load())
		}
	})

	t.Run("unbound identity rejects collected entries over 1000", func(t *testing.T) {
		h := newPipeTestHarness(t, func(w http.ResponseWriter, r *http.Request) {
			checksTestWriteJSON(w, http.StatusOK, checksTestRunsPage(1000, checksTestRuns(1001, 1, "many", 7)))
		}, nil)
		filter := CheckFilter{Checks: []RequiredCheck{{Context: "many"}}}
		got, err := h.view.CheckRuns(context.Background(), "abc123", filter)
		if got != nil {
			t.Fatalf("CheckRuns() = %v, want nil", got)
		}
		if kind, ok := KindOf(err); !ok || kind != GitHub {
			t.Fatalf("CheckRuns() error = %v, want github-error", err)
		}
	})

	t.Run("bound app identity is not subject to unbound limit", func(t *testing.T) {
		h := newPipeTestHarness(t, func(w http.ResponseWriter, r *http.Request) {
			checksTestWriteJSON(w, http.StatusOK, checksTestRunsPage(1500, []checksTestRawRun{
				{ID: 1, Name: "unit", App: &checksTestRawApp{ID: 7}, StartedAt: "2024-01-01T01:00:00Z"},
				{ID: 2, Name: "unit", App: &checksTestRawApp{ID: 7}, StartedAt: "2024-01-01T02:00:00Z"},
			}))
		}, nil)
		filter := CheckFilter{Checks: []RequiredCheck{{Context: "unit", AppID: 7}}}
		got, err := h.view.CheckRuns(context.Background(), "abc123", filter)
		if err != nil {
			t.Fatalf("CheckRuns() error = %v, want nil", err)
		}
		if len(got) != 1 || got[0].ID != 2 {
			t.Fatalf("CheckRuns() = %v, want ID 2", got)
		}
	})

	t.Run("conditional 304 reuses cached empty-filter pages", func(t *testing.T) {
		var (
			mu         sync.Mutex
			ifNone     []string
			okRequests atomic.Int32
		)
		h := newPipeTestHarness(t, func(w http.ResponseWriter, r *http.Request) {
			page := r.URL.Query().Get("page")
			etag := `"cr-p1"`
			link := `</repos/owner/repo/commits/abc123/check-runs?page=2>; rel="next"`
			payload := checksTestRunsPage(2, []checksTestRawRun{{ID: 1, Name: "unit"}})
			if page == "2" {
				etag = `"cr-p2"`
				link = ""
				payload = checksTestRunsPage(2, []checksTestRawRun{{ID: 2, Name: "unit"}})
			}
			mu.Lock()
			ifNone = append(ifNone, r.Header.Get("If-None-Match"))
			mu.Unlock()
			if r.Header.Get("If-None-Match") == etag {
				w.WriteHeader(http.StatusNotModified)
				return
			}
			okRequests.Add(1)
			w.Header().Set("ETag", etag)
			if link != "" {
				w.Header().Set("Link", link)
			}
			checksTestWriteJSON(w, http.StatusOK, payload)
		}, nil)
		for round := 0; round < 2; round++ {
			got, err := h.view.CheckRuns(context.Background(), "abc123", CheckFilter{})
			if err != nil {
				t.Fatalf("round %d CheckRuns() error = %v, want nil", round+1, err)
			}
			gotIDs := checksTestRunIDs(got)
			if len(gotIDs) != 2 || gotIDs[0] != 1 || gotIDs[1] != 2 {
				t.Fatalf("round %d IDs = %v, want [1 2]", round+1, gotIDs)
			}
		}
		mu.Lock()
		gotIfNone := append([]string(nil), ifNone...)
		mu.Unlock()
		want := []string{"", "", `"cr-p1"`, `"cr-p2"`}
		if len(gotIfNone) != len(want) {
			t.Fatalf("If-None-Match = %v, want %v", gotIfNone, want)
		}
		for i := range want {
			if gotIfNone[i] != want[i] {
				t.Fatalf("If-None-Match = %v, want %v", gotIfNone, want)
			}
		}
		if okRequests.Load() != 2 {
			t.Fatalf("200 requests = %d, want 2", okRequests.Load())
		}
	})

	t.Run("conditional 304 reuses cached filtered identity", func(t *testing.T) {
		var (
			mu     sync.Mutex
			ifNone []string
		)
		h := newPipeTestHarness(t, func(w http.ResponseWriter, r *http.Request) {
			mu.Lock()
			ifNone = append(ifNone, r.Header.Get("If-None-Match"))
			mu.Unlock()
			if r.Header.Get("If-None-Match") == `"unit-etag"` {
				w.WriteHeader(http.StatusNotModified)
				return
			}
			w.Header().Set("ETag", `"unit-etag"`)
			checksTestWriteJSON(w, http.StatusOK, checksTestRunsPage(1, []checksTestRawRun{
				{ID: 7, Name: "unit", App: &checksTestRawApp{ID: 5}},
			}))
		}, nil)
		filter := CheckFilter{Checks: []RequiredCheck{{Context: "unit"}}}
		for round := 0; round < 2; round++ {
			got, err := h.view.CheckRuns(context.Background(), "abc123", filter)
			if err != nil {
				t.Fatalf("round %d CheckRuns() error = %v, want nil", round+1, err)
			}
			if len(got) != 1 || got[0].ID != 7 {
				t.Fatalf("round %d CheckRuns() = %v, want ID 7", round+1, got)
			}
		}
		mu.Lock()
		gotIfNone := append([]string(nil), ifNone...)
		mu.Unlock()
		if len(gotIfNone) != 2 || gotIfNone[0] != "" || gotIfNone[1] != `"unit-etag"` {
			t.Fatalf("If-None-Match = %v, want [\"\" \"unit-etag\"]", gotIfNone)
		}
	})

	t.Run("later page failure returns no partial list", func(t *testing.T) {
		var requests atomic.Int32
		h := newPipeTestHarness(t, func(w http.ResponseWriter, r *http.Request) {
			requests.Add(1)
			if r.URL.Query().Get("page") == "2" {
				pipeTestWriteJSON(w, http.StatusNotFound, `{"message":"Not Found"}`)
				return
			}
			w.Header().Set("Link", `</repos/owner/repo/commits/abc123/check-runs?page=2>; rel="next"`)
			checksTestWriteJSON(w, http.StatusOK, checksTestRunsPage(2, []checksTestRawRun{{ID: 1, Name: "unit"}}))
		}, nil)
		got, err := h.view.CheckRuns(context.Background(), "abc123", CheckFilter{})
		if got != nil {
			t.Fatalf("CheckRuns() = %v, want nil", got)
		}
		kind, ok := KindOf(err)
		if !ok || kind != NotFound {
			t.Fatalf("CheckRuns() error = %v, want not-found", err)
		}
		var apiErr *Error
		if !errors.As(err, &apiErr) || apiErr.Status != http.StatusNotFound {
			t.Fatalf("CheckRuns() error = %v, want status 404", err)
		}
		if requests.Load() != 2 {
			t.Fatalf("requests = %d, want 2", requests.Load())
		}
	})

	t.Run("filtered identity failure returns no partial list", func(t *testing.T) {
		var requests atomic.Int32
		h := newPipeTestHarness(t, func(w http.ResponseWriter, r *http.Request) {
			requests.Add(1)
			if r.URL.Query().Get("check_name") == "lint" {
				pipeTestWriteJSON(w, http.StatusNotFound, `{"message":"Not Found"}`)
				return
			}
			checksTestWriteJSON(w, http.StatusOK, checksTestRunsPage(1, []checksTestRawRun{{ID: 1, Name: "unit"}}))
		}, nil)
		filter := CheckFilter{Checks: []RequiredCheck{{Context: "unit"}, {Context: "lint"}}}
		got, err := h.view.CheckRuns(context.Background(), "abc123", filter)
		if got != nil {
			t.Fatalf("CheckRuns() = %v, want nil", got)
		}
		if kind, ok := KindOf(err); !ok || kind != NotFound {
			t.Fatalf("CheckRuns() error = %v, want not-found", err)
		}
		if requests.Load() != 2 {
			t.Fatalf("requests = %d, want 2", requests.Load())
		}
	})

	t.Run("filtered identity paginates over 32 runs and selects latest for bound and unbound apps", func(t *testing.T) {
		log := &checksTestRequestLog{}
		h := newPipeTestHarness(t, func(w http.ResponseWriter, r *http.Request) {
			log.add(r)
			query := r.URL.Query()
			page := query.Get("page")
			if query.Get("per_page") != "100" {
				pipeTestWriteJSON(w, http.StatusBadRequest, `{"message":"missing per_page"}`)
				return
			}
			switch query.Get("check_name") {
			case "unbound":
				if page == "" || page == "1" {
					w.Header().Set("Link", `</repos/owner/repo/commits/abc123/check-runs?check_name=unbound&filter=latest&page=2>; rel="next"`)
					runs := make([]checksTestRawRun, 0, 20)
					for i := 0; i < 20; i++ {
						runs = append(runs, checksTestRawRun{
							ID: int64(i + 1), Name: "unbound", App: &checksTestRawApp{ID: int64(i%3 + 1)},
							StartedAt: "2024-01-01T01:00:00Z",
						})
					}
					checksTestWriteJSON(w, http.StatusOK, checksTestRunsPage(40, runs))
					return
				}
				runs := make([]checksTestRawRun, 0, 20)
				for i := 0; i < 20; i++ {
					runs = append(runs, checksTestRawRun{
						ID: int64(i + 21), Name: "unbound", App: &checksTestRawApp{ID: int64(i%3 + 1)},
						StartedAt: "2024-01-01T02:00:00Z",
					})
				}
				checksTestWriteJSON(w, http.StatusOK, checksTestRunsPage(40, runs))
			case "bound":
				if query.Get("app_id") != "7" {
					pipeTestWriteJSON(w, http.StatusBadRequest, `{"message":"missing app_id"}`)
					return
				}
				if page == "" || page == "1" {
					w.Header().Set("Link", `</repos/owner/repo/commits/abc123/check-runs?app_id=7&check_name=bound&filter=latest&page=2>; rel="next"`)
					checksTestWriteJSON(w, http.StatusOK, checksTestRunsPage(32, []checksTestRawRun{
						{ID: 200, Name: "bound", App: &checksTestRawApp{ID: 7}, StartedAt: "2024-01-01T03:00:00Z"},
					}))
					return
				}
				checksTestWriteJSON(w, http.StatusOK, checksTestRunsPage(32, []checksTestRawRun{
					{ID: 400, Name: "bound", App: &checksTestRawApp{ID: 8}, StartedAt: "2024-01-01T05:00:00Z"},
					{ID: 300, Name: "bound", App: &checksTestRawApp{ID: 7}, StartedAt: "2024-01-01T04:00:00Z"},
				}))
			default:
				pipeTestWriteJSON(w, http.StatusNotFound, `{"message":"unexpected check_name"}`)
			}
		}, nil)
		filter := CheckFilter{Checks: []RequiredCheck{
			{Context: "unbound"},
			{Context: "bound", AppID: 7},
		}}
		got, err := h.view.CheckRuns(context.Background(), "abc123", filter)
		if err != nil {
			t.Fatalf("CheckRuns() error = %v, want nil", err)
		}
		wantIDs := []int64{40, 300}
		gotIDs := checksTestRunIDs(got)
		if len(gotIDs) != len(wantIDs) {
			t.Fatalf("IDs = %v, want %v", gotIDs, wantIDs)
		}
		for i := range wantIDs {
			if gotIDs[i] != wantIDs[i] {
				t.Fatalf("IDs = %v, want %v", gotIDs, wantIDs)
			}
		}
		seen := log.all()
		if len(seen) != 4 {
			t.Fatalf("requests = %d, want 4 page requests", len(seen))
		}
		for i, req := range seen {
			query, err := url.ParseQuery(req.query)
			if err != nil {
				t.Fatalf("request %d query parse error = %v", i+1, err)
			}
			if query.Get("per_page") != "100" || query.Get("filter") != "latest" {
				t.Fatalf("request %d query = %q, want per_page=100 and filter=latest", i+1, req.query)
			}
		}
	})

	t.Run("unbound identity rejects total_count over 1000 on a later page", func(t *testing.T) {
		var requests atomic.Int32
		h := newPipeTestHarness(t, func(w http.ResponseWriter, r *http.Request) {
			requests.Add(1)
			if r.URL.Query().Get("page") == "2" {
				checksTestWriteJSON(w, http.StatusOK, checksTestRunsPage(1001, []checksTestRawRun{{ID: 2, Name: "many"}}))
				return
			}
			w.Header().Set("Link", `</repos/owner/repo/commits/abc123/check-runs?check_name=many&filter=latest&page=2>; rel="next"`)
			checksTestWriteJSON(w, http.StatusOK, checksTestRunsPage(1000, []checksTestRawRun{{ID: 1, Name: "many"}}))
		}, nil)
		got, err := h.view.CheckRuns(context.Background(), "abc123", CheckFilter{Checks: []RequiredCheck{{Context: "many"}}})
		if got != nil {
			t.Fatalf("CheckRuns() = %v, want nil", got)
		}
		if kind, ok := KindOf(err); !ok || kind != GitHub {
			t.Fatalf("CheckRuns() error = %v, want github-error", err)
		}
		if requests.Load() != 2 {
			t.Fatalf("requests = %d, want 2", requests.Load())
		}
	})
}

// TestCommitStatuses checks commit status pagination, context projection, latest and tie selection, conditional 304 reuse, and not-found errors.
func TestCommitStatuses(t *testing.T) {
	t.Run("empty contexts paginates all statuses in API order", func(t *testing.T) {
		log := &checksTestRequestLog{}
		h := newPipeTestHarness(t, func(w http.ResponseWriter, r *http.Request) {
			log.add(r)
			if r.URL.Query().Get("page") == "2" {
				checksTestWriteJSON(w, http.StatusOK, []checksTestRawStatus{
					{ID: 2, Context: "two", State: "pending", CreatedAt: "2024-01-01T02:00:00Z"},
				})
				return
			}
			w.Header().Set("Link", `</repos/owner/repo/commits/deadbeef/status?page=2>; rel="next"`)
			checksTestWriteJSON(w, http.StatusOK, checksTestStatusesPage([]checksTestRawStatus{
				{ID: 3, Context: "three", State: "failure", Description: "broken", TargetURL: "https://example.test/3", CreatedAt: "2024-01-01T03:00:00Z"},
				{ID: 1, Context: "one", State: "success", CreatedAt: "2024-01-01T01:00:00Z"},
			}))
		}, nil)
		got, err := h.view.CommitStatuses(context.Background(), "deadbeef", nil)
		if err != nil {
			t.Fatalf("CommitStatuses() error = %v, want nil", err)
		}
		if len(got) != 3 {
			t.Fatalf("len(CommitStatuses()) = %d, want 3", len(got))
		}
		wantContexts := []string{"three", "one", "two"}
		for i, want := range wantContexts {
			if got[i].Context != want {
				t.Fatalf("context[%d] = %q, want %q", i, got[i].Context, want)
			}
		}
		if got[0].State != "failure" || got[0].Description != "broken" || got[0].TargetURL != "https://example.test/3" {
			t.Fatalf("status[0] = %#v, want mapped failure fields", got[0])
		}
		if got[0].CreatedAt.UTC().Format(time.RFC3339) != "2024-01-01T03:00:00Z" {
			t.Fatalf("status[0].CreatedAt = %v, want 2024-01-01T03:00:00Z", got[0].CreatedAt)
		}
		seen := log.all()
		if len(seen) != 2 {
			t.Fatalf("requests = %d, want 2", len(seen))
		}
		for i, req := range seen {
			if req.method != http.MethodGet || req.path != "/repos/owner/repo/commits/deadbeef/status" {
				t.Fatalf("request %d = %s %s, want GET commit status path", i+1, req.method, req.path)
			}
			query, err := url.ParseQuery(req.query)
			if err != nil {
				t.Fatalf("request %d query parse error = %v", i+1, err)
			}
			if query.Get("per_page") != "100" {
				t.Fatalf("request %d per_page = %q, want 100", i+1, query.Get("per_page"))
			}
			if i == 0 && len(query) != 1 {
				t.Fatalf("first request query = %q, want only per_page", req.query)
			}
		}
		firstQuery, err := url.ParseQuery(seen[0].query)
		if err != nil {
			t.Fatalf("first query parse error = %v", err)
		}
		if firstQuery.Get("per_page") != "100" {
			t.Fatalf("first per_page = %q, want 100", firstQuery.Get("per_page"))
		}
		secondQuery, err := url.ParseQuery(seen[1].query)
		if err != nil {
			t.Fatalf("second query parse error = %v", err)
		}
		if secondQuery.Get("page") != "2" {
			t.Fatalf("second page = %q, want 2", secondQuery.Get("page"))
		}
	})

	t.Run("filters requested contexts keeps latest and breaks ties by original id", func(t *testing.T) {
		h := newPipeTestHarness(t, func(w http.ResponseWriter, r *http.Request) {
			checksTestWriteJSON(w, http.StatusOK, checksTestStatusesPage([]checksTestRawStatus{
				{ID: 10, Context: "ci/test", State: "failure", CreatedAt: "2024-01-01T01:00:00Z"},
				{ID: 30, Context: "ci/test", State: "success", CreatedAt: "2024-01-01T02:00:00Z"},
				{ID: 20, Context: "ci/test", State: "failure", CreatedAt: "2024-01-01T02:00:00Z"},
				{ID: 40, Context: "ci/lint", State: "pending", CreatedAt: "2024-01-01T02:00:00Z"},
				{ID: 50, Context: "ci/lint", State: "success", CreatedAt: "2024-01-01T01:00:00Z"},
				{ID: 60, Context: "ci/other", State: "success", CreatedAt: "2024-01-01T03:00:00Z"},
			}))
		}, nil)
		contexts := []string{"ci/lint", "ci/test", "ci/lint"}
		got, err := h.view.CommitStatuses(context.Background(), "deadbeef", contexts)
		if err != nil {
			t.Fatalf("CommitStatuses() error = %v, want nil", err)
		}
		if len(got) != 2 {
			t.Fatalf("len(CommitStatuses()) = %d, want 2: %#v", len(got), got)
		}
		if got[0].Context != "ci/lint" || got[0].State != "pending" {
			t.Fatalf("status[0] = %#v, want ci/lint pending", got[0])
		}
		if got[1].Context != "ci/test" || got[1].State != "success" {
			t.Fatalf("status[1] = %#v, want ci/test success from larger original id", got[1])
		}
	})

	t.Run("keeps latest context across pages", func(t *testing.T) {
		h := newPipeTestHarness(t, func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Query().Get("page") == "2" {
				checksTestWriteJSON(w, http.StatusOK, checksTestStatusesPage([]checksTestRawStatus{
					{ID: 2, Context: "ci/test", State: "success", CreatedAt: "2024-01-01T02:00:00Z"},
				}))
				return
			}
			w.Header().Set("Link", `</repos/owner/repo/commits/deadbeef/status?page=2>; rel="next"`)
			checksTestWriteJSON(w, http.StatusOK, checksTestStatusesPage([]checksTestRawStatus{
				{ID: 1, Context: "ci/test", State: "failure", CreatedAt: "2024-01-01T01:00:00Z"},
			}))
		}, nil)
		got, err := h.view.CommitStatuses(context.Background(), "deadbeef", []string{"ci/test"})
		if err != nil {
			t.Fatalf("CommitStatuses() error = %v, want nil", err)
		}
		if len(got) != 1 || got[0].State != "success" {
			t.Fatalf("CommitStatuses() = %#v, want newer success status", got)
		}
	})

	t.Run("empty contexts preserves single-page API order with equal timestamps", func(t *testing.T) {
		h := newPipeTestHarness(t, func(w http.ResponseWriter, r *http.Request) {
			checksTestWriteJSON(w, http.StatusOK, checksTestStatusesPage([]checksTestRawStatus{
				{ID: 20, Context: "b", State: "success", CreatedAt: "2024-01-01T02:00:00Z"},
				{ID: 10, Context: "a", State: "failure", CreatedAt: "2024-01-01T02:00:00Z"},
			}))
		}, nil)
		got, err := h.view.CommitStatuses(context.Background(), "deadbeef", nil)
		if err != nil {
			t.Fatalf("CommitStatuses() error = %v, want nil", err)
		}
		if len(got) != 2 || got[0].Context != "b" || got[1].Context != "a" {
			t.Fatalf("CommitStatuses() = %#v, want API order b then a", got)
		}
	})

	t.Run("same-time ties break by original id across pages", func(t *testing.T) {
		h := newPipeTestHarness(t, func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Query().Get("page") == "2" {
				checksTestWriteJSON(w, http.StatusOK, checksTestStatusesPage([]checksTestRawStatus{
					{ID: 20, Context: "ci/test", State: "success", CreatedAt: "2024-01-01T02:00:00Z"},
					{ID: 30, Context: "ci/lint", State: "failure", CreatedAt: "2024-01-01T02:00:00Z"},
				}))
				return
			}
			w.Header().Set("Link", `</repos/owner/repo/commits/deadbeef/status?page=2>; rel="next"`)
			checksTestWriteJSON(w, http.StatusOK, checksTestStatusesPage([]checksTestRawStatus{
				{ID: 10, Context: "ci/test", State: "failure", CreatedAt: "2024-01-01T02:00:00Z"},
				{ID: 50, Context: "ci/lint", State: "pending", CreatedAt: "2024-01-01T02:00:00Z"},
			}))
		}, nil)
		got, err := h.view.CommitStatuses(context.Background(), "deadbeef", []string{"ci/test", "ci/lint"})
		if err != nil {
			t.Fatalf("CommitStatuses() error = %v, want nil", err)
		}
		if len(got) != 2 {
			t.Fatalf("CommitStatuses() = %#v, want two statuses", got)
		}
		if got[0].Context != "ci/test" || got[0].State != "success" {
			t.Fatalf("status[0] = %#v, want later page larger id ci/test success", got[0])
		}
		if got[1].Context != "ci/lint" || got[1].State != "pending" {
			t.Fatalf("status[1] = %#v, want earlier page larger id ci/lint pending", got[1])
		}
	})

	t.Run("conditional 304 reuses cached pages", func(t *testing.T) {
		var (
			mu         sync.Mutex
			ifNone     []string
			okRequests atomic.Int32
		)
		h := newPipeTestHarness(t, func(w http.ResponseWriter, r *http.Request) {
			page := r.URL.Query().Get("page")
			etag := `"st-p1"`
			link := `</repos/owner/repo/commits/deadbeef/status?page=2>; rel="next"`
			payload := checksTestStatusesPage([]checksTestRawStatus{
				{ID: 1, Context: "ci/test", State: "failure", CreatedAt: "2024-01-01T01:00:00Z"},
			})
			if page == "2" {
				etag = `"st-p2"`
				link = ""
				payload = checksTestStatusesPage([]checksTestRawStatus{
					{ID: 2, Context: "ci/test", State: "success", CreatedAt: "2024-01-01T02:00:00Z"},
				})
			}
			mu.Lock()
			ifNone = append(ifNone, r.Header.Get("If-None-Match"))
			mu.Unlock()
			if r.Header.Get("If-None-Match") == etag {
				w.WriteHeader(http.StatusNotModified)
				return
			}
			okRequests.Add(1)
			w.Header().Set("ETag", etag)
			if link != "" {
				w.Header().Set("Link", link)
			}
			checksTestWriteJSON(w, http.StatusOK, payload)
		}, nil)
		for round := 0; round < 2; round++ {
			got, err := h.view.CommitStatuses(context.Background(), "deadbeef", []string{"ci/test"})
			if err != nil {
				t.Fatalf("round %d CommitStatuses() error = %v, want nil", round+1, err)
			}
			if len(got) != 1 || got[0].State != "success" {
				t.Fatalf("round %d CommitStatuses() = %#v, want success", round+1, got)
			}
		}
		mu.Lock()
		gotIfNone := append([]string(nil), ifNone...)
		mu.Unlock()
		want := []string{"", "", `"st-p1"`, `"st-p2"`}
		if len(gotIfNone) != len(want) {
			t.Fatalf("If-None-Match = %v, want %v", gotIfNone, want)
		}
		for i := range want {
			if gotIfNone[i] != want[i] {
				t.Fatalf("If-None-Match = %v, want %v", gotIfNone, want)
			}
		}
		if okRequests.Load() != 2 {
			t.Fatalf("200 requests = %d, want 2", okRequests.Load())
		}
	})

	t.Run("maps 404 to not-found", func(t *testing.T) {
		h := newPipeTestHarness(t, func(w http.ResponseWriter, r *http.Request) {
			pipeTestWriteJSON(w, http.StatusNotFound, `{"message":"Not Found"}`)
		}, nil)
		got, err := h.view.CommitStatuses(context.Background(), "deadbeef", nil)
		if got != nil {
			t.Fatalf("CommitStatuses() = %v, want nil", got)
		}
		kind, ok := KindOf(err)
		if !ok || kind != NotFound {
			t.Fatalf("CommitStatuses() error = %v, want not-found", err)
		}
		var apiErr *Error
		if !errors.As(err, &apiErr) || apiErr.Status != http.StatusNotFound {
			t.Fatalf("CommitStatuses() error = %v, want status 404", err)
		}
	})

	t.Run("later page failure returns no partial list", func(t *testing.T) {
		var requests atomic.Int32
		h := newPipeTestHarness(t, func(w http.ResponseWriter, r *http.Request) {
			requests.Add(1)
			if r.URL.Query().Get("page") == "2" {
				pipeTestWriteJSON(w, http.StatusNotFound, `{"message":"Not Found"}`)
				return
			}
			w.Header().Set("Link", `</repos/owner/repo/commits/deadbeef/status?page=2>; rel="next"`)
			checksTestWriteJSON(w, http.StatusOK, checksTestStatusesPage([]checksTestRawStatus{
				{ID: 1, Context: "ci/test", State: "success", CreatedAt: "2024-01-01T01:00:00Z"},
			}))
		}, nil)
		got, err := h.view.CommitStatuses(context.Background(), "deadbeef", nil)
		if got != nil {
			t.Fatalf("CommitStatuses() = %v, want nil", got)
		}
		kind, ok := KindOf(err)
		if !ok || kind != NotFound {
			t.Fatalf("CommitStatuses() error = %v, want not-found", err)
		}
		if requests.Load() != 2 {
			t.Fatalf("requests = %d, want 2", requests.Load())
		}
	})
}
