package github

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type refsTestClock struct {
	mu  sync.Mutex
	now time.Time
}

func newRefsTestClock() *refsTestClock {
	return &refsTestClock{now: time.Unix(1700000000, 0)}
}

func (c *refsTestClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *refsTestClock) Advance(d time.Duration) {
	c.mu.Lock()
	c.now = c.now.Add(d)
	c.mu.Unlock()
}

type refsTestAfter struct {
	mu    sync.Mutex
	clock *refsTestClock
	calls []time.Duration
}

func newRefsTestAfter(clock *refsTestClock) *refsTestAfter {
	return &refsTestAfter{clock: clock}
}

func (a *refsTestAfter) After(d time.Duration) <-chan time.Time {
	a.clock.Advance(d)
	a.mu.Lock()
	a.calls = append(a.calls, d)
	a.mu.Unlock()
	ch := make(chan time.Time, 1)
	ch <- a.clock.Now()
	return ch
}

type refsTestRequest struct {
	method string
	path   string
	header http.Header
	body   string
}

type refsTestRecorder struct {
	mu   sync.Mutex
	reqs []refsTestRequest
}

func (r *refsTestRecorder) capture(req *http.Request) refsTestRequest {
	body, _ := io.ReadAll(req.Body)
	seen := refsTestRequest{
		method: req.Method,
		path:   req.URL.Path,
		header: req.Header.Clone(),
		body:   string(body),
	}
	r.mu.Lock()
	r.reqs = append(r.reqs, seen)
	r.mu.Unlock()
	return seen
}

func (r *refsTestRecorder) all() []refsTestRequest {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]refsTestRequest(nil), r.reqs...)
}

func (r *refsTestRecorder) matching(method, path string) []refsTestRequest {
	var out []refsTestRequest
	for _, req := range r.all() {
		if req.method == method && req.path == path {
			out = append(out, req)
		}
	}
	return out
}

func refsTestWriteJSON(w http.ResponseWriter, status int, body string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	if body != "" {
		_, _ = io.WriteString(w, body)
	}
}

func refsTestHijackClose(t *testing.T, w http.ResponseWriter) {
	t.Helper()
	hijacker, ok := w.(http.Hijacker)
	if !ok {
		t.Error("httptest response writer does not implement http.Hijacker")
		return
	}
	conn, _, err := hijacker.Hijack()
	if err != nil {
		t.Errorf("hijack: %v", err)
		return
	}
	_ = conn.Close()
}

type refsTestHarness struct {
	clock *refsTestClock
	after *refsTestAfter
	view  Client
	cache *etagCache
}

func newRefsTestHarness(t *testing.T, handler http.HandlerFunc, mutate func(*Config)) *refsTestHarness {
	t.Helper()
	server := httptest.NewServer(handler)
	t.Cleanup(server.Close)
	clock := newRefsTestClock()
	after := newRefsTestAfter(clock)
	budget := Budget{perTick: 64, limit: 5000, reserve: 500, backoffMax: 20 * time.Second}
	cfg := Config{
		Owner:          "owner",
		Repo:           "repo",
		BaseURL:        server.URL,
		Token:          "secret-token",
		Now:            clock.Now,
		After:          after.After,
		RequestTimeout: 2 * time.Second,
		BackoffMax:     budget.backoffMax,
		Budget:         budget,
		ETagCapacity:   16,
	}
	if mutate != nil {
		mutate(&cfg)
	}
	f, err := New(cfg)
	if err != nil {
		t.Fatalf("New() error = %v, want nil", err)
	}
	fac, ok := f.(*factory)
	if !ok {
		t.Fatalf("New() returned %T, want *factory", f)
	}
	return &refsTestHarness{
		clock: clock,
		after: after,
		view:  f.View("main"),
		cache: fac.cache,
	}
}

func refsTestError(t *testing.T, err error) *Error {
	t.Helper()
	if err == nil {
		t.Fatal("error = nil, want *Error")
	}
	var ghErr *Error
	if !errors.As(err, &ghErr) {
		t.Fatalf("error = %T %v, want *Error", err, err)
	}
	return ghErr
}

// TestUpdateRef verifies the force=false patch body, success statuses, 422/409
// conflict resolution against a fresh head, branch protection precedence, retries
// and error mapping.
func TestUpdateRef(t *testing.T) {
	const (
		branch    = "train/main/seg-1"
		targetSHA = "1111111111111111111111111111111111111111"
		otherSHA  = "2222222222222222222222222222222222222222"
	)
	refPath := "/repos/owner/repo/git/refs/heads/" + branch
	headPath := "/repos/owner/repo/git/ref/heads/" + branch
	wantBody := `{"sha":"` + targetSHA + `","force":false}`

	t.Run("success sends fixed force false body", func(t *testing.T) {
		for _, status := range []int{http.StatusOK, http.StatusNoContent} {
			t.Run(http.StatusText(status), func(t *testing.T) {
				var rec refsTestRecorder
				h := newRefsTestHarness(t, func(w http.ResponseWriter, r *http.Request) {
					rec.capture(r)
					if status == http.StatusNoContent {
						w.WriteHeader(status)
						return
					}
					refsTestWriteJSON(w, status, `{"object":{"sha":"`+targetSHA+`"}}`)
				}, nil)
				if err := h.view.UpdateRef(context.Background(), branch, targetSHA); err != nil {
					t.Fatalf("UpdateRef() error = %v, want nil", err)
				}
				reqs := rec.all()
				if len(reqs) != 1 {
					t.Fatalf("requests = %d, want 1", len(reqs))
				}
				req := reqs[0]
				if req.method != http.MethodPatch {
					t.Errorf("method = %q, want PATCH", req.method)
				}
				if req.path != refPath {
					t.Errorf("path = %q, want %q", req.path, refPath)
				}
				if req.body != wantBody {
					t.Errorf("body = %q, want %q", req.body, wantBody)
				}
				if got := req.header.Get("Content-Type"); got != "application/json" {
					t.Errorf("Content-Type = %q, want application/json", got)
				}
				if got := req.header.Get("Authorization"); got != "Bearer secret-token" {
					t.Errorf("Authorization = %q, want bearer token", got)
				}
			})
		}
	})

	t.Run("422 non fast forward rereads fresh head equal target succeeds", func(t *testing.T) {
		var rec refsTestRecorder
		h := newRefsTestHarness(t, func(w http.ResponseWriter, r *http.Request) {
			seen := rec.capture(r)
			switch {
			case seen.method == http.MethodPatch && seen.path == refPath:
				refsTestWriteJSON(w, http.StatusUnprocessableEntity, `{"message":"Update is not a fast forward"}`)
			case seen.method == http.MethodGet && seen.path == headPath:
				refsTestWriteJSON(w, http.StatusOK, `{"object":{"sha":"`+targetSHA+`"}}`)
			default:
				t.Errorf("unexpected request %s %s", seen.method, seen.path)
				refsTestWriteJSON(w, http.StatusNotFound, `{"message":"Not Found"}`)
			}
		}, nil)
		h.cache.put(cacheKey("secret-token", http.MethodGet, headPath, nil), cacheEntry{
			ETag: `"stale"`,
			Body: []byte(`{"object":{"sha":"` + otherSHA + `"}}`),
		})
		if err := h.view.UpdateRef(context.Background(), branch, targetSHA); err != nil {
			t.Fatalf("UpdateRef() error = %v, want nil", err)
		}
		patches := rec.matching(http.MethodPatch, refPath)
		if len(patches) != 1 {
			t.Fatalf("PATCH requests = %d, want 1", len(patches))
		}
		if patches[0].body != wantBody {
			t.Errorf("PATCH body = %q, want %q", patches[0].body, wantBody)
		}
		gets := rec.matching(http.MethodGet, headPath)
		if len(gets) != 1 {
			t.Fatalf("GET requests = %d, want 1", len(gets))
		}
		if got := gets[0].header.Get("If-None-Match"); got != "" {
			t.Errorf("If-None-Match = %q, want empty fresh request", got)
		}
	})

	t.Run("422 non fast forward different head conflicts with current head", func(t *testing.T) {
		var rec refsTestRecorder
		h := newRefsTestHarness(t, func(w http.ResponseWriter, r *http.Request) {
			seen := rec.capture(r)
			if seen.method == http.MethodPatch {
				refsTestWriteJSON(w, http.StatusUnprocessableEntity, `{"message":"Update is not a fast forward"}`)
				return
			}
			if seen.method == http.MethodGet && seen.path == headPath {
				refsTestWriteJSON(w, http.StatusOK, `{"object":{"sha":"`+otherSHA+`"}}`)
				return
			}
			t.Errorf("unexpected request %s %s", seen.method, seen.path)
			refsTestWriteJSON(w, http.StatusNotFound, `{"message":"Not Found"}`)
		}, nil)
		err := h.view.UpdateRef(context.Background(), branch, targetSHA)
		ghErr := refsTestError(t, err)
		if ghErr.Kind != Conflict || ghErr.Status != http.StatusUnprocessableEntity {
			t.Errorf("error = %+v, want conflict with 422", ghErr)
		}
		if ghErr.CurrentHead != otherSHA {
			t.Errorf("CurrentHead = %q, want %q", ghErr.CurrentHead, otherSHA)
		}
		if ghErr.MayHaveSucceeded {
			t.Error("MayHaveSucceeded = true, want false")
		}
		if got := len(rec.matching(http.MethodGet, headPath)); got != 1 {
			t.Errorf("GET requests = %d, want 1", got)
		}
	})

	t.Run("422 non fast forward reread failure conflicts with empty head", func(t *testing.T) {
		var rec refsTestRecorder
		h := newRefsTestHarness(t, func(w http.ResponseWriter, r *http.Request) {
			seen := rec.capture(r)
			if seen.method == http.MethodPatch {
				refsTestWriteJSON(w, http.StatusUnprocessableEntity, `{"message":"Update is not a fast forward"}`)
				return
			}
			refsTestWriteJSON(w, http.StatusNotFound, `{"message":"Not Found"}`)
		}, nil)
		err := h.view.UpdateRef(context.Background(), branch, targetSHA)
		ghErr := refsTestError(t, err)
		if ghErr.Kind != Conflict || ghErr.Status != http.StatusUnprocessableEntity {
			t.Errorf("error = %+v, want conflict with 422", ghErr)
		}
		if ghErr.CurrentHead != "" {
			t.Errorf("CurrentHead = %q, want empty", ghErr.CurrentHead)
		}
		if ghErr.MayHaveSucceeded {
			t.Error("MayHaveSucceeded = true, want false")
		}
		if got := len(rec.matching(http.MethodGet, headPath)); got != 1 {
			t.Errorf("GET requests = %d, want 1", got)
		}
	})

	t.Run("422 protection marker wins without reread", func(t *testing.T) {
		bodies := map[string]string{
			"protected branch": `{"message":"Update is not a fast forward","errors":[{"resource":"ProtectedBranch","code":"protected"}]}`,
			"repository rule":  `{"message":"Update is not a fast forward","errors":[{"resource":"RepositoryRule","code":"rule_violation"}]}`,
		}
		for name, body := range bodies {
			t.Run(name, func(t *testing.T) {
				var rec refsTestRecorder
				h := newRefsTestHarness(t, func(w http.ResponseWriter, r *http.Request) {
					rec.capture(r)
					refsTestWriteJSON(w, http.StatusUnprocessableEntity, body)
				}, nil)
				err := h.view.UpdateRef(context.Background(), branch, targetSHA)
				ghErr := refsTestError(t, err)
				if ghErr.Kind != BranchProtected || ghErr.Status != http.StatusUnprocessableEntity {
					t.Errorf("error = %+v, want branch-protected with 422", ghErr)
				}
				if ghErr.CurrentHead != "" {
					t.Errorf("CurrentHead = %q, want empty", ghErr.CurrentHead)
				}
				if ghErr.MayHaveSucceeded {
					t.Error("MayHaveSucceeded = true, want false")
				}
				if got := len(rec.matching(http.MethodGet, headPath)); got != 0 {
					t.Errorf("GET requests = %d, want 0", got)
				}
			})
		}
	})

	t.Run("403 protection is branch protected without retry", func(t *testing.T) {
		var rec refsTestRecorder
		h := newRefsTestHarness(t, func(w http.ResponseWriter, r *http.Request) {
			rec.capture(r)
			refsTestWriteJSON(w, http.StatusForbidden, `{"message":"Forbidden","errors":[{"resource":"ProtectedBranch","code":"protected"}]}`)
		}, nil)
		err := h.view.UpdateRef(context.Background(), branch, targetSHA)
		ghErr := refsTestError(t, err)
		if ghErr.Kind != BranchProtected || ghErr.Status != http.StatusForbidden {
			t.Errorf("error = %+v, want branch-protected with 403", ghErr)
		}
		if ghErr.MayHaveSucceeded {
			t.Error("MayHaveSucceeded = true, want false")
		}
		if got := len(rec.matching(http.MethodPatch, refPath)); got != 1 {
			t.Errorf("PATCH requests = %d, want 1", got)
		}
		if got := len(rec.matching(http.MethodGet, headPath)); got != 0 {
			t.Errorf("GET requests = %d, want 0", got)
		}
	})

	t.Run("409 conflict rereads current head", func(t *testing.T) {
		var rec refsTestRecorder
		h := newRefsTestHarness(t, func(w http.ResponseWriter, r *http.Request) {
			seen := rec.capture(r)
			if seen.method == http.MethodPatch {
				refsTestWriteJSON(w, http.StatusConflict, `{"message":"Conflict"}`)
				return
			}
			refsTestWriteJSON(w, http.StatusOK, `{"object":{"sha":"`+otherSHA+`"}}`)
		}, nil)
		err := h.view.UpdateRef(context.Background(), branch, targetSHA)
		ghErr := refsTestError(t, err)
		if ghErr.Kind != Conflict || ghErr.Status != http.StatusConflict {
			t.Errorf("error = %+v, want conflict with 409", ghErr)
		}
		if ghErr.CurrentHead != otherSHA {
			t.Errorf("CurrentHead = %q, want %q", ghErr.CurrentHead, otherSHA)
		}
		if ghErr.MayHaveSucceeded {
			t.Error("MayHaveSucceeded = true, want false")
		}
		if got := len(rec.matching(http.MethodGet, headPath)); got != 1 {
			t.Errorf("GET requests = %d, want 1", got)
		}
	})

	t.Run("409 conflict reread failure still conflicts with empty head", func(t *testing.T) {
		var rec refsTestRecorder
		h := newRefsTestHarness(t, func(w http.ResponseWriter, r *http.Request) {
			seen := rec.capture(r)
			if seen.method == http.MethodPatch {
				refsTestWriteJSON(w, http.StatusConflict, `{"message":"Conflict"}`)
				return
			}
			refsTestWriteJSON(w, http.StatusNotFound, `{"message":"Not Found"}`)
		}, nil)
		err := h.view.UpdateRef(context.Background(), branch, targetSHA)
		ghErr := refsTestError(t, err)
		if ghErr.Kind != Conflict || ghErr.Status != http.StatusConflict {
			t.Errorf("error = %+v, want conflict with 409", ghErr)
		}
		if ghErr.CurrentHead != "" {
			t.Errorf("CurrentHead = %q, want empty", ghErr.CurrentHead)
		}
		if got := len(rec.matching(http.MethodGet, headPath)); got != 1 {
			t.Errorf("GET requests = %d, want 1", got)
		}
	})

	t.Run("5xx is retried then succeeds", func(t *testing.T) {
		var rec refsTestRecorder
		var attempts atomic.Int32
		h := newRefsTestHarness(t, func(w http.ResponseWriter, r *http.Request) {
			rec.capture(r)
			if attempts.Add(1) == 1 {
				refsTestWriteJSON(w, http.StatusInternalServerError, `{"message":"Server Error"}`)
				return
			}
			refsTestWriteJSON(w, http.StatusOK, `{"ok":true}`)
		}, nil)
		if err := h.view.UpdateRef(context.Background(), branch, targetSHA); err != nil {
			t.Fatalf("UpdateRef() error = %v, want nil", err)
		}
		patches := rec.matching(http.MethodPatch, refPath)
		if len(patches) != 2 {
			t.Fatalf("PATCH requests = %d, want 2", len(patches))
		}
		for i, req := range patches {
			if req.body != wantBody {
				t.Errorf("PATCH %d body = %q, want %q", i+1, req.body, wantBody)
			}
		}
	})

	t.Run("network error is retried then succeeds", func(t *testing.T) {
		var rec refsTestRecorder
		var attempts atomic.Int32
		h := newRefsTestHarness(t, func(w http.ResponseWriter, r *http.Request) {
			rec.capture(r)
			if attempts.Add(1) == 1 {
				refsTestHijackClose(t, w)
				return
			}
			refsTestWriteJSON(w, http.StatusOK, `{"ok":true}`)
		}, nil)
		if err := h.view.UpdateRef(context.Background(), branch, targetSHA); err != nil {
			t.Fatalf("UpdateRef() error = %v, want nil", err)
		}
		if got := len(rec.matching(http.MethodPatch, refPath)); got != 2 {
			t.Fatalf("PATCH requests = %d, want 2", got)
		}
	})

	t.Run("lost response replays as non fast forward and succeeds", func(t *testing.T) {
		var rec refsTestRecorder
		var mu sync.Mutex
		head := otherSHA
		attempts := 0
		h := newRefsTestHarness(t, func(w http.ResponseWriter, r *http.Request) {
			seen := rec.capture(r)
			switch {
			case seen.method == http.MethodPatch && seen.path == refPath:
				mu.Lock()
				attempts++
				attempt := attempts
				if attempt == 1 {
					head = targetSHA
					mu.Unlock()
					refsTestHijackClose(t, w)
					return
				}
				current := head
				mu.Unlock()
				if current == targetSHA {
					refsTestWriteJSON(w, http.StatusUnprocessableEntity, `{"message":"Update is not a fast forward"}`)
					return
				}
				refsTestWriteJSON(w, http.StatusOK, `{"ok":true}`)
			case seen.method == http.MethodGet && seen.path == headPath:
				mu.Lock()
				current := head
				mu.Unlock()
				refsTestWriteJSON(w, http.StatusOK, `{"object":{"sha":"`+current+`"}}`)
			default:
				t.Errorf("unexpected request %s %s", seen.method, seen.path)
				refsTestWriteJSON(w, http.StatusNotFound, `{"message":"Not Found"}`)
			}
		}, nil)
		if err := h.view.UpdateRef(context.Background(), branch, targetSHA); err != nil {
			t.Fatalf("UpdateRef() error = %v, want nil", err)
		}
		patches := rec.matching(http.MethodPatch, refPath)
		if len(patches) != 2 {
			t.Fatalf("PATCH requests = %d, want 2", len(patches))
		}
		for i, req := range patches {
			if req.body != wantBody {
				t.Errorf("PATCH %d body = %q, want %q", i+1, req.body, wantBody)
			}
		}
		if got := len(rec.matching(http.MethodGet, headPath)); got != 1 {
			t.Fatalf("GET requests = %d, want 1", got)
		}
	})

	t.Run("three 5xx attempts return github error with unknown outcome", func(t *testing.T) {
		var rec refsTestRecorder
		h := newRefsTestHarness(t, func(w http.ResponseWriter, r *http.Request) {
			seen := rec.capture(r)
			if seen.method == http.MethodGet && seen.path == headPath {
				refsTestWriteJSON(w, http.StatusOK, `{"object":{"sha":"`+otherSHA+`"}}`)
				return
			}
			refsTestWriteJSON(w, http.StatusInternalServerError, `{"message":"Server Error"}`)
		}, nil)
		err := h.view.UpdateRef(context.Background(), branch, targetSHA)
		ghErr := refsTestError(t, err)
		if ghErr.Kind != GitHub || ghErr.Status != http.StatusInternalServerError {
			t.Errorf("error = %+v, want github-error with 500", ghErr)
		}
		if !ghErr.MayHaveSucceeded {
			t.Error("MayHaveSucceeded = false, want true")
		}
		if got := len(rec.matching(http.MethodPatch, refPath)); got != 3 {
			t.Errorf("PATCH requests = %d, want 3", got)
		}
		if got := len(rec.matching(http.MethodGet, headPath)); got != 1 {
			t.Errorf("GET requests = %d, want 1", got)
		}
	})

	t.Run("other statuses follow error mapping", func(t *testing.T) {
		cases := []struct {
			name       string
			status     int
			retryAfter string
			body       string
			want       Kind
			wantWait   time.Duration
		}{
			{"401 auth", http.StatusUnauthorized, "", `{"message":"Bad credentials"}`, Auth, 0},
			{"403 auth", http.StatusForbidden, "", `{"message":"Forbidden"}`, Auth, 0},
			{"404 not found", http.StatusNotFound, "", `{"message":"Not Found"}`, NotFound, 0},
			{"422 generic", http.StatusUnprocessableEntity, "", `{"message":"Validation Failed"}`, GitHub, 0},
			{"429 rate limited", http.StatusTooManyRequests, "5", `{"message":"API rate limit exceeded"}`, RateLimited, 5 * time.Second},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				var rec refsTestRecorder
				h := newRefsTestHarness(t, func(w http.ResponseWriter, r *http.Request) {
					rec.capture(r)
					if tc.retryAfter != "" {
						w.Header().Set("Retry-After", tc.retryAfter)
					}
					refsTestWriteJSON(w, tc.status, tc.body)
				}, nil)
				err := h.view.UpdateRef(context.Background(), branch, targetSHA)
				ghErr := refsTestError(t, err)
				if ghErr.Kind != tc.want || ghErr.Status != tc.status {
					t.Errorf("error = %+v, want kind %s status %d", ghErr, tc.want, tc.status)
				}
				if ghErr.RetryAfter != tc.wantWait {
					t.Errorf("RetryAfter = %v, want %v", ghErr.RetryAfter, tc.wantWait)
				}
				if ghErr.MayHaveSucceeded {
					t.Error("MayHaveSucceeded = true, want false")
				}
				if got := len(rec.matching(http.MethodPatch, refPath)); got != 1 {
					t.Errorf("PATCH requests = %d, want 1", got)
				}
				if got := len(rec.matching(http.MethodGet, headPath)); got != 0 {
					t.Errorf("GET requests = %d, want 0", got)
				}
			})
		}
	})
}

// TestRerunFailedJobs verifies the single POST, success response, unknown-outcome
// MayHaveSucceeded flag and 4xx/429 error mapping without resends.
func TestRerunFailedJobs(t *testing.T) {
	const runID int64 = 98765
	path := "/repos/owner/repo/actions/runs/98765/rerun-failed-jobs"

	t.Run("2xx returns rerun and sends one POST", func(t *testing.T) {
		for _, status := range []int{http.StatusAccepted, http.StatusNoContent} {
			t.Run(http.StatusText(status), func(t *testing.T) {
				var rec refsTestRecorder
				h := newRefsTestHarness(t, func(w http.ResponseWriter, r *http.Request) {
					rec.capture(r)
					if status == http.StatusNoContent {
						w.WriteHeader(status)
						return
					}
					refsTestWriteJSON(w, status, `{"ok":true}`)
				}, nil)
				rerun, err := h.view.RerunFailedJobs(context.Background(), runID)
				if err != nil {
					t.Fatalf("RerunFailedJobs() error = %v, want nil", err)
				}
				if rerun != (Rerun{RunID: runID}) {
					t.Errorf("Rerun = %+v, want RunID %d", rerun, runID)
				}
				reqs := rec.all()
				if len(reqs) != 1 {
					t.Fatalf("requests = %d, want 1", len(reqs))
				}
				if reqs[0].method != http.MethodPost || reqs[0].path != path {
					t.Errorf("request = %s %s, want POST %s", reqs[0].method, reqs[0].path, path)
				}
				if reqs[0].body != "" {
					t.Errorf("body = %q, want empty", reqs[0].body)
				}
			})
		}
	})

	t.Run("network error reports unknown outcome without resend", func(t *testing.T) {
		var rec refsTestRecorder
		h := newRefsTestHarness(t, func(w http.ResponseWriter, r *http.Request) {
			rec.capture(r)
			refsTestHijackClose(t, w)
		}, nil)
		_, err := h.view.RerunFailedJobs(context.Background(), runID)
		ghErr := refsTestError(t, err)
		if ghErr.Kind != GitHub || ghErr.Status != 0 || !ghErr.MayHaveSucceeded {
			t.Errorf("error = %+v, want github-error status 0 may-have-succeeded", ghErr)
		}
		if got := len(rec.matching(http.MethodPost, path)); got != 1 {
			t.Errorf("POST requests = %d, want 1", got)
		}
	})

	t.Run("500 reports unknown outcome without resend", func(t *testing.T) {
		var rec refsTestRecorder
		h := newRefsTestHarness(t, func(w http.ResponseWriter, r *http.Request) {
			rec.capture(r)
			refsTestWriteJSON(w, http.StatusInternalServerError, `{"message":"Server Error"}`)
		}, nil)
		_, err := h.view.RerunFailedJobs(context.Background(), runID)
		ghErr := refsTestError(t, err)
		if ghErr.Kind != GitHub || ghErr.Status != http.StatusInternalServerError || !ghErr.MayHaveSucceeded {
			t.Errorf("error = %+v, want github-error status 500 may-have-succeeded", ghErr)
		}
		if got := len(rec.matching(http.MethodPost, path)); got != 1 {
			t.Errorf("POST requests = %d, want 1", got)
		}
	})

	t.Run("500 after side effect applies once and reports unknown", func(t *testing.T) {
		var rec refsTestRecorder
		var effects atomic.Int32
		h := newRefsTestHarness(t, func(w http.ResponseWriter, r *http.Request) {
			rec.capture(r)
			effects.Add(1)
			refsTestWriteJSON(w, http.StatusInternalServerError, `{"message":"Server Error"}`)
		}, nil)
		_, err := h.view.RerunFailedJobs(context.Background(), runID)
		ghErr := refsTestError(t, err)
		if ghErr.Kind != GitHub || ghErr.Status != http.StatusInternalServerError || !ghErr.MayHaveSucceeded {
			t.Errorf("error = %+v, want github-error status 500 may-have-succeeded", ghErr)
		}
		if got := effects.Load(); got != 1 {
			t.Errorf("side effects = %d, want 1", got)
		}
		if got := len(rec.matching(http.MethodPost, path)); got != 1 {
			t.Errorf("POST requests = %d, want 1", got)
		}
	})

	t.Run("truncated response reports unknown outcome with status", func(t *testing.T) {
		var rec refsTestRecorder
		h := newRefsTestHarness(t, func(w http.ResponseWriter, r *http.Request) {
			rec.capture(r)
			hijacker, ok := w.(http.Hijacker)
			if !ok {
				t.Error("response writer does not implement http.Hijacker")
				return
			}
			conn, buf, err := hijacker.Hijack()
			if err != nil {
				t.Errorf("hijack: %v", err)
				return
			}
			_, _ = buf.WriteString("HTTP/1.1 202 Accepted\r\nContent-Type: application/json\r\nContent-Length: 100\r\n\r\n{\"ok\"")
			_ = buf.Flush()
			_ = conn.Close()
		}, nil)
		_, err := h.view.RerunFailedJobs(context.Background(), runID)
		ghErr := refsTestError(t, err)
		if ghErr.Kind != GitHub || ghErr.Status != http.StatusAccepted || !ghErr.MayHaveSucceeded {
			t.Errorf("error = %+v, want github-error status 202 may-have-succeeded", ghErr)
		}
		if got := len(rec.matching(http.MethodPost, path)); got != 1 {
			t.Errorf("POST requests = %d, want 1", got)
		}
	})

	t.Run("timeout reports unknown outcome without resend", func(t *testing.T) {
		var requests atomic.Int32
		h := newRefsTestHarness(t, func(w http.ResponseWriter, r *http.Request) {
			t.Error("server request reached, want intercepted timeout")
		}, func(cfg *Config) {
			cfg.RequestTimeout = 5 * time.Second
			cfg.HTTPClient = &http.Client{Transport: pipeTestRoundTripper(func(req *http.Request) (*http.Response, error) {
				requests.Add(1)
				if req.Method != http.MethodPost || req.URL.Path != path {
					t.Errorf("request = %s %s, want POST %s", req.Method, req.URL.Path, path)
				}
				if _, ok := req.Context().Deadline(); !ok {
					t.Error("request context has no deadline")
				}
				return nil, pipeTestTimeoutError{}
			})}
		})
		_, err := h.view.RerunFailedJobs(context.Background(), runID)
		ghErr := refsTestError(t, err)
		if ghErr.Kind != GitHub || ghErr.Status != 0 || !ghErr.MayHaveSucceeded {
			t.Errorf("error = %+v, want github-error status 0 may-have-succeeded", ghErr)
		}
		if got := requests.Load(); got != 1 {
			t.Errorf("POST requests = %d, want 1", got)
		}
	})

	t.Run("4xx and 429 map errors without may have succeeded or retry", func(t *testing.T) {
		cases := []struct {
			name       string
			status     int
			retryAfter string
			body       string
			want       Kind
			wantWait   time.Duration
		}{
			{"404 not found", http.StatusNotFound, "", `{"message":"Not Found"}`, NotFound, 0},
			{"403 auth", http.StatusForbidden, "", `{"message":"Resource not accessible by integration"}`, Auth, 0},
			{"403 branch protected", http.StatusForbidden, "", `{"message":"Forbidden","errors":[{"resource":"ProtectedBranch","code":"protected"}]}`, BranchProtected, 0},
			{"422 validation", http.StatusUnprocessableEntity, "", `{"message":"Validation Failed"}`, GitHub, 0},
			{"422 branch protected", http.StatusUnprocessableEntity, "", `{"message":"Validation Failed","errors":[{"resource":"ProtectedBranch","code":"protected"}]}`, BranchProtected, 0},
			{"429 rate limited", http.StatusTooManyRequests, "7", `{"message":"API rate limit exceeded"}`, RateLimited, 7 * time.Second},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				var rec refsTestRecorder
				h := newRefsTestHarness(t, func(w http.ResponseWriter, r *http.Request) {
					rec.capture(r)
					if tc.retryAfter != "" {
						w.Header().Set("Retry-After", tc.retryAfter)
					}
					refsTestWriteJSON(w, tc.status, tc.body)
				}, nil)
				_, err := h.view.RerunFailedJobs(context.Background(), runID)
				ghErr := refsTestError(t, err)
				if ghErr.Kind != tc.want || ghErr.Status != tc.status {
					t.Errorf("error = %+v, want kind %s status %d", ghErr, tc.want, tc.status)
				}
				if ghErr.MayHaveSucceeded {
					t.Error("MayHaveSucceeded = true, want false")
				}
				if ghErr.RetryAfter != tc.wantWait {
					t.Errorf("RetryAfter = %v, want %v", ghErr.RetryAfter, tc.wantWait)
				}
				if got := len(rec.matching(http.MethodPost, path)); got != 1 {
					t.Errorf("POST requests = %d, want 1", got)
				}
			})
		}
	})
}

// TestCancelRun verifies success on 2xx/404/409, retry on network and 5xx
// failures, three-attempt exhaustion and non-retried 4xx/429 classifications.
func TestCancelRun(t *testing.T) {
	const runID int64 = 42
	path := "/repos/owner/repo/actions/runs/42/cancel"

	t.Run("202 204 404 and 409 succeed", func(t *testing.T) {
		cases := []struct {
			name   string
			status int
		}{
			{"202 accepted", http.StatusAccepted},
			{"204 no content", http.StatusNoContent},
			{"404 not found", http.StatusNotFound},
			{"409 conflict", http.StatusConflict},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				var rec refsTestRecorder
				h := newRefsTestHarness(t, func(w http.ResponseWriter, r *http.Request) {
					rec.capture(r)
					if tc.status == http.StatusNoContent {
						w.WriteHeader(tc.status)
						return
					}
					refsTestWriteJSON(w, tc.status, `{"message":"ok"}`)
				}, nil)
				if err := h.view.CancelRun(context.Background(), runID); err != nil {
					t.Fatalf("CancelRun() error = %v, want nil", err)
				}
				reqs := rec.all()
				if len(reqs) != 1 {
					t.Fatalf("requests = %d, want 1", len(reqs))
				}
				if reqs[0].method != http.MethodPost || reqs[0].path != path {
					t.Errorf("request = %s %s, want POST %s", reqs[0].method, reqs[0].path, path)
				}
			})
		}
	})

	t.Run("500 is retried then succeeds", func(t *testing.T) {
		var rec refsTestRecorder
		var attempts atomic.Int32
		h := newRefsTestHarness(t, func(w http.ResponseWriter, r *http.Request) {
			rec.capture(r)
			if attempts.Add(1) == 1 {
				refsTestWriteJSON(w, http.StatusInternalServerError, `{"message":"Server Error"}`)
				return
			}
			refsTestWriteJSON(w, http.StatusAccepted, `{"message":"ok"}`)
		}, nil)
		if err := h.view.CancelRun(context.Background(), runID); err != nil {
			t.Fatalf("CancelRun() error = %v, want nil", err)
		}
		if got := len(rec.matching(http.MethodPost, path)); got != 2 {
			t.Fatalf("POST requests = %d, want 2", got)
		}
	})

	t.Run("three 5xx failures return github error", func(t *testing.T) {
		var rec refsTestRecorder
		h := newRefsTestHarness(t, func(w http.ResponseWriter, r *http.Request) {
			rec.capture(r)
			refsTestWriteJSON(w, http.StatusInternalServerError, `{"message":"Server Error"}`)
		}, nil)
		err := h.view.CancelRun(context.Background(), runID)
		ghErr := refsTestError(t, err)
		if ghErr.Kind != GitHub || ghErr.Status != http.StatusInternalServerError {
			t.Errorf("error = %+v, want github-error with 500", ghErr)
		}
		if ghErr.MayHaveSucceeded {
			t.Error("MayHaveSucceeded = true, want false")
		}
		if got := len(rec.matching(http.MethodPost, path)); got != 3 {
			t.Errorf("POST requests = %d, want 3", got)
		}
	})

	t.Run("network error is retried then succeeds", func(t *testing.T) {
		var rec refsTestRecorder
		var attempts atomic.Int32
		h := newRefsTestHarness(t, func(w http.ResponseWriter, r *http.Request) {
			rec.capture(r)
			if attempts.Add(1) == 1 {
				refsTestHijackClose(t, w)
				return
			}
			refsTestWriteJSON(w, http.StatusAccepted, `{"message":"ok"}`)
		}, nil)
		if err := h.view.CancelRun(context.Background(), runID); err != nil {
			t.Fatalf("CancelRun() error = %v, want nil", err)
		}
		if got := len(rec.matching(http.MethodPost, path)); got != 2 {
			t.Fatalf("POST requests = %d, want 2", got)
		}
	})

	t.Run("three network errors return github error", func(t *testing.T) {
		var rec refsTestRecorder
		h := newRefsTestHarness(t, func(w http.ResponseWriter, r *http.Request) {
			rec.capture(r)
			refsTestHijackClose(t, w)
		}, nil)
		err := h.view.CancelRun(context.Background(), runID)
		ghErr := refsTestError(t, err)
		if ghErr.Kind != GitHub || ghErr.Status != 0 {
			t.Errorf("error = %+v, want github-error with status 0", ghErr)
		}
		if ghErr.MayHaveSucceeded {
			t.Error("MayHaveSucceeded = true, want false")
		}
		if got := len(rec.matching(http.MethodPost, path)); got != 3 {
			t.Errorf("POST requests = %d, want 3", got)
		}
	})

	t.Run("403 and other 4xx are classified without retry", func(t *testing.T) {
		cases := []struct {
			name       string
			status     int
			retryAfter string
			body       string
			want       Kind
			wantWait   time.Duration
		}{
			{"401 auth", http.StatusUnauthorized, "", `{"message":"Bad credentials"}`, Auth, 0},
			{"403 auth", http.StatusForbidden, "", `{"message":"Forbidden"}`, Auth, 0},
			{"403 branch protected", http.StatusForbidden, "", `{"message":"Forbidden","errors":[{"resource":"RepositoryRule","code":"rule_violation"}]}`, BranchProtected, 0},
			{"400 bad request", http.StatusBadRequest, "", `{"message":"Bad Request"}`, GitHub, 0},
			{"422 validation", http.StatusUnprocessableEntity, "", `{"message":"Validation Failed"}`, GitHub, 0},
			{"429 rate limited", http.StatusTooManyRequests, "5", `{"message":"API rate limit exceeded"}`, RateLimited, 5 * time.Second},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				var rec refsTestRecorder
				h := newRefsTestHarness(t, func(w http.ResponseWriter, r *http.Request) {
					rec.capture(r)
					if tc.retryAfter != "" {
						w.Header().Set("Retry-After", tc.retryAfter)
					}
					refsTestWriteJSON(w, tc.status, tc.body)
				}, nil)
				err := h.view.CancelRun(context.Background(), runID)
				ghErr := refsTestError(t, err)
				if ghErr.Kind != tc.want || ghErr.Status != tc.status {
					t.Errorf("error = %+v, want kind %s status %d", ghErr, tc.want, tc.status)
				}
				if ghErr.MayHaveSucceeded {
					t.Error("MayHaveSucceeded = true, want false")
				}
				if ghErr.RetryAfter != tc.wantWait {
					t.Errorf("RetryAfter = %v, want %v", ghErr.RetryAfter, tc.wantWait)
				}
				if got := len(rec.matching(http.MethodPost, path)); got != 1 {
					t.Errorf("POST requests = %d, want 1", got)
				}
			})
		}
	})
}

// TestUpdateRefEscapesBranchPath checks UpdateRef and its conflict head read escape branch path segments.
func TestUpdateRefEscapesBranchPath(t *testing.T) {
	const (
		branch    = "feature/a#b%c?d/e f"
		targetSHA = "1111111111111111111111111111111111111111"
		wantPath  = "/repos/owner/repo/git/refs/heads/feature/a%23b%25c%3Fd/e%20f"
		headPath  = "/repos/owner/repo/git/ref/heads/feature/a%23b%25c%3Fd/e%20f"
	)
	var (
		mu       sync.Mutex
		seen     []refsTestRequest
		escaped  []string
		rawQuery []string
	)
	h := newRefsTestHarness(t, func(w http.ResponseWriter, r *http.Request) {
		recorded := refsTestRequest{
			method: r.Method,
			path:   r.URL.EscapedPath(),
			header: r.Header.Clone(),
		}
		mu.Lock()
		seen = append(seen, recorded)
		escaped = append(escaped, r.URL.EscapedPath())
		rawQuery = append(rawQuery, r.URL.RawQuery)
		mu.Unlock()
		if r.Method == http.MethodPatch {
			refsTestWriteJSON(w, http.StatusUnprocessableEntity, `{"message":"Update is not a fast forward"}`)
			return
		}
		refsTestWriteJSON(w, http.StatusOK, `{"object":{"sha":"`+targetSHA+`"}}`)
	}, nil)
	if err := h.view.UpdateRef(context.Background(), branch, targetSHA); err != nil {
		t.Fatalf("UpdateRef() error = %v, want nil", err)
	}
	mu.Lock()
	gotSeen := append([]refsTestRequest(nil), seen...)
	gotEscaped := append([]string(nil), escaped...)
	gotQuery := append([]string(nil), rawQuery...)
	mu.Unlock()
	if len(gotSeen) != 2 {
		t.Fatalf("requests = %d, want PATCH and GET", len(gotSeen))
	}
	if gotSeen[0].method != http.MethodPatch || gotSeen[1].method != http.MethodGet {
		t.Fatalf("methods = %s, %s, want PATCH, GET", gotSeen[0].method, gotSeen[1].method)
	}
	wantEscaped := []string{wantPath, headPath}
	for i := range wantEscaped {
		if gotEscaped[i] != wantEscaped[i] {
			t.Fatalf("escaped path[%d] = %q, want %q", i, gotEscaped[i], wantEscaped[i])
		}
		if gotQuery[i] != "" {
			t.Fatalf("request %d query = %q, want empty", i+1, gotQuery[i])
		}
	}
}

// TestWriteRefsTokenRedaction checks UpdateRef, RerunFailedJobs, and CancelRun errors and CurrentHead redact tokens.
func TestWriteRefsTokenRedaction(t *testing.T) {
	const (
		token     = "secret-token"
		targetSHA = "1111111111111111111111111111111111111111"
	)
	assertRedacted := func(t *testing.T, err error, wantKind Kind, wantStatus int) *Error {
		t.Helper()
		if err == nil {
			t.Fatal("error = nil, want *Error")
		}
		var ghErr *Error
		if !errors.As(err, &ghErr) {
			t.Fatalf("error %T = %v, want *Error", err, err)
		}
		if ghErr.Kind != wantKind || ghErr.Status != wantStatus {
			t.Fatalf("error = %+v, want kind %q status %d", ghErr, wantKind, wantStatus)
		}
		if strings.Contains(err.Error(), token) || strings.Contains(ghErr.Message, token) || strings.Contains(ghErr.CurrentHead, token) {
			t.Fatalf("error %+v leaks token", ghErr)
		}
		return ghErr
	}

	t.Run("UpdateRef non-fast-forward body and CurrentHead token", func(t *testing.T) {
		h := newRefsTestHarness(t, func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodPatch {
				refsTestWriteJSON(w, http.StatusUnprocessableEntity, `{"message":"Update is not a fast forward secret-token"}`)
				return
			}
			refsTestWriteJSON(w, http.StatusOK, `{"object":{"sha":"secret-token"}}`)
		}, nil)
		err := h.view.UpdateRef(context.Background(), "main", targetSHA)
		ghErr := assertRedacted(t, err, Conflict, http.StatusUnprocessableEntity)
		if ghErr.CurrentHead == "" {
			t.Fatal("CurrentHead = empty, want redacted head")
		}
	})

	t.Run("UpdateRef protected body token", func(t *testing.T) {
		h := newRefsTestHarness(t, func(w http.ResponseWriter, r *http.Request) {
			refsTestWriteJSON(w, http.StatusUnprocessableEntity, `{"message":"Validation Failed secret-token","errors":[{"resource":"ProtectedBranch","code":"protected"}]}`)
		}, nil)
		err := h.view.UpdateRef(context.Background(), "main", targetSHA)
		assertRedacted(t, err, BranchProtected, http.StatusUnprocessableEntity)
	})

	t.Run("RerunFailedJobs error body", func(t *testing.T) {
		h := newRefsTestHarness(t, func(w http.ResponseWriter, r *http.Request) {
			refsTestWriteJSON(w, http.StatusUnprocessableEntity, `{"message":"Validation Failed secret-token"}`)
		}, nil)
		_, err := h.view.RerunFailedJobs(context.Background(), 1)
		assertRedacted(t, err, GitHub, http.StatusUnprocessableEntity)
	})

	t.Run("RerunFailedJobs unknown 5xx body", func(t *testing.T) {
		h := newRefsTestHarness(t, func(w http.ResponseWriter, r *http.Request) {
			refsTestWriteJSON(w, http.StatusInternalServerError, `{"message":"Server Error secret-token"}`)
		}, nil)
		_, err := h.view.RerunFailedJobs(context.Background(), 1)
		ghErr := assertRedacted(t, err, GitHub, http.StatusInternalServerError)
		if !ghErr.MayHaveSucceeded {
			t.Fatal("MayHaveSucceeded = false, want true")
		}
	})

	t.Run("CancelRun error body", func(t *testing.T) {
		h := newRefsTestHarness(t, func(w http.ResponseWriter, r *http.Request) {
			refsTestWriteJSON(w, http.StatusForbidden, `{"message":"forbidden secret-token"}`)
		}, nil)
		err := h.view.CancelRun(context.Background(), 1)
		assertRedacted(t, err, Auth, http.StatusForbidden)
	})
}
