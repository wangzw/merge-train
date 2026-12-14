package github

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type writeChecksTestClock struct {
	mu  sync.Mutex
	now time.Time
}

func newWriteChecksTestClock() *writeChecksTestClock {
	return &writeChecksTestClock{now: time.Unix(1700000000, 0)}
}

func (c *writeChecksTestClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *writeChecksTestClock) Advance(d time.Duration) {
	c.mu.Lock()
	c.now = c.now.Add(d)
	c.mu.Unlock()
}

type writeChecksTestAfter struct {
	clock *writeChecksTestClock
}

func (a *writeChecksTestAfter) After(d time.Duration) <-chan time.Time {
	a.clock.Advance(d)
	ch := make(chan time.Time, 1)
	ch <- a.clock.Now()
	return ch
}

type writeChecksTestHarness struct {
	client Client
}

func newWriteChecksTestHarness(t *testing.T, handler http.HandlerFunc, mutate func(*Config)) *writeChecksTestHarness {
	t.Helper()
	server := httptest.NewServer(handler)
	t.Cleanup(server.Close)
	clock := newWriteChecksTestClock()
	after := &writeChecksTestAfter{clock: clock}
	cfg := Config{
		Owner:   "owner",
		Repo:    "repo",
		BaseURL: server.URL,
		Token:   "secret-token",
		Now:     clock.Now,
		After:   after.After,
	}
	if mutate != nil {
		mutate(&cfg)
	}
	f, err := New(cfg)
	if err != nil {
		t.Fatalf("New() error = %v, want nil", err)
	}
	return &writeChecksTestHarness{client: f.View("main")}
}

type writeChecksTestRequest struct {
	method string
	path   string
	query  url.Values
	header http.Header
	body   string
}

type writeChecksTestRecorder struct {
	mu       sync.Mutex
	requests []writeChecksTestRequest
}

func (r *writeChecksTestRecorder) capture(req *http.Request) writeChecksTestRequest {
	body, _ := io.ReadAll(req.Body)
	seen := writeChecksTestRequest{
		method: req.Method,
		path:   req.URL.Path,
		query:  req.URL.Query(),
		header: req.Header.Clone(),
		body:   string(body),
	}
	r.mu.Lock()
	r.requests = append(r.requests, seen)
	r.mu.Unlock()
	return seen
}

func (r *writeChecksTestRecorder) all() []writeChecksTestRequest {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]writeChecksTestRequest(nil), r.requests...)
}

func (r *writeChecksTestRecorder) countMethod(method string) int {
	r.mu.Lock()
	defer r.mu.Unlock()
	count := 0
	for _, req := range r.requests {
		if req.method == method {
			count++
		}
	}
	return count
}

func writeChecksTestJSON(w http.ResponseWriter, status int, body string) {
	if body != "" {
		w.Header().Set("Content-Type", "application/json")
	}
	w.WriteHeader(status)
	if body != "" {
		_, _ = io.WriteString(w, body)
	}
}

type writeChecksTestRoundTripper func(*http.Request) (*http.Response, error)

func (f writeChecksTestRoundTripper) RoundTrip(req *http.Request) (*http.Response, error) {
	return f(req)
}

type writeChecksTestErrorReader struct{}

func (writeChecksTestErrorReader) Read([]byte) (int, error) {
	return 0, errors.New("response body read failed")
}

func (writeChecksTestErrorReader) Close() error {
	return nil
}

func writeChecksTestAssertBaseRequest(t *testing.T, req writeChecksTestRequest, method, path string) {
	t.Helper()
	if req.method != method {
		t.Errorf("request method = %q, want %q", req.method, method)
	}
	if req.path != path {
		t.Errorf("request path = %q, want %q", req.path, path)
	}
	if got := req.header.Get("If-None-Match"); got != "" {
		t.Errorf("If-None-Match = %q, want empty", got)
	}
}

const writeChecksTestMatchingPR = `{
	"number": 7,
	"html_url": "https://example.test/pr/7",
	"state": "open",
	"head": {"sha": "head-sha-1", "ref": "train/main/seg-1"},
	"base": {"ref": "main"}
}`

// TestEnsureCheckRequestExistingMatch checks that a matching open pull request is returned without a POST.
func TestEnsureCheckRequestExistingMatch(t *testing.T) {
	req := CheckRequest{
		HeadBranch: "train/main/seg-1",
		BaseBranch: "main",
		Title:      "check train/main/seg-1",
		Body:       "body",
		HeadSHA:    "head-sha-1",
	}
	rec := &writeChecksTestRecorder{}
	handler := func(w http.ResponseWriter, r *http.Request) {
		rec.capture(r)
		if r.Method != http.MethodGet {
			writeChecksTestJSON(w, http.StatusInternalServerError, `{"message":"unexpected method"}`)
			return
		}
		writeChecksTestJSON(w, http.StatusOK, `[
			{
				"number": 3,
				"html_url": "https://example.test/pr/3",
				"state": "closed",
				"head": {"sha": "closed-sha", "ref": "train/main/seg-1"},
				"base": {"ref": "main"}
			},
			`+writeChecksTestMatchingPR+`
		]`)
	}
	h := newWriteChecksTestHarness(t, handler, nil)
	ref, err := h.client.EnsureCheckRequest(context.Background(), req)
	if err != nil {
		t.Fatalf("EnsureCheckRequest() error = %v, want nil", err)
	}
	want := CheckRequestRef{Number: 7, URL: "https://example.test/pr/7", HeadSHA: "head-sha-1"}
	if ref != want {
		t.Fatalf("EnsureCheckRequest() ref = %#v, want %#v", ref, want)
	}
	requests := rec.all()
	if len(requests) != 1 {
		t.Fatalf("requests = %d (%v), want 1 GET", len(requests), requests)
	}
	writeChecksTestAssertBaseRequest(t, requests[0], http.MethodGet, "/repos/owner/repo/pulls")
	if got := requests[0].query.Get("state"); got != "open" {
		t.Errorf("query state = %q, want open", got)
	}
	if got := requests[0].query.Get("head"); got != "owner:train/main/seg-1" {
		t.Errorf("query head = %q, want owner:train/main/seg-1", got)
	}
	if got := requests[0].query.Get("per_page"); got != "100" {
		t.Errorf("query per_page = %q, want 100", got)
	}
	if got := rec.countMethod(http.MethodPost); got != 0 {
		t.Errorf("POST requests = %d, want 0", got)
	}
}

// TestEnsureCheckRequestPaginationAndBasePreference checks that all pages are read and a base-matching pull request is preferred.
func TestEnsureCheckRequestPaginationAndBasePreference(t *testing.T) {
	req := CheckRequest{
		HeadBranch: "train/main/seg-2",
		BaseBranch: "main",
		Title:      "check train/main/seg-2",
		Body:       "body",
		HeadSHA:    "head-sha-2",
	}
	rec := &writeChecksTestRecorder{}
	handler := func(w http.ResponseWriter, r *http.Request) {
		seen := rec.capture(r)
		if seen.method != http.MethodGet {
			writeChecksTestJSON(w, http.StatusInternalServerError, `{"message":"unexpected method"}`)
			return
		}
		if seen.query.Get("page") == "2" {
			writeChecksTestJSON(w, http.StatusOK, `[
				{
					"number": 2,
					"html_url": "https://example.test/pr/2",
					"state": "open",
					"head": {"sha": "head-sha-2", "ref": "train/main/seg-2"},
					"base": {"ref": "main"}
				}
			]`)
			return
		}
		w.Header().Set("Link", `</repos/owner/repo/pulls?page=2&state=open&head=owner%3Atrain%2Fmain%2Fseg-2>; rel="next"`)
		writeChecksTestJSON(w, http.StatusOK, `[
			{
				"number": 1,
				"html_url": "https://example.test/pr/1",
				"state": "open",
				"head": {"sha": "other-sha", "ref": "train/main/seg-2"},
				"base": {"ref": "develop"}
			}
		]`)
	}
	h := newWriteChecksTestHarness(t, handler, nil)
	ref, err := h.client.EnsureCheckRequest(context.Background(), req)
	if err != nil {
		t.Fatalf("EnsureCheckRequest() error = %v, want nil", err)
	}
	want := CheckRequestRef{Number: 2, URL: "https://example.test/pr/2", HeadSHA: "head-sha-2"}
	if ref != want {
		t.Fatalf("EnsureCheckRequest() ref = %#v, want %#v", ref, want)
	}
	requests := rec.all()
	if len(requests) != 2 {
		t.Fatalf("requests = %d, want 2 GET pages", len(requests))
	}
	writeChecksTestAssertBaseRequest(t, requests[0], http.MethodGet, "/repos/owner/repo/pulls")
	if got := requests[0].query.Get("head"); got != "owner:train/main/seg-2" {
		t.Errorf("first page head = %q, want owner:train/main/seg-2", got)
	}
	if got := requests[0].query.Get("per_page"); got != "100" {
		t.Errorf("first page per_page = %q, want 100", got)
	}
	writeChecksTestAssertBaseRequest(t, requests[1], http.MethodGet, "/repos/owner/repo/pulls")
	if got := requests[1].query.Get("page"); got != "2" {
		t.Errorf("second page page = %q, want 2", got)
	}
	if got := requests[1].query.Get("per_page"); got != "100" {
		t.Errorf("second page per_page = %q, want 100", got)
	}
	if got := rec.countMethod(http.MethodPost); got != 0 {
		t.Errorf("POST requests = %d, want 0", got)
	}
}

// TestEnsureCheckRequestExistingMismatch checks that an existing pull request with a wrong head or base yields conflict with CurrentHead.
func TestEnsureCheckRequestExistingMismatch(t *testing.T) {
	cases := []struct {
		name     string
		body     string
		wantHead string
	}{
		{
			name: "head mismatch",
			body: `[
				{
					"number": 9,
					"html_url": "https://example.test/pr/9",
					"state": "open",
					"head": {"sha": "stale-head", "ref": "train/main/seg-1"},
					"base": {"ref": "main"}
				}
			]`,
			wantHead: "stale-head",
		},
		{
			name: "base mismatch",
			body: `[
				{
					"number": 10,
					"html_url": "https://example.test/pr/10",
					"state": "open",
					"head": {"sha": "head-sha-1", "ref": "train/main/seg-1"},
					"base": {"ref": "develop"}
				}
			]`,
			wantHead: "head-sha-1",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			req := CheckRequest{
				HeadBranch: "train/main/seg-1",
				BaseBranch: "main",
				Title:      "check",
				Body:       "body",
				HeadSHA:    "head-sha-1",
			}
			rec := &writeChecksTestRecorder{}
			handler := func(w http.ResponseWriter, r *http.Request) {
				rec.capture(r)
				if r.Method == http.MethodGet {
					writeChecksTestJSON(w, http.StatusOK, tc.body)
					return
				}
				writeChecksTestJSON(w, http.StatusInternalServerError, `{"message":"unexpected method"}`)
			}
			h := newWriteChecksTestHarness(t, handler, nil)
			_, err := h.client.EnsureCheckRequest(context.Background(), req)
			if err == nil {
				t.Fatalf("EnsureCheckRequest() error = nil, want conflict")
			}
			kind, ok := KindOf(err)
			if !ok || kind != Conflict {
				t.Fatalf("KindOf(err) = (%q, %v), want (%q, true); err = %v", kind, ok, Conflict, err)
			}
			var apiErr *Error
			if !errors.As(err, &apiErr) {
				t.Fatalf("errors.As(%v, *Error) = false, want true", err)
			}
			if apiErr.CurrentHead != tc.wantHead {
				t.Errorf("CurrentHead = %q, want %q", apiErr.CurrentHead, tc.wantHead)
			}
			if apiErr.MayHaveSucceeded {
				t.Errorf("MayHaveSucceeded = true, want false")
			}
			requests := rec.all()
			if len(requests) != 1 {
				t.Fatalf("requests = %d, want 1 GET", len(requests))
			}
			if got := rec.countMethod(http.MethodPost); got != 0 {
				t.Errorf("POST requests = %d, want 0", got)
			}
		})
	}
}

// TestEnsureCheckRequestCreateSuccess checks that a created pull request is returned and the request body is sent.
func TestEnsureCheckRequestCreateSuccess(t *testing.T) {
	req := CheckRequest{
		HeadBranch: "train/main/seg-1",
		BaseBranch: "main",
		Title:      "check train/main/seg-1",
		Body:       "check body",
		HeadSHA:    "head-sha-1",
	}
	rec := &writeChecksTestRecorder{}
	handler := func(w http.ResponseWriter, r *http.Request) {
		rec.capture(r)
		switch r.Method {
		case http.MethodGet:
			writeChecksTestJSON(w, http.StatusOK, `[]`)
		case http.MethodPost:
			writeChecksTestJSON(w, http.StatusCreated, `{
				"number": 44,
				"html_url": "https://example.test/pr/44",
				"state": "open",
				"head": {"sha": "head-sha-1", "ref": "train/main/seg-1"},
				"base": {"ref": "main"}
			}`)
		default:
			writeChecksTestJSON(w, http.StatusMethodNotAllowed, `{"message":"unexpected method"}`)
		}
	}
	h := newWriteChecksTestHarness(t, handler, nil)
	ref, err := h.client.EnsureCheckRequest(context.Background(), req)
	if err != nil {
		t.Fatalf("EnsureCheckRequest() error = %v, want nil", err)
	}
	want := CheckRequestRef{Number: 44, URL: "https://example.test/pr/44", HeadSHA: "head-sha-1"}
	if ref != want {
		t.Fatalf("EnsureCheckRequest() ref = %#v, want %#v", ref, want)
	}
	requests := rec.all()
	if len(requests) != 2 {
		t.Fatalf("requests = %d, want GET then POST", len(requests))
	}
	writeChecksTestAssertBaseRequest(t, requests[0], http.MethodGet, "/repos/owner/repo/pulls")
	if got := requests[0].query.Get("state"); got != "open" {
		t.Errorf("GET state = %q, want open", got)
	}
	if got := requests[0].query.Get("head"); got != "owner:train/main/seg-1" {
		t.Errorf("GET head = %q, want owner:train/main/seg-1", got)
	}
	postReq := requests[1]
	writeChecksTestAssertBaseRequest(t, postReq, http.MethodPost, "/repos/owner/repo/pulls")
	if len(postReq.query) != 0 {
		t.Errorf("POST query = %v, want empty", postReq.query)
	}
	if got := postReq.header.Get("Content-Type"); got != "application/json" {
		t.Errorf("POST Content-Type = %q, want application/json", got)
	}
	var payload struct {
		Title string `json:"title"`
		Head  string `json:"head"`
		Base  string `json:"base"`
		Body  string `json:"body"`
	}
	if err := json.Unmarshal([]byte(postReq.body), &payload); err != nil {
		t.Fatalf("POST body %q is not JSON: %v", postReq.body, err)
	}
	if payload.Title != req.Title || payload.Head != req.HeadBranch || payload.Base != req.BaseBranch || payload.Body != req.Body {
		t.Errorf("POST payload = %#v, want title=%q head=%q base=%q body=%q",
			payload, req.Title, req.HeadBranch, req.BaseBranch, req.Body)
	}
}

// TestEnsureCheckRequestCreateHeadMismatch checks that a created pull request whose head SHA differs yields conflict.
func TestEnsureCheckRequestCreateHeadMismatch(t *testing.T) {
	req := CheckRequest{
		HeadBranch: "train/main/seg-1",
		BaseBranch: "main",
		Title:      "check",
		Body:       "body",
		HeadSHA:    "head-sha-1",
	}
	rec := &writeChecksTestRecorder{}
	handler := func(w http.ResponseWriter, r *http.Request) {
		rec.capture(r)
		switch r.Method {
		case http.MethodGet:
			writeChecksTestJSON(w, http.StatusOK, `[]`)
		case http.MethodPost:
			writeChecksTestJSON(w, http.StatusCreated, `{
				"number": 45,
				"html_url": "https://example.test/pr/45",
				"state": "open",
				"head": {"sha": "other-head", "ref": "train/main/seg-1"},
				"base": {"ref": "main"}
			}`)
		default:
			writeChecksTestJSON(w, http.StatusMethodNotAllowed, `{"message":"unexpected method"}`)
		}
	}
	h := newWriteChecksTestHarness(t, handler, nil)
	_, err := h.client.EnsureCheckRequest(context.Background(), req)
	if err == nil {
		t.Fatalf("EnsureCheckRequest() error = nil, want conflict")
	}
	kind, ok := KindOf(err)
	if !ok || kind != Conflict {
		t.Fatalf("KindOf(err) = (%q, %v), want (%q, true); err = %v", kind, ok, Conflict, err)
	}
	var apiErr *Error
	if !errors.As(err, &apiErr) {
		t.Fatalf("errors.As(%v, *Error) = false, want true", err)
	}
	if apiErr.CurrentHead != "other-head" {
		t.Errorf("CurrentHead = %q, want other-head", apiErr.CurrentHead)
	}
	requests := rec.all()
	if len(requests) != 2 {
		t.Fatalf("requests = %d, want GET then POST", len(requests))
	}
	if got := rec.countMethod(http.MethodPost); got != 1 {
		t.Errorf("POST requests = %d, want 1", got)
	}
}

// TestEnsureCheckRequestAlreadyExists checks that a 422 already-exists response requeries and returns the matching pull request or conflict.
func TestEnsureCheckRequestAlreadyExists(t *testing.T) {
	cases := []struct {
		name        string
		createBody  string
		recheckBody string
		wantErr     bool
		wantRef     CheckRequestRef
		wantHead    string
	}{
		{
			name: "recheck match",
			createBody: `{
				"message": "Validation Failed",
				"errors": [{
					"resource": "PullRequest",
					"code": "custom",
					"field": "head",
					"message": "A pull request already exists for owner:train/main/seg-1."
				}]
			}`,
			recheckBody: `[
				{
					"number": 12,
					"html_url": "https://example.test/pr/12",
					"state": "open",
					"head": {"sha": "head-sha-1", "ref": "train/main/seg-1"},
					"base": {"ref": "main"}
				}
			]`,
			wantRef: CheckRequestRef{Number: 12, URL: "https://example.test/pr/12", HeadSHA: "head-sha-1"},
		},
		{
			name:       "recheck head mismatch",
			createBody: `{"message":"A pull request already exists for owner:train/main/seg-1."}`,
			recheckBody: `[
				{
					"number": 13,
					"html_url": "https://example.test/pr/13",
					"state": "open",
					"head": {"sha": "stale-head", "ref": "train/main/seg-1"},
					"base": {"ref": "main"}
				}
			]`,
			wantErr:  true,
			wantHead: "stale-head",
		},
		{
			name: "recheck base mismatch",
			createBody: `{
				"message": "Validation Failed",
				"errors": [{"resource": "PullRequest", "code": "custom", "message": "Pull request already exists"}]
			}`,
			recheckBody: `[
				{
					"number": 14,
					"html_url": "https://example.test/pr/14",
					"state": "open",
					"head": {"sha": "head-sha-1", "ref": "train/main/seg-1"},
					"base": {"ref": "develop"}
				}
			]`,
			wantErr:  true,
			wantHead: "head-sha-1",
		},
		{
			name:        "recheck no open pull request",
			createBody:  `{"message":"Validation Failed","errors":[{"resource":"PullRequest","code":"custom","message":"A pull request already exists for owner:train/main/seg-1."}]}`,
			recheckBody: `[]`,
			wantErr:     true,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			req := CheckRequest{
				HeadBranch: "train/main/seg-1",
				BaseBranch: "main",
				Title:      "check",
				Body:       "body",
				HeadSHA:    "head-sha-1",
			}
			rec := &writeChecksTestRecorder{}
			var getCount atomic.Int32
			handler := func(w http.ResponseWriter, r *http.Request) {
				rec.capture(r)
				switch r.Method {
				case http.MethodGet:
					if getCount.Add(1) == 1 {
						writeChecksTestJSON(w, http.StatusOK, `[]`)
						return
					}
					writeChecksTestJSON(w, http.StatusOK, tc.recheckBody)
				case http.MethodPost:
					writeChecksTestJSON(w, http.StatusUnprocessableEntity, tc.createBody)
				default:
					writeChecksTestJSON(w, http.StatusMethodNotAllowed, `{"message":"unexpected method"}`)
				}
			}
			h := newWriteChecksTestHarness(t, handler, nil)
			ref, err := h.client.EnsureCheckRequest(context.Background(), req)
			if tc.wantErr {
				if err == nil {
					t.Fatalf("EnsureCheckRequest() error = nil, want conflict")
				}
				kind, ok := KindOf(err)
				if !ok || kind != Conflict {
					t.Fatalf("KindOf(err) = (%q, %v), want (%q, true); err = %v", kind, ok, Conflict, err)
				}
				var apiErr *Error
				if !errors.As(err, &apiErr) {
					t.Fatalf("errors.As(%v, *Error) = false, want true", err)
				}
				if apiErr.CurrentHead != tc.wantHead {
					t.Errorf("CurrentHead = %q, want %q", apiErr.CurrentHead, tc.wantHead)
				}
			} else {
				if err != nil {
					t.Fatalf("EnsureCheckRequest() error = %v, want nil", err)
				}
				if ref != tc.wantRef {
					t.Fatalf("EnsureCheckRequest() ref = %#v, want %#v", ref, tc.wantRef)
				}
			}
			if got := rec.countMethod(http.MethodGet); got != 2 {
				t.Errorf("GET requests = %d, want 2", got)
			}
			if got := rec.countMethod(http.MethodPost); got != 1 {
				t.Errorf("POST requests = %d, want 1", got)
			}
			requests := rec.all()
			if len(requests) != 3 || requests[0].method != http.MethodGet ||
				requests[1].method != http.MethodPost || requests[2].method != http.MethodGet {
				t.Fatalf("request sequence = %v, want GET, POST, GET", requests)
			}
		})
	}
}

// TestEnsureCheckRequestUnknownOutcomeRetry checks that an unknown create outcome requeries before deciding and finds the applied pull request.
func TestEnsureCheckRequestUnknownOutcomeRetry(t *testing.T) {
	cases := []struct {
		name   string
		mutate func(*Config)
		post   func(http.ResponseWriter, *http.Request)
	}{
		{
			name: "5xx applied then query finds pull request",
			post: func(w http.ResponseWriter, _ *http.Request) {
				writeChecksTestJSON(w, http.StatusInternalServerError, `{"message":"internal error"}`)
			},
		},
		{
			name: "decode failure then query finds pull request",
			post: func(w http.ResponseWriter, _ *http.Request) {
				writeChecksTestJSON(w, http.StatusCreated, `not-json`)
			},
		},
		{
			name: "transport error then query finds pull request",
			mutate: func(cfg *Config) {
				var posts atomic.Int32
				cfg.HTTPClient = &http.Client{Transport: writeChecksTestRoundTripper(func(req *http.Request) (*http.Response, error) {
					if req.Method == http.MethodPost && posts.Add(1) == 1 {
						return nil, errors.New("connection reset by peer")
					}
					return http.DefaultTransport.RoundTrip(req)
				})}
			},
			post: func(w http.ResponseWriter, _ *http.Request) {
				writeChecksTestJSON(w, http.StatusInternalServerError, `{"message":"unexpected post"}`)
			},
		},
		{
			name: "response read failure then query finds pull request",
			mutate: func(cfg *Config) {
				var posts atomic.Int32
				cfg.HTTPClient = &http.Client{Transport: writeChecksTestRoundTripper(func(req *http.Request) (*http.Response, error) {
					if req.Method == http.MethodPost && posts.Add(1) == 1 {
						return &http.Response{
							Status:     "201 Created",
							StatusCode: http.StatusCreated,
							Header:     make(http.Header),
							Body:       writeChecksTestErrorReader{},
							Request:    req,
						}, nil
					}
					return http.DefaultTransport.RoundTrip(req)
				})}
			},
			post: func(w http.ResponseWriter, _ *http.Request) {
				writeChecksTestJSON(w, http.StatusInternalServerError, `{"message":"unexpected post"}`)
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			req := CheckRequest{
				HeadBranch: "train/main/seg-1",
				BaseBranch: "main",
				Title:      "check",
				Body:       "body",
				HeadSHA:    "head-sha-1",
			}
			rec := &writeChecksTestRecorder{}
			var gets atomic.Int32
			handler := func(w http.ResponseWriter, r *http.Request) {
				rec.capture(r)
				if r.Method == http.MethodGet {
					if gets.Add(1) == 1 {
						writeChecksTestJSON(w, http.StatusOK, `[]`)
						return
					}
					writeChecksTestJSON(w, http.StatusOK, `[`+writeChecksTestMatchingPR+`]`)
					return
				}
				tc.post(w, r)
			}
			h := newWriteChecksTestHarness(t, handler, tc.mutate)
			ref, err := h.client.EnsureCheckRequest(context.Background(), req)
			if err != nil {
				t.Fatalf("EnsureCheckRequest() error = %v, want nil", err)
			}
			want := CheckRequestRef{Number: 7, URL: "https://example.test/pr/7", HeadSHA: "head-sha-1"}
			if ref != want {
				t.Fatalf("EnsureCheckRequest() ref = %#v, want %#v", ref, want)
			}
			if got := rec.countMethod(http.MethodGet); got != 2 {
				t.Errorf("GET requests = %d, want 2", got)
			}
			if tc.name == "5xx applied then query finds pull request" || tc.name == "decode failure then query finds pull request" {
				if got := rec.countMethod(http.MethodPost); got != 1 {
					t.Errorf("POST requests = %d, want 1", got)
				}
			} else if got := rec.countMethod(http.MethodPost); got != 0 {
				t.Errorf("server POST requests = %d, want 0", got)
			}
		})
	}
}

// TestEnsureCheckRequestUnknownOutcomeExhausted checks that repeated unknown create outcomes stop after three query-then-create rounds.
func TestEnsureCheckRequestUnknownOutcomeExhausted(t *testing.T) {
	req := CheckRequest{
		HeadBranch: "train/main/seg-1",
		BaseBranch: "main",
		Title:      "check",
		Body:       "body",
		HeadSHA:    "head-sha-1",
	}
	rec := &writeChecksTestRecorder{}
	handler := func(w http.ResponseWriter, r *http.Request) {
		rec.capture(r)
		switch r.Method {
		case http.MethodGet:
			writeChecksTestJSON(w, http.StatusOK, `[]`)
		case http.MethodPost:
			writeChecksTestJSON(w, http.StatusInternalServerError, `{"message":"internal error"}`)
		default:
			writeChecksTestJSON(w, http.StatusMethodNotAllowed, `{"message":"unexpected method"}`)
		}
	}
	h := newWriteChecksTestHarness(t, handler, nil)
	_, err := h.client.EnsureCheckRequest(context.Background(), req)
	if err == nil {
		t.Fatalf("EnsureCheckRequest() error = nil, want github-error")
	}
	kind, ok := KindOf(err)
	if !ok || kind != GitHub {
		t.Fatalf("KindOf(err) = (%q, %v), want (%q, true); err = %v", kind, ok, GitHub, err)
	}
	var apiErr *Error
	if !errors.As(err, &apiErr) {
		t.Fatalf("errors.As(%v, *Error) = false, want true", err)
	}
	if apiErr.Status != http.StatusInternalServerError {
		t.Errorf("Status = %d, want 500", apiErr.Status)
	}
	if apiErr.MayHaveSucceeded {
		t.Errorf("MayHaveSucceeded = true, want false")
	}
	if got := rec.countMethod(http.MethodGet); got != 3 {
		t.Errorf("GET requests = %d, want 3", got)
	}
	if got := rec.countMethod(http.MethodPost); got != 3 {
		t.Errorf("POST requests = %d, want 3", got)
	}
	requests := rec.all()
	if len(requests) != 6 {
		t.Fatalf("requests = %d, want 6", len(requests))
	}
	for i, r := range requests {
		wantMethod := http.MethodGet
		if i%2 == 1 {
			wantMethod = http.MethodPost
		}
		if r.method != wantMethod {
			t.Errorf("request %d method = %q, want %q", i, r.method, wantMethod)
		}
	}
}

// TestEnsureCheckRequestAuthNoRetry checks that a 403 auth response is classified as auth without retrying or requerying.
func TestEnsureCheckRequestAuthNoRetry(t *testing.T) {
	req := CheckRequest{
		HeadBranch: "train/main/seg-1",
		BaseBranch: "main",
		Title:      "check",
		Body:       "body",
		HeadSHA:    "head-sha-1",
	}
	rec := &writeChecksTestRecorder{}
	handler := func(w http.ResponseWriter, r *http.Request) {
		rec.capture(r)
		switch r.Method {
		case http.MethodGet:
			writeChecksTestJSON(w, http.StatusOK, `[]`)
		case http.MethodPost:
			writeChecksTestJSON(w, http.StatusForbidden, `{"message":"Resource not accessible by integration"}`)
		default:
			writeChecksTestJSON(w, http.StatusMethodNotAllowed, `{"message":"unexpected method"}`)
		}
	}
	h := newWriteChecksTestHarness(t, handler, nil)
	_, err := h.client.EnsureCheckRequest(context.Background(), req)
	if err == nil {
		t.Fatalf("EnsureCheckRequest() error = nil, want auth")
	}
	kind, ok := KindOf(err)
	if !ok || kind != Auth {
		t.Fatalf("KindOf(err) = (%q, %v), want (%q, true); err = %v", kind, ok, Auth, err)
	}
	var apiErr *Error
	if !errors.As(err, &apiErr) {
		t.Fatalf("errors.As(%v, *Error) = false, want true", err)
	}
	if apiErr.Status != http.StatusForbidden {
		t.Errorf("Status = %d, want 403", apiErr.Status)
	}
	if strings.Contains(err.Error(), "secret-token") {
		t.Errorf("error %q leaks token", err.Error())
	}
	if got := rec.countMethod(http.MethodGet); got != 1 {
		t.Errorf("GET requests = %d, want 1", got)
	}
	if got := rec.countMethod(http.MethodPost); got != 1 {
		t.Errorf("POST requests = %d, want 1", got)
	}
	if got := len(rec.all()); got != 2 {
		t.Errorf("total requests = %d, want 2", got)
	}
}

// TestEnsureCheckRequestInternalQuerySkipsETagCache checks that internal pull request queries send no conditional header and do not reuse ETag cache.
func TestEnsureCheckRequestInternalQuerySkipsETagCache(t *testing.T) {
	req := CheckRequest{
		HeadBranch: "train/main/seg-1",
		BaseBranch: "main",
		Title:      "check",
		Body:       "body",
		HeadSHA:    "head-sha-1",
	}
	rec := &writeChecksTestRecorder{}
	handler := func(w http.ResponseWriter, r *http.Request) {
		seen := rec.capture(r)
		if r.Method != http.MethodGet {
			writeChecksTestJSON(w, http.StatusInternalServerError, `{"message":"unexpected method"}`)
			return
		}
		if seen.header.Get("If-None-Match") != "" {
			w.WriteHeader(http.StatusNotModified)
			return
		}
		w.Header().Set("ETag", `"query-etag"`)
		writeChecksTestJSON(w, http.StatusOK, `[`+writeChecksTestMatchingPR+`]`)
	}
	h := newWriteChecksTestHarness(t, handler, nil)
	for i := 0; i < 2; i++ {
		ref, err := h.client.EnsureCheckRequest(context.Background(), req)
		if err != nil {
			t.Fatalf("EnsureCheckRequest() call %d error = %v, want nil", i+1, err)
		}
		want := CheckRequestRef{Number: 7, URL: "https://example.test/pr/7", HeadSHA: "head-sha-1"}
		if ref != want {
			t.Fatalf("EnsureCheckRequest() call %d ref = %#v, want %#v", i+1, ref, want)
		}
	}
	requests := rec.all()
	if len(requests) != 2 {
		t.Fatalf("requests = %d, want 2 fresh GETs", len(requests))
	}
	for i, reqSeen := range requests {
		writeChecksTestAssertBaseRequest(t, reqSeen, http.MethodGet, "/repos/owner/repo/pulls")
		if i == 0 {
			continue
		}
		if got := reqSeen.query.Get("state"); got != "open" {
			t.Errorf("request %d state = %q, want open", i+1, got)
		}
	}
	if got := rec.countMethod(http.MethodPost); got != 0 {
		t.Errorf("POST requests = %d, want 0", got)
	}
}

// TestCloseCheckRequestSuccessStatuses checks that 200, 204, and 404 close responses succeed with the closed state body.
func TestCloseCheckRequestSuccessStatuses(t *testing.T) {
	cases := []struct {
		name   string
		status int
		body   string
	}{
		{name: "200", status: http.StatusOK, body: `{"number":42,"state":"closed"}`},
		{name: "204", status: http.StatusNoContent, body: ""},
		{name: "404", status: http.StatusNotFound, body: `{"message":"Not Found"}`},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rec := &writeChecksTestRecorder{}
			handler := func(w http.ResponseWriter, r *http.Request) {
				rec.capture(r)
				writeChecksTestJSON(w, tc.status, tc.body)
			}
			h := newWriteChecksTestHarness(t, handler, nil)
			if err := h.client.CloseCheckRequest(context.Background(), 42); err != nil {
				t.Fatalf("CloseCheckRequest() error = %v, want nil", err)
			}
			requests := rec.all()
			if len(requests) != 1 {
				t.Fatalf("requests = %d, want 1 PATCH", len(requests))
			}
			req := requests[0]
			writeChecksTestAssertBaseRequest(t, req, http.MethodPatch, "/repos/owner/repo/pulls/42")
			if len(req.query) != 0 {
				t.Errorf("query = %v, want empty", req.query)
			}
			if got := req.header.Get("Content-Type"); got != "application/json" {
				t.Errorf("Content-Type = %q, want application/json", got)
			}
			var payload map[string]string
			if err := json.Unmarshal([]byte(req.body), &payload); err != nil {
				t.Fatalf("PATCH body %q is not JSON: %v", req.body, err)
			}
			if len(payload) != 1 || payload["state"] != "closed" {
				t.Errorf("PATCH payload = %v, want state=closed", payload)
			}
		})
	}
}

// TestCloseCheckRequestErrors checks that protected, auth, conflict, other 422, and rate-limited close responses map without retry.
func TestCloseCheckRequestErrors(t *testing.T) {
	cases := []struct {
		name         string
		status       int
		header       map[string]string
		body         string
		wantKind     Kind
		wantStatus   int
		wantRetrySec int
	}{
		{
			name:       "422 protected branch",
			status:     http.StatusUnprocessableEntity,
			body:       `{"message":"Validation Failed","errors":[{"resource":"ProtectedBranch","code":"protected"}]}`,
			wantKind:   BranchProtected,
			wantStatus: http.StatusUnprocessableEntity,
		},
		{
			name:       "403 protected branch",
			status:     http.StatusForbidden,
			body:       `{"message":"Cannot close: protected branch blocks changes"}`,
			wantKind:   BranchProtected,
			wantStatus: http.StatusForbidden,
		},
		{
			name:       "403 auth",
			status:     http.StatusForbidden,
			body:       `{"message":"Resource not accessible by integration"}`,
			wantKind:   Auth,
			wantStatus: http.StatusForbidden,
		},
		{
			name:       "409 conflict",
			status:     http.StatusConflict,
			body:       `{"message":"Head branch was modified"}`,
			wantKind:   Conflict,
			wantStatus: http.StatusConflict,
		},
		{
			name:       "422 other",
			status:     http.StatusUnprocessableEntity,
			body:       `{"message":"Validation Failed","errors":[{"resource":"PullRequest","code":"custom"}]}`,
			wantKind:   GitHub,
			wantStatus: http.StatusUnprocessableEntity,
		},
		{
			name:         "429 rate limited",
			status:       http.StatusTooManyRequests,
			header:       map[string]string{"Retry-After": "7"},
			body:         `{"message":"You have exceeded a secondary rate limit."}`,
			wantKind:     RateLimited,
			wantStatus:   http.StatusTooManyRequests,
			wantRetrySec: 7,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rec := &writeChecksTestRecorder{}
			handler := func(w http.ResponseWriter, r *http.Request) {
				rec.capture(r)
				for key, value := range tc.header {
					w.Header().Set(key, value)
				}
				writeChecksTestJSON(w, tc.status, tc.body)
			}
			h := newWriteChecksTestHarness(t, handler, nil)
			err := h.client.CloseCheckRequest(context.Background(), 42)
			if err == nil {
				t.Fatalf("CloseCheckRequest() error = nil, want %s", tc.wantKind)
			}
			kind, ok := KindOf(err)
			if !ok || kind != tc.wantKind {
				t.Fatalf("KindOf(err) = (%q, %v), want (%q, true); err = %v", kind, ok, tc.wantKind, err)
			}
			var apiErr *Error
			if !errors.As(err, &apiErr) {
				t.Fatalf("errors.As(%v, *Error) = false, want true", err)
			}
			if apiErr.Status != tc.wantStatus {
				t.Errorf("Status = %d, want %d", apiErr.Status, tc.wantStatus)
			}
			if tc.wantRetrySec > 0 && apiErr.RetryAfter != time.Duration(tc.wantRetrySec)*time.Second {
				t.Errorf("RetryAfter = %v, want %v", apiErr.RetryAfter, time.Duration(tc.wantRetrySec)*time.Second)
			}
			if apiErr.MayHaveSucceeded {
				t.Errorf("MayHaveSucceeded = true, want false")
			}
			if got := len(rec.all()); got != 1 {
				t.Errorf("requests = %d, want 1 (no retry for %d)", got, tc.status)
			}
			if got := rec.countMethod(http.MethodPatch); got != 1 {
				t.Errorf("PATCH requests = %d, want 1", got)
			}
		})
	}
}

// TestCloseCheckRequestRetries5xx checks that close request retries 5xx responses up to three attempts.
func TestCloseCheckRequestRetries5xx(t *testing.T) {
	t.Run("recovers on second attempt", func(t *testing.T) {
		rec := &writeChecksTestRecorder{}
		var patchCount atomic.Int32
		handler := func(w http.ResponseWriter, r *http.Request) {
			rec.capture(r)
			if patchCount.Add(1) == 1 {
				writeChecksTestJSON(w, http.StatusInternalServerError, `{"message":"internal error"}`)
				return
			}
			writeChecksTestJSON(w, http.StatusNoContent, "")
		}
		h := newWriteChecksTestHarness(t, handler, nil)
		if err := h.client.CloseCheckRequest(context.Background(), 42); err != nil {
			t.Fatalf("CloseCheckRequest() error = %v, want nil", err)
		}
		requests := rec.all()
		if len(requests) != 2 {
			t.Fatalf("requests = %d, want 2 PATCH attempts", len(requests))
		}
		for i, req := range requests {
			writeChecksTestAssertBaseRequest(t, req, http.MethodPatch, "/repos/owner/repo/pulls/42")
			if i == 1 && !strings.Contains(req.body, `"closed"`) {
				t.Errorf("second PATCH body = %q, want state closed", req.body)
			}
		}
	})

	t.Run("exhausts retries", func(t *testing.T) {
		rec := &writeChecksTestRecorder{}
		handler := func(w http.ResponseWriter, r *http.Request) {
			rec.capture(r)
			writeChecksTestJSON(w, http.StatusBadGateway, `{"message":"bad gateway"}`)
		}
		h := newWriteChecksTestHarness(t, handler, nil)
		err := h.client.CloseCheckRequest(context.Background(), 42)
		if err == nil {
			t.Fatalf("CloseCheckRequest() error = nil, want github-error")
		}
		kind, ok := KindOf(err)
		if !ok || kind != GitHub {
			t.Fatalf("KindOf(err) = (%q, %v), want (%q, true); err = %v", kind, ok, GitHub, err)
		}
		var apiErr *Error
		if !errors.As(err, &apiErr) {
			t.Fatalf("errors.As(%v, *Error) = false, want true", err)
		}
		if apiErr.Status != http.StatusBadGateway {
			t.Errorf("Status = %d, want 502", apiErr.Status)
		}
		if got := len(rec.all()); got != 3 {
			t.Errorf("requests = %d, want 3 PATCH attempts", got)
		}
	})
}

// TestDeleteBranchSuccessStatuses checks that 204, 404, and missing-reference 422 delete responses succeed with slash-separated branch paths.
func TestDeleteBranchSuccessStatuses(t *testing.T) {
	cases := []struct {
		name   string
		branch string
		status int
		body   string
	}{
		{
			name:   "204",
			branch: "train/main/seg-1",
			status: http.StatusNoContent,
			body:   "",
		},
		{
			name:   "404",
			branch: "train/main/seg-1",
			status: http.StatusNotFound,
			body:   `{"message":"Not Found"}`,
		},
		{
			name:   "422 message missing reference",
			branch: "train/main/seg-1",
			status: http.StatusUnprocessableEntity,
			body:   `{"message":"Reference does not exist"}`,
		},
		{
			name:   "422 structured missing reference",
			branch: "release/v1",
			status: http.StatusUnprocessableEntity,
			body:   `{"message":"Validation Failed","errors":[{"resource":"Reference","field":"ref","code":"missing"}]}`,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rec := &writeChecksTestRecorder{}
			handler := func(w http.ResponseWriter, r *http.Request) {
				rec.capture(r)
				writeChecksTestJSON(w, tc.status, tc.body)
			}
			h := newWriteChecksTestHarness(t, handler, nil)
			if err := h.client.DeleteBranch(context.Background(), tc.branch); err != nil {
				t.Fatalf("DeleteBranch() error = %v, want nil", err)
			}
			requests := rec.all()
			if len(requests) != 1 {
				t.Fatalf("requests = %d, want 1 DELETE", len(requests))
			}
			req := requests[0]
			wantPath := "/repos/owner/repo/git/refs/heads/" + tc.branch
			writeChecksTestAssertBaseRequest(t, req, http.MethodDelete, wantPath)
			if len(req.query) != 0 {
				t.Errorf("query = %v, want empty", req.query)
			}
			if req.body != "" {
				t.Errorf("DELETE body = %q, want empty", req.body)
			}
			if got := req.header.Get("Content-Type"); got != "" {
				t.Errorf("Content-Type = %q, want empty", got)
			}
		})
	}
}

// TestDeleteBranchErrors checks that protected, auth, and other delete failures map to their kinds without retry.
func TestDeleteBranchErrors(t *testing.T) {
	cases := []struct {
		name       string
		status     int
		body       string
		wantKind   Kind
		wantStatus int
	}{
		{
			name:       "422 protected resource",
			status:     http.StatusUnprocessableEntity,
			body:       `{"message":"Validation Failed","errors":[{"resource":"RepositoryRule","code":"rule_violation"}]}`,
			wantKind:   BranchProtected,
			wantStatus: http.StatusUnprocessableEntity,
		},
		{
			name:       "422 protected message",
			status:     http.StatusUnprocessableEntity,
			body:       `{"message":"Cannot delete a protected branch"}`,
			wantKind:   BranchProtected,
			wantStatus: http.StatusUnprocessableEntity,
		},
		{
			name:       "422 other",
			status:     http.StatusUnprocessableEntity,
			body:       `{"message":"Validation Failed","errors":[{"resource":"Reference","code":"custom"}]}`,
			wantKind:   GitHub,
			wantStatus: http.StatusUnprocessableEntity,
		},
		{
			name:       "403 auth",
			status:     http.StatusForbidden,
			body:       `{"message":"Resource not accessible by integration"}`,
			wantKind:   Auth,
			wantStatus: http.StatusForbidden,
		},
		{
			name:       "403 protected",
			status:     http.StatusForbidden,
			body:       `{"message":"Repository rule violations found"}`,
			wantKind:   BranchProtected,
			wantStatus: http.StatusForbidden,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rec := &writeChecksTestRecorder{}
			handler := func(w http.ResponseWriter, r *http.Request) {
				rec.capture(r)
				writeChecksTestJSON(w, tc.status, tc.body)
			}
			h := newWriteChecksTestHarness(t, handler, nil)
			err := h.client.DeleteBranch(context.Background(), "train/main/seg-1")
			if err == nil {
				t.Fatalf("DeleteBranch() error = nil, want %s", tc.wantKind)
			}
			kind, ok := KindOf(err)
			if !ok || kind != tc.wantKind {
				t.Fatalf("KindOf(err) = (%q, %v), want (%q, true); err = %v", kind, ok, tc.wantKind, err)
			}
			var apiErr *Error
			if !errors.As(err, &apiErr) {
				t.Fatalf("errors.As(%v, *Error) = false, want true", err)
			}
			if apiErr.Status != tc.wantStatus {
				t.Errorf("Status = %d, want %d", apiErr.Status, tc.wantStatus)
			}
			if apiErr.MayHaveSucceeded {
				t.Errorf("MayHaveSucceeded = true, want false")
			}
			if got := len(rec.all()); got != 1 {
				t.Errorf("requests = %d, want 1 DELETE", got)
			}
			wantPath := "/repos/owner/repo/git/refs/heads/train/main/seg-1"
			writeChecksTestAssertBaseRequest(t, rec.all()[0], http.MethodDelete, wantPath)
		})
	}
}

// TestDeleteBranchRetries5xx checks that delete branch retries 5xx responses up to three attempts.
func TestDeleteBranchRetries5xx(t *testing.T) {
	t.Run("recovers on second attempt", func(t *testing.T) {
		rec := &writeChecksTestRecorder{}
		var deleteCount atomic.Int32
		handler := func(w http.ResponseWriter, r *http.Request) {
			rec.capture(r)
			if deleteCount.Add(1) == 1 {
				writeChecksTestJSON(w, http.StatusInternalServerError, `{"message":"internal error"}`)
				return
			}
			writeChecksTestJSON(w, http.StatusNoContent, "")
		}
		h := newWriteChecksTestHarness(t, handler, nil)
		if err := h.client.DeleteBranch(context.Background(), "train/main/seg-1"); err != nil {
			t.Fatalf("DeleteBranch() error = %v, want nil", err)
		}
		requests := rec.all()
		if len(requests) != 2 {
			t.Fatalf("requests = %d, want 2 DELETE attempts", len(requests))
		}
		for _, req := range requests {
			writeChecksTestAssertBaseRequest(t, req, http.MethodDelete, "/repos/owner/repo/git/refs/heads/train/main/seg-1")
			if req.body != "" {
				t.Errorf("DELETE body = %q, want empty", req.body)
			}
		}
	})

	t.Run("exhausts retries", func(t *testing.T) {
		rec := &writeChecksTestRecorder{}
		handler := func(w http.ResponseWriter, r *http.Request) {
			rec.capture(r)
			writeChecksTestJSON(w, http.StatusServiceUnavailable, `{"message":"service unavailable"}`)
		}
		h := newWriteChecksTestHarness(t, handler, nil)
		err := h.client.DeleteBranch(context.Background(), "train/main/seg-1")
		if err == nil {
			t.Fatalf("DeleteBranch() error = nil, want github-error")
		}
		kind, ok := KindOf(err)
		if !ok || kind != GitHub {
			t.Fatalf("KindOf(err) = (%q, %v), want (%q, true); err = %v", kind, ok, GitHub, err)
		}
		var apiErr *Error
		if !errors.As(err, &apiErr) {
			t.Fatalf("errors.As(%v, *Error) = false, want true", err)
		}
		if apiErr.Status != http.StatusServiceUnavailable {
			t.Errorf("Status = %d, want 503", apiErr.Status)
		}
		if got := len(rec.all()); got != 3 {
			t.Errorf("requests = %d, want 3 DELETE attempts", got)
		}
	})
}

// TestWriteChecksTokenRedaction checks EnsureCheckRequest, CloseCheckRequest, and DeleteBranch errors and CurrentHead redact tokens.
func TestWriteChecksTokenRedaction(t *testing.T) {
	const token = "secret-token"
	req := CheckRequest{
		HeadBranch: "train/main/seg-1",
		BaseBranch: "main",
		Title:      "check",
		Body:       "body",
		HeadSHA:    "head-sha-1",
	}
	assertRedacted := func(t *testing.T, err error, wantKind Kind, wantStatus int) {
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
	}

	t.Run("EnsureCheckRequest error body", func(t *testing.T) {
		h := newWriteChecksTestHarness(t, func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodGet {
				writeChecksTestJSON(w, http.StatusOK, `[]`)
				return
			}
			writeChecksTestJSON(w, http.StatusForbidden, `{"message":"forbidden secret-token"}`)
		}, nil)
		_, err := h.client.EnsureCheckRequest(context.Background(), req)
		assertRedacted(t, err, Auth, http.StatusForbidden)
	})

	t.Run("EnsureCheckRequest existing pull request head token", func(t *testing.T) {
		h := newWriteChecksTestHarness(t, func(w http.ResponseWriter, r *http.Request) {
			writeChecksTestJSON(w, http.StatusOK, `[{
				"number": 7,
				"html_url": "https://example.test/pr/7",
				"state": "open",
				"head": {"sha": "secret-token", "ref": "train/main/seg-1"},
				"base": {"ref": "main"}
			}]`)
		}, nil)
		_, err := h.client.EnsureCheckRequest(context.Background(), req)
		assertRedacted(t, err, Conflict, 0)
	})

	t.Run("EnsureCheckRequest created pull request head token", func(t *testing.T) {
		h := newWriteChecksTestHarness(t, func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodGet {
				writeChecksTestJSON(w, http.StatusOK, `[]`)
				return
			}
			writeChecksTestJSON(w, http.StatusCreated, `{
				"number": 8,
				"html_url": "https://example.test/pr/8",
				"head": {"sha": "secret-token", "ref": "train/main/seg-1"},
				"base": {"ref": "main"}
			}`)
		}, nil)
		_, err := h.client.EnsureCheckRequest(context.Background(), req)
		assertRedacted(t, err, Conflict, 0)
	})

	t.Run("CloseCheckRequest error body", func(t *testing.T) {
		h := newWriteChecksTestHarness(t, func(w http.ResponseWriter, r *http.Request) {
			writeChecksTestJSON(w, http.StatusBadRequest, `{"message":"cannot close secret-token"}`)
		}, nil)
		err := h.client.CloseCheckRequest(context.Background(), 7)
		assertRedacted(t, err, GitHub, http.StatusBadRequest)
	})

	t.Run("DeleteBranch error body", func(t *testing.T) {
		h := newWriteChecksTestHarness(t, func(w http.ResponseWriter, r *http.Request) {
			writeChecksTestJSON(w, http.StatusUnprocessableEntity, `{"message":"cannot delete secret-token"}`)
		}, nil)
		err := h.client.DeleteBranch(context.Background(), "train/main/seg-1")
		assertRedacted(t, err, GitHub, http.StatusUnprocessableEntity)
	})
}
