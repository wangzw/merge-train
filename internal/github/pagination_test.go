package github

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
)

// TestPaginationPerPageAndLink checks per_page=100 forcing, query preservation,
// and relative Link resolution.
func TestPaginationPerPageAndLink(t *testing.T) {
	const path = "/repos/owner/repo/commits/abc/check-runs"
	var (
		mu      sync.Mutex
		queries []url.Values
	)
	handler := func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		queries = append(queries, r.URL.Query())
		mu.Unlock()
		if r.URL.Query().Get("page") == "2" {
			pipeTestWriteJSON(w, http.StatusOK, `page-two`)
			return
		}
		w.Header().Set("Link", `</repos/owner/repo/commits/abc/check-runs?page=2&state=open>; rel="next", `+
			`</repos/owner/repo/commits/abc/check-runs?page=9&state=open>; rel="last"`)
		pipeTestWriteJSON(w, http.StatusOK, `page-one`)
	}
	h := newPipeTestHarness(t, handler, nil)
	var pages []string
	query := url.Values{"state": {"open"}, "per_page": {"50"}}
	err := h.view.listJSON(context.Background(), "CheckRuns", path, query, false, func(body []byte) error {
		pages = append(pages, string(body))
		return nil
	})
	if err != nil {
		t.Fatalf("listJSON() error = %v, want nil", err)
	}
	if len(pages) != 2 || pages[0] != "page-one" || pages[1] != "page-two" {
		t.Fatalf("pages = %v, want [page-one page-two]", pages)
	}
	mu.Lock()
	got := append([]url.Values(nil), queries...)
	mu.Unlock()
	if len(got) != 2 {
		t.Fatalf("requests = %d, want 2", len(got))
	}
	for i, q := range got {
		if q.Get("per_page") != "100" {
			t.Fatalf("request %d per_page = %q, want 100", i+1, q.Get("per_page"))
		}
		if q.Get("state") != "open" {
			t.Fatalf("request %d state = %q, want open", i+1, q.Get("state"))
		}
	}
	if got[1].Get("page") != "2" {
		t.Fatalf("second request page = %q, want 2", got[1].Get("page"))
	}
	if query.Get("per_page") != "50" || query.Get("state") != "open" {
		t.Fatalf("caller query mutated: %v", query)
	}
}

// TestPaginationCrossPage304 checks cached Link and bodies continue pagination
// when every page returns 304.
func TestPaginationCrossPage304(t *testing.T) {
	const path = "/repos/owner/repo/commits/abc/check-runs"
	var (
		mu     sync.Mutex
		ifNone []string
	)
	handler := func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		ifNone = append(ifNone, r.Header.Get("If-None-Match"))
		mu.Unlock()
		page := r.URL.Query().Get("page")
		if page == "" || page == "1" {
			if r.Header.Get("If-None-Match") == `"p1-etag"` {
				w.WriteHeader(http.StatusNotModified)
				return
			}
			w.Header().Set("ETag", `"p1-etag"`)
			w.Header().Set("Link", `</repos/owner/repo/commits/abc/check-runs?page=2>; rel="next"`)
			pipeTestWriteJSON(w, http.StatusOK, `page-one`)
			return
		}
		if r.Header.Get("If-None-Match") == `"p2-etag"` {
			w.WriteHeader(http.StatusNotModified)
			return
		}
		w.Header().Set("ETag", `"p2-etag"`)
		pipeTestWriteJSON(w, http.StatusOK, `page-two`)
	}
	h := newPipeTestHarness(t, handler, nil)
	for round := 0; round < 2; round++ {
		var pages []string
		err := h.view.listJSON(context.Background(), "CheckRuns", path, nil, true, func(body []byte) error {
			pages = append(pages, string(body))
			return nil
		})
		if err != nil {
			t.Fatalf("round %d listJSON() error = %v, want nil", round+1, err)
		}
		if len(pages) != 2 || pages[0] != "page-one" || pages[1] != "page-two" {
			t.Fatalf("round %d pages = %v, want [page-one page-two]", round+1, pages)
		}
	}
	mu.Lock()
	got := append([]string(nil), ifNone...)
	mu.Unlock()
	want := []string{"", "", `"p1-etag"`, `"p2-etag"`}
	if len(got) != len(want) {
		t.Fatalf("If-None-Match headers = %v, want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("If-None-Match headers = %v, want %v", got, want)
		}
	}
}

// TestPaginationMaxPages checks a chain exceeding 50 pages is rejected without
// requesting page 51.
func TestPaginationMaxPages(t *testing.T) {
	const path = "/repos/owner/repo/commits/abc/check-runs"
	var requests atomic.Int32
	handler := func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		page := r.URL.Query().Get("page")
		if page == "" {
			page = "1"
		}
		next, err := strconv.Atoi(page)
		if err != nil {
			pipeTestWriteJSON(w, http.StatusBadRequest, `{}`)
			return
		}
		w.Header().Set("Link", `</repos/owner/repo/commits/abc/check-runs?page=`+strconv.Itoa(next+1)+`>; rel="next"`)
		pipeTestWriteJSON(w, http.StatusOK, `{"page":`+page+`}`)
	}
	h := newPipeTestHarness(t, handler, nil)
	callbackCount := 0
	err := h.view.listJSON(context.Background(), "CheckRuns", path, nil, false, func(body []byte) error {
		callbackCount++
		return nil
	})
	if kind, ok := KindOf(err); !ok || kind != GitHub {
		t.Fatalf("listJSON() error = %v, want github-error", err)
	}
	if requests.Load() != 50 {
		t.Fatalf("requests = %d, want 50", requests.Load())
	}
	if callbackCount != 50 {
		t.Fatalf("onPage calls = %d, want 50", callbackCount)
	}
}

// TestPaginationPageFailure checks a later page failure returns the error and
// stops without delivering that page to the callback.
func TestPaginationPageFailure(t *testing.T) {
	const path = "/repos/owner/repo/commits/abc/check-runs"

	t.Run("later page 5xx", func(t *testing.T) {
		var pageTwo atomic.Int32
		handler := func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Query().Get("page") == "2" {
				pageTwo.Add(1)
				pipeTestWriteJSON(w, http.StatusInternalServerError, `{"message":"boom"}`)
				return
			}
			w.Header().Set("Link", `</repos/owner/repo/commits/abc/check-runs?page=2>; rel="next"`)
			pipeTestWriteJSON(w, http.StatusOK, `page-one`)
		}
		h := newPipeTestHarness(t, handler, nil)
		var bodies []string
		err := h.view.listJSON(context.Background(), "CheckRuns", path, nil, false, func(body []byte) error {
			bodies = append(bodies, string(body))
			return nil
		})
		if kind, ok := KindOf(err); !ok || kind != GitHub {
			t.Fatalf("listJSON() error = %v, want github-error", err)
		}
		var apiErr *Error
		if !errors.As(err, &apiErr) || apiErr.Status != http.StatusInternalServerError {
			t.Fatalf("error = %v, want status 500", err)
		}
		if len(bodies) != 1 || bodies[0] != "page-one" {
			t.Fatalf("callback bodies = %v, want only page-one", bodies)
		}
		if pageTwo.Load() != 3 {
			t.Fatalf("page two attempts = %d, want 3", pageTwo.Load())
		}
	})

	t.Run("onPage error passthrough", func(t *testing.T) {
		var requests atomic.Int32
		handler := func(w http.ResponseWriter, r *http.Request) {
			requests.Add(1)
			w.Header().Set("Link", `</repos/owner/repo/commits/abc/check-runs?page=2>; rel="next"`)
			pipeTestWriteJSON(w, http.StatusOK, `page-one`)
		}
		h := newPipeTestHarness(t, handler, nil)
		sentinel := &Error{Kind: BranchProtected, Status: http.StatusUnprocessableEntity, Message: "protected"}
		err := h.view.listJSON(context.Background(), "CheckRuns", path, nil, false, func([]byte) error {
			return sentinel
		})
		if err != sentinel {
			t.Fatalf("listJSON() error = %v, want exact sentinel", err)
		}
		if requests.Load() != 1 {
			t.Fatalf("requests = %d, want 1", requests.Load())
		}
	})

	t.Run("onPage plain error becomes github-error", func(t *testing.T) {
		var requests atomic.Int32
		h := newPipeTestHarness(t, func(w http.ResponseWriter, r *http.Request) {
			requests.Add(1)
			pipeTestWriteJSON(w, http.StatusOK, `not-json`)
		}, nil)
		err := h.view.listJSON(context.Background(), "CheckRuns", path, nil, false, func([]byte) error {
			return errors.New("decode failed")
		})
		kind, ok := KindOf(err)
		if !ok || kind != GitHub {
			t.Fatalf("listJSON() error = %v, want github-error", err)
		}
		if requests.Load() != 1 {
			t.Fatalf("requests = %d, want 1", requests.Load())
		}
	})
}

// TestPaginationRejectsCrossOriginLink checks foreign-host or scheme Link targets fail without sending credentials.
func TestPaginationRejectsCrossOriginLink(t *testing.T) {
	var (
		externalRequests atomic.Int32
		authSeen         atomic.Bool
	)
	external := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		externalRequests.Add(1)
		if r.Header.Get("Authorization") != "" || r.Header.Get("X-GitHub-Api-Version") != "" {
			authSeen.Store(true)
		}
		pipeTestWriteJSON(w, http.StatusOK, `{}`)
	}))
	t.Cleanup(external.Close)

	const path = "/repos/owner/repo/commits/abc/check-runs"
	h := newPipeTestHarness(t, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Link", `<`+external.URL+`/steal>; rel="next"`)
		pipeTestWriteJSON(w, http.StatusOK, `{"check_runs":[]}`)
	}, nil)
	err := h.view.listJSON(context.Background(), "CheckRuns", path, nil, false, func([]byte) error { return nil })
	if kind, ok := KindOf(err); !ok || kind != GitHub {
		t.Fatalf("listJSON() error = %v, want github-error", err)
	}
	if externalRequests.Load() != 0 {
		t.Fatalf("external requests = %d, want 0", externalRequests.Load())
	}
	if authSeen.Load() {
		t.Fatal("external host received authorization or API version headers")
	}
}

// TestPaginationMalformedLinkRedactsToken checks malformed Link errors never echo a token embedded in the URL.
func TestPaginationMalformedLinkRedactsToken(t *testing.T) {
	h := newPipeTestHarness(t, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Link", `</repos/owner/repo/commits/abc/check-runs/%zz?access_token=secret-token>; rel="next"`)
		pipeTestWriteJSON(w, http.StatusOK, `{"check_runs":[]}`)
	}, nil)
	err := h.view.listJSON(context.Background(), "CheckRuns", "/repos/owner/repo/commits/abc/check-runs", nil, false, func([]byte) error {
		return nil
	})
	if err == nil {
		t.Fatal("listJSON() error = nil, want invalid Link error")
	}
	if kind, ok := KindOf(err); !ok || kind != GitHub {
		t.Fatalf("listJSON() error = %v, want github-error", err)
	}
	if strings.Contains(err.Error(), "secret-token") {
		t.Fatalf("listJSON() error = %q, contains raw token", err.Error())
	}
}

// TestResolveNextLinkChecksOrigin checks scheme, host, case, and default port comparison for Link resolution.
func TestResolveNextLinkChecksOrigin(t *testing.T) {
	cases := []struct {
		name    string
		base    string
		ref     string
		wantErr bool
	}{
		{name: "same origin relative", base: "https://api.github.com/repos/a", ref: "/repos/a?page=2"},
		{name: "same origin scheme relative", base: "http://example.com/a", ref: "//example.com/b"},
		{name: "default https port", base: "https://EXAMPLE.com:443/a", ref: "https://example.com/b"},
		{name: "default http port", base: "http://example.com:80/a", ref: "http://example.com/b"},
		{name: "different host", base: "https://api.github.com/a", ref: "https://evil.example/b", wantErr: true},
		{name: "different scheme", base: "http://example.com/a", ref: "https://example.com/b", wantErr: true},
		{name: "different port", base: "https://example.com/a", ref: "https://example.com:8443/b", wantErr: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			base, err := url.Parse(tc.base)
			if err != nil {
				t.Fatalf("parse base: %v", err)
			}
			resolved, err := resolveNextLink(base, tc.ref)
			if tc.wantErr {
				if err == nil {
					t.Fatalf("resolveNextLink() = %v, want error", resolved)
				}
				return
			}
			if err != nil {
				t.Fatalf("resolveNextLink() error = %v, want nil", err)
			}
			if !sameOrigin(base, resolved) {
				t.Fatalf("resolved origin %v differs from base %v", resolved, base)
			}
		})
	}
}
