package github

import (
	"context"
	"net/http"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// TestUpdateRefUnknownOutcome checks UpdateRef classifies not-sent attempts,
// complete responses below 500 and sent attempts with unknown results.
func TestUpdateRefUnknownOutcome(t *testing.T) {
	const (
		branch      = "train/main/seg-1"
		targetSHA   = "1111111111111111111111111111111111111111"
		oldSHA      = "2222222222222222222222222222222222222222"
		externalSHA = "3333333333333333333333333333333333333333"
	)
	refPath := "/repos/owner/repo/git/refs/heads/" + branch
	headPath := "/repos/owner/repo/git/ref/heads/" + branch

	t.Run("first 502 applied then 422 with external head reports unknown conflict", func(t *testing.T) {
		var rec refsTestRecorder
		var mu sync.Mutex
		head := oldSHA
		patches := 0
		h := newRefsTestHarness(t, func(w http.ResponseWriter, r *http.Request) {
			seen := rec.capture(r)
			switch {
			case seen.method == http.MethodPatch && seen.path == refPath:
				mu.Lock()
				patches++
				attempt := patches
				if attempt == 1 {
					head = targetSHA
					mu.Unlock()
					refsTestWriteJSON(w, http.StatusBadGateway, `{"message":"Server Error"}`)
					return
				}
				head = externalSHA
				mu.Unlock()
				refsTestWriteJSON(w, http.StatusUnprocessableEntity, `{"message":"Update is not a fast forward"}`)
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
		err := h.view.UpdateRef(context.Background(), branch, targetSHA)
		ghErr := refsTestError(t, err)
		if ghErr.Kind != Conflict || ghErr.Status != http.StatusUnprocessableEntity {
			t.Errorf("error = %+v, want conflict with 422", ghErr)
		}
		if ghErr.CurrentHead != externalSHA {
			t.Errorf("CurrentHead = %q, want %q", ghErr.CurrentHead, externalSHA)
		}
		if !ghErr.MayHaveSucceeded {
			t.Error("MayHaveSucceeded = false, want true")
		}
		if got := len(rec.matching(http.MethodPatch, refPath)); got != 2 {
			t.Errorf("PATCH requests = %d, want 2", got)
		}
	})

	t.Run("three 502 applied reads head once and succeeds", func(t *testing.T) {
		var rec refsTestRecorder
		var mu sync.Mutex
		head := oldSHA
		var patches atomic.Int32
		h := newRefsTestHarness(t, func(w http.ResponseWriter, r *http.Request) {
			seen := rec.capture(r)
			switch {
			case seen.method == http.MethodPatch && seen.path == refPath:
				mu.Lock()
				head = targetSHA
				mu.Unlock()
				patches.Add(1)
				refsTestWriteJSON(w, http.StatusBadGateway, `{"message":"Server Error"}`)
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
		if got := patches.Load(); got != 3 {
			t.Errorf("PATCH attempts = %d, want 3", got)
		}
		if got := len(rec.matching(http.MethodGet, headPath)); got != 1 {
			t.Errorf("GET requests = %d, want 1", got)
		}
	})

	t.Run("three 502 head still old reports unknown", func(t *testing.T) {
		var rec refsTestRecorder
		var patches atomic.Int32
		h := newRefsTestHarness(t, func(w http.ResponseWriter, r *http.Request) {
			seen := rec.capture(r)
			switch {
			case seen.method == http.MethodPatch && seen.path == refPath:
				patches.Add(1)
				refsTestWriteJSON(w, http.StatusBadGateway, `{"message":"Server Error"}`)
			case seen.method == http.MethodGet && seen.path == headPath:
				refsTestWriteJSON(w, http.StatusOK, `{"object":{"sha":"`+oldSHA+`"}}`)
			default:
				t.Errorf("unexpected request %s %s", seen.method, seen.path)
				refsTestWriteJSON(w, http.StatusNotFound, `{"message":"Not Found"}`)
			}
		}, nil)
		err := h.view.UpdateRef(context.Background(), branch, targetSHA)
		ghErr := refsTestError(t, err)
		if !ghErr.MayHaveSucceeded {
			t.Error("MayHaveSucceeded = false, want true")
		}
		if ghErr.Kind != GitHub || ghErr.Status != http.StatusBadGateway {
			t.Errorf("error = %+v, want github-error with 502", ghErr)
		}
		if got := patches.Load(); got != 3 {
			t.Errorf("PATCH attempts = %d, want 3", got)
		}
		if got := len(rec.matching(http.MethodGet, headPath)); got != 1 {
			t.Errorf("GET requests = %d, want 1", got)
		}
	})

	t.Run("context deadline mid request reports unknown", func(t *testing.T) {
		var patches atomic.Int32
		entered := make(chan struct{})
		release := make(chan struct{})
		defer close(release)
		var enterOnce sync.Once
		h := newRefsTestHarness(t, func(w http.ResponseWriter, r *http.Request) {
			if r.Method != http.MethodPatch {
				t.Errorf("unexpected request %s %s, want only PATCH", r.Method, r.URL.Path)
				refsTestWriteJSON(w, http.StatusNotFound, `{"message":"Not Found"}`)
				return
			}
			patches.Add(1)
			enterOnce.Do(func() { close(entered) })
			select {
			case <-r.Context().Done():
			case <-release:
			}
		}, nil)
		ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
		defer cancel()
		err := h.view.UpdateRef(ctx, branch, targetSHA)
		select {
		case <-entered:
		default:
			t.Fatal("PATCH request did not reach the server")
		}
		ghErr := refsTestError(t, err)
		if !ghErr.MayHaveSucceeded {
			t.Errorf("error = %+v, MayHaveSucceeded = false, want true", ghErr)
		}
		if ghErr.Status != 0 {
			t.Errorf("Status = %d, want 0", ghErr.Status)
		}
		if got := patches.Load(); got != 1 {
			t.Errorf("PATCH requests = %d, want 1", got)
		}
	})

	t.Run("truncated 200 then 403 reports unknown", func(t *testing.T) {
		var patches atomic.Int32
		h := newRefsTestHarness(t, func(w http.ResponseWriter, r *http.Request) {
			if r.Method != http.MethodPatch || r.URL.Path != refPath {
				t.Errorf("unexpected request %s %s", r.Method, r.URL.Path)
				refsTestWriteJSON(w, http.StatusNotFound, `{"message":"Not Found"}`)
				return
			}
			if patches.Add(1) == 1 {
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
				_, _ = buf.WriteString("HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: 100\r\n\r\n{\"ok\"")
				_ = buf.Flush()
				_ = conn.Close()
				return
			}
			refsTestWriteJSON(w, http.StatusForbidden, `{"message":"Forbidden"}`)
		}, nil)
		err := h.view.UpdateRef(context.Background(), branch, targetSHA)
		ghErr := refsTestError(t, err)
		if !ghErr.MayHaveSucceeded {
			t.Errorf("error = %+v, MayHaveSucceeded = false, want true", ghErr)
		}
		if ghErr.Kind != Auth || ghErr.Status != http.StatusForbidden {
			t.Errorf("error = %+v, want auth with 403", ghErr)
		}
		if got := patches.Load(); got != 2 {
			t.Errorf("PATCH requests = %d, want 2", got)
		}
	})

	t.Run("first disconnect then 403 reports unknown", func(t *testing.T) {
		var rec refsTestRecorder
		var patches atomic.Int32
		h := newRefsTestHarness(t, func(w http.ResponseWriter, r *http.Request) {
			seen := rec.capture(r)
			if seen.method == http.MethodPatch && seen.path == refPath {
				if patches.Add(1) == 1 {
					refsTestHijackClose(t, w)
					return
				}
				refsTestWriteJSON(w, http.StatusForbidden, `{"message":"Forbidden"}`)
				return
			}
			t.Errorf("unexpected request %s %s", seen.method, seen.path)
			refsTestWriteJSON(w, http.StatusNotFound, `{"message":"Not Found"}`)
		}, nil)
		err := h.view.UpdateRef(context.Background(), branch, targetSHA)
		ghErr := refsTestError(t, err)
		if !ghErr.MayHaveSucceeded {
			t.Error("MayHaveSucceeded = false, want true")
		}
		if ghErr.Kind != Auth || ghErr.Status != http.StatusForbidden {
			t.Errorf("error = %+v, want auth with 403", ghErr)
		}
		if got := patches.Load(); got != 2 {
			t.Errorf("PATCH attempts = %d, want 2", got)
		}
	})

	t.Run("complete responses below 500 are not unknown", func(t *testing.T) {
		cases := []struct {
			name       string
			status     int
			header     map[string]string
			body       string
			wantKind   Kind
			wantHead   string
			wantStatus int
		}{
			{
				name:       "403 auth",
				status:     http.StatusForbidden,
				body:       `{"message":"Forbidden"}`,
				wantKind:   Auth,
				wantStatus: http.StatusForbidden,
			},
			{
				name:       "429 rate limited",
				status:     http.StatusTooManyRequests,
				header:     map[string]string{"Retry-After": "5"},
				body:       `{"message":"API rate limit exceeded"}`,
				wantKind:   RateLimited,
				wantStatus: http.StatusTooManyRequests,
			},
			{
				name:       "409 conflict",
				status:     http.StatusConflict,
				body:       `{"message":"Conflict"}`,
				wantKind:   Conflict,
				wantHead:   oldSHA,
				wantStatus: http.StatusConflict,
			},
			{
				name:       "422 without non fast forward marker",
				status:     http.StatusUnprocessableEntity,
				body:       `{"message":"Validation Failed"}`,
				wantKind:   GitHub,
				wantStatus: http.StatusUnprocessableEntity,
			},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				var rec refsTestRecorder
				h := newRefsTestHarness(t, func(w http.ResponseWriter, r *http.Request) {
					seen := rec.capture(r)
					for key, value := range tc.header {
						w.Header().Set(key, value)
					}
					if seen.method == http.MethodPatch && seen.path == refPath {
						refsTestWriteJSON(w, tc.status, tc.body)
						return
					}
					if seen.method == http.MethodGet && seen.path == headPath {
						refsTestWriteJSON(w, http.StatusOK, `{"object":{"sha":"`+oldSHA+`"}}`)
						return
					}
					t.Errorf("unexpected request %s %s", seen.method, seen.path)
					refsTestWriteJSON(w, http.StatusNotFound, `{"message":"Not Found"}`)
				}, nil)
				err := h.view.UpdateRef(context.Background(), branch, targetSHA)
				ghErr := refsTestError(t, err)
				if ghErr.Kind != tc.wantKind || ghErr.Status != tc.wantStatus {
					t.Errorf("error = %+v, want kind %s status %d", ghErr, tc.wantKind, tc.wantStatus)
				}
				if ghErr.MayHaveSucceeded {
					t.Error("MayHaveSucceeded = true, want false")
				}
				if tc.wantHead != "" && ghErr.CurrentHead != tc.wantHead {
					t.Errorf("CurrentHead = %q, want %q", ghErr.CurrentHead, tc.wantHead)
				}
				if got := len(rec.matching(http.MethodPatch, refPath)); got != 1 {
					t.Errorf("PATCH requests = %d, want 1", got)
				}
				wantGets := 0
				if tc.status == http.StatusConflict {
					wantGets = 1
				}
				if got := len(rec.matching(http.MethodGet, headPath)); got != wantGets {
					t.Errorf("GET requests = %d, want %d", got, wantGets)
				}
			})
		}
	})

	t.Run("limiter not allowing within deadline sends no request", func(t *testing.T) {
		var rec refsTestRecorder
		h := newRefsTestHarness(t, func(w http.ResponseWriter, r *http.Request) {
			seen := rec.capture(r)
			if seen.method == http.MethodGet && seen.path == "/repos/owner/repo/git/ref/heads/setup" {
				w.Header().Set("Retry-After", "60")
				refsTestWriteJSON(w, http.StatusForbidden, `{"message":"Forbidden"}`)
				return
			}
			t.Errorf("UpdateRef sent request during limiter wait: %s %s", seen.method, seen.path)
			refsTestWriteJSON(w, http.StatusNotFound, `{"message":"Not Found"}`)
		}, func(cfg *Config) {
			cfg.After = func(time.Duration) <-chan time.Time {
				return make(chan time.Time)
			}
		})
		if _, err := h.view.BranchHead(context.Background(), "setup"); err == nil {
			t.Fatal("setup BranchHead error = nil, want rate limit error")
		}
		ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
		defer cancel()
		err := h.view.UpdateRef(ctx, branch, targetSHA)
		ghErr := refsTestError(t, err)
		if ghErr.MayHaveSucceeded {
			t.Error("MayHaveSucceeded = true, want false")
		}
		if ghErr.Status != 0 {
			t.Errorf("Status = %d, want 0", ghErr.Status)
		}
		if got := len(rec.matching(http.MethodPatch, refPath)); got != 0 {
			t.Errorf("PATCH requests = %d, want 0", got)
		}
	})
}
