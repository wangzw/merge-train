package github

import (
	"context"
	"net/http"
	"sync/atomic"
	"testing"
)

// TestCompareCommits checks the compare request shape, all four relations,
// missing commits, unknown status mapping and 5xx read retries.
func TestCompareCommits(t *testing.T) {
	const (
		base = "1111111111111111111111111111111111111111"
		head = "2222222222222222222222222222222222222222"
	)
	path := "/repos/owner/repo/compare/" + base + "..." + head

	t.Run("four relations use page two and no conditional request", func(t *testing.T) {
		statuses := []struct {
			status string
			want   CommitRelation
		}{
			{"identical", CommitIdentical},
			{"ahead", CommitAhead},
			{"behind", CommitBehind},
			{"diverged", CommitDiverged},
		}
		for _, tc := range statuses {
			t.Run(tc.status, func(t *testing.T) {
				var rec refsTestRecorder
				h := newRefsTestHarness(t, func(w http.ResponseWriter, r *http.Request) {
					rec.capture(r)
					w.Header().Set("ETag", `"etag-1"`)
					refsTestWriteJSON(w, http.StatusOK, `{"status":"`+tc.status+`","commits":[],"files":[]}`)
				}, nil)
				got, err := h.view.CompareCommits(context.Background(), base, head)
				if err != nil {
					t.Fatalf("CompareCommits() error = %v, want nil", err)
				}
				if got != tc.want {
					t.Errorf("CompareCommits() = %q, want %q", got, tc.want)
				}
				reqs := rec.all()
				if len(reqs) != 1 {
					t.Fatalf("requests = %d, want 1", len(reqs))
				}
				if reqs[0].method != http.MethodGet || reqs[0].path != path {
					t.Errorf("request = %s %s, want GET %s", reqs[0].method, reqs[0].path, path)
				}
			})
		}
	})

	t.Run("consecutive calls send no conditional header", func(t *testing.T) {
		var rec refsTestRecorder
		h := newRefsTestHarness(t, func(w http.ResponseWriter, r *http.Request) {
			rec.capture(r)
			w.Header().Set("ETag", `"etag-1"`)
			refsTestWriteJSON(w, http.StatusOK, `{"status":"ahead"}`)
		}, nil)
		for i := 0; i < 2; i++ {
			if _, err := h.view.CompareCommits(context.Background(), base, head); err != nil {
				t.Fatalf("CompareCommits call %d error = %v, want nil", i+1, err)
			}
		}
		reqs := rec.all()
		if len(reqs) != 2 {
			t.Fatalf("requests = %d, want 2", len(reqs))
		}
		for i, req := range reqs {
			if got := req.header.Get("If-None-Match"); got != "" {
				t.Errorf("request %d If-None-Match = %q, want empty", i+1, got)
			}
		}
	})

	t.Run("sends per_page one and page two", func(t *testing.T) {
		var rec refsTestRecorder
		var rawQuery string
		h := newRefsTestHarness(t, func(w http.ResponseWriter, r *http.Request) {
			rec.capture(r)
			rawQuery = r.URL.RawQuery
			refsTestWriteJSON(w, http.StatusOK, `{"status":"ahead"}`)
		}, nil)
		if _, err := h.view.CompareCommits(context.Background(), base, head); err != nil {
			t.Fatalf("CompareCommits() error = %v, want nil", err)
		}
		if rawQuery != "page=2&per_page=1" {
			t.Errorf("query = %q, want page=2&per_page=1", rawQuery)
		}
	})

	t.Run("missing commit is not found", func(t *testing.T) {
		h := newRefsTestHarness(t, func(w http.ResponseWriter, r *http.Request) {
			if r.Method != http.MethodGet {
				t.Errorf("method = %s, want GET", r.Method)
			}
			refsTestWriteJSON(w, http.StatusNotFound, `{"message":"Not Found"}`)
		}, nil)
		_, err := h.view.CompareCommits(context.Background(), base, head)
		ghErr := refsTestError(t, err)
		if ghErr.Kind != NotFound || ghErr.Status != http.StatusNotFound {
			t.Errorf("error = %+v, want not-found with 404", ghErr)
		}
	})

	t.Run("unknown status is github error", func(t *testing.T) {
		h := newRefsTestHarness(t, func(w http.ResponseWriter, r *http.Request) {
			refsTestWriteJSON(w, http.StatusOK, `{"status":"sideways"}`)
		}, nil)
		_, err := h.view.CompareCommits(context.Background(), base, head)
		ghErr := refsTestError(t, err)
		if ghErr.Kind != GitHub {
			t.Errorf("error = %+v, want github-error", ghErr)
		}
	})

	t.Run("5xx is retried then succeeds", func(t *testing.T) {
		var rec refsTestRecorder
		var attempts atomic.Int32
		h := newRefsTestHarness(t, func(w http.ResponseWriter, r *http.Request) {
			rec.capture(r)
			if attempts.Add(1) < 3 {
				refsTestWriteJSON(w, http.StatusBadGateway, `{"message":"Server Error"}`)
				return
			}
			refsTestWriteJSON(w, http.StatusOK, `{"status":"behind"}`)
		}, nil)
		got, err := h.view.CompareCommits(context.Background(), base, head)
		if err != nil {
			t.Fatalf("CompareCommits() error = %v, want nil", err)
		}
		if got != CommitBehind {
			t.Errorf("CompareCommits() = %q, want %q", got, CommitBehind)
		}
		if attempts.Load() != 3 {
			t.Errorf("attempts = %d, want 3", attempts.Load())
		}
		if len(rec.matching(http.MethodGet, path)) != 3 {
			t.Errorf("GET requests = %d, want 3", len(rec.matching(http.MethodGet, path)))
		}
	})
}
