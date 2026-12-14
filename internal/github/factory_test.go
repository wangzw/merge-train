package github

import (
	"context"
	"fmt"
	"net/http"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// TestFactoryViewsShareState checks views share the ETag cache, rate-limit
// gate, and global budget.
func TestFactoryViewsShareState(t *testing.T) {
	t.Run("shared ETag cache", func(t *testing.T) {
		var (
			mu     sync.Mutex
			ifNone []string
		)
		h := newPipeTestHarness(t, func(w http.ResponseWriter, r *http.Request) {
			mu.Lock()
			ifNone = append(ifNone, r.Header.Get("If-None-Match"))
			mu.Unlock()
			if r.Header.Get("If-None-Match") == `"e1"` {
				w.WriteHeader(http.StatusNotModified)
				return
			}
			w.Header().Set("ETag", `"e1"`)
			pipeTestWriteJSON(w, http.StatusOK, `{"value":"shared"}`)
		}, nil)
		other := h.factory.View("other").(*clientView)
		var first struct{ Value string }
		if err := h.view.getJSON(context.Background(), "CheckRuns", "/repos/owner/repo/commits/abc/check-runs", nil, true, &first); err != nil {
			t.Fatalf("first view getJSON() error = %v, want nil", err)
		}
		var second struct{ Value string }
		if err := other.getJSON(context.Background(), "CheckRuns", "/repos/owner/repo/commits/abc/check-runs", nil, true, &second); err != nil {
			t.Fatalf("second view getJSON() error = %v, want nil", err)
		}
		if first.Value != "shared" || second.Value != "shared" {
			t.Fatalf("values = %q/%q, want shared/shared", first.Value, second.Value)
		}
		mu.Lock()
		got := append([]string(nil), ifNone...)
		mu.Unlock()
		if len(got) != 2 || got[0] != "" || got[1] != `"e1"` {
			t.Fatalf("If-None-Match headers = %v, want [\"\", e1]", got)
		}
	})

	t.Run("shared rate-limit gate", func(t *testing.T) {
		var requests atomic.Int32
		h := newPipeTestHarness(t, func(w http.ResponseWriter, r *http.Request) {
			if requests.Add(1) == 1 {
				w.Header().Set("Retry-After", "30")
				pipeTestWriteJSON(w, http.StatusTooManyRequests, `{"message":"rate limited"}`)
				return
			}
			pipeTestWriteJSON(w, http.StatusOK, `{"value":"ok"}`)
		}, nil)
		var out struct{ Value string }
		err := h.view.getJSON(context.Background(), "CheckRuns", "/repos/owner/repo/commits/abc/check-runs", nil, false, &out)
		if kind, ok := KindOf(err); !ok || kind != RateLimited {
			t.Fatalf("first view error = %v, want rate-limited", err)
		}
		other := h.factory.View("other").(*clientView)
		out.Value = ""
		if err := other.getJSON(context.Background(), "CheckRuns", "/repos/owner/repo/commits/abc/check-runs", nil, false, &out); err != nil {
			t.Fatalf("second view getJSON() error = %v, want nil", err)
		}
		if out.Value != "ok" {
			t.Fatalf("second view value = %q, want ok", out.Value)
		}
		if requests.Load() != 2 {
			t.Fatalf("requests = %d, want 2", requests.Load())
		}
		foundWait := false
		for _, d := range h.after.recorded() {
			if d == 30*time.Second {
				foundWait = true
			}
		}
		if !foundWait {
			t.Fatalf("gate waits = %v, want shared 30s wait", h.after.recorded())
		}
	})

	t.Run("shared global budget", func(t *testing.T) {
		var requests atomic.Int32
		h := newPipeTestHarness(t, func(w http.ResponseWriter, r *http.Request) {
			requests.Add(1)
			pipeTestWriteJSON(w, http.StatusOK, `{"value":"ok"}`)
		}, func(cfg *Config) {
			cfg.Budget = Budget{perTick: 10, limit: 5, reserve: 2}
		})
		for i := 0; i < 3; i++ {
			view := h.factory.View(fmt.Sprintf("target-%d", i)).(*clientView)
			var out struct{ Value string }
			if err := view.getJSON(context.Background(), "BranchHead", "/repos/owner/repo/commits/abc", nil, false, &out); err != nil {
				t.Fatalf("view %d getJSON() error = %v, want nil", i, err)
			}
		}
		view := h.factory.View("target-final").(*clientView)
		var out struct{ Value string }
		err := view.getJSON(context.Background(), "BranchHead", "/repos/owner/repo/commits/abc", nil, false, &out)
		if kind, ok := KindOf(err); !ok || kind != RateLimited {
			t.Fatalf("over-budget error = %v, want rate-limited", err)
		}
		if requests.Load() != 3 {
			t.Fatalf("requests = %d, want 3", requests.Load())
		}
	})
}

// TestFactoryPerViewTickReset checks each view has an independent per-tick
// counter and a new view starts from zero.
func TestFactoryPerViewTickReset(t *testing.T) {
	var requests atomic.Int32
	h := newPipeTestHarness(t, func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		pipeTestWriteJSON(w, http.StatusOK, `{"value":"ok"}`)
	}, func(cfg *Config) {
		cfg.Budget = Budget{perTick: 2, limit: 1000, reserve: 10}
	})
	var out struct{ Value string }
	for i := 0; i < 2; i++ {
		if err := h.view.getJSON(context.Background(), "CheckRuns", "/repos/owner/repo/commits/abc/check-runs", nil, false, &out); err != nil {
			t.Fatalf("view call %d error = %v, want nil", i+1, err)
		}
	}
	err := h.view.getJSON(context.Background(), "CheckRuns", "/repos/owner/repo/commits/abc/check-runs", nil, false, &out)
	if kind, ok := KindOf(err); !ok || kind != RateLimited {
		t.Fatalf("third call error = %v, want rate-limited", err)
	}
	if requests.Load() != 2 {
		t.Fatalf("requests after third call = %d, want 2", requests.Load())
	}
	fresh := h.factory.View("main").(*clientView)
	if err := fresh.getJSON(context.Background(), "CheckRuns", "/repos/owner/repo/commits/abc/check-runs", nil, false, &out); err != nil {
		t.Fatalf("fresh view error = %v, want nil", err)
	}
	if requests.Load() != 3 {
		t.Fatalf("requests after fresh view = %d, want 3", requests.Load())
	}
	err = h.view.getJSON(context.Background(), "CheckRuns", "/repos/owner/repo/commits/abc/check-runs", nil, false, &out)
	if kind, ok := KindOf(err); !ok || kind != RateLimited {
		t.Fatalf("exhausted view error = %v, want rate-limited", err)
	}
	if requests.Load() != 3 {
		t.Fatalf("requests after exhausted view = %d, want 3", requests.Load())
	}
}

// TestFactoryDiscoverySkipsTick checks discovery methods do not consume the
// per-view tick budget while judgment methods do.
func TestFactoryDiscoverySkipsTick(t *testing.T) {
	var requests atomic.Int32
	h := newPipeTestHarness(t, func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		pipeTestWriteJSON(w, http.StatusOK, `{"value":"ok"}`)
	}, func(cfg *Config) {
		cfg.Budget = Budget{perTick: 1, limit: 1000, reserve: 10}
	})
	var out struct{ Value string }
	for i := 0; i < 2; i++ {
		if err := h.view.getJSON(context.Background(), "Runners", "/repos/owner/repo/actions/runners", nil, false, &out); err != nil {
			t.Fatalf("discovery call %d error = %v, want nil", i+1, err)
		}
	}
	if h.view.tick.count() != 0 {
		t.Fatalf("tick count after discovery = %d, want 0", h.view.tick.count())
	}
	if err := h.view.getJSON(context.Background(), "BranchHead", "/repos/owner/repo/commits/abc", nil, false, &out); err != nil {
		t.Fatalf("judgment call error = %v, want nil", err)
	}
	if h.view.tick.count() != 1 {
		t.Fatalf("tick count after judgment = %d, want 1", h.view.tick.count())
	}
	err := h.view.getJSON(context.Background(), "BranchHead", "/repos/owner/repo/commits/abc", nil, false, &out)
	if kind, ok := KindOf(err); !ok || kind != RateLimited {
		t.Fatalf("second judgment error = %v, want rate-limited", err)
	}
	if requests.Load() != 3 {
		t.Fatalf("requests = %d, want 3", requests.Load())
	}
}

// TestFactoryConcurrentViews checks concurrent calls across views share state
// safely and return consistent results.
func TestFactoryConcurrentViews(t *testing.T) {
	const workers = 8
	var requests atomic.Int32
	h := newPipeTestHarness(t, func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		if r.Header.Get("If-None-Match") == `"e1"` {
			w.WriteHeader(http.StatusNotModified)
			return
		}
		w.Header().Set("ETag", `"e1"`)
		pipeTestWriteJSON(w, http.StatusOK, `{"value":"consistent"}`)
	}, nil)
	views := make([]*clientView, workers)
	for i := range views {
		views[i] = h.factory.View(fmt.Sprintf("target-%d", i)).(*clientView)
	}
	var wg sync.WaitGroup
	results := make([]string, workers)
	errs := make([]error, workers)
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			var out struct{ Value string }
			errs[i] = views[i].getJSON(context.Background(), "CheckRuns", "/repos/owner/repo/commits/abc/check-runs", nil, true, &out)
			results[i] = out.Value
		}(i)
	}
	wg.Wait()
	for i := 0; i < workers; i++ {
		if errs[i] != nil {
			t.Errorf("worker %d error = %v, want nil", i, errs[i])
		}
		if results[i] != "consistent" {
			t.Errorf("worker %d result = %q, want consistent", i, results[i])
		}
	}
	if requests.Load() != workers {
		t.Fatalf("requests = %d, want %d", requests.Load(), workers)
	}
}
