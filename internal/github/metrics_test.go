package github

import (
	"context"
	"errors"
	"math"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/wangzw/merge-train/internal/metrics"
)

type pipeTestSample struct {
	name    string
	labels  metrics.Labels
	seconds float64
}

type pipeTestRecorder struct {
	mu      sync.Mutex
	samples []pipeTestSample
}

func (r *pipeTestRecorder) RecordHistogram(name string, labels metrics.Labels, seconds float64) {
	copied := make(metrics.Labels, len(labels))
	for k, v := range labels {
		copied[k] = v
	}
	r.mu.Lock()
	r.samples = append(r.samples, pipeTestSample{name: name, labels: copied, seconds: seconds})
	r.mu.Unlock()
}

func (r *pipeTestRecorder) snapshot() []pipeTestSample {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([]pipeTestSample, len(r.samples))
	for i, sample := range r.samples {
		labels := make(metrics.Labels, len(sample.labels))
		for k, v := range sample.labels {
			labels[k] = v
		}
		out[i] = pipeTestSample{name: sample.name, labels: labels, seconds: sample.seconds}
	}
	return out
}

func metricsTestAssertSample(t *testing.T, sample pipeTestSample, method, outcome string, seconds float64) {
	t.Helper()
	if sample.name != githubRequestDurationMetric {
		t.Fatalf("metric name = %q, want %q", sample.name, githubRequestDurationMetric)
	}
	if sample.labels["method"] != method {
		t.Fatalf("method label = %q, want %q", sample.labels["method"], method)
	}
	if sample.labels["outcome"] != outcome {
		t.Fatalf("outcome label = %q, want %q", sample.labels["outcome"], outcome)
	}
	if len(sample.labels) != 2 {
		t.Fatalf("labels = %v, want exactly method and outcome", sample.labels)
	}
	if math.Abs(sample.seconds-seconds) > 1e-9 {
		t.Fatalf("duration = %v, want %v", sample.seconds, seconds)
	}
}

// TestMetricsRequestDurationAndOutcomes checks histogram method, outcome, and
// injected duration for success, error, and 304 responses.
func TestMetricsRequestDurationAndOutcomes(t *testing.T) {
	t.Run("success and error outcomes", func(t *testing.T) {
		clock := newPipeTestClock()
		after := newPipeTestAfter(clock)
		rec := &pipeTestRecorder{}
		h := newPipeTestHarness(t, func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == "/ok" {
				clock.Advance(250 * time.Millisecond)
				pipeTestWriteJSON(w, http.StatusOK, `{"value":"ok"}`)
				return
			}
			clock.Advance(150 * time.Millisecond)
			pipeTestWriteJSON(w, http.StatusNotFound, `{"message":"missing"}`)
		}, func(cfg *Config) {
			cfg.Now = clock.Now
			cfg.After = after.After
			cfg.Recorder = rec
		})
		var out struct{ Value string }
		if err := h.view.getJSON(context.Background(), "BranchHead", "/ok", nil, false, &out); err != nil {
			t.Fatalf("getJSON(/ok) error = %v, want nil", err)
		}
		err := h.view.getJSON(context.Background(), "CheckRuns", "/missing", nil, false, &out)
		if kind, ok := KindOf(err); !ok || kind != NotFound {
			t.Fatalf("getJSON(/missing) error = %v, want not-found", err)
		}
		samples := rec.snapshot()
		if len(samples) != 2 {
			t.Fatalf("samples = %d, want 2", len(samples))
		}
		metricsTestAssertSample(t, samples[0], "BranchHead", "ok", 0.25)
		metricsTestAssertSample(t, samples[1], "CheckRuns", "error", 0.15)
	})

	t.Run("304 outcome is ok", func(t *testing.T) {
		clock := newPipeTestClock()
		after := newPipeTestAfter(clock)
		rec := &pipeTestRecorder{}
		h := newPipeTestHarness(t, func(w http.ResponseWriter, r *http.Request) {
			if r.Header.Get("If-None-Match") == `"e1"` {
				clock.Advance(50 * time.Millisecond)
				w.WriteHeader(http.StatusNotModified)
				return
			}
			clock.Advance(100 * time.Millisecond)
			w.Header().Set("ETag", `"e1"`)
			pipeTestWriteJSON(w, http.StatusOK, `{"value":"ok"}`)
		}, func(cfg *Config) {
			cfg.Now = clock.Now
			cfg.After = after.After
			cfg.Recorder = rec
		})
		var out struct{ Value string }
		for i := 0; i < 2; i++ {
			if err := h.view.getJSON(context.Background(), "RequiredChecks", "/repos/owner/repo/branches/main/protection", nil, true, &out); err != nil {
				t.Fatalf("getJSON() call %d error = %v, want nil", i+1, err)
			}
		}
		samples := rec.snapshot()
		if len(samples) != 2 {
			t.Fatalf("samples = %d, want 2", len(samples))
		}
		metricsTestAssertSample(t, samples[0], "RequiredChecks", "ok", 0.1)
		metricsTestAssertSample(t, samples[1], "RequiredChecks", "ok", 0.05)
	})

	t.Run("frozen injected clock records zero duration", func(t *testing.T) {
		clock := newPipeTestClock()
		after := newPipeTestAfter(clock)
		rec := &pipeTestRecorder{}
		h := newPipeTestHarness(t, func(w http.ResponseWriter, r *http.Request) {
			pipeTestWriteJSON(w, http.StatusOK, `{"value":"ok"}`)
		}, func(cfg *Config) {
			cfg.Now = clock.Now
			cfg.After = after.After
			cfg.Recorder = rec
		})
		var out struct{ Value string }
		if err := h.view.getJSON(context.Background(), "BranchHead", "/ok", nil, false, &out); err != nil {
			t.Fatalf("getJSON() error = %v, want nil", err)
		}
		samples := rec.snapshot()
		if len(samples) != 1 {
			t.Fatalf("samples = %d, want 1", len(samples))
		}
		metricsTestAssertSample(t, samples[0], "BranchHead", "ok", 0)
	})

	t.Run("CompareCommits success records ok outcome", func(t *testing.T) {
		clock := newPipeTestClock()
		after := newPipeTestAfter(clock)
		rec := &pipeTestRecorder{}
		h := newPipeTestHarness(t, func(w http.ResponseWriter, r *http.Request) {
			clock.Advance(50 * time.Millisecond)
			pipeTestWriteJSON(w, http.StatusOK, `{"status":"ahead","commits":[],"files":[]}`)
		}, func(cfg *Config) {
			cfg.Now = clock.Now
			cfg.After = after.After
			cfg.Recorder = rec
		})
		relation, err := h.view.CompareCommits(context.Background(),
			"1111111111111111111111111111111111111111",
			"2222222222222222222222222222222222222222")
		if err != nil {
			t.Fatalf("CompareCommits() error = %v, want nil", err)
		}
		if relation != CommitAhead {
			t.Fatalf("CompareCommits() = %q, want %q", relation, CommitAhead)
		}
		samples := rec.snapshot()
		if len(samples) != 1 {
			t.Fatalf("samples = %d, want 1", len(samples))
		}
		metricsTestAssertSample(t, samples[0], "CompareCommits", "ok", 0.05)
	})
}

// TestMetricsRequiredChecksNotDeclared checks RequiredChecks source-not-declared
// fallbacks record not_declared while permission and other requests keep error.
func TestMetricsRequiredChecksNotDeclared(t *testing.T) {
	const (
		protectionPath = "/repos/owner/repo/branches/main/protection"
		rulesetPath    = "/repos/owner/repo/rules/branches/main"
		planLimited    = `{"message":"Upgrade to GitHub Pro or make this repository public to enable this feature."}`
	)

	t.Run("branch protection 404 records not_declared and ruleset ok", func(t *testing.T) {
		clock := newPipeTestClock()
		after := newPipeTestAfter(clock)
		rec := &pipeTestRecorder{}
		h := newPipeTestHarness(t, func(w http.ResponseWriter, r *http.Request) {
			switch r.URL.Path {
			case protectionPath:
				clock.Advance(100 * time.Millisecond)
				pipeTestWriteJSON(w, http.StatusNotFound, `{"message":"Branch not protected"}`)
			case rulesetPath:
				clock.Advance(50 * time.Millisecond)
				pipeTestWriteJSON(w, http.StatusOK, `{"rules":[{"type":"creation","parameters":{}}]}`)
			default:
				pipeTestWriteJSON(w, http.StatusNotFound, `{"message":"Not Found"}`)
			}
		}, func(cfg *Config) {
			cfg.Now = clock.Now
			cfg.After = after.After
			cfg.Recorder = rec
		})
		got, err := h.view.RequiredChecks(context.Background(), "main")
		if err != nil {
			t.Fatalf("RequiredChecks() error = %v, want nil", err)
		}
		if !got.All || len(got.Checks) != 0 {
			t.Fatalf("RequiredChecks() = %#v, want All=true with no checks", got)
		}
		samples := rec.snapshot()
		if len(samples) != 2 {
			t.Fatalf("samples = %d, want 2", len(samples))
		}
		metricsTestAssertSample(t, samples[0], "RequiredChecks", "not_declared", 0.1)
		metricsTestAssertSample(t, samples[1], "RequiredChecks", "ok", 0.05)
		for i, sample := range samples {
			if sample.labels["outcome"] == "error" {
				t.Fatalf("sample %d outcome = error, want no error sample", i)
			}
		}
	})

	t.Run("ruleset plan-unavailable 403 records not_declared", func(t *testing.T) {
		clock := newPipeTestClock()
		after := newPipeTestAfter(clock)
		rec := &pipeTestRecorder{}
		h := newPipeTestHarness(t, func(w http.ResponseWriter, r *http.Request) {
			switch r.URL.Path {
			case protectionPath:
				clock.Advance(100 * time.Millisecond)
				pipeTestWriteJSON(w, http.StatusOK, `{"required_status_checks":{}}`)
			case rulesetPath:
				clock.Advance(50 * time.Millisecond)
				pipeTestWriteJSON(w, http.StatusForbidden, planLimited)
			default:
				pipeTestWriteJSON(w, http.StatusNotFound, `{"message":"Not Found"}`)
			}
		}, func(cfg *Config) {
			cfg.Now = clock.Now
			cfg.After = after.After
			cfg.Recorder = rec
		})
		got, err := h.view.RequiredChecks(context.Background(), "main")
		if err != nil {
			t.Fatalf("RequiredChecks() error = %v, want nil", err)
		}
		if !got.All || len(got.Checks) != 0 {
			t.Fatalf("RequiredChecks() = %#v, want All=true with no checks", got)
		}
		samples := rec.snapshot()
		if len(samples) != 2 {
			t.Fatalf("samples = %d, want 2", len(samples))
		}
		metricsTestAssertSample(t, samples[0], "RequiredChecks", "ok", 0.1)
		metricsTestAssertSample(t, samples[1], "RequiredChecks", "not_declared", 0.05)
	})

	t.Run("permission 403 records error", func(t *testing.T) {
		clock := newPipeTestClock()
		after := newPipeTestAfter(clock)
		rec := &pipeTestRecorder{}
		h := newPipeTestHarness(t, func(w http.ResponseWriter, r *http.Request) {
			switch r.URL.Path {
			case protectionPath:
				clock.Advance(100 * time.Millisecond)
				pipeTestWriteJSON(w, http.StatusOK, `{"required_status_checks":{}}`)
			case rulesetPath:
				clock.Advance(50 * time.Millisecond)
				pipeTestWriteJSON(w, http.StatusForbidden, `{"message":"Resource not accessible by integration"}`)
			default:
				pipeTestWriteJSON(w, http.StatusNotFound, `{"message":"Not Found"}`)
			}
		}, func(cfg *Config) {
			cfg.Now = clock.Now
			cfg.After = after.After
			cfg.Recorder = rec
		})
		_, err := h.view.RequiredChecks(context.Background(), "main")
		if kind, ok := KindOf(err); !ok || kind != Auth {
			t.Fatalf("RequiredChecks() error = %v, want auth", err)
		}
		samples := rec.snapshot()
		if len(samples) != 2 {
			t.Fatalf("samples = %d, want 2", len(samples))
		}
		metricsTestAssertSample(t, samples[0], "RequiredChecks", "ok", 0.1)
		metricsTestAssertSample(t, samples[1], "RequiredChecks", "error", 0.05)
	})

	t.Run("branch head 404 records error", func(t *testing.T) {
		clock := newPipeTestClock()
		after := newPipeTestAfter(clock)
		rec := &pipeTestRecorder{}
		h := newPipeTestHarness(t, func(w http.ResponseWriter, r *http.Request) {
			clock.Advance(75 * time.Millisecond)
			pipeTestWriteJSON(w, http.StatusNotFound, `{"message":"Not Found"}`)
		}, func(cfg *Config) {
			cfg.Now = clock.Now
			cfg.After = after.After
			cfg.Recorder = rec
		})
		_, err := h.view.BranchHead(context.Background(), "main")
		if kind, ok := KindOf(err); !ok || kind != NotFound {
			t.Fatalf("BranchHead() error = %v, want not-found", err)
		}
		samples := rec.snapshot()
		if len(samples) != 1 {
			t.Fatalf("samples = %d, want 1", len(samples))
		}
		metricsTestAssertSample(t, samples[0], "BranchHead", "error", 0.075)
	})
}

// TestMetricsRequiredChecksNotDeclaredRealRecorder checks the catalog-backed
// recorder keeps RequiredChecks not_declared fallback samples.
func TestMetricsRequiredChecksNotDeclaredRealRecorder(t *testing.T) {
	const (
		protectionPath = "/repos/owner/repo/branches/main/protection"
		rulesetPath    = "/repos/owner/repo/rules/branches/main"
	)
	clock := newPipeTestClock()
	after := newPipeTestAfter(clock)
	rec, reader := metrics.NewWithMeterProvider(nil)
	h := newPipeTestHarness(t, func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case protectionPath:
			clock.Advance(100 * time.Millisecond)
			pipeTestWriteJSON(w, http.StatusNotFound, `{"message":"Branch not protected"}`)
		case rulesetPath:
			clock.Advance(50 * time.Millisecond)
			pipeTestWriteJSON(w, http.StatusOK, `{"rules":[{"type":"creation","parameters":{}}]}`)
		default:
			pipeTestWriteJSON(w, http.StatusNotFound, `{"message":"Not Found"}`)
		}
	}, func(cfg *Config) {
		cfg.Now = clock.Now
		cfg.After = after.After
		cfg.Recorder = rec
	})
	got, err := h.view.RequiredChecks(context.Background(), "main")
	if err != nil {
		t.Fatalf("RequiredChecks() error = %v, want nil", err)
	}
	if !got.All || len(got.Checks) != 0 {
		t.Fatalf("RequiredChecks() = %#v, want All=true with no checks", got)
	}
	histograms := reader.Histograms()
	var foundNotDeclared, foundOK bool
	for _, hist := range histograms {
		if hist.Name != githubRequestDurationMetric {
			continue
		}
		if hist.Labels["method"] != "RequiredChecks" {
			continue
		}
		switch hist.Labels["outcome"] {
		case "not_declared":
			foundNotDeclared = true
			if hist.Count != 1 {
				t.Fatalf("not_declared count = %d, want 1", hist.Count)
			}
		case "ok":
			foundOK = true
		}
	}
	if !foundNotDeclared {
		t.Fatalf("histograms = %+v, want RequiredChecks outcome=not_declared count=1", histograms)
	}
	if !foundOK {
		t.Fatalf("histograms = %+v, want RequiredChecks outcome=ok", histograms)
	}
}

// TestMetricsRetriesPagesAndWrite checks every retry, page, and write request is
// recorded with the public method name and its own duration.
func TestMetricsRetriesPagesAndWrite(t *testing.T) {
	t.Run("retry attempts exclude backoff wait", func(t *testing.T) {
		clock := newPipeTestClock()
		after := newPipeTestAfter(clock)
		rec := &pipeTestRecorder{}
		var requests atomic.Int32
		h := newPipeTestHarness(t, func(w http.ResponseWriter, r *http.Request) {
			if requests.Add(1) == 1 {
				clock.Advance(100 * time.Millisecond)
				pipeTestWriteJSON(w, http.StatusInternalServerError, `{"message":"boom"}`)
				return
			}
			clock.Advance(200 * time.Millisecond)
			pipeTestWriteJSON(w, http.StatusOK, `{"value":"ok"}`)
		}, func(cfg *Config) {
			cfg.Now = clock.Now
			cfg.After = after.After
			cfg.Recorder = rec
		})
		var out struct{ Value string }
		if err := h.view.getJSON(context.Background(), "WorkflowRuns", "/repos/owner/repo/actions/runs", nil, false, &out); err != nil {
			t.Fatalf("getJSON() error = %v, want nil", err)
		}
		samples := rec.snapshot()
		if len(samples) != 2 {
			t.Fatalf("samples = %d, want 2", len(samples))
		}
		metricsTestAssertSample(t, samples[0], "WorkflowRuns", "error", 0.1)
		metricsTestAssertSample(t, samples[1], "WorkflowRuns", "ok", 0.2)
	})

	t.Run("pagination records each page", func(t *testing.T) {
		clock := newPipeTestClock()
		after := newPipeTestAfter(clock)
		rec := &pipeTestRecorder{}
		h := newPipeTestHarness(t, func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Query().Get("page") == "2" {
				clock.Advance(150 * time.Millisecond)
				pipeTestWriteJSON(w, http.StatusOK, `page-two`)
				return
			}
			clock.Advance(100 * time.Millisecond)
			w.Header().Set("Link", `</repos/owner/repo/commits/abc/check-runs?page=2>; rel="next"`)
			pipeTestWriteJSON(w, http.StatusOK, `page-one`)
		}, func(cfg *Config) {
			cfg.Now = clock.Now
			cfg.After = after.After
			cfg.Recorder = rec
		})
		err := h.view.listJSON(context.Background(), "CheckRuns", "/repos/owner/repo/commits/abc/check-runs", nil, false, func([]byte) error {
			return nil
		})
		if err != nil {
			t.Fatalf("listJSON() error = %v, want nil", err)
		}
		samples := rec.snapshot()
		if len(samples) != 2 {
			t.Fatalf("samples = %d, want 2", len(samples))
		}
		metricsTestAssertSample(t, samples[0], "CheckRuns", "ok", 0.1)
		metricsTestAssertSample(t, samples[1], "CheckRuns", "ok", 0.15)
	})

	t.Run("doWrite uses public method name", func(t *testing.T) {
		clock := newPipeTestClock()
		after := newPipeTestAfter(clock)
		rec := &pipeTestRecorder{}
		h := newPipeTestHarness(t, func(w http.ResponseWriter, r *http.Request) {
			clock.Advance(50 * time.Millisecond)
			w.WriteHeader(http.StatusNoContent)
		}, func(cfg *Config) {
			cfg.Now = clock.Now
			cfg.After = after.After
			cfg.Recorder = rec
		})
		resp, err := h.view.doWrite(context.Background(), "CloseCheckRequest", http.MethodPatch,
			"/repos/owner/repo/pulls/7", nil, map[string]string{"state": "closed"}, true)
		if err != nil {
			t.Fatalf("doWrite() error = %v, want nil", err)
		}
		if resp.Status != http.StatusNoContent {
			t.Fatalf("doWrite() status = %d, want 204", resp.Status)
		}
		samples := rec.snapshot()
		if len(samples) != 1 {
			t.Fatalf("samples = %d, want 1", len(samples))
		}
		metricsTestAssertSample(t, samples[0], "CloseCheckRequest", "ok", 0.05)
	})
}

// TestMetricsGateWaitAndBudget checks gate waits and budget rejections are not
// counted in request durations.
func TestMetricsGateWaitAndBudget(t *testing.T) {
	t.Run("gate wait excluded", func(t *testing.T) {
		clock := newPipeTestClock()
		after := newPipeTestAfter(clock)
		rec := &pipeTestRecorder{}
		var requests atomic.Int32
		h := newPipeTestHarness(t, func(w http.ResponseWriter, r *http.Request) {
			if requests.Add(1) == 1 {
				clock.Advance(100 * time.Millisecond)
				w.Header().Set("Retry-After", "30")
				pipeTestWriteJSON(w, http.StatusTooManyRequests, `{"message":"rate limited"}`)
				return
			}
			clock.Advance(100 * time.Millisecond)
			pipeTestWriteJSON(w, http.StatusOK, `{"value":"ok"}`)
		}, func(cfg *Config) {
			cfg.Now = clock.Now
			cfg.After = after.After
			cfg.Recorder = rec
		})
		var out struct{ Value string }
		err := h.view.getJSON(context.Background(), "BranchHead", "/repos/owner/repo/commits/abc", nil, false, &out)
		if kind, ok := KindOf(err); !ok || kind != RateLimited {
			t.Fatalf("first getJSON() error = %v, want rate-limited", err)
		}
		if err := h.view.getJSON(context.Background(), "BranchHead", "/repos/owner/repo/commits/abc", nil, false, &out); err != nil {
			t.Fatalf("second getJSON() error = %v, want nil", err)
		}
		samples := rec.snapshot()
		if len(samples) != 2 {
			t.Fatalf("samples = %d, want 2", len(samples))
		}
		metricsTestAssertSample(t, samples[0], "BranchHead", "error", 0.1)
		metricsTestAssertSample(t, samples[1], "BranchHead", "ok", 0.1)
	})

	t.Run("budget rejection not recorded", func(t *testing.T) {
		clock := newPipeTestClock()
		after := newPipeTestAfter(clock)
		rec := &pipeTestRecorder{}
		var requests atomic.Int32
		h := newPipeTestHarness(t, func(w http.ResponseWriter, r *http.Request) {
			requests.Add(1)
			clock.Advance(50 * time.Millisecond)
			pipeTestWriteJSON(w, http.StatusOK, `{"value":"ok"}`)
		}, func(cfg *Config) {
			cfg.Now = clock.Now
			cfg.After = after.After
			cfg.Recorder = rec
			cfg.Budget = Budget{perTick: 1, limit: 1000, reserve: 10}
		})
		var out struct{ Value string }
		if err := h.view.getJSON(context.Background(), "BranchHead", "/repos/owner/repo/commits/abc", nil, false, &out); err != nil {
			t.Fatalf("first getJSON() error = %v, want nil", err)
		}
		err := h.view.getJSON(context.Background(), "BranchHead", "/repos/owner/repo/commits/abc", nil, false, &out)
		if kind, ok := KindOf(err); !ok || kind != RateLimited {
			t.Fatalf("second getJSON() error = %v, want rate-limited", err)
		}
		if requests.Load() != 1 {
			t.Fatalf("requests = %d, want 1", requests.Load())
		}
		samples := rec.snapshot()
		if len(samples) != 1 {
			t.Fatalf("samples = %d, want 1", len(samples))
		}
		metricsTestAssertSample(t, samples[0], "BranchHead", "ok", 0.05)
	})
}

// TestMetricsJobLogRedirectChain checks a JobLog redirect chain records one
// sample covering the whole chain.
func TestMetricsJobLogRedirectChain(t *testing.T) {
	clock := newPipeTestClock()
	after := newPipeTestAfter(clock)
	rec := &pipeTestRecorder{}
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		clock.Advance(200 * time.Millisecond)
		_, _ = w.Write([]byte("0123456789"))
	}))
	t.Cleanup(target.Close)
	h := newPipeTestHarness(t, func(w http.ResponseWriter, r *http.Request) {
		clock.Advance(100 * time.Millisecond)
		http.Redirect(w, r, target.URL+"/tail", http.StatusFound)
	}, func(cfg *Config) {
		cfg.Now = clock.Now
		cfg.After = after.After
		cfg.Recorder = rec
	})
	text, err := h.view.getTail(context.Background(), "JobLog", "/repos/owner/repo/actions/jobs/1/logs", 4)
	if err != nil {
		t.Fatalf("getTail() error = %v, want nil", err)
	}
	if text != "6789" {
		t.Fatalf("getTail() text = %q, want 6789", text)
	}
	samples := rec.snapshot()
	if len(samples) != 1 {
		t.Fatalf("samples = %d, want 1", len(samples))
	}
	metricsTestAssertSample(t, samples[0], "JobLog", "ok", 0.3)
}

// TestMetricsTransportErrorAndNilRecorder checks transport failures record an
// error sample and a nil recorder skips recording.
func TestMetricsTransportErrorAndNilRecorder(t *testing.T) {
	t.Run("transport error outcome", func(t *testing.T) {
		clock := newPipeTestClock()
		after := newPipeTestAfter(clock)
		rec := &pipeTestRecorder{}
		h := newPipeTestHarness(t, func(w http.ResponseWriter, r *http.Request) {
			pipeTestWriteJSON(w, http.StatusOK, `{}`)
		}, func(cfg *Config) {
			cfg.Now = clock.Now
			cfg.After = after.After
			cfg.Recorder = rec
			cfg.HTTPClient = &http.Client{Transport: pipeTestRoundTripper(func(*http.Request) (*http.Response, error) {
				clock.Advance(40 * time.Millisecond)
				return nil, errors.New("dial failed")
			})}
		})
		var out map[string]any
		err := h.view.getJSON(context.Background(), "CheckRuns", "/repos/owner/repo/commits/abc/check-runs", nil, false, &out)
		if kind, ok := KindOf(err); !ok || kind != GitHub {
			t.Fatalf("getJSON() error = %v, want github-error", err)
		}
		samples := rec.snapshot()
		if len(samples) != 3 {
			t.Fatalf("samples = %d, want 3 attempts", len(samples))
		}
		for i, sample := range samples {
			if sample.name != githubRequestDurationMetric || sample.labels["method"] != "CheckRuns" || sample.labels["outcome"] != "error" {
				t.Fatalf("sample %d = %+v, want CheckRuns error metric", i, sample)
			}
			metricsTestAssertSample(t, sample, "CheckRuns", "error", 0.04)
		}
	})

	t.Run("nil recorder skips", func(t *testing.T) {
		h := newPipeTestHarness(t, func(w http.ResponseWriter, r *http.Request) {
			pipeTestWriteJSON(w, http.StatusOK, `{"value":"ok"}`)
		}, nil)
		var out struct{ Value string }
		if err := h.view.getJSON(context.Background(), "BranchHead", "/ok", nil, false, &out); err != nil {
			t.Fatalf("getJSON() with nil recorder error = %v, want nil", err)
		}
	})
}
