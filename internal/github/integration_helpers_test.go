package github

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/wangzw/merge-train/internal/metrics"
)

type integrationClock struct {
	mu  sync.Mutex
	now time.Time
}

func newIntegrationClock() *integrationClock {
	return &integrationClock{now: time.Unix(1700000000, 0)}
}

func (c *integrationClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *integrationClock) Advance(d time.Duration) {
	c.mu.Lock()
	c.now = c.now.Add(d)
	c.mu.Unlock()
}

type integrationPendingWait struct {
	d  time.Duration
	ch chan time.Time
}

type integrationAfter struct {
	mu      sync.Mutex
	clock   *integrationClock
	auto    bool
	calls   []time.Duration
	pending []integrationPendingWait
	called  chan time.Duration
}

func newIntegrationAfter(clock *integrationClock, auto bool) *integrationAfter {
	return &integrationAfter{clock: clock, auto: auto, called: make(chan time.Duration, 64)}
}

func (a *integrationAfter) After(d time.Duration) <-chan time.Time {
	a.mu.Lock()
	a.calls = append(a.calls, d)
	auto := a.auto
	ch := make(chan time.Time, 1)
	if auto {
		a.clock.Advance(d)
		ch <- a.clock.Now()
	} else {
		a.pending = append(a.pending, integrationPendingWait{d: d, ch: ch})
	}
	a.mu.Unlock()
	select {
	case a.called <- d:
	default:
	}
	return ch
}

func (a *integrationAfter) nextCall(t *testing.T) time.Duration {
	t.Helper()
	select {
	case d := <-a.called:
		return d
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for gate wait call")
		return 0
	}
}

func (a *integrationAfter) releaseNext(t *testing.T) {
	t.Helper()
	a.mu.Lock()
	if len(a.pending) == 0 {
		a.mu.Unlock()
		t.Fatal("no pending gate wait to release")
		return
	}
	wait := a.pending[0]
	a.pending = a.pending[1:]
	a.mu.Unlock()
	a.clock.Advance(wait.d)
	wait.ch <- a.clock.Now()
}

func (a *integrationAfter) recorded() []time.Duration {
	a.mu.Lock()
	defer a.mu.Unlock()
	return append([]time.Duration(nil), a.calls...)
}

type integrationRequest struct {
	method string
	path   string
	query  string
	header http.Header
	body   string
	status int
}

type integrationServer struct {
	server   *httptest.Server
	mu       sync.Mutex
	requests []integrationRequest
}

type integrationStatusWriter struct {
	http.ResponseWriter
	wrote  bool
	server *integrationServer
	idx    int
}

func (w *integrationStatusWriter) setStatus(status int) {
	if w.wrote {
		return
	}
	w.wrote = true
	w.server.mu.Lock()
	w.server.requests[w.idx].status = status
	w.server.mu.Unlock()
}

func (w *integrationStatusWriter) WriteHeader(status int) {
	w.setStatus(status)
	w.ResponseWriter.WriteHeader(status)
}

func (w *integrationStatusWriter) Write(p []byte) (int, error) {
	if !w.wrote {
		w.setStatus(http.StatusOK)
	}
	return w.ResponseWriter.Write(p)
}

func newIntegrationServer(t *testing.T, handler http.HandlerFunc) *integrationServer {
	t.Helper()
	s := &integrationServer{}
	s.server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		if r.Body != nil {
			_ = r.Body.Close()
		}
		r.Body = io.NopCloser(bytes.NewReader(body))
		rec := integrationRequest{
			method: r.Method,
			path:   r.URL.Path,
			query:  r.URL.RawQuery,
			header: r.Header.Clone(),
			body:   string(body),
			status: http.StatusOK,
		}
		s.mu.Lock()
		s.requests = append(s.requests, rec)
		idx := len(s.requests) - 1
		s.mu.Unlock()
		handler(&integrationStatusWriter{ResponseWriter: w, server: s, idx: idx}, r)
	}))
	t.Cleanup(s.server.Close)
	return s
}

func (s *integrationServer) URL() string {
	return s.server.URL
}

func (s *integrationServer) count() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.requests)
}

func (s *integrationServer) snapshot() []integrationRequest {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]integrationRequest, len(s.requests))
	for i, req := range s.requests {
		out[i] = req
		out[i].header = req.header.Clone()
	}
	return out
}

func (s *integrationServer) snapshotPath(path string) []integrationRequest {
	all := s.snapshot()
	var out []integrationRequest
	for _, req := range all {
		if req.path == path {
			out = append(out, req)
		}
	}
	return out
}

func integrationWriteJSON(w http.ResponseWriter, status int, body string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_, _ = io.WriteString(w, body)
}

func integrationStatuses(reqs []integrationRequest) []int {
	out := make([]int, len(reqs))
	for i, req := range reqs {
		out[i] = req.status
	}
	return out
}

func integrationConditionals(reqs []integrationRequest) []string {
	out := make([]string, len(reqs))
	for i, req := range reqs {
		out[i] = req.header.Get("If-None-Match")
	}
	return out
}

type integrationTokenSource struct {
	mu    sync.Mutex
	token string
	err   error
	calls int
}

func (s *integrationTokenSource) Token(context.Context) (string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.calls++
	if s.err != nil {
		return "", s.err
	}
	return s.token, nil
}

func (s *integrationTokenSource) SetToken(token string) {
	s.mu.Lock()
	s.token = token
	s.mu.Unlock()
}

func (s *integrationTokenSource) SetError(err error) {
	s.mu.Lock()
	s.err = err
	s.mu.Unlock()
}

func (s *integrationTokenSource) Calls() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.calls
}

func integrationTokenDigest(token string) string {
	sum := sha256.Sum256([]byte(token))
	return hex.EncodeToString(sum[:])
}

type integrationSample struct {
	name    string
	labels  metrics.Labels
	seconds float64
}

type integrationRecorder struct {
	mu      sync.Mutex
	samples []integrationSample
}

func (r *integrationRecorder) RecordHistogram(name string, labels metrics.Labels, seconds float64) {
	copied := make(metrics.Labels, len(labels))
	for k, v := range labels {
		copied[k] = v
	}
	r.mu.Lock()
	r.samples = append(r.samples, integrationSample{name: name, labels: copied, seconds: seconds})
	r.mu.Unlock()
}

func (r *integrationRecorder) snapshot() []integrationSample {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([]integrationSample, len(r.samples))
	for i, sample := range r.samples {
		labels := make(metrics.Labels, len(sample.labels))
		for k, v := range sample.labels {
			labels[k] = v
		}
		out[i] = integrationSample{name: sample.name, labels: labels, seconds: sample.seconds}
	}
	return out
}

func integrationAssertSample(t *testing.T, sample integrationSample, method, outcome string, seconds float64) {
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
		t.Fatalf("labels = %v, want method and outcome only", sample.labels)
	}
	if math.Abs(sample.seconds-seconds) > 1e-9 {
		t.Fatalf("duration = %v, want %v", sample.seconds, seconds)
	}
}

func newIntegrationFactory(t *testing.T, srv *integrationServer, clock *integrationClock, after *integrationAfter, mutate func(*Config)) Factory {
	t.Helper()
	cfg := Config{
		Owner:   "owner",
		Repo:    "repo",
		BaseURL: srv.URL(),
		Token:   "integration-default-token",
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
	return f
}

type integrationGateState struct {
	remaining      int64
	limit          int64
	reserve        int64
	tokens         float64
	resetAt        time.Time
	resetPending   bool
	resource       string
	secondaryUntil time.Time
	backoffAttempt int
	backoff        time.Duration
	backoffUntil   time.Time
	probeInFlight  bool
	lastRefill     time.Time
}

func integrationGateSnapshot(f Factory) integrationGateState {
	g := f.(*factory).gate
	g.mu.Lock()
	defer g.mu.Unlock()
	return integrationGateState{
		remaining:      g.remaining,
		limit:          g.limit,
		reserve:        g.reserve,
		tokens:         g.tokens,
		resetAt:        g.resetAt,
		resetPending:   g.resetPending,
		resource:       g.resource,
		secondaryUntil: g.secondaryUntil,
		backoffAttempt: g.backoffAttempt,
		backoff:        g.backoff,
		backoffUntil:   g.backoffUntil,
		probeInFlight:  g.probeInFlight,
		lastRefill:     g.lastRefill,
	}
}

func integrationCacheKeys(f Factory) []string {
	cache := f.(*factory).cache
	cache.mu.Lock()
	defer cache.mu.Unlock()
	keys := make([]string, 0, len(cache.items))
	for key := range cache.items {
		keys = append(keys, key)
	}
	return keys
}
