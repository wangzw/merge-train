package observe

import (
	"context"
	"math"
	nethttp "net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/gin-gonic/gin"

	"github.com/wangzw/merge-train/internal/metrics"
)

type fakeClock struct {
	mu  sync.Mutex
	now time.Time
}

func newFakeClock(now time.Time) *fakeClock {
	return &fakeClock{now: now}
}

func (c *fakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *fakeClock) Advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
}

func (c *fakeClock) After(time.Duration) <-chan time.Time {
	return make(chan time.Time)
}

type recordedHistogram struct {
	name    string
	labels  metrics.Labels
	seconds float64
}

type fakeHistogramRecorder struct {
	mu      sync.Mutex
	samples []recordedHistogram
}

func (r *fakeHistogramRecorder) RecordHistogram(name string, labels metrics.Labels, seconds float64) {
	copied := make(metrics.Labels, len(labels))
	for key, value := range labels {
		copied[key] = value
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.samples = append(r.samples, recordedHistogram{name: name, labels: copied, seconds: seconds})
}

func (r *fakeHistogramRecorder) snapshot() []recordedHistogram {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([]recordedHistogram, len(r.samples))
	copy(out, r.samples)
	return out
}

func newMiddlewareEngine(t *testing.T, opts middlewareOptions, register func(*gin.Engine)) *gin.Engine {
	t.Helper()
	gin.SetMode(gin.TestMode)
	engine := gin.New()
	engine.Use(newObserveMiddleware(opts).Handler)
	register(engine)
	return engine
}

func performRequest(engine *gin.Engine, method, path string, mutate func(*nethttp.Request)) *httptest.ResponseRecorder {
	request := httptest.NewRequest(method, path, nil)
	if mutate != nil {
		mutate(request)
	}
	recorder := httptest.NewRecorder()
	engine.ServeHTTP(recorder, request)
	return recorder
}

func requireSample(t *testing.T, samples []recordedHistogram, index int, name string, labels metrics.Labels, seconds float64) {
	t.Helper()
	if index >= len(samples) {
		t.Fatalf("missing sample %d; got %d samples: %+v", index, len(samples), samples)
	}
	sample := samples[index]
	if sample.name != name {
		t.Errorf("sample[%d].name = %q, want %q", index, sample.name, name)
	}
	if len(sample.labels) != len(labels) {
		t.Errorf("sample[%d].labels = %v, want %v", index, sample.labels, labels)
	}
	for key, want := range labels {
		if sample.labels[key] != want {
			t.Errorf("sample[%d].labels[%q] = %q, want %q", index, key, sample.labels[key], want)
		}
	}
	if math.Abs(sample.seconds-seconds) > 1e-9 {
		t.Errorf("sample[%d].seconds = %v, want %v", index, sample.seconds, seconds)
	}
}

// TestMiddlewareRecordsDurationMinusWait checks operation duration subtracts wait and records both histograms and observe counters.
func TestMiddlewareRecordsDurationMinusWait(t *testing.T) {
	start := time.Date(2026, 12, 14, 10, 0, 0, 0, time.UTC)
	clk := newFakeClock(start)
	recorder := &fakeHistogramRecorder{}
	var calls []requestCall
	opts := middlewareOptions{
		Operations: map[routeKey]string{
			{"GET", "/api/v1/observe/trains/:target/changes"}: "observe.changes",
		},
		Recorder: recorder,
		Clock:    clk,
		OnRequest: func(operation string, status int) {
			calls = append(calls, requestCall{operation: operation, status: status})
		},
	}
	var meterSeen *metrics.WaitMeter
	engine := newMiddlewareEngine(t, opts, func(engine *gin.Engine) {
		engine.GET("/api/v1/observe/trains/:target/changes", func(c *gin.Context) {
			meterSeen = metrics.WaitMeterFrom(c.Request.Context())
			if meterSeen != nil {
				meterSeen.AddWait(2500 * time.Millisecond)
			}
			clk.Advance(3 * time.Second)
			c.String(201, "page")
		})
	})

	response := performRequest(engine, nethttp.MethodGet, "/api/v1/observe/trains/main/changes", nil)
	if response.Code != 201 || response.Body.String() != "page" {
		t.Errorf("response = %d %q, want 201 %q", response.Code, response.Body.String(), "page")
	}
	if meterSeen == nil {
		t.Fatalf("handler did not receive a WaitMeter")
	}
	if meterSeen.Total() != 2500*time.Millisecond {
		t.Errorf("handler WaitMeter total = %v, want 2.5s", meterSeen.Total())
	}
	samples := recorder.snapshot()
	if len(samples) != 2 {
		t.Fatalf("len(samples) = %d, want 2: %+v", len(samples), samples)
	}
	requireSample(t, samples, 0, "merge_train_operation_duration_seconds",
		metrics.Labels{"operation": "observe.changes", "status": "201"}, 0.5)
	requireSample(t, samples, 1, "merge_train_events_wait_seconds",
		metrics.Labels{"operation": "observe.changes"}, 2.5)
	if len(calls) != 1 || calls[0] != (requestCall{operation: "observe.changes", status: 201}) {
		t.Errorf("OnRequest calls = %+v, want one observe.changes 201 call", calls)
	}
}

type requestCall struct {
	operation string
	status    int
}

// TestMiddlewareZeroWaitSampleForTrainEvents checks train.events records a zero wait sample and no observe counter.
func TestMiddlewareZeroWaitSampleForTrainEvents(t *testing.T) {
	clk := newFakeClock(time.Date(2026, 12, 14, 10, 0, 0, 0, time.UTC))
	recorder := &fakeHistogramRecorder{}
	callbackCalled := false
	opts := middlewareOptions{
		Operations: map[routeKey]string{
			{"GET", "/api/v1/trains/:target/events"}: "train.events",
		},
		Recorder: recorder,
		Clock:    clk,
		OnRequest: func(string, int) {
			callbackCalled = true
		},
	}
	engine := newMiddlewareEngine(t, opts, func(engine *gin.Engine) {
		engine.GET("/api/v1/trains/:target/events", func(c *gin.Context) {
			if metrics.WaitMeterFrom(c.Request.Context()) == nil {
				t.Errorf("handler did not receive a WaitMeter")
			}
			clk.Advance(250 * time.Millisecond)
			c.Status(200)
		})
	})

	response := performRequest(engine, nethttp.MethodGet, "/api/v1/trains/main/events", nil)
	if response.Code != 200 {
		t.Errorf("response status = %d, want 200", response.Code)
	}
	samples := recorder.snapshot()
	if len(samples) != 2 {
		t.Fatalf("len(samples) = %d, want 2: %+v", len(samples), samples)
	}
	requireSample(t, samples, 0, "merge_train_operation_duration_seconds",
		metrics.Labels{"operation": "train.events", "status": "200"}, 0.25)
	requireSample(t, samples, 1, "merge_train_events_wait_seconds",
		metrics.Labels{"operation": "train.events"}, 0)
	if callbackCalled {
		t.Errorf("OnRequest was called for a train.* operation")
	}
}

// TestMiddlewareWaitLongerThanElapsedClampsDuration checks duration clamps to zero when wait exceeds elapsed time.
func TestMiddlewareWaitLongerThanElapsedClampsDuration(t *testing.T) {
	clk := newFakeClock(time.Date(2026, 12, 14, 10, 0, 0, 0, time.UTC))
	recorder := &fakeHistogramRecorder{}
	opts := middlewareOptions{
		Operations: map[routeKey]string{
			{"GET", "/api/v1/trains/:target/events"}: "train.events",
		},
		Recorder: recorder,
		Clock:    clk,
	}
	engine := newMiddlewareEngine(t, opts, func(engine *gin.Engine) {
		engine.GET("/api/v1/trains/:target/events", func(c *gin.Context) {
			metrics.WaitMeterFrom(c.Request.Context()).AddWait(2 * time.Second)
			clk.Advance(500 * time.Millisecond)
			c.Status(200)
		})
	})

	response := performRequest(engine, nethttp.MethodGet, "/api/v1/trains/main/events", nil)
	if response.Code != 200 {
		t.Errorf("response status = %d, want 200", response.Code)
	}
	samples := recorder.snapshot()
	if len(samples) != 2 {
		t.Fatalf("len(samples) = %d, want 2: %+v", len(samples), samples)
	}
	requireSample(t, samples, 0, "merge_train_operation_duration_seconds",
		metrics.Labels{"operation": "train.events", "status": "200"}, 0)
	requireSample(t, samples, 1, "merge_train_events_wait_seconds",
		metrics.Labels{"operation": "train.events"}, 2)
}

// TestMiddlewareShadowedWaitMeterNotDoubleCounted checks a shadowed nil wait meter prevents double counting.
func TestMiddlewareShadowedWaitMeterNotDoubleCounted(t *testing.T) {
	clk := newFakeClock(time.Date(2026, 12, 14, 10, 0, 0, 0, time.UTC))
	recorder := &fakeHistogramRecorder{}
	opts := middlewareOptions{
		Operations: map[routeKey]string{
			{"GET", "/api/v1/observe/trains/:target/changes"}: "observe.changes",
		},
		Recorder: recorder,
		Clock:    clk,
	}
	engine := newMiddlewareEngine(t, opts, func(engine *gin.Engine) {
		engine.GET("/api/v1/observe/trains/:target/changes", func(c *gin.Context) {
			ctx := c.Request.Context()
			outer := metrics.WaitMeterFrom(ctx)
			if outer == nil {
				t.Errorf("handler did not receive a WaitMeter")
				return
			}
			innerCtx := metrics.WithWaitMeter(ctx, nil)
			if inner := metrics.WaitMeterFrom(innerCtx); inner != nil {
				t.Errorf("shadowed context kept a WaitMeter")
			} else {
				inner.AddWait(5 * time.Second)
			}
			outer.AddWait(time.Second)
			clk.Advance(2 * time.Second)
			c.Status(200)
		})
	})

	response := performRequest(engine, nethttp.MethodGet, "/api/v1/observe/trains/main/changes", nil)
	if response.Code != 200 {
		t.Errorf("response status = %d, want 200", response.Code)
	}
	samples := recorder.snapshot()
	if len(samples) != 2 {
		t.Fatalf("len(samples) = %d, want 2: %+v", len(samples), samples)
	}
	requireSample(t, samples, 0, "merge_train_operation_duration_seconds",
		metrics.Labels{"operation": "observe.changes", "status": "200"}, 1)
	requireSample(t, samples, 1, "merge_train_events_wait_seconds",
		metrics.Labels{"operation": "observe.changes"}, 1)
}

// TestMiddlewareSkipsNonMeasuredRequests checks watch, static, MCP, internal and unregistered requests are not measured.
func TestMiddlewareSkipsNonMeasuredRequests(t *testing.T) {
	clk := newFakeClock(time.Date(2026, 12, 14, 10, 0, 0, 0, time.UTC))
	recorder := &fakeHistogramRecorder{}
	var calls []requestCall
	var skippedPaths []string
	opts := middlewareOptions{
		Operations: map[routeKey]string{
			{"GET", "/api/v1/trains/:target/watch"}:   "train.watch",
			{"GET", "/api/v1/trains/config"}:          "train.config",
			{"POST", "/mcp/train"}:                    "train.status",
			{"GET", "/api/v1/observe/trains/:target"}: "observe.train",
		},
		Recorder: recorder,
		Clock:    clk,
		OnRequest: func(operation string, status int) {
			calls = append(calls, requestCall{operation: operation, status: status})
		},
		SkipPath: func(path string) bool {
			skippedPaths = append(skippedPaths, path)
			return path == "/mcp/train"
		},
	}
	var meterStates []bool
	engine := newMiddlewareEngine(t, opts, func(engine *gin.Engine) {
		engine.GET("/api/v1/trains/:target/watch", func(c *gin.Context) {
			meterStates = append(meterStates, metrics.WaitMeterFrom(c.Request.Context()) != nil)
			c.String(200, "watch")
		})
		engine.GET("/health", func(c *gin.Context) {
			meterStates = append(meterStates, metrics.WaitMeterFrom(c.Request.Context()) != nil)
			c.String(200, "health")
		})
		engine.POST("/mcp/train", func(c *gin.Context) {
			meterStates = append(meterStates, metrics.WaitMeterFrom(c.Request.Context()) != nil)
			c.String(200, "mcp")
		})
		engine.GET("/api/v1/trains/config", func(c *gin.Context) {
			meterStates = append(meterStates, metrics.WaitMeterFrom(c.Request.Context()) != nil)
			c.String(200, "config")
		})
		engine.GET("/api/v1/observe/trains/:target", func(c *gin.Context) {
			meterStates = append(meterStates, metrics.WaitMeterFrom(c.Request.Context()) != nil)
			clk.Advance(120 * time.Millisecond)
			c.String(200, "train")
		})
	})

	skipped := []struct {
		method string
		path   string
		body   string
	}{
		{
			method: nethttp.MethodGet,
			path:   "/api/v1/trains/main/watch",
			body:   "watch",
		},
		{
			method: nethttp.MethodGet,
			path:   "/health",
			body:   "health",
		},
		{
			method: nethttp.MethodPost,
			path:   "/mcp/train",
			body:   "mcp",
		},
	}
	for _, tc := range skipped {
		response := performRequest(engine, tc.method, tc.path, nil)
		if response.Code != 200 || response.Body.String() != tc.body {
			t.Errorf("%s %s response = %d %q, want 200 %q", tc.method, tc.path, response.Code, response.Body.String(), tc.body)
		}
	}
	internalRequest := httptest.NewRequest(nethttp.MethodGet, "/api/v1/trains/config", nil)
	internalRequest = internalRequest.WithContext(withInternalDispatch(context.Background()))
	internalResponse := httptest.NewRecorder()
	engine.ServeHTTP(internalResponse, internalRequest)
	if internalResponse.Code != 200 || internalResponse.Body.String() != "config" {
		t.Errorf("internal request response = %d %q, want 200 config", internalResponse.Code, internalResponse.Body.String())
	}

	for i, sawMeter := range meterStates {
		if sawMeter {
			t.Errorf("skipped handler %d saw a WaitMeter", i)
		}
	}
	if len(recorder.snapshot()) != 0 {
		t.Errorf("skipped requests recorded samples: %+v", recorder.snapshot())
	}
	if len(calls) != 0 {
		t.Errorf("skipped requests called OnRequest: %+v", calls)
	}
	if len(skippedPaths) != len(skipped)+1 {
		t.Errorf("SkipPath calls = %v, want %d calls", skippedPaths, len(skipped)+1)
	}

	forged := performRequest(engine, nethttp.MethodGet, "/api/v1/observe/trains/main", func(r *nethttp.Request) {
		r.Header.Set("X-Merge-Train-Internal", "true")
		r.Header.Set("X-Internal-Dispatch", "true")
		r.Header.Set("X-Speed-Derived", "true")
	})
	if forged.Code != 200 || forged.Body.String() != "train" {
		t.Errorf("forged-header request response = %d %q, want 200 train", forged.Code, forged.Body.String())
	}
	if meterStates[len(meterStates)-1] != true {
		t.Errorf("handler for external request with forged headers did not receive a WaitMeter")
	}
	samples := recorder.snapshot()
	if len(samples) != 1 {
		t.Fatalf("len(samples) after measured request = %d, want 1: %+v", len(samples), samples)
	}
	requireSample(t, samples, 0, "merge_train_operation_duration_seconds",
		metrics.Labels{"operation": "observe.train", "status": "200"}, 0.12)
	if len(calls) != 1 || calls[0] != (requestCall{operation: "observe.train", status: 200}) {
		t.Errorf("OnRequest calls = %+v, want one observe.train 200 call", calls)
	}
}

// TestMiddlewareObserveCallbackWithNilRecorder checks observe counters still fire when no recorder is supplied.
func TestMiddlewareObserveCallbackWithNilRecorder(t *testing.T) {
	clk := newFakeClock(time.Date(2026, 12, 14, 10, 0, 0, 0, time.UTC))
	var calls []requestCall
	opts := middlewareOptions{
		Operations: map[routeKey]string{
			{"GET", "/api/v1/observe/report"}:  "observe.report",
			{"GET", "/api/v1/observe/metrics"}: "observe.metrics",
		},
		Clock: clk,
		OnRequest: func(operation string, status int) {
			calls = append(calls, requestCall{operation: operation, status: status})
		},
	}
	engine := newMiddlewareEngine(t, opts, func(engine *gin.Engine) {
		engine.GET("/api/v1/observe/report", func(c *gin.Context) {
			if metrics.WaitMeterFrom(c.Request.Context()) == nil {
				t.Errorf("handler did not receive a WaitMeter with nil Recorder")
			}
			c.Status(418)
		})
		engine.GET("/api/v1/observe/metrics", func(c *gin.Context) {
			c.String(200, "metrics")
		})
	})
	first := performRequest(engine, nethttp.MethodGet, "/api/v1/observe/report", nil)
	if first.Code != 418 {
		t.Errorf("report response status = %d, want 418", first.Code)
	}
	second := performRequest(engine, nethttp.MethodGet, "/api/v1/observe/metrics", nil)
	if second.Code != 200 || second.Body.String() != "metrics" {
		t.Errorf("metrics response = %d %q", second.Code, second.Body.String())
	}
	want := []requestCall{
		{operation: "observe.report", status: 418},
		{operation: "observe.metrics", status: 200},
	}
	if len(calls) != len(want) || calls[0] != want[0] || calls[1] != want[1] {
		t.Errorf("OnRequest calls = %+v, want %+v", calls, want)
	}
}

// TestMiddlewareNilClockUsesRealClock checks a missing clock falls back to the real clock.
func TestMiddlewareNilClockUsesRealClock(t *testing.T) {
	recorder := &fakeHistogramRecorder{}
	opts := middlewareOptions{
		Operations: map[routeKey]string{
			{"GET", "/api/v1/observe/trains"}: "observe.trains",
		},
		Recorder: recorder,
	}
	engine := newMiddlewareEngine(t, opts, func(engine *gin.Engine) {
		engine.GET("/api/v1/observe/trains", func(c *gin.Context) {
			c.String(200, "trains")
		})
	})
	response := performRequest(engine, nethttp.MethodGet, "/api/v1/observe/trains", nil)
	if response.Code != 200 || response.Body.String() != "trains" {
		t.Errorf("response = %d %q, want 200 trains", response.Code, response.Body.String())
	}
	samples := recorder.snapshot()
	if len(samples) != 1 {
		t.Fatalf("len(samples) = %d, want 1: %+v", len(samples), samples)
	}
	if samples[0].name != "merge_train_operation_duration_seconds" {
		t.Errorf("sample name = %q", samples[0].name)
	}
	if samples[0].labels["operation"] != "observe.trains" || samples[0].labels["status"] != "200" {
		t.Errorf("sample labels = %v", samples[0].labels)
	}
	if samples[0].seconds < 0 {
		t.Errorf("sample seconds = %v, want non-negative", samples[0].seconds)
	}
}

// TestMiddlewareDoesNotWriteResponse checks the middleware never modifies the response.
func TestMiddlewareDoesNotWriteResponse(t *testing.T) {
	clk := newFakeClock(time.Date(2026, 12, 14, 10, 0, 0, 0, time.UTC))
	recorder := &fakeHistogramRecorder{}
	opts := middlewareOptions{
		Operations: map[routeKey]string{
			{"GET", "/api/v1/observe/trains/:target"}: "observe.train",
		},
		Recorder: recorder,
		Clock:    clk,
	}
	handlerRan := false
	engine := newMiddlewareEngine(t, opts, func(engine *gin.Engine) {
		engine.GET("/api/v1/observe/trains/:target", func(c *gin.Context) {
			handlerRan = true
		})
	})
	response := performRequest(engine, nethttp.MethodGet, "/api/v1/observe/trains/main", nil)
	if !handlerRan {
		t.Fatalf("handler did not run")
	}
	if response.Body.Len() != 0 {
		t.Errorf("middleware/gin wrote body %q, want empty", response.Body.String())
	}
	if contentType := response.Header().Get("Content-Type"); contentType != "" {
		t.Errorf("Content-Type = %q, want empty", contentType)
	}
	samples := recorder.snapshot()
	if len(samples) != 1 {
		t.Fatalf("len(samples) = %d, want 1", len(samples))
	}
	requireSample(t, samples, 0, "merge_train_operation_duration_seconds",
		metrics.Labels{"operation": "observe.train", "status": "200"}, 0)
}

// TestMiddlewareNilOptionsPassesRequestsThrough checks a zero middleware passes requests through unchanged.
func TestMiddlewareNilOptionsPassesRequestsThrough(t *testing.T) {
	engine := newMiddlewareEngine(t, middlewareOptions{}, func(engine *gin.Engine) {
		engine.GET("/anything", func(c *gin.Context) {
			c.String(204, "")
		})
	})
	response := performRequest(engine, nethttp.MethodGet, "/anything", nil)
	if response.Code != 204 {
		t.Errorf("response status = %d, want 204", response.Code)
	}
}
