package observe

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/gin-gonic/gin"

	"github.com/wangzw/merge-train/internal/metrics"
	"github.com/wangzw/merge-train/internal/problem"
)

func prometheusEndpointTestRequest(t *testing.T, svc *metricsService, target, accept string) *httptest.ResponseRecorder {
	t.Helper()
	gin.SetMode(gin.TestMode)
	engine := gin.New()
	engine.GET("/observe/metrics", metricsOperation.Handle(svc.handleMetrics))
	path := "/observe/metrics"
	if target != "" {
		path += "?target=" + url.QueryEscape(target)
	}
	request := httptest.NewRequest(http.MethodGet, path, nil)
	if accept != "" {
		request.Header.Set("Accept", accept)
	}
	recorder := httptest.NewRecorder()
	engine.ServeHTTP(recorder, request)
	return recorder
}

func prometheusEndpointTestProblem(t *testing.T, recorder *httptest.ResponseRecorder) map[string]any {
	t.Helper()
	var body map[string]any
	if err := json.Unmarshal(recorder.Body.Bytes(), &body); err != nil {
		t.Fatalf("decode problem body %q: %v", recorder.Body.String(), err)
	}
	return body
}

// TestPrometheusEndpointContentTypeHeadersAndBody covers media type, common
// headers, Prometheus families including report and process histograms, counter
// samples, and omitted empty families.
func TestPrometheusEndpointContentTypeHeadersAndBody(t *testing.T) {
	observedAt := time.Date(2026, 12, 14, 18, 0, 0, 0, time.UTC)
	performance := metricsTestPerformanceJSON(t,
		metricsTestReportHistogram(t,
			"merge_train_check_run_duration_seconds",
			map[string]string{"result": "passed"},
			[]uint64{0, 0, 0, 1, 1, 1, 1, 1, 1, 1, 1, 1},
			12,
			1,
		),
	)
	train := &metricsTestTrain{
		configFn: func(context.Context) (trainConfig, *problem.Error, error) {
			return trainConfig{Targets: []trainConfigTarget{{Name: "main"}}}, nil, nil
		},
		statusFn: func(_ context.Context, target string) (trainStatus, *problem.Error, error) {
			return trainStatus{Target: target, ObservedAt: observedAt}, nil, nil
		},
		reportFn: func(_ context.Context, target string, _ *time.Time, _ int) (trainReport, *problem.Error, error) {
			return trainReport{
				Target:      target,
				Landed:      []trainLanded{{SegmentID: 1}},
				Checks:      trainChecks{Runs: 1, Passed: 1},
				Rates:       trainRates{FirstPass: 1, FirstPassDenominator: 1, MedianTimeToLandSeconds: 120},
				Performance: performance,
			}, nil, nil
		},
	}
	reader := &metricsTestReader{histograms: []metrics.Histogram{
		{
			Name:   metricsNameOperationDuration,
			Labels: metrics.Labels{"operation": "observe.train", "status": "200"},
			Bounds: []float64{0.1, 1}, Counts: []uint64{0, 1, 1}, Sum: 0.25, Count: 1,
		},
		{
			Name:   metricsNameTickDuration,
			Labels: metrics.Labels{"target": "main"},
			Bounds: []float64{0.1, 1}, Counts: []uint64{1, 1}, Sum: 0.05, Count: 1,
		},
	}}
	counters := newObserveCounters()
	counters.addRequest("observe.train", 200)
	counters.addRequest("observe.train", 200)
	counters.addDelivered("segment_landed")
	counters.addIncompatible("main", "event_future")
	view := TrainView{
		Target:     "main",
		ObservedAt: observedAt,
		Segments: []SegmentView{
			{State: "accepted", AgeSeconds: 5, Blocker: BlockerView{Reason: "none"}},
			{State: "checking", AgeSeconds: 7, Blocker: BlockerView{Reason: "waiting_for_check"}},
		},
		Resources: []ResourceView{
			{Pool: "hosted", Kind: "hosted", Available: nil},
		},
	}
	svc := newMetricsService(metricsTestConfig(), train, nil, nil, reader, counters, nil,
		metricsTestProjectorMap(map[string]TrainView{"main": view}),
		func() time.Time { return observedAt })

	recorder := prometheusEndpointTestRequest(t, svc, "", "")
	if recorder.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200: %s", recorder.Code, recorder.Body.String())
	}
	if got := recorder.Header().Get("Content-Type"); got != observeMetricsMediaType {
		t.Errorf("Content-Type = %q, want %q", got, observeMetricsMediaType)
	}
	if got := recorder.Header().Get(observeHeaderSchema); got != observeSchema {
		t.Errorf("%s = %q, want %q", observeHeaderSchema, got, observeSchema)
	}
	if got := recorder.Header().Get(observeHeaderCacheControl); got != observeCacheControlValue {
		t.Errorf("%s = %q, want %q", observeHeaderCacheControl, got, observeCacheControlValue)
	}
	body := recorder.Body.String()
	for _, want := range []string{
		"# HELP merge_train_open_segments Number of open merge segments by state.",
		"# TYPE merge_train_open_segments gauge",
		`merge_train_open_segments{state="accepted",target="main"} 1`,
		`merge_train_open_segments{state="checking",target="main"} 1`,
		`merge_train_open_segments{state="passed",target="main"} 0`,
		`merge_train_open_segments{state="failed",target="main"} 0`,
		`merge_train_queue_depth{target="main"} 2`,
		`merge_train_check_run_duration_seconds_sum{result="passed",target="main"} 12`,
		`merge_train_check_run_duration_seconds_count{result="passed",target="main"} 1`,
		`merge_train_operation_duration_seconds_count{operation="observe.train",status="200"} 1`,
		`merge_train_tick_duration_seconds_count{target="main"} 1`,
		`observe_requests_total{operation="observe.train",status="200"} 2`,
		`observe_events_delivered_total{type="segment_landed"} 1`,
		`observe_schema_incompatible_total{event_type="event_future",target="main"} 1`,
	} {
		if !strings.Contains(body, want) {
			t.Errorf("body missing %q\n%s", want, body)
		}
	}
	if !strings.Contains(body, "merge_train_check_run_duration_seconds_bucket{") {
		t.Errorf("body missing report histogram buckets\n%s", body)
	}
	for _, absent := range []string{"# HELP merge_train_voided_30d", "# HELP merge_train_resources_available"} {
		if strings.Contains(body, absent) {
			t.Errorf("body unexpectedly contains %q\n%s", absent, body)
		}
	}
	if _, _, configCalls, _ := train.counts(); configCalls != 1 {
		t.Errorf("config calls = %d, want 1", configCalls)
	}
}

// TestPrometheusEndpointAcceptNegotiation covers the 406 refusal without any
// train dispatch.
func TestPrometheusEndpointAcceptNegotiation(t *testing.T) {
	train := &metricsTestTrain{}
	svc := newMetricsService(metricsTestConfig(), train, nil, nil, nil, nil, nil, nil, nil)
	accept := observeAcceptMediaType + "; version=2"
	reply, err := svc.handleMetrics(context.Background(), MetricsRequest{Accept: accept}, nil)
	if reply != nil || err == nil {
		t.Fatalf("handleMetrics() = reply %v, err %v; want 406 error", reply, err)
	}
	var perr *problem.Error
	if !errors.As(err, &perr) {
		t.Fatalf("error type = %T, want *problem.Error", err)
	}
	if perr.Status != http.StatusNotAcceptable || perr.Type != problem.ProblemTypePrefix+"invalid-request" {
		t.Errorf("problem = %+v, want 406 invalid-request", perr)
	}
	wantSchemas := []string{observeSchema}
	if got, ok := perr.Ext["supported_schemas"].([]string); !ok || !slices.Equal(got, wantSchemas) {
		t.Errorf("supported_schemas = %#v, want %v", perr.Ext["supported_schemas"], wantSchemas)
	}

	recorder := prometheusEndpointTestRequest(t, svc, "", accept)
	if recorder.Code != http.StatusNotAcceptable {
		t.Fatalf("HTTP status = %d, want 406", recorder.Code)
	}
	body := prometheusEndpointTestProblem(t, recorder)
	if got := body["type"]; got != problem.ProblemTypePrefix+"invalid-request" {
		t.Errorf("problem type = %v, want invalid-request", got)
	}
	if status, report, config, _ := train.counts(); status+report+config != 0 {
		t.Errorf("406 request called train: status=%d report=%d config=%d", status, report, config)
	}
}

// TestPrometheusEndpointTargetFilterAndEmpty covers explicit target filtering
// over global and target-labelled samples and the empty-target response.
func TestPrometheusEndpointTargetFilterAndEmpty(t *testing.T) {
	observedAt := time.Date(2026, 12, 14, 19, 0, 0, 0, time.UTC)
	newService := func(t *testing.T, configs []string) (*metricsService, *metricsTestTrain, *metricsTestReader) {
		t.Helper()
		train := &metricsTestTrain{
			configFn: func(context.Context) (trainConfig, *problem.Error, error) {
				targets := make([]trainConfigTarget, 0, len(configs))
				for _, name := range configs {
					targets = append(targets, trainConfigTarget{Name: name})
				}
				return trainConfig{Targets: targets}, nil, nil
			},
			statusFn: func(_ context.Context, target string) (trainStatus, *problem.Error, error) {
				return trainStatus{Target: target, ObservedAt: observedAt}, nil, nil
			},
			reportFn: func(_ context.Context, target string, _ *time.Time, _ int) (trainReport, *problem.Error, error) {
				return trainReport{
					Target: target,
					Performance: metricsTestPerformanceJSON(t,
						metricsTestReportHistogram(t, "merge_train_check_run_duration_seconds",
							map[string]string{"result": "passed"},
							[]uint64{1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1}, 6, 1),
					),
				}, nil, nil
			},
		}
		reader := &metricsTestReader{histograms: []metrics.Histogram{
			{Name: metricsNameTickDuration, Labels: metrics.Labels{"target": "main"}, Bounds: []float64{1}, Counts: []uint64{1, 1}, Sum: 0.5, Count: 1},
			{Name: metricsNameTickDuration, Labels: metrics.Labels{"target": "other"}, Bounds: []float64{1}, Counts: []uint64{1, 1}, Sum: 0.5, Count: 1},
			{Name: metricsNameOperationDuration, Labels: metrics.Labels{"operation": "observe.train", "status": "200"}, Bounds: []float64{1}, Counts: []uint64{1, 1}, Sum: 0.5, Count: 1},
		}}
		counters := newObserveCounters()
		counters.addRequest("observe.train", 200)
		counters.addIncompatible("main", "event_future")
		counters.addIncompatible("other", "event_future")
		views := map[string]TrainView{
			"main":  {Target: "main", ObservedAt: observedAt},
			"other": {Target: "other", ObservedAt: observedAt},
		}
		svc := newMetricsService(metricsTestConfig(), train, nil, nil, reader, counters, nil,
			metricsTestProjectorMap(views), func() time.Time { return observedAt })
		return svc, train, reader
	}

	t.Run("explicit_target", func(t *testing.T) {
		svc, train, _ := newService(t, []string{"main", "other"})
		recorder := prometheusEndpointTestRequest(t, svc, "main", "")
		if recorder.Code != http.StatusOK {
			t.Fatalf("status = %d, want 200: %s", recorder.Code, recorder.Body.String())
		}
		body := recorder.Body.String()
		for _, want := range []string{
			`merge_train_queue_depth{target="main"} 0`,
			`merge_train_tick_duration_seconds_count{target="main"} 1`,
			`merge_train_operation_duration_seconds_count{operation="observe.train",status="200"} 1`,
			`observe_requests_total{operation="observe.train",status="200"} 1`,
			`observe_schema_incompatible_total{event_type="event_future",target="main"} 1`,
			`merge_train_check_run_duration_seconds_count{result="passed",target="main"} 1`,
		} {
			if !strings.Contains(body, want) {
				t.Errorf("body missing %q\n%s", want, body)
			}
		}
		if strings.Contains(body, `target="other"`) {
			t.Errorf("body leaked other target samples\n%s", body)
		}
		statusCalls := train.statusSnapshot()
		reportCalls := train.reportSnapshot()
		if len(statusCalls) != 1 || statusCalls[0].target != "main" {
			t.Errorf("status calls = %+v, want one for main", statusCalls)
		}
		if len(reportCalls) != 1 || reportCalls[0].target != "main" || reportCalls[0].limit != 1000 {
			t.Errorf("report calls = %+v, want one for main with limit 1000", reportCalls)
		}
	})

	t.Run("all_targets", func(t *testing.T) {
		svc, _, _ := newService(t, []string{"main", "other"})
		recorder := prometheusEndpointTestRequest(t, svc, "", "")
		if recorder.Code != http.StatusOK {
			t.Fatalf("status = %d, want 200: %s", recorder.Code, recorder.Body.String())
		}
		body := recorder.Body.String()
		for _, want := range []string{
			`merge_train_queue_depth{target="main"} 0`,
			`merge_train_queue_depth{target="other"} 0`,
			`merge_train_tick_duration_seconds_count{target="main"} 1`,
			`merge_train_tick_duration_seconds_count{target="other"} 1`,
			`observe_schema_incompatible_total{event_type="event_future",target="main"} 1`,
			`observe_schema_incompatible_total{event_type="event_future",target="other"} 1`,
		} {
			if !strings.Contains(body, want) {
				t.Errorf("body missing %q\n%s", want, body)
			}
		}
	})

	t.Run("empty_targets", func(t *testing.T) {
		svc, train, reader := newService(t, nil)
		recorder := prometheusEndpointTestRequest(t, svc, "", "")
		if recorder.Code != http.StatusOK {
			t.Fatalf("status = %d, want 200", recorder.Code)
		}
		if recorder.Body.Len() != 0 {
			t.Errorf("body = %q, want empty", recorder.Body.String())
		}
		if got := recorder.Header().Get("Content-Type"); got != observeMetricsMediaType {
			t.Errorf("Content-Type = %q, want %q", got, observeMetricsMediaType)
		}
		if got := recorder.Header().Get(observeHeaderSchema); got != observeSchema {
			t.Errorf("%s = %q, want %q", observeHeaderSchema, got, observeSchema)
		}
		if got := recorder.Header().Get(observeHeaderCacheControl); got != observeCacheControlValue {
			t.Errorf("%s = %q, want %q", observeHeaderCacheControl, got, observeCacheControlValue)
		}
		if status, report, config, _ := train.counts(); status != 0 || report != 0 || config != 1 {
			t.Errorf("calls status=%d report=%d config=%d, want 0, 0, 1", status, report, config)
		}
		if reader.calls != 0 {
			t.Errorf("reader calls = %d, want 0", reader.calls)
		}
	})
}

// TestPrometheusEndpointErrorsAndLogs covers explicit target 400/404
// passthrough, partial and all-target failures, 503 headers and logs.
func TestPrometheusEndpointErrorsAndLogs(t *testing.T) {
	t.Run("explicit_target_problem_passthrough", func(t *testing.T) {
		cases := []struct {
			name    string
			status  int
			typ     string
			ext     problem.Extensions
			header  map[string]string
			wantExt map[string]any
		}{
			{
				name:    "bad_request",
				status:  http.StatusBadRequest,
				typ:     problem.ProblemTypePrefix + "invalid-request",
				ext:     problem.Extensions{"target": "main", "allowed_targets": []string{"main"}},
				header:  map[string]string{"Retry-After": "1"},
				wantExt: map[string]any{"target": "main", "allowed_targets": []any{"main"}},
			},
			{
				name:   "not_found",
				status: http.StatusNotFound,
				typ:    problem.ProblemTypePrefix + "not-found",
			},
			{
				name:    "conflict",
				status:  http.StatusConflict,
				typ:     problem.ProblemTypePrefix + "conflict",
				ext:     problem.Extensions{"max_targets": 64},
				wantExt: map[string]any{"max_targets": float64(64)},
			},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				logger, buf := metricsTestNewLogCapture()
				train := &metricsTestTrain{
					statusFn: func(context.Context, string) (trainStatus, *problem.Error, error) {
						return trainStatus{}, &problem.Error{
							Status:  tc.status,
							Type:    tc.typ,
							Title:   http.StatusText(tc.status),
							Detail:  "target rejected by train",
							Ext:     tc.ext,
							Headers: tc.header,
						}, nil
					},
				}
				svc := newMetricsService(metricsTestConfig(), train, logger, nil, nil, nil, nil, nil, nil)
				_, err := svc.handleMetrics(context.Background(), MetricsRequest{Target: "main"}, nil)
				var perr *problem.Error
				if !errors.As(err, &perr) {
					t.Fatalf("handleMetrics error = %T %v, want *problem.Error", err, err)
				}
				if perr.Status != tc.status || perr.Type != tc.typ || perr.Detail != "target rejected by train" {
					t.Errorf("problem = %+v, want status %d type %q detail", perr, tc.status, tc.typ)
				}
				for key, want := range tc.ext {
					if got := perr.Ext[key]; !reflect.DeepEqual(got, want) {
						t.Errorf("ext %q = %#v, want %#v", key, got, want)
					}
				}
				if tc.header != nil {
					if got := perr.Headers["Retry-After"]; got != "1" {
						t.Errorf("Retry-After = %q, want 1", got)
					}
				}
				rendered := prometheusEndpointTestRenderedProblem(t, perr)
				for key, want := range tc.wantExt {
					if got := rendered[key]; !reflect.DeepEqual(got, want) {
						t.Errorf("rendered extension %q = %#v, want %#v", key, got, want)
					}
				}

				recorder := prometheusEndpointTestRequest(t, svc, "main", "")
				if recorder.Code != tc.status {
					t.Fatalf("HTTP status = %d, want %d: %s", recorder.Code, tc.status, recorder.Body.String())
				}
				body := prometheusEndpointTestProblem(t, recorder)
				if got := body["type"]; got != tc.typ {
					t.Errorf("problem body type = %v, want %q", got, tc.typ)
				}
				if got := body["detail"]; got != "target rejected by train" {
					t.Errorf("problem body detail = %v, want train detail", got)
				}
				if got := recorder.Header().Get(observeHeaderSchema); got != "" {
					t.Errorf("error response has %s = %q, want none", observeHeaderSchema, got)
				}
				if got := recorder.Header().Get(observeHeaderCacheControl); got != "" {
					t.Errorf("error response has %s = %q, want none", observeHeaderCacheControl, got)
				}
				if reportCalls := train.reportSnapshot(); len(reportCalls) != 0 {
					t.Errorf("report calls = %d, want 0", len(reportCalls))
				}
				if records := metricsTestLogRecords(t, buf); len(records) != 0 {
					t.Errorf("log records = %v, want none for a problem document", records)
				}
			})
		}
	})

	t.Run("partial_failure", func(t *testing.T) {
		logger, buf := metricsTestNewLogCapture()
		observedAt := time.Date(2026, 12, 14, 20, 0, 0, 0, time.UTC)
		train := &metricsTestTrain{
			configFn: func(context.Context) (trainConfig, *problem.Error, error) {
				return trainConfig{Targets: []trainConfigTarget{{Name: "good"}, {Name: "bad"}}}, nil, nil
			},
			statusFn: func(_ context.Context, target string) (trainStatus, *problem.Error, error) {
				if target == "bad" {
					return trainStatus{}, nil, errors.New("bad target unavailable")
				}
				return trainStatus{Target: target, ObservedAt: observedAt}, nil, nil
			},
			reportFn: func(_ context.Context, target string, _ *time.Time, _ int) (trainReport, *problem.Error, error) {
				return trainReport{Target: target}, nil, nil
			},
		}
		views := map[string]TrainView{"good": {Target: "good", ObservedAt: observedAt}}
		svc := newMetricsService(metricsTestConfig(), train, logger, nil, nil, nil, nil,
			metricsTestProjectorMap(views), func() time.Time { return observedAt })
		recorder := prometheusEndpointTestRequest(t, svc, "", "")
		if recorder.Code != http.StatusOK {
			t.Fatalf("status = %d, want 200: %s", recorder.Code, recorder.Body.String())
		}
		if got := recorder.Header().Get("Content-Type"); got != observeMetricsMediaType {
			t.Errorf("Content-Type = %q, want %q", got, observeMetricsMediaType)
		}
		body := recorder.Body.String()
		if !strings.Contains(body, `merge_train_queue_depth{target="good"} 0`) {
			t.Errorf("body missing good target\n%s", body)
		}
		if strings.Contains(body, `target="bad"`) {
			t.Errorf("body contains failed target\n%s", body)
		}
		records := metricsTestLogRecords(t, buf)
		if len(records) != 1 || metricsTestLogString(t, records[0], "target") != "bad" {
			t.Errorf("log records = %v, want one for bad", records)
		}
	})

	t.Run("explicit_report_failure_503", func(t *testing.T) {
		logger, buf := metricsTestNewLogCapture()
		train := &metricsTestTrain{
			statusFn: func(_ context.Context, target string) (trainStatus, *problem.Error, error) {
				return trainStatus{Target: target}, nil, nil
			},
			reportFn: func(context.Context, string, *time.Time, int) (trainReport, *problem.Error, error) {
				return trainReport{}, nil, errors.New("report dispatch down")
			},
		}
		svc := newMetricsService(metricsTestConfig(), train, logger, nil, nil, nil, nil, nil, nil)
		recorder := prometheusEndpointTestRequest(t, svc, "main", "")
		if recorder.Code != http.StatusServiceUnavailable {
			t.Fatalf("status = %d, want 503; body=%s", recorder.Code, recorder.Body.String())
		}
		body := prometheusEndpointTestProblem(t, recorder)
		if body["type"] != problem.ProblemTypePrefix+observeDependencyUnavailableType {
			t.Errorf("problem type = %v, want dependency-unavailable", body["type"])
		}
		records := metricsTestLogRecords(t, buf)
		if len(records) != 1 ||
			metricsTestLogString(t, records[0], "target") != "main" ||
			!strings.Contains(metricsTestLogString(t, records[0], "cause"), "report dispatch down") {
			t.Errorf("log records = %v, want one failed report log for main", records)
		}
		_, directErr := svc.handleMetrics(context.Background(), MetricsRequest{Target: "main"}, nil)
		var perr *problem.Error
		if !errors.As(directErr, &perr) {
			t.Fatalf("handleMetrics error = %T %v, want *problem.Error", directErr, directErr)
		}
		if perr.Status != http.StatusServiceUnavailable || perr.Headers[observeHeaderRetryAfter] != observeRetryAfterValue {
			t.Errorf("direct problem = %+v, want 503 with Retry-After", perr)
		}
	})

	t.Run("all_targets_fail", func(t *testing.T) {
		logger, buf := metricsTestNewLogCapture()
		train := &metricsTestTrain{
			configFn: func(context.Context) (trainConfig, *problem.Error, error) {
				return trainConfig{Targets: []trainConfigTarget{{Name: "a"}, {Name: "b"}}}, nil, nil
			},
			statusFn: func(context.Context, string) (trainStatus, *problem.Error, error) {
				return trainStatus{}, nil, errors.New("train dependency down")
			},
		}
		svc := newMetricsService(metricsTestConfig(), train, logger, nil, nil, nil, nil, nil, nil)
		recorder := prometheusEndpointTestRequest(t, svc, "", "")
		if recorder.Code != http.StatusServiceUnavailable {
			t.Fatalf("status = %d, want 503: %s", recorder.Code, recorder.Body.String())
		}
		body := prometheusEndpointTestProblem(t, recorder)
		if got := body["type"]; got != problem.ProblemTypePrefix+"dependency-unavailable" {
			t.Errorf("problem body type = %v, want dependency-unavailable", got)
		}
		records := metricsTestLogRecords(t, buf)
		if len(records) != 2 {
			t.Fatalf("log records = %d, want 2", len(records))
		}

		directTrain := &metricsTestTrain{
			configFn: func(context.Context) (trainConfig, *problem.Error, error) {
				return trainConfig{Targets: []trainConfigTarget{{Name: "a"}}}, nil, nil
			},
			statusFn: func(context.Context, string) (trainStatus, *problem.Error, error) {
				return trainStatus{}, nil, errors.New("train dependency down")
			},
		}
		directSvc := newMetricsService(metricsTestConfig(), directTrain, nil, nil, nil, nil, nil, nil, nil)
		_, err := directSvc.handleMetrics(context.Background(), MetricsRequest{}, nil)
		var perr *problem.Error
		if !errors.As(err, &perr) {
			t.Fatalf("direct handleMetrics error = %T %v, want *problem.Error", err, err)
		}
		if perr.Status != http.StatusServiceUnavailable || perr.Type != problem.ProblemTypePrefix+"dependency-unavailable" {
			t.Errorf("direct problem = %+v, want 503 dependency-unavailable", perr)
		}
		if got := perr.Headers["Retry-After"]; got != observeRetryAfterValue {
			t.Errorf("Retry-After = %q, want %q", got, observeRetryAfterValue)
		}
		if perr.Ext != nil {
			t.Errorf("503 extensions = %v, want none", perr.Ext)
		}
	})

	t.Run("config_failure", func(t *testing.T) {
		train := &metricsTestTrain{
			configFn: func(context.Context) (trainConfig, *problem.Error, error) {
				return trainConfig{}, nil, errors.New("config dispatch down")
			},
		}
		svc := newMetricsService(metricsTestConfig(), train, nil, nil, nil, nil, nil, nil, nil)
		recorder := prometheusEndpointTestRequest(t, svc, "", "")
		if recorder.Code != http.StatusServiceUnavailable {
			t.Fatalf("status = %d, want 503: %s", recorder.Code, recorder.Body.String())
		}
		body := prometheusEndpointTestProblem(t, recorder)
		if got := body["type"]; got != problem.ProblemTypePrefix+"dependency-unavailable" {
			t.Errorf("problem body type = %v, want dependency-unavailable", got)
		}
	})
}

// TestPrometheusEndpointRealClientProblemStatusHandling checks explicit target
// 400/404 problems pass through unlogged while 500/502/503/504 return 503 and log.
func TestPrometheusEndpointRealClientProblemStatusHandling(t *testing.T) {
	for _, status := range []int{http.StatusBadRequest, http.StatusNotFound, http.StatusInternalServerError, http.StatusBadGateway, http.StatusServiceUnavailable, http.StatusGatewayTimeout} {
		t.Run(http.StatusText(status), func(t *testing.T) {
			problemType := problem.ProblemTypePrefix + "invalid-request"
			if status == http.StatusNotFound {
				problemType = problem.ProblemTypePrefix + "not-found"
			} else if status >= 500 {
				problemType = problem.ProblemTypePrefix + "github-error"
			}
			dispatcher := dispatcherFunc(func(_ context.Context, _ string, w http.ResponseWriter, _ *http.Request) error {
				w.Header().Set("Content-Type", "application/problem+json")
				w.WriteHeader(status)
				_, _ = fmt.Fprintf(w, `{"type":%q,"title":%q,"status":%d,"detail":"target answered %d"}`,
					problemType, http.StatusText(status), status, status)
				return nil
			})
			logger, buf := metricsTestNewLogCapture()
			svc := newMetricsService(metricsTestConfig(), newDispatcherClient(dispatcher, "api"), logger, nil, nil, nil, nil, nil, nil)
			recorder := prometheusEndpointTestRequest(t, svc, "main", "")
			if status < 500 {
				if recorder.Code != status {
					t.Fatalf("status = %d, want %d; body=%s", recorder.Code, status, recorder.Body.String())
				}
				body := prometheusEndpointTestProblem(t, recorder)
				if body["type"] != problemType || body["detail"] != fmt.Sprintf("target answered %d", status) {
					t.Errorf("body = %v, want passthrough problem", body)
				}
				if records := metricsTestLogRecords(t, buf); len(records) != 0 {
					t.Errorf("log records = %v, want none for 4xx passthrough", records)
				}
				return
			}
			if recorder.Code != http.StatusServiceUnavailable {
				t.Fatalf("status = %d, want 503; body=%s", recorder.Code, recorder.Body.String())
			}
			body := prometheusEndpointTestProblem(t, recorder)
			if body["type"] != problem.ProblemTypePrefix+observeDependencyUnavailableType {
				t.Errorf("body type = %v, want dependency-unavailable", body["type"])
			}
			records := metricsTestLogRecords(t, buf)
			if len(records) != 1 {
				t.Fatalf("log records = %v, want one metrics_collect_failed", records)
			}
			record := records[0]
			if record["msg"] != metricsCollectFailedLogMessage || record["target"] != "main" {
				t.Errorf("record = %v, want metrics_collect_failed for main", record)
			}
			cause := fmt.Sprint(record["cause"])
			if !strings.Contains(cause, `endpoint "api"`) || !strings.Contains(cause, fmt.Sprintf("HTTP %d", status)) {
				t.Errorf("cause = %q, want endpoint and HTTP %d", cause, status)
			}
		})
	}
}

func prometheusEndpointTestRenderedProblem(t *testing.T, perr *problem.Error) map[string]any {
	t.Helper()
	recorder := httptest.NewRecorder()
	problem.Responder{}.RespondError(recorder, httptest.NewRequest(http.MethodGet, "/api/v1/observe/metrics", nil), perr.Problem())
	if recorder.Code != perr.Status {
		t.Errorf("rendered status = %d, want %d", recorder.Code, perr.Status)
	}
	return prometheusEndpointTestProblem(t, recorder)
}
