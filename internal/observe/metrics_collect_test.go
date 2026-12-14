package observe

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"maps"
	"math"
	"net/http"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	speedlog "github.com/vislake/speed/pkg/log"

	"github.com/wangzw/merge-train/internal/metrics"
	"github.com/wangzw/merge-train/internal/problem"
)

type metricsTestStatusCall struct {
	target string
	ctx    context.Context
}

type metricsTestReportCall struct {
	target string
	since  *time.Time
	limit  int
	ctx    context.Context
}

type metricsTestTrain struct {
	mu       sync.Mutex
	statusFn func(context.Context, string) (trainStatus, *problem.Error, error)
	reportFn func(context.Context, string, *time.Time, int) (trainReport, *problem.Error, error)
	configFn func(context.Context) (trainConfig, *problem.Error, error)
	eventsFn func(context.Context, string, int64, int, int) (trainEvents, *problem.Error, error)

	statusCalls []metricsTestStatusCall
	reportCalls []metricsTestReportCall
	configCalls int
	eventsCalls int
}

func (f *metricsTestTrain) Status(ctx context.Context, target string) (trainStatus, *problem.Error, error) {
	f.mu.Lock()
	f.statusCalls = append(f.statusCalls, metricsTestStatusCall{target: target, ctx: ctx})
	fn := f.statusFn
	f.mu.Unlock()
	if fn == nil {
		return trainStatus{}, nil, errors.New("unexpected train.status call")
	}
	return fn(ctx, target)
}

func (f *metricsTestTrain) Events(ctx context.Context, target string, since int64, wait, limit int) (trainEvents, *problem.Error, error) {
	f.mu.Lock()
	f.eventsCalls++
	fn := f.eventsFn
	f.mu.Unlock()
	if fn == nil {
		return trainEvents{}, nil, errors.New("unexpected train.events call")
	}
	return fn(ctx, target, since, wait, limit)
}

func (f *metricsTestTrain) Report(ctx context.Context, target string, since *time.Time, limit int) (trainReport, *problem.Error, error) {
	var sinceCopy *time.Time
	if since != nil {
		value := *since
		sinceCopy = &value
	}
	f.mu.Lock()
	f.reportCalls = append(f.reportCalls, metricsTestReportCall{target: target, since: sinceCopy, limit: limit, ctx: ctx})
	fn := f.reportFn
	f.mu.Unlock()
	if fn == nil {
		return trainReport{}, nil, errors.New("unexpected train.report call")
	}
	return fn(ctx, target, since, limit)
}

func (f *metricsTestTrain) Config(ctx context.Context) (trainConfig, *problem.Error, error) {
	f.mu.Lock()
	f.configCalls++
	fn := f.configFn
	f.mu.Unlock()
	if fn == nil {
		return trainConfig{}, nil, nil
	}
	return fn(ctx)
}

func (f *metricsTestTrain) statusSnapshot() []metricsTestStatusCall {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.statusCalls)
}

func (f *metricsTestTrain) reportSnapshot() []metricsTestReportCall {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.reportCalls)
}

func (f *metricsTestTrain) counts() (status, report, config, events int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.statusCalls), len(f.reportCalls), f.configCalls, f.eventsCalls
}

type metricsTestReader struct {
	mu         sync.Mutex
	histograms []metrics.Histogram
	calls      int
}

func (r *metricsTestReader) Histograms() []metrics.Histogram {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.calls++
	return slices.Clone(r.histograms)
}

func metricsTestConfig() Config {
	cfg := defaultConfig()
	cfg.TrainEndpoint = "api"
	cfg.Metrics = true
	cfg.MetricsTimeout = time.Second
	return cfg
}

func metricsTestProjectorMap(views map[string]TrainView) trainProjector {
	return func(status trainStatus, now time.Time) TrainView {
		if view, ok := views[status.Target]; ok {
			return view
		}
		return TrainView{Target: status.Target, ObservedAt: status.ObservedAt}
	}
}

func metricsTestIntPtr(value int) *int {
	return &value
}

func metricsTestFindSample(t *testing.T, samples []MetricSample, name string, labels map[string]string) MetricSample {
	t.Helper()
	var matches []MetricSample
	for _, sample := range samples {
		if sample.Name != name {
			continue
		}
		if maps.Equal(sample.Labels, labels) {
			matches = append(matches, sample)
		}
	}
	if len(matches) != 1 {
		t.Fatalf("samples named %s with labels %v = %d matches, want 1; all samples: %+v", name, labels, len(matches), samples)
	}
	return matches[0]
}

func metricsTestRequireSample(t *testing.T, samples []MetricSample, name string, labels map[string]string, typ string, value float64) MetricSample {
	t.Helper()
	sample := metricsTestFindSample(t, samples, name, labels)
	if sample.Type != typ {
		t.Errorf("%s labels %v type = %q, want %q", name, labels, sample.Type, typ)
	}
	if sample.Value != value {
		t.Errorf("%s labels %v value = %v, want %v", name, labels, sample.Value, value)
	}
	if sample.Histogram != nil {
		t.Errorf("%s labels %v carries a histogram, want scalar", name, labels)
	}
	return sample
}

func metricsTestRequireHistogramSample(t *testing.T, samples []MetricSample, name string, labels map[string]string) MetricSample {
	t.Helper()
	sample := metricsTestFindSample(t, samples, name, labels)
	if sample.Type != catalogMetricTypeHistogram || sample.Histogram == nil {
		t.Errorf("%s labels %v = type %q histogram %+v, want histogram", name, labels, sample.Type, sample.Histogram)
	}
	return sample
}

func metricsTestRequireNoSample(t *testing.T, samples []MetricSample, name string, labels map[string]string) {
	t.Helper()
	for _, sample := range samples {
		if sample.Name == name && maps.Equal(sample.Labels, labels) {
			t.Fatalf("unexpected sample %s labels %v", name, labels)
		}
	}
}

func metricsTestRequireNoMetric(t *testing.T, samples []MetricSample, name string) {
	t.Helper()
	for _, sample := range samples {
		if sample.Name == name {
			t.Fatalf("unexpected sample of metric %s: %+v", name, sample)
		}
	}
}

func metricsTestCountMetric(samples []MetricSample, name string) int {
	count := 0
	for _, sample := range samples {
		if sample.Name == name {
			count++
		}
	}
	return count
}

func metricsTestNewLogCapture() (*slog.Logger, *bytes.Buffer) {
	var buf bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&buf, &slog.HandlerOptions{Level: slog.LevelDebug}))
	return logger, &buf
}

func metricsTestLogRecords(t *testing.T, buf *bytes.Buffer) []map[string]any {
	t.Helper()
	text := strings.TrimSpace(buf.String())
	if text == "" {
		return nil
	}
	lines := strings.Split(text, "\n")
	records := make([]map[string]any, 0, len(lines))
	for _, line := range lines {
		var record map[string]any
		if err := json.Unmarshal([]byte(line), &record); err != nil {
			t.Fatalf("decode log line %q: %v", line, err)
		}
		records = append(records, record)
	}
	return records
}

func metricsTestLogString(t *testing.T, record map[string]any, key string) string {
	t.Helper()
	value, ok := record[key].(string)
	if !ok {
		t.Fatalf("log field %q = %#v, want string", key, record[key])
	}
	return value
}

func metricsTestPerformanceJSON(t *testing.T, histograms ...map[string]any) json.RawMessage {
	t.Helper()
	raw, err := json.Marshal(map[string]any{"histograms": histograms})
	if err != nil {
		t.Fatalf("marshal performance: %v", err)
	}
	return raw
}

func metricsTestReportHistogram(t *testing.T, name string, labels map[string]string, counts []uint64, sum float64, count uint64) map[string]any {
	t.Helper()
	def, ok := definitionOf(name)
	if !ok {
		t.Fatalf("catalog lacks %s", name)
	}
	return map[string]any{
		"name":        name,
		"labels":      labels,
		"bounds":      slices.Clone(def.Bounds),
		"counts":      counts,
		"sum_seconds": sum,
		"count":       count,
	}
}

// TestMetricsCollectGaugesAndReportHistograms covers every gauge value, fixed
// enum zero defaults, omission rules, resource null handling, clamping, report
// histogram conversion and the report limit and window.
func TestMetricsCollectGaugesAndReportHistograms(t *testing.T) {
	observedAt := time.Date(2026, 12, 14, 10, 0, 0, 0, time.UTC)
	now := observedAt.Add(2 * time.Minute)

	view := TrainView{
		Schema:     observeSchema,
		Target:     "main",
		ObservedAt: observedAt,
		Segments: []SegmentView{
			{State: "accepted", AgeSeconds: 10, Blocker: BlockerView{Reason: "none"}},
			{State: "accepted", AgeSeconds: 30, Blocker: BlockerView{Reason: "none"}},
			{State: "accepted", AgeSeconds: -5, Blocker: BlockerView{Reason: "resources"}},
			{State: "checking", AgeSeconds: 5, Blocker: BlockerView{Reason: "waiting_for_check"}},
			{State: "checking", AgeSeconds: 12, Blocker: BlockerView{Reason: "breakage"}},
			{State: "checking", AgeSeconds: 7, Blocker: BlockerView{Reason: "paused"}},
			{State: "passed", AgeSeconds: 100, Blocker: BlockerView{Reason: "predecessor_not_landed"}},
			{State: "passed", AgeSeconds: 20, Blocker: BlockerView{Reason: "branch_protected"}},
			{State: "failed", AgeSeconds: 40, Blocker: BlockerView{Reason: "failure_pending"}},
			{State: "failed", AgeSeconds: 5, Blocker: BlockerView{Reason: "failure_pending"}},
		},
		Breakage: &BreakageView{Since: observedAt.Add(-time.Hour)},
		Paused:   &PausedView{Since: observedAt.Add(-2 * time.Hour), Reason: "maintenance"},
		Resources: []ResourceView{
			{Pool: "self-hosted-linux", Kind: "self-hosted", Available: metricsTestIntPtr(5)},
			{Pool: "hosted", Kind: "hosted", Available: nil},
			{Pool: "gpu", Kind: "self-hosted", Available: metricsTestIntPtr(-2)},
		},
	}

	performance := metricsTestPerformanceJSON(t,
		metricsTestReportHistogram(t,
			"merge_train_check_run_duration_seconds",
			map[string]string{"result": "passed"},
			[]uint64{0, 0, 0, 1, 2, 4, 5, 6, 6, 6, 6, 6},
			1680,
			6,
		),
		metricsTestReportHistogram(t,
			"merge_train_check_wait_seconds",
			map[string]string{"kind": "urgent"},
			[]uint64{0, 0, 1, 1, 1, 1, 1, 1, 1, 1},
			10.5,
			1,
		),
	)
	report := trainReport{
		Target: "main",
		Landed: []trainLanded{{SegmentID: 1}, {SegmentID: 2}},
		Voided: []trainVoided{
			{SegmentID: 3, Reason: "cancelled"},
			{SegmentID: 4, Reason: "timeout"},
			{SegmentID: 5, Reason: "cancelled"},
		},
		Checks:        trainChecks{Runs: 8, Passed: 6, Failed: 1},
		Rates:         trainRates{FirstPass: 0.75, FirstPassNumerator: 3, FirstPassDenominator: 4, MedianTimeToLandSeconds: 900},
		Retries:       2,
		UrgentInserts: 1,
		Performance:   performance,
	}
	train := &metricsTestTrain{
		statusFn: func(_ context.Context, target string) (trainStatus, *problem.Error, error) {
			return trainStatus{Target: target, ObservedAt: observedAt}, nil, nil
		},
		reportFn: func(_ context.Context, target string, since *time.Time, limit int) (trainReport, *problem.Error, error) {
			return report, nil, nil
		},
	}
	var projectedStatus trainStatus
	var projectedNow time.Time
	project := func(status trainStatus, at time.Time) TrainView {
		projectedStatus = status
		projectedNow = at
		return view
	}
	cfg := metricsTestConfig()
	svc := newMetricsService(cfg, train, nil, nil, nil, nil, nil, project, func() time.Time { return now })

	result := svc.collect(context.Background(), "main")
	if result.immediateProblem != nil {
		t.Fatalf("collect immediate problem = %+v, want nil", result.immediateProblem)
	}
	if result.targetCount != 1 || result.succeeded != 1 {
		t.Fatalf("collect targetCount=%d succeeded=%d, want 1 and 1", result.targetCount, result.succeeded)
	}
	if projectedStatus.Target != "main" || !projectedNow.Equal(now) {
		t.Errorf("projector received target=%q now=%v, want main and %v", projectedStatus.Target, projectedNow, now)
	}

	statusCalls := train.statusSnapshot()
	if len(statusCalls) != 1 || statusCalls[0].target != "main" {
		t.Fatalf("status calls = %+v, want one for main", statusCalls)
	}
	reportCalls := train.reportSnapshot()
	if len(reportCalls) != 1 || reportCalls[0].target != "main" || reportCalls[0].limit != 1000 || reportCalls[0].since != nil {
		t.Fatalf("report calls = %+v, want one for main with limit=1000 and omitted since", reportCalls)
	}
	if _, _, configCalls, eventsCalls := train.counts(); configCalls != 0 || eventsCalls != 0 {
		t.Errorf("config calls=%d events calls=%d, want both 0 for an explicit target", configCalls, eventsCalls)
	}

	samples := result.samples
	for state, want := range map[string]float64{"accepted": 3, "checking": 3, "passed": 2, "failed": 2} {
		metricsTestRequireSample(t, samples, metricsNameOpenSegments,
			map[string]string{"target": "main", "state": state}, catalogMetricTypeGauge, want)
	}
	metricsTestRequireSample(t, samples, metricsNameQueueDepth, map[string]string{"target": "main"}, catalogMetricTypeGauge, 10)
	for reason, want := range map[string]float64{
		"failure_pending": 2, "branch_protected": 1, "breakage": 1, "paused": 1,
		"resources": 1, "predecessor_not_landed": 1, "waiting_for_check": 1, "none": 2,
	} {
		metricsTestRequireSample(t, samples, metricsNameBlockedSegments,
			map[string]string{"target": "main", "reason": reason}, catalogMetricTypeGauge, want)
	}
	metricsTestRequireSample(t, samples, metricsNameTargetBroken, map[string]string{"target": "main"}, catalogMetricTypeGauge, 1)
	metricsTestRequireSample(t, samples, metricsNameTargetPaused, map[string]string{"target": "main"}, catalogMetricTypeGauge, 1)
	for state, want := range map[string]float64{"accepted": 30, "checking": 12, "passed": 100, "failed": 40} {
		metricsTestRequireSample(t, samples, metricsNameOldestSegmentAge,
			map[string]string{"target": "main", "state": state}, catalogMetricTypeGauge, want)
	}
	metricsTestRequireSample(t, samples, metricsNameResourcesAvailable,
		map[string]string{"target": "main", "pool": "self-hosted-linux"}, catalogMetricTypeGauge, 5)
	metricsTestRequireSample(t, samples, metricsNameResourcesAvailable,
		map[string]string{"target": "main", "pool": "gpu"}, catalogMetricTypeGauge, 0)
	metricsTestRequireNoSample(t, samples, metricsNameResourcesAvailable, map[string]string{"target": "main", "pool": "hosted"})

	metricsTestRequireSample(t, samples, metricsNameFirstPassRatio, map[string]string{"target": "main"}, catalogMetricTypeGauge, 0.75)
	metricsTestRequireSample(t, samples, metricsNameTimeToLandSeconds, map[string]string{"target": "main"}, catalogMetricTypeGauge, 900)
	metricsTestRequireSample(t, samples, metricsNameLastObserved, map[string]string{"target": "main"}, catalogMetricTypeGauge, float64(observedAt.Unix()))
	metricsTestRequireSample(t, samples, metricsNameLanded30d, map[string]string{"target": "main"}, catalogMetricTypeGauge, 2)
	if got := metricsTestCountMetric(samples, metricsNameVoided30d); got != 2 {
		t.Errorf("voided_30d sample count = %d, want 2 observed reasons", got)
	}
	metricsTestRequireSample(t, samples, metricsNameVoided30d,
		map[string]string{"target": "main", "reason": "cancelled"}, catalogMetricTypeGauge, 2)
	metricsTestRequireSample(t, samples, metricsNameVoided30d,
		map[string]string{"target": "main", "reason": "timeout"}, catalogMetricTypeGauge, 1)
	metricsTestRequireNoSample(t, samples, metricsNameVoided30d, map[string]string{"target": "main", "reason": "superseded"})
	for resultValue, want := range map[string]float64{"passed": 6, "failed": 1, "other": 1} {
		metricsTestRequireSample(t, samples, metricsNameCheckRuns30d,
			map[string]string{"target": "main", "result": resultValue}, catalogMetricTypeGauge, want)
	}
	metricsTestRequireSample(t, samples, metricsNameRetries30d, map[string]string{"target": "main"}, catalogMetricTypeGauge, 2)
	metricsTestRequireSample(t, samples, metricsNameUrgentInserts30d, map[string]string{"target": "main"}, catalogMetricTypeGauge, 1)

	runHist := metricsTestFindSample(t, samples, "merge_train_check_run_duration_seconds",
		map[string]string{"target": "main", "result": "passed"})
	if runHist.Type != catalogMetricTypeHistogram || runHist.Histogram == nil {
		t.Fatalf("check_run_duration sample = %+v, want histogram", runHist)
	}
	def, _ := definitionOf("merge_train_check_run_duration_seconds")
	if !slices.Equal(runHist.Histogram.Bounds, def.Bounds) {
		t.Errorf("report histogram bounds = %v, want %v", runHist.Histogram.Bounds, def.Bounds)
	}
	if !slices.Equal(runHist.Histogram.Counts, []uint64{0, 0, 0, 1, 2, 4, 5, 6, 6, 6, 6, 6}) {
		t.Errorf("report histogram counts = %v", runHist.Histogram.Counts)
	}
	if runHist.Histogram.Sum != 1680 || runHist.Histogram.Count != 6 {
		t.Errorf("report histogram sum=%v count=%d, want 1680 and 6", runHist.Histogram.Sum, runHist.Histogram.Count)
	}
	waitHist := metricsTestFindSample(t, samples, "merge_train_check_wait_seconds",
		map[string]string{"target": "main", "kind": "urgent"})
	if waitHist.Histogram == nil || waitHist.Histogram.Sum != 10.5 || waitHist.Histogram.Count != 1 {
		t.Errorf("check_wait histogram = %+v, want sum 10.5 count 1", waitHist.Histogram)
	}
}

// TestMetricsCollectZeroDefaultsAndClamping covers all fixed enums a zero when
// no state is observed, omitted gauges, negative clamps and ratio clamps.
func TestMetricsCollectZeroDefaultsAndClamping(t *testing.T) {
	observedAt := time.Date(2026, 12, 14, 11, 0, 0, 0, time.UTC)
	view := TrainView{Target: "main", ObservedAt: observedAt}
	report := trainReport{Target: "main"}
	train := &metricsTestTrain{
		statusFn: func(_ context.Context, target string) (trainStatus, *problem.Error, error) {
			return trainStatus{Target: target}, nil, nil
		},
		reportFn: func(_ context.Context, target string, _ *time.Time, _ int) (trainReport, *problem.Error, error) {
			return report, nil, nil
		},
	}
	svc := newMetricsService(metricsTestConfig(), train, nil, nil, nil, nil, nil,
		metricsTestProjectorMap(map[string]TrainView{"main": view}), func() time.Time { return observedAt })
	result := svc.collect(context.Background(), "main")
	if result.immediateProblem != nil || result.succeeded != 1 {
		t.Fatalf("collect result = %+v, want one successful target", result)
	}
	samples := result.samples

	for _, state := range []string{"accepted", "checking", "passed", "failed"} {
		metricsTestRequireSample(t, samples, metricsNameOpenSegments,
			map[string]string{"target": "main", "state": state}, catalogMetricTypeGauge, 0)
		metricsTestRequireSample(t, samples, metricsNameOldestSegmentAge,
			map[string]string{"target": "main", "state": state}, catalogMetricTypeGauge, 0)
	}
	metricsTestRequireSample(t, samples, metricsNameQueueDepth, map[string]string{"target": "main"}, catalogMetricTypeGauge, 0)
	for _, reason := range metricBlockedReasonValues() {
		metricsTestRequireSample(t, samples, metricsNameBlockedSegments,
			map[string]string{"target": "main", "reason": reason}, catalogMetricTypeGauge, 0)
	}
	metricsTestRequireSample(t, samples, metricsNameTargetBroken, map[string]string{"target": "main"}, catalogMetricTypeGauge, 0)
	metricsTestRequireSample(t, samples, metricsNameTargetPaused, map[string]string{"target": "main"}, catalogMetricTypeGauge, 0)
	metricsTestRequireNoMetric(t, samples, metricsNameResourcesAvailable)
	metricsTestRequireNoMetric(t, samples, metricsNameFirstPassRatio)
	metricsTestRequireNoMetric(t, samples, metricsNameTimeToLandSeconds)
	metricsTestRequireSample(t, samples, metricsNameLastObserved, map[string]string{"target": "main"}, catalogMetricTypeGauge, float64(observedAt.Unix()))
	metricsTestRequireSample(t, samples, metricsNameLanded30d, map[string]string{"target": "main"}, catalogMetricTypeGauge, 0)
	metricsTestRequireNoMetric(t, samples, metricsNameVoided30d)
	for _, resultValue := range []string{"passed", "failed", "other"} {
		metricsTestRequireSample(t, samples, metricsNameCheckRuns30d,
			map[string]string{"target": "main", "result": resultValue}, catalogMetricTypeGauge, 0)
	}
	metricsTestRequireSample(t, samples, metricsNameRetries30d, map[string]string{"target": "main"}, catalogMetricTypeGauge, 0)
	metricsTestRequireSample(t, samples, metricsNameUrgentInserts30d, map[string]string{"target": "main"}, catalogMetricTypeGauge, 0)

	clampedView := TrainView{
		Target: "main",
		Segments: []SegmentView{
			{State: "accepted", AgeSeconds: -5, Blocker: BlockerView{Reason: "none"}},
		},
		ObservedAt: observedAt,
	}
	clampedReport := trainReport{
		Target: "main",
		Landed: []trainLanded{{SegmentID: 1}},
		Checks: trainChecks{Runs: 2, Passed: -1, Failed: 3},
		Rates: trainRates{
			FirstPass:               1.5,
			FirstPassDenominator:    2,
			MedianTimeToLandSeconds: -10,
		},
		Retries:       -4,
		UrgentInserts: -1,
	}
	clamped := metricsViewSamples("main", clampedView)
	clamped = append(clamped, metricsReportSamples("main", clampedReport)...)
	metricsTestRequireSample(t, clamped, metricsNameOldestSegmentAge,
		map[string]string{"target": "main", "state": "accepted"}, catalogMetricTypeGauge, 0)
	metricsTestRequireSample(t, clamped, metricsNameFirstPassRatio,
		map[string]string{"target": "main"}, catalogMetricTypeGauge, 1)
	metricsTestRequireSample(t, clamped, metricsNameTimeToLandSeconds,
		map[string]string{"target": "main"}, catalogMetricTypeGauge, 0)
	metricsTestRequireSample(t, clamped, metricsNameCheckRuns30d,
		map[string]string{"target": "main", "result": "passed"}, catalogMetricTypeGauge, 0)
	metricsTestRequireSample(t, clamped, metricsNameCheckRuns30d,
		map[string]string{"target": "main", "result": "failed"}, catalogMetricTypeGauge, 3)
	metricsTestRequireSample(t, clamped, metricsNameCheckRuns30d,
		map[string]string{"target": "main", "result": "other"}, catalogMetricTypeGauge, 0)
	metricsTestRequireSample(t, clamped, metricsNameRetries30d,
		map[string]string{"target": "main"}, catalogMetricTypeGauge, 0)
	metricsTestRequireSample(t, clamped, metricsNameUrgentInserts30d,
		map[string]string{"target": "main"}, catalogMetricTypeGauge, 0)

	lower := metricsReportSamples("main", trainReport{
		Target: "main",
		Landed: []trainLanded{{SegmentID: 1}},
		Rates:  trainRates{FirstPass: -0.5, FirstPassDenominator: 1, MedianTimeToLandSeconds: 5},
	})
	metricsTestRequireSample(t, lower, metricsNameFirstPassRatio, map[string]string{"target": "main"}, catalogMetricTypeGauge, 0)
	nonNumeric := metricsReportSamples("main", trainReport{
		Target: "main",
		Landed: []trainLanded{{SegmentID: 1}},
		Rates:  trainRates{FirstPass: math.NaN(), FirstPassDenominator: 1},
	})
	metricsTestRequireSample(t, nonNumeric, metricsNameFirstPassRatio, map[string]string{"target": "main"}, catalogMetricTypeGauge, 0)
}

// TestMetricsCollectProcessHistogramsAndCounters covers the four in-process
// histograms, exclusion of other reader histograms, and all three counters.
func TestMetricsCollectProcessHistogramsAndCounters(t *testing.T) {
	observedAt := time.Date(2026, 12, 14, 12, 0, 0, 0, time.UTC)
	reader := &metricsTestReader{histograms: []metrics.Histogram{
		{
			Name:   metricsNameOperationDuration,
			Labels: metrics.Labels{"operation": "observe.train", "status": "200"},
			Bounds: []float64{0.1, 1},
			Counts: []uint64{3, 4, 4},
			Sum:    2.5,
			Count:  4,
		},
		{
			Name:   metricsNameEventsWait,
			Labels: metrics.Labels{"operation": "observe.changes"},
			Bounds: []float64{1, 10},
			Counts: []uint64{1, 2, 3},
			Sum:    12,
			Count:  3,
		},
		{
			Name:   metricsNameGitHubRequest,
			Labels: metrics.Labels{"method": "BranchHead", "outcome": "ok"},
			Bounds: []float64{0.5, 2},
			Counts: []uint64{5, 6, 7},
			Sum:    4.2,
			Count:  7,
		},
		{
			Name:   metricsNameTickDuration,
			Labels: metrics.Labels{"target": "main"},
			Bounds: []float64{0.01, 0.1},
			Counts: []uint64{2, 3, 4},
			Sum:    0.3,
			Count:  4,
		},
		{
			Name:   "merge_train_check_run_duration_seconds",
			Labels: metrics.Labels{"target": "main", "result": "passed"},
			Bounds: []float64{5, 15},
			Counts: []uint64{1, 1, 1},
			Sum:    6,
			Count:  1,
		},
		{
			Name:   "merge_train_unknown_metric",
			Labels: metrics.Labels{"target": "main"},
		},
	}}
	counters := newObserveCounters()
	counters.addRequest("observe.train", 200)
	counters.addRequest("observe.train", 200)
	counters.addRequest("observe.metrics", 200)
	counters.addDelivered("segment_landed")
	counters.addDelivered("segment_landed")
	counters.addDelivered("segment_landed")
	counters.addIncompatible("main", "event_future")
	counters.addIncompatible("main", "event_future")
	train := &metricsTestTrain{
		statusFn: func(_ context.Context, target string) (trainStatus, *problem.Error, error) {
			return trainStatus{Target: target}, nil, nil
		},
		reportFn: func(_ context.Context, _ string, _ *time.Time, _ int) (trainReport, *problem.Error, error) {
			return trainReport{Target: "main"}, nil, nil
		},
	}
	view := TrainView{Target: "main", ObservedAt: observedAt}
	svc := newMetricsService(metricsTestConfig(), train, nil, nil, reader, counters, nil,
		metricsTestProjectorMap(map[string]TrainView{"main": view}), func() time.Time { return observedAt })
	result := svc.collect(context.Background(), "main")
	if result.immediateProblem != nil || result.succeeded != 1 {
		t.Fatalf("collect result = %+v, want one successful target", result)
	}
	samples := result.samples

	wantHistograms := []struct {
		name   string
		labels map[string]string
		bounds []float64
		counts []uint64
		sum    float64
		count  uint64
	}{
		{metricsNameOperationDuration, map[string]string{"operation": "observe.train", "status": "200"}, []float64{0.1, 1}, []uint64{3, 4, 4}, 2.5, 4},
		{metricsNameEventsWait, map[string]string{"operation": "observe.changes"}, []float64{1, 10}, []uint64{1, 2, 3}, 12, 3},
		{metricsNameGitHubRequest, map[string]string{"method": "BranchHead", "outcome": "ok"}, []float64{0.5, 2}, []uint64{5, 6, 7}, 4.2, 7},
		{metricsNameTickDuration, map[string]string{"target": "main"}, []float64{0.01, 0.1}, []uint64{2, 3, 4}, 0.3, 4},
	}
	for _, want := range wantHistograms {
		sample := metricsTestFindSample(t, samples, want.name, want.labels)
		if sample.Type != catalogMetricTypeHistogram || sample.Histogram == nil {
			t.Fatalf("%s sample = %+v, want histogram", want.name, sample)
		}
		if !slices.Equal(sample.Histogram.Bounds, want.bounds) || !slices.Equal(sample.Histogram.Counts, want.counts) {
			t.Errorf("%s bounds=%v counts=%v, want %v and %v", want.name, sample.Histogram.Bounds, sample.Histogram.Counts, want.bounds, want.counts)
		}
		if sample.Histogram.Sum != want.sum || sample.Histogram.Count != want.count {
			t.Errorf("%s sum=%v count=%d, want %v and %d", want.name, sample.Histogram.Sum, sample.Histogram.Count, want.sum, want.count)
		}
	}
	metricsTestRequireNoMetric(t, samples, "merge_train_check_run_duration_seconds")
	metricsTestRequireNoMetric(t, samples, "merge_train_unknown_metric")

	metricsTestRequireSample(t, samples, "observe_requests_total",
		map[string]string{"operation": "observe.train", "status": "200"}, catalogMetricTypeCounter, 2)
	metricsTestRequireSample(t, samples, "observe_requests_total",
		map[string]string{"operation": "observe.metrics", "status": "200"}, catalogMetricTypeCounter, 1)
	metricsTestRequireSample(t, samples, "observe_events_delivered_total",
		map[string]string{"type": "segment_landed"}, catalogMetricTypeCounter, 3)
	metricsTestRequireSample(t, samples, "observe_schema_incompatible_total",
		map[string]string{"target": "main", "event_type": "event_future"}, catalogMetricTypeCounter, 2)

	noReader := newMetricsService(metricsTestConfig(), train, nil, nil, nil, nil, nil,
		metricsTestProjectorMap(map[string]TrainView{"main": view}), func() time.Time { return observedAt })
	noReaderResult := noReader.collect(context.Background(), "main")
	if noReaderResult.immediateProblem != nil || noReaderResult.succeeded != 1 {
		t.Fatalf("collect without reader/counters = %+v, want one successful target", noReaderResult)
	}
	metricsTestRequireSample(t, noReaderResult.samples, metricsNameQueueDepth,
		map[string]string{"target": "main"}, catalogMetricTypeGauge, 0)
}

// TestMetricsCollectTargetFiltering covers multi-target collection and the
// target filter that drops mismatched target-labelled samples while keeping
// global samples.
func TestMetricsCollectTargetFiltering(t *testing.T) {
	observedAt := time.Date(2026, 12, 14, 13, 0, 0, 0, time.UTC)
	train := &metricsTestTrain{
		configFn: func(context.Context) (trainConfig, *problem.Error, error) {
			return trainConfig{Targets: []trainConfigTarget{{Name: "other"}, {Name: "main"}}}, nil, nil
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
						[]uint64{1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1}, 1, 1),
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
		"main":  {Target: "main", ObservedAt: observedAt, Segments: []SegmentView{{State: "accepted"}}},
		"other": {Target: "other", ObservedAt: observedAt, Segments: []SegmentView{{State: "accepted"}}},
	}
	svc := newMetricsService(metricsTestConfig(), train, nil, nil, reader, counters, nil,
		metricsTestProjectorMap(views), func() time.Time { return observedAt })

	all := svc.collect(context.Background(), "")
	if all.immediateProblem != nil || all.targetCount != 2 || all.succeeded != 2 {
		t.Fatalf("config collection = %+v, want two successful targets", all)
	}
	metricsTestRequireSample(t, all.samples, metricsNameQueueDepth, map[string]string{"target": "main"}, catalogMetricTypeGauge, 1)
	metricsTestRequireSample(t, all.samples, metricsNameQueueDepth, map[string]string{"target": "other"}, catalogMetricTypeGauge, 1)
	metricsTestRequireHistogramSample(t, all.samples, metricsNameTickDuration, map[string]string{"target": "main"})
	metricsTestRequireHistogramSample(t, all.samples, metricsNameTickDuration, map[string]string{"target": "other"})
	metricsTestRequireSample(t, all.samples, "observe_schema_incompatible_total",
		map[string]string{"target": "main", "event_type": "event_future"}, catalogMetricTypeCounter, 1)
	metricsTestRequireSample(t, all.samples, "observe_schema_incompatible_total",
		map[string]string{"target": "other", "event_type": "event_future"}, catalogMetricTypeCounter, 1)
	if status, report, config, _ := train.counts(); status != 2 || report != 2 || config != 1 {
		t.Errorf("calls status=%d report=%d config=%d, want 2, 2, 1", status, report, config)
	}
	for index, call := range train.reportSnapshot() {
		if call.limit != 1000 || call.since != nil {
			t.Errorf("report call[%d] limit=%d since=%v, want limit 1000 and omitted since", index, call.limit, call.since)
		}
	}

	explicit := svc.collect(context.Background(), "main")
	if explicit.immediateProblem != nil || explicit.targetCount != 1 || explicit.succeeded != 1 {
		t.Fatalf("explicit collection = %+v, want one successful target", explicit)
	}
	filtered := metricsFilterSamplesByTarget(explicit.samples, "main")
	metricsTestRequireSample(t, filtered, metricsNameQueueDepth, map[string]string{"target": "main"}, catalogMetricTypeGauge, 1)
	metricsTestRequireNoSample(t, filtered, metricsNameQueueDepth, map[string]string{"target": "other"})
	metricsTestRequireHistogramSample(t, filtered, metricsNameTickDuration, map[string]string{"target": "main"})
	metricsTestRequireNoSample(t, filtered, metricsNameTickDuration, map[string]string{"target": "other"})
	metricsTestRequireHistogramSample(t, filtered, metricsNameOperationDuration,
		map[string]string{"operation": "observe.train", "status": "200"})
	metricsTestRequireSample(t, filtered, "observe_requests_total",
		map[string]string{"operation": "observe.train", "status": "200"}, catalogMetricTypeCounter, 1)
	metricsTestRequireSample(t, filtered, "observe_schema_incompatible_total",
		map[string]string{"target": "main", "event_type": "event_future"}, catalogMetricTypeCounter, 1)
	metricsTestRequireNoSample(t, filtered, "observe_schema_incompatible_total",
		map[string]string{"target": "other", "event_type": "event_future"})
	metricsTestFindSample(t, filtered, "merge_train_check_run_duration_seconds",
		map[string]string{"target": "main", "result": "passed"})
}

// TestMetricsCollectErrorsLogsAndEmpty covers empty target lists, config and
// dispatch failures, partial failures, explicit problem passthrough and
// sanitized metrics_collect_failed logs.
func TestMetricsCollectErrorsLogsAndEmpty(t *testing.T) {
	t.Run("empty_targets", func(t *testing.T) {
		train := &metricsTestTrain{
			configFn: func(context.Context) (trainConfig, *problem.Error, error) {
				return trainConfig{Targets: nil}, nil, nil
			},
		}
		reader := &metricsTestReader{}
		svc := newMetricsService(metricsTestConfig(), train, nil, nil, reader, newObserveCounters(), nil, nil, nil)
		result := svc.collect(context.Background(), "")
		if result.immediateProblem != nil || result.targetCount != 0 || result.succeeded != 0 || len(result.samples) != 0 {
			t.Fatalf("collect empty targets = %+v, want no targets and no samples", result)
		}
		if status, report, config, _ := train.counts(); status != 0 || report != 0 || config != 1 {
			t.Errorf("calls status=%d report=%d config=%d, want 0, 0, 1", status, report, config)
		}
		if reader.calls != 0 {
			t.Errorf("reader calls = %d, want 0 for empty targets", reader.calls)
		}
	})

	t.Run("partial_failure_logs_sanitized_cause", func(t *testing.T) {
		logger, buf := metricsTestNewLogCapture()
		train := &metricsTestTrain{
			configFn: func(context.Context) (trainConfig, *problem.Error, error) {
				return trainConfig{Targets: []trainConfigTarget{{Name: "good"}, {Name: "bad"}}}, nil, nil
			},
			statusFn: func(_ context.Context, target string) (trainStatus, *problem.Error, error) {
				if target == "bad" {
					return trainStatus{}, nil, errors.New("dispatch https://alice:hunter2@example.test/path?token=topsecret Bearer abc.def")
				}
				return trainStatus{Target: target}, nil, nil
			},
			reportFn: func(_ context.Context, target string, _ *time.Time, _ int) (trainReport, *problem.Error, error) {
				return trainReport{Target: target}, nil, nil
			},
		}
		view := TrainView{Target: "good", ObservedAt: time.Date(2026, 12, 14, 14, 0, 0, 0, time.UTC)}
		svc := newMetricsService(metricsTestConfig(), train, logger, nil, nil, nil, nil,
			metricsTestProjectorMap(map[string]TrainView{"good": view}), nil)
		result := svc.collect(context.Background(), "")
		if result.immediateProblem != nil || result.targetCount != 2 || result.succeeded != 1 {
			t.Fatalf("collect partial failure = %+v, want one of two successful", result)
		}
		metricsTestRequireSample(t, result.samples, metricsNameQueueDepth, map[string]string{"target": "good"}, catalogMetricTypeGauge, 0)
		metricsTestRequireNoSample(t, result.samples, metricsNameQueueDepth, map[string]string{"target": "bad"})
		records := metricsTestLogRecords(t, buf)
		if len(records) != 1 {
			t.Fatalf("log records = %d, want 1: %v", len(records), records)
		}
		record := records[0]
		if msg := metricsTestLogString(t, record, "msg"); msg != metricsCollectFailedLogMessage {
			t.Errorf("log msg = %q, want %q", msg, metricsCollectFailedLogMessage)
		}
		if level := metricsTestLogString(t, record, "level"); level != "WARN" {
			t.Errorf("log level = %q, want WARN", level)
		}
		if target := metricsTestLogString(t, record, "target"); target != "bad" {
			t.Errorf("log target = %q, want bad", target)
		}
		cause := metricsTestLogString(t, record, "cause")
		for _, secret := range []string{"hunter2", "topsecret", "abc.def"} {
			if strings.Contains(cause, secret) {
				t.Errorf("log cause %q leaks %q", cause, secret)
			}
		}
		if !strings.Contains(cause, "dispatch") {
			t.Errorf("log cause = %q, want dispatch context", cause)
		}
	})

	t.Run("report_failure_skips_target_and_logs", func(t *testing.T) {
		logger, buf := metricsTestNewLogCapture()
		train := &metricsTestTrain{
			configFn: func(context.Context) (trainConfig, *problem.Error, error) {
				return trainConfig{Targets: []trainConfigTarget{{Name: "main"}}}, nil, nil
			},
			statusFn: func(_ context.Context, target string) (trainStatus, *problem.Error, error) {
				return trainStatus{Target: target}, nil, nil
			},
			reportFn: func(context.Context, string, *time.Time, int) (trainReport, *problem.Error, error) {
				return trainReport{}, nil, errors.New("report dispatch failed")
			},
		}
		svc := newMetricsService(metricsTestConfig(), train, logger, nil, nil, nil, nil, nil, nil)
		result := svc.collect(context.Background(), "")
		if result.immediateProblem != nil || result.targetCount != 1 || result.succeeded != 0 {
			t.Fatalf("collect report failure = %+v, want one failed target", result)
		}
		if metricsTestCountMetric(result.samples, metricsNameQueueDepth) != 0 {
			t.Errorf("failed target produced gauge samples")
		}
		records := metricsTestLogRecords(t, buf)
		if len(records) != 1 || metricsTestLogString(t, records[0], "target") != "main" ||
			!strings.Contains(metricsTestLogString(t, records[0], "cause"), "report dispatch failed") {
			t.Errorf("log records = %v, want one for main with cause", records)
		}
	})

	t.Run("all_targets_fail", func(t *testing.T) {
		logger, buf := metricsTestNewLogCapture()
		train := &metricsTestTrain{
			configFn: func(context.Context) (trainConfig, *problem.Error, error) {
				return trainConfig{Targets: []trainConfigTarget{{Name: "a"}, {Name: "b"}}}, nil, nil
			},
			statusFn: func(context.Context, string) (trainStatus, *problem.Error, error) {
				return trainStatus{}, nil, errors.New("train unavailable")
			},
		}
		svc := newMetricsService(metricsTestConfig(), train, logger, nil, nil, nil, nil, nil, nil)
		result := svc.collect(context.Background(), "")
		if result.immediateProblem != nil || result.targetCount != 2 || result.succeeded != 0 {
			t.Fatalf("collect all failed = %+v, want two failed targets", result)
		}
		if reportCalls := train.reportSnapshot(); len(reportCalls) != 0 {
			t.Errorf("report calls = %d, want 0 when status fails", len(reportCalls))
		}
		records := metricsTestLogRecords(t, buf)
		if len(records) != 2 {
			t.Fatalf("log records = %d, want 2", len(records))
		}
		targets := []string{metricsTestLogString(t, records[0], "target"), metricsTestLogString(t, records[1], "target")}
		slices.Sort(targets)
		if !slices.Equal(targets, []string{"a", "b"}) {
			t.Errorf("logged targets = %v, want [a b]", targets)
		}
	})

	t.Run("config_target_problem_logs_and_skips", func(t *testing.T) {
		logger, buf := metricsTestNewLogCapture()
		train := &metricsTestTrain{
			configFn: func(context.Context) (trainConfig, *problem.Error, error) {
				return trainConfig{Targets: []trainConfigTarget{{Name: "main"}}}, nil, nil
			},
			statusFn: func(context.Context, string) (trainStatus, *problem.Error, error) {
				return trainStatus{}, &problem.Error{Status: http.StatusNotFound, Type: problem.ProblemTypePrefix + "not-found", Title: "Not Found", Detail: "target missing"}, nil
			},
		}
		svc := newMetricsService(metricsTestConfig(), train, logger, nil, nil, nil, nil, nil, nil)
		result := svc.collect(context.Background(), "")
		if result.immediateProblem != nil || result.succeeded != 0 {
			t.Fatalf("collect config target problem = %+v, want skipped target", result)
		}
		records := metricsTestLogRecords(t, buf)
		if len(records) != 1 || !strings.Contains(metricsTestLogString(t, records[0], "cause"), "target missing") {
			t.Errorf("log records = %v, want one with target missing cause", records)
		}
	})

	t.Run("explicit_problem_passthrough_without_log", func(t *testing.T) {
		for _, status := range []int{http.StatusBadRequest, http.StatusNotFound} {
			t.Run(http.StatusText(status), func(t *testing.T) {
				logger, buf := metricsTestNewLogCapture()
				train := &metricsTestTrain{
					statusFn: func(context.Context, string) (trainStatus, *problem.Error, error) {
						return trainStatus{}, &problem.Error{
							Status:  status,
							Type:    problem.ProblemTypePrefix + "invalid-request",
							Title:   http.StatusText(status),
							Detail:  "target rejected",
							Ext:     problem.Extensions{"target": "main", "allowed_targets": []string{"main"}},
							Headers: map[string]string{"Retry-After": "1"},
						}, nil
					},
				}
				svc := newMetricsService(metricsTestConfig(), train, logger, nil, nil, nil, nil, nil, nil)
				result := svc.collect(context.Background(), "main")
				if result.immediateProblem == nil {
					t.Fatal("collect returned no immediate problem")
				}
				if result.immediateProblem.Status != status || result.immediateProblem.Detail != "target rejected" {
					t.Errorf("immediate problem = %+v, want status %d and detail", result.immediateProblem, status)
				}
				if got := result.immediateProblem.Ext["target"]; got != "main" {
					t.Errorf("ext target = %v, want main", got)
				}
				if got := result.immediateProblem.Headers["Retry-After"]; got != "1" {
					t.Errorf("Retry-After = %q, want 1", got)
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

	t.Run("config_failures_map", func(t *testing.T) {
		cases := []struct {
			name     string
			err      error
			perr     *problem.Error
			want     int
			wantType string
		}{
			{name: "dispatch_error", err: errors.New("dispatch failed"), want: http.StatusServiceUnavailable, wantType: problem.ProblemTypePrefix + "dependency-unavailable"},
			{name: "invalid_endpoint", err: errInvalidTrainEndpoint, want: http.StatusInternalServerError, wantType: problem.ProblemTypePrefix + "config-error"},
			{name: "problem_passthrough", perr: &problem.Error{Status: http.StatusBadRequest, Type: problem.ProblemTypePrefix + "invalid-request", Title: "Bad Request", Detail: "bad config"}, want: http.StatusBadRequest, wantType: problem.ProblemTypePrefix + "invalid-request"},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				train := &metricsTestTrain{
					configFn: func(context.Context) (trainConfig, *problem.Error, error) {
						return trainConfig{}, tc.perr, tc.err
					},
				}
				svc := newMetricsService(metricsTestConfig(), train, nil, nil, nil, nil, nil, nil, nil)
				result := svc.collect(context.Background(), "")
				if result.immediateProblem == nil {
					t.Fatal("collect returned no immediate problem")
				}
				if result.immediateProblem.Status != tc.want || result.immediateProblem.Type != tc.wantType {
					t.Errorf("problem = %+v, want status %d type %q", result.immediateProblem, tc.want, tc.wantType)
				}
				if tc.err != nil && !errors.Is(tc.err, errInvalidTrainEndpoint) {
					if got := result.immediateProblem.Headers["Retry-After"]; got != observeRetryAfterValue {
						t.Errorf("Retry-After = %q, want %q", got, observeRetryAfterValue)
					}
				}
			})
		}
	})

	t.Run("explicit_dispatch_errors_map", func(t *testing.T) {
		logger, buf := metricsTestNewLogCapture()
		train := &metricsTestTrain{
			statusFn: func(context.Context, string) (trainStatus, *problem.Error, error) {
				return trainStatus{}, nil, errors.New("status unavailable")
			},
		}
		svc := newMetricsService(metricsTestConfig(), train, logger, nil, nil, nil, nil, nil, nil)
		result := svc.collect(context.Background(), "main")
		if result.immediateProblem != nil || result.targetCount != 1 || result.succeeded != 0 {
			t.Fatalf("collect status error = %+v, want skipped explicit target", result)
		}
		records := metricsTestLogRecords(t, buf)
		if len(records) != 1 || metricsTestLogString(t, records[0], "target") != "main" {
			t.Errorf("log records = %v, want one for main", records)
		}

		invalidTrain := &metricsTestTrain{
			statusFn: func(context.Context, string) (trainStatus, *problem.Error, error) {
				return trainStatus{}, nil, errInvalidTrainEndpoint
			},
		}
		svcInvalid := newMetricsService(metricsTestConfig(), invalidTrain, nil, nil, nil, nil, nil, nil, nil)
		invalidResult := svcInvalid.collect(context.Background(), "main")
		if invalidResult.immediateProblem == nil || invalidResult.immediateProblem.Status != http.StatusInternalServerError ||
			invalidResult.immediateProblem.Type != problem.ProblemTypePrefix+"config-error" {
			t.Errorf("invalid endpoint problem = %+v, want 500 config-error", invalidResult.immediateProblem)
		}
	})
}

// TestMetricsCollectTimeoutPerDispatch covers the injected timeout seam bounding
// config, status and report dispatches separately without wall-clock tolerance.
func TestMetricsCollectTimeoutPerDispatch(t *testing.T) {
	immediateTimeout := func(requested *[]time.Duration) timeoutContextFunc {
		return func(ctx context.Context, timeout time.Duration) (context.Context, context.CancelFunc) {
			*requested = append(*requested, timeout)
			child, cancel := context.WithCancel(ctx)
			cancel()
			return child, func() {}
		}
	}
	recordOnlyTimeout := func(requested *[]time.Duration) timeoutContextFunc {
		return func(ctx context.Context, timeout time.Duration) (context.Context, context.CancelFunc) {
			*requested = append(*requested, timeout)
			return context.WithCancel(ctx)
		}
	}

	t.Run("status_timeout", func(t *testing.T) {
		cfg := metricsTestConfig()
		cfg.MetricsTimeout = 250 * time.Millisecond
		logger, buf := metricsTestNewLogCapture()
		var requested []time.Duration
		train := &metricsTestTrain{
			statusFn: func(ctx context.Context, _ string) (trainStatus, *problem.Error, error) {
				<-ctx.Done()
				return trainStatus{}, nil, context.DeadlineExceeded
			},
		}
		svc := newMetricsService(cfg, train, logger, nil, nil, nil, nil, nil, nil)
		svc.timeoutContext = immediateTimeout(&requested)
		result := svc.collect(context.Background(), "main")
		if result.immediateProblem != nil || result.targetCount != 1 || result.succeeded != 0 {
			t.Fatalf("collect timeout = %+v, want failed target", result)
		}
		if len(requested) != 1 || requested[0] != cfg.MetricsTimeout {
			t.Errorf("timeout requests = %v, want [%v]", requested, cfg.MetricsTimeout)
		}
		if reportCalls := train.reportSnapshot(); len(reportCalls) != 0 {
			t.Errorf("report calls = %d, want 0 after status timeout", len(reportCalls))
		}
		records := metricsTestLogRecords(t, buf)
		if len(records) != 1 || metricsTestLogString(t, records[0], "target") != "main" {
			t.Fatalf("log records = %v, want one status timeout warning", records)
		}
		if cause := metricsTestLogString(t, records[0], "cause"); !strings.Contains(cause, "deadline exceeded") {
			t.Errorf("timeout cause = %q, want deadline exceeded", cause)
		}
	})

	t.Run("report_timeout", func(t *testing.T) {
		cfg := metricsTestConfig()
		cfg.MetricsTimeout = 250 * time.Millisecond
		logger, buf := metricsTestNewLogCapture()
		var requested []time.Duration
		train := &metricsTestTrain{
			statusFn: func(_ context.Context, target string) (trainStatus, *problem.Error, error) {
				return trainStatus{Target: target}, nil, nil
			},
			reportFn: func(ctx context.Context, _ string, _ *time.Time, _ int) (trainReport, *problem.Error, error) {
				<-ctx.Done()
				return trainReport{}, nil, context.DeadlineExceeded
			},
		}
		svc := newMetricsService(cfg, train, logger, nil, nil, nil, nil, nil, nil)
		svc.timeoutContext = immediateTimeout(&requested)
		result := svc.collect(context.Background(), "main")
		if result.immediateProblem != nil || result.succeeded != 0 {
			t.Fatalf("collect report timeout = %+v, want failed target", result)
		}
		if len(requested) != 2 || requested[0] != cfg.MetricsTimeout || requested[1] != cfg.MetricsTimeout {
			t.Errorf("timeout requests = %v, want two of %v", requested, cfg.MetricsTimeout)
		}
		if statusCalls := train.statusSnapshot(); len(statusCalls) != 1 {
			t.Errorf("status calls = %d, want 1", len(statusCalls))
		}
		records := metricsTestLogRecords(t, buf)
		if len(records) != 1 || metricsTestLogString(t, records[0], "target") != "main" {
			t.Fatalf("log records = %v, want one report timeout warning", records)
		}
	})

	t.Run("fresh_timeout_for_each_dispatch", func(t *testing.T) {
		cfg := metricsTestConfig()
		cfg.MetricsTimeout = 300 * time.Millisecond
		var requested []time.Duration
		train := &metricsTestTrain{
			statusFn: func(_ context.Context, target string) (trainStatus, *problem.Error, error) {
				return trainStatus{Target: target}, nil, nil
			},
			reportFn: func(_ context.Context, target string, _ *time.Time, _ int) (trainReport, *problem.Error, error) {
				return trainReport{Target: target}, nil, nil
			},
		}
		observedAt := time.Date(2026, 12, 14, 15, 0, 0, 0, time.UTC)
		svc := newMetricsService(cfg, train, nil, nil, nil, nil, nil,
			metricsTestProjectorMap(map[string]TrainView{"main": {Target: "main", ObservedAt: observedAt}}),
			func() time.Time { return observedAt })
		svc.timeoutContext = recordOnlyTimeout(&requested)
		result := svc.collect(context.Background(), "main")
		if result.immediateProblem != nil || result.succeeded != 1 {
			t.Fatalf("collect = %+v, want success", result)
		}
		if len(requested) != 2 || requested[0] != cfg.MetricsTimeout || requested[1] != cfg.MetricsTimeout {
			t.Errorf("timeout requests = %v, want two of %v", requested, cfg.MetricsTimeout)
		}
	})

	t.Run("config_timeout", func(t *testing.T) {
		cfg := metricsTestConfig()
		cfg.MetricsTimeout = 400 * time.Millisecond
		logger, buf := metricsTestNewLogCapture()
		var requested []time.Duration
		train := &metricsTestTrain{
			configFn: func(ctx context.Context) (trainConfig, *problem.Error, error) {
				<-ctx.Done()
				return trainConfig{}, nil, context.DeadlineExceeded
			},
		}
		svc := newMetricsService(cfg, train, logger, nil, nil, nil, nil, nil, nil)
		svc.timeoutContext = immediateTimeout(&requested)
		result := svc.collect(context.Background(), "")
		if result.immediateProblem == nil {
			t.Fatal("collect config timeout returned no immediate problem")
		}
		if result.immediateProblem.Status != http.StatusServiceUnavailable ||
			result.immediateProblem.Type != problem.ProblemTypePrefix+observeDependencyUnavailableType {
			t.Errorf("immediate problem = %+v, want 503 dependency-unavailable", result.immediateProblem)
		}
		if len(requested) != 1 || requested[0] != cfg.MetricsTimeout {
			t.Errorf("timeout requests = %v, want [%v]", requested, cfg.MetricsTimeout)
		}
		if status, report, _, _ := train.counts(); status != 0 || report != 0 {
			t.Errorf("calls after config timeout status=%d report=%d, want 0/0", status, report)
		}
		records := metricsTestLogRecords(t, buf)
		if len(records) != 1 || metricsTestLogString(t, records[0], "msg") != "observe.train_read_failed" ||
			metricsTestLogString(t, records[0], "operation") != "observe.metrics" ||
			metricsTestLogString(t, records[0], "target") != "" {
			t.Fatalf("log records = %v, want one train_read_failed for observe.metrics", records)
		}
	})
}

// TestMetricsHostedResourceAvailableNonNil checks a hosted pool with an explicit
// available count emits the resources available gauge.
func TestMetricsHostedResourceAvailableNonNil(t *testing.T) {
	observedAt := time.Date(2026, 12, 14, 10, 0, 0, 0, time.UTC)
	view := TrainView{
		Target:     "main",
		ObservedAt: observedAt,
		Resources: []ResourceView{
			{Pool: "hosted", Kind: "hosted", Available: metricsTestIntPtr(7), MaxConcurrentJobs: metricsTestIntPtr(10)},
		},
	}
	samples := metricsViewSamples("main", view)
	metricsTestRequireSample(t, samples, metricsNameResourcesAvailable,
		map[string]string{"target": "main", "pool": "hosted"}, catalogMetricTypeGauge, 7)
}

// TestMetricsRequestLogsCarryContextTraceAttrs checks metrics request logs derive
// from the context logger with module=observe and preserved trace attributes.
func TestMetricsRequestLogsCarryContextTraceAttrs(t *testing.T) {
	t.Run("metrics_collect_failed", func(t *testing.T) {
		const traceHex = "4142434445464748494a4b4c4d4e4f50"
		const spanHex = "4142434445464748"
		var buf bytes.Buffer
		base := slog.New(slog.NewJSONHandler(&buf, &slog.HandlerOptions{Level: slog.LevelDebug}))
		moduleLogger := base.With(speedlog.ModuleAttrKey, ModuleName)
		ctx := observeTestTraceContext(t, traceHex, spanHex)
		ctx = observeTestHTTPRequestContext(base, ctx)
		train := &metricsTestTrain{
			statusFn: func(context.Context, string) (trainStatus, *problem.Error, error) {
				return trainStatus{}, nil, errors.New("status dispatch down")
			},
		}
		svc := newMetricsService(metricsTestConfig(), train, moduleLogger, nil, nil, nil, nil, nil, nil)
		svc.collect(ctx, "main")
		record := observeTestRequireSingleModuleRecord(t, &buf, traceHex, spanHex)
		if record["msg"] != metricsCollectFailedLogMessage || record["target"] != "main" ||
			record["cause"] != "status dispatch down" {
			t.Errorf("record fields = %v", record)
		}
	})

	t.Run("train_read_failed_config", func(t *testing.T) {
		const traceHex = "5152535455565758595a5b5c5d5e5f60"
		const spanHex = "5152535455565758"
		var buf bytes.Buffer
		base := slog.New(slog.NewJSONHandler(&buf, &slog.HandlerOptions{Level: slog.LevelDebug}))
		moduleLogger := base.With(speedlog.ModuleAttrKey, ModuleName)
		ctx := observeTestTraceContext(t, traceHex, spanHex)
		ctx = observeTestHTTPRequestContext(base, ctx)
		train := &metricsTestTrain{
			configFn: func(context.Context) (trainConfig, *problem.Error, error) {
				return trainConfig{}, nil, errors.New("config dispatch down")
			},
		}
		svc := newMetricsService(metricsTestConfig(), train, moduleLogger, nil, nil, nil, nil, nil, nil)
		svc.collect(ctx, "")
		record := observeTestRequireSingleModuleRecord(t, &buf, traceHex, spanHex)
		if record["msg"] != "observe.train_read_failed" || record["operation"] != "observe.metrics" ||
			record["target"] != "" || record["cause"] != "config dispatch down" {
			t.Errorf("record fields = %v", record)
		}
	})
}

// TestMetricsPerformanceHistogramValidation checks report performance histograms
// are validated against the catalog, invalid samples are dropped, and parse
// failures are logged.
func TestMetricsPerformanceHistogramValidation(t *testing.T) {
	baseHistogram := func() map[string]any {
		return metricsTestReportHistogram(t,
			"merge_train_check_run_duration_seconds",
			map[string]string{"result": "passed"},
			[]uint64{0, 0, 0, 1, 1, 1, 1, 1, 1, 1, 1, 1},
			12,
			1,
		)
	}
	invalidCases := []struct {
		name      string
		mutate    func(map[string]any)
		causePart string
	}{
		{
			name: "unknown metric",
			mutate: func(h map[string]any) {
				h["name"] = "merge_train_unknown_histogram"
			},
			causePart: "not a report histogram",
		},
		{
			name: "process histogram",
			mutate: func(h map[string]any) {
				h["name"] = metricsNameOperationDuration
				h["labels"] = map[string]string{"operation": "observe.train", "status": "200"}
			},
			causePart: "not a report histogram",
		},
		{
			name: "extra label",
			mutate: func(h map[string]any) {
				h["labels"] = map[string]string{"result": "passed", "extra": "x"}
			},
			causePart: "labels do not match",
		},
		{
			name: "missing label",
			mutate: func(h map[string]any) {
				h["labels"] = map[string]string{}
			},
			causePart: "labels do not match",
		},
		{
			name: "invalid enum value",
			mutate: func(h map[string]any) {
				h["labels"] = map[string]string{"result": "weird"}
			},
			causePart: "not in the catalog",
		},
		{
			name: "kind label uses outcome value",
			mutate: func(h map[string]any) {
				h["name"] = "merge_train_segment_duration_seconds"
				h["labels"] = map[string]string{"kind": "landed", "outcome": "landed"}
			},
			causePart: "not in the catalog",
		},
		{
			name: "wrong bounds",
			mutate: func(h map[string]any) {
				bounds := slices.Clone(definitionOrFail(t, "merge_train_check_run_duration_seconds").Bounds)
				bounds[len(bounds)-1] = 7000
				h["bounds"] = bounds
			},
			causePart: "bounds do not match",
		},
		{
			name: "wrong counts length",
			mutate: func(h map[string]any) {
				h["counts"] = []uint64{0, 1}
			},
			causePart: "counts length",
		},
		{
			name: "non cumulative counts",
			mutate: func(h map[string]any) {
				h["counts"] = []uint64{0, 0, 0, 3, 2, 1, 1, 1, 1, 1, 1, 1}
			},
			causePart: "not cumulative",
		},
		{
			name: "count mismatch",
			mutate: func(h map[string]any) {
				h["count"] = uint64(5)
			},
			causePart: "count does not match",
		},
		{
			name: "negative sum",
			mutate: func(h map[string]any) {
				h["sum_seconds"] = -1.0
			},
			causePart: "sum_seconds is invalid",
		},
	}
	for _, tc := range invalidCases {
		t.Run(tc.name, func(t *testing.T) {
			histogram := baseHistogram()
			tc.mutate(histogram)
			performance := metricsTestPerformanceJSON(t, histogram)
			logger, buf := metricsTestNewLogCapture()
			train := &metricsTestTrain{
				statusFn: func(_ context.Context, target string) (trainStatus, *problem.Error, error) {
					return trainStatus{Target: target}, nil, nil
				},
				reportFn: func(_ context.Context, target string, _ *time.Time, _ int) (trainReport, *problem.Error, error) {
					return trainReport{Target: target, Performance: performance}, nil, nil
				},
			}
			svc := newMetricsService(metricsTestConfig(), train, logger, nil, nil, nil, nil, nil, nil)
			result := svc.collect(context.Background(), "main")
			if result.immediateProblem != nil || result.succeeded != 1 {
				t.Fatalf("collect = %+v, want one successful target", result)
			}
			for _, sample := range result.samples {
				if sample.Type == catalogMetricTypeHistogram {
					t.Errorf("invalid histogram emitted sample %+v", sample)
				}
			}
			records := metricsTestLogRecords(t, buf)
			if len(records) != 1 || metricsTestLogString(t, records[0], "msg") != metricsCollectFailedLogMessage {
				t.Fatalf("logs = %v, want one metrics_collect_failed record", records)
			}
			if metricsTestLogString(t, records[0], "target") != "main" {
				t.Errorf("log target = %v, want main", records[0]["target"])
			}
			cause := metricsTestLogString(t, records[0], "cause")
			if !strings.Contains(cause, "histogram[0]") || !strings.Contains(cause, tc.causePart) {
				t.Errorf("log cause = %q, want histogram[0] and %q", cause, tc.causePart)
			}
		})
	}

	t.Run("valid and invalid entries together", func(t *testing.T) {
		invalid := baseHistogram()
		invalid["name"] = "merge_train_unknown_histogram"
		performance := metricsTestPerformanceJSON(t, baseHistogram(), invalid)
		logger, buf := metricsTestNewLogCapture()
		train := &metricsTestTrain{
			statusFn: func(_ context.Context, target string) (trainStatus, *problem.Error, error) {
				return trainStatus{Target: target}, nil, nil
			},
			reportFn: func(_ context.Context, target string, _ *time.Time, _ int) (trainReport, *problem.Error, error) {
				return trainReport{Target: target, Performance: performance}, nil, nil
			},
		}
		svc := newMetricsService(metricsTestConfig(), train, logger, nil, nil, nil, nil, nil, nil)
		result := svc.collect(context.Background(), "main")
		metricsTestRequireHistogramSample(t, result.samples, "merge_train_check_run_duration_seconds",
			map[string]string{"target": "main", "result": "passed"})
		records := metricsTestLogRecords(t, buf)
		if len(records) != 1 || !strings.Contains(metricsTestLogString(t, records[0], "cause"), "histogram[1]") {
			t.Errorf("logs = %v, want one warning for histogram[1]", records)
		}
	})

	t.Run("parse failure surfaced", func(t *testing.T) {
		logger, buf := metricsTestNewLogCapture()
		train := &metricsTestTrain{
			statusFn: func(_ context.Context, target string) (trainStatus, *problem.Error, error) {
				return trainStatus{Target: target}, nil, nil
			},
			reportFn: func(_ context.Context, target string, _ *time.Time, _ int) (trainReport, *problem.Error, error) {
				return trainReport{Target: target, Performance: json.RawMessage(`{"histograms":`)}, nil, nil
			},
		}
		svc := newMetricsService(metricsTestConfig(), train, logger, nil, nil, nil, nil, nil, nil)
		result := svc.collect(context.Background(), "main")
		if result.immediateProblem != nil || result.succeeded != 1 {
			t.Fatalf("collect = %+v, want one successful target", result)
		}
		metricsTestRequireSample(t, result.samples, metricsNameQueueDepth,
			map[string]string{"target": "main"}, catalogMetricTypeGauge, 0)
		for _, sample := range result.samples {
			if sample.Type == catalogMetricTypeHistogram {
				t.Errorf("parse failure emitted histogram sample %+v", sample)
			}
		}
		records := metricsTestLogRecords(t, buf)
		if len(records) != 1 || metricsTestLogString(t, records[0], "msg") != metricsCollectFailedLogMessage ||
			!strings.Contains(metricsTestLogString(t, records[0], "cause"), "decode performance") {
			t.Errorf("logs = %v, want decode performance warning", records)
		}
	})
}

func definitionOrFail(t *testing.T, name string) metricDefinition {
	t.Helper()
	def, ok := definitionOf(name)
	if !ok {
		t.Fatalf("catalog lacks %s", name)
	}
	return def
}

// TestMetricsConfigInvalidEndpointDetailAndLog checks a runtime config dispatch
// failure logs observe.train_read_failed and names the endpoint in the 500 detail.
func TestMetricsConfigInvalidEndpointDetailAndLog(t *testing.T) {
	var buf bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&buf, &slog.HandlerOptions{Level: slog.LevelDebug}))
	train := &metricsTestTrain{
		configFn: func(context.Context) (trainConfig, *problem.Error, error) {
			return trainConfig{}, nil, errInvalidTrainEndpoint
		},
	}
	svc := newMetricsService(metricsTestConfig(), train, logger, nil, nil, nil, nil, nil, nil)
	result := svc.collect(context.Background(), "")
	if result.immediateProblem == nil {
		t.Fatal("collect config failure returned no immediate problem")
	}
	if result.immediateProblem.Status != http.StatusInternalServerError ||
		result.immediateProblem.Type != problem.ProblemTypePrefix+observeConfigErrorType {
		t.Errorf("immediate problem = %+v, want 500 config-error", result.immediateProblem)
	}
	if !strings.Contains(result.immediateProblem.Detail, `"api"`) {
		t.Errorf("detail = %q, want endpoint name api", result.immediateProblem.Detail)
	}
	records := metricsTestLogRecords(t, &buf)
	if len(records) != 1 || metricsTestLogString(t, records[0], "msg") != "observe.train_read_failed" ||
		metricsTestLogString(t, records[0], "operation") != "observe.metrics" {
		t.Fatalf("logs = %v, want one observe.train_read_failed for observe.metrics", records)
	}
}
