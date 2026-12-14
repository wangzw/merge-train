package metrics

import (
	"context"
	"errors"
	"maps"
	"math"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
)

const otelScopeName = "merge-train/observe"

func newOTelRecorder(t *testing.T) (*sdkmetric.ManualReader, Recorder, Reader) {
	t.Helper()
	reader := sdkmetric.NewManualReader()
	mp := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	t.Cleanup(func() {
		if err := mp.Shutdown(context.Background()); err != nil {
			t.Errorf("shutdown meter provider: %v", err)
		}
	})
	rec, rd := NewWithMeterProvider(mp)
	return reader, rec, rd
}

func collectResourceMetrics(t *testing.T, reader *sdkmetric.ManualReader) metricdata.ResourceMetrics {
	t.Helper()
	var rm metricdata.ResourceMetrics
	if err := reader.Collect(context.Background(), &rm); err != nil {
		t.Fatalf("collect: %v", err)
	}
	return rm
}

func metricCount(rm metricdata.ResourceMetrics) int {
	n := 0
	for _, sm := range rm.ScopeMetrics {
		n += len(sm.Metrics)
	}
	return n
}

func findOTelHistogram(t *testing.T, rm metricdata.ResourceMetrics, name string) (metricdata.Histogram[float64], bool) {
	t.Helper()
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			if m.Name != name {
				continue
			}
			if sm.Scope.Name != otelScopeName {
				t.Errorf("metric %s scope = %q, want %q", name, sm.Scope.Name, otelScopeName)
			}
			hist, ok := m.Data.(metricdata.Histogram[float64])
			if !ok {
				t.Fatalf("metric %s data type = %T, want float64 histogram", name, m.Data)
			}
			return hist, true
		}
	}
	return metricdata.Histogram[float64]{}, false
}

func attributeMap(t *testing.T, set attribute.Set) map[string]string {
	t.Helper()
	out := make(map[string]string, set.Len())
	for _, kv := range set.ToSlice() {
		if kv.Value.Type() != attribute.STRING {
			t.Fatalf("attribute %s type = %v, want string", kv.Key, kv.Value.Type())
		}
		out[string(kv.Key)] = kv.Value.AsString()
	}
	return out
}

func expectedOTelBucketCountsFor(bounds []float64, value float64) []uint64 {
	counts := make([]uint64, len(bounds)+1)
	index := 0
	for index < len(bounds) && value > bounds[index] {
		index++
	}
	counts[index] = 1
	return counts
}

// TestOTelRecordsSynchronouslyWithoutReplay checks scope, labels, bounds, aggregates, and that collection does not replay samples.
func TestOTelRecordsSynchronouslyWithoutReplay(t *testing.T) {
	reader, rec, rd := newOTelRecorder(t)

	initial := collectResourceMetrics(t, reader)
	if metricCount(initial) != 0 || len(initial.ScopeMetrics) != 0 {
		t.Fatalf("initial collection has %d metrics in %d scopes, want empty", metricCount(initial), len(initial.ScopeMetrics))
	}
	if got := rd.Histograms(); len(got) != 0 {
		t.Fatalf("new recorder has %d histograms, want 0", len(got))
	}
	if afterRead := collectResourceMetrics(t, reader); metricCount(afterRead) != 0 || len(afterRead.ScopeMetrics) != 0 {
		t.Fatalf("collection after Histograms has %d metrics in %d scopes, want empty", metricCount(afterRead), len(afterRead.ScopeMetrics))
	}

	name := "merge_train_operation_duration_seconds"
	labels := Labels{"operation": "observe.train", "status": "200"}
	rec.RecordHistogram(name, labels, 0.02)

	first := collectResourceMetrics(t, reader)
	if len(first.ScopeMetrics) != 1 {
		t.Fatalf("collection has %d scopes, want 1", len(first.ScopeMetrics))
	}
	hist, ok := findOTelHistogram(t, first, name)
	if !ok {
		t.Fatalf("collection lacks %s", name)
	}
	if len(hist.DataPoints) != 1 {
		t.Fatalf("%s has %d data points, want 1", name, len(hist.DataPoints))
	}
	point := hist.DataPoints[0]
	if !maps.Equal(attributeMap(t, point.Attributes), labels) {
		t.Errorf("attributes = %v, want %v", attributeMap(t, point.Attributes), labels)
	}
	def, ok := lookupMetric(name)
	if !ok {
		t.Fatalf("catalog lacks %s", name)
	}
	if !slices.Equal(point.Bounds, def.bounds) {
		t.Errorf("bounds = %v, want %v", point.Bounds, def.bounds)
	}
	if point.Count != 1 {
		t.Errorf("count = %d, want 1", point.Count)
	}
	if point.Sum != 0.02 {
		t.Errorf("sum = %v, want 0.02", point.Sum)
	}
	wantBuckets := expectedOTelBucketCountsFor(def.bounds, 0.02)
	if !slices.Equal(point.BucketCounts, wantBuckets) {
		t.Errorf("bucket counts = %v, want %v", point.BucketCounts, wantBuckets)
	}
	if got := rd.Histograms(); len(got) != 1 || got[0].Count != 1 || got[0].Sum != 0.02 {
		t.Errorf("in-process histogram = %+v, want one sample", got)
	}

	if readAgain := rd.Histograms(); len(readAgain) != 1 {
		t.Fatalf("second Histograms read has %d entries, want 1", len(readAgain))
	}
	recollected := collectResourceMetrics(t, reader)
	if len(recollected.ScopeMetrics) != 1 {
		t.Fatalf("recollection has %d scopes, want 1", len(recollected.ScopeMetrics))
	}
	histRecollected, ok := findOTelHistogram(t, recollected, name)
	if !ok {
		t.Fatalf("recollection lacks %s", name)
	}
	if len(histRecollected.DataPoints) != 1 {
		t.Fatalf("recollection has %d data points, want 1", len(histRecollected.DataPoints))
	}
	if point := histRecollected.DataPoints[0]; point.Count != 1 || point.Sum != 0.02 {
		t.Errorf("recollection count=%d sum=%v, want 1 and 0.02", point.Count, point.Sum)
	}

	rec.RecordHistogram(name, labels, 0.01)
	rec.RecordHistogram(name, labels, -1)
	rec.RecordHistogram(name, labels, math.NaN())

	second := collectResourceMetrics(t, reader)
	if len(second.ScopeMetrics) != 1 {
		t.Fatalf("second collection has %d scopes, want 1", len(second.ScopeMetrics))
	}
	histSecond, ok := findOTelHistogram(t, second, name)
	if !ok {
		t.Fatalf("second collection lacks %s", name)
	}
	if len(histSecond.DataPoints) != 1 {
		t.Fatalf("second collection has %d data points, want 1", len(histSecond.DataPoints))
	}
	pointSecond := histSecond.DataPoints[0]
	if pointSecond.Count != 2 {
		t.Errorf("count after second collection = %d, want 2", pointSecond.Count)
	}
	if pointSecond.Sum != 0.03 {
		t.Errorf("sum after second collection = %v, want 0.03", pointSecond.Sum)
	}
}

// TestOTelIgnoresInvalidSamples checks invalid samples produce no OTel data points or in-process histograms.
func TestOTelIgnoresInvalidSamples(t *testing.T) {
	reader, rec, rd := newOTelRecorder(t)
	tickLabels := Labels{"target": "main"}
	opLabels := Labels{"operation": "observe.train", "status": "200"}
	rec.RecordHistogram("merge_train_unknown_seconds", tickLabels, 0.5)
	rec.RecordHistogram("merge_train_operation_duration_seconds", Labels{"operation": "train.watch", "status": "200"}, 0.5)
	rec.RecordHistogram("merge_train_operation_duration_seconds", Labels{"operation": "observe.train", "status": "600"}, 0.5)
	rec.RecordHistogram("merge_train_tick_duration_seconds", Labels{"target": ""}, 0.5)
	rec.RecordHistogram("merge_train_tick_duration_seconds", tickLabels, -1)
	rec.RecordHistogram("merge_train_tick_duration_seconds", tickLabels, math.NaN())
	rec.RecordHistogram("merge_train_tick_duration_seconds", tickLabels, math.Inf(1))
	rec.RecordHistogram("merge_train_tick_duration_seconds", tickLabels, math.Inf(-1))
	rec.RecordHistogram("merge_train_events_wait_seconds", opLabels, 0.5)

	rm := collectResourceMetrics(t, reader)
	if metricCount(rm) != 0 || len(rm.ScopeMetrics) != 0 {
		t.Fatalf("invalid samples produced %d metrics in %d scopes", metricCount(rm), len(rm.ScopeMetrics))
	}
	if got := rd.Histograms(); len(got) != 0 {
		t.Fatalf("invalid samples produced %d in-process histograms", len(got))
	}
}

// TestOTelEveryCatalogMetricRecords checks each catalog metric emits one point with its catalog bounds and labels.
func TestOTelEveryCatalogMetricRecords(t *testing.T) {
	reader, rec, rd := newOTelRecorder(t)
	for _, def := range catalog {
		labels := validLabelsFor(def.name)
		rec.RecordHistogram(def.name, labels, 1)
	}
	if got := rd.Histograms(); len(got) != len(catalog) {
		t.Fatalf("recorded %d in-process histograms, want %d", len(got), len(catalog))
	}
	rm := collectResourceMetrics(t, reader)
	if len(rm.ScopeMetrics) != 1 || rm.ScopeMetrics[0].Scope.Name != otelScopeName {
		t.Fatalf("scopes = %+v, want one %q scope", rm.ScopeMetrics, otelScopeName)
	}
	if metricCount(rm) != len(catalog) {
		t.Fatalf("collection has %d metrics, want %d", metricCount(rm), len(catalog))
	}
	for _, def := range catalog {
		hist, ok := findOTelHistogram(t, rm, def.name)
		if !ok {
			t.Errorf("collection lacks %s", def.name)
			continue
		}
		if len(hist.DataPoints) != 1 {
			t.Errorf("%s has %d data points, want 1", def.name, len(hist.DataPoints))
			continue
		}
		point := hist.DataPoints[0]
		labels := validLabelsFor(def.name)
		if !maps.Equal(attributeMap(t, point.Attributes), labels) {
			t.Errorf("%s attributes = %v, want %v", def.name, attributeMap(t, point.Attributes), labels)
		}
		if !slices.Equal(point.Bounds, def.bounds) {
			t.Errorf("%s bounds = %v, want %v", def.name, point.Bounds, def.bounds)
		}
		if !slices.Equal(point.BucketCounts, expectedOTelBucketCountsFor(def.bounds, 1)) {
			t.Errorf("%s bucket counts = %v, want %v", def.name, point.BucketCounts, expectedOTelBucketCountsFor(def.bounds, 1))
		}
		if point.Count != 1 || point.Sum != 1 {
			t.Errorf("%s count=%d sum=%v, want 1 and 1", def.name, point.Count, point.Sum)
		}
	}
}

// TestOTelLazyInstrumentCreation checks instruments are created only when a legal sample arrives and series stay distinct.
func TestOTelLazyInstrumentCreation(t *testing.T) {
	reader, rec, rd := newOTelRecorder(t)
	tickName := "merge_train_tick_duration_seconds"
	landName := "merge_train_land_wait_seconds"

	rec.RecordHistogram(tickName, Labels{"target": "a"}, 0.5)
	first := collectResourceMetrics(t, reader)
	if metricCount(first) != 1 {
		t.Fatalf("first collection has %d metrics, want 1", metricCount(first))
	}
	if _, ok := findOTelHistogram(t, first, tickName); !ok {
		t.Fatalf("first collection lacks %s", tickName)
	}
	if _, ok := findOTelHistogram(t, first, landName); ok {
		t.Fatalf("first collection unexpectedly has %s", landName)
	}

	rec.RecordHistogram(tickName, Labels{"target": "b"}, 1)
	rec.RecordHistogram(landName, Labels{"target": "a"}, 2)
	second := collectResourceMetrics(t, reader)
	if metricCount(second) != 2 {
		t.Fatalf("second collection has %d metrics, want 2", metricCount(second))
	}
	tick, ok := findOTelHistogram(t, second, tickName)
	if !ok {
		t.Fatalf("second collection lacks %s", tickName)
	}
	if len(tick.DataPoints) != 2 {
		t.Fatalf("%s has %d data points, want 2", tickName, len(tick.DataPoints))
	}
	points := make(map[string]metricdata.HistogramDataPoint[float64], len(tick.DataPoints))
	for _, p := range tick.DataPoints {
		attrs := attributeMap(t, p.Attributes)
		target := attrs["target"]
		if len(attrs) != 1 {
			t.Errorf("unexpected attributes %v", attrs)
		}
		points[target] = p
	}
	for target, wantSum := range map[string]float64{"a": 0.5, "b": 1} {
		p, ok := points[target]
		if !ok {
			t.Errorf("missing data point for target %q", target)
			continue
		}
		if p.Count != 1 || p.Sum != wantSum {
			t.Errorf("target %q count=%d sum=%v, want 1 and %v", target, p.Count, p.Sum, wantSum)
		}
	}
	land, ok := findOTelHistogram(t, second, landName)
	if !ok || len(land.DataPoints) != 1 {
		t.Fatalf("%s data points = %+v, want one", landName, land)
	}
	if got := rd.Histograms(); len(got) != 3 {
		t.Fatalf("in-process histograms = %d, want 3", len(got))
	}
}

// TestOTelNilMeterProviderRecordsInProcess checks a nil provider records only in memory without panicking.
func TestOTelNilMeterProviderRecordsInProcess(t *testing.T) {
	rec, rd := NewWithMeterProvider(nil)
	labels := Labels{"target": "main"}
	rec.RecordHistogram("merge_train_tick_duration_seconds", labels, 0.5)
	rec.RecordHistogram("merge_train_tick_duration_seconds", labels, -1)
	rec.RecordHistogram("unknown", labels, 0.5)
	got := rd.Histograms()
	if len(got) != 1 {
		t.Fatalf("got %d histograms, want 1", len(got))
	}
	if got[0].Name != "merge_train_tick_duration_seconds" || got[0].Count != 1 || got[0].Sum != 0.5 {
		t.Errorf("histogram = %+v, want one tick sample", got[0])
	}
}

type failingMeter struct {
	metric.Meter
}

func (failingMeter) Float64Histogram(string, ...metric.Float64HistogramOption) (metric.Float64Histogram, error) {
	return nil, errors.New("instrument creation failed")
}

type failingMeterProvider struct {
	metric.MeterProvider
}

func (failingMeterProvider) Meter(string, ...metric.MeterOption) metric.Meter {
	return failingMeter{}
}

// TestOTelInstrumentCreationFailureStillRecordsInProcess checks instrument creation errors skip OTel and keep in-process counts.
func TestOTelInstrumentCreationFailureStillRecordsInProcess(t *testing.T) {
	rec, rd := NewWithMeterProvider(failingMeterProvider{})
	labels := Labels{"target": "main"}
	rec.RecordHistogram("merge_train_tick_duration_seconds", labels, 0.5)
	rec.RecordHistogram("merge_train_tick_duration_seconds", labels, 1)
	got := rd.Histograms()
	if len(got) != 1 {
		t.Fatalf("got %d histograms, want 1", len(got))
	}
	if got[0].Count != 2 || got[0].Sum != 1.5 {
		t.Errorf("count=%d sum=%v, want 2 and 1.5", got[0].Count, got[0].Sum)
	}
}

type creationTracker struct {
	mu          sync.Mutex
	calls       map[string]int
	failures    map[string]error
	active      atomic.Int64
	maxActive   atomic.Int64
	createDelay time.Duration
}

func newCreationTracker(createDelay time.Duration) *creationTracker {
	return &creationTracker{
		calls:       make(map[string]int),
		failures:    make(map[string]error),
		createDelay: createDelay,
	}
}

func (t *creationTracker) failMetric(name string, err error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.failures[name] = err
}

func (t *creationTracker) enter(name string) {
	t.mu.Lock()
	t.calls[name]++
	t.mu.Unlock()
	active := t.active.Add(1)
	for {
		previous := t.maxActive.Load()
		if active <= previous || t.maxActive.CompareAndSwap(previous, active) {
			break
		}
	}
}

func (t *creationTracker) leave() {
	t.active.Add(-1)
}

func (t *creationTracker) failureFor(name string) error {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.failures[name]
}

func (t *creationTracker) callCount(name string) int {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.calls[name]
}

func (t *creationTracker) totalCalls() int {
	t.mu.Lock()
	defer t.mu.Unlock()
	total := 0
	for _, count := range t.calls {
		total += count
	}
	return total
}

func (t *creationTracker) maxConcurrentCalls() int64 {
	return t.maxActive.Load()
}

type countingMeter struct {
	metric.Meter
	tracker *creationTracker
}

func (m *countingMeter) Float64Histogram(name string, opts ...metric.Float64HistogramOption) (metric.Float64Histogram, error) {
	m.tracker.enter(name)
	defer m.tracker.leave()
	if m.tracker.createDelay > 0 {
		time.Sleep(m.tracker.createDelay)
	}
	if err := m.tracker.failureFor(name); err != nil {
		return nil, err
	}
	return m.Meter.Float64Histogram(name, opts...)
}

type countingMeterProvider struct {
	metric.MeterProvider
	tracker *creationTracker
}

func (p *countingMeterProvider) Meter(name string, opts ...metric.MeterOption) metric.Meter {
	return &countingMeter{Meter: p.MeterProvider.Meter(name, opts...), tracker: p.tracker}
}

func newCountingOTelRecorder(t *testing.T, createDelay time.Duration) (*sdkmetric.ManualReader, Recorder, Reader, *creationTracker) {
	t.Helper()
	reader := sdkmetric.NewManualReader()
	mp := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	t.Cleanup(func() {
		if err := mp.Shutdown(context.Background()); err != nil {
			t.Errorf("shutdown meter provider: %v", err)
		}
	})
	tracker := newCreationTracker(createDelay)
	rec, rd := NewWithMeterProvider(&countingMeterProvider{MeterProvider: mp, tracker: tracker})
	return reader, rec, rd, tracker
}

func scaleBucketCounts(counts []uint64, n uint64) []uint64 {
	out := make([]uint64, len(counts))
	for i, count := range counts {
		out[i] = count * n
	}
	return out
}

func expectedInProcessBucketCountsFor(bounds []float64, value float64, count uint64) []uint64 {
	counts := make([]uint64, len(bounds)+1)
	index := 0
	for index < len(bounds) && value > bounds[index] {
		index++
	}
	for i := index; i < len(counts); i++ {
		counts[i] = count
	}
	return counts
}

// TestOTelCreatesInstrumentsLazilyAfterValidation checks Float64Histogram is called only once per metric name on the first valid sample.
func TestOTelCreatesInstrumentsLazilyAfterValidation(t *testing.T) {
	reader, rec, rd, tracker := newCountingOTelRecorder(t, 0)
	tickName := "merge_train_tick_duration_seconds"
	landName := "merge_train_land_wait_seconds"
	operationName := "merge_train_operation_duration_seconds"

	if got := tracker.totalCalls(); got != 0 {
		t.Fatalf("constructor made %d Float64Histogram calls, want 0", got)
	}
	invalid := []struct {
		name    string
		metric  string
		labels  Labels
		seconds float64
	}{
		{"unknown-metric", "merge_train_unknown_seconds", Labels{"target": "main"}, 0.5},
		{"empty-target", tickName, Labels{"target": ""}, 0.5},
		{"whitespace-target", tickName, Labels{"target": " \t "}, 0.5},
		{"bad-enum", operationName, Labels{"operation": "train.watch", "status": "200"}, 0.5},
		{"missing-label", operationName, Labels{"operation": "observe.train"}, 0.5},
		{"extra-label", tickName, Labels{"target": "main", "extra": "x"}, 0.5},
		{"negative-seconds", tickName, Labels{"target": "main"}, -1},
		{"nan-seconds", tickName, Labels{"target": "main"}, math.NaN()},
		{"inf-seconds", tickName, Labels{"target": "main"}, math.Inf(1)},
	}
	for _, tc := range invalid {
		rec.RecordHistogram(tc.metric, tc.labels, tc.seconds)
		if got := tracker.totalCalls(); got != 0 {
			t.Fatalf("invalid sample %s caused %d Float64Histogram calls, want 0", tc.name, got)
		}
		if got := tracker.callCount(tc.metric); got != 0 {
			t.Fatalf("invalid sample %s created instrument for %s", tc.name, tc.metric)
		}
	}
	if got := rd.Histograms(); len(got) != 0 {
		t.Fatalf("invalid samples produced %d in-process histograms, want 0", len(got))
	}
	if rm := collectResourceMetrics(t, reader); metricCount(rm) != 0 {
		t.Fatalf("invalid samples produced %d OTel metrics, want 0", metricCount(rm))
	}

	rec.RecordHistogram(tickName, Labels{"target": " "}, 0.5)
	if got := tracker.totalCalls(); got != 0 {
		t.Fatalf("invalid sample after invalid phase made %d Float64Histogram calls, want 0", got)
	}
	rec.RecordHistogram(tickName, Labels{"target": "a"}, 0.5)
	if got := tracker.callCount(tickName); got != 1 {
		t.Fatalf("first valid %s sample made %d Float64Histogram calls, want 1", tickName, got)
	}
	if got := tracker.totalCalls(); got != 1 {
		t.Fatalf("total Float64Histogram calls = %d, want 1", got)
	}
	rec.RecordHistogram(tickName, Labels{"target": "b"}, 1)
	rec.RecordHistogram(tickName, Labels{"target": "a"}, -1)
	rec.RecordHistogram(tickName, Labels{"target": "a"}, math.NaN())
	if got := tracker.callCount(tickName); got != 1 {
		t.Errorf("repeat samples for %s made %d Float64Histogram calls, want 1", tickName, got)
	}
	if got := tracker.totalCalls(); got != 1 {
		t.Errorf("total Float64Histogram calls after repeat samples = %d, want 1", got)
	}

	rec.RecordHistogram(landName, Labels{"target": "a"}, 2)
	rec.RecordHistogram(landName, Labels{"target": "b"}, 3)
	if got := tracker.callCount(landName); got != 1 {
		t.Errorf("Float64Histogram calls for %s = %d, want 1", landName, got)
	}
	if got := tracker.totalCalls(); got != 2 {
		t.Errorf("total Float64Histogram calls = %d, want 2", got)
	}

	for _, def := range catalog {
		labels := validLabelsFor(def.name)
		rec.RecordHistogram(def.name, labels, 0.5)
		rec.RecordHistogram(def.name, labels, 0.75)
	}
	for _, def := range catalog {
		if got := tracker.callCount(def.name); got != 1 {
			t.Errorf("Float64Histogram calls for %s = %d, want 1", def.name, got)
		}
	}
	if got := tracker.totalCalls(); got != len(catalog) {
		t.Errorf("total Float64Histogram calls = %d, want %d", got, len(catalog))
	}
	rm := collectResourceMetrics(t, reader)
	if got := metricCount(rm); got != len(catalog) {
		t.Errorf("collection has %d metrics, want %d", got, len(catalog))
	}
}

// TestOTelConcurrentCreationRecordsAllMetricsAndSerializes checks concurrent catalog writes create one serialized instrument per metric with exact aggregates.
func TestOTelConcurrentCreationRecordsAllMetricsAndSerializes(t *testing.T) {
	reader, rec, rd, tracker := newCountingOTelRecorder(t, time.Millisecond)
	const (
		workersPerMetric = 8
		recordsPerWorker = 10
	)
	values := map[string]float64{
		"merge_train_check_run_duration_seconds":      300,
		"merge_train_check_duration_seconds":          60,
		"merge_train_check_wait_seconds":              15,
		"merge_train_land_wait_seconds":               5,
		"merge_train_failure_wait_seconds":            30,
		"merge_train_segment_duration_seconds":        600,
		"merge_train_breakage_duration_seconds":       1800,
		"merge_train_operation_duration_seconds":      0.5,
		"merge_train_events_wait_seconds":             2.5,
		"merge_train_github_request_duration_seconds": 0.25,
		"merge_train_tick_duration_seconds":           0.5,
	}
	if len(values) != len(catalog) {
		t.Fatalf("test value table has %d entries, catalog has %d", len(values), len(catalog))
	}
	start := make(chan struct{})
	var wg sync.WaitGroup
	for _, def := range catalog {
		value, ok := values[def.name]
		if !ok {
			t.Fatalf("missing test value for %s", def.name)
		}
		labels := validLabelsFor(def.name)
		for range workersPerMetric {
			wg.Add(1)
			go func(name string, labels Labels, value float64) {
				defer wg.Done()
				<-start
				for range recordsPerWorker {
					rec.RecordHistogram(name, labels, value)
				}
			}(def.name, labels, value)
		}
	}
	close(start)
	wg.Wait()

	for _, def := range catalog {
		if got := tracker.callCount(def.name); got != 1 {
			t.Errorf("Float64Histogram calls for %s = %d, want 1", def.name, got)
		}
	}
	if got := tracker.totalCalls(); got != len(catalog) {
		t.Errorf("total Float64Histogram calls = %d, want %d", got, len(catalog))
	}
	if got := tracker.maxConcurrentCalls(); got != 1 {
		t.Errorf("max concurrent Float64Histogram calls = %d, want 1", got)
	}

	inProcess := rd.Histograms()
	if len(inProcess) != len(catalog) {
		t.Fatalf("in-process histograms = %d, want %d", len(inProcess), len(catalog))
	}
	rm := collectResourceMetrics(t, reader)
	if metricCount(rm) != len(catalog) {
		t.Fatalf("collection has %d metrics, want %d", metricCount(rm), len(catalog))
	}
	for _, def := range catalog {
		labels := validLabelsFor(def.name)
		value := values[def.name]
		wantCount := uint64(workersPerMetric * recordsPerWorker)
		wantSum := float64(wantCount) * value
		wantOTelBuckets := scaleBucketCounts(expectedOTelBucketCountsFor(def.bounds, value), wantCount)
		wantInProcessCounts := expectedInProcessBucketCountsFor(def.bounds, value, wantCount)

		inProcessHist := findHistogram(t, inProcess, def.name, labels)
		if !slices.Equal(inProcessHist.Bounds, def.bounds) {
			t.Errorf("%s in-process bounds = %v, want %v", def.name, inProcessHist.Bounds, def.bounds)
		}
		if !slices.Equal(inProcessHist.Counts, wantInProcessCounts) {
			t.Errorf("%s in-process counts = %v, want %v", def.name, inProcessHist.Counts, wantInProcessCounts)
		}
		if inProcessHist.Count != wantCount || inProcessHist.Sum != wantSum {
			t.Errorf("%s in-process count=%d sum=%v, want %d and %v", def.name, inProcessHist.Count, inProcessHist.Sum, wantCount, wantSum)
		}

		hist, ok := findOTelHistogram(t, rm, def.name)
		if !ok {
			t.Errorf("collection lacks %s", def.name)
			continue
		}
		if len(hist.DataPoints) != 1 {
			t.Errorf("%s has %d data points, want 1", def.name, len(hist.DataPoints))
			continue
		}
		point := hist.DataPoints[0]
		if !maps.Equal(attributeMap(t, point.Attributes), labels) {
			t.Errorf("%s attributes = %v, want %v", def.name, attributeMap(t, point.Attributes), labels)
		}
		if !slices.Equal(point.Bounds, def.bounds) {
			t.Errorf("%s OTel bounds = %v, want %v", def.name, point.Bounds, def.bounds)
		}
		if point.Count != wantCount || point.Sum != wantSum {
			t.Errorf("%s OTel count=%d sum=%v, want %d and %v", def.name, point.Count, point.Sum, wantCount, wantSum)
		}
		if !slices.Equal(point.BucketCounts, wantOTelBuckets) {
			t.Errorf("%s OTel bucket counts = %v, want %v", def.name, point.BucketCounts, wantOTelBuckets)
		}
	}
}

// TestOTelInstrumentCreationFailureIsIsolatedPerMetric checks one metric's creation failure is cached without blocking other metrics.
func TestOTelInstrumentCreationFailureIsIsolatedPerMetric(t *testing.T) {
	reader, rec, rd, tracker := newCountingOTelRecorder(t, 0)
	failingName := "merge_train_tick_duration_seconds"
	workingName := "merge_train_land_wait_seconds"
	failingLabels := Labels{"target": "a"}
	workingLabels := Labels{"target": "main"}
	tracker.failMetric(failingName, errors.New("instrument creation failed"))

	rec.RecordHistogram(failingName, failingLabels, 0.5)
	rec.RecordHistogram(failingName, failingLabels, 1)
	if got := tracker.callCount(failingName); got != 1 {
		t.Fatalf("failed metric creation attempts = %d, want 1", got)
	}
	rec.RecordHistogram(workingName, workingLabels, 1.5)
	rec.RecordHistogram(workingName, workingLabels, 2.5)
	if got := tracker.callCount(failingName); got != 1 {
		t.Errorf("failed metric creation attempts after other metric succeeded = %d, want 1", got)
	}
	if got := tracker.callCount(workingName); got != 1 {
		t.Errorf("working metric creation calls = %d, want 1", got)
	}
	if got := tracker.totalCalls(); got != 2 {
		t.Errorf("total Float64Histogram calls = %d, want 2", got)
	}
	if got := tracker.maxConcurrentCalls(); got != 1 {
		t.Errorf("max concurrent Float64Histogram calls = %d, want 1", got)
	}

	histograms := rd.Histograms()
	if len(histograms) != 2 {
		t.Fatalf("in-process histograms = %d, want 2", len(histograms))
	}
	failed := findHistogram(t, histograms, failingName, failingLabels)
	if failed.Count != 2 || failed.Sum != 1.5 {
		t.Errorf("%s in-process count=%d sum=%v, want 2 and 1.5", failingName, failed.Count, failed.Sum)
	}
	working := findHistogram(t, histograms, workingName, workingLabels)
	if working.Count != 2 || working.Sum != 4 {
		t.Errorf("%s in-process count=%d sum=%v, want 2 and 4", workingName, working.Count, working.Sum)
	}

	rm := collectResourceMetrics(t, reader)
	if metricCount(rm) != 1 {
		t.Fatalf("collection has %d metrics, want 1", metricCount(rm))
	}
	if _, ok := findOTelHistogram(t, rm, failingName); ok {
		t.Errorf("collection unexpectedly contains failed metric %s", failingName)
	}
	hist, ok := findOTelHistogram(t, rm, workingName)
	if !ok {
		t.Fatalf("collection lacks working metric %s", workingName)
	}
	if len(hist.DataPoints) != 1 {
		t.Fatalf("%s has %d data points, want 1", workingName, len(hist.DataPoints))
	}
	point := hist.DataPoints[0]
	if point.Count != 2 || point.Sum != 4 {
		t.Errorf("%s OTel count=%d sum=%v, want 2 and 4", workingName, point.Count, point.Sum)
	}
	def, ok := lookupMetric(workingName)
	if !ok {
		t.Fatalf("catalog lacks %s", workingName)
	}
	wantBuckets := make([]uint64, len(def.bounds)+1)
	for _, value := range []float64{1.5, 2.5} {
		for i, count := range expectedOTelBucketCountsFor(def.bounds, value) {
			wantBuckets[i] += count
		}
	}
	if !slices.Equal(point.BucketCounts, wantBuckets) {
		t.Errorf("%s OTel bucket counts = %v, want %v", workingName, point.BucketCounts, wantBuckets)
	}
}
