package l2

import (
	"context"
	"net/http"
	"strings"
	"testing"
	"time"

	"go.opentelemetry.io/otel/attribute"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"

	"github.com/wangzw/merge-train/internal/testkit"
)

const (
	observeOTelTestScope           = "merge-train/observe"
	observeOTelTestRecordingWindow = 15 * time.Second
)

var observeOTelTestReportHistogramNames = []string{
	"merge_train_check_run_duration_seconds",
	"merge_train_check_duration_seconds",
	"merge_train_check_wait_seconds",
	"merge_train_land_wait_seconds",
	"merge_train_failure_wait_seconds",
	"merge_train_segment_duration_seconds",
	"merge_train_breakage_duration_seconds",
}

func observeOTelTestProvider(t *testing.T) (*sdkmetric.MeterProvider, *sdkmetric.ManualReader) {
	t.Helper()
	reader := sdkmetric.NewManualReader()
	provider := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	t.Cleanup(func() {
		if err := provider.Shutdown(context.Background()); err != nil {
			t.Errorf("shutdown meter provider: %v", err)
		}
	})
	return provider, reader
}

func observeOTelTestScopeMetrics(collected metricdata.ResourceMetrics) (map[string]metricdata.Metrics, bool) {
	foundScope := false
	metrics := map[string]metricdata.Metrics{}
	for _, scope := range collected.ScopeMetrics {
		if scope.Scope.Name != observeOTelTestScope {
			continue
		}
		foundScope = true
		for _, metric := range scope.Metrics {
			metrics[metric.Name] = metric
		}
	}
	return metrics, foundScope
}

func observeOTelTestCollectWhen(t *testing.T, reader *sdkmetric.ManualReader, ready func(map[string]metricdata.Metrics) bool) map[string]metricdata.Metrics {
	t.Helper()
	var metrics map[string]metricdata.Metrics
	testkit.Eventually(t, observeOTelTestRecordingWindow, func() bool {
		var collected metricdata.ResourceMetrics
		if err := reader.Collect(context.Background(), &collected); err != nil {
			return false
		}
		var foundScope bool
		metrics, foundScope = observeOTelTestScopeMetrics(collected)
		return foundScope && ready(metrics)
	})
	return metrics
}

func observeOTelTestLabelsMatch(set attribute.Set, labels map[string]string) bool {
	if set.Len() != len(labels) {
		return false
	}
	for _, keyValue := range set.ToSlice() {
		if keyValue.Value.Type() != attribute.STRING || labels[string(keyValue.Key)] != keyValue.Value.AsString() {
			return false
		}
	}
	return true
}

func observeOTelTestCounterReady(metrics map[string]metricdata.Metrics, name string, labels map[string]string, want int64) bool {
	metric, ok := metrics[name]
	if !ok {
		return false
	}
	sum, ok := metric.Data.(metricdata.Sum[int64])
	if !ok {
		return false
	}
	for _, point := range sum.DataPoints {
		if observeOTelTestLabelsMatch(point.Attributes, labels) && point.Value >= want {
			return true
		}
	}
	return false
}

func observeOTelTestHistogramReady(metrics map[string]metricdata.Metrics, name string, labels map[string]string, want uint64) bool {
	metric, ok := metrics[name]
	if !ok {
		return false
	}
	histogram, ok := metric.Data.(metricdata.Histogram[float64])
	if !ok {
		return false
	}
	for _, point := range histogram.DataPoints {
		if observeOTelTestLabelsMatch(point.Attributes, labels) && point.Count >= want {
			return true
		}
	}
	return false
}

func observeOTelTestAttributes(t *testing.T, set attribute.Set) map[string]string {
	t.Helper()
	out := make(map[string]string, set.Len())
	for _, keyValue := range set.ToSlice() {
		if keyValue.Value.Type() != attribute.STRING {
			t.Fatalf("attribute %s type = %v, want string", keyValue.Key, keyValue.Value.Type())
		}
		out[string(keyValue.Key)] = keyValue.Value.AsString()
	}
	return out
}

func observeOTelTestEqualLabels(t *testing.T, got, want map[string]string) bool {
	t.Helper()
	if len(got) != len(want) {
		return false
	}
	for key, value := range want {
		if got[key] != value {
			return false
		}
	}
	return true
}

func observeOTelTestGaugePoint(t *testing.T, metrics map[string]metricdata.Metrics, name string, labels map[string]string) float64 {
	t.Helper()
	metric, ok := metrics[name]
	if !ok {
		t.Fatalf("OTel metrics lack gauge %s", name)
	}
	gauge, ok := metric.Data.(metricdata.Gauge[float64])
	if !ok {
		t.Fatalf("metric %s data type = %T, want Gauge[float64]", name, metric.Data)
	}
	for _, point := range gauge.DataPoints {
		if observeOTelTestEqualLabels(t, observeOTelTestAttributes(t, point.Attributes), labels) {
			return point.Value
		}
	}
	t.Fatalf("gauge %s has no data point with attributes %v", name, labels)
	return 0
}

func observeOTelTestCounterPoint(t *testing.T, metrics map[string]metricdata.Metrics, name string, labels map[string]string) int64 {
	t.Helper()
	metric, ok := metrics[name]
	if !ok {
		t.Fatalf("OTel metrics lack counter %s", name)
	}
	sum, ok := metric.Data.(metricdata.Sum[int64])
	if !ok {
		t.Fatalf("metric %s data type = %T, want Sum[int64]", name, metric.Data)
	}
	if !sum.IsMonotonic {
		t.Errorf("counter %s is not monotonic", name)
	}
	for _, point := range sum.DataPoints {
		if observeOTelTestEqualLabels(t, observeOTelTestAttributes(t, point.Attributes), labels) {
			return point.Value
		}
	}
	t.Fatalf("counter %s has no data point with attributes %v", name, labels)
	return 0
}

func observeOTelTestHistogramPoint(t *testing.T, metrics map[string]metricdata.Metrics, name string, labels map[string]string) metricdata.HistogramDataPoint[float64] {
	t.Helper()
	metric, ok := metrics[name]
	if !ok {
		t.Fatalf("OTel metrics lack histogram %s", name)
	}
	histogram, ok := metric.Data.(metricdata.Histogram[float64])
	if !ok {
		t.Fatalf("metric %s data type = %T, want Histogram[float64]", name, metric.Data)
	}
	for _, point := range histogram.DataPoints {
		if observeOTelTestEqualLabels(t, observeOTelTestAttributes(t, point.Attributes), labels) {
			return point
		}
	}
	t.Fatalf("histogram %s has no data point with attributes %v", name, labels)
	return metricdata.HistogramDataPoint[float64]{}
}

func observeOTelTestRequireUint64s(t *testing.T, got, want []uint64, context string) {
	t.Helper()
	if len(got) != len(want) {
		t.Errorf("%s bucket counts length = %d, want %d (%v vs %v)", context, len(got), len(want), got, want)
		return
	}
	for i := range want {
		if got[i] != want[i] {
			t.Errorf("%s bucket counts = %v, want %v", context, got, want)
			return
		}
	}
}

func observeOTelTestRequireFloat64s(t *testing.T, got, want []float64, context string) {
	t.Helper()
	if len(got) != len(want) {
		t.Errorf("%s bounds length = %d, want %d", context, len(got), len(want))
		return
	}
	for i := range want {
		if got[i] != want[i] {
			t.Errorf("%s bounds = %v, want %v", context, got, want)
			return
		}
	}
}

// TestObserveOTelCallbacksAndSyncHistograms checks observable gauges/counters, synchronous histograms and absent report histograms.
func TestObserveOTelCallbacksAndSyncHistograms(t *testing.T) {
	provider, reader := observeOTelTestProvider(t)
	h := observeTestStart(t,
		testkit.WithMeterProvider(provider),
		testkit.WithConfigOverride("train.poll-interval", "24h"),
		testkit.WithConfigOverride("train.max-concurrent-jobs", 2),
	)
	observeTestObserveGet(t, h, "/api/v1/observe/trains/main", nil)
	changesResponse := observeTestObserveGet(t, h, "/api/v1/observe/trains/main/changes?cursor=0&wait=0", nil)
	observeTestRequireStatus(t, changesResponse, http.StatusOK)

	metrics := observeOTelTestCollectWhen(t, reader, func(metrics map[string]metricdata.Metrics) bool {
		return observeOTelTestCounterReady(metrics, "observe_requests_total",
			map[string]string{"operation": "observe.train", "status": "200"}, 1) &&
			observeOTelTestCounterReady(metrics, "observe_requests_total",
				map[string]string{"operation": "observe.changes", "status": "200"}, 1) &&
			observeOTelTestHistogramReady(metrics, "merge_train_operation_duration_seconds",
				map[string]string{"operation": "observe.train", "status": "200"}, 1) &&
			observeOTelTestHistogramReady(metrics, "merge_train_operation_duration_seconds",
				map[string]string{"operation": "observe.changes", "status": "200"}, 1) &&
			observeOTelTestHistogramReady(metrics, "merge_train_events_wait_seconds",
				map[string]string{"operation": "observe.changes"}, 1)
	})
	for _, name := range observeOTelTestReportHistogramNames {
		if _, present := metrics[name]; present {
			t.Errorf("OTel collection contains report histogram %s", name)
		}
	}

	if got := observeOTelTestGaugePoint(t, metrics, "merge_train_queue_depth", map[string]string{"target": "main"}); got != 0 {
		t.Errorf("queue depth gauge = %v, want 0", got)
	}
	if got := observeOTelTestGaugePoint(t, metrics, "merge_train_resources_available", map[string]string{"pool": "hosted", "target": "main"}); got != 2 {
		t.Errorf("resources available gauge = %v, want 2", got)
	}
	if got := observeOTelTestGaugePoint(t, metrics, "merge_train_last_observed_timestamp_seconds", map[string]string{"target": "main"}); got != float64(observeTestClockStart.Unix()) {
		t.Errorf("last observed gauge = %v, want %d", got, observeTestClockStart.Unix())
	}
	for _, state := range []string{"accepted", "checking", "passed", "failed"} {
		if got := observeOTelTestGaugePoint(t, metrics, "merge_train_open_segments", map[string]string{"state": state, "target": "main"}); got != 0 {
			t.Errorf("open segments gauge state=%s = %v, want 0", state, got)
		}
	}
	openSegments, ok := metrics["merge_train_open_segments"]
	if !ok {
		t.Fatal("OTel metrics lack merge_train_open_segments")
	}
	openGauge, ok := openSegments.Data.(metricdata.Gauge[float64])
	if !ok || len(openGauge.DataPoints) != 4 {
		t.Errorf("open segments gauge data points = %d, want 4", len(openGauge.DataPoints))
	}
	blocked, ok := metrics["merge_train_blocked_segments"]
	if !ok {
		t.Fatal("OTel metrics lack merge_train_blocked_segments")
	}
	blockedGauge, ok := blocked.Data.(metricdata.Gauge[float64])
	if !ok || len(blockedGauge.DataPoints) != 8 {
		t.Errorf("blocked segments gauge data points = %d, want 8", len(blockedGauge.DataPoints))
	}

	if got := observeOTelTestCounterPoint(t, metrics, "observe_requests_total", map[string]string{"operation": "observe.train", "status": "200"}); got != 1 {
		t.Errorf("observe.train counter = %d, want 1", got)
	}
	if got := observeOTelTestCounterPoint(t, metrics, "observe_requests_total", map[string]string{"operation": "observe.changes", "status": "200"}); got != 1 {
		t.Errorf("observe.changes counter = %d, want 1", got)
	}
	if _, present := metrics["observe_events_delivered_total"]; present {
		t.Error("observe_events_delivered_total present although no event was delivered")
	}

	operationBounds := []float64{0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30}
	operationPoint := observeOTelTestHistogramPoint(t, metrics, "merge_train_operation_duration_seconds",
		map[string]string{"operation": "observe.train", "status": "200"})
	observeOTelTestRequireFloat64s(t, operationPoint.Bounds, operationBounds, "operation duration")
	if operationPoint.Count != 1 || operationPoint.Sum != 0 {
		t.Errorf("observe.train operation histogram count=%d sum=%v, want 1 and 0", operationPoint.Count, operationPoint.Sum)
	}
	wantOperationBuckets := make([]uint64, len(operationBounds)+1)
	wantOperationBuckets[0] = 1
	observeOTelTestRequireUint64s(t, operationPoint.BucketCounts, wantOperationBuckets, "operation duration")
	changesPoint := observeOTelTestHistogramPoint(t, metrics, "merge_train_operation_duration_seconds",
		map[string]string{"operation": "observe.changes", "status": "200"})
	if changesPoint.Count != 1 || changesPoint.Sum != 0 {
		t.Errorf("observe.changes operation histogram count=%d sum=%v, want 1 and 0", changesPoint.Count, changesPoint.Sum)
	}
	observeOTelTestRequireFloat64s(t, changesPoint.Bounds, operationBounds, "observe.changes operation duration")
	if attrs := observeOTelTestAttributes(t, changesPoint.Attributes); !observeOTelTestEqualLabels(t, attrs,
		map[string]string{"operation": "observe.changes", "status": "200"}) {
		t.Errorf("observe.changes operation attributes = %v", attrs)
	}

	if _, ok := metrics["merge_train_operation_duration_seconds"].Data.(metricdata.Histogram[float64]); !ok {
		t.Error("operation duration is not a synchronous OTel histogram")
	}
	waitBounds := []float64{0.1, 0.5, 1, 2.5, 5, 10, 20, 30}
	waitPoint := observeOTelTestHistogramPoint(t, metrics, "merge_train_events_wait_seconds",
		map[string]string{"operation": "observe.changes"})
	observeOTelTestRequireFloat64s(t, waitPoint.Bounds, waitBounds, "events wait")
	if waitPoint.Count != 1 || waitPoint.Sum != 0 {
		t.Errorf("events wait histogram count=%d sum=%v, want 1 and 0", waitPoint.Count, waitPoint.Sum)
	}
	wantWaitBuckets := make([]uint64, len(waitBounds)+1)
	wantWaitBuckets[0] = 1
	observeOTelTestRequireUint64s(t, waitPoint.BucketCounts, wantWaitBuckets, "events wait")
	if attrs := observeOTelTestAttributes(t, waitPoint.Attributes); !observeOTelTestEqualLabels(t, attrs,
		map[string]string{"operation": "observe.changes"}) {
		t.Errorf("events wait attributes = %v", attrs)
	}

	prometheus := observeTestObserveGet(t, h, "/api/v1/observe/metrics", nil)
	observeTestRequireStatus(t, prometheus, http.StatusOK)
	prometheusBody := string(prometheus.body)
	for _, name := range observeOTelTestReportHistogramNames {
		if !strings.Contains(prometheusBody, "# TYPE "+name+" histogram\n") {
			t.Errorf("Prometheus output lacks report histogram family %s", name)
		}
	}

	afterMetrics := observeOTelTestCollectWhen(t, reader, func(metrics map[string]metricdata.Metrics) bool {
		return observeOTelTestCounterReady(metrics, "observe_requests_total",
			map[string]string{"operation": "observe.metrics", "status": "200"}, 1) &&
			observeOTelTestHistogramReady(metrics, "merge_train_operation_duration_seconds",
				map[string]string{"operation": "observe.metrics", "status": "200"}, 1)
	})
	for _, name := range observeOTelTestReportHistogramNames {
		if _, present := afterMetrics[name]; present {
			t.Errorf("OTel collection after metrics request contains report histogram %s", name)
		}
	}
	if got := observeOTelTestCounterPoint(t, afterMetrics, "observe_requests_total", map[string]string{"operation": "observe.metrics", "status": "200"}); got != 1 {
		t.Errorf("observe.metrics counter = %d, want 1", got)
	}
	metricsPoint := observeOTelTestHistogramPoint(t, afterMetrics, "merge_train_operation_duration_seconds",
		map[string]string{"operation": "observe.metrics", "status": "200"})
	if metricsPoint.Count != 1 || metricsPoint.Sum != 0 {
		t.Errorf("observe.metrics operation histogram count=%d sum=%v, want 1 and 0", metricsPoint.Count, metricsPoint.Sum)
	}

}
