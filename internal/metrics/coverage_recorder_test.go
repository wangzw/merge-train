package metrics

import (
	"context"
	"maps"
	"math"
	"runtime"
	"slices"
	"sync"
	"testing"

	"go.opentelemetry.io/otel/attribute"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
)

// TestRecorderConcurrentValidSamplesAndInvalidDrops checks that concurrent valid samples are exact while invalid samples are discarded.
func TestRecorderConcurrentValidSamplesAndInvalidDrops(t *testing.T) {
	rec, rd := NewWithMeterProvider(nil)

	invalids := []struct {
		name   string
		labels Labels
		value  float64
	}{
		{"merge_train_unknown_seconds", Labels{"target": "main"}, 1},
		{"merge_train_operation_duration_seconds", Labels{"operation": "train.watch", "status": "200"}, 0.1},
		{"merge_train_operation_duration_seconds", Labels{"operation": "observe.train", "status": "99"}, 0.1},
		{"merge_train_operation_duration_seconds", Labels{"operation": "observe.train", "status": "0600"}, 0.1},
		{"merge_train_operation_duration_seconds", Labels{"operation": "observe.train"}, 0.1},
		{"merge_train_operation_duration_seconds", Labels{"operation": "observe.train", "status": "200", "extra": "x"}, 0.1},
		{"merge_train_tick_duration_seconds", Labels{"target": ""}, 0.5},
		{"merge_train_tick_duration_seconds", Labels{"target": "   "}, 0.5},
		{"merge_train_tick_duration_seconds", Labels{"target": "main"}, -0.1},
		{"merge_train_tick_duration_seconds", Labels{"target": "main"}, math.NaN()},
		{"merge_train_tick_duration_seconds", Labels{"target": "main"}, math.Inf(1)},
		{"merge_train_tick_duration_seconds", Labels{"target": "main"}, math.Inf(-1)},
		{"merge_train_breakage_duration_seconds", nil, 60},
		{"merge_train_check_wait_seconds", Labels{"target": "main", "kind": "batch"}, 5},
	}
	for _, sample := range invalids {
		rec.RecordHistogram(sample.name, sample.labels, sample.value)
	}
	if got := rd.Histograms(); len(got) != 0 {
		t.Fatalf("invalid samples produced %d histograms: %+v", len(got), got)
	}

	const (
		opGoroutines   = 8
		opPerGoroutine = 50
		tickGoroutines = 4
		tickPerWorker  = 40
	)
	opName := "merge_train_operation_duration_seconds"
	opLabels := Labels{"operation": "observe.train", "status": "200"}
	tickName := "merge_train_tick_duration_seconds"

	stop := make(chan struct{})
	readerDone := make(chan struct{})
	go func() {
		defer close(readerDone)
		for {
			select {
			case <-stop:
				return
			default:
				for _, histogram := range rd.Histograms() {
					if histogram.Count == 0 || histogram.Count != histogram.Counts[len(histogram.Counts)-1] {
						t.Errorf("inconsistent concurrent snapshot count=%d counts=%v", histogram.Count, histogram.Counts)
					}
					for i := 1; i < len(histogram.Counts); i++ {
						if histogram.Counts[i] < histogram.Counts[i-1] {
							t.Errorf("non-cumulative concurrent snapshot counts=%v", histogram.Counts)
						}
					}
				}
				runtime.Gosched()
			}
		}
	}()

	var wg sync.WaitGroup
	start := make(chan struct{})
	for range opGoroutines {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			for i := range opPerGoroutine {
				if i%3 == 0 {
					rec.RecordHistogram("merge_train_operation_duration_seconds", Labels{"operation": "observe.train", "status": "500"}, 0.02)
				}
				rec.RecordHistogram(opName, opLabels, 0.02)
			}
		}()
	}
	for i := range tickGoroutines {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			target := "main"
			if i%2 == 1 {
				target = "release"
			}
			for range tickPerWorker {
				rec.RecordHistogram("merge_train_tick_duration_seconds", Labels{"target": target}, 0.5)
				rec.RecordHistogram("merge_train_tick_duration_seconds", Labels{"target": "invalid target"}, math.NaN())
			}
		}()
	}
	close(start)
	wg.Wait()
	close(stop)
	<-readerDone

	histograms := rd.Histograms()
	if len(histograms) != 4 {
		t.Fatalf("histograms = %d, want 4: %+v", len(histograms), histograms)
	}
	operation := findHistogram(t, histograms, opName, opLabels)
	wantOperationCount := uint64(opGoroutines * opPerGoroutine)
	if operation.Count != wantOperationCount {
		t.Errorf("operation count = %d, want %d", operation.Count, wantOperationCount)
	}
	if wantSum := float64(wantOperationCount) * 0.02; math.Abs(operation.Sum-wantSum) > 1e-9 {
		t.Errorf("operation sum = %v, want %v", operation.Sum, wantSum)
	}
	wantOperationCounts := []uint64{0, 0, wantOperationCount, wantOperationCount, wantOperationCount, wantOperationCount, wantOperationCount, wantOperationCount, wantOperationCount, wantOperationCount, wantOperationCount, wantOperationCount, wantOperationCount}
	if !slices.Equal(operation.Counts, wantOperationCounts) {
		t.Errorf("operation counts = %v, want %v", operation.Counts, wantOperationCounts)
	}

	operation500 := findHistogram(t, histograms, opName, Labels{"operation": "observe.train", "status": "500"})
	want500 := uint64(0)
	for i := 0; i < opPerGoroutine; i++ {
		if i%3 == 0 {
			want500++
		}
	}
	want500 *= opGoroutines
	if operation500.Count != want500 {
		t.Errorf("status 500 operation count = %d, want %d", operation500.Count, want500)
	}
	if want := float64(want500) * 0.02; math.Abs(operation500.Sum-want) > 1e-9 {
		t.Errorf("status 500 operation sum = %v, want %v", operation500.Sum, want)
	}

	for _, target := range []string{"main", "release"} {
		tick := findHistogram(t, histograms, tickName, Labels{"target": target})
		wantCount := uint64(tickGoroutines / 2 * tickPerWorker)
		if tick.Count != wantCount {
			t.Errorf("tick target %s count = %d, want %d", target, tick.Count, wantCount)
		}
		if wantSum := float64(wantCount) * 0.5; tick.Sum != wantSum {
			t.Errorf("tick target %s sum = %v, want %v", target, tick.Sum, wantSum)
		}
		wantCounts := []uint64{0, 0, 0, 0, 0, wantCount, wantCount, wantCount, wantCount}
		if !slices.Equal(tick.Counts, wantCounts) {
			t.Errorf("tick target %s counts = %v, want %v", target, tick.Counts, wantCounts)
		}
	}
	if _, ok := findHistogramSafe(histograms, tickName, Labels{"target": "invalid target"}); ok {
		t.Error("invalid target produced a histogram series")
	}
}

// TestRecorderHistogramsStableOrderAcrossInsertionOrders checks deterministic name and label ordering regardless of insertion order.
func TestRecorderHistogramsStableOrderAcrossInsertionOrders(t *testing.T) {
	type sample struct {
		name   string
		labels Labels
		value  float64
	}
	samples := []sample{
		{"merge_train_tick_duration_seconds", Labels{"target": "main"}, 0.5},
		{"merge_train_tick_duration_seconds", Labels{"target": "alpha"}, 0.5},
		{"merge_train_operation_duration_seconds", Labels{"status": "500", "operation": "observe.train"}, 0.02},
		{"merge_train_operation_duration_seconds", Labels{"operation": "observe.train", "status": "200"}, 0.02},
		{"merge_train_operation_duration_seconds", Labels{"operation": "train.status", "status": "200"}, 0.02},
		{"merge_train_land_wait_seconds", Labels{"target": "main"}, 1},
		{"merge_train_breakage_duration_seconds", Labels{"target": "main"}, 60},
		{"merge_train_breakage_duration_seconds", Labels{"target": "alpha"}, 120},
		{"merge_train_operation_duration_seconds", Labels{"operation": "observe.train", "status": "200"}, 0.03},
	}
	forwardRec, forwardReader := NewWithMeterProvider(nil)
	for _, item := range samples {
		forwardRec.RecordHistogram(item.name, item.labels, item.value)
	}
	reverseRec, reverseReader := NewWithMeterProvider(nil)
	for i := len(samples) - 1; i >= 0; i-- {
		reverseRec.RecordHistogram(samples[i].name, samples[i].labels, samples[i].value)
	}

	forward := forwardReader.Histograms()
	reverse := reverseReader.Histograms()
	if len(forward) != 8 || len(reverse) != len(forward) {
		t.Fatalf("histogram counts = %d and %d, want 8", len(forward), len(reverse))
	}
	wantOrder := []struct {
		name   string
		labels Labels
	}{
		{"merge_train_breakage_duration_seconds", Labels{"target": "alpha"}},
		{"merge_train_breakage_duration_seconds", Labels{"target": "main"}},
		{"merge_train_land_wait_seconds", Labels{"target": "main"}},
		{"merge_train_operation_duration_seconds", Labels{"operation": "observe.train", "status": "200"}},
		{"merge_train_operation_duration_seconds", Labels{"operation": "observe.train", "status": "500"}},
		{"merge_train_operation_duration_seconds", Labels{"operation": "train.status", "status": "200"}},
		{"merge_train_tick_duration_seconds", Labels{"target": "alpha"}},
		{"merge_train_tick_duration_seconds", Labels{"target": "main"}},
	}
	for i, want := range wantOrder {
		for label, got := range map[string][]Histogram{"forward": forward, "reverse": reverse} {
			if got[i].Name != want.name || !maps.Equal(got[i].Labels, want.labels) {
				t.Errorf("%s histogram %d = %s %v, want %s %v", label, i, got[i].Name, got[i].Labels, want.name, want.labels)
			}
			if !maps.Equal(got[i].Labels, forward[i].Labels) && label == "reverse" {
				t.Errorf("reverse insertion labels mismatch at %d", i)
			}
		}
	}
	for i := range forward {
		if forward[i].Count != reverse[i].Count || forward[i].Sum != reverse[i].Sum || !slices.Equal(forward[i].Counts, reverse[i].Counts) {
			t.Errorf("histogram %d differs by insertion order: forward=%+v reverse=%+v", i, forward[i], reverse[i])
		}
	}
	operation := forward[3]
	if operation.Count != 2 || math.Abs(operation.Sum-0.05) > 1e-12 ||
		!slices.Equal(operation.Counts, []uint64{0, 0, 1, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2}) {
		t.Errorf("aggregated operation series = %+v", operation)
	}

	forward[0].Labels["target"] = "mutated"
	forward[0].Counts[0] = 999
	fresh := forwardReader.Histograms()
	if fresh[0].Labels["target"] != "alpha" || fresh[0].Counts[0] != 0 {
		t.Errorf("snapshot mutation changed stored series: %+v", fresh[0])
	}
}

// TestRecorderSyncHistogramWithMeterProvider checks synchronous OTel writes with attributes, bounds and bucket counts.
func TestRecorderSyncHistogramWithMeterProvider(t *testing.T) {
	reader := sdkmetric.NewManualReader()
	provider := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	t.Cleanup(func() {
		if err := provider.Shutdown(context.Background()); err != nil {
			t.Errorf("shutdown meter provider: %v", err)
		}
	})
	rec, rd := NewWithMeterProvider(provider)

	name := "merge_train_check_wait_seconds"
	labels := Labels{"target": "main", "kind": "segment"}
	values := []float64{0, 1, 2, 15, 15.5, 1800, 1801}
	for _, value := range values {
		rec.RecordHistogram(name, labels, value)
	}
	rec.RecordHistogram(name, labels, math.NaN())
	rec.RecordHistogram(name, Labels{"target": "main", "kind": "invalid"}, 5)
	rec.RecordHistogram(name, Labels{"target": "", "kind": "segment"}, 5)

	collect := func() metricdata.Histogram[float64] {
		t.Helper()
		var rm metricdata.ResourceMetrics
		if err := reader.Collect(context.Background(), &rm); err != nil {
			t.Fatalf("collect OTel metrics: %v", err)
		}
		if len(rm.ScopeMetrics) != 1 {
			t.Fatalf("scope metrics = %d, want 1", len(rm.ScopeMetrics))
		}
		scope := rm.ScopeMetrics[0]
		if scope.Scope.Name != "merge-train/observe" {
			t.Fatalf("scope name = %q, want merge-train/observe", scope.Scope.Name)
		}
		if len(scope.Metrics) != 1 || scope.Metrics[0].Name != name {
			t.Fatalf("metrics = %+v, want only %s", scope.Metrics, name)
		}
		histogram, ok := scope.Metrics[0].Data.(metricdata.Histogram[float64])
		if !ok {
			t.Fatalf("metric data type = %T, want float64 histogram", scope.Metrics[0].Data)
		}
		return histogram
	}

	first := collect()
	if len(first.DataPoints) != 1 {
		t.Fatalf("data points = %d, want 1", len(first.DataPoints))
	}
	point := first.DataPoints[0]
	if got := coverageRecorderAttributeMap(t, point.Attributes); !maps.Equal(got, labels) {
		t.Errorf("OTel attributes = %v, want %v", got, labels)
	}
	wantBounds := []float64{1, 5, 15, 30, 60, 120, 300, 600, 1800}
	if !slices.Equal(point.Bounds, wantBounds) {
		t.Errorf("OTel bounds = %v, want %v", point.Bounds, wantBounds)
	}
	wantBuckets := coverageRecorderBuckets(wantBounds, values)
	if !slices.Equal(point.BucketCounts, wantBuckets) {
		t.Errorf("OTel bucket counts = %v, want %v", point.BucketCounts, wantBuckets)
	}
	wantSum := 0.0
	for _, value := range values {
		wantSum += value
	}
	if point.Count != uint64(len(values)) || math.Abs(point.Sum-wantSum) > 1e-9 {
		t.Errorf("OTel count/sum = %d/%v, want %d/%v", point.Count, point.Sum, len(values), wantSum)
	}

	stored := rd.Histograms()
	if len(stored) != 1 {
		t.Fatalf("in-process histograms = %d, want 1", len(stored))
	}
	if !slices.Equal(stored[0].Bounds, wantBounds) || stored[0].Count != uint64(len(values)) ||
		math.Abs(stored[0].Sum-wantSum) > 1e-9 {
		t.Errorf("in-process histogram = %+v", stored[0])
	}
	wantCumulative := make([]uint64, len(wantBounds)+1)
	for i, bound := range wantBounds {
		for _, value := range values {
			if value <= bound {
				wantCumulative[i]++
			}
		}
	}
	wantCumulative[len(wantBounds)] = uint64(len(values))
	if !slices.Equal(stored[0].Counts, wantCumulative) {
		t.Errorf("in-process cumulative counts = %v, want %v", stored[0].Counts, wantCumulative)
	}

	again := collect()
	if len(again.DataPoints) != 1 || again.DataPoints[0].Count != point.Count ||
		math.Abs(again.DataPoints[0].Sum-point.Sum) > 1e-9 {
		t.Errorf("second collection changed data point: %+v, want %+v", again.DataPoints, point)
	}

	rec.RecordHistogram(name, labels, 5)
	after := collect()
	if len(after.DataPoints) != 1 || after.DataPoints[0].Count != 8 || math.Abs(after.DataPoints[0].Sum-(wantSum+5)) > 1e-9 {
		t.Errorf("post-record count/sum = %+v, want 8 and %v", after.DataPoints, wantSum+5)
	}
}

func coverageRecorderAttributeMap(t *testing.T, set attribute.Set) map[string]string {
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

func coverageRecorderBuckets(bounds, values []float64) []uint64 {
	counts := make([]uint64, len(bounds)+1)
	for _, value := range values {
		index := 0
		for index < len(bounds) && value > bounds[index] {
			index++
		}
		counts[index]++
	}
	return counts
}
