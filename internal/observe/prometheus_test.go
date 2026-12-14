package observe

import (
	"math"
	"strconv"
	"strings"
	"testing"
)

// TestPrometheusEmptyInput checks that nil and empty sample slices render an empty body.
func TestPrometheusEmptyInput(t *testing.T) {
	for _, samples := range [][]MetricSample{nil, {}} {
		if got := renderPrometheus(samples); len(got) != 0 {
			t.Errorf("renderPrometheus(%v) = %q, want empty", samples, got)
		}
	}
}

// TestPrometheusSortsAndFormatsScalars checks metric, label, and series ordering plus integer and float value formatting.
func TestPrometheusSortsAndFormatsScalars(t *testing.T) {
	samples := []MetricSample{
		{Name: "merge_train_open_segments", Type: "gauge", Labels: map[string]string{"target": "main", "state": "passed"}, Value: 3},
		{Name: "merge_train_open_segments", Type: "gauge", Labels: map[string]string{"target": "integ", "state": "accepted"}, Value: 2},
		{Name: "merge_train_queue_depth", Type: "gauge", Labels: map[string]string{"target": "main"}, Value: 0},
		{Name: "observe_events_delivered_total", Type: "counter", Labels: map[string]string{"type": "segment_landed"}, Value: 42},
		{Name: "merge_train_time_to_land_seconds", Type: "gauge", Labels: map[string]string{"target": "main"}, Value: 0.125},
		{Name: "merge_train_last_observed_timestamp_seconds", Type: "gauge", Labels: map[string]string{"target": "main"}, Value: 1765000000},
		{Name: "merge_train_open_segments", Type: "gauge", Labels: map[string]string{"target": "main", "state": "accepted"}, Value: 1},
		{Name: "merge_train_open_segments", Type: "gauge", Labels: map[string]string{"target": "main", "state": "failed"}, Value: 1.5},
	}
	want := "" +
		"# HELP merge_train_last_observed_timestamp_seconds Unix timestamp in seconds of the last observed snapshot.\n" +
		"# TYPE merge_train_last_observed_timestamp_seconds gauge\n" +
		"merge_train_last_observed_timestamp_seconds{target=\"main\"} 1765000000\n" +
		"# HELP merge_train_open_segments Number of open merge segments by state.\n" +
		"# TYPE merge_train_open_segments gauge\n" +
		"merge_train_open_segments{state=\"accepted\",target=\"integ\"} 2\n" +
		"merge_train_open_segments{state=\"accepted\",target=\"main\"} 1\n" +
		"merge_train_open_segments{state=\"failed\",target=\"main\"} 1.5\n" +
		"merge_train_open_segments{state=\"passed\",target=\"main\"} 3\n" +
		"# HELP merge_train_queue_depth Number of open merge segments queued for the target.\n" +
		"# TYPE merge_train_queue_depth gauge\n" +
		"merge_train_queue_depth{target=\"main\"} 0\n" +
		"# HELP merge_train_time_to_land_seconds Median time in seconds to land a segment over the 30-day window.\n" +
		"# TYPE merge_train_time_to_land_seconds gauge\n" +
		"merge_train_time_to_land_seconds{target=\"main\"} 0.125\n" +
		"# HELP observe_events_delivered_total Total number of events delivered in change pages by this process.\n" +
		"# TYPE observe_events_delivered_total counter\n" +
		"observe_events_delivered_total{type=\"segment_landed\"} 42\n"
	if got := string(renderPrometheus(samples)); got != want {
		t.Errorf("renderPrometheus output mismatch\n--- got ---\n%s--- want ---\n%s", got, want)
	}
}

// TestPrometheusScalarWithoutLabels checks that a sample with no labels omits the label braces.
func TestPrometheusScalarWithoutLabels(t *testing.T) {
	samples := []MetricSample{
		{Name: "merge_train_queue_depth", Type: "gauge", Value: 1},
	}
	want := "# HELP merge_train_queue_depth Number of open merge segments queued for the target.\n" +
		"# TYPE merge_train_queue_depth gauge\n" +
		"merge_train_queue_depth 1\n"
	if got := string(renderPrometheus(samples)); got != want {
		t.Errorf("renderPrometheus output = %q, want %q", got, want)
	}
}

// TestPrometheusDeduplicatesLabelGroups checks that duplicate metric and label combinations render once with the last sample.
func TestPrometheusDeduplicatesLabelGroups(t *testing.T) {
	samples := []MetricSample{
		{Name: "merge_train_queue_depth", Type: "gauge", Labels: map[string]string{"target": "main"}, Value: 3},
		{Name: "merge_train_queue_depth", Type: "gauge", Labels: map[string]string{"target": "main"}, Value: 7},
		{Name: "merge_train_queue_depth", Type: "gauge", Labels: map[string]string{"target": "other"}, Value: 1},
	}
	got := string(renderPrometheus(samples))
	if count := strings.Count(got, "merge_train_queue_depth{target=\"main\"}"); count != 1 {
		t.Fatalf("duplicate label group rendered %d times, output:\n%s", count, got)
	}
	want := "# HELP merge_train_queue_depth Number of open merge segments queued for the target.\n" +
		"# TYPE merge_train_queue_depth gauge\n" +
		"merge_train_queue_depth{target=\"main\"} 7\n" +
		"merge_train_queue_depth{target=\"other\"} 1\n"
	if got != want {
		t.Errorf("renderPrometheus output mismatch\n--- got ---\n%s--- want ---\n%s", got, want)
	}
}

// TestPrometheusEscapesLabelsAndHelp checks Prometheus escaping of label values and HELP text.
func TestPrometheusEscapesLabelsAndHelp(t *testing.T) {
	samples := []MetricSample{
		{
			Name:   "merge_train_queue_depth",
			Type:   "gauge",
			Labels: map[string]string{"target": "a\\b\"c\nd"},
			Value:  1,
		},
	}
	want := "# HELP merge_train_queue_depth Number of open merge segments queued for the target.\n" +
		"# TYPE merge_train_queue_depth gauge\n" +
		"merge_train_queue_depth{target=\"a\\\\b\\\"c\\nd\"} 1\n"
	if got := string(renderPrometheus(samples)); got != want {
		t.Errorf("label escaping output mismatch\n--- got ---\n%s--- want ---\n%s", got, want)
	}

	lookup := func(name string) (metricDefinition, bool) {
		if name == "test_help_metric" {
			return metricDefinition{
				Name: name,
				Type: "gauge",
				Help: "line1\\path\nline2 \"quoted\"",
			}, true
		}
		return metricDefinition{}, false
	}
	helpAndSamples := []MetricSample{
		{Name: "test_help_metric", Type: "gauge", Labels: map[string]string{"k": "v"}, Value: 1},
	}
	wantHelp := `# HELP test_help_metric line1\\path\nline2 "quoted"
# TYPE test_help_metric gauge
test_help_metric{k="v"} 1
`
	if got := string(renderPrometheusWithLookup(helpAndSamples, lookup)); got != wantHelp {
		t.Errorf("HELP escaping output mismatch\n--- got ---\n%s--- want ---\n%s", got, wantHelp)
	}
}

// TestPrometheusHistogramFormatting checks bucket ordering, le label placement, float bound formatting, sum, and +Inf count.
func TestPrometheusHistogramFormatting(t *testing.T) {
	samples := []MetricSample{
		{
			Name:   "merge_train_check_wait_seconds",
			Type:   "histogram",
			Labels: map[string]string{"target": "main", "kind": "urgent"},
			Histogram: &HistogramSample{
				Bounds: []float64{5, 1, 15},
				Counts: []uint64{2, 1, 3, 4},
				Sum:    12.5,
				Count:  4,
			},
		},
	}
	want := "# HELP merge_train_check_wait_seconds Wait in seconds from segment acceptance to the first check run by kind.\n" +
		"# TYPE merge_train_check_wait_seconds histogram\n" +
		"merge_train_check_wait_seconds_bucket{kind=\"urgent\",target=\"main\",le=\"1\"} 1\n" +
		"merge_train_check_wait_seconds_bucket{kind=\"urgent\",target=\"main\",le=\"5\"} 2\n" +
		"merge_train_check_wait_seconds_bucket{kind=\"urgent\",target=\"main\",le=\"15\"} 3\n" +
		"merge_train_check_wait_seconds_bucket{kind=\"urgent\",target=\"main\",le=\"+Inf\"} 4\n" +
		"merge_train_check_wait_seconds_sum{kind=\"urgent\",target=\"main\"} 12.5\n" +
		"merge_train_check_wait_seconds_count{kind=\"urgent\",target=\"main\"} 4\n"
	if got := string(renderPrometheus(samples)); got != want {
		t.Errorf("histogram output mismatch\n--- got ---\n%s--- want ---\n%s", got, want)
	}

	floatSamples := []MetricSample{
		{
			Name:   "merge_train_operation_duration_seconds",
			Type:   "histogram",
			Labels: map[string]string{"status": "200", "operation": "observe.train"},
			Histogram: &HistogramSample{
				Bounds: []float64{0.005, 0.5, 5},
				Counts: []uint64{1, 2, 3, 4},
				Sum:    0.5,
				Count:  4,
			},
		},
	}
	wantFloat := "# HELP merge_train_operation_duration_seconds Duration in seconds of operation handling excluding long-poll waits.\n" +
		"# TYPE merge_train_operation_duration_seconds histogram\n" +
		"merge_train_operation_duration_seconds_bucket{operation=\"observe.train\",status=\"200\",le=\"0.005\"} 1\n" +
		"merge_train_operation_duration_seconds_bucket{operation=\"observe.train\",status=\"200\",le=\"0.5\"} 2\n" +
		"merge_train_operation_duration_seconds_bucket{operation=\"observe.train\",status=\"200\",le=\"5\"} 3\n" +
		"merge_train_operation_duration_seconds_bucket{operation=\"observe.train\",status=\"200\",le=\"+Inf\"} 4\n" +
		"merge_train_operation_duration_seconds_sum{operation=\"observe.train\",status=\"200\"} 0.5\n" +
		"merge_train_operation_duration_seconds_count{operation=\"observe.train\",status=\"200\"} 4\n"
	if got := string(renderPrometheus(floatSamples)); got != wantFloat {
		t.Errorf("histogram float bound output mismatch\n--- got ---\n%s--- want ---\n%s", got, wantFloat)
	}
}

// TestPrometheusHistogramSeriesOrderingAndDedup checks histogram series sorting and duplicate label group replacement.
func TestPrometheusHistogramSeriesOrderingAndDedup(t *testing.T) {
	samples := []MetricSample{
		{
			Name:   "merge_train_land_wait_seconds",
			Type:   "histogram",
			Labels: map[string]string{"target": "b"},
			Histogram: &HistogramSample{
				Bounds: []float64{1, 5}, Counts: []uint64{1, 1, 2}, Sum: 6, Count: 2,
			},
		},
		{
			Name:   "merge_train_land_wait_seconds",
			Type:   "histogram",
			Labels: map[string]string{"target": "a"},
			Histogram: &HistogramSample{
				Bounds: []float64{1, 5}, Counts: []uint64{1, 1, 1}, Sum: 9, Count: 1,
			},
		},
		{
			Name:   "merge_train_land_wait_seconds",
			Type:   "histogram",
			Labels: map[string]string{"target": "a"},
			Histogram: &HistogramSample{
				Bounds: []float64{1, 5}, Counts: []uint64{0, 1, 2}, Sum: 3, Count: 2,
			},
		},
	}
	want := "# HELP merge_train_land_wait_seconds Wait in seconds from checks passing to landing.\n" +
		"# TYPE merge_train_land_wait_seconds histogram\n" +
		"merge_train_land_wait_seconds_bucket{target=\"a\",le=\"1\"} 0\n" +
		"merge_train_land_wait_seconds_bucket{target=\"a\",le=\"5\"} 1\n" +
		"merge_train_land_wait_seconds_bucket{target=\"a\",le=\"+Inf\"} 2\n" +
		"merge_train_land_wait_seconds_sum{target=\"a\"} 3\n" +
		"merge_train_land_wait_seconds_count{target=\"a\"} 2\n" +
		"merge_train_land_wait_seconds_bucket{target=\"b\",le=\"1\"} 1\n" +
		"merge_train_land_wait_seconds_bucket{target=\"b\",le=\"5\"} 1\n" +
		"merge_train_land_wait_seconds_bucket{target=\"b\",le=\"+Inf\"} 2\n" +
		"merge_train_land_wait_seconds_sum{target=\"b\"} 6\n" +
		"merge_train_land_wait_seconds_count{target=\"b\"} 2\n"
	if got := string(renderPrometheus(samples)); got != want {
		t.Errorf("histogram ordering output mismatch\n--- got ---\n%s--- want ---\n%s", got, want)
	}
}

// TestPrometheusOmitsEmptyFamilies checks that metrics without valid samples and unknown metric names emit no families.
func TestPrometheusOmitsEmptyFamilies(t *testing.T) {
	samples := []MetricSample{
		{Name: "merge_train_queue_depth", Type: "gauge", Labels: map[string]string{"target": "main"}, Value: 2},
		{Name: "merge_train_unknown_metric", Type: "gauge", Value: 9},
		{Name: "merge_train_land_wait_seconds", Type: "histogram", Labels: map[string]string{"target": "main"}},
	}
	want := "# HELP merge_train_queue_depth Number of open merge segments queued for the target.\n" +
		"# TYPE merge_train_queue_depth gauge\n" +
		"merge_train_queue_depth{target=\"main\"} 2\n"
	got := string(renderPrometheus(samples))
	if got != want {
		t.Errorf("renderPrometheus output mismatch\n--- got ---\n%s--- want ---\n%s", got, want)
	}
	if strings.Contains(got, "merge_train_unknown_metric") || strings.Contains(got, "merge_train_land_wait_seconds") {
		t.Errorf("output contains families without valid samples:\n%s", got)
	}

	onlyInvalid := []MetricSample{
		{Name: "merge_train_unknown_metric", Type: "gauge", Value: 9},
		{Name: "merge_train_land_wait_seconds", Type: "histogram", Labels: map[string]string{"target": "main"}},
	}
	if got := renderPrometheus(onlyInvalid); len(got) != 0 {
		t.Errorf("invalid-only samples rendered %q, want empty", got)
	}
}

// TestPrometheusFloatFormatting checks shortest round-trip float formatting and integer formatting without decimal points.
func TestPrometheusFloatFormatting(t *testing.T) {
	cases := []struct {
		value float64
		want  string
	}{
		{value: 0, want: "0"},
		{value: math.Copysign(0, -1), want: "0"},
		{value: 1, want: "1"},
		{value: 42, want: "42"},
		{value: -7, want: "-7"},
		{value: 1765000000, want: "1765000000"},
		{value: 1.5, want: "1.5"},
		{value: 0.005, want: "0.005"},
		{value: 0.1, want: "0.1"},
		{value: 1.0 / 3.0, want: "0.3333333333333333"},
		{value: 12.5, want: "12.5"},
		{value: math.Inf(1), want: "+Inf"},
		{value: math.Inf(-1), want: "-Inf"},
		{value: math.NaN(), want: "NaN"},
	}
	for _, tc := range cases {
		got := promFormatFloat(tc.value)
		if got != tc.want {
			t.Errorf("promFormatFloat(%v) = %q, want %q", tc.value, got, tc.want)
		}
		if math.IsNaN(tc.value) || math.IsInf(tc.value, 0) {
			continue
		}
		parsed, err := strconv.ParseFloat(got, 64)
		if err != nil {
			t.Errorf("promFormatFloat(%v) = %q does not parse: %v", tc.value, got, err)
			continue
		}
		if parsed != tc.value {
			t.Errorf("promFormatFloat(%v) = %q round-trips to %v", tc.value, got, parsed)
		}
		if tc.value == math.Trunc(tc.value) && strings.Contains(got, ".") {
			t.Errorf("promFormatFloat(%v) = %q contains a decimal point", tc.value, got)
		}
	}
}
