package metrics

import (
	"math"
	"reflect"
	"testing"
)

// TestNewNoopReturnsSharedDiscardingInstance checks both interfaces share one implementation that discards all samples.
func TestNewNoopReturnsSharedDiscardingInstance(t *testing.T) {
	rec, rd := NewNoop()
	if rec == nil {
		t.Fatal("Recorder is nil")
	}
	if rd == nil {
		t.Fatal("Reader is nil")
	}
	if reflect.TypeOf(rec) != reflect.TypeOf(rd) {
		t.Fatalf("dynamic types differ: %T and %T", rec, rd)
	}
	if reflect.ValueOf(rec).Pointer() != reflect.ValueOf(rd).Pointer() {
		t.Fatal("Recorder and Reader wrap different instances")
	}

	samples := []struct {
		name    string
		labels  Labels
		seconds float64
	}{
		{"merge_train_tick_duration_seconds", Labels{"target": "main"}, 0.5},
		{"merge_train_operation_duration_seconds", Labels{"operation": "observe.train", "status": "200"}, 0.02},
		{"merge_train_operation_duration_seconds", Labels{"operation": "train.watch", "status": "200"}, 0.02},
		{"merge_train_tick_duration_seconds", Labels{"target": ""}, -1},
		{"merge_train_tick_duration_seconds", Labels{"target": "main"}, math.NaN()},
		{"unknown", nil, math.Inf(1)},
	}
	for _, s := range samples {
		rec.RecordHistogram(s.name, s.labels, s.seconds)
	}
	if got := rd.Histograms(); len(got) != 0 {
		t.Fatalf("noop reader returned %d histograms, want 0", len(got))
	}
	same, ok := rec.(Reader)
	if !ok {
		t.Fatal("noop Recorder does not implement Reader")
	}
	if got := same.Histograms(); len(got) != 0 {
		t.Fatalf("noop Recorder as Reader returned %d histograms, want 0", len(got))
	}
}
