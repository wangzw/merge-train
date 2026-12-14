package observe

import (
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
)

func counterTestSampleKey(s MetricSample) string {
	keys := make([]string, 0, len(s.Labels))
	for k := range s.Labels {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	var b strings.Builder
	b.WriteString(s.Name)
	for _, k := range keys {
		b.WriteString("|")
		b.WriteString(k)
		b.WriteString("=")
		b.WriteString(s.Labels[k])
	}
	return b.String()
}

// TestCountersRecordSamples checks that every counter records the expected samples with deterministic ordering and copies.
func TestCountersRecordSamples(t *testing.T) {
	counters := newObserveCounters()
	if got := counters.samples(); len(got) != 0 {
		t.Fatalf("new counters returned %d samples, want 0", len(got))
	}

	counters.addRequest("observe.train", 200)
	counters.addRequest("observe.metrics", 404)
	counters.addRequest("observe.train", 200)
	counters.addRequest("observe.train", 500)
	counters.addDelivered("segment_landed")
	counters.addDelivered("segment_failed")
	counters.addDelivered("segment_landed")
	counters.addDelivered("segment_landed")
	counters.addIncompatible("main", "segment_future")
	counters.addIncompatible("integ/release-1", "segment_landed")
	counters.addIncompatible("main", "segment_future")

	want := []MetricSample{
		{
			Name:   "observe_events_delivered_total",
			Type:   "counter",
			Labels: map[string]string{"type": "segment_failed"},
			Value:  1,
		},
		{
			Name:   "observe_events_delivered_total",
			Type:   "counter",
			Labels: map[string]string{"type": "segment_landed"},
			Value:  3,
		},
		{
			Name:   "observe_requests_total",
			Type:   "counter",
			Labels: map[string]string{"operation": "observe.metrics", "status": "404"},
			Value:  1,
		},
		{
			Name:   "observe_requests_total",
			Type:   "counter",
			Labels: map[string]string{"operation": "observe.train", "status": "200"},
			Value:  2,
		},
		{
			Name:   "observe_requests_total",
			Type:   "counter",
			Labels: map[string]string{"operation": "observe.train", "status": "500"},
			Value:  1,
		},
		{
			Name:   "observe_schema_incompatible_total",
			Type:   "counter",
			Labels: map[string]string{"target": "main", "event_type": "segment_future"},
			Value:  2,
		},
		{
			Name:   "observe_schema_incompatible_total",
			Type:   "counter",
			Labels: map[string]string{"target": "integ/release-1", "event_type": "segment_landed"},
			Value:  1,
		},
	}
	got := counters.samples()
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("samples mismatch\n--- got ---\n%#v\n--- want ---\n%#v", got, want)
	}

	got[0].Labels["type"] = "mutated"
	again := counters.samples()
	if again[0].Labels["type"] == "mutated" {
		t.Fatal("samples returned labels that alias stored state")
	}
}

// TestCountersZeroValueAndNil checks zero-value usability and nil receiver behavior.
func TestCountersZeroValueAndNil(t *testing.T) {
	var zero observeCounters
	zero.addRequest("observe.trains", 200)
	zero.addDelivered("run_started")
	zero.addIncompatible("main", "run_finished")
	if got := zero.samples(); len(got) != 3 {
		t.Fatalf("zero-value counters returned %d samples, want 3", len(got))
	}

	var nilCounters *observeCounters
	nilCounters.addRequest("observe.trains", 200)
	nilCounters.addDelivered("run_started")
	nilCounters.addIncompatible("main", "run_finished")
	if got := nilCounters.samples(); len(got) != 0 {
		t.Fatalf("nil counters returned %d samples, want 0", len(got))
	}
}

// TestCountersConcurrent checks that concurrent writes and reads produce exact counts without data races.
func TestCountersConcurrent(t *testing.T) {
	const (
		writers        = 8
		iterations     = 200
		readers        = 2
		readIterations = 100
	)
	counters := newObserveCounters()
	start := make(chan struct{})
	var wg sync.WaitGroup
	for worker := 0; worker < writers; worker++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			for i := 0; i < iterations; i++ {
				counters.addRequest("observe.train", 200)
				counters.addRequest("observe.metrics", 404)
				counters.addDelivered("segment_landed")
				if i%2 == 0 {
					counters.addDelivered("segment_failed")
				}
				counters.addIncompatible("main", "run_future")
				counters.addIncompatible("feature/x", "run_future")
			}
		}()
	}
	for reader := 0; reader < readers; reader++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			for i := 0; i < readIterations; i++ {
				_ = counters.samples()
			}
		}()
	}
	close(start)
	wg.Wait()

	got := counters.samples()
	totalWrites := float64(writers * iterations)
	expected := map[string]float64{
		counterTestSampleKey(MetricSample{Name: "observe_requests_total", Labels: map[string]string{"operation": "observe.train", "status": "200"}}):                totalWrites,
		counterTestSampleKey(MetricSample{Name: "observe_requests_total", Labels: map[string]string{"operation": "observe.metrics", "status": "404"}}):              totalWrites,
		counterTestSampleKey(MetricSample{Name: "observe_events_delivered_total", Labels: map[string]string{"type": "segment_landed"}}):                             totalWrites,
		counterTestSampleKey(MetricSample{Name: "observe_events_delivered_total", Labels: map[string]string{"type": "segment_failed"}}):                             totalWrites / 2,
		counterTestSampleKey(MetricSample{Name: "observe_schema_incompatible_total", Labels: map[string]string{"target": "main", "event_type": "run_future"}}):      totalWrites,
		counterTestSampleKey(MetricSample{Name: "observe_schema_incompatible_total", Labels: map[string]string{"target": "feature/x", "event_type": "run_future"}}): totalWrites,
	}
	if len(got) != len(expected) {
		t.Fatalf("got %d samples, want %d: %#v", len(got), len(expected), got)
	}
	gotMap := make(map[string]float64, len(got))
	for _, sample := range got {
		if sample.Type != "counter" {
			t.Errorf("sample %s has type %q, want counter", sample.Name, sample.Type)
		}
		gotMap[counterTestSampleKey(sample)] = sample.Value
	}
	if !reflect.DeepEqual(gotMap, expected) {
		t.Fatalf("concurrent sample values mismatch\n--- got ---\n%#v\n--- want ---\n%#v", gotMap, expected)
	}
}
