package metrics

import (
	"maps"
	"math"
	"runtime"
	"slices"
	"sync"
	"testing"
)

func findHistogram(t *testing.T, histograms []Histogram, name string, labels Labels) Histogram {
	t.Helper()
	for _, h := range histograms {
		if h.Name == name && maps.Equal(h.Labels, labels) {
			return h
		}
	}
	t.Fatalf("histogram %s %v not found in %+v", name, labels, histograms)
	return Histogram{}
}

// TestRecordHistogramBoundaryPlacement checks every catalog metric at its smallest and largest bounds and just above the largest.
func TestRecordHistogramBoundaryPlacement(t *testing.T) {
	for _, def := range catalog {
		t.Run(def.name, func(t *testing.T) {
			labels := validLabelsFor(def.name)
			first := def.bounds[0]
			largest := def.bounds[len(def.bounds)-1]
			wantAll := make([]uint64, len(def.bounds)+1)
			for i := range wantAll {
				wantAll[i] = 1
			}
			wantLargest := make([]uint64, len(def.bounds)+1)
			wantLargest[len(def.bounds)-1] = 1
			wantLargest[len(def.bounds)] = 1
			wantOver := make([]uint64, len(def.bounds)+1)
			wantOver[len(def.bounds)] = 1

			cases := []struct {
				name    string
				seconds float64
				want    []uint64
			}{
				{"at-first-bound", first, wantAll},
				{"at-largest-bound", largest, wantLargest},
				{"over-largest-bound", math.Nextafter(largest, math.Inf(1)), wantOver},
			}
			for _, tc := range cases {
				t.Run(tc.name, func(t *testing.T) {
					rec, rd := NewWithMeterProvider(nil)
					rec.RecordHistogram(def.name, labels, tc.seconds)
					got := rd.Histograms()
					if len(got) != 1 {
						t.Fatalf("got %d histograms, want 1", len(got))
					}
					h := got[0]
					if !slices.Equal(h.Bounds, def.bounds) {
						t.Errorf("bounds = %v, want %v", h.Bounds, def.bounds)
					}
					if !slices.Equal(h.Counts, tc.want) {
						t.Errorf("counts = %v, want %v", h.Counts, tc.want)
					}
					if h.Count != 1 {
						t.Errorf("count = %d, want 1", h.Count)
					}
					if h.Sum != tc.seconds {
						t.Errorf("sum = %v, want %v", h.Sum, tc.seconds)
					}
				})
			}
		})
	}
}

// TestRecordHistogramOperationBuckets checks cumulative bucket placement exactly at and just over operation duration bounds.
func TestRecordHistogramOperationBuckets(t *testing.T) {
	name := "merge_train_operation_duration_seconds"
	labels := validLabelsFor(name)
	bounds := []float64{0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30}
	cases := []struct {
		name    string
		seconds float64
		want    []uint64
	}{
		{"zero", 0, []uint64{1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1}},
		{"at-first", 0.005, []uint64{1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1}},
		{"over-first", math.Nextafter(0.005, math.Inf(1)), []uint64{0, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1}},
		{"at-0.025", 0.025, []uint64{0, 0, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1}},
		{"at-5", 5, []uint64{0, 0, 0, 0, 0, 0, 0, 0, 0, 1, 1, 1, 1}},
		{"at-30", 30, []uint64{0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1, 1}},
		{"over-30", math.Nextafter(30, math.Inf(1)), []uint64{0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1}},
		{"far-over-30", 1000, []uint64{0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rec, rd := NewWithMeterProvider(nil)
			rec.RecordHistogram(name, labels, tc.seconds)
			h := rd.Histograms()[0]
			if !slices.Equal(h.Bounds, bounds) {
				t.Errorf("bounds = %v, want %v", h.Bounds, bounds)
			}
			if !slices.Equal(h.Counts, tc.want) {
				t.Errorf("counts = %v, want %v", h.Counts, tc.want)
			}
			if h.Count != 1 || h.Sum != tc.seconds {
				t.Errorf("count=%d sum=%v, want 1 and %v", h.Count, h.Sum, tc.seconds)
			}
		})
	}
}

// TestRecordHistogramAccumulatesAndIsolatesCombinations checks sum and count accumulation across samples and label combinations.
func TestRecordHistogramAccumulatesAndIsolatesCombinations(t *testing.T) {
	rec, rd := NewWithMeterProvider(nil)
	name := "merge_train_operation_duration_seconds"
	labelsA := Labels{"operation": "observe.train", "status": "200"}
	labelsB := Labels{"operation": "observe.train", "status": "500"}
	for _, seconds := range []float64{0.003, 0.02, 100} {
		rec.RecordHistogram(name, Labels{"status": "200", "operation": "observe.train"}, seconds)
	}
	rec.RecordHistogram(name, labelsB, 5)
	tickLabels := Labels{"target": "main"}
	rec.RecordHistogram("merge_train_tick_duration_seconds", tickLabels, 0.5)

	got := rd.Histograms()
	if len(got) != 3 {
		t.Fatalf("got %d histograms, want 3", len(got))
	}
	a := findHistogram(t, got, name, labelsA)
	wantCounts := []uint64{1, 1, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 3}
	if !slices.Equal(a.Counts, wantCounts) {
		t.Errorf("counts = %v, want %v", a.Counts, wantCounts)
	}
	if a.Count != 3 {
		t.Errorf("count = %d, want 3", a.Count)
	}
	if want := 0.003 + 0.02 + 100; math.Abs(a.Sum-want) > 1e-12 {
		t.Errorf("sum = %v, want %v", a.Sum, want)
	}
	b := findHistogram(t, got, name, labelsB)
	wantB := []uint64{0, 0, 0, 0, 0, 0, 0, 0, 0, 1, 1, 1, 1}
	if !slices.Equal(b.Counts, wantB) || b.Count != 1 || b.Sum != 5 {
		t.Errorf("second combination counts=%v count=%d sum=%v, want %v, 1, 5", b.Counts, b.Count, b.Sum, wantB)
	}
	tick := findHistogram(t, got, "merge_train_tick_duration_seconds", tickLabels)
	if tick.Count != 1 || tick.Sum != 0.5 {
		t.Errorf("tick count=%d sum=%v, want 1 and 0.5", tick.Count, tick.Sum)
	}
	wantTick := []uint64{0, 0, 0, 0, 0, 1, 1, 1, 1}
	if !slices.Equal(tick.Counts, wantTick) {
		t.Errorf("tick counts = %v, want %v", tick.Counts, wantTick)
	}
}

// TestHistogramsSortingAndDeepCopies checks stable ordering and that returned labels, bounds, and counts are independent copies.
func TestHistogramsSortingAndDeepCopies(t *testing.T) {
	rec, rd := NewWithMeterProvider(nil)
	records := []struct {
		name   string
		labels Labels
		value  float64
	}{
		{"merge_train_tick_duration_seconds", Labels{"target": "main"}, 0.5},
		{"merge_train_operation_duration_seconds", Labels{"operation": "observe.train", "status": "500"}, 0.02},
		{"merge_train_breakage_duration_seconds", Labels{"target": "main"}, 60},
		{"merge_train_operation_duration_seconds", Labels{"operation": "train.status", "status": "200"}, 0.2},
		{"merge_train_land_wait_seconds", Labels{"target": "main"}, 1},
		{"merge_train_operation_duration_seconds", Labels{"operation": "observe.train", "status": "200"}, 0.1},
	}
	for _, r := range records {
		rec.RecordHistogram(r.name, r.labels, r.value)
	}

	first := rd.Histograms()
	if len(first) != 6 {
		t.Fatalf("got %d histograms, want 6", len(first))
	}
	wantOrder := []struct {
		name   string
		labels Labels
	}{
		{"merge_train_breakage_duration_seconds", Labels{"target": "main"}},
		{"merge_train_land_wait_seconds", Labels{"target": "main"}},
		{"merge_train_operation_duration_seconds", Labels{"operation": "observe.train", "status": "200"}},
		{"merge_train_operation_duration_seconds", Labels{"operation": "observe.train", "status": "500"}},
		{"merge_train_operation_duration_seconds", Labels{"operation": "train.status", "status": "200"}},
		{"merge_train_tick_duration_seconds", Labels{"target": "main"}},
	}
	for i, want := range wantOrder {
		if first[i].Name != want.name || !maps.Equal(first[i].Labels, want.labels) {
			t.Errorf("histogram %d = %s %v, want %s %v", i, first[i].Name, first[i].Labels, want.name, want.labels)
		}
	}

	second := rd.Histograms()
	first[0].Labels["target"] = "mutated"
	first[0].Bounds[0] = -1
	first[0].Counts[0] = 999
	first[0].Sum = -1
	first[0].Count = 999
	if second[0].Labels["target"] != "main" || second[0].Bounds[0] != 60 ||
		!slices.Equal(second[0].Counts, []uint64{1, 1, 1, 1, 1, 1, 1, 1}) ||
		second[0].Sum != 60 || second[0].Count != 1 {
		t.Errorf("mutating one snapshot changed an earlier one: %+v", second[0])
	}
	third := rd.Histograms()
	if third[0].Labels["target"] != "main" || third[0].Bounds[0] != 60 || third[0].Counts[0] != 1 ||
		third[0].Sum != 60 || third[0].Count != 1 {
		t.Errorf("mutating snapshots changed internal state: %+v", third[0])
	}
	second[0].Bounds[0] = -2
	second[0].Counts[0] = 777
	second[0].Labels["target"] = "second"
	fourth := rd.Histograms()
	if fourth[0].Labels["target"] != "main" || fourth[0].Bounds[0] != 60 || fourth[0].Counts[0] != 1 {
		t.Errorf("mutating the second snapshot changed another snapshot: %+v", fourth[0])
	}

	input := Labels{"target": "input"}
	rec.RecordHistogram("merge_train_breakage_duration_seconds", input, 300)
	input["target"] = "changed"
	got := rd.Histograms()
	original := findHistogram(t, got, "merge_train_breakage_duration_seconds", Labels{"target": "input"})
	if original.Count != 1 || original.Sum != 300 {
		t.Errorf("original input labels were not copied: %+v", original)
	}
	if _, ok := findHistogramSafe(got, "merge_train_breakage_duration_seconds", Labels{"target": "changed"}); ok {
		t.Error("mutating the input labels map after recording changed the stored labels")
	}
}

func findHistogramSafe(histograms []Histogram, name string, labels Labels) (Histogram, bool) {
	for _, h := range histograms {
		if h.Name == name && maps.Equal(h.Labels, labels) {
			return h, true
		}
	}
	return Histogram{}, false
}

// TestHistogramsConcurrentRecordingIsExact checks concurrent writes and reads produce exact totals.
func TestHistogramsConcurrentRecordingIsExact(t *testing.T) {
	rec, rd := NewWithMeterProvider(nil)
	const (
		sameGoroutines   = 8
		sameRecords      = 100
		targetGoroutines = 4
		targetRecords    = 50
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
				for _, h := range rd.Histograms() {
					if h.Count == 0 || h.Count != h.Counts[len(h.Counts)-1] {
						t.Errorf("inconsistent snapshot count=%d buckets=%v", h.Count, h.Counts)
					}
					for i := 1; i < len(h.Counts); i++ {
						if h.Counts[i] < h.Counts[i-1] {
							t.Errorf("non-cumulative snapshot buckets=%v", h.Counts)
						}
					}
				}
				runtime.Gosched()
			}
		}
	}()

	var wg sync.WaitGroup
	start := make(chan struct{})
	for range sameGoroutines {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			for range sameRecords {
				rec.RecordHistogram(opName, opLabels, 0.125)
			}
		}()
	}
	for i := range targetGoroutines {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			target := "a"
			value := 0.5
			if i%2 == 1 {
				target = "b"
				value = 100
			}
			labels := Labels{"target": target}
			for range targetRecords {
				rec.RecordHistogram(tickName, labels, value)
			}
		}()
	}
	close(start)
	wg.Wait()
	close(stop)
	<-readerDone

	histograms := rd.Histograms()
	if len(histograms) != 3 {
		t.Fatalf("got %d histograms, want 3", len(histograms))
	}
	op := findHistogram(t, histograms, opName, opLabels)
	wantSameCount := uint64(sameGoroutines * sameRecords)
	if op.Count != wantSameCount {
		t.Errorf("operation count = %d, want %d", op.Count, wantSameCount)
	}
	if wantSum := float64(sameGoroutines*sameRecords) * 0.125; op.Sum != wantSum {
		t.Errorf("operation sum = %v, want %v", op.Sum, wantSum)
	}
	wantOpCounts := []uint64{0, 0, 0, 0, 0, wantSameCount, wantSameCount, wantSameCount, wantSameCount, wantSameCount, wantSameCount, wantSameCount, wantSameCount}
	if !slices.Equal(op.Counts, wantOpCounts) {
		t.Errorf("operation counts = %v, want %v", op.Counts, wantOpCounts)
	}

	a := findHistogram(t, histograms, tickName, Labels{"target": "a"})
	wantTargetCount := uint64(targetGoroutines / 2 * targetRecords)
	if a.Count != wantTargetCount {
		t.Errorf("target a count = %d, want %d", a.Count, wantTargetCount)
	}
	if wantSum := float64(wantTargetCount) * 0.5; a.Sum != wantSum {
		t.Errorf("target a sum = %v, want %v", a.Sum, wantSum)
	}
	wantACounts := []uint64{0, 0, 0, 0, 0, wantTargetCount, wantTargetCount, wantTargetCount, wantTargetCount}
	if !slices.Equal(a.Counts, wantACounts) {
		t.Errorf("target a counts = %v, want %v", a.Counts, wantACounts)
	}
	b := findHistogram(t, histograms, tickName, Labels{"target": "b"})
	if b.Count != wantTargetCount {
		t.Errorf("target b count = %d, want %d", b.Count, wantTargetCount)
	}
	if wantSum := float64(wantTargetCount) * 100; b.Sum != wantSum {
		t.Errorf("target b sum = %v, want %v", b.Sum, wantSum)
	}
	wantBCounts := []uint64{0, 0, 0, 0, 0, 0, 0, 0, wantTargetCount}
	if !slices.Equal(b.Counts, wantBCounts) {
		t.Errorf("target b counts = %v, want %v", b.Counts, wantBCounts)
	}
}

// TestHistogramsEmptyInitially checks a new recorder reports no histograms.
func TestHistogramsEmptyInitially(t *testing.T) {
	_, rd := NewWithMeterProvider(nil)
	if got := rd.Histograms(); len(got) != 0 {
		t.Fatalf("new recorder has %d histograms, want 0", len(got))
	}
}
