package metrics

import (
	"maps"
	"math"
	"slices"
	"strconv"
	"testing"
)

type wantMetric struct {
	name         string
	labelKeys    []string
	enums        map[string][]string
	anyValueKeys []string
	bounds       []float64
}

func expectedStatusCodes() []string {
	out := make([]string, 0, 500)
	for code := 100; code <= 599; code++ {
		out = append(out, strconv.Itoa(code))
	}
	return out
}

func expectedCatalog() []wantMetric {
	shortBounds := []float64{1, 5, 15, 30, 60, 120, 300, 600, 1800}
	longBounds := []float64{5, 15, 30, 60, 120, 300, 600, 1200, 1800, 3600, 7200}
	operations := []string{
		"train.status", "train.submit", "train.cancel", "train.retry", "train.accept",
		"train.events", "train.report", "train.sync", "train.pause", "train.resume",
		"train.config", "observe.trains", "observe.train", "observe.changes",
		"observe.report", "observe.metrics",
	}
	methods := []string{
		"BranchHead", "CheckRuns", "CommitStatuses", "WorkflowRuns", "WorkflowRun", "WorkflowRunAttempt",
		"RunJobs", "InProgressJobs", "JobLog", "RequiredChecks", "Runners",
		"CompareCommits", "EnsureCheckRequest", "CloseCheckRequest", "DeleteBranch", "UpdateRef",
		"RerunFailedJobs", "CancelRun",
	}
	return []wantMetric{
		{
			name:         "merge_train_check_run_duration_seconds",
			labelKeys:    []string{"target", "result"},
			enums:        map[string][]string{"result": {"passed", "failed", "other"}},
			anyValueKeys: []string{"target"},
			bounds:       longBounds,
		},
		{
			name:         "merge_train_check_duration_seconds",
			labelKeys:    []string{"target", "result"},
			enums:        map[string][]string{"result": {"passed", "failed", "other"}},
			anyValueKeys: []string{"target"},
			bounds:       longBounds,
		},
		{
			name:         "merge_train_check_wait_seconds",
			labelKeys:    []string{"target", "kind"},
			enums:        map[string][]string{"kind": {"segment", "urgent"}},
			anyValueKeys: []string{"target"},
			bounds:       shortBounds,
		},
		{
			name:         "merge_train_land_wait_seconds",
			labelKeys:    []string{"target"},
			enums:        map[string][]string{},
			anyValueKeys: []string{"target"},
			bounds:       shortBounds,
		},
		{
			name:      "merge_train_failure_wait_seconds",
			labelKeys: []string{"target", "action"},
			enums: map[string][]string{"action": {
				"retry", "accept", "cancel", "timeout", "superseded", "urgent_insert",
				"target_changed", "branch_changed", "target_missing",
			}},
			anyValueKeys: []string{"target"},
			bounds:       shortBounds,
		},
		{
			name:      "merge_train_segment_duration_seconds",
			labelKeys: []string{"target", "kind", "outcome"},
			enums: map[string][]string{
				"kind":    {"segment", "urgent"},
				"outcome": {"landed", "voided"},
			},
			anyValueKeys: []string{"target"},
			bounds:       longBounds,
		},
		{
			name:         "merge_train_breakage_duration_seconds",
			labelKeys:    []string{"target"},
			enums:        map[string][]string{},
			anyValueKeys: []string{"target"},
			bounds:       []float64{60, 300, 600, 1800, 3600, 14400, 86400},
		},
		{
			name:      "merge_train_operation_duration_seconds",
			labelKeys: []string{"operation", "status"},
			enums: map[string][]string{
				"operation": operations,
				"status":    expectedStatusCodes(),
			},
			anyValueKeys: nil,
			bounds:       []float64{0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30},
		},
		{
			name:         "merge_train_events_wait_seconds",
			labelKeys:    []string{"operation"},
			enums:        map[string][]string{"operation": {"train.events", "observe.changes"}},
			anyValueKeys: nil,
			bounds:       []float64{0.1, 0.5, 1, 2.5, 5, 10, 20, 30},
		},
		{
			name:      "merge_train_github_request_duration_seconds",
			labelKeys: []string{"method", "outcome"},
			enums: map[string][]string{
				"method":  methods,
				"outcome": {"ok", "error", "not_declared"},
			},
			anyValueKeys: nil,
			bounds:       []float64{0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 20},
		},
		{
			name:         "merge_train_tick_duration_seconds",
			labelKeys:    []string{"target"},
			enums:        map[string][]string{},
			anyValueKeys: []string{"target"},
			bounds:       []float64{0.001, 0.005, 0.01, 0.05, 0.1, 0.5, 1, 5},
		},
	}
}

func validLabelsFor(name string) Labels {
	switch name {
	case "merge_train_check_run_duration_seconds", "merge_train_check_duration_seconds":
		return Labels{"target": "main", "result": "passed"}
	case "merge_train_check_wait_seconds":
		return Labels{"target": "main", "kind": "segment"}
	case "merge_train_land_wait_seconds":
		return Labels{"target": "main"}
	case "merge_train_failure_wait_seconds":
		return Labels{"target": "main", "action": "retry"}
	case "merge_train_segment_duration_seconds":
		return Labels{"target": "main", "kind": "segment", "outcome": "landed"}
	case "merge_train_breakage_duration_seconds":
		return Labels{"target": "main"}
	case "merge_train_operation_duration_seconds":
		return Labels{"operation": "observe.train", "status": "200"}
	case "merge_train_events_wait_seconds":
		return Labels{"operation": "train.events"}
	case "merge_train_github_request_duration_seconds":
		return Labels{"method": "BranchHead", "outcome": "ok"}
	case "merge_train_tick_duration_seconds":
		return Labels{"target": "main"}
	default:
		return nil
	}
}

func cloneLabelsTest(labels Labels) Labels {
	out := make(Labels, len(labels))
	for k, v := range labels {
		out[k] = v
	}
	return out
}

// TestCatalogMatchesDesign checks all eleven catalog entries' label keys, enum values, and bounds.
func TestCatalogMatchesDesign(t *testing.T) {
	want := expectedCatalog()
	if len(catalog) != len(want) {
		t.Fatalf("catalog has %d metrics, want %d", len(catalog), len(want))
	}
	byName := make(map[string]*metricDef, len(catalog))
	for i := range catalog {
		def := &catalog[i]
		if _, dup := byName[def.name]; dup {
			t.Fatalf("duplicate catalog metric %q", def.name)
		}
		byName[def.name] = def
	}
	for _, w := range want {
		def, ok := byName[w.name]
		if !ok {
			t.Errorf("catalog lacks metric %q", w.name)
			continue
		}
		gotKeys := make([]string, 0, len(def.labels))
		for _, l := range def.labels {
			gotKeys = append(gotKeys, l.key)
		}
		if !slices.Equal(gotKeys, w.labelKeys) {
			t.Errorf("%s label keys = %v, want %v", w.name, gotKeys, w.labelKeys)
		}
		if !slices.Equal(def.bounds, w.bounds) {
			t.Errorf("%s bounds = %v, want %v", w.name, def.bounds, w.bounds)
		}
		for _, l := range def.labels {
			enum, isEnum := w.enums[l.key]
			anyValue := slices.Contains(w.anyValueKeys, l.key)
			switch {
			case isEnum:
				if l.values == nil {
					t.Errorf("%s label %s accepts any value, want enum %v", w.name, l.key, enum)
					continue
				}
				got := slices.Clone(l.values)
				wantValues := slices.Clone(enum)
				slices.Sort(got)
				slices.Sort(wantValues)
				if !slices.Equal(got, wantValues) {
					t.Errorf("%s label %s values = %v, want %v", w.name, l.key, got, wantValues)
				}
			case anyValue:
				if l.values != nil {
					t.Errorf("%s label %s values = %v, want any non-empty value", w.name, l.key, l.values)
				}
			default:
				t.Errorf("%s has undescribed label %s", w.name, l.key)
			}
		}
	}
}

// TestRecordHistogramValidatesLabels checks accepted and rejected label samples for every catalog metric.
func TestRecordHistogramValidatesLabels(t *testing.T) {
	const validSeconds = 0.25
	type sampleCase struct {
		name       string
		metric     string
		labels     Labels
		seconds    float64
		wantAccept bool
	}
	var cases []sampleCase
	for _, w := range expectedCatalog() {
		valid := validLabelsFor(w.name)
		if valid == nil {
			t.Fatalf("no valid sample for %s", w.name)
		}
		cases = append(cases, sampleCase{
			name: "accept/" + w.name, metric: w.name, labels: valid, seconds: validSeconds, wantAccept: true,
		})
		for _, key := range w.labelKeys {
			missing := cloneLabelsTest(valid)
			delete(missing, key)
			cases = append(cases, sampleCase{
				name: "missing/" + w.name + "/" + key, metric: w.name, labels: missing, seconds: validSeconds,
			})
		}
		extra := cloneLabelsTest(valid)
		extra["extra"] = "x"
		cases = append(cases, sampleCase{
			name: "extra/" + w.name, metric: w.name, labels: extra, seconds: validSeconds,
		})
		for key := range w.enums {
			invalid := cloneLabelsTest(valid)
			invalid[key] = "__invalid__"
			cases = append(cases, sampleCase{
				name: "invalid-enum/" + w.name + "/" + key, metric: w.name, labels: invalid, seconds: validSeconds,
			})
		}
		for _, key := range w.anyValueKeys {
			empty := cloneLabelsTest(valid)
			empty[key] = ""
			cases = append(cases, sampleCase{
				name: "empty/" + w.name + "/" + key, metric: w.name, labels: empty, seconds: validSeconds,
			})
		}
	}
	discardSeconds := 0.25
	opLabels := validLabelsFor("merge_train_operation_duration_seconds")
	eventsLabels := validLabelsFor("merge_train_events_wait_seconds")
	ghLabels := validLabelsFor("merge_train_github_request_duration_seconds")
	tickLabels := validLabelsFor("merge_train_tick_duration_seconds")
	withLabel := func(base Labels, key, value string) Labels {
		out := cloneLabelsTest(base)
		out[key] = value
		return out
	}
	cases = append(cases,
		sampleCase{name: "unknown-metric", metric: "merge_train_unknown_seconds", labels: tickLabels, seconds: discardSeconds},
		sampleCase{name: "train-watch-metric-name", metric: "train.watch", labels: tickLabels, seconds: discardSeconds},
		sampleCase{name: "nil-labels", metric: "merge_train_tick_duration_seconds", labels: nil, seconds: discardSeconds},
		sampleCase{name: "unknown-operation", metric: "merge_train_operation_duration_seconds", labels: withLabel(opLabels, "operation", "train.unknown"), seconds: discardSeconds},
		sampleCase{name: "train-watch-operation", metric: "merge_train_operation_duration_seconds", labels: withLabel(opLabels, "operation", "train.watch"), seconds: discardSeconds},
		sampleCase{name: "train-watch-events-wait", metric: "merge_train_events_wait_seconds", labels: withLabel(eventsLabels, "operation", "train.watch"), seconds: discardSeconds},
		sampleCase{name: "train-status-events-wait", metric: "merge_train_events_wait_seconds", labels: withLabel(eventsLabels, "operation", "train.status"), seconds: discardSeconds},
		sampleCase{name: "non-client-method", metric: "merge_train_github_request_duration_seconds", labels: withLabel(ghLabels, "method", "Get"), seconds: discardSeconds},
		sampleCase{name: "lowercase-client-method", metric: "merge_train_github_request_duration_seconds", labels: withLabel(ghLabels, "method", "branchHead"), seconds: discardSeconds},
		sampleCase{name: "bad-github-outcome", metric: "merge_train_github_request_duration_seconds", labels: withLabel(ghLabels, "outcome", "timeout"), seconds: discardSeconds},
		sampleCase{name: "case-sensitive-result", metric: "merge_train_check_duration_seconds", labels: Labels{"target": "main", "result": "Passed"}, seconds: discardSeconds},
		sampleCase{name: "whitespace-kind", metric: "merge_train_check_wait_seconds", labels: Labels{"target": "main", "kind": "segment "}, seconds: discardSeconds},
	)
	for _, status := range []string{"99", "600", "099", "0200", "2000", "abc", "", "+200", "20a", " 200"} {
		cases = append(cases, sampleCase{
			name: "bad-status/" + status, metric: "merge_train_operation_duration_seconds",
			labels: withLabel(opLabels, "status", status), seconds: discardSeconds,
		})
	}
	for _, status := range []string{"100", "200", "404", "599"} {
		cases = append(cases, sampleCase{
			name: "good-status/" + status, metric: "merge_train_operation_duration_seconds",
			labels: withLabel(opLabels, "status", status), seconds: discardSeconds, wantAccept: true,
		})
	}
	cases = append(cases,
		sampleCase{name: "accept-zero-seconds", metric: "merge_train_tick_duration_seconds", labels: tickLabels, seconds: 0, wantAccept: true},
		sampleCase{name: "nan", metric: "merge_train_operation_duration_seconds", labels: opLabels, seconds: math.NaN()},
		sampleCase{name: "positive-inf", metric: "merge_train_operation_duration_seconds", labels: opLabels, seconds: math.Inf(1)},
		sampleCase{name: "negative-inf", metric: "merge_train_operation_duration_seconds", labels: opLabels, seconds: math.Inf(-1)},
		sampleCase{name: "negative", metric: "merge_train_operation_duration_seconds", labels: opLabels, seconds: -0.001},
		sampleCase{name: "negative-tick", metric: "merge_train_tick_duration_seconds", labels: tickLabels, seconds: -1},
		sampleCase{name: "accept-max-float", metric: "merge_train_tick_duration_seconds", labels: tickLabels, seconds: math.MaxFloat64, wantAccept: true},
	)

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rec, rd := NewWithMeterProvider(nil)
			rec.RecordHistogram(tc.metric, tc.labels, tc.seconds)
			got := rd.Histograms()
			if !tc.wantAccept {
				if len(got) != 0 {
					t.Fatalf("sample was accepted, got %+v", got)
				}
				return
			}
			if len(got) != 1 {
				t.Fatalf("got %d histograms, want 1", len(got))
			}
			if got[0].Name != tc.metric {
				t.Errorf("recorded metric = %q, want %q", got[0].Name, tc.metric)
			}
			if !maps.Equal(got[0].Labels, tc.labels) {
				t.Errorf("recorded labels = %v, want %v", got[0].Labels, tc.labels)
			}
			if got[0].Count != 1 {
				t.Errorf("count = %d, want 1", got[0].Count)
			}
		})
	}
}

// TestRecordHistogramAcceptsEveryEnumValue checks every declared enum value for every catalog metric is accepted.
func TestRecordHistogramAcceptsEveryEnumValue(t *testing.T) {
	type enumCase struct {
		name   string
		metric string
		labels Labels
	}
	var cases []enumCase
	for _, w := range expectedCatalog() {
		base := validLabelsFor(w.name)
		if base == nil {
			t.Fatalf("no valid sample for %s", w.name)
		}
		for _, key := range w.labelKeys {
			values, ok := w.enums[key]
			if !ok {
				continue
			}
			for _, value := range values {
				labels := cloneLabelsTest(base)
				labels[key] = value
				cases = append(cases, enumCase{
					name:   w.name + "/" + key + "/" + value,
					metric: w.name,
					labels: labels,
				})
			}
		}
	}
	if len(cases) == 0 {
		t.Fatal("no enum cases collected")
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rec, rd := NewWithMeterProvider(nil)
			rec.RecordHistogram(tc.metric, tc.labels, 0.25)
			got := rd.Histograms()
			if len(got) != 1 {
				t.Fatalf("got %d histograms, want 1", len(got))
			}
			if got[0].Name != tc.metric {
				t.Errorf("recorded metric = %q, want %q", got[0].Name, tc.metric)
			}
			if !maps.Equal(got[0].Labels, tc.labels) {
				t.Errorf("recorded labels = %v, want %v", got[0].Labels, tc.labels)
			}
			if got[0].Count != 1 {
				t.Errorf("count = %d, want 1", got[0].Count)
			}
		})
	}
}

// TestRecordHistogramTargetValues checks accepted arbitrary target values and rejection of empty or whitespace-only targets.
func TestRecordHistogramTargetValues(t *testing.T) {
	targetCases := []struct {
		name       string
		value      string
		wantAccept bool
	}{
		{"plain", "main", true},
		{"slash", "integ/release-1", true},
		{"tilde", "integ~release-1", true},
		{"spaces", "release branch one", true},
		{"padded-spaces", " release ", true},
		{"non-ascii", "发布分支/候选~1", true},
		{"empty", "", false},
		{"space-only", " ", false},
		{"tab-only", "\t", false},
		{"newline-only", "\n", false},
		{"mixed-whitespace", " \t\n ", false},
	}
	checked := 0
	for _, w := range expectedCatalog() {
		base := validLabelsFor(w.name)
		if base == nil {
			t.Fatalf("no valid sample for %s", w.name)
		}
		for _, key := range w.anyValueKeys {
			for _, tc := range targetCases {
				checked++
				labels := cloneLabelsTest(base)
				labels[key] = tc.value
				t.Run(w.name+"/"+key+"/"+tc.name, func(t *testing.T) {
					rec, rd := NewWithMeterProvider(nil)
					rec.RecordHistogram(w.name, labels, 0.25)
					got := rd.Histograms()
					if !tc.wantAccept {
						if len(got) != 0 {
							t.Fatalf("target %q was accepted, got %+v", tc.value, got)
						}
						return
					}
					if len(got) != 1 {
						t.Fatalf("target %q got %d histograms, want 1", tc.value, len(got))
					}
					if got[0].Name != w.name {
						t.Errorf("recorded metric = %q, want %q", got[0].Name, w.name)
					}
					if !maps.Equal(got[0].Labels, labels) {
						t.Errorf("recorded labels = %v, want %v", got[0].Labels, labels)
					}
					if got[0].Count != 1 {
						t.Errorf("count = %d, want 1", got[0].Count)
					}
				})
			}
		}
	}
	if checked == 0 {
		t.Fatal("no target cases exercised")
	}
}
