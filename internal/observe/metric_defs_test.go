package observe

import (
	"reflect"
	"slices"
	"strconv"
	"strings"
	"testing"
)

type catalogTestWant struct {
	name   string
	typ    string
	unit   string
	help   string
	labels []string
	enums  []string
	bounds []float64
}

func catalogTestStatuses() []string {
	out := make([]string, 0, 500)
	for code := 100; code <= 599; code++ {
		out = append(out, strconv.Itoa(code))
	}
	return out
}

func catalogTestJoin(groups ...[]string) []string {
	var out []string
	for _, group := range groups {
		out = append(out, group...)
	}
	return out
}

func catalogTestExpectedDefinitions() []catalogTestWant {
	states := []string{"accepted", "checking", "passed", "failed"}
	blockedReasons := []string{
		"failure_pending", "branch_protected", "breakage", "paused",
		"resources", "predecessor_not_landed", "waiting_for_check", "none",
	}
	voidedReasons := []string{
		"cancelled", "superseded", "timeout", "target_changed",
		"urgent_insert", "branch_changed", "target_missing",
	}
	results := []string{"passed", "failed", "other"}
	kinds := []string{"segment", "urgent"}
	outcomes := []string{"landed", "voided"}
	actions := []string{
		"retry", "accept", "cancel", "timeout", "superseded", "urgent_insert",
		"target_changed", "branch_changed", "target_missing",
	}
	operations := []string{
		"train.status", "train.submit", "train.cancel", "train.retry", "train.accept",
		"train.events", "train.report", "train.sync", "train.pause", "train.resume",
		"train.config", "observe.trains", "observe.train", "observe.changes",
		"observe.report", "observe.metrics",
	}
	observeOperations := []string{
		"observe.trains", "observe.train", "observe.changes", "observe.report", "observe.metrics",
	}
	eventsWaitOperations := []string{"train.events", "observe.changes"}
	methods := []string{
		"BranchHead", "CheckRuns", "CommitStatuses", "WorkflowRuns", "WorkflowRun", "WorkflowRunAttempt",
		"RunJobs", "InProgressJobs", "JobLog", "RequiredChecks", "Runners",
		"CompareCommits", "EnsureCheckRequest", "CloseCheckRequest", "DeleteBranch", "UpdateRef",
		"RerunFailedJobs", "CancelRun",
	}
	eventTypes := []string{
		"segment_accepted", "segment_retry_requested", "run_started", "run_finished",
		"segment_failed", "segment_passed", "segment_voided", "segment_landed",
		"target_breakage_opened", "target_breakage_closed", "target_paused",
		"target_resumed", "target_changed_externally", "target_missing",
	}
	statuses := catalogTestStatuses()
	operationBounds := []float64{0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30}
	eventsWaitBounds := []float64{0.1, 0.5, 1, 2.5, 5, 10, 20, 30}
	githubBounds := []float64{0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 20}
	tickBounds := []float64{0.001, 0.005, 0.01, 0.05, 0.1, 0.5, 1, 5}
	longBounds := []float64{5, 15, 30, 60, 120, 300, 600, 1200, 1800, 3600, 7200}
	shortBounds := []float64{1, 5, 15, 30, 60, 120, 300, 600, 1800}
	breakageBounds := []float64{60, 300, 600, 1800, 3600, 14400, 86400}

	return []catalogTestWant{
		{
			name: "merge_train_open_segments", typ: "gauge", unit: "1",
			help:   "Number of open merge segments by state.",
			labels: []string{"target", "state"}, enums: states,
		},
		{
			name: "merge_train_queue_depth", typ: "gauge", unit: "1",
			help: "Number of open merge segments queued for the target.", labels: []string{"target"},
		},
		{
			name: "merge_train_blocked_segments", typ: "gauge", unit: "1",
			help:   "Number of open merge segments by blocking reason.",
			labels: []string{"target", "reason"}, enums: blockedReasons,
		},
		{
			name: "merge_train_target_broken", typ: "gauge", unit: "1",
			help: "Whether the target is broken (1) or not (0).", labels: []string{"target"},
		},
		{
			name: "merge_train_target_paused", typ: "gauge", unit: "1",
			help: "Whether the target is paused (1) or not (0).", labels: []string{"target"},
		},
		{
			name: "merge_train_oldest_segment_age_seconds", typ: "gauge", unit: "s",
			help:   "Age in seconds of the oldest open merge segment by state.",
			labels: []string{"target", "state"}, enums: states,
		},
		{
			name: "merge_train_resources_available", typ: "gauge", unit: "1",
			help: "Available resource slots by target and pool.", labels: []string{"target", "pool"},
		},
		{
			name: "merge_train_first_pass_ratio", typ: "gauge", unit: "1",
			help: "First-pass success ratio over the 30-day window.", labels: []string{"target"},
		},
		{
			name: "merge_train_time_to_land_seconds", typ: "gauge", unit: "s",
			help: "Median time in seconds to land a segment over the 30-day window.", labels: []string{"target"},
		},
		{
			name: "merge_train_last_observed_timestamp_seconds", typ: "gauge", unit: "s",
			help: "Unix timestamp in seconds of the last observed snapshot.", labels: []string{"target"},
		},
		{
			name: "merge_train_landed_30d", typ: "gauge", unit: "1",
			help: "Number of segments landed in the 30-day window.", labels: []string{"target"},
		},
		{
			name: "merge_train_voided_30d", typ: "gauge", unit: "1",
			help:   "Number of segments voided in the 30-day window by reason.",
			labels: []string{"target", "reason"}, enums: voidedReasons,
		},
		{
			name: "merge_train_check_runs_30d", typ: "gauge", unit: "1",
			help:   "Number of check runs in the 30-day window by result.",
			labels: []string{"target", "result"}, enums: results,
		},
		{
			name: "merge_train_retries_30d", typ: "gauge", unit: "1",
			help: "Number of accepted retry operations in the 30-day window.", labels: []string{"target"},
		},
		{
			name: "merge_train_urgent_inserts_30d", typ: "gauge", unit: "1",
			help: "Number of urgent segments accepted in the 30-day window.", labels: []string{"target"},
		},
		{
			name: "merge_train_check_run_duration_seconds", typ: "histogram", unit: "s",
			help:   "Duration in seconds of check runs by result.",
			labels: []string{"target", "result"}, enums: results, bounds: longBounds,
		},
		{
			name: "merge_train_check_duration_seconds", typ: "histogram", unit: "s",
			help:   "Duration in seconds of required check runs by result.",
			labels: []string{"target", "result"}, enums: results, bounds: longBounds,
		},
		{
			name: "merge_train_check_wait_seconds", typ: "histogram", unit: "s",
			help:   "Wait in seconds from segment acceptance to the first check run by kind.",
			labels: []string{"target", "kind"}, enums: kinds, bounds: shortBounds,
		},
		{
			name: "merge_train_land_wait_seconds", typ: "histogram", unit: "s",
			help: "Wait in seconds from checks passing to landing.", labels: []string{"target"}, bounds: shortBounds,
		},
		{
			name: "merge_train_failure_wait_seconds", typ: "histogram", unit: "s",
			help:   "Wait in seconds of failed segments until resolution by action.",
			labels: []string{"target", "action"}, enums: actions, bounds: shortBounds,
		},
		{
			name: "merge_train_segment_duration_seconds", typ: "histogram", unit: "s",
			help:   "Total duration in seconds of segments by kind and outcome.",
			labels: []string{"target", "kind", "outcome"}, enums: catalogTestJoin(kinds, outcomes), bounds: longBounds,
		},
		{
			name: "merge_train_breakage_duration_seconds", typ: "histogram", unit: "s",
			help: "Duration in seconds of target breakages.", labels: []string{"target"}, bounds: breakageBounds,
		},
		{
			name: "merge_train_operation_duration_seconds", typ: "histogram", unit: "s",
			help:   "Duration in seconds of operation handling excluding long-poll waits.",
			labels: []string{"operation", "status"}, enums: catalogTestJoin(operations, statuses), bounds: operationBounds,
		},
		{
			name: "merge_train_events_wait_seconds", typ: "histogram", unit: "s",
			help:   "Actual long-poll wait in seconds by operation.",
			labels: []string{"operation"}, enums: eventsWaitOperations, bounds: eventsWaitBounds,
		},
		{
			name: "merge_train_github_request_duration_seconds", typ: "histogram", unit: "s",
			help:   "Duration in seconds of GitHub REST requests by method and outcome.",
			labels: []string{"method", "outcome"}, enums: catalogTestJoin(methods, []string{"ok", "error", "not_declared"}), bounds: githubBounds,
		},
		{
			name: "merge_train_tick_duration_seconds", typ: "histogram", unit: "s",
			help: "Duration in seconds of a target actor tick.", labels: []string{"target"}, bounds: tickBounds,
		},
		{
			name: "observe_requests_total", typ: "counter", unit: "1",
			help:   "Total number of observe requests handled by this process.",
			labels: []string{"operation", "status"}, enums: catalogTestJoin(observeOperations, statuses),
		},
		{
			name: "observe_events_delivered_total", typ: "counter", unit: "1",
			help:   "Total number of events delivered in change pages by this process.",
			labels: []string{"type"}, enums: eventTypes,
		},
		{
			name: "observe_schema_incompatible_total", typ: "counter", unit: "1",
			help:   "Total number of events with an unsupported schema major version encountered by this process.",
			labels: []string{"target", "event_type"},
		},
	}
}

// TestMetricDefsCatalogMatchesDesign checks every catalog metric's name, type, unit, labels, enum values, bounds, and HELP text against the design tables.
func TestMetricDefsCatalogMatchesDesign(t *testing.T) {
	want := catalogTestExpectedDefinitions()
	got := allMetricDefinitions()
	if len(got) != 29 {
		t.Fatalf("catalog has %d metrics, want 29", len(got))
	}
	if len(got) != len(want) {
		t.Fatalf("catalog has %d metrics, expected table has %d", len(got), len(want))
	}
	byName := make(map[string]metricDefinition, len(got))
	for _, def := range got {
		if _, dup := byName[def.Name]; dup {
			t.Fatalf("duplicate metric definition %q", def.Name)
		}
		byName[def.Name] = def
	}
	for _, w := range want {
		def, ok := byName[w.name]
		if !ok {
			t.Errorf("catalog lacks metric %q", w.name)
			continue
		}
		if def.Type != w.typ {
			t.Errorf("%s type = %q, want %q", w.name, def.Type, w.typ)
		}
		if def.Unit != w.unit {
			t.Errorf("%s unit = %q, want %q", w.name, def.Unit, w.unit)
		}
		if def.Help != w.help {
			t.Errorf("%s help = %q, want %q", w.name, def.Help, w.help)
		}
		if !slices.Equal(def.Labels, w.labels) {
			t.Errorf("%s labels = %v, want %v", w.name, def.Labels, w.labels)
		}
		if !slices.Equal(def.EnumValues, w.enums) {
			t.Errorf("%s enum values = %v, want %v", w.name, def.EnumValues, w.enums)
		}
		if !slices.Equal(def.Bounds, w.bounds) {
			t.Errorf("%s bounds = %v, want %v", w.name, def.Bounds, w.bounds)
		}
	}
}

// TestMetricDefsHistogramBuckets checks all eleven histograms use their fixed bucket sets and other metrics have no buckets.
func TestMetricDefsHistogramBuckets(t *testing.T) {
	want := catalogTestExpectedDefinitions()
	got := allMetricDefinitions()
	byName := make(map[string]metricDefinition, len(got))
	histograms := 0
	for _, def := range got {
		byName[def.Name] = def
		if def.Type == "histogram" {
			histograms++
			if len(def.Bounds) == 0 {
				t.Errorf("%s has no histogram bounds", def.Name)
			}
			if !slices.IsSorted(def.Bounds) {
				t.Errorf("%s bounds are not sorted ascending: %v", def.Name, def.Bounds)
			}
		} else if def.Bounds != nil {
			t.Errorf("%s is %s but declares bounds %v", def.Name, def.Type, def.Bounds)
		}
	}
	if histograms != 11 {
		t.Fatalf("catalog has %d histograms, want 11", histograms)
	}
	for _, w := range want {
		def := byName[w.name]
		if !slices.Equal(def.Bounds, w.bounds) {
			t.Errorf("%s bounds = %v, want %v", w.name, def.Bounds, w.bounds)
		}
	}
}

// TestMetricDefsInvariants checks catalog consistency, lookup behavior, and defensive copies.
func TestMetricDefsInvariants(t *testing.T) {
	defs := allMetricDefinitions()
	if !reflect.DeepEqual(defs, allMetricDefinitions()) {
		t.Fatal("allMetricDefinitions returned different catalogs across calls")
	}
	seenHelp := make(map[string]string, len(defs))
	typeCounts := map[string]int{}
	for _, def := range defs {
		typeCounts[def.Type]++
		if def.Help == "" {
			t.Errorf("%s has empty HELP text", def.Name)
		}
		if prev, dup := seenHelp[def.Help]; dup {
			t.Errorf("%s and %s share HELP text %q", prev, def.Name, def.Help)
		}
		seenHelp[def.Help] = def.Name
		if strings.ContainsAny(def.Help, "\n\r") {
			t.Errorf("%s HELP text spans lines: %q", def.Name, def.Help)
		}
		if len(def.Labels) == 0 {
			t.Errorf("%s declares no labels", def.Name)
		}
		seenLabels := make(map[string]bool, len(def.Labels))
		for _, label := range def.Labels {
			if label == "" || seenLabels[label] {
				t.Errorf("%s has duplicate or empty label %q", def.Name, label)
			}
			seenLabels[label] = true
		}
		seenEnums := make(map[string]bool, len(def.EnumValues))
		for _, value := range def.EnumValues {
			if value == "" || seenEnums[value] {
				t.Errorf("%s has duplicate or empty enum value %q", def.Name, value)
			}
			seenEnums[value] = true
		}
		for i, bound := range def.Bounds {
			if bound <= 0 {
				t.Errorf("%s bound %d = %v, want positive", def.Name, i, bound)
			}
			if i > 0 && bound <= def.Bounds[i-1] {
				t.Errorf("%s bounds not strictly ascending at %d: %v", def.Name, i, def.Bounds)
			}
		}
		if def.Name == "" {
			t.Error("catalog contains a metric with an empty name")
		}
	}
	if typeCounts["gauge"] != 15 || typeCounts["histogram"] != 11 || typeCounts["counter"] != 3 {
		t.Errorf("metric type counts = %v, want gauge 15, histogram 11, counter 3", typeCounts)
	}

	for _, want := range catalogTestExpectedDefinitions() {
		def, ok := definitionOf(want.name)
		if !ok {
			t.Errorf("definitionOf(%q) not found", want.name)
			continue
		}
		if def.Name != want.name || def.Type != want.typ || def.Help != want.help {
			t.Errorf("definitionOf(%q) = %+v, want name/type/help of %+v", want.name, def, want)
		}
	}
	if def, ok := definitionOf("merge_train_not_a_metric"); ok || def.Name != "" {
		t.Errorf("definitionOf(unknown) = %+v, %v; want zero, false", def, ok)
	}

	for i := range defs {
		defs[i].Labels[0] = "mutated"
		if len(defs[i].EnumValues) > 0 {
			defs[i].EnumValues[0] = "mutated"
		}
		if len(defs[i].Bounds) > 0 {
			defs[i].Bounds[0] = -1
		}
	}
	fresh := allMetricDefinitions()
	for i, def := range fresh {
		if def.Labels[0] == "mutated" {
			t.Errorf("metric %d labels alias a previous result", i)
		}
		if len(def.EnumValues) > 0 && def.EnumValues[0] == "mutated" {
			t.Errorf("metric %d enum values alias a previous result", i)
		}
		if len(def.Bounds) > 0 && def.Bounds[0] == -1 {
			t.Errorf("metric %d bounds alias a previous result", i)
		}
	}

	def, ok := definitionOf("merge_train_segment_duration_seconds")
	if !ok {
		t.Fatal("definitionOf(segment_duration) not found")
	}
	def.Labels[0] = "mutated"
	def.EnumValues[0] = "mutated"
	def.Bounds[0] = -1
	again, _ := definitionOf("merge_train_segment_duration_seconds")
	if again.Labels[0] == "mutated" || again.EnumValues[0] == "mutated" || again.Bounds[0] == -1 {
		t.Fatal("definitionOf result aliases later results")
	}
}
