package observe

import "strconv"

const (
	catalogMetricTypeGauge     = "gauge"
	catalogMetricTypeCounter   = "counter"
	catalogMetricTypeHistogram = "histogram"
)

// MetricSample is one sample of a metric family.
type MetricSample struct {
	// Name is the metric name from the observe catalog.
	Name string
	// Type is gauge, counter, or histogram.
	Type string
	// Labels are the sample label values keyed by label name.
	Labels map[string]string
	// Value is the value of a gauge or counter sample.
	Value float64
	// Histogram carries the buckets of a histogram sample.
	Histogram *HistogramSample
}

// HistogramSample is one cumulative histogram series.
type HistogramSample struct {
	// Bounds are the finite bucket upper bounds.
	Bounds []float64
	// Counts are cumulative bucket counts ending with the +Inf bucket.
	Counts []uint64
	// Sum is the sum of all observations.
	Sum float64
	// Count is the number of observations and equals the +Inf bucket count.
	Count uint64
}

type metricDefinition struct {
	Name, Type, Unit, Help string
	Labels                 []string
	EnumValues             []string
	Bounds                 []float64
}

func metricEnum(values ...string) []string {
	return values
}

func metricEnumAppend(groups ...[]string) []string {
	total := 0
	for _, group := range groups {
		total += len(group)
	}
	out := make([]string, 0, total)
	for _, group := range groups {
		out = append(out, group...)
	}
	return out
}

func metricStatusValues() []string {
	out := make([]string, 0, 500)
	for code := 100; code <= 599; code++ {
		out = append(out, strconv.Itoa(code))
	}
	return out
}

func metricOperationValues() []string {
	return []string{
		"train.status", "train.submit", "train.cancel", "train.retry", "train.accept",
		"train.events", "train.report", "train.sync", "train.pause", "train.resume",
		"train.config", "observe.trains", "observe.train", "observe.changes",
		"observe.report", "observe.metrics",
	}
}

func metricObserveOperationValues() []string {
	return []string{
		"observe.trains", "observe.train", "observe.changes", "observe.report", "observe.metrics",
	}
}

func metricEventsWaitOperationValues() []string {
	return []string{"train.events", "observe.changes"}
}

func metricGitHubMethodValues() []string {
	return []string{
		"BranchHead", "CheckRuns", "CommitStatuses", "WorkflowRuns", "WorkflowRun", "WorkflowRunAttempt",
		"RunJobs", "InProgressJobs", "JobLog", "RequiredChecks", "Runners",
		"CompareCommits", "EnsureCheckRequest", "CloseCheckRequest", "DeleteBranch", "UpdateRef",
		"RerunFailedJobs", "CancelRun",
	}
}

func metricSegmentStateValues() []string {
	return []string{"accepted", "checking", "passed", "failed"}
}

func metricBlockedReasonValues() []string {
	return []string{
		"failure_pending", "branch_protected", "breakage", "paused",
		"resources", "predecessor_not_landed", "waiting_for_check", "none",
	}
}

func metricVoidedReasonValues() []string {
	return []string{
		"cancelled", "superseded", "timeout", "target_changed",
		"urgent_insert", "branch_changed", "target_missing",
	}
}

func metricCheckResultValues() []string {
	return []string{"passed", "failed", "other"}
}

func metricKindValues() []string {
	return []string{"segment", "urgent"}
}

func metricOutcomeValues() []string {
	return []string{"landed", "voided"}
}

func metricFailureActionValues() []string {
	return []string{
		"retry", "accept", "cancel", "timeout", "superseded", "urgent_insert",
		"target_changed", "branch_changed", "target_missing",
	}
}

func metricEventTypeValues() []string {
	return []string{
		"segment_accepted", "segment_retry_requested", "run_started", "run_finished",
		"segment_failed", "segment_passed", "segment_voided", "segment_landed",
		"target_breakage_opened", "target_breakage_closed", "target_paused",
		"target_resumed", "target_changed_externally", "target_missing",
	}
}

func metricOperationBounds() []float64 {
	return []float64{0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30}
}

func metricEventsWaitBounds() []float64 {
	return []float64{0.1, 0.5, 1, 2.5, 5, 10, 20, 30}
}

func metricGitHubRequestBounds() []float64 {
	return []float64{0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 20}
}

func metricTickBounds() []float64 {
	return []float64{0.001, 0.005, 0.01, 0.05, 0.1, 0.5, 1, 5}
}

func metricReportLongBounds() []float64 {
	return []float64{5, 15, 30, 60, 120, 300, 600, 1200, 1800, 3600, 7200}
}

func metricReportShortBounds() []float64 {
	return []float64{1, 5, 15, 30, 60, 120, 300, 600, 1800}
}

func metricBreakageBounds() []float64 {
	return []float64{60, 300, 600, 1800, 3600, 14400, 86400}
}

func allMetricDefinitions() []metricDefinition {
	return []metricDefinition{
		{
			Name:       "merge_train_open_segments",
			Type:       catalogMetricTypeGauge,
			Unit:       "1",
			Help:       "Number of open merge segments by state.",
			Labels:     []string{"target", "state"},
			EnumValues: metricSegmentStateValues(),
		},
		{
			Name:   "merge_train_queue_depth",
			Type:   catalogMetricTypeGauge,
			Unit:   "1",
			Help:   "Number of open merge segments queued for the target.",
			Labels: []string{"target"},
		},
		{
			Name:       "merge_train_blocked_segments",
			Type:       catalogMetricTypeGauge,
			Unit:       "1",
			Help:       "Number of open merge segments by blocking reason.",
			Labels:     []string{"target", "reason"},
			EnumValues: metricBlockedReasonValues(),
		},
		{
			Name:   "merge_train_target_broken",
			Type:   catalogMetricTypeGauge,
			Unit:   "1",
			Help:   "Whether the target is broken (1) or not (0).",
			Labels: []string{"target"},
		},
		{
			Name:   "merge_train_target_paused",
			Type:   catalogMetricTypeGauge,
			Unit:   "1",
			Help:   "Whether the target is paused (1) or not (0).",
			Labels: []string{"target"},
		},
		{
			Name:       "merge_train_oldest_segment_age_seconds",
			Type:       catalogMetricTypeGauge,
			Unit:       "s",
			Help:       "Age in seconds of the oldest open merge segment by state.",
			Labels:     []string{"target", "state"},
			EnumValues: metricSegmentStateValues(),
		},
		{
			Name:   "merge_train_resources_available",
			Type:   catalogMetricTypeGauge,
			Unit:   "1",
			Help:   "Available resource slots by target and pool.",
			Labels: []string{"target", "pool"},
		},
		{
			Name:   "merge_train_first_pass_ratio",
			Type:   catalogMetricTypeGauge,
			Unit:   "1",
			Help:   "First-pass success ratio over the 30-day window.",
			Labels: []string{"target"},
		},
		{
			Name:   "merge_train_time_to_land_seconds",
			Type:   catalogMetricTypeGauge,
			Unit:   "s",
			Help:   "Median time in seconds to land a segment over the 30-day window.",
			Labels: []string{"target"},
		},
		{
			Name:   "merge_train_last_observed_timestamp_seconds",
			Type:   catalogMetricTypeGauge,
			Unit:   "s",
			Help:   "Unix timestamp in seconds of the last observed snapshot.",
			Labels: []string{"target"},
		},
		{
			Name:   "merge_train_landed_30d",
			Type:   catalogMetricTypeGauge,
			Unit:   "1",
			Help:   "Number of segments landed in the 30-day window.",
			Labels: []string{"target"},
		},
		{
			Name:       "merge_train_voided_30d",
			Type:       catalogMetricTypeGauge,
			Unit:       "1",
			Help:       "Number of segments voided in the 30-day window by reason.",
			Labels:     []string{"target", "reason"},
			EnumValues: metricVoidedReasonValues(),
		},
		{
			Name:       "merge_train_check_runs_30d",
			Type:       catalogMetricTypeGauge,
			Unit:       "1",
			Help:       "Number of check runs in the 30-day window by result.",
			Labels:     []string{"target", "result"},
			EnumValues: metricCheckResultValues(),
		},
		{
			Name:   "merge_train_retries_30d",
			Type:   catalogMetricTypeGauge,
			Unit:   "1",
			Help:   "Number of accepted retry operations in the 30-day window.",
			Labels: []string{"target"},
		},
		{
			Name:   "merge_train_urgent_inserts_30d",
			Type:   catalogMetricTypeGauge,
			Unit:   "1",
			Help:   "Number of urgent segments accepted in the 30-day window.",
			Labels: []string{"target"},
		},
		{
			Name:       "merge_train_check_run_duration_seconds",
			Type:       catalogMetricTypeHistogram,
			Unit:       "s",
			Help:       "Duration in seconds of check runs by result.",
			Labels:     []string{"target", "result"},
			EnumValues: metricCheckResultValues(),
			Bounds:     metricReportLongBounds(),
		},
		{
			Name:       "merge_train_check_duration_seconds",
			Type:       catalogMetricTypeHistogram,
			Unit:       "s",
			Help:       "Duration in seconds of required check runs by result.",
			Labels:     []string{"target", "result"},
			EnumValues: metricCheckResultValues(),
			Bounds:     metricReportLongBounds(),
		},
		{
			Name:       "merge_train_check_wait_seconds",
			Type:       catalogMetricTypeHistogram,
			Unit:       "s",
			Help:       "Wait in seconds from segment acceptance to the first check run by kind.",
			Labels:     []string{"target", "kind"},
			EnumValues: metricKindValues(),
			Bounds:     metricReportShortBounds(),
		},
		{
			Name:   "merge_train_land_wait_seconds",
			Type:   catalogMetricTypeHistogram,
			Unit:   "s",
			Help:   "Wait in seconds from checks passing to landing.",
			Labels: []string{"target"},
			Bounds: metricReportShortBounds(),
		},
		{
			Name:       "merge_train_failure_wait_seconds",
			Type:       catalogMetricTypeHistogram,
			Unit:       "s",
			Help:       "Wait in seconds of failed segments until resolution by action.",
			Labels:     []string{"target", "action"},
			EnumValues: metricFailureActionValues(),
			Bounds:     metricReportShortBounds(),
		},
		{
			Name:       "merge_train_segment_duration_seconds",
			Type:       catalogMetricTypeHistogram,
			Unit:       "s",
			Help:       "Total duration in seconds of segments by kind and outcome.",
			Labels:     []string{"target", "kind", "outcome"},
			EnumValues: metricEnumAppend(metricKindValues(), metricOutcomeValues()),
			Bounds:     metricReportLongBounds(),
		},
		{
			Name:   "merge_train_breakage_duration_seconds",
			Type:   catalogMetricTypeHistogram,
			Unit:   "s",
			Help:   "Duration in seconds of target breakages.",
			Labels: []string{"target"},
			Bounds: metricBreakageBounds(),
		},
		{
			Name:       "merge_train_operation_duration_seconds",
			Type:       catalogMetricTypeHistogram,
			Unit:       "s",
			Help:       "Duration in seconds of operation handling excluding long-poll waits.",
			Labels:     []string{"operation", "status"},
			EnumValues: metricEnumAppend(metricOperationValues(), metricStatusValues()),
			Bounds:     metricOperationBounds(),
		},
		{
			Name:       "merge_train_events_wait_seconds",
			Type:       catalogMetricTypeHistogram,
			Unit:       "s",
			Help:       "Actual long-poll wait in seconds by operation.",
			Labels:     []string{"operation"},
			EnumValues: metricEventsWaitOperationValues(),
			Bounds:     metricEventsWaitBounds(),
		},
		{
			Name:       "merge_train_github_request_duration_seconds",
			Type:       catalogMetricTypeHistogram,
			Unit:       "s",
			Help:       "Duration in seconds of GitHub REST requests by method and outcome.",
			Labels:     []string{"method", "outcome"},
			EnumValues: metricEnumAppend(metricGitHubMethodValues(), metricEnum("ok", "error", "not_declared")),
			Bounds:     metricGitHubRequestBounds(),
		},
		{
			Name:   "merge_train_tick_duration_seconds",
			Type:   catalogMetricTypeHistogram,
			Unit:   "s",
			Help:   "Duration in seconds of a target actor tick.",
			Labels: []string{"target"},
			Bounds: metricTickBounds(),
		},
		{
			Name:       "observe_requests_total",
			Type:       catalogMetricTypeCounter,
			Unit:       "1",
			Help:       "Total number of observe requests handled by this process.",
			Labels:     []string{"operation", "status"},
			EnumValues: metricEnumAppend(metricObserveOperationValues(), metricStatusValues()),
		},
		{
			Name:       "observe_events_delivered_total",
			Type:       catalogMetricTypeCounter,
			Unit:       "1",
			Help:       "Total number of events delivered in change pages by this process.",
			Labels:     []string{"type"},
			EnumValues: metricEventTypeValues(),
		},
		{
			Name:   "observe_schema_incompatible_total",
			Type:   catalogMetricTypeCounter,
			Unit:   "1",
			Help:   "Total number of events with an unsupported schema major version encountered by this process.",
			Labels: []string{"target", "event_type"},
		},
	}
}

func definitionOf(name string) (metricDefinition, bool) {
	for _, def := range allMetricDefinitions() {
		if def.Name == name {
			return def, true
		}
	}
	return metricDefinition{}, false
}
