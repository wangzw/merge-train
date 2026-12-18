package metrics

import (
	"math"
	"strconv"
	"strings"
)

type labelDef struct {
	key     string
	values  []string
	allowed map[string]struct{}
}

func enumLabel(key string, values ...string) labelDef {
	allowed := make(map[string]struct{}, len(values))
	for _, v := range values {
		allowed[v] = struct{}{}
	}
	return labelDef{key: key, values: values, allowed: allowed}
}

func anyLabel(key string) labelDef {
	return labelDef{key: key}
}

func (l labelDef) accepts(value string) bool {
	if l.values == nil {
		return strings.TrimSpace(value) != ""
	}
	_, ok := l.allowed[value]
	return ok
}

type metricDef struct {
	name   string
	labels []labelDef
	bounds []float64
}

func statusCodes() []string {
	out := make([]string, 0, 500)
	for code := 100; code <= 599; code++ {
		out = append(out, strconv.Itoa(code))
	}
	return out
}

func buildCatalog() []metricDef {
	operations := []string{
		"train.status", "train.submit", "train.cancel", "train.retry", "train.accept",
		"train.events", "train.report", "train.sync", "train.pause", "train.resume",
		"train.config", "observe.trains", "observe.train", "observe.changes",
		"observe.report", "observe.metrics",
	}
	githubMethods := []string{
		"BranchHead", "CheckRuns", "CommitStatuses", "WorkflowRuns", "WorkflowRun", "WorkflowRunAttempt",
		"RunJobs", "InProgressJobs", "JobLog", "RequiredChecks", "Runners",
		"CompareCommits", "EnsureCheckRequest", "CloseCheckRequest", "DeleteBranch", "UpdateRef",
		"RerunFailedJobs", "CancelRun",
	}
	targetLabel := anyLabel("target")
	shortBounds := []float64{1, 5, 15, 30, 60, 120, 300, 600, 1800}
	longBounds := []float64{5, 15, 30, 60, 120, 300, 600, 1200, 1800, 3600, 7200}
	return []metricDef{
		{
			name:   "merge_train_check_run_duration_seconds",
			labels: []labelDef{targetLabel, enumLabel("result", "passed", "failed", "other")},
			bounds: longBounds,
		},
		{
			name:   "merge_train_check_duration_seconds",
			labels: []labelDef{targetLabel, enumLabel("result", "passed", "failed", "other")},
			bounds: longBounds,
		},
		{
			name:   "merge_train_check_wait_seconds",
			labels: []labelDef{targetLabel, enumLabel("kind", "segment", "urgent")},
			bounds: shortBounds,
		},
		{
			name:   "merge_train_land_wait_seconds",
			labels: []labelDef{targetLabel},
			bounds: shortBounds,
		},
		{
			name: "merge_train_failure_wait_seconds",
			labels: []labelDef{targetLabel, enumLabel("action",
				"retry", "accept", "cancel", "timeout", "superseded", "urgent_insert",
				"target_changed", "branch_changed", "target_missing",
			)},
			bounds: shortBounds,
		},
		{
			name: "merge_train_segment_duration_seconds",
			labels: []labelDef{
				targetLabel,
				enumLabel("kind", "segment", "urgent"),
				enumLabel("outcome", "landed", "voided"),
			},
			bounds: longBounds,
		},
		{
			name:   "merge_train_breakage_duration_seconds",
			labels: []labelDef{targetLabel},
			bounds: []float64{60, 300, 600, 1800, 3600, 14400, 86400},
		},
		{
			name: "merge_train_operation_duration_seconds",
			labels: []labelDef{
				enumLabel("operation", operations...),
				enumLabel("status", statusCodes()...),
			},
			bounds: []float64{0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30},
		},
		{
			name:   "merge_train_events_wait_seconds",
			labels: []labelDef{enumLabel("operation", "train.events", "observe.changes")},
			bounds: []float64{0.1, 0.5, 1, 2.5, 5, 10, 20, 30},
		},
		{
			name: "merge_train_github_request_duration_seconds",
			labels: []labelDef{
				enumLabel("method", githubMethods...),
				enumLabel("outcome", "ok", "error", "not_declared"),
			},
			bounds: []float64{0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 20},
		},
		{
			name:   "merge_train_tick_duration_seconds",
			labels: []labelDef{targetLabel},
			bounds: []float64{0.001, 0.005, 0.01, 0.05, 0.1, 0.5, 1, 5},
		},
	}
}

var catalog = buildCatalog()

func lookupMetric(name string) (*metricDef, bool) {
	for i := range catalog {
		if catalog[i].name == name {
			return &catalog[i], true
		}
	}
	return nil, false
}

func validLabels(def *metricDef, labels Labels) bool {
	if len(labels) != len(def.labels) {
		return false
	}
	for i := range def.labels {
		value, ok := labels[def.labels[i].key]
		if !ok || !def.labels[i].accepts(value) {
			return false
		}
	}
	return true
}

func validSeconds(seconds float64) bool {
	return !math.IsNaN(seconds) && !math.IsInf(seconds, 0) && seconds >= 0
}
