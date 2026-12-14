package observe

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"slices"
	"sort"
	"sync"
	"time"

	"github.com/vislake/speed/pkg/observability"
	"go.opentelemetry.io/otel/metric"

	"github.com/wangzw/merge-train/internal/metrics"
	"github.com/wangzw/merge-train/internal/problem"
)

const (
	metricsNameOpenSegments        = "merge_train_open_segments"
	metricsNameQueueDepth          = "merge_train_queue_depth"
	metricsNameBlockedSegments     = "merge_train_blocked_segments"
	metricsNameTargetBroken        = "merge_train_target_broken"
	metricsNameTargetPaused        = "merge_train_target_paused"
	metricsNameOldestSegmentAge    = "merge_train_oldest_segment_age_seconds"
	metricsNameResourcesAvailable  = "merge_train_resources_available"
	metricsNameFirstPassRatio      = "merge_train_first_pass_ratio"
	metricsNameTimeToLandSeconds   = "merge_train_time_to_land_seconds"
	metricsNameLastObserved        = "merge_train_last_observed_timestamp_seconds"
	metricsNameLanded30d           = "merge_train_landed_30d"
	metricsNameVoided30d           = "merge_train_voided_30d"
	metricsNameCheckRuns30d        = "merge_train_check_runs_30d"
	metricsNameRetries30d          = "merge_train_retries_30d"
	metricsNameUrgentInserts30d    = "merge_train_urgent_inserts_30d"
	metricsNameOperationDuration   = "merge_train_operation_duration_seconds"
	metricsNameEventsWait          = "merge_train_events_wait_seconds"
	metricsNameGitHubRequest       = "merge_train_github_request_duration_seconds"
	metricsNameTickDuration        = "merge_train_tick_duration_seconds"
	metricsOtelScopeName           = "merge-train/observe"
	metricsReportHistogramLimit    = 1000
	metricsCollectFailedLogMessage = "observe.metrics_collect_failed"
)

type trainProjector func(trainStatus, time.Time) TrainView

type timeoutContextFunc func(context.Context, time.Duration) (context.Context, context.CancelFunc)

func realTimeoutContext(ctx context.Context, timeout time.Duration) (context.Context, context.CancelFunc) {
	return context.WithTimeout(ctx, timeout)
}

type metricsService struct {
	cfg            Config
	train          trainReader
	logger         *slog.Logger
	recorder       metrics.Recorder
	reader         metrics.Reader
	counters       *observeCounters
	mp             observability.MeterProvider
	project        trainProjector
	now            func() time.Time
	timeoutContext timeoutContextFunc

	otelMu           sync.Mutex
	otelRegistered   bool
	otelRegistration metric.Registration
}

func newMetricsService(cfg Config, train trainReader, logger *slog.Logger,
	recorder metrics.Recorder, reader metrics.Reader, counters *observeCounters,
	mp observability.MeterProvider, project trainProjector, now func() time.Time) *metricsService {
	if now == nil {
		now = time.Now
	}
	if cfg.MetricsTimeout <= 0 {
		cfg.MetricsTimeout = defaultConfig().MetricsTimeout
	}
	return &metricsService{
		cfg:            cfg,
		train:          train,
		logger:         logger,
		recorder:       recorder,
		reader:         reader,
		counters:       counters,
		mp:             mp,
		project:        project,
		now:            now,
		timeoutContext: realTimeoutContext,
	}
}

func (s *metricsService) dispatchContext(ctx context.Context) (context.Context, context.CancelFunc) {
	timeout := s.timeoutContext
	if timeout == nil {
		timeout = realTimeoutContext
	}
	return timeout(ctx, s.cfg.MetricsTimeout)
}

type metricsCollectionResult struct {
	samples          []MetricSample
	targetCount      int
	succeeded        int
	immediateProblem *problem.Error
}

func (s *metricsService) collect(ctx context.Context, requestedTarget string) metricsCollectionResult {
	var result metricsCollectionResult
	explicit := requestedTarget != ""
	targets := []string(nil)
	if explicit {
		targets = []string{requestedTarget}
	} else {
		if s.train == nil {
			result.immediateProblem = errDependencyUnavailable("train dependency is unavailable", nil)
			return result
		}
		configCtx, cancel := s.dispatchContext(ctx)
		cfg, perr, err := s.train.Config(configCtx)
		cancel()
		if perr != nil {
			result.immediateProblem = perr
			return result
		}
		if err != nil {
			s.logMetricsTrainReadFailed(ctx, err)
			result.immediateProblem = s.metricsDispatchProblem(err)
			return result
		}
		targets = make([]string, 0, len(cfg.Targets))
		for _, target := range cfg.Targets {
			targets = append(targets, target.Name)
		}
		sort.Strings(targets)
	}
	result.targetCount = len(targets)
	if len(targets) == 0 {
		return result
	}
	result.samples = append(result.samples, s.globalMetricSamples()...)
	if s.train == nil {
		result.immediateProblem = errDependencyUnavailable("train dependency is unavailable", nil)
		return result
	}

	for _, target := range targets {
		statusCtx, cancel := s.dispatchContext(ctx)
		status, perr, err := s.train.Status(statusCtx, target)
		cancel()
		if perr != nil {
			if explicit {
				result.immediateProblem = perr
				return result
			}
			s.logMetricsCollectFailed(ctx, target, perr)
			continue
		}
		if err != nil {
			s.logMetricsCollectFailed(ctx, target, err)
			if errors.Is(err, errInvalidTrainEndpoint) {
				result.immediateProblem = s.metricsRuntimeConfigProblem(err)
				return result
			}
			continue
		}

		reportCtx, cancel := s.dispatchContext(ctx)
		report, perr, err := s.train.Report(reportCtx, target, nil, metricsReportHistogramLimit)
		cancel()
		if perr != nil {
			s.logMetricsCollectFailed(ctx, target, perr)
			continue
		}
		if err != nil {
			s.logMetricsCollectFailed(ctx, target, err)
			if errors.Is(err, errInvalidTrainEndpoint) {
				result.immediateProblem = s.metricsRuntimeConfigProblem(err)
				return result
			}
			continue
		}

		view := TrainView{}
		if s.project != nil {
			view = s.project(status, s.now())
		}
		result.succeeded++
		result.samples = append(result.samples, metricsViewSamples(target, view)...)
		result.samples = append(result.samples, metricsReportSamples(target, report)...)
		histogramSamples, histogramErr := metricsPerformanceHistogramSamples(target, report.Performance)
		if histogramErr != nil {
			s.logMetricsCollectFailed(ctx, target, histogramErr)
		}
		result.samples = append(result.samples, histogramSamples...)
	}
	return result
}

func (s *metricsService) metricsDispatchProblem(err error) *problem.Error {
	if errors.Is(err, errInvalidTrainEndpoint) {
		return s.metricsRuntimeConfigProblem(err)
	}
	return errDependencyUnavailable("train dependency is unavailable", nil)
}

func (s *metricsService) metricsRuntimeConfigProblem(err error) *problem.Error {
	return errRuntimeConfig(runtimeConfigDetail(s.cfg.TrainEndpoint, err))
}

func (s *metricsService) logMetricsCollectFailed(ctx context.Context, target string, err error) {
	if err == nil {
		return
	}
	requestLogger(ctx, s.logger).Warn(metricsCollectFailedLogMessage, "target", target, "cause", causeText(err))
}

func (s *metricsService) logMetricsTrainReadFailed(ctx context.Context, err error) {
	if err == nil {
		return
	}
	requestLogger(ctx, s.logger).Error("observe.train_read_failed",
		"operation", "observe.metrics",
		"target", "",
		"cause", causeText(err),
	)
}

func (s *metricsService) globalMetricSamples() []MetricSample {
	var samples []MetricSample
	if s.reader != nil {
		for _, histogram := range s.reader.Histograms() {
			if !metricsIsProcessHistogram(histogram.Name) {
				continue
			}
			labels := make(map[string]string, len(histogram.Labels))
			for key, value := range histogram.Labels {
				labels[key] = value
			}
			samples = append(samples, MetricSample{
				Name:   histogram.Name,
				Type:   catalogMetricTypeHistogram,
				Labels: labels,
				Histogram: &HistogramSample{
					Bounds: slices.Clone(histogram.Bounds),
					Counts: slices.Clone(histogram.Counts),
					Sum:    histogram.Sum,
					Count:  histogram.Count,
				},
			})
		}
	}
	if s.counters != nil {
		for _, sample := range s.counters.samples() {
			labels := make(map[string]string, len(sample.Labels))
			for key, value := range sample.Labels {
				labels[key] = value
			}
			samples = append(samples, MetricSample{
				Name:   sample.Name,
				Type:   sample.Type,
				Labels: labels,
				Value:  sample.Value,
			})
		}
	}
	return samples
}

func metricsIsProcessHistogram(name string) bool {
	switch name {
	case metricsNameOperationDuration, metricsNameEventsWait, metricsNameGitHubRequest, metricsNameTickDuration:
		return true
	default:
		return false
	}
}

func metricsViewSamples(target string, view TrainView) []MetricSample {
	states := metricSegmentStateValues()
	blockedReasons := metricBlockedReasonValues()
	stateSet := make(map[string]bool, len(states))
	for _, state := range states {
		stateSet[state] = true
	}
	blockedSet := make(map[string]bool, len(blockedReasons))
	for _, reason := range blockedReasons {
		blockedSet[reason] = true
	}

	stateCounts := make(map[string]int, len(states))
	oldestAge := make(map[string]int64, len(states))
	blockedCounts := make(map[string]int, len(blockedReasons))
	for _, segment := range view.Segments {
		if stateSet[segment.State] {
			stateCounts[segment.State]++
			age := segment.AgeSeconds
			if age < 0 {
				age = 0
			}
			if current, ok := oldestAge[segment.State]; !ok || age > current {
				oldestAge[segment.State] = age
			}
		}
		if blockedSet[segment.Blocker.Reason] {
			blockedCounts[segment.Blocker.Reason]++
		}
	}

	samples := make([]MetricSample, 0, len(states)*2+len(blockedReasons)+8)
	for _, state := range states {
		samples = append(samples, MetricSample{
			Name:   metricsNameOpenSegments,
			Type:   catalogMetricTypeGauge,
			Labels: map[string]string{"target": target, "state": state},
			Value:  float64(stateCounts[state]),
		})
	}
	samples = append(samples, MetricSample{
		Name:   metricsNameQueueDepth,
		Type:   catalogMetricTypeGauge,
		Labels: map[string]string{"target": target},
		Value:  float64(len(view.Segments)),
	})
	for _, reason := range blockedReasons {
		samples = append(samples, MetricSample{
			Name:   metricsNameBlockedSegments,
			Type:   catalogMetricTypeGauge,
			Labels: map[string]string{"target": target, "reason": reason},
			Value:  float64(blockedCounts[reason]),
		})
	}
	broken := 0.0
	if view.Breakage != nil {
		broken = 1
	}
	samples = append(samples, MetricSample{
		Name:   metricsNameTargetBroken,
		Type:   catalogMetricTypeGauge,
		Labels: map[string]string{"target": target},
		Value:  broken,
	})
	paused := 0.0
	if view.Paused != nil {
		paused = 1
	}
	samples = append(samples, MetricSample{
		Name:   metricsNameTargetPaused,
		Type:   catalogMetricTypeGauge,
		Labels: map[string]string{"target": target},
		Value:  paused,
	})
	for _, state := range states {
		samples = append(samples, MetricSample{
			Name:   metricsNameOldestSegmentAge,
			Type:   catalogMetricTypeGauge,
			Labels: map[string]string{"target": target, "state": state},
			Value:  float64(oldestAge[state]),
		})
	}
	for _, resource := range view.Resources {
		if resource.Available == nil {
			continue
		}
		available := *resource.Available
		if available < 0 {
			available = 0
		}
		samples = append(samples, MetricSample{
			Name:   metricsNameResourcesAvailable,
			Type:   catalogMetricTypeGauge,
			Labels: map[string]string{"target": target, "pool": resource.Pool},
			Value:  float64(available),
		})
	}
	samples = append(samples, MetricSample{
		Name:   metricsNameLastObserved,
		Type:   catalogMetricTypeGauge,
		Labels: map[string]string{"target": target},
		Value:  float64(view.ObservedAt.Unix()),
	})
	return samples
}

func metricsReportSamples(target string, report trainReport) []MetricSample {
	var samples []MetricSample
	hasLanded := len(report.Landed) > 0 || report.Rates.FirstPassDenominator > 0 ||
		report.Rates.FirstPass != 0 || report.Rates.MedianTimeToLandSeconds != 0
	if hasLanded {
		samples = append(samples, MetricSample{
			Name:   metricsNameFirstPassRatio,
			Type:   catalogMetricTypeGauge,
			Labels: map[string]string{"target": target},
			Value:  metricsClampRatio(report.Rates.FirstPass),
		})
		median := report.Rates.MedianTimeToLandSeconds
		if median < 0 {
			median = 0
		}
		samples = append(samples, MetricSample{
			Name:   metricsNameTimeToLandSeconds,
			Type:   catalogMetricTypeGauge,
			Labels: map[string]string{"target": target},
			Value:  float64(median),
		})
	}

	samples = append(samples, MetricSample{
		Name:   metricsNameLanded30d,
		Type:   catalogMetricTypeGauge,
		Labels: map[string]string{"target": target},
		Value:  float64(len(report.Landed)),
	})

	voidedCounts := make(map[string]int)
	for _, voided := range report.Voided {
		voidedCounts[voided.Reason]++
	}
	voidedReasons := make([]string, 0, len(voidedCounts))
	for reason := range voidedCounts {
		voidedReasons = append(voidedReasons, reason)
	}
	slices.Sort(voidedReasons)
	for _, reason := range voidedReasons {
		value := voidedCounts[reason]
		if value < 0 {
			value = 0
		}
		samples = append(samples, MetricSample{
			Name:   metricsNameVoided30d,
			Type:   catalogMetricTypeGauge,
			Labels: map[string]string{"target": target, "reason": reason},
			Value:  float64(value),
		})
	}

	runs := metricsNonNegative(report.Checks.Runs)
	passed := metricsNonNegative(report.Checks.Passed)
	failed := metricsNonNegative(report.Checks.Failed)
	other := runs - passed - failed
	if other < 0 {
		other = 0
	}
	checkValues := map[string]int{
		"passed": passed,
		"failed": failed,
		"other":  other,
	}
	for _, result := range metricCheckResultValues() {
		samples = append(samples, MetricSample{
			Name:   metricsNameCheckRuns30d,
			Type:   catalogMetricTypeGauge,
			Labels: map[string]string{"target": target, "result": result},
			Value:  float64(checkValues[result]),
		})
	}
	samples = append(samples, MetricSample{
		Name:   metricsNameRetries30d,
		Type:   catalogMetricTypeGauge,
		Labels: map[string]string{"target": target},
		Value:  float64(metricsNonNegative(report.Retries)),
	})
	samples = append(samples, MetricSample{
		Name:   metricsNameUrgentInserts30d,
		Type:   catalogMetricTypeGauge,
		Labels: map[string]string{"target": target},
		Value:  float64(metricsNonNegative(report.UrgentInserts)),
	})
	return samples
}

func metricsNonNegative(value int) int {
	if value < 0 {
		return 0
	}
	return value
}

func metricsClampRatio(value float64) float64 {
	if math.IsNaN(value) || value < 0 {
		return 0
	}
	if value > 1 {
		return 1
	}
	return value
}

type metricsReportPerformance struct {
	Histograms []metricsReportHistogram `json:"histograms"`
}

type metricsReportHistogram struct {
	Name       string            `json:"name"`
	Labels     map[string]string `json:"labels"`
	Bounds     []float64         `json:"bounds"`
	Counts     []uint64          `json:"counts"`
	SumSeconds float64           `json:"sum_seconds"`
	Count      uint64            `json:"count"`
}

func metricsPerformanceHistogramSamples(target string, raw json.RawMessage) ([]MetricSample, error) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 {
		return nil, nil
	}
	var performance metricsReportPerformance
	if err := json.Unmarshal(trimmed, &performance); err != nil {
		return nil, fmt.Errorf("decode performance: %w", err)
	}
	samples := make([]MetricSample, 0, len(performance.Histograms))
	var failures []error
	for index, histogram := range performance.Histograms {
		sample, err := metricsValidateReportHistogram(target, histogram)
		if err != nil {
			failures = append(failures, fmt.Errorf("histogram[%d] %q: %w", index, histogram.Name, err))
			continue
		}
		samples = append(samples, sample)
	}
	return samples, errors.Join(failures...)
}

func metricsValidateReportHistogram(target string, histogram metricsReportHistogram) (MetricSample, error) {
	def, ok := definitionOf(histogram.Name)
	if !ok || def.Type != catalogMetricTypeHistogram || metricsIsProcessHistogram(histogram.Name) {
		return MetricSample{}, errors.New("not a report histogram metric")
	}
	expectedLabels := make(map[string]bool, len(def.Labels))
	for _, label := range def.Labels {
		if label != "target" {
			expectedLabels[label] = true
		}
	}
	if len(histogram.Labels) != len(expectedLabels) {
		return MetricSample{}, errors.New("labels do not match the catalog")
	}
	labels := make(map[string]string, len(histogram.Labels)+1)
	for key, value := range histogram.Labels {
		if !expectedLabels[key] {
			return MetricSample{}, fmt.Errorf("unexpected label %q", key)
		}
		if allowed := metricReportLabelValues(def.Name, key); len(allowed) > 0 && !slices.Contains(allowed, value) {
			return MetricSample{}, fmt.Errorf("label %q value %q is not in the catalog", key, value)
		}
		labels[key] = value
	}
	for key := range expectedLabels {
		if _, present := histogram.Labels[key]; !present {
			return MetricSample{}, fmt.Errorf("missing label %q", key)
		}
	}
	if len(histogram.Bounds) != len(def.Bounds) || !slices.Equal(histogram.Bounds, def.Bounds) {
		return MetricSample{}, errors.New("bounds do not match the catalog")
	}
	if len(histogram.Counts) != len(def.Bounds)+1 {
		return MetricSample{}, errors.New("counts length does not match bounds")
	}
	for index := 1; index < len(histogram.Counts); index++ {
		if histogram.Counts[index] < histogram.Counts[index-1] {
			return MetricSample{}, errors.New("counts are not cumulative")
		}
	}
	if histogram.Count != histogram.Counts[len(histogram.Counts)-1] {
		return MetricSample{}, errors.New("count does not match the +Inf bucket")
	}
	if math.IsNaN(histogram.SumSeconds) || math.IsInf(histogram.SumSeconds, 0) || histogram.SumSeconds < 0 {
		return MetricSample{}, errors.New("sum_seconds is invalid")
	}
	labels["target"] = target
	return MetricSample{
		Name:   histogram.Name,
		Type:   catalogMetricTypeHistogram,
		Labels: labels,
		Histogram: &HistogramSample{
			Bounds: slices.Clone(def.Bounds),
			Counts: slices.Clone(histogram.Counts),
			Sum:    histogram.SumSeconds,
			Count:  histogram.Count,
		},
	}, nil
}

func metricReportLabelValues(name, label string) []string {
	switch name {
	case "merge_train_check_run_duration_seconds", "merge_train_check_duration_seconds":
		if label == "result" {
			return metricCheckResultValues()
		}
	case "merge_train_check_wait_seconds":
		if label == "kind" {
			return metricKindValues()
		}
	case "merge_train_failure_wait_seconds":
		if label == "action" {
			return metricFailureActionValues()
		}
	case "merge_train_segment_duration_seconds":
		if label == "kind" {
			return metricKindValues()
		}
		if label == "outcome" {
			return metricOutcomeValues()
		}
	}
	return nil
}

func metricsFilterSamplesByTarget(samples []MetricSample, target string) []MetricSample {
	if target == "" {
		return samples
	}
	filtered := make([]MetricSample, 0, len(samples))
	for _, sample := range samples {
		sampleTarget, hasTarget := sample.Labels["target"]
		if hasTarget && sampleTarget != target {
			continue
		}
		filtered = append(filtered, sample)
	}
	return filtered
}

func metricsSortSamples(samples []MetricSample) {
	slices.SortStableFunc(samples, func(a, b MetricSample) int {
		if c := cmp.Compare(a.Name, b.Name); c != 0 {
			return c
		}
		return promCompareLabels(a.Labels, b.Labels)
	})
}
