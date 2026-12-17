package observe

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"slices"
	"time"

	speedhttp "github.com/vislake/speed/pkg/http"

	"github.com/wangzw/merge-train/internal/problem"
)

const observeReportSchema = "merge-train.observe.report/v1"

const (
	reportMaxSinceAge  = 30 * 24 * time.Hour
	reportSinceAllowed = "RFC3339 timestamp within the last 30 days and not in the future"
)

type reportService struct {
	train    trainReader
	logger   *slog.Logger
	now      func() time.Time
	window   time.Duration
	endpoint string
}

func newReportService(train trainReader, logger *slog.Logger, now func() time.Time, window time.Duration, endpoint ...string) *reportService {
	if logger == nil {
		logger = slog.Default()
	}
	if now == nil {
		now = time.Now
	}
	trainEndpoint := defaultConfig().TrainEndpoint
	if len(endpoint) > 0 && endpoint[0] != "" {
		trainEndpoint = endpoint[0]
	}
	return &reportService{
		train:    train,
		logger:   logger,
		now:      now,
		window:   window,
		endpoint: trainEndpoint,
	}
}

func (s *reportService) handleReport(ctx context.Context, in ReportRequest, _ *speedhttp.Meta) (speedhttp.Reply, error) {
	if perr := negotiateObserveAccept(in.Accept); perr != nil {
		return nil, perr
	}
	now := s.now()
	since, perr := s.resolveSince(in.Since, now)
	if perr != nil {
		return nil, perr
	}

	targets, perr, err := s.reportTargets(ctx, in.Target)
	if err != nil {
		return nil, err
	}
	if perr != nil {
		return nil, perr
	}

	view := ReportView{
		Schema:  observeReportSchema,
		From:    since,
		To:      now,
		Targets: make([]TargetReport, 0, len(targets)),
		Total: ReportTotals{
			VoidedByReason: map[string]int{},
		},
		Errors: make([]ReportError, 0),
	}
	if len(targets) == 0 {
		return speedhttp.JSONReply(http.StatusOK, view), nil
	}

	var (
		from, to   time.Time
		haveBounds bool
	)
	for _, target := range targets {
		report, rperr, err := s.train.Report(ctx, target, &since, 0)
		if rperr != nil {
			if in.Target != "" {
				return nil, rperr
			}
			cause := causeText(rperr)
			s.warnTargetFailed(ctx, target, cause)
			view.Errors = append(view.Errors, ReportError{Target: target, Cause: cause})
			continue
		}
		if err != nil {
			cause := causeText(err)
			s.warnTargetFailed(ctx, target, cause)
			if errors.Is(err, errInvalidTrainEndpoint) {
				return nil, errRuntimeConfig(runtimeConfigDetail(s.endpoint, err))
			}
			view.Errors = append(view.Errors, ReportError{Target: target, Cause: cause})
			continue
		}

		view.Targets = append(view.Targets, projectTargetReport(target, report))
		if !haveBounds {
			from, to = report.From, report.To
			haveBounds = true
		} else {
			if report.From.Before(from) {
				from = report.From
			}
			if report.To.After(to) {
				to = report.To
			}
		}
	}
	if len(view.Targets) == 0 {
		return nil, errDependencyUnavailable("the train dependency is unavailable", problem.Extensions{"errors": view.Errors})
	}
	if haveBounds {
		view.From = from
		view.To = to
	}
	view.Total = computeReportTotals(view.Targets)
	return speedhttp.JSONReply(http.StatusOK, view), nil
}

func (s *reportService) resolveSince(raw string, now time.Time) (time.Time, *problem.Error) {
	if raw == "" {
		return now.Add(-s.window), nil
	}
	parsed, err := time.Parse(time.RFC3339Nano, raw)
	if err != nil {
		return time.Time{}, errInvalidRequest("since must be an RFC3339 timestamp", problem.Extensions{
			"field":   "since",
			"allowed": reportSinceAllowed,
		})
	}
	if parsed.Before(now.Add(-reportMaxSinceAge)) || parsed.After(now) {
		return time.Time{}, errInvalidRequest("since is outside the allowed 30-day window", problem.Extensions{
			"field":   "since",
			"allowed": reportSinceAllowed,
		})
	}
	return parsed, nil
}

func (s *reportService) reportTargets(ctx context.Context, target string) ([]string, *problem.Error, error) {
	if target != "" {
		return []string{target}, nil, nil
	}
	cfg, perr, err := s.train.Config(ctx)
	if err != nil {
		s.logTrainReadFailed(ctx, "", err)
		if errors.Is(err, errInvalidTrainEndpoint) {
			return nil, nil, errRuntimeConfig(runtimeConfigDetail(s.endpoint, err))
		}
		return nil, nil, errDependencyUnavailable("the train dependency is unavailable", nil)
	}
	if perr != nil {
		return nil, perr, nil
	}
	targets := make([]string, 0, len(cfg.Targets))
	for _, item := range cfg.Targets {
		targets = append(targets, item.Name)
	}
	slices.Sort(targets)
	return targets, nil, nil
}

func (s *reportService) warnTargetFailed(ctx context.Context, target, cause string) {
	requestLogger(ctx, s.logger).Warn("observe.report_target_failed", "target", target, "cause", cause)
}

func (s *reportService) logTrainReadFailed(ctx context.Context, target string, err error) {
	if err == nil {
		return
	}
	requestLogger(ctx, s.logger).Error("observe.train_read_failed",
		"operation", "observe.report",
		"target", target,
		"cause", causeText(err),
	)
}

func projectTargetReport(target string, report trainReport) TargetReport {
	landed := make([]reportLanded, 0, len(report.Landed))
	for _, item := range report.Landed {
		landed = append(landed, reportLanded{
			SegmentID:       item.SegmentID,
			Tag:             item.Tag,
			Base:            item.Base,
			Head:            item.Head,
			LandedAt:        item.LandedAt,
			DurationSeconds: int64(item.DurationSeconds),
		})
	}
	voided := make([]reportVoided, 0, len(report.Voided))
	for _, item := range report.Voided {
		voided = append(voided, reportVoided{
			SegmentID:    item.SegmentID,
			Tag:          item.Tag,
			Reason:       item.Reason,
			ReasonDetail: item.ReasonDetail,
			VoidedAt:     item.VoidedAt,
		})
	}
	breakages := make([]reportBreakage, 0, len(report.Breakages))
	for _, item := range report.Breakages {
		breakage := reportBreakage{
			Since:   item.Since,
			Failing: cloneReportRaw(item.Failing),
		}
		if item.ClosedAt != nil {
			closed := *item.ClosedAt
			breakage.ClosedAt = &closed
		}
		breakages = append(breakages, breakage)
	}
	var firstPass *float64
	if report.Rates.FirstPassDenominator > 0 {
		value := report.Rates.FirstPass
		firstPass = &value
	}
	return TargetReport{
		Target: target,
		Landed: landed,
		Voided: voided,
		Checks: reportChecks{
			Runs:             report.Checks.Runs,
			Passed:           report.Checks.Passed,
			Failed:           report.Checks.Failed,
			MedianRunSeconds: int64(report.Checks.MedianRunSeconds),
		},
		Rates: reportRates{
			FirstPass:               firstPass,
			FirstPassNumerator:      report.Rates.FirstPassNumerator,
			FirstPassDenominator:    report.Rates.FirstPassDenominator,
			MedianTimeToLandSeconds: int64(report.Rates.MedianTimeToLandSeconds),
		},
		Breakages:     breakages,
		Retries:       report.Retries,
		UrgentInserts: report.UrgentInserts,
		Performance:   cloneReportRaw(report.Performance),
		HasMore:       cloneReportRaw(report.HasMore),
	}
}

func cloneReportRaw(raw json.RawMessage) json.RawMessage {
	if len(raw) == 0 {
		return nil
	}
	cloned := make(json.RawMessage, len(raw))
	copy(cloned, raw)
	return cloned
}

func computeReportTotals(targets []TargetReport) ReportTotals {
	totals := ReportTotals{
		VoidedByReason: map[string]int{},
	}
	var durations []int64
	for _, target := range targets {
		totals.Landed += len(target.Landed)
		for _, landed := range target.Landed {
			durations = append(durations, landed.DurationSeconds)
		}
		for _, voided := range target.Voided {
			totals.VoidedByReason[voided.Reason]++
		}
		totals.CheckRuns += target.Checks.Runs
		totals.CheckPassed += target.Checks.Passed
		totals.CheckFailed += target.Checks.Failed
		totals.FirstPassNumerator += target.Rates.FirstPassNumerator
		totals.FirstPassDenominator += target.Rates.FirstPassDenominator
		for _, breakage := range target.Breakages {
			if breakage.ClosedAt == nil {
				totals.OpenBreakages++
				continue
			}
			if elapsed := breakage.ClosedAt.Sub(breakage.Since); elapsed > 0 {
				totals.BreakageSeconds += int64(elapsed / time.Second)
			}
		}
		totals.Retries += target.Retries
		totals.UrgentInserts += target.UrgentInserts
	}
	if totals.FirstPassDenominator > 0 {
		ratio := float64(totals.FirstPassNumerator) / float64(totals.FirstPassDenominator)
		totals.FirstPass = &ratio
	}
	totals.MedianTimeToLandSeconds = reportMedianSeconds(durations)
	return totals
}

func reportMedianSeconds(values []int64) int64 {
	if len(values) == 0 {
		return 0
	}
	sorted := slices.Clone(values)
	slices.Sort(sorted)
	middle := len(sorted) / 2
	if len(sorted)%2 == 1 {
		return sorted[middle]
	}
	sum := sorted[middle-1] + sorted[middle]
	if sum < 0 && sum%2 != 0 {
		return sum/2 - 1
	}
	return sum / 2
}
