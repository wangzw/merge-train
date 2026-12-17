package train

import (
	"cmp"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"slices"
	"strconv"
	"time"

	"gorm.io/gorm"

	"github.com/wangzw/merge-train/internal/clock"
	"github.com/wangzw/merge-train/internal/problem"
)

// Report returns the landed and voided segment history, check statistics,
// rates, breakages, retry and urgent counts, fixed histograms and per-check job
// timings for a target over a window ending now. The default window is the last
// 30 days; limit caps each list while aggregates cover the full window.
func (s *Service) Report(ctx context.Context, in ReportRequest) (ReportResponse, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if s == nil {
		return ReportResponse{}, newInternalProblem(nil, errors.New("train: service is nil"))
	}
	if s.db == nil || s.store == nil {
		return ReportResponse{}, newInternalProblem(s, errors.New("train: database is not configured"))
	}
	clk := s.clock
	if clk == nil {
		clk = clock.Real()
	}
	now := clk.Now().UTC()
	from, to, limit, perr := validateReportRequest(in, s.cfg, now)
	if perr != nil {
		return ReportResponse{}, perr
	}
	repo := s.repoKey()
	var response ReportResponse
	err := s.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		row, found, err := s.store.targetByKey(tx, repo, in.Target)
		if err != nil {
			return err
		}
		if !found || row.InvalidAt != nil {
			return newNotFoundProblem("target not found", "target is not registered or is invalid")
		}
		data, err := s.loadReportData(tx, repo, in.Target)
		if err != nil {
			return err
		}
		response = buildReportResponse(in.Target, row, from, to, limit, data)
		return nil
	}, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		var pe *problem.Error
		if errors.As(err, &pe) && pe != nil {
			return ReportResponse{}, pe
		}
		if ctxErr := ctx.Err(); ctxErr != nil {
			return ReportResponse{}, contextProblem(s, ctxErr)
		}
		if isContextError(err) {
			return ReportResponse{}, contextProblem(s, err)
		}
		return ReportResponse{}, newStoreProblem(s, "reading report", err)
	}
	return response, nil
}

func validateReportRequest(in ReportRequest, cfg Config, now time.Time) (time.Time, time.Time, int, *problem.Error) {
	target := in.Target
	if target == "" {
		allowed := append([]string(nil), cfg.AllowedTargets...)
		return time.Time{}, time.Time{}, 0, newInvalidRequestProblem("target must be a non-empty branch name", problem.Extensions{
			"target":          target,
			"allowed_targets": allowed,
		})
	}
	if !cfg.allowsTarget(target) {
		allowed := append([]string(nil), cfg.AllowedTargets...)
		return time.Time{}, time.Time{}, 0, newInvalidRequestProblem("target is not allowed", problem.Extensions{
			"target":          target,
			"allowed_targets": allowed,
		})
	}
	now = now.UTC()
	from := now.Add(-reportWindow)
	if in.Since != "" {
		parsed, err := time.Parse(time.RFC3339Nano, in.Since)
		if err != nil {
			return time.Time{}, time.Time{}, 0, newInvalidRequestProblem("since must be an RFC3339 timestamp", nil)
		}
		parsed = parsed.UTC()
		if parsed.Before(from) || parsed.After(now) {
			return time.Time{}, time.Time{}, 0, newInvalidRequestProblem("since must be within the last 30 days and not in the future", nil)
		}
		from = parsed
	}
	limit := reportDefaultLimit
	if in.Limit != "" {
		parsed, err := strconv.Atoi(in.Limit)
		if err != nil || parsed < 1 || parsed > reportMaxLimit {
			return time.Time{}, time.Time{}, 0, newInvalidRequestProblem("limit must be an integer between 1 and 1000", nil)
		}
		limit = parsed
	}
	return from, now, limit, nil
}

func (s *Service) loadReportData(tx *gorm.DB, repo, target string) (reportData, error) {
	var data reportData
	if err := tx.Table("segments").
		Where("repo = ? AND target = ?", repo, target).
		Order("id ASC").
		Find(&data.segments).Error; err != nil {
		return data, err
	}
	for i := range data.segments {
		data.segments[i] = canonicalSegment(data.segments[i])
	}
	segmentIDs := func(db *gorm.DB) *gorm.DB {
		return db.Model(&segmentRow{}).Select("id").Where("repo = ? AND target = ?", repo, target)
	}
	if err := tx.Table("runs").
		Where("segment_id IN (?)", segmentIDs(tx)).
		Order("id ASC").
		Find(&data.runs).Error; err != nil {
		return data, err
	}
	for i := range data.runs {
		data.runs[i] = canonicalRun(data.runs[i])
	}
	if err := tx.Table("check_runs").
		Where("segment_id IN (?)", segmentIDs(tx)).
		Order("id ASC").
		Find(&data.checkRuns).Error; err != nil {
		return data, err
	}
	for i := range data.checkRuns {
		if data.checkRuns[i].Started != nil {
			started := data.checkRuns[i].Started.UTC()
			data.checkRuns[i].Started = &started
		}
		if data.checkRuns[i].Completed != nil {
			completed := data.checkRuns[i].Completed.UTC()
			data.checkRuns[i].Completed = &completed
		}
	}
	var eventRows []eventRow
	if err := tx.Table("events").
		Where("repo = ? AND target = ? AND type IN (?)", repo, target, reportEventTypes).
		Find(&eventRows).Error; err != nil {
		return data, err
	}
	data.events = make([]reportEvent, 0, len(eventRows))
	for _, row := range eventRows {
		event, err := parseReportEvent(row)
		if err != nil {
			return data, err
		}
		data.events = append(data.events, event)
	}
	slices.SortStableFunc(data.events, func(a, b reportEvent) int {
		if c := compareReportTimes(a.At, b.At); c != 0 {
			return c
		}
		return cmp.Compare(a.ID, b.ID)
	})
	var actionRows []actionRow
	if err := tx.Table("actions").
		Where("repo = ? AND target = ? AND kind = ?", repo, target, actionKindCancelRun).
		Order("id ASC").
		Find(&actionRows).Error; err != nil {
		return data, err
	}
	data.cancelRunID = make(map[int64]bool)
	for _, row := range actionRows {
		var intent struct {
			RunID int64 `json:"run_id"`
		}
		if err := json.Unmarshal([]byte(row.Intent), &intent); err != nil || intent.RunID <= 0 {
			continue
		}
		data.cancelRunID[intent.RunID] = true
	}
	return data, nil
}
