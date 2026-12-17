package train

import (
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"gorm.io/gorm"
)

type checkRunRow struct {
	ID         int64      `gorm:"column:id;primaryKey;autoIncrement"`
	RunID      *int64     `gorm:"column:run_id"`
	SegmentID  int64      `gorm:"column:segment_id"`
	CheckRunID int64      `gorm:"column:check_run_id"`
	Name       string     `gorm:"column:name"`
	AppID      int64      `gorm:"column:app_id"`
	Conclusion string     `gorm:"column:conclusion"`
	State      string     `gorm:"column:state"`
	Started    *time.Time `gorm:"column:started"`
	Completed  *time.Time `gorm:"column:completed"`
}

func (checkRunRow) TableName() string { return "check_runs" }

type failureRecord struct {
	ID            int64  `gorm:"column:id;primaryKey;autoIncrement"`
	SegmentID     int64  `gorm:"column:segment_id"`
	RunID         *int64 `gorm:"column:run_id"`
	Source        string `gorm:"column:source"`
	CheckName     string `gorm:"column:check_name"`
	AppID         int64  `gorm:"column:app_id"`
	Context       string `gorm:"column:context"`
	Test          string `gorm:"column:test"`
	Job           string `gorm:"column:job"`
	Conclusion    string `gorm:"column:conclusion"`
	State         string `gorm:"column:state"`
	LogURL        string `gorm:"column:log_url"`
	TargetURL     string `gorm:"column:target_url"`
	Evidence      string `gorm:"column:evidence"`
	DiffFilesJSON string `gorm:"column:diff_files_json"`
	DiffFileCount int    `gorm:"column:diff_file_count"`
}

func (failureRecord) TableName() string { return "failures" }

func canonicalCheckRun(row checkRunRow) checkRunRow {
	row.Started = utcTimePtr(row.Started)
	row.Completed = utcTimePtr(row.Completed)
	return row
}

func (s *store) runByGitHubAttempt(db *gorm.DB, githubRunID int64, attempt int) (runRow, bool, error) {
	var row runRow
	err := s.handle(db).Table("runs").
		Where("github_run_id = ? AND run_attempt = ?", githubRunID, attempt).
		Take(&row).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return runRow{}, false, nil
	}
	if err != nil {
		return runRow{}, false, err
	}
	return canonicalRun(row), true, nil
}

func (s *store) runByID(db *gorm.DB, id int64) (runRow, bool, error) {
	var row runRow
	err := s.handle(db).Table("runs").Where("id = ?", id).Take(&row).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return runRow{}, false, nil
	}
	if err != nil {
		return runRow{}, false, err
	}
	return canonicalRun(row), true, nil
}

func (s *store) segmentHadCheckRequest(tx *gorm.DB, seg segmentRow) (bool, error) {
	if seg.CheckPR != nil {
		return true, nil
	}
	if seg.Ended == nil {
		return false, nil
	}
	ended := seg.Ended.UTC()
	var rows []actionRow
	if err := s.handle(tx).Table("actions").
		Where("repo = ? AND target = ? AND kind = ? AND created >= ?", seg.Repo, seg.Target, actionKindCloseCheckRequest, ended).
		Order("id ASC").
		Find(&rows).Error; err != nil {
		return false, err
	}
	for _, row := range rows {
		var intent struct {
			SegmentID int64 `json:"segment_id"`
		}
		if err := json.Unmarshal([]byte(row.Intent), &intent); err != nil || intent.SegmentID != seg.ID {
			continue
		}
		if !utcTime(row.Created).Before(ended) {
			return true, nil
		}
	}
	return false, nil
}

func (s *store) pendingCancelRunActionsForSegment(tx *gorm.DB, repo, target string, segmentID int64) (map[int64]bool, error) {
	var rows []actionRow
	if err := s.handle(tx).Table("actions").
		Where("repo = ? AND target = ? AND kind = ? AND status = ?", repo, target, actionKindCancelRun, string(actionPending)).
		Order("id ASC").
		Find(&rows).Error; err != nil {
		return nil, err
	}
	out := make(map[int64]bool)
	for _, row := range rows {
		var intent struct {
			RunID     int64 `json:"run_id"`
			SegmentID int64 `json:"segment_id"`
		}
		if err := json.Unmarshal([]byte(row.Intent), &intent); err != nil || intent.RunID <= 0 {
			continue
		}
		if intent.SegmentID == segmentID {
			out[intent.RunID] = true
		}
	}
	return out, nil
}

func (s *store) hasNewerSegmentWithBranchHead(tx *gorm.DB, repo string, id int64, branch, head string) (bool, error) {
	var count int64
	if err := s.handle(tx).Table("segments").
		Where("repo = ? AND id > ? AND branch = ? AND head = ?", repo, id, branch, head).
		Count(&count).Error; err != nil {
		return false, err
	}
	return count > 0, nil
}

func (s *store) finishRun(tx *gorm.DB, id int64, ended time.Time, verdict, conclusion string) (bool, error) {
	if id <= 0 {
		return false, fmt.Errorf("finish run %d: invalid id", id)
	}
	res := s.handle(tx).Table("runs").
		Where("id = ? AND ended IS NULL", id).
		Updates(map[string]any{
			"ended":      ended.UTC(),
			"verdict":    verdict,
			"conclusion": conclusion,
		})
	if res.Error != nil {
		return false, res.Error
	}
	return res.RowsAffected > 0, nil
}

func (s *store) updateRun(db *gorm.DB, row runRow) error {
	row = canonicalRun(row)
	updates := map[string]any{
		"github_run_id": row.GitHubRunID,
		"run_attempt":   row.RunAttempt,
		"url":           row.URL,
		"started":       timeValue(row.Started),
		"ended":         timeValue(row.Ended),
		"verdict":       row.Verdict,
		"demand_json":   row.DemandJSON,
		"conclusion":    row.Conclusion,
		"failed_jobs":   row.FailedJobs,
		"failed_tests":  row.FailedTests,
	}
	res := s.handle(db).Table("runs").Where("id = ?", row.ID).Updates(updates)
	if res.Error != nil {
		return res.Error
	}
	if res.RowsAffected == 0 {
		return fmt.Errorf("update run %d: %w", row.ID, gorm.ErrRecordNotFound)
	}
	return nil
}

func (s *store) checkRunByRunAndID(db *gorm.DB, runID, checkRunID int64) (checkRunRow, bool, error) {
	var row checkRunRow
	err := s.handle(db).Table("check_runs").
		Where("run_id = ? AND check_run_id = ?", runID, checkRunID).
		Take(&row).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return checkRunRow{}, false, nil
	}
	if err != nil {
		return checkRunRow{}, false, err
	}
	return canonicalCheckRun(row), true, nil
}

func (s *store) checkRunByID(db *gorm.DB, checkRunID int64) (checkRunRow, bool, error) {
	var row checkRunRow
	err := s.handle(db).Table("check_runs").
		Where("check_run_id = ?", checkRunID).
		Take(&row).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return checkRunRow{}, false, nil
	}
	if err != nil {
		return checkRunRow{}, false, err
	}
	return canonicalCheckRun(row), true, nil
}

func (s *store) upsertCheckRun(db *gorm.DB, row *checkRunRow) (checkRunRow, bool, error) {
	if row == nil {
		return checkRunRow{}, false, errors.New("upsert check run: nil row")
	}
	next := canonicalCheckRun(*row)
	existing, found, err := s.checkRunByID(db, next.CheckRunID)
	if err != nil {
		return checkRunRow{}, false, err
	}
	if !found {
		if err := s.insertCheckRun(db, &next); err != nil {
			return checkRunRow{}, false, err
		}
		return next, false, nil
	}
	if existing.Completed != nil && next.Completed == nil {
		return existing, true, nil
	}
	next.ID = existing.ID
	if next.RunID == nil && existing.RunID != nil {
		next.RunID = existing.RunID
	}
	if next.SegmentID == 0 {
		next.SegmentID = existing.SegmentID
	}
	if err := s.updateCheckRun(db, next); err != nil {
		return checkRunRow{}, false, err
	}
	return next, true, nil
}

func (s *store) insertCheckRun(db *gorm.DB, row *checkRunRow) error {
	if row == nil {
		return errors.New("insert check run: nil row")
	}
	*row = canonicalCheckRun(*row)
	return s.handle(db).Table("check_runs").Create(row).Error
}

func (s *store) updateCheckRun(db *gorm.DB, row checkRunRow) error {
	row = canonicalCheckRun(row)
	updates := map[string]any{
		"name":       row.Name,
		"app_id":     row.AppID,
		"conclusion": row.Conclusion,
		"state":      row.State,
		"started":    timeValue(row.Started),
		"completed":  timeValue(row.Completed),
	}
	if row.RunID != nil {
		updates["run_id"] = *row.RunID
	}
	if row.SegmentID > 0 {
		updates["segment_id"] = row.SegmentID
	}
	query := s.handle(db).Table("check_runs").Where("id = ?", row.ID)
	if row.Completed == nil {
		query = query.Where("completed IS NULL")
	}
	res := query.Updates(updates)
	if res.Error != nil {
		return res.Error
	}
	if res.RowsAffected == 0 {
		return fmt.Errorf("update check run %d: %w", row.ID, gorm.ErrRecordNotFound)
	}
	return nil
}

func (s *store) completeCheckRun(db *gorm.DB, id int64, state, conclusion string, started, completed *time.Time) error {
	updates := map[string]any{
		"state":      state,
		"conclusion": conclusion,
		"started":    timeValue(started),
		"completed":  timeValue(completed),
	}
	return s.handle(db).Table("check_runs").Where("id = ? AND completed IS NULL", id).Updates(updates).Error
}

func (s *store) checkRunsForRun(db *gorm.DB, runID int64) ([]checkRunRow, error) {
	var rows []checkRunRow
	if err := s.handle(db).Table("check_runs").
		Where("run_id = ?", runID).
		Order("id ASC").
		Find(&rows).Error; err != nil {
		return nil, err
	}
	if rows == nil {
		rows = []checkRunRow{}
	}
	for i := range rows {
		rows[i] = canonicalCheckRun(rows[i])
	}
	return rows, nil
}

func (s *store) deleteFailuresForSegment(db *gorm.DB, segmentID int64) error {
	return s.handle(db).Table("failures").Where("segment_id = ?", segmentID).Delete(&failureRecord{}).Error
}

func (s *store) insertFailure(db *gorm.DB, segmentID int64, row failureRow, diffFilesJSON string, diffFileCount int) error {
	record := failureRecord{
		SegmentID:     segmentID,
		RunID:         row.RunID,
		Source:        row.Source,
		CheckName:     row.CheckName,
		AppID:         row.AppID,
		Context:       row.Context,
		Test:          row.Test,
		Job:           row.Job,
		Conclusion:    row.Conclusion,
		State:         row.State,
		LogURL:        row.LogURL,
		TargetURL:     row.TargetURL,
		Evidence:      row.Evidence,
		DiffFilesJSON: diffFilesJSON,
		DiffFileCount: diffFileCount,
	}
	return s.handle(db).Table("failures").Create(&record).Error
}

func (s *store) failuresForSegment(db *gorm.DB, segmentID int64) ([]failureRecord, error) {
	var rows []failureRecord
	if err := s.handle(db).Table("failures").
		Where("segment_id = ?", segmentID).
		Order("id ASC").
		Find(&rows).Error; err != nil {
		return nil, err
	}
	if rows == nil {
		rows = []failureRecord{}
	}
	return rows, nil
}

func (s *store) updateSegmentCheckPR(db *gorm.DB, segmentID int64, number int) error {
	res := s.handle(db).Table("segments").
		Where("id = ?", segmentID).
		UpdateColumn("check_pr", number)
	if res.Error != nil {
		return res.Error
	}
	if res.RowsAffected == 0 {
		return fmt.Errorf("update segment %d check_pr: %w", segmentID, gorm.ErrRecordNotFound)
	}
	return nil
}
