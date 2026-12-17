package train

import (
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"gorm.io/gorm"
)

const (
	storeEventSchemaVersion = 1
	storeMaxEventBytes      = 256 * 1024
)

// EventDraft is an event to append. Payload's JSON fields are flattened into
// the stored event and schema_version is always set to 1.
type EventDraft struct {
	// Type is the event type; it must be non-empty.
	Type string
	// At is when the event occurred.
	At time.Time
	// Payload is a struct or map flattened into the event; nil stores only schema_version.
	Payload any
}

type store struct {
	db *gorm.DB
}

func newStore(db *gorm.DB) *store {
	return &store{db: db}
}

func (s *store) handle(db *gorm.DB) *gorm.DB {
	if db != nil {
		return db
	}
	return s.db
}

func utcTime(t time.Time) time.Time {
	return t.UTC()
}

func utcTimePtr(t *time.Time) *time.Time {
	if t == nil {
		return nil
	}
	u := t.UTC()
	return &u
}

func timeValue(t *time.Time) any {
	if t == nil {
		return nil
	}
	return t.UTC()
}

func intValue(v *int) any {
	if v == nil {
		return nil
	}
	return int64(*v)
}

func int64Value(v *int64) any {
	if v == nil {
		return nil
	}
	return *v
}

func canonicalTarget(row targetRow) targetRow {
	row.ObservedAt = utcTimePtr(row.ObservedAt)
	row.InvalidAt = utcTimePtr(row.InvalidAt)
	row.BrokenAt = utcTimePtr(row.BrokenAt)
	row.PausedSince = utcTimePtr(row.PausedSince)
	row.Updated = utcTime(row.Updated)
	return row
}

func canonicalSegment(row segmentRow) segmentRow {
	row.AcceptedAt = utcTime(row.AcceptedAt)
	row.Ended = utcTimePtr(row.Ended)
	row.FailedAt = utcTimePtr(row.FailedAt)
	return row
}

func canonicalRun(row runRow) runRow {
	row.Started = utcTimePtr(row.Started)
	row.Ended = utcTimePtr(row.Ended)
	return row
}

func canonicalEvent(row eventRow) eventRow {
	row.At = utcTime(row.At)
	return row
}

func (s *store) targetByKey(db *gorm.DB, repo, target string) (targetRow, bool, error) {
	var row targetRow
	err := s.handle(db).Table("targets").
		Where("repo = ? AND target = ?", repo, target).
		Take(&row).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return targetRow{}, false, nil
	}
	if err != nil {
		return targetRow{}, false, err
	}
	return canonicalTarget(row), true, nil
}

func (s *store) createTarget(db *gorm.DB, row targetRow) error {
	row = canonicalTarget(row)
	return s.handle(db).Table("targets").Create(&row).Error
}

func (s *store) updateTarget(db *gorm.DB, row targetRow) error {
	row = canonicalTarget(row)
	updates := map[string]any{
		"target_head":        row.TargetHead,
		"next_base":          row.NextBase,
		"last_landed_head":   row.LastLandedHead,
		"last_cursor":        gorm.Expr("MAX(last_cursor, ?)", row.LastCursor),
		"observed_at":        timeValue(row.ObservedAt),
		"invalid_at":         timeValue(row.InvalidAt),
		"broken_at":          timeValue(row.BrokenAt),
		"broken_head":        row.BrokenHead,
		"broken_detail":      row.BrokenDetail,
		"broken_last_passed": row.BrokenLastPassed,
		"fix_segment_id":     int64Value(row.FixSegmentID),
		"paused":             row.Paused,
		"paused_since":       timeValue(row.PausedSince),
		"paused_reason":      row.PausedReason,
		"updated":            row.Updated,
	}
	res := s.handle(db).Table("targets").
		Where("repo = ? AND target = ?", row.Repo, row.Target).
		Updates(updates)
	if res.Error != nil {
		return res.Error
	}
	if res.RowsAffected == 0 {
		return fmt.Errorf("update target %s/%s: %w", row.Repo, row.Target, gorm.ErrRecordNotFound)
	}
	return nil
}

func (s *store) updateTargetColumns(db *gorm.DB, repo, target string, updates map[string]any) error {
	if len(updates) == 0 {
		return nil
	}
	res := s.handle(db).Table("targets").
		Where("repo = ? AND target = ?", repo, target).
		Updates(updates)
	if res.Error != nil {
		return res.Error
	}
	if res.RowsAffected == 0 {
		return fmt.Errorf("update target %s/%s: %w", repo, target, gorm.ErrRecordNotFound)
	}
	return nil
}

func (s *store) listTargets(db *gorm.DB) ([]targetRow, error) {
	var rows []targetRow
	if err := s.handle(db).Table("targets").Order("repo ASC, target ASC").Find(&rows).Error; err != nil {
		return nil, err
	}
	if rows == nil {
		rows = []targetRow{}
	}
	for i := range rows {
		rows[i] = canonicalTarget(rows[i])
	}
	return rows, nil
}

func (s *store) openSegments(db *gorm.DB, repo, target string) ([]segmentRow, error) {
	var rows []segmentRow
	err := s.handle(db).Table("segments").
		Where("repo = ? AND target = ? AND ended IS NULL", repo, target).
		Order("id ASC").
		Find(&rows).Error
	if err != nil {
		return nil, err
	}
	if rows == nil {
		rows = []segmentRow{}
	}
	for i := range rows {
		rows[i] = canonicalSegment(rows[i])
	}
	return rows, nil
}

func (s *store) segmentByID(db *gorm.DB, id int64) (segmentRow, bool, error) {
	var row segmentRow
	err := s.handle(db).Table("segments").Where("id = ?", id).Take(&row).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return segmentRow{}, false, nil
	}
	if err != nil {
		return segmentRow{}, false, err
	}
	return canonicalSegment(row), true, nil
}

func (s *store) insertSegment(db *gorm.DB, row *segmentRow) error {
	if row == nil {
		return errors.New("insert segment: nil row")
	}
	*row = canonicalSegment(*row)
	return s.handle(db).Table("segments").Create(row).Error
}

func (s *store) updateSegment(db *gorm.DB, row segmentRow) error {
	row = canonicalSegment(row)
	updates := map[string]any{
		"repo":             row.Repo,
		"target":           row.Target,
		"branch":           row.Branch,
		"kind":             row.Kind,
		"base":             row.Base,
		"head":             row.Head,
		"tag":              row.Tag,
		"requested_by":     row.RequestedBy,
		"state":            row.State,
		"check_pr":         intValue(row.CheckPR),
		"accepted_at":      row.AcceptedAt,
		"ended":            timeValue(row.Ended),
		"why":              row.Why,
		"accepted_failure": row.AcceptedFailure,
		"accept_reason":    row.AcceptReason,
		"failed_at":        timeValue(row.FailedAt),
		"diff_files":       row.DiffFiles,
		"check_wait_count": row.CheckWaitCount,
		"check_wait_names": row.CheckWaitNames,
	}
	res := s.handle(db).Table("segments").Where("id = ?", row.ID).Updates(updates)
	if res.Error != nil {
		return res.Error
	}
	if res.RowsAffected == 0 {
		return fmt.Errorf("update segment %d: %w", row.ID, gorm.ErrRecordNotFound)
	}
	return nil
}

func (s *store) insertRun(db *gorm.DB, row *runRow) error {
	if row == nil {
		return errors.New("insert run: nil row")
	}
	*row = canonicalRun(*row)
	return s.handle(db).Table("runs").Create(row).Error
}

func (s *store) runsForSegment(db *gorm.DB, segmentID int64) ([]runRow, error) {
	var rows []runRow
	err := s.handle(db).Table("runs").
		Where("segment_id = ?", segmentID).
		Order("id ASC").
		Find(&rows).Error
	if err != nil {
		return nil, err
	}
	if rows == nil {
		rows = []runRow{}
	}
	for i := range rows {
		rows[i] = canonicalRun(rows[i])
	}
	return rows, nil
}

func (s *store) insertAction(db *gorm.DB, row actionRow) (int64, error) {
	row.Created = utcTime(row.Created)
	row.Finished = utcTimePtr(row.Finished)
	if err := s.handle(db).Table("actions").Create(&row).Error; err != nil {
		return 0, err
	}
	return row.ID, nil
}

func eventPayloadJSON(payload any) ([]byte, error) {
	if payload == nil {
		return json.Marshal(map[string]json.RawMessage{
			"schema_version": json.RawMessage("1"),
		})
	}
	raw, err := json.Marshal(payload)
	if err != nil {
		return nil, fmt.Errorf("encode payload: %w", err)
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(raw, &fields); err != nil {
		return nil, fmt.Errorf("payload must be a JSON object: %w", err)
	}
	if fields == nil {
		fields = make(map[string]json.RawMessage)
	}
	fields["schema_version"] = json.RawMessage("1")
	return json.Marshal(fields)
}

func rawJSONValue(v any) json.RawMessage {
	raw, err := json.Marshal(v)
	if err != nil {
		return json.RawMessage("null")
	}
	return raw
}

func eventFromRow(row eventRow) (Event, []byte, error) {
	row = canonicalEvent(row)
	fields := make(map[string]json.RawMessage)
	if row.Payload != "" {
		if err := json.Unmarshal([]byte(row.Payload), &fields); err != nil {
			return Event{}, nil, fmt.Errorf("decode event %d payload: %w", row.ID, err)
		}
	}
	if fields == nil {
		fields = make(map[string]json.RawMessage)
	}
	if _, ok := fields["schema_version"]; !ok {
		fields["schema_version"] = rawJSONValue(storeEventSchemaVersion)
	}
	wire := make(map[string]json.RawMessage, len(fields)+4)
	for key, value := range fields {
		wire[key] = value
	}
	wire["id"] = rawJSONValue(row.ID)
	wire["type"] = rawJSONValue(row.Type)
	wire["at"] = rawJSONValue(row.At)
	wire["target"] = rawJSONValue(row.Target)
	raw, err := json.Marshal(wire)
	if err != nil {
		return Event{}, nil, fmt.Errorf("encode event %d: %w", row.ID, err)
	}
	var event Event
	if err := json.Unmarshal(raw, &event); err != nil {
		return Event{}, nil, fmt.Errorf("decode event %d: %w", row.ID, err)
	}
	return event, raw, nil
}

func (s *store) appendEvents(db *gorm.DB, repo, target string, drafts []EventDraft) ([]Event, int64, error) {
	handle := s.handle(db)
	if len(drafts) == 0 {
		row, ok, err := s.targetByKey(handle, repo, target)
		if err != nil {
			return nil, 0, err
		}
		if !ok {
			return []Event{}, 0, nil
		}
		return []Event{}, row.LastCursor, nil
	}

	events := make([]Event, 0, len(drafts))
	var cursor int64
	err := handle.Transaction(func(tx *gorm.DB) error {
		row, ok, err := s.targetByKey(tx, repo, target)
		if err != nil {
			return err
		}
		if !ok {
			return fmt.Errorf("append events for target %s/%s: %w", repo, target, gorm.ErrRecordNotFound)
		}
		cursor = row.LastCursor
		for _, draft := range drafts {
			if draft.Type == "" {
				return errors.New("append events: event type is required")
			}
			payload, err := eventPayloadJSON(draft.Payload)
			if err != nil {
				return fmt.Errorf("append event %q: %w", draft.Type, err)
			}
			if len(payload) > storeMaxEventBytes {
				return fmt.Errorf("append event %q: event exceeds %d bytes", draft.Type, storeMaxEventBytes)
			}
			record := eventRow{
				Repo:    repo,
				Target:  target,
				At:      utcTime(draft.At),
				Type:    draft.Type,
				Payload: string(payload),
			}
			if err := tx.Table("events").Create(&record).Error; err != nil {
				return err
			}
			event, wire, err := eventFromRow(record)
			if err != nil {
				return err
			}
			if len(wire) > storeMaxEventBytes {
				return fmt.Errorf("append event %q: event exceeds %d bytes", draft.Type, storeMaxEventBytes)
			}
			encoded, err := json.Marshal(event)
			if err != nil {
				return fmt.Errorf("encode event %d: %w", record.ID, err)
			}
			if len(encoded) > storeMaxEventBytes {
				return fmt.Errorf("append event %q: event exceeds %d bytes", draft.Type, storeMaxEventBytes)
			}
			events = append(events, event)
			if record.ID > cursor {
				cursor = record.ID
			}
		}
		if cursor > row.LastCursor {
			res := tx.Table("targets").
				Where("repo = ? AND target = ?", repo, target).
				UpdateColumn("last_cursor", gorm.Expr("MAX(last_cursor, ?)", cursor))
			if res.Error != nil {
				return res.Error
			}
			if res.RowsAffected == 0 {
				return fmt.Errorf("update cursor for target %s/%s: %w", repo, target, gorm.ErrRecordNotFound)
			}
		}
		return nil
	})
	if err != nil {
		return nil, 0, err
	}
	return events, cursor, nil
}

func (s *store) deleteEventsThrough(db *gorm.DB, repo, target string, maxID int64) error {
	return s.handle(db).Transaction(func(tx *gorm.DB) error {
		var maximum sql.NullInt64
		if err := tx.Table("events").
			Select("MAX(id)").
			Where("repo = ? AND target = ? AND id <= ?", repo, target, maxID).
			Row().Scan(&maximum); err != nil {
			return err
		}
		if !maximum.Valid {
			return nil
		}
		if err := tx.Table("events").
			Where("repo = ? AND target = ? AND id <= ?", repo, target, maxID).
			Delete(&eventRow{}).Error; err != nil {
			return err
		}
		return recordCleanedEvents(tx, repo, target, maximum.Int64)
	})
}

func (s *store) deleteEventsForTarget(db *gorm.DB, repo, target string) error {
	return s.handle(db).Transaction(func(tx *gorm.DB) error {
		var maximum sql.NullInt64
		if err := tx.Table("events").
			Select("MAX(id)").
			Where("repo = ? AND target = ?", repo, target).
			Row().Scan(&maximum); err != nil {
			return err
		}
		if !maximum.Valid {
			return nil
		}
		if err := tx.Table("events").
			Where("repo = ? AND target = ?", repo, target).
			Delete(&eventRow{}).Error; err != nil {
			return err
		}
		return recordCleanedEvents(tx, repo, target, maximum.Int64)
	})
}

func recordCleanedEvents(tx *gorm.DB, repo, target string, maxDeletedID int64) error {
	return tx.Table("targets").
		Where("repo = ? AND target = ?", repo, target).
		UpdateColumn("cleaned_event_id", gorm.Expr("MAX(cleaned_event_id, ?)", maxDeletedID)).Error
}

func (s *store) eventsAfter(db *gorm.DB, repo, target string, after, until int64, limit int) ([]Event, error) {
	query := s.handle(db).Table("events").
		Where("repo = ? AND target = ? AND id > ?", repo, target, after)
	if until > 0 {
		query = query.Where("id <= ?", until)
	}
	query = query.Order("id ASC")
	if limit > 0 {
		query = query.Limit(limit)
	}
	var rows []eventRow
	if err := query.Find(&rows).Error; err != nil {
		return nil, err
	}
	events := make([]Event, 0, len(rows))
	for _, row := range rows {
		event, _, err := eventFromRow(row)
		if err != nil {
			return nil, err
		}
		events = append(events, event)
	}
	return events, nil
}

func (s *store) eventBounds(db *gorm.DB, repo, target string) (oldestSupported, latest int64, err error) {
	row, ok, err := s.targetByKey(s.handle(db), repo, target)
	if err != nil {
		return 0, 0, err
	}
	if !ok {
		return 0, 0, nil
	}
	return row.CleanedEventID, row.LastCursor, nil
}
