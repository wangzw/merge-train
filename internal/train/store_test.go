package train

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"gorm.io/gorm"
	"gorm.io/gorm/logger"

	"github.com/vislake/speed/pkg/db/sqlite"
)

var storeTestBaseTime = time.Date(2026, 12, 14, 9, 0, 0, 0, time.UTC)

func newStoreTestDB(t *testing.T) *gorm.DB {
	t.Helper()
	dsn := filepath.Join(t.TempDir(), "train.db") + "?_pragma=foreign_keys(1)&_pragma=busy_timeout(5000)"
	runSpeedMigrations(t, dsn)
	handle, err := gorm.Open(sqlite.Dialector(dsn), &gorm.Config{Logger: logger.Discard})
	if err != nil {
		t.Fatalf("opening the test SQLite database: %v", err)
	}
	pool, err := handle.DB()
	if err != nil {
		t.Fatalf("reaching the test connection pool: %v", err)
	}
	t.Cleanup(func() {
		if err := pool.Close(); err != nil {
			t.Errorf("closing the test connection pool: %v", err)
		}
	})
	return handle
}

func newWALStoreTestDB(t *testing.T) *gorm.DB {
	t.Helper()
	dsn := filepath.Join(t.TempDir(), "train-wal.db") + "?_pragma=foreign_keys(1)&_pragma=busy_timeout(5000)&_pragma=journal_mode(WAL)"
	runSpeedMigrations(t, dsn)
	handle, err := gorm.Open(sqlite.Dialector(dsn), &gorm.Config{Logger: logger.Discard})
	if err != nil {
		t.Fatalf("opening the test WAL SQLite database: %v", err)
	}
	pool, err := handle.DB()
	if err != nil {
		t.Fatalf("reaching the test WAL connection pool: %v", err)
	}
	t.Cleanup(func() {
		if err := pool.Close(); err != nil {
			t.Errorf("closing the test WAL connection pool: %v", err)
		}
	})
	var mode string
	if err := handle.Raw("PRAGMA journal_mode").Scan(&mode).Error; err != nil {
		t.Fatalf("reading test database journal_mode: %v", err)
	}
	if !strings.EqualFold(mode, "wal") {
		t.Fatalf("test database journal_mode = %q, want wal", mode)
	}
	return handle
}

func storeTestCreateRun(db *gorm.DB, row *runRow) error {
	return db.Create(row).Error
}

func storeTestCreateCheckRun(db *gorm.DB, row *storeTestCheckRun) error {
	return db.Create(row).Error
}

func storeTestCreateFailure(db *gorm.DB, row *storeTestFailure) error {
	return db.Create(row).Error
}

func storeTestDeleteSegment(db *gorm.DB, id int64) error {
	return db.Where("id = ?", id).Delete(&segmentRow{}).Error
}

func storeTestDeleteRun(db *gorm.DB, id int64) error {
	return db.Where("id = ?", id).Delete(&runRow{}).Error
}

func storeTestRequireMultiConnectionPool(t *testing.T, db *gorm.DB) {
	t.Helper()
	pool, err := db.DB()
	if err != nil {
		t.Fatalf("reaching the test connection pool: %v", err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), testHangTimeout)
	defer cancel()
	first, err := pool.Conn(ctx)
	if err != nil {
		t.Fatalf("taking the first pooled connection: %v", err)
	}
	defer func() { _ = first.Close() }()
	second, err := pool.Conn(ctx)
	if err != nil {
		t.Fatalf("taking a second simultaneous pooled connection: %v", err)
	}
	defer func() { _ = second.Close() }()
	if first == second {
		t.Error("the pool handed out the same connection twice, want two distinct connections")
	}
}

// TestStoreRunRowModelFailedColumns checks that runRow maps failed_jobs and failed_tests columns and drops legacy JSON field names.
func TestStoreRunRowModelFailedColumns(t *testing.T) {
	typ := reflect.TypeOf(runRow{})
	wants := []struct {
		field  string
		column string
	}{
		{field: "FailedJobs", column: "failed_jobs"},
		{field: "FailedTests", column: "failed_tests"},
	}
	for _, want := range wants {
		field, ok := typ.FieldByName(want.field)
		if !ok {
			t.Errorf("runRow has no %s field", want.field)
			continue
		}
		if got := field.Tag.Get("gorm"); got != "column:"+want.column {
			t.Errorf("runRow.%s column tag = %q, want %q", want.field, got, "column:"+want.column)
		}
	}
	for _, legacy := range []string{"FailedJobsJSON", "FailedTestsJSON"} {
		if _, ok := typ.FieldByName(legacy); ok {
			t.Errorf("runRow still has the legacy field %s", legacy)
		}
	}
}

func storeTestTargetRow(repo, target string) targetRow {
	return targetRow{
		Repo:           repo,
		Target:         target,
		TargetHead:     "1111111111111111111111111111111111111111",
		NextBase:       "1111111111111111111111111111111111111111",
		LastLandedHead: "1111111111111111111111111111111111111111",
		Updated:        storeTestBaseTime,
	}
}

func storeTestSeedTarget(t *testing.T, db *gorm.DB, st *store, repo, target string) targetRow {
	t.Helper()
	row := storeTestTargetRow(repo, target)
	if err := st.createTarget(db, row); err != nil {
		t.Fatalf("creating target %s/%s: %v", repo, target, err)
	}
	return row
}

func storeTestSegmentRow(repo, target, branch string) segmentRow {
	return segmentRow{
		Repo:        repo,
		Target:      target,
		Branch:      branch,
		Kind:        "segment",
		Base:        "base",
		Head:        "head",
		RequestedBy: "tester",
		State:       "accepted",
		AcceptedAt:  storeTestBaseTime,
	}
}

func storeTestEventJSON(t *testing.T, event Event) map[string]any {
	t.Helper()
	raw, err := json.Marshal(event)
	if err != nil {
		t.Fatalf("encoding event: %v", err)
	}
	var fields map[string]any
	if err := json.Unmarshal(raw, &fields); err != nil {
		t.Fatalf("decoding encoded event %s: %v", raw, err)
	}
	return fields
}

func storeTestEventIDs(t *testing.T, events []Event) []int64 {
	t.Helper()
	ids := make([]int64, 0, len(events))
	for _, event := range events {
		fields := storeTestEventJSON(t, event)
		id, ok := fields["id"].(float64)
		if !ok {
			t.Fatalf("event has no numeric id: %v", fields)
		}
		ids = append(ids, int64(id))
	}
	return ids
}

func storeTestAppend(t *testing.T, db *gorm.DB, st *store, repo, target string, drafts ...EventDraft) ([]Event, int64) {
	t.Helper()
	events, cursor, err := st.appendEvents(db, repo, target, drafts)
	if err != nil {
		t.Fatalf("appending %d events to %s/%s: %v", len(drafts), repo, target, err)
	}
	return events, cursor
}

type storeTestCheckRun struct {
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

func (storeTestCheckRun) TableName() string { return "check_runs" }

type storeTestFailure struct {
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

func (storeTestFailure) TableName() string { return "failures" }

// TestStoreTargets checks target create, lookup, update and list behavior.
func TestStoreTargets(t *testing.T) {
	db := newStoreTestDB(t)
	st := newStore(db)
	zone := time.FixedZone("UTC+8", 8*3600)
	observed := time.Date(2026, 12, 14, 17, 42, 0, 123456789, zone)
	invalid := observed.Add(time.Minute)
	brokenAt := observed.Add(2 * time.Minute)
	pausedSince := observed.Add(3 * time.Minute)
	fixID := int64(41)

	row := targetRow{
		Repo:             "acme/app",
		Target:           "main",
		TargetHead:       "head-1",
		NextBase:         "base-1",
		LastLandedHead:   "landed-1",
		LastCursor:       0,
		ObservedAt:       &observed,
		InvalidAt:        &invalid,
		BrokenAt:         &brokenAt,
		BrokenHead:       "broken-head",
		BrokenDetail:     `{"failing":["unit"]}`,
		BrokenLastPassed: "last-passed",
		FixSegmentID:     &fixID,
		Paused:           true,
		PausedSince:      &pausedSince,
		PausedReason:     "maintenance",
		Updated:          observed.Add(4 * time.Minute),
	}
	if err := st.createTarget(db, row); err != nil {
		t.Fatalf("createTarget: %v", err)
	}
	if err := st.createTarget(db, row); err == nil {
		t.Fatal("creating the same target twice succeeded, want a unique constraint error")
	}

	got, ok, err := st.targetByKey(db, "acme/app", "main")
	if err != nil {
		t.Fatalf("targetByKey: %v", err)
	}
	if !ok {
		t.Fatal("targetByKey did not find the target")
	}
	if got.TargetHead != row.TargetHead || got.NextBase != row.NextBase || got.LastLandedHead != row.LastLandedHead {
		t.Errorf("target heads = %+v, want %+v", got, row)
	}
	if got.BrokenHead != row.BrokenHead || got.BrokenDetail != row.BrokenDetail || got.BrokenLastPassed != row.BrokenLastPassed {
		t.Errorf("broken fields = %+v, want %+v", got, row)
	}
	if got.FixSegmentID == nil || *got.FixSegmentID != fixID || !got.Paused || got.PausedReason != row.PausedReason {
		t.Errorf("fix/paused fields = %+v, want %+v", got, row)
	}
	for name, pair := range map[string][2]*time.Time{
		"observed_at":  {got.ObservedAt, row.ObservedAt},
		"invalid_at":   {got.InvalidAt, row.InvalidAt},
		"broken_at":    {got.BrokenAt, row.BrokenAt},
		"paused_since": {got.PausedSince, row.PausedSince},
	} {
		if pair[0] == nil || pair[1] == nil {
			t.Errorf("%s = %v, want %v", name, pair[0], pair[1])
			continue
		}
		if !pair[0].Equal(*pair[1]) {
			t.Errorf("%s = %v, want %v", name, pair[0], *pair[1])
		}
		if pair[0].Location() != time.UTC {
			t.Errorf("%s location = %v, want UTC", name, pair[0].Location())
		}
	}
	if !got.Updated.Equal(row.Updated) || got.Updated.Location() != time.UTC {
		t.Errorf("updated = %v, want %v in UTC", got.Updated, row.Updated)
	}

	if _, ok, err := st.targetByKey(db, "acme/app", "missing"); err != nil || ok {
		t.Fatalf("targetByKey(missing) = _, ok=%v, err=%v, want false, nil", ok, err)
	}

	other := storeTestTargetRow("beta/repo", "main")
	if err := st.createTarget(db, other); err != nil {
		t.Fatalf("createTarget beta: %v", err)
	}
	integ := storeTestTargetRow("acme/app", "integ/release-1")
	if err := st.createTarget(db, integ); err != nil {
		t.Fatalf("createTarget integ: %v", err)
	}
	targets, err := st.listTargets(db)
	if err != nil {
		t.Fatalf("listTargets: %v", err)
	}
	var keys []string
	for _, target := range targets {
		keys = append(keys, target.Repo+"/"+target.Target)
	}
	wantKeys := []string{"acme/app/integ/release-1", "acme/app/main", "beta/repo/main"}
	if !reflect.DeepEqual(keys, wantKeys) {
		t.Errorf("listTargets keys = %v, want %v", keys, wantKeys)
	}

	got.ObservedAt = nil
	got.InvalidAt = nil
	got.BrokenAt = nil
	got.FixSegmentID = nil
	got.Paused = false
	got.PausedSince = nil
	got.PausedReason = ""
	got.NextBase = "base-2"
	got.LastCursor = 7
	got.Updated = observed.Add(10 * time.Minute)
	if err := st.updateTarget(db, got); err != nil {
		t.Fatalf("updateTarget: %v", err)
	}
	updated, ok, err := st.targetByKey(db, "acme/app", "main")
	if err != nil || !ok {
		t.Fatalf("targetByKey after update: ok=%v err=%v", ok, err)
	}
	if updated.NextBase != "base-2" || updated.LastCursor != 7 {
		t.Errorf("updated next_base/last_cursor = %q/%d, want base-2/7", updated.NextBase, updated.LastCursor)
	}
	if updated.ObservedAt != nil || updated.InvalidAt != nil || updated.BrokenAt != nil || updated.PausedSince != nil || updated.FixSegmentID != nil {
		t.Errorf("nullable fields were not cleared: %+v", updated)
	}
	if updated.Paused || updated.PausedReason != "" {
		t.Errorf("paused not cleared: %+v", updated)
	}
	if !updated.Updated.Equal(observed.Add(10*time.Minute)) || updated.Updated.Location() != time.UTC {
		t.Errorf("updated = %v, want %v", updated.Updated, observed.Add(10*time.Minute))
	}
	if err := st.updateTarget(db, updated); err != nil {
		t.Errorf("updateTarget with unchanged values: %v", err)
	}

	stale := updated
	stale.LastCursor = 3
	stale.NextBase = "base-3"
	if err := st.updateTarget(db, stale); err != nil {
		t.Fatalf("updateTarget stale cursor: %v", err)
	}
	monotonic, _, err := st.targetByKey(db, "acme/app", "main")
	if err != nil {
		t.Fatalf("targetByKey monotonic: %v", err)
	}
	if monotonic.LastCursor != 7 {
		t.Errorf("last_cursor = %d after stale update, want 7 (must not move backwards)", monotonic.LastCursor)
	}
	if monotonic.NextBase != "base-3" {
		t.Errorf("next_base = %q, want base-3", monotonic.NextBase)
	}

	missing := storeTestTargetRow("acme/app", "missing")
	if err := st.updateTarget(db, missing); err == nil {
		t.Error("updating a missing target succeeded, want an error")
	}
}

// TestStoreUpdateTargetColumnsPreservesUnrelatedFields checks that partial target column updates do not clear unrelated fields.
func TestStoreUpdateTargetColumnsPreservesUnrelatedFields(t *testing.T) {
	db := newStoreTestDB(t)
	st := newStore(db)
	pausedSince := storeTestBaseTime
	brokenAt := storeTestBaseTime.Add(-time.Hour)
	fixID := int64(7)
	row := storeTestTargetRow("acme/app", "main")
	row.NextBase = "next-base"
	row.LastCursor = 5
	row.BrokenAt = &brokenAt
	row.BrokenHead = "broken-head"
	row.FixSegmentID = &fixID
	row.Paused = true
	row.PausedSince = &pausedSince
	row.PausedReason = "maintenance"
	if err := st.createTarget(db, row); err != nil {
		t.Fatalf("createTarget: %v", err)
	}

	invalidAt := storeTestBaseTime.Add(time.Minute)
	if err := st.updateTargetColumns(db, "acme/app", "main", map[string]any{
		"invalid_at": invalidAt,
		"updated":    invalidAt,
	}); err != nil {
		t.Fatalf("marking invalid by columns: %v", err)
	}
	got, ok, err := st.targetByKey(db, "acme/app", "main")
	if err != nil || !ok {
		t.Fatalf("loading target after column update: ok=%v err=%v", ok, err)
	}
	if got.InvalidAt == nil || !got.InvalidAt.Equal(invalidAt) || !got.Updated.Equal(invalidAt) {
		t.Errorf("invalid_at/updated = %v/%v, want %v", got.InvalidAt, got.Updated, invalidAt)
	}
	if !got.Paused || got.PausedReason != "maintenance" || got.PausedSince == nil || !got.PausedSince.Equal(pausedSince) {
		t.Errorf("pause fields clobbered: %+v", got)
	}
	if got.BrokenAt == nil || !got.BrokenAt.Equal(brokenAt) || got.BrokenHead != "broken-head" || got.FixSegmentID == nil || *got.FixSegmentID != fixID {
		t.Errorf("broken fields clobbered: %+v", got)
	}
	if got.NextBase != "next-base" || got.LastCursor != 5 || got.TargetHead != row.TargetHead || got.LastLandedHead != row.LastLandedHead {
		t.Errorf("unrelated columns clobbered: %+v", got)
	}

	observed := storeTestBaseTime.Add(2 * time.Minute)
	if err := st.updateTargetColumns(db, "acme/app", "main", map[string]any{
		"target_head":      "new-head",
		"next_base":        "new-head",
		"last_landed_head": "new-head",
		"observed_at":      observed,
		"invalid_at":       nil,
		"updated":          observed,
	}); err != nil {
		t.Fatalf("recovering by columns: %v", err)
	}
	recovered, ok, err := st.targetByKey(db, "acme/app", "main")
	if err != nil || !ok {
		t.Fatalf("loading recovered target: ok=%v err=%v", ok, err)
	}
	if recovered.InvalidAt != nil {
		t.Errorf("invalid_at = %v, want nil", recovered.InvalidAt)
	}
	if recovered.TargetHead != "new-head" || recovered.NextBase != "new-head" || recovered.LastLandedHead != "new-head" {
		t.Errorf("heads = %q/%q/%q, want new-head", recovered.TargetHead, recovered.NextBase, recovered.LastLandedHead)
	}
	if recovered.ObservedAt == nil || !recovered.ObservedAt.Equal(observed) {
		t.Errorf("observed_at = %v, want %v", recovered.ObservedAt, observed)
	}
	if !recovered.Paused || recovered.PausedReason != "maintenance" || recovered.PausedSince == nil {
		t.Errorf("pause fields clobbered on recovery: %+v", recovered)
	}
	if recovered.BrokenHead != "broken-head" || recovered.FixSegmentID == nil || *recovered.FixSegmentID != fixID {
		t.Errorf("broken fields clobbered on recovery: %+v", recovered)
	}

	if err := st.updateTargetColumns(db, "acme/app", "missing", map[string]any{"updated": observed}); err == nil {
		t.Error("updating a missing target by columns succeeded, want an error")
	}
}

// TestStoreSegmentsRunsAndActions checks segment insert and update, run listing and action insert behavior.
func TestStoreSegmentsRunsAndActions(t *testing.T) {
	db := newStoreTestDB(t)
	st := newStore(db)
	storeTestSeedTarget(t, db, st, "acme/app", "main")
	zone := time.FixedZone("UTC+8", 8*3600)
	accepted := time.Date(2026, 12, 14, 18, 0, 0, 0, zone)
	checkPR := 101
	endedAt := accepted.Add(time.Hour)

	first := storeTestSegmentRow("acme/app", "main", "train/main/1")
	first.Tag = "issue-1"
	first.CheckPR = &checkPR
	first.AcceptedAt = accepted
	first.DiffFiles = `["a.go"]`
	if err := st.insertSegment(db, &first); err != nil {
		t.Fatalf("insertSegment first: %v", err)
	}
	if first.ID == 0 {
		t.Fatal("insertSegment did not assign an id")
	}
	second := storeTestSegmentRow("acme/app", "main", "train/main/2")
	if err := st.insertSegment(db, &second); err != nil {
		t.Fatalf("insertSegment second: %v", err)
	}
	if second.ID <= first.ID {
		t.Errorf("segment ids = %d, %d, want increasing", first.ID, second.ID)
	}
	third := storeTestSegmentRow("acme/app", "main", "train/main/3")
	third.State = "landed"
	third.Ended = &endedAt
	if err := st.insertSegment(db, &third); err != nil {
		t.Fatalf("insertSegment third: %v", err)
	}

	open, err := st.openSegments(db, "acme/app", "main")
	if err != nil {
		t.Fatalf("openSegments: %v", err)
	}
	if len(open) != 2 || open[0].ID != first.ID || open[1].ID != second.ID {
		t.Fatalf("openSegments = %+v, want ids %d and %d", open, first.ID, second.ID)
	}
	if !open[0].AcceptedAt.Equal(accepted) || open[0].AcceptedAt.Location() != time.UTC {
		t.Errorf("accepted_at = %v, want %v in UTC", open[0].AcceptedAt, accepted)
	}
	if open[0].CheckPR == nil || *open[0].CheckPR != checkPR || open[0].DiffFiles != `["a.go"]` || open[0].Tag != "issue-1" {
		t.Errorf("segment fields = %+v, want check_pr %d, diff_files, tag", open[0], checkPR)
	}

	loaded, ok, err := st.segmentByID(db, first.ID)
	if err != nil || !ok {
		t.Fatalf("segmentByID(%d): ok=%v err=%v", first.ID, ok, err)
	}
	if loaded.ID != first.ID || loaded.Branch != first.Branch {
		t.Errorf("segmentByID = %+v, want id %d branch %q", loaded, first.ID, first.Branch)
	}
	if _, ok, err := st.segmentByID(db, 9999); err != nil || ok {
		t.Fatalf("segmentByID(missing): ok=%v err=%v, want false, nil", ok, err)
	}

	failedAt := accepted.Add(30 * time.Minute)
	newPR := 202
	loaded.State = "failed"
	loaded.CheckPR = &newPR
	loaded.Why = "retry later"
	loaded.AcceptedFailure = true
	loaded.AcceptReason = "known flaky"
	loaded.FailedAt = &failedAt
	loaded.DiffFiles = `["b.go","c.go"]`
	if err := st.updateSegment(db, loaded); err != nil {
		t.Fatalf("updateSegment: %v", err)
	}
	updated, _, err := st.segmentByID(db, first.ID)
	if err != nil {
		t.Fatalf("segmentByID after update: %v", err)
	}
	if updated.State != "failed" || updated.CheckPR == nil || *updated.CheckPR != newPR || !updated.AcceptedFailure || updated.AcceptReason != "known flaky" || updated.DiffFiles != `["b.go","c.go"]` {
		t.Errorf("updated segment = %+v", updated)
	}
	if updated.FailedAt == nil || !updated.FailedAt.Equal(failedAt) || updated.FailedAt.Location() != time.UTC {
		t.Errorf("failed_at = %v, want %v in UTC", updated.FailedAt, failedAt)
	}
	if updated.Why != "retry later" {
		t.Errorf("why = %q, want retry later", updated.Why)
	}

	updated.State = "voided"
	updated.Ended = &endedAt
	updated.Why = "cancelled"
	if err := st.updateSegment(db, updated); err != nil {
		t.Fatalf("updateSegment voided: %v", err)
	}
	if err := st.updateSegment(db, updated); err != nil {
		t.Errorf("updateSegment with unchanged values: %v", err)
	}
	open, err = st.openSegments(db, "acme/app", "main")
	if err != nil {
		t.Fatalf("openSegments after void: %v", err)
	}
	if len(open) != 1 || open[0].ID != second.ID {
		t.Fatalf("openSegments after void = %+v, want only id %d", open, second.ID)
	}
	missingSegment := storeTestSegmentRow("acme/app", "main", "train/main/missing")
	missingSegment.ID = 9999
	if err := st.updateSegment(db, missingSegment); err == nil {
		t.Error("updating a missing segment succeeded, want an error")
	}

	started := accepted.Add(time.Minute)
	finished := accepted.Add(2 * time.Minute)
	run1 := runRow{
		SegmentID:   first.ID,
		GitHubRunID: 9001,
		RunAttempt:  1,
		URL:         "https://example.test/runs/9001",
		Started:     &started,
		Ended:       &finished,
		Verdict:     "passed",
		DemandJSON:  `{"hosted":1}`,
		Conclusion:  "success",
		FailedJobs:  `["unit"]`,
		FailedTests: `["TestOne"]`,
	}
	if err := st.insertRun(db, &run1); err != nil {
		t.Fatalf("inserting run1: %v", err)
	}
	run2 := runRow{SegmentID: first.ID, GitHubRunID: 9001, RunAttempt: 2, URL: "https://example.test/runs/9001/2", Verdict: "failed"}
	if err := st.insertRun(db, &run2); err != nil {
		t.Fatalf("inserting run2: %v", err)
	}
	run3 := runRow{SegmentID: second.ID, GitHubRunID: 9002, RunAttempt: 1, URL: "https://example.test/runs/9002", Verdict: "other"}
	if err := st.insertRun(db, &run3); err != nil {
		t.Fatalf("inserting run3: %v", err)
	}

	runs, err := st.runsForSegment(db, first.ID)
	if err != nil {
		t.Fatalf("runsForSegment: %v", err)
	}
	if len(runs) != 2 || runs[0].ID != run1.ID || runs[1].ID != run2.ID {
		t.Fatalf("runsForSegment = %+v, want ids %d and %d", runs, run1.ID, run2.ID)
	}
	if runs[0].GitHubRunID != 9001 || runs[0].RunAttempt != 1 || runs[0].Verdict != "passed" || runs[0].DemandJSON != `{"hosted":1}` {
		t.Errorf("run1 fields = %+v", runs[0])
	}
	if runs[0].FailedJobs != `["unit"]` || runs[0].FailedTests != `["TestOne"]` {
		t.Errorf("run1 failed columns = %q/%q, want [\"unit\"]/[\"TestOne\"]", runs[0].FailedJobs, runs[0].FailedTests)
	}
	if runs[0].Started == nil || !runs[0].Started.Equal(started) || runs[0].Started.Location() != time.UTC {
		t.Errorf("run started = %v, want %v in UTC", runs[0].Started, started)
	}
	if empty, err := st.runsForSegment(db, 9999); err != nil || empty == nil || len(empty) != 0 {
		t.Fatalf("runsForSegment(missing) = %#v, err=%v, want non-nil empty slice", empty, err)
	}

	pending := actionRow{
		Repo:    "acme/app",
		Target:  "main",
		Kind:    "close_check_request",
		Intent:  `{"number":101,"branch":"train/main/1","head":"abc"}`,
		Status:  "pending",
		Created: accepted,
	}
	pendingID, err := st.insertAction(db, pending)
	if err != nil {
		t.Fatalf("insertAction pending: %v", err)
	}
	if pendingID == 0 {
		t.Error("insertAction pending returned zero ID")
	}
	done := pending
	done.Kind = "cancel_run"
	done.Intent = `{"run_id":9001,"segment_id":1}`
	done.Status = "done"
	done.Created = accepted.Add(time.Minute)
	done.Finished = &finished
	doneID, err := st.insertAction(db, done)
	if err != nil {
		t.Fatalf("insertAction done: %v", err)
	}
	if doneID == 0 || doneID == pendingID {
		t.Errorf("insertAction done returned ID %d, want new non-zero ID distinct from %d", doneID, pendingID)
	}
	var actions []actionRow
	if err := db.Order("id ASC").Find(&actions).Error; err != nil {
		t.Fatalf("reading actions: %v", err)
	}
	if len(actions) != 2 {
		t.Fatalf("actions count = %d, want 2", len(actions))
	}
	if actions[0].ID != pendingID || actions[1].ID != doneID {
		t.Errorf("action row IDs = [%d %d], want [%d %d]", actions[0].ID, actions[1].ID, pendingID, doneID)
	}
	if actions[0].Status != "pending" || actions[0].Intent != pending.Intent || actions[0].Finished != nil {
		t.Errorf("pending action = %+v", actions[0])
	}
	if actions[0].Created.Location() != time.UTC || !actions[0].Created.Equal(accepted) {
		t.Errorf("pending action created = %v, want %v in UTC", actions[0].Created, accepted)
	}
	if actions[1].Status != "done" || actions[1].Finished == nil || !actions[1].Finished.Equal(finished) || actions[1].Finished.Location() != time.UTC {
		t.Errorf("done action = %+v, want finished %v in UTC", actions[1], finished)
	}
}

// TestStoreForeignKeyCascades checks foreign-key cascade deletes and missing-parent rejections across store tables.
func TestStoreForeignKeyCascades(t *testing.T) {
	db := newStoreTestDB(t)
	st := newStore(db)
	storeTestSeedTarget(t, db, st, "acme/app", "main")
	segmentA := storeTestSegmentRow("acme/app", "main", "train/main/a")
	segmentB := storeTestSegmentRow("acme/app", "main", "train/main/b")
	if err := st.insertSegment(db, &segmentA); err != nil {
		t.Fatalf("insertSegment A: %v", err)
	}
	if err := st.insertSegment(db, &segmentB); err != nil {
		t.Fatalf("insertSegment B: %v", err)
	}

	runA := runRow{SegmentID: segmentA.ID, GitHubRunID: 7001, RunAttempt: 1, URL: "a"}
	runB := runRow{SegmentID: segmentB.ID, GitHubRunID: 7002, RunAttempt: 1, URL: "b"}
	if err := storeTestCreateRun(db, &runA); err != nil {
		t.Fatalf("inserting runA: %v", err)
	}
	if err := storeTestCreateRun(db, &runB); err != nil {
		t.Fatalf("inserting runB: %v", err)
	}
	checkA := storeTestCheckRun{RunID: int64Ptr(runA.ID), SegmentID: segmentA.ID, CheckRunID: 501, Name: "unit", AppID: 15368, Conclusion: "failure"}
	checkB := storeTestCheckRun{RunID: int64Ptr(runB.ID), SegmentID: segmentB.ID, CheckRunID: 502, Name: "unit", AppID: 15368, Conclusion: "success"}
	if err := storeTestCreateCheckRun(db, &checkA); err != nil {
		t.Fatalf("inserting checkA: %v", err)
	}
	if err := storeTestCreateCheckRun(db, &checkB); err != nil {
		t.Fatalf("inserting checkB: %v", err)
	}
	runIDForA := runA.ID
	failureWithRun := storeTestFailure{
		SegmentID: segmentA.ID, RunID: &runIDForA, Source: "check_run", CheckName: "unit",
		AppID: 15368, Job: "unit", Test: "TestOne", Conclusion: "failure",
		Evidence: `{"job":"unit"}`, DiffFilesJSON: `["x.go"]`, DiffFileCount: 1,
	}
	failureWithoutRun := storeTestFailure{
		SegmentID: segmentA.ID, RunID: nil, Source: "commit_status", CheckName: "ci/status",
		Context: "ci/status", State: "failure", TargetURL: "https://example.test/status",
		Evidence: `{}`, DiffFilesJSON: `[]`,
	}
	failureForB := storeTestFailure{
		SegmentID: segmentB.ID, RunID: &runB.ID, Source: "check_run", CheckName: "unit",
		AppID: 15368, Job: "unit", Test: "TestTwo", Conclusion: "failure",
		Evidence: `{}`, DiffFilesJSON: `[]`,
	}
	for name, failure := range map[string]*storeTestFailure{
		"failureWithRun":    &failureWithRun,
		"failureWithoutRun": &failureWithoutRun,
		"failureForB":       &failureForB,
	} {
		if err := storeTestCreateFailure(db, failure); err != nil {
			t.Fatalf("inserting %s: %v", name, err)
		}
	}

	if err := storeTestDeleteSegment(db, segmentA.ID); err != nil {
		t.Fatalf("deleting segment A: %v", err)
	}
	countRows := func(query string, args ...any) int64 {
		t.Helper()
		var count int64
		if err := db.Raw(query, args...).Row().Scan(&count); err != nil {
			t.Fatalf("counting with %q: %v", query, err)
		}
		return count
	}
	if got := countRows("SELECT COUNT(*) FROM runs WHERE segment_id = ?", segmentA.ID); got != 0 {
		t.Errorf("runs for deleted segment A = %d, want 0", got)
	}
	if got := countRows("SELECT COUNT(*) FROM runs WHERE segment_id = ?", segmentB.ID); got != 1 {
		t.Errorf("runs for segment B = %d, want 1", got)
	}
	if got := countRows("SELECT COUNT(*) FROM check_runs WHERE run_id = ?", runA.ID); got != 0 {
		t.Errorf("check_runs for deleted runA = %d, want 0", got)
	}
	if got := countRows("SELECT COUNT(*) FROM check_runs WHERE run_id = ?", runB.ID); got != 1 {
		t.Errorf("check_runs for runB = %d, want 1", got)
	}
	if got := countRows("SELECT COUNT(*) FROM failures WHERE segment_id = ?", segmentA.ID); got != 0 {
		t.Errorf("failures for deleted segment A = %d, want 0", got)
	}
	if got := countRows("SELECT COUNT(*) FROM failures WHERE segment_id = ?", segmentB.ID); got != 1 {
		t.Errorf("failures for segment B = %d, want 1", got)
	}

	if err := storeTestDeleteRun(db, runB.ID); err != nil {
		t.Fatalf("deleting runB: %v", err)
	}
	if got := countRows("SELECT COUNT(*) FROM check_runs WHERE run_id = ?", runB.ID); got != 0 {
		t.Errorf("check_runs for deleted runB = %d, want 0", got)
	}
	if got := countRows("SELECT COUNT(*) FROM failures WHERE segment_id = ?", segmentB.ID); got != 0 {
		t.Errorf("failures linked to deleted runB = %d, want 0", got)
	}
	if _, ok, err := st.segmentByID(db, segmentB.ID); err != nil || !ok {
		t.Errorf("segment B was removed with its run: ok=%v err=%v", ok, err)
	}

	if err := storeTestCreateRun(db, &runRow{SegmentID: 99999, GitHubRunID: 7099, RunAttempt: 1}); err == nil {
		t.Error("inserting a run for a missing segment succeeded, want a foreign key error")
	}
	if err := storeTestCreateFailure(db, &storeTestFailure{
		SegmentID: 99999, Source: "commit_status", CheckName: "ci/status",
	}); err == nil {
		t.Error("inserting a failure for a missing segment succeeded, want a foreign key error")
	}
}

// TestStoreUniqueConstraints checks the unique indexes and partial open-branch unique constraint.
func TestStoreUniqueConstraints(t *testing.T) {
	db := newStoreTestDB(t)
	st := newStore(db)
	storeTestSeedTarget(t, db, st, "acme/app", "main")
	storeTestSeedTarget(t, db, st, "acme/app", "integ")
	storeTestSeedTarget(t, db, st, "other/repo", "main")

	first := storeTestSegmentRow("acme/app", "main", "train/shared/1")
	if err := st.insertSegment(db, &first); err != nil {
		t.Fatalf("insertSegment first: %v", err)
	}
	sameBranchOtherTarget := storeTestSegmentRow("acme/app", "integ", "train/shared/1")
	if err := st.insertSegment(db, &sameBranchOtherTarget); err == nil {
		t.Fatal("inserting the same open branch for another target succeeded, want a unique index error")
	}
	sameBranchOtherRepo := storeTestSegmentRow("other/repo", "main", "train/shared/1")
	if err := st.insertSegment(db, &sameBranchOtherRepo); err != nil {
		t.Fatalf("inserting the same branch in another repo: %v", err)
	}

	ended := storeTestBaseTime.Add(time.Hour)
	first.State = "voided"
	first.Ended = &ended
	if err := st.updateSegment(db, first); err != nil {
		t.Fatalf("ending first segment: %v", err)
	}
	reused := storeTestSegmentRow("acme/app", "integ", "train/shared/1")
	if err := st.insertSegment(db, &reused); err != nil {
		t.Fatalf("reusing ended branch failed: %v", err)
	}
	endedReused := storeTestSegmentRow("acme/app", "main", "train/shared/1")
	endedReused.ID = 0
	endedReused.Ended = &ended
	if err := st.insertSegment(db, &endedReused); err != nil {
		t.Fatalf("inserting another ended segment for the same branch failed: %v", err)
	}

	run1 := runRow{SegmentID: first.ID, GitHubRunID: 8001, RunAttempt: 1}
	if err := storeTestCreateRun(db, &run1); err != nil {
		t.Fatalf("inserting run1: %v", err)
	}
	if err := storeTestCreateRun(db, &runRow{SegmentID: first.ID, GitHubRunID: 8001, RunAttempt: 1}); err == nil {
		t.Error("inserting a duplicate (github_run_id, run_attempt) succeeded, want a unique error")
	}
	if err := storeTestCreateRun(db, &runRow{SegmentID: first.ID, GitHubRunID: 8001, RunAttempt: 2}); err != nil {
		t.Errorf("inserting the same github_run_id with a new attempt: %v", err)
	}
	if err := storeTestCreateRun(db, &runRow{SegmentID: first.ID, GitHubRunID: 8002, RunAttempt: 1}); err != nil {
		t.Errorf("inserting a different github_run_id with the same attempt: %v", err)
	}

	check1 := storeTestCheckRun{RunID: int64Ptr(run1.ID), SegmentID: first.ID, CheckRunID: 6001, Name: "unit"}
	if err := storeTestCreateCheckRun(db, &check1); err != nil {
		t.Fatalf("inserting check1: %v", err)
	}
	if err := storeTestCreateCheckRun(db, &storeTestCheckRun{RunID: int64Ptr(run1.ID), SegmentID: first.ID, CheckRunID: 6001, Name: "unit"}); err == nil {
		t.Error("inserting a duplicate (run_id, check_run_id) succeeded, want a unique error")
	}
	var otherRun runRow
	if err := db.Where("github_run_id = ? AND run_attempt = ?", 8001, 2).Take(&otherRun).Error; err != nil {
		t.Fatalf("finding the second run: %v", err)
	}
	if err := storeTestCreateCheckRun(db, &storeTestCheckRun{RunID: int64Ptr(otherRun.ID), SegmentID: first.ID, CheckRunID: 6001, Name: "unit"}); err == nil {
		t.Error("inserting the same check_run_id under another run succeeded, want a unique error")
	}
	nonAction := storeTestCheckRun{SegmentID: first.ID, CheckRunID: 6002, Name: "external"}
	if err := storeTestCreateCheckRun(db, &nonAction); err != nil {
		t.Errorf("inserting a non-Actions check run with nil run_id: %v", err)
	}
	if err := storeTestCreateCheckRun(db, &storeTestCheckRun{SegmentID: 99999, CheckRunID: 6003, Name: "orphan"}); err == nil {
		t.Error("inserting a check run for a missing segment succeeded, want foreign key error")
	}
	if err := storeTestDeleteSegment(db, first.ID); err != nil {
		t.Fatalf("deleting segment with check runs: %v", err)
	}
	var remaining int64
	if err := db.Table("check_runs").Where("segment_id = ?", first.ID).Count(&remaining).Error; err != nil {
		t.Fatalf("counting check runs after segment delete: %v", err)
	}
	if remaining != 0 {
		t.Errorf("check runs after segment delete = %d, want 0", remaining)
	}
}

// TestStoreTransactionRollback checks that rolled-back store transactions leave no partial writes.
func TestStoreTransactionRollback(t *testing.T) {
	db := newStoreTestDB(t)
	st := newStore(db)
	storeTestSeedTarget(t, db, st, "acme/app", "main")
	baseline := storeTestSegmentRow("acme/app", "main", "train/main/base")
	if err := st.insertSegment(db, &baseline); err != nil {
		t.Fatalf("insertSegment baseline: %v", err)
	}
	rollbackErr := errors.New("rollback sentinel")
	var transientSegmentID int64
	err := db.Transaction(func(tx *gorm.DB) error {
		if err := st.createTarget(tx, storeTestTargetRow("acme/app", "integ")); err != nil {
			return err
		}
		transient := storeTestSegmentRow("acme/app", "main", "train/main/transient")
		if err := st.insertSegment(tx, &transient); err != nil {
			return err
		}
		transientSegmentID = transient.ID
		if _, err := st.insertAction(tx, actionRow{
			Repo: "acme/app", Target: "main", Kind: "cancel_run", Intent: `{}`, Status: "pending", Created: storeTestBaseTime,
		}); err != nil {
			return err
		}
		if _, _, err := st.appendEvents(tx, "acme/app", "main", []EventDraft{{
			Type: "segment_accepted", At: storeTestBaseTime, Payload: map[string]any{"tag": "rolled back"},
		}}); err != nil {
			return err
		}
		changed := baseline
		changed.State = "voided"
		changed.Ended = &storeTestBaseTime
		if err := st.updateSegment(tx, changed); err != nil {
			return err
		}
		target, ok, err := st.targetByKey(tx, "acme/app", "main")
		if err != nil || !ok {
			return errors.New("baseline target missing inside transaction")
		}
		target.NextBase = "rolled-back"
		if err := st.updateTarget(tx, target); err != nil {
			return err
		}
		return rollbackErr
	})
	if !errors.Is(err, rollbackErr) {
		t.Fatalf("transaction error = %v, want %v", err, rollbackErr)
	}

	if _, ok, err := st.targetByKey(db, "acme/app", "integ"); err != nil || ok {
		t.Errorf("rolled-back target exists: ok=%v err=%v", ok, err)
	}
	if _, ok, err := st.segmentByID(db, transientSegmentID); err != nil || ok {
		t.Errorf("rolled-back segment %d exists: ok=%v err=%v", transientSegmentID, ok, err)
	}
	after, _, err := st.segmentByID(db, baseline.ID)
	if err != nil {
		t.Fatalf("segmentByID baseline: %v", err)
	}
	if after.State != "accepted" || after.Ended != nil {
		t.Errorf("baseline segment changed by rolled-back transaction: %+v", after)
	}
	target, _, err := st.targetByKey(db, "acme/app", "main")
	if err != nil {
		t.Fatalf("targetByKey after rollback: %v", err)
	}
	if target.NextBase != "1111111111111111111111111111111111111111" {
		t.Errorf("target next_base = %q after rollback, want the original value", target.NextBase)
	}
	if target.LastCursor != 0 {
		t.Errorf("target last_cursor = %d after rollback, want 0", target.LastCursor)
	}
	var actionCount, eventCount int64
	if err := db.Raw("SELECT COUNT(*) FROM actions").Row().Scan(&actionCount); err != nil {
		t.Fatalf("counting actions: %v", err)
	}
	if err := db.Raw("SELECT COUNT(*) FROM events").Row().Scan(&eventCount); err != nil {
		t.Fatalf("counting events: %v", err)
	}
	if actionCount != 0 || eventCount != 0 {
		t.Errorf("after rollback actions=%d events=%d, want 0 and 0", actionCount, eventCount)
	}
}

// TestEventsStoreAppendSchemaAndCursor checks event append schema_version injection, cursor updates and validation.
func TestEventsStoreAppendSchemaAndCursor(t *testing.T) {
	db := newStoreTestDB(t)
	st := newStore(db)
	storeTestSeedTarget(t, db, st, "acme/app", "main")

	empty, cursor, err := st.appendEvents(db, "acme/app", "main", nil)
	if err != nil {
		t.Fatalf("appendEvents(empty): %v", err)
	}
	if empty == nil || len(empty) != 0 || cursor != 0 {
		t.Fatalf("appendEvents(empty) = %#v cursor=%d, want non-nil empty and 0", empty, cursor)
	}

	at := time.Date(2026, 12, 14, 17, 42, 10, 123456789, time.FixedZone("UTC+8", 8*3600))
	type acceptedPayload struct {
		SegmentID int64  `json:"segment_id"`
		Kind      string `json:"kind"`
		Branch    string `json:"branch"`
		Head      string `json:"head"`
	}
	events, cursor, err := st.appendEvents(db, "acme/app", "main", []EventDraft{
		{Type: "segment_accepted", At: at, Payload: acceptedPayload{SegmentID: 17, Kind: "segment", Branch: "train/main/17", Head: "abc"}},
		{Type: "target_paused", At: at.Add(time.Minute), Payload: map[string]any{"reason": "maintenance", "requested_by": "ops"}},
	})
	if err != nil {
		t.Fatalf("appendEvents: %v", err)
	}
	if len(events) != 2 || cursor != 2 {
		t.Fatalf("appendEvents returned %d events cursor=%d, want 2 and 2", len(events), cursor)
	}
	if ids := storeTestEventIDs(t, events); !reflect.DeepEqual(ids, []int64{1, 2}) {
		t.Errorf("event ids = %v, want [1 2]", ids)
	}
	target, _, err := st.targetByKey(db, "acme/app", "main")
	if err != nil {
		t.Fatalf("targetByKey: %v", err)
	}
	if target.LastCursor != 2 {
		t.Errorf("target last_cursor = %d, want 2", target.LastCursor)
	}

	var stored []eventRow
	if err := db.Order("id ASC").Find(&stored).Error; err != nil {
		t.Fatalf("reading stored events: %v", err)
	}
	if len(stored) != 2 {
		t.Fatalf("stored events = %d, want 2", len(stored))
	}
	var payload map[string]any
	if err := json.Unmarshal([]byte(stored[0].Payload), &payload); err != nil {
		t.Fatalf("decoding stored payload: %v", err)
	}
	var firstPayloadKeys []string
	for key := range payload {
		firstPayloadKeys = append(firstPayloadKeys, key)
	}
	slices.Sort(firstPayloadKeys)
	if want := []string{"branch", "head", "kind", "schema_version", "segment_id"}; !reflect.DeepEqual(firstPayloadKeys, want) {
		t.Errorf("stored payload keys = %v, want %v", firstPayloadKeys, want)
	}
	if payload["schema_version"] != float64(1) || payload["segment_id"] != float64(17) || payload["branch"] != "train/main/17" {
		t.Errorf("stored payload = %v", payload)
	}
	if stored[0].At.Location() != time.UTC || !stored[0].At.Equal(at) {
		t.Errorf("stored at = %v, want %v in UTC", stored[0].At, at)
	}

	firstFields := storeTestEventJSON(t, events[0])
	if firstFields["id"] != float64(1) || firstFields["type"] != "segment_accepted" || firstFields["target"] != "main" {
		t.Errorf("first event fields = %v", firstFields)
	}
	if firstFields["schema_version"] != float64(1) || firstFields["segment_id"] != float64(17) || firstFields["kind"] != "segment" || firstFields["branch"] != "train/main/17" || firstFields["head"] != "abc" {
		t.Errorf("first event payload fields = %v", firstFields)
	}
	if _, nested := firstFields["payload"]; nested {
		t.Errorf("event payload is nested instead of flat: %v", firstFields)
	}
	atText, _ := firstFields["at"].(string)
	parsedAt, err := time.Parse(time.RFC3339Nano, atText)
	if err != nil {
		t.Fatalf("event at %q is not RFC3339: %v", atText, err)
	}
	if !parsedAt.Equal(at) {
		t.Errorf("event at = %v, want %v", parsedAt, at)
	}
	secondFields := storeTestEventJSON(t, events[1])
	if secondFields["type"] != "target_paused" || secondFields["target"] != "main" || secondFields["reason"] != "maintenance" || secondFields["requested_by"] != "ops" || secondFields["schema_version"] != float64(1) {
		t.Errorf("second event fields = %v", secondFields)
	}

	override, overrideCursor, err := st.appendEvents(db, "acme/app", "main", []EventDraft{{
		Type: "segment_voided", At: at.Add(2 * time.Minute), Payload: map[string]any{"schema_version": 2, "reason": "cancelled"},
	}})
	if err != nil {
		t.Fatalf("appendEvents schema override: %v", err)
	}
	if overrideCursor != 3 {
		t.Errorf("cursor after schema override = %d, want 3", overrideCursor)
	}
	if fields := storeTestEventJSON(t, override[0]); fields["schema_version"] != float64(1) || fields["reason"] != "cancelled" {
		t.Errorf("schema_version override event = %v", fields)
	}

	noPayload, noPayloadCursor, err := st.appendEvents(db, "acme/app", "main", []EventDraft{{
		Type: "target_changed_externally", At: at.Add(3 * time.Minute), Payload: nil,
	}})
	if err != nil {
		t.Fatalf("appendEvents nil payload: %v", err)
	}
	if noPayloadCursor != 4 {
		t.Errorf("cursor after nil payload = %d, want 4", noPayloadCursor)
	}
	if fields := storeTestEventJSON(t, noPayload[0]); fields["schema_version"] != float64(1) || fields["target"] != "main" {
		t.Errorf("nil payload event = %v", fields)
	}

	if _, _, err := st.appendEvents(db, "acme/app", "main", []EventDraft{{
		Type: "bad", At: at, Payload: []string{"not-an-object"},
	}}); err == nil {
		t.Error("appending an array payload succeeded, want an error")
	}
	if _, _, err := st.appendEvents(db, "acme/app", "main", []EventDraft{{
		Type: "", At: at, Payload: map[string]any{"tag": "x"},
	}}); err == nil {
		t.Error("appending an event without a type succeeded, want an error")
	}
	afterFailures, cursorAfterFailures, err := st.appendEvents(db, "acme/app", "main", []EventDraft{})
	if err != nil {
		t.Fatalf("appendEvents(empty) after failures: %v", err)
	}
	if len(afterFailures) != 0 || cursorAfterFailures != 4 {
		t.Errorf("empty append after failures = %d events cursor=%d, want 0 and 4", len(afterFailures), cursorAfterFailures)
	}
	all, err := st.eventsAfter(db, "acme/app", "main", 0, 0, 0)
	if err != nil {
		t.Fatalf("eventsAfter: %v", err)
	}
	if ids := storeTestEventIDs(t, all); !reflect.DeepEqual(ids, []int64{1, 2, 3, 4}) {
		t.Errorf("eventsAfter ids = %v, want [1 2 3 4]", ids)
	}
}

// TestEventsStoreRetentionBoundsAndAfter checks eventBounds and eventsAfter after retention deletions.
func TestEventsStoreRetentionBoundsAndAfter(t *testing.T) {
	db := newStoreTestDB(t)
	st := newStore(db)
	storeTestSeedTarget(t, db, st, "acme/app", "main")
	storeTestSeedTarget(t, db, st, "acme/app", "integ")
	storeTestSeedTarget(t, db, st, "acme/app", "empty")

	makeDrafts := func(start int, count int) []EventDraft {
		drafts := make([]EventDraft, 0, count)
		for i := 0; i < count; i++ {
			drafts = append(drafts, EventDraft{
				Type:    "segment_accepted",
				At:      storeTestBaseTime.Add(time.Duration(start+i) * time.Second),
				Payload: map[string]any{"tag": "x"},
			})
		}
		return drafts
	}
	mainEvents, mainCursor := storeTestAppend(t, db, st, "acme/app", "main", makeDrafts(0, 5)...)
	integEvents, integCursor := storeTestAppend(t, db, st, "acme/app", "integ", makeDrafts(10, 2)...)
	if mainCursor != 5 || integCursor != 7 {
		t.Fatalf("cursors = %d/%d, want 5/7", mainCursor, integCursor)
	}
	if ids := storeTestEventIDs(t, mainEvents); !reflect.DeepEqual(ids, []int64{1, 2, 3, 4, 5}) {
		t.Errorf("main event ids = %v, want [1 2 3 4 5]", ids)
	}
	if ids := storeTestEventIDs(t, integEvents); !reflect.DeepEqual(ids, []int64{6, 7}) {
		t.Errorf("integ event ids = %v, want [6 7]", ids)
	}

	gotIDs := func(after, until int64, limit int) []int64 {
		t.Helper()
		events, err := st.eventsAfter(db, "acme/app", "main", after, until, limit)
		if err != nil {
			t.Fatalf("eventsAfter(%d,%d,%d): %v", after, until, limit, err)
		}
		if events == nil {
			t.Fatalf("eventsAfter(%d,%d,%d) returned a nil slice", after, until, limit)
		}
		return storeTestEventIDs(t, events)
	}
	cases := []struct {
		name         string
		after, until int64
		limit        int
		want         []int64
	}{
		{"all", 0, 0, 0, []int64{1, 2, 3, 4, 5}},
		{"after and inclusive until", 2, 4, 10, []int64{3, 4}},
		{"until equal after", 2, 2, 10, []int64{}},
		{"limit", 1, 0, 2, []int64{2, 3}},
		{"after last", 5, 0, 10, []int64{}},
		{"until beyond latest", 0, 100, 0, []int64{1, 2, 3, 4, 5}},
		{"until inside", 0, 3, 0, []int64{1, 2, 3}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := gotIDs(tc.after, tc.until, tc.limit)
			if !reflect.DeepEqual(got, tc.want) {
				t.Errorf("eventsAfter(%d,%d,%d) ids = %v, want %v", tc.after, tc.until, tc.limit, got, tc.want)
			}
		})
	}
	integAfter, err := st.eventsAfter(db, "acme/app", "integ", 5, 0, 0)
	if err != nil {
		t.Fatalf("eventsAfter integ: %v", err)
	}
	if ids := storeTestEventIDs(t, integAfter); !reflect.DeepEqual(ids, []int64{6, 7}) {
		t.Errorf("integ eventsAfter(5) ids = %v, want [6 7]", ids)
	}
	integAfter6, err := st.eventsAfter(db, "acme/app", "integ", 6, 0, 0)
	if err != nil {
		t.Fatalf("eventsAfter integ after 6: %v", err)
	}
	if ids := storeTestEventIDs(t, integAfter6); !reflect.DeepEqual(ids, []int64{7}) {
		t.Errorf("integ eventsAfter(6) ids = %v, want [7]", ids)
	}

	oldestMain, latestMain, err := st.eventBounds(db, "acme/app", "main")
	if err != nil {
		t.Fatalf("eventBounds main: %v", err)
	}
	if oldestMain != 0 || latestMain != 5 {
		t.Errorf("main bounds = %d/%d, want 0/5", oldestMain, latestMain)
	}
	oldestInteg, latestInteg, err := st.eventBounds(db, "acme/app", "integ")
	if err != nil {
		t.Fatalf("eventBounds integ: %v", err)
	}
	if oldestInteg != 0 || latestInteg != 7 {
		t.Errorf("integ bounds = %d/%d, want 0/7", oldestInteg, latestInteg)
	}
	oldestEmpty, latestEmpty, err := st.eventBounds(db, "acme/app", "empty")
	if err != nil {
		t.Fatalf("eventBounds empty: %v", err)
	}
	if oldestEmpty != 0 || latestEmpty != 0 {
		t.Errorf("empty target bounds = %d/%d, want 0/0", oldestEmpty, latestEmpty)
	}

	if err := st.deleteEventsThrough(db, "acme/app", "main", 3); err != nil {
		t.Fatalf("deleting early main events: %v", err)
	}
	oldestMain, latestMain, err = st.eventBounds(db, "acme/app", "main")
	if err != nil {
		t.Fatalf("eventBounds main after delete: %v", err)
	}
	if oldestMain != 3 || latestMain != 5 {
		t.Errorf("main bounds after cleanup = %d/%d, want 3/5", oldestMain, latestMain)
	}
	if got := gotIDs(oldestMain, 0, 0); !reflect.DeepEqual(got, []int64{4, 5}) {
		t.Errorf("eventsAfter(oldest_supported=%d) ids = %v, want [4 5]", oldestMain, got)
	}
	if got := gotIDs(oldestMain-1, 0, 0); !reflect.DeepEqual(got, []int64{4, 5}) {
		t.Errorf("eventsAfter(below oldest=%d) ids = %v, want retained [4 5]", oldestMain-1, got)
	}
	oldestInteg, latestInteg, err = st.eventBounds(db, "acme/app", "integ")
	if err != nil {
		t.Fatalf("eventBounds integ after main cleanup: %v", err)
	}
	if oldestInteg != 0 || latestInteg != 7 {
		t.Errorf("integ bounds after main cleanup = %d/%d, want 0/7", oldestInteg, latestInteg)
	}

	if err := st.deleteEventsForTarget(db, "acme/app", "main"); err != nil {
		t.Fatalf("deleting all main events: %v", err)
	}
	oldestMain, latestMain, err = st.eventBounds(db, "acme/app", "main")
	if err != nil {
		t.Fatalf("eventBounds main with no events: %v", err)
	}
	if oldestMain != 5 || latestMain != 5 {
		t.Errorf("main bounds with no retained events = %d/%d, want 5/5", oldestMain, latestMain)
	}
	if got := gotIDs(5, 0, 10); len(got) != 0 {
		t.Errorf("eventsAfter(latest) with no events = %v, want empty", got)
	}
	if got := gotIDs(0, 0, 10); len(got) != 0 {
		t.Errorf("eventsAfter(0) with no events = %v, want empty", got)
	}

	oldestMissing, latestMissing, err := st.eventBounds(db, "acme/app", "missing")
	if err != nil {
		t.Fatalf("eventBounds missing target: %v", err)
	}
	if oldestMissing != 0 || latestMissing != 0 {
		t.Errorf("missing target bounds = %d/%d, want 0/0", oldestMissing, latestMissing)
	}
}

// TestEventsStoreOversizedAndRollback checks oversized events are rejected and append failures roll back.
func TestEventsStoreOversizedAndRollback(t *testing.T) {
	db := newStoreTestDB(t)
	st := newStore(db)
	storeTestSeedTarget(t, db, st, "acme/app", "main")
	fixedAt := time.Date(2026, 12, 14, 9, 0, 0, 0, time.UTC)

	eventType := "segment_accepted"
	probe := map[string]json.RawMessage{
		"at":             rawJSONValue(fixedAt),
		"base":           json.RawMessage(`""`),
		"branch":         json.RawMessage(`""`),
		"head":           json.RawMessage(`""`),
		"id":             json.RawMessage("1"),
		"kind":           json.RawMessage(`""`),
		"requested_by":   json.RawMessage(`""`),
		"schema_version": json.RawMessage("1"),
		"segment_id":     json.RawMessage("0"),
		"tag":            json.RawMessage(`""`),
		"target":         json.RawMessage(`"main"`),
		"type":           rawJSONValue(eventType),
	}
	probeBytes, err := json.Marshal(probe)
	if err != nil {
		t.Fatalf("encoding probe event: %v", err)
	}
	fitting := storeMaxEventBytes - len(probeBytes)
	if fitting <= 0 {
		t.Fatalf("event overhead %d already exceeds the limit %d", len(probeBytes), storeMaxEventBytes)
	}
	exactPayload := map[string]any{"tag": strings.Repeat("a", fitting)}
	exactEvents, exactCursor, err := st.appendEvents(db, "acme/app", "main", []EventDraft{{
		Type: eventType, At: fixedAt, Payload: exactPayload,
	}})
	if err != nil {
		t.Fatalf("appending an event of exactly %d bytes failed: %v", storeMaxEventBytes, err)
	}
	if exactCursor != 1 || len(exactEvents) != 1 {
		t.Fatalf("exact event append returned %d events cursor=%d, want 1 and 1", len(exactEvents), exactCursor)
	}
	encodedExact, err := json.Marshal(exactEvents[0])
	if err != nil {
		t.Fatalf("encoding exact event: %v", err)
	}
	if len(encodedExact) != storeMaxEventBytes {
		t.Fatalf("encoded exact event length = %d, want %d", len(encodedExact), storeMaxEventBytes)
	}

	overPayload := map[string]any{"tag": strings.Repeat("a", fitting+1)}
	if _, _, err := st.appendEvents(db, "acme/app", "main", []EventDraft{{
		Type: eventType, At: fixedAt, Payload: overPayload,
	}}); err == nil {
		t.Fatal("appending an event over the 256 KiB limit succeeded, want an error")
	}
	var eventCount int64
	if err := db.Raw("SELECT COUNT(*) FROM events").Row().Scan(&eventCount); err != nil {
		t.Fatalf("counting events after oversize refusal: %v", err)
	}
	if eventCount != 1 {
		t.Errorf("events after oversize refusal = %d, want 1", eventCount)
	}
	target, _, err := st.targetByKey(db, "acme/app", "main")
	if err != nil {
		t.Fatalf("targetByKey after oversize refusal: %v", err)
	}
	if target.LastCursor != 1 {
		t.Errorf("last_cursor after oversize refusal = %d, want 1", target.LastCursor)
	}

	storeTestSeedTarget(t, db, st, "acme/app", "integ")
	if _, _, err := st.appendEvents(db, "acme/app", "integ", []EventDraft{
		{Type: "segment_accepted", At: fixedAt, Payload: map[string]any{"tag": "ok"}},
		{Type: eventType, At: fixedAt, Payload: map[string]any{"tag": strings.Repeat("b", storeMaxEventBytes)}},
	}); err == nil {
		t.Fatal("appending a batch with an oversized event succeeded, want an error")
	}
	var integEvents int64
	if err := db.Raw("SELECT COUNT(*) FROM events WHERE repo = ? AND target = ?", "acme/app", "integ").
		Row().Scan(&integEvents); err != nil {
		t.Fatalf("counting integ events: %v", err)
	}
	if integEvents != 0 {
		t.Errorf("rolled-back batch left %d events, want 0", integEvents)
	}
	integTarget, _, err := st.targetByKey(db, "acme/app", "integ")
	if err != nil {
		t.Fatalf("targetByKey integ: %v", err)
	}
	if integTarget.LastCursor != 0 {
		t.Errorf("integ last_cursor = %d after rolled-back batch, want 0", integTarget.LastCursor)
	}
	smallEvents, smallCursor := storeTestAppend(t, db, st, "acme/app", "integ", EventDraft{
		Type: "small", At: fixedAt, Payload: map[string]any{"tag": "ok"},
	})
	if len(smallEvents) != 1 || smallCursor == 0 {
		t.Errorf("append after rolled-back batch returned %d events cursor=%d", len(smallEvents), smallCursor)
	}
}

// TestEventsStoreCursorMonotonicAfterDelete checks that deleting events keeps new ids and the target cursor monotonic.
func TestEventsStoreCursorMonotonicAfterDelete(t *testing.T) {
	db := newStoreTestDB(t)
	st := newStore(db)
	storeTestSeedTarget(t, db, st, "acme/app", "main")
	events, cursor := storeTestAppend(t, db, st, "acme/app", "main",
		EventDraft{Type: "segment_accepted", At: storeTestBaseTime, Payload: map[string]any{"tag": "one"}},
		EventDraft{Type: "segment_accepted", At: storeTestBaseTime.Add(time.Second), Payload: map[string]any{"tag": "two"}},
	)
	if len(events) != 2 || cursor != 2 {
		t.Fatalf("initial append = %d events cursor=%d, want 2/2", len(events), cursor)
	}
	if err := st.deleteEventsForTarget(db, "acme/app", "main"); err != nil {
		t.Fatalf("deleting events: %v", err)
	}
	target, _, err := st.targetByKey(db, "acme/app", "main")
	if err != nil {
		t.Fatalf("targetByKey after delete: %v", err)
	}
	if target.LastCursor != 2 {
		t.Errorf("last_cursor after deleting events = %d, want 2", target.LastCursor)
	}
	oldest, latest, err := st.eventBounds(db, "acme/app", "main")
	if err != nil {
		t.Fatalf("eventBounds after delete: %v", err)
	}
	if oldest != 2 || latest != 2 {
		t.Errorf("bounds after deleting all events = %d/%d, want 2/2", oldest, latest)
	}
	nextEvents, nextCursor := storeTestAppend(t, db, st, "acme/app", "main", EventDraft{
		Type: "segment_accepted", At: storeTestBaseTime.Add(2 * time.Second), Payload: map[string]any{"tag": "three"},
	})
	if nextCursor <= 2 {
		t.Errorf("new event id = %d after deleting events, want > 2", nextCursor)
	}
	if ids := storeTestEventIDs(t, nextEvents); len(ids) != 1 || ids[0] != nextCursor {
		t.Errorf("new event ids = %v cursor=%d", ids, nextCursor)
	}
	if nextCursor != 3 {
		t.Errorf("new event id = %d, want 3 from AUTOINCREMENT sequence", nextCursor)
	}

	stale := target
	stale.LastCursor = 1
	stale.Paused = true
	if err := st.updateTarget(db, stale); err != nil {
		t.Fatalf("updateTarget stale cursor: %v", err)
	}
	updated, _, err := st.targetByKey(db, "acme/app", "main")
	if err != nil {
		t.Fatalf("targetByKey after stale update: %v", err)
	}
	if updated.LastCursor != nextCursor || !updated.Paused {
		t.Errorf("target after stale update = %+v, want last_cursor %d and paused", updated, nextCursor)
	}
	_, finalCursor := storeTestAppend(t, db, st, "acme/app", "main", EventDraft{
		Type: "segment_accepted", At: storeTestBaseTime.Add(3 * time.Second), Payload: map[string]any{"tag": "four"},
	})
	if finalCursor != 4 {
		t.Errorf("final event id = %d, want 4", finalCursor)
	}
}

// TestStoreConcurrentAppends checks concurrent event appends preserve every event and cursor order.
func TestStoreConcurrentAppends(t *testing.T) {
	db := newStoreTestDB(t)
	st := newStore(db)
	storeTestRequireMultiConnectionPool(t, db)
	storeTestSeedTarget(t, db, st, "acme/app", "main")
	storeTestSeedTarget(t, db, st, "acme/app", "integ")

	type writer struct {
		target string
		label  string
	}
	writers := []writer{
		{target: "main", label: "main-a"},
		{target: "main", label: "main-b"},
		{target: "integ", label: "integ-a"},
		{target: "integ", label: "integ-b"},
	}
	const perWriter = 5
	errs := make(chan error, len(writers)*perWriter)
	var wg sync.WaitGroup
	for _, w := range writers {
		wg.Add(1)
		go func(w writer) {
			defer wg.Done()
			for i := 0; i < perWriter; i++ {
				_, _, err := st.appendEvents(db, "acme/app", w.target, []EventDraft{{
					Type:    "segment_accepted",
					At:      storeTestBaseTime.Add(time.Duration(i) * time.Second),
					Payload: map[string]any{"tag": fmt.Sprintf("%s-%d", w.label, i)},
				}})
				if err != nil {
					errs <- fmt.Errorf("append %s/%d: %w", w.label, i, err)
					return
				}
			}
		}(w)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Errorf("concurrent appendEvents: %v", err)
	}

	wantCounts := map[string]int{"main": 2 * perWriter, "integ": 2 * perWriter}
	seenIDs := make(map[int64]string)
	for _, target := range []string{"main", "integ"} {
		events, err := st.eventsAfter(db, "acme/app", target, 0, 0, 0)
		if err != nil {
			t.Fatalf("eventsAfter %s: %v", target, err)
		}
		if len(events) != wantCounts[target] {
			t.Errorf("events for %s = %d, want %d", target, len(events), wantCounts[target])
		}
		ids := storeTestEventIDs(t, events)
		for i, id := range ids {
			if i > 0 && id <= ids[i-1] {
				t.Errorf("events for %s are not ordered by ascending id: %v", target, ids)
			}
			if other, duplicate := seenIDs[id]; duplicate {
				t.Errorf("event id %d appears for both %s and %s", id, other, target)
			}
			seenIDs[id] = target
		}
		row, ok, err := st.targetByKey(db, "acme/app", target)
		if err != nil || !ok {
			t.Fatalf("targetByKey %s: ok=%v err=%v", target, ok, err)
		}
		if len(ids) == 0 || row.LastCursor != ids[len(ids)-1] {
			t.Errorf("target %s last_cursor = %d, want last event id %d", target, row.LastCursor, ids[len(ids)-1])
		}
	}
}

// TestStoreConcurrentTargetUpdates checks concurrent target updates do not overwrite unrelated columns and preserve cursors.
func TestStoreConcurrentTargetUpdates(t *testing.T) {
	db := newStoreTestDB(t)
	st := newStore(db)
	storeTestRequireMultiConnectionPool(t, db)

	targets := []string{"main", "integ"}
	for _, target := range targets {
		storeTestSeedTarget(t, db, st, "acme/app", target)
	}
	const eventCount = 5
	const updateCount = 5
	type finalState struct {
		nextBase string
		paused   bool
		updated  time.Time
	}
	finals := map[string]finalState{
		"main":  {nextBase: "main-final", paused: true, updated: storeTestBaseTime.Add(updateCount * time.Minute)},
		"integ": {nextBase: "integ-final", paused: false, updated: storeTestBaseTime.Add(updateCount * time.Minute)},
	}
	errs := make(chan error, len(targets)*2*(eventCount+updateCount))
	var wg sync.WaitGroup
	for _, target := range targets {
		want := finals[target]
		wg.Add(1)
		go func(target string) {
			defer wg.Done()
			for i := 0; i < eventCount; i++ {
				_, _, err := st.appendEvents(db, "acme/app", target, []EventDraft{{
					Type:    "segment_accepted",
					At:      storeTestBaseTime.Add(time.Duration(i) * time.Second),
					Payload: map[string]any{"tag": fmt.Sprintf("%s-event-%d", target, i)},
				}})
				if err != nil {
					errs <- fmt.Errorf("append %s event %d: %w", target, i, err)
					return
				}
			}
		}(target)
		wg.Add(1)
		go func(target string, want finalState) {
			defer wg.Done()
			for i := 0; i < updateCount; i++ {
				row, ok, err := st.targetByKey(db, "acme/app", target)
				if err != nil || !ok {
					errs <- fmt.Errorf("reading target %s for update %d: ok=%v err=%v", target, i, ok, err)
					return
				}
				row.NextBase = fmt.Sprintf("%s-base-%d", target, i)
				row.Paused = i%2 == 0
				row.PausedReason = fmt.Sprintf("%s-reason-%d", target, i)
				row.Updated = storeTestBaseTime.Add(time.Duration(i+1) * time.Minute)
				if i == updateCount-1 {
					row.NextBase = want.nextBase
					row.Paused = want.paused
					row.PausedReason = target + "-final-reason"
					row.Updated = want.updated
				}
				if err := st.updateTarget(db, row); err != nil {
					errs <- fmt.Errorf("updating target %s iteration %d: %w", target, i, err)
					return
				}
			}
		}(target, want)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Errorf("concurrent store write: %v", err)
	}

	for _, target := range targets {
		want := finals[target]
		events, err := st.eventsAfter(db, "acme/app", target, 0, 0, 0)
		if err != nil {
			t.Fatalf("eventsAfter %s: %v", target, err)
		}
		if len(events) != eventCount {
			t.Errorf("events for %s = %d, want %d", target, len(events), eventCount)
		}
		ids := storeTestEventIDs(t, events)
		row, ok, err := st.targetByKey(db, "acme/app", target)
		if err != nil || !ok {
			t.Fatalf("targetByKey %s: ok=%v err=%v", target, ok, err)
		}
		if row.NextBase != want.nextBase || row.Paused != want.paused || row.PausedReason != target+"-final-reason" {
			t.Errorf("target %s fields = next_base %q paused %v reason %q, want %q %v %q",
				target, row.NextBase, row.Paused, row.PausedReason, want.nextBase, want.paused, target+"-final-reason")
		}
		if !row.Updated.Equal(want.updated) {
			t.Errorf("target %s updated = %v, want %v", target, row.Updated, want.updated)
		}
		if len(ids) == 0 || row.LastCursor != ids[len(ids)-1] {
			t.Errorf("target %s last_cursor = %d, want last event id %d", target, row.LastCursor, ids[len(ids)-1])
		}
	}
}
