package l1

import (
	"context"
	"database/sql"
	"errors"
	"slices"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/merge-train/internal/testkit"
	"github.com/wangzw/merge-train/internal/train"
)

type dbConColumn struct {
	Name    string
	NotNull bool
}

type dbConIndex struct {
	Name    string
	Unique  bool
	Partial bool
	Columns []string
}

type dbConForeignKey struct {
	Table    string
	From     string
	To       string
	OnDelete string
}

func dbConStart(t *testing.T, opts ...testkit.Option) (*testkit.Harness, context.Context) {
	t.Helper()
	base := []testkit.Option{
		testkit.WithTier(testkit.TierL1),
		testkit.WithRepoFixture("linear"),
		testkit.WithTimeout(testkit.HangTimeout),
		testkit.WithConfigOverride("train.poll-interval", time.Hour),
	}
	h := testkit.NewHarness(t, append(base, opts...)...)
	h.Start()
	ctx, cancel := context.WithTimeout(context.Background(), testkit.HangTimeout)
	t.Cleanup(cancel)
	if err := h.Service().TickNow(ctx, "main"); err != nil {
		t.Fatalf("initial TickNow(main): %v", err)
	}
	return h, ctx
}

func dbConQuote(name string) string {
	return "'" + strings.ReplaceAll(name, "'", "''") + "'"
}

func dbConTables(t *testing.T, db *sql.DB) map[string]bool {
	t.Helper()
	rows, err := db.Query("SELECT name FROM sqlite_master WHERE type = 'table'")
	if err != nil {
		t.Fatalf("listing sqlite tables: %v", err)
	}
	defer func() { _ = rows.Close() }()
	out := map[string]bool{}
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			t.Fatalf("scanning table name: %v", err)
		}
		out[name] = true
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("iterating table names: %v", err)
	}
	return out
}

func dbConColumns(t *testing.T, db *sql.DB, table string) map[string]dbConColumn {
	t.Helper()
	rows, err := db.Query("PRAGMA table_info(" + dbConQuote(table) + ")")
	if err != nil {
		t.Fatalf("reading table_info(%s): %v", table, err)
	}
	defer func() { _ = rows.Close() }()
	out := map[string]dbConColumn{}
	for rows.Next() {
		var (
			cid      int
			name     string
			typ      string
			notNull  int
			dflt     sql.NullString
			primaryK int
		)
		if err := rows.Scan(&cid, &name, &typ, &notNull, &dflt, &primaryK); err != nil {
			t.Fatalf("scanning table_info(%s): %v", table, err)
		}
		out[name] = dbConColumn{Name: name, NotNull: notNull != 0}
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("iterating table_info(%s): %v", table, err)
	}
	return out
}

func dbConIndexes(t *testing.T, db *sql.DB, table string) []dbConIndex {
	t.Helper()
	rows, err := db.Query("PRAGMA index_list(" + dbConQuote(table) + ")")
	if err != nil {
		t.Fatalf("reading index_list(%s): %v", table, err)
	}
	type rawIndex struct {
		name    string
		unique  bool
		partial bool
	}
	var raw []rawIndex
	for rows.Next() {
		var (
			seq     int
			name    string
			unique  int
			origin  string
			partial int
		)
		if err := rows.Scan(&seq, &name, &unique, &origin, &partial); err != nil {
			_ = rows.Close()
			t.Fatalf("scanning index_list(%s): %v", table, err)
		}
		raw = append(raw, rawIndex{name: name, unique: unique != 0, partial: partial != 0})
	}
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		t.Fatalf("iterating index_list(%s): %v", table, err)
	}
	if err := rows.Close(); err != nil {
		t.Fatalf("closing index_list(%s): %v", table, err)
	}
	out := make([]dbConIndex, 0, len(raw))
	for _, item := range raw {
		out = append(out, dbConIndex{
			Name:    item.name,
			Unique:  item.unique,
			Partial: item.partial,
			Columns: dbConIndexColumns(t, db, item.name),
		})
	}
	return out
}

func dbConIndexColumns(t *testing.T, db *sql.DB, index string) []string {
	t.Helper()
	rows, err := db.Query("PRAGMA index_info(" + dbConQuote(index) + ")")
	if err != nil {
		t.Fatalf("reading index_info(%s): %v", index, err)
	}
	defer func() { _ = rows.Close() }()
	type column struct {
		seqno int
		name  string
	}
	var cols []column
	for rows.Next() {
		var (
			seqno int
			cid   int
			name  sql.NullString
		)
		if err := rows.Scan(&seqno, &cid, &name); err != nil {
			t.Fatalf("scanning index_info(%s): %v", index, err)
		}
		cols = append(cols, column{seqno: seqno, name: name.String})
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("iterating index_info(%s): %v", index, err)
	}
	sort.Slice(cols, func(i, j int) bool { return cols[i].seqno < cols[j].seqno })
	out := make([]string, len(cols))
	for i, item := range cols {
		out[i] = item.name
	}
	return out
}

func dbConFindIndex(indexes []dbConIndex, unique bool, columns ...string) (dbConIndex, bool) {
	for _, idx := range indexes {
		if idx.Unique != unique {
			continue
		}
		if slices.Equal(idx.Columns, columns) {
			return idx, true
		}
	}
	return dbConIndex{}, false
}

func dbConForeignKeys(t *testing.T, db *sql.DB, table string) []dbConForeignKey {
	t.Helper()
	rows, err := db.Query("PRAGMA foreign_key_list(" + dbConQuote(table) + ")")
	if err != nil {
		t.Fatalf("reading foreign_key_list(%s): %v", table, err)
	}
	defer func() { _ = rows.Close() }()
	var out []dbConForeignKey
	for rows.Next() {
		var (
			id       int
			seq      int
			tableRef string
			from     string
			to       sql.NullString
			onUpdate string
			onDelete string
			match    string
		)
		if err := rows.Scan(&id, &seq, &tableRef, &from, &to, &onUpdate, &onDelete, &match); err != nil {
			t.Fatalf("scanning foreign_key_list(%s): %v", table, err)
		}
		out = append(out, dbConForeignKey{Table: tableRef, From: from, To: to.String, OnDelete: onDelete})
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("iterating foreign_key_list(%s): %v", table, err)
	}
	return out
}

func dbConHasForeignKey(fks []dbConForeignKey, from, table, onDelete string) bool {
	for _, fk := range fks {
		if fk.From == from && fk.Table == table && strings.EqualFold(fk.OnDelete, onDelete) {
			return true
		}
	}
	return false
}

func dbConSchemaSQL(t *testing.T, db *sql.DB, typ, name string) string {
	t.Helper()
	var text sql.NullString
	err := db.QueryRow("SELECT sql FROM sqlite_master WHERE type = ? AND name = ?", typ, name).Scan(&text)
	if errors.Is(err, sql.ErrNoRows) {
		return ""
	}
	if err != nil {
		t.Fatalf("reading sqlite_master %s %s: %v", typ, name, err)
	}
	return text.String
}

func dbConCount(t *testing.T, db *sql.DB, query string, args ...any) int64 {
	t.Helper()
	var count int64
	if err := db.QueryRow(query, args...).Scan(&count); err != nil {
		t.Fatalf("query %q: %v", query, err)
	}
	return count
}

// TestDBConstraintsSchemaMetadata checks that migrations create the required tables, indexes and foreign keys.
func TestDBConstraintsSchemaMetadata(t *testing.T) {
	h, _ := dbConStart(t)
	db := h.ReadOnlyDB()

	tables := dbConTables(t, db)
	for _, name := range []string{"targets", "segments", "runs", "check_runs", "failures", "actions", "events"} {
		if !tables[name] {
			t.Errorf("table %q is missing from sqlite schema", name)
		}
	}

	segmentCols := dbConColumns(t, db, "segments")
	for _, name := range []string{"repo", "target", "branch", "head", "state", "ended", "check_wait_count", "check_wait_names"} {
		if _, ok := segmentCols[name]; !ok {
			t.Errorf("segments column %q is missing", name)
		}
	}
	checkRunCols := dbConColumns(t, db, "check_runs")
	if col, ok := checkRunCols["run_id"]; !ok || col.NotNull {
		t.Errorf("check_runs.run_id = %+v (present=%t), want nullable", col, ok)
	}
	if col, ok := checkRunCols["segment_id"]; !ok || !col.NotNull {
		t.Errorf("check_runs.segment_id = %+v (present=%t), want not null", col, ok)
	}
	failureCols := dbConColumns(t, db, "failures")
	if col, ok := failureCols["run_id"]; !ok || col.NotNull {
		t.Errorf("failures.run_id = %+v (present=%t), want nullable", col, ok)
	}

	targetIndexes := dbConIndexes(t, db, "targets")
	if _, ok := dbConFindIndex(targetIndexes, true, "repo", "target"); !ok {
		t.Errorf("targets unique index on (repo, target) is missing: %+v", targetIndexes)
	}

	segmentIndexes := dbConIndexes(t, db, "segments")
	partial, ok := dbConFindIndex(segmentIndexes, true, "repo", "branch")
	if !ok {
		t.Errorf("segments partial unique index on (repo, branch) is missing: %+v", segmentIndexes)
	} else {
		if partial.Name != "idx_segments_repo_branch_open" || !partial.Partial {
			t.Errorf("segments partial unique index = %+v, want idx_segments_repo_branch_open partial", partial)
		}
	}
	partialSQL := strings.Join(strings.Fields(strings.ToUpper(dbConSchemaSQL(t, db, "index", "idx_segments_repo_branch_open"))), " ")
	if !strings.Contains(partialSQL, "UNIQUE INDEX") || !strings.Contains(partialSQL, "ON SEGMENTS (REPO, BRANCH)") || !strings.Contains(partialSQL, "WHERE ENDED IS NULL") {
		t.Errorf("idx_segments_repo_branch_open SQL = %q, want partial unique index on open segments", partialSQL)
	}
	for _, wantCols := range [][]string{{"target", "state", "id"}, {"ended"}} {
		if _, ok := dbConFindIndex(segmentIndexes, false, wantCols...); !ok {
			t.Errorf("segments index on %v is missing: %+v", wantCols, segmentIndexes)
		}
	}

	runIndexes := dbConIndexes(t, db, "runs")
	if _, ok := dbConFindIndex(runIndexes, true, "github_run_id", "run_attempt"); !ok {
		t.Errorf("runs unique index on (github_run_id, run_attempt) is missing: %+v", runIndexes)
	}
	for _, wantCols := range [][]string{{"segment_id"}, {"started"}, {"ended"}} {
		if _, ok := dbConFindIndex(runIndexes, false, wantCols...); !ok {
			t.Errorf("runs index on %v is missing: %+v", wantCols, runIndexes)
		}
	}
	runFKs := dbConForeignKeys(t, db, "runs")
	if !dbConHasForeignKey(runFKs, "segment_id", "segments", "CASCADE") {
		t.Errorf("runs foreign key segment_id -> segments cascade is missing: %+v", runFKs)
	}

	checkRunIndexes := dbConIndexes(t, db, "check_runs")
	if _, ok := dbConFindIndex(checkRunIndexes, true, "check_run_id"); !ok {
		t.Errorf("check_runs unique index on check_run_id is missing: %+v", checkRunIndexes)
	}
	if _, ok := dbConFindIndex(checkRunIndexes, true, "run_id", "check_run_id"); !ok {
		t.Errorf("check_runs unique index on (run_id, check_run_id) is missing: %+v", checkRunIndexes)
	}
	if _, ok := dbConFindIndex(checkRunIndexes, false, "name", "completed"); !ok {
		t.Errorf("check_runs index on (name, completed) is missing: %+v", checkRunIndexes)
	}
	checkRunFKs := dbConForeignKeys(t, db, "check_runs")
	if !dbConHasForeignKey(checkRunFKs, "run_id", "runs", "CASCADE") {
		t.Errorf("check_runs foreign key run_id -> runs cascade is missing: %+v", checkRunFKs)
	}
	if !dbConHasForeignKey(checkRunFKs, "segment_id", "segments", "CASCADE") {
		t.Errorf("check_runs foreign key segment_id -> segments cascade is missing: %+v", checkRunFKs)
	}

	failureIndexes := dbConIndexes(t, db, "failures")
	for _, wantCols := range [][]string{{"run_id"}, {"segment_id"}} {
		if _, ok := dbConFindIndex(failureIndexes, false, wantCols...); !ok {
			t.Errorf("failures index on %v is missing: %+v", wantCols, failureIndexes)
		}
	}
	failureFKs := dbConForeignKeys(t, db, "failures")
	if !dbConHasForeignKey(failureFKs, "run_id", "runs", "CASCADE") {
		t.Errorf("failures foreign key run_id -> runs cascade is missing: %+v", failureFKs)
	}
	if !dbConHasForeignKey(failureFKs, "segment_id", "segments", "CASCADE") {
		t.Errorf("failures foreign key segment_id -> segments cascade is missing: %+v", failureFKs)
	}

	actionIndexes := dbConIndexes(t, db, "actions")
	if _, ok := dbConFindIndex(actionIndexes, false, "status", "created"); !ok {
		t.Errorf("actions index on (status, created) is missing: %+v", actionIndexes)
	}

	eventIndexes := dbConIndexes(t, db, "events")
	for _, wantCols := range [][]string{{"target", "id"}, {"at"}} {
		if _, ok := dbConFindIndex(eventIndexes, false, wantCols...); !ok {
			t.Errorf("events index on %v is missing: %+v", wantCols, eventIndexes)
		}
	}
	eventsSQL := strings.ToUpper(dbConSchemaSQL(t, db, "table", "events"))
	if !strings.Contains(eventsSQL, "INTEGER PRIMARY KEY AUTOINCREMENT") {
		t.Errorf("events table SQL = %q, want INTEGER PRIMARY KEY AUTOINCREMENT", eventsSQL)
	}
}

// TestDBPartialUniqueAndRuntimeDedup checks partial unique segment reuse and repeated check-run observation deduplication.
func TestDBPartialUniqueAndRuntimeDedup(t *testing.T) {
	t.Run("partial unique allows same branch after segment ends", func(t *testing.T) {
		h, ctx := dbConStart(t)
		base := h.Repo().Head("main")
		wt := h.Repo().Worktree("db-partial-session")
		head := wt.Commit("train/main/reuse", map[string]string{"reuse.txt": "1\n"})
		wt.Push("train/main/reuse")
		req := train.SubmitRequest{
			Target:      "main",
			Branch:      "train/main/reuse",
			Head:        head,
			Base:        base,
			RequestedBy: "session-a",
		}
		first, err := h.Service().Submit(ctx, req)
		if err != nil {
			t.Fatalf("first Submit: %v", err)
		}
		if _, err := h.Service().Cancel(ctx, train.CancelRequest{
			ID: first.SegmentID, Reason: "requeue later", RequestedBy: "session-a",
		}); err != nil {
			t.Fatalf("Cancel: %v", err)
		}
		h.WaitIdle()
		testkit.RequireSegmentState(t, h, int(first.SegmentID), "voided")

		second, err := h.Service().Submit(ctx, req)
		if err != nil {
			t.Fatalf("second Submit on same branch after voiding: %v", err)
		}
		if second.SegmentID <= first.SegmentID {
			t.Fatalf("second segment id = %d, want greater than %d", second.SegmentID, first.SegmentID)
		}
		h.WaitIdle()
		testkit.RequireSegmentState(t, h, int(second.SegmentID), "checking")

		db := h.ReadOnlyDB()
		if total := dbConCount(t, db, "SELECT COUNT(*) FROM segments WHERE branch = ?", "train/main/reuse"); total != 2 {
			t.Fatalf("segments for reused branch = %d, want 2", total)
		}
		if open := dbConCount(t, db, "SELECT COUNT(*) FROM segments WHERE branch = ? AND ended IS NULL", "train/main/reuse"); open != 1 {
			t.Fatalf("open segments for reused branch = %d, want 1", open)
		}
		var firstState string
		var firstEnded int
		if err := db.QueryRow("SELECT state, CASE WHEN ended IS NULL THEN 0 ELSE 1 END FROM segments WHERE id = ?", first.SegmentID).Scan(&firstState, &firstEnded); err != nil {
			t.Fatalf("reading first segment row: %v", err)
		}
		if firstState != "voided" || firstEnded != 1 {
			t.Fatalf("first segment = state %q ended %d, want voided ended", firstState, firstEnded)
		}
	})

	t.Run("repeated observation keeps one run and check row", func(t *testing.T) {
		h, ctx := dbConStart(t)
		base := h.Repo().Head("main")
		h.GitHub().SetProtection("main", testkit.RequiredCheck{Context: "unit", AppID: 1})
		h.GitHub().SetChecks(base, testkit.CheckRun{
			ID: 9101, Name: "unit", AppID: 1, Status: "completed", Conclusion: "success", CheckSuiteID: 9201,
		})
		wt := h.Repo().Worktree("db-dedup-session")
		head := wt.Commit("train/main/dedup", map[string]string{"dedup.txt": "1\n"})
		wt.Push("train/main/dedup")
		submitted, err := h.Service().Submit(ctx, train.SubmitRequest{
			Target: "main", Branch: "train/main/dedup", Head: head, Base: base, RequestedBy: "session-a",
		})
		if err != nil {
			t.Fatalf("Submit: %v", err)
		}
		if err := h.Service().TickNow(ctx, "main"); err != nil {
			t.Fatalf("TickNow starting checks: %v", err)
		}
		h.WaitIdle()
		status, err := h.Service().Status(ctx, train.StatusRequest{Target: "main"})
		if err != nil {
			t.Fatalf("Status: %v", err)
		}
		var pr int
		foundPR := false
		for _, seg := range status.Segments {
			if seg.SegmentID == submitted.SegmentID && seg.CheckPR != nil {
				pr = *seg.CheckPR
				foundPR = true
			}
		}
		if !foundPR {
			t.Fatalf("segment %d check_pr not set: %+v", submitted.SegmentID, status.Segments)
		}

		h.GitHub().SetChecks(head, testkit.CheckRun{
			ID: 9301, Name: "unit", AppID: 1, Status: "in_progress", CheckSuiteID: 9401, HeadSHA: head,
		})
		h.GitHub().SetWorkflowRuns(testkit.WorkflowRun{
			ID: 9501, Name: "ci", Event: "pull_request", Status: "in_progress",
			HeadSHA: head, CheckSuiteID: 9401, RunAttempt: 1,
			URL: "https://example.test/runs/9501", PullRequests: []int{pr},
		})
		h.GitHub().SetJobs(9501, testkit.Job{
			ID: 9601, RunID: 9501, Name: "unit", Status: "in_progress", URL: "https://example.test/jobs/9601",
		})
		for i := 0; i < 2; i++ {
			if err := h.Service().TickNow(ctx, "main"); err != nil {
				t.Fatalf("TickNow %d polling checks: %v", i+1, err)
			}
			h.WaitIdle()
			testkit.RequireSegmentState(t, h, int(submitted.SegmentID), "checking")
		}

		db := h.ReadOnlyDB()
		if count := dbConCount(t, db, "SELECT COUNT(*) FROM runs WHERE segment_id = ?", submitted.SegmentID); count != 1 {
			t.Fatalf("runs for segment = %d, want 1", count)
		}
		if count := dbConCount(t, db, "SELECT COUNT(*) FROM runs WHERE github_run_id = 9501 AND run_attempt = 1"); count != 1 {
			t.Fatalf("runs for github run/attempt = %d, want 1", count)
		}
		if count := dbConCount(t, db, "SELECT COUNT(*) FROM check_runs WHERE check_run_id = 9301"); count != 1 {
			t.Fatalf("check_runs for check-run id = %d, want 1", count)
		}
		if count := dbConCount(t, db, "SELECT COUNT(*) FROM check_runs WHERE check_run_id = 9301 AND run_id IS NOT NULL"); count != 1 {
			t.Fatalf("check_runs with linked run = %d, want 1", count)
		}
	})
}

// TestDBCascadeCleanupDeletesChildren checks retention cleanup deletes runs, check-runs and failures with their segment.
func TestDBCascadeCleanupDeletesChildren(t *testing.T) {
	h, ctx := dbConStart(t,
		testkit.WithConfigOverride("train.history-retention", "30d"),
		testkit.WithConfigOverride("train.event-retention", "30d"),
		testkit.WithConfigOverride("train.cleanup-interval", time.Minute),
	)
	base := h.Repo().Head("main")
	segmentID, _ := failEvSeedFailure(t, h, ctx, base, "train/main/cascade", nil, "--- FAIL: TestCascade\n")
	db := h.ReadOnlyDB()
	if state := dbConSegmentState(t, db, segmentID); state != "failed" {
		t.Fatalf("segment state = %q, want failed", state)
	}
	for _, query := range []string{
		"SELECT COUNT(*) FROM runs WHERE segment_id = ?",
		"SELECT COUNT(*) FROM check_runs WHERE segment_id = ?",
		"SELECT COUNT(*) FROM failures WHERE segment_id = ?",
	} {
		if count := dbConCount(t, db, query, segmentID); count != 1 {
			t.Fatalf("%s before cleanup = %d, want 1", query, count)
		}
	}

	if _, err := h.Service().Cancel(ctx, train.CancelRequest{
		ID: segmentID, Reason: "cleanup cascade", RequestedBy: "session-a",
	}); err != nil {
		t.Fatalf("Cancel: %v", err)
	}
	h.WaitIdle()
	testkit.RequireSegmentState(t, h, int(segmentID), "voided")

	h.Clock().Advance(31 * 24 * time.Hour)
	h.WaitCleanup()

	for _, query := range []string{
		"SELECT COUNT(*) FROM segments WHERE id = ?",
		"SELECT COUNT(*) FROM runs WHERE segment_id = ?",
		"SELECT COUNT(*) FROM check_runs WHERE segment_id = ?",
		"SELECT COUNT(*) FROM failures WHERE segment_id = ?",
	} {
		if count := dbConCount(t, db, query, segmentID); count != 0 {
			t.Fatalf("%s after cleanup = %d, want 0", query, count)
		}
	}
	if runs := dbConCount(t, db, "SELECT COUNT(*) FROM runs"); runs != 0 {
		t.Fatalf("total runs after cleanup = %d, want 0", runs)
	}
	if checkRuns := dbConCount(t, db, "SELECT COUNT(*) FROM check_runs"); checkRuns != 0 {
		t.Fatalf("total check_runs after cleanup = %d, want 0", checkRuns)
	}
	if failures := dbConCount(t, db, "SELECT COUNT(*) FROM failures"); failures != 0 {
		t.Fatalf("total failures after cleanup = %d, want 0", failures)
	}
	if targets := dbConCount(t, db, "SELECT COUNT(*) FROM targets WHERE target = 'main'"); targets != 1 {
		t.Fatalf("targets after segment cleanup = %d, want 1", targets)
	}
}

// TestDBEventSequenceSurvivesCleanup checks event ids and target cursor continue growing after event retention cleanup.
func TestDBEventSequenceSurvivesCleanup(t *testing.T) {
	h, ctx := dbConStart(t,
		testkit.WithConfigOverride("train.event-retention", "30d"),
		testkit.WithConfigOverride("train.history-retention", "90d"),
		testkit.WithConfigOverride("train.cleanup-interval", time.Minute),
	)
	if _, err := h.Service().Pause(ctx, train.PauseRequest{
		Target: "main", Reason: "maintenance", RequestedBy: "ops",
	}); err != nil {
		t.Fatalf("Pause: %v", err)
	}
	if _, err := h.Service().Resume(ctx, train.ResumeRequest{
		Target: "main", Reason: "done", RequestedBy: "ops",
	}); err != nil {
		t.Fatalf("Resume: %v", err)
	}
	h.WaitIdle()

	db := h.ReadOnlyDB()
	if before := dbConCount(t, db, "SELECT COUNT(*) FROM events"); before != 2 {
		t.Fatalf("events before cleanup = %d, want 2", before)
	}
	var maxID, cursor int64
	if err := db.QueryRow("SELECT COALESCE(MAX(id), 0) FROM events").Scan(&maxID); err != nil {
		t.Fatalf("reading max event id: %v", err)
	}
	if err := db.QueryRow("SELECT last_cursor FROM targets WHERE target = 'main'").Scan(&cursor); err != nil {
		t.Fatalf("reading target cursor: %v", err)
	}
	if maxID <= 0 || cursor != maxID {
		t.Fatalf("max event id = %d target last_cursor = %d, want equal and positive", maxID, cursor)
	}
	var seqBefore int64
	if err := db.QueryRow("SELECT seq FROM sqlite_sequence WHERE name = 'events'").Scan(&seqBefore); err != nil {
		t.Fatalf("reading event sqlite_sequence: %v", err)
	}
	if seqBefore != maxID {
		t.Fatalf("events sqlite_sequence = %d, want %d", seqBefore, maxID)
	}

	h.Clock().Advance(31 * 24 * time.Hour)
	h.WaitCleanup()
	if after := dbConCount(t, db, "SELECT COUNT(*) FROM events"); after != 0 {
		t.Fatalf("events after cleanup = %d, want 0", after)
	}
	var cursorAfter int64
	if err := db.QueryRow("SELECT last_cursor FROM targets WHERE target = 'main'").Scan(&cursorAfter); err != nil {
		t.Fatalf("reading target cursor after cleanup: %v", err)
	}
	if cursorAfter != cursor {
		t.Fatalf("target last_cursor after cleanup = %d, want unchanged %d", cursorAfter, cursor)
	}
	var seqAfter int64
	if err := db.QueryRow("SELECT seq FROM sqlite_sequence WHERE name = 'events'").Scan(&seqAfter); err != nil {
		t.Fatalf("reading event sqlite_sequence after cleanup: %v", err)
	}
	if seqAfter < maxID {
		t.Fatalf("events sqlite_sequence after cleanup = %d, want at least %d", seqAfter, maxID)
	}

	if _, err := h.Service().Pause(ctx, train.PauseRequest{
		Target: "main", Reason: "second maintenance", RequestedBy: "ops",
	}); err != nil {
		t.Fatalf("Pause after cleanup: %v", err)
	}
	h.WaitIdle()
	if count := dbConCount(t, db, "SELECT COUNT(*) FROM events"); count != 1 {
		t.Fatalf("events after new operation = %d, want 1", count)
	}
	var newID, newCursor, newSeq int64
	if err := db.QueryRow("SELECT MAX(id) FROM events").Scan(&newID); err != nil {
		t.Fatalf("reading new event id: %v", err)
	}
	if newID <= maxID {
		t.Fatalf("new event id = %d, want greater than %d", newID, maxID)
	}
	if err := db.QueryRow("SELECT last_cursor FROM targets WHERE target = 'main'").Scan(&newCursor); err != nil {
		t.Fatalf("reading target cursor after new event: %v", err)
	}
	if newCursor != newID {
		t.Fatalf("target last_cursor after new event = %d, want %d", newCursor, newID)
	}
	if err := db.QueryRow("SELECT seq FROM sqlite_sequence WHERE name = 'events'").Scan(&newSeq); err != nil {
		t.Fatalf("reading event sqlite_sequence after new event: %v", err)
	}
	if newSeq != newID {
		t.Fatalf("events sqlite_sequence after new event = %d, want %d", newSeq, newID)
	}
	status, err := h.Service().Status(ctx, train.StatusRequest{Target: "main"})
	if err != nil {
		t.Fatalf("Status after new event: %v", err)
	}
	if status.Cursor != newID {
		t.Fatalf("status cursor = %d, want %d", status.Cursor, newID)
	}
}

func dbConSegmentState(t *testing.T, db *sql.DB, id int64) string {
	t.Helper()
	var state string
	if err := db.QueryRow("SELECT state FROM segments WHERE id = ?", id).Scan(&state); err != nil {
		t.Fatalf("reading segment %d state: %v", id, err)
	}
	return state
}
