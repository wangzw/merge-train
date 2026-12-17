package train

import (
	"encoding/json"
	"io/fs"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"strings"
	"testing"

	"gorm.io/gorm"
	"gorm.io/gorm/logger"

	speedconfig "github.com/vislake/speed/pkg/config"
	jsonformat "github.com/vislake/speed/pkg/config/format/json"
	filesource "github.com/vislake/speed/pkg/config/source/file"
	"github.com/vislake/speed/pkg/core"
	"github.com/vislake/speed/pkg/db/sqlite"
)

type migrationTestColumn struct {
	Name    string `gorm:"column:name"`
	Type    string `gorm:"column:type"`
	NotNull int    `gorm:"column:notnull"`
	PK      int    `gorm:"column:pk"`
}

type migrationTestIndex struct {
	Name    string `gorm:"column:name"`
	Unique  int    `gorm:"column:unique"`
	Origin  string `gorm:"column:origin"`
	Partial int    `gorm:"column:partial"`
}

type migrationTestForeignKey struct {
	Table    string `gorm:"column:table"`
	From     string `gorm:"column:from"`
	To       string `gorm:"column:to"`
	OnDelete string `gorm:"column:on_delete"`
}

func migrationTestColumns(t *testing.T, db *gorm.DB, table string) []migrationTestColumn {
	t.Helper()
	var columns []migrationTestColumn
	if err := db.Raw("PRAGMA table_info(" + table + ")").Scan(&columns).Error; err != nil {
		t.Fatalf("reading columns of %s: %v", table, err)
	}
	return columns
}

func migrationTestIndexes(t *testing.T, db *gorm.DB, table string) []migrationTestIndex {
	t.Helper()
	var indexes []migrationTestIndex
	if err := db.Raw("PRAGMA index_list(" + table + ")").Scan(&indexes).Error; err != nil {
		t.Fatalf("reading indexes of %s: %v", table, err)
	}
	return indexes
}

func migrationTestIndexColumns(t *testing.T, db *gorm.DB, index string) []string {
	t.Helper()
	var rows []struct {
		Name string `gorm:"column:name"`
	}
	if err := db.Raw("PRAGMA index_info(" + index + ")").Scan(&rows).Error; err != nil {
		t.Fatalf("reading columns of index %s: %v", index, err)
	}
	names := make([]string, 0, len(rows))
	for _, row := range rows {
		names = append(names, row.Name)
	}
	return names
}

func migrationTestForeignKeys(t *testing.T, db *gorm.DB, table string) []migrationTestForeignKey {
	t.Helper()
	var keys []migrationTestForeignKey
	if err := db.Raw("PRAGMA foreign_key_list(" + table + ")").Scan(&keys).Error; err != nil {
		t.Fatalf("reading foreign keys of %s: %v", table, err)
	}
	return keys
}

func migrationTestHasIndex(t *testing.T, db *gorm.DB, table string, columns []string, unique, partial bool) bool {
	t.Helper()
	for _, index := range migrationTestIndexes(t, db, table) {
		if unique && index.Unique != 1 {
			continue
		}
		if !unique && index.Unique != 0 {
			continue
		}
		if partial && index.Partial != 1 {
			continue
		}
		if !partial && index.Partial != 0 {
			continue
		}
		if reflect.DeepEqual(migrationTestIndexColumns(t, db, index.Name), columns) {
			return true
		}
	}
	return false
}

func runSpeedMigrations(t *testing.T, dsn string) {
	t.Helper()
	locator := filepath.Join(t.TempDir(), "config.json")
	body, err := json.Marshal(map[string]any{
		"db": map[string]any{"sqlite": map[string]any{"dsn": dsn}},
	})
	if err != nil {
		t.Fatalf("encoding the migration configuration: %v", err)
	}
	if err := os.WriteFile(locator, body, 0o600); err != nil {
		t.Fatalf("writing the migration configuration: %v", err)
	}
	reg := core.New()
	reg.Register(speedconfig.Module())
	reg.Register(jsonformat.Module())
	reg.Register(filesource.Module())
	reg.Register(core.Module{
		Name: "migration-test-host",
		Resources: []any{speedconfig.HostIdentity{
			Prefix:         "MERGETRAINMIGRATIONTEST",
			DefaultLocator: "file://" + locator,
		}},
	})
	reg.Register(sqlite.Module())
	reg.Register(Module())
	reader, err := speedconfig.Load(t.Context(), reg, nil)
	if err != nil {
		t.Fatalf("loading the migration configuration: %v", err)
	}
	reg.Supply(reader, speedconfig.ModuleName)
	if err := reg.Drive(t.Context(), core.Drive{
		Depth:        core.StageMigrate,
		Participants: []string{sqlite.ModuleName},
		DeclaringOnly: []core.Declaration{
			{Name: ModuleName, AllResources: true},
		},
	}); err != nil {
		t.Fatalf("applying migrations through speed db migrations: %v", err)
	}
}

// TestMigrationCreatesTablesConstraintsAndIndexes checks that the initial migration creates every table, column, constraint and index.
func TestMigrationCreatesTablesConstraintsAndIndexes(t *testing.T) {
	resource := migrationsResource()
	if _, err := fs.Stat(resource.FS, "sqlite/0001_init.sql"); err != nil {
		t.Fatalf("the migration set does not hold sqlite/0001_init.sql: %v", err)
	}

	db := newStoreTestDB(t)

	var tableRows []struct {
		Name string `gorm:"column:name"`
	}
	if err := db.Raw("SELECT name FROM sqlite_master WHERE type = 'table' AND name NOT LIKE 'sqlite_%' ORDER BY name").
		Scan(&tableRows).Error; err != nil {
		t.Fatalf("listing tables: %v", err)
	}
	var tables []string
	for _, row := range tableRows {
		tables = append(tables, row.Name)
	}
	wantTables := []string{"actions", "check_runs", "db_migrations", "events", "failures", "runs", "segments", "targets"}
	if !reflect.DeepEqual(tables, wantTables) {
		t.Errorf("tables = %v, want %v", tables, wantTables)
	}
	var records []struct {
		Module string `gorm:"column:module"`
		File   string `gorm:"column:file"`
	}
	if err := db.Raw("SELECT module, file FROM db_migrations ORDER BY module, file").Scan(&records).Error; err != nil {
		t.Errorf("reading applied migration records from speed's db_migrations table: %v", err)
	} else {
		wantRecords := []struct {
			Module string `gorm:"column:module"`
			File   string `gorm:"column:file"`
		}{
			{Module: ModuleName, File: "0001_init.sql"},
			{Module: ModuleName, File: "0002_check_runs_segment.sql"},
			{Module: ModuleName, File: "0003_targets_cleaned_event_id.sql"},
		}
		if !reflect.DeepEqual(records, wantRecords) {
			t.Errorf("applied migration records = %+v, want %+v", records, wantRecords)
		}
	}

	wantColumns := map[string][]string{
		"targets": {
			"repo", "target", "target_head", "next_base", "last_landed_head", "last_cursor",
			"cleaned_event_id", "observed_at", "invalid_at", "broken_at", "broken_head", "broken_detail",
			"broken_last_passed", "fix_segment_id", "paused", "paused_since", "paused_reason", "updated",
		},
		"segments": {
			"id", "repo", "target", "branch", "kind", "base", "head", "tag", "requested_by",
			"state", "check_pr", "accepted_at", "ended", "why", "accepted_failure",
			"accept_reason", "failed_at", "diff_files", "check_wait_count", "check_wait_names",
		},
		"runs": {
			"id", "segment_id", "github_run_id", "run_attempt", "url", "started", "ended",
			"verdict", "demand_json", "conclusion", "failed_jobs", "failed_tests",
		},
		"check_runs": {
			"id", "run_id", "segment_id", "check_run_id", "name", "app_id", "conclusion", "state",
			"started", "completed",
		},
		"failures": {
			"id", "segment_id", "run_id", "source", "check_name", "app_id", "context",
			"test", "job", "conclusion", "state", "log_url", "target_url", "evidence",
			"diff_files_json", "diff_file_count",
		},
		"actions": {
			"id", "repo", "target", "kind", "intent", "result", "status", "created", "finished",
		},
		"events": {
			"id", "repo", "target", "at", "type", "payload",
		},
	}
	for table, want := range wantColumns {
		var got []string
		columns := migrationTestColumns(t, db, table)
		for _, column := range columns {
			got = append(got, column.Name)
		}
		sort.Strings(got)
		wantSorted := append([]string(nil), want...)
		sort.Strings(wantSorted)
		if !reflect.DeepEqual(got, wantSorted) {
			t.Errorf("columns of %s = %v, want %v", table, got, wantSorted)
		}
	}

	columnsOf := func(table string) map[string]migrationTestColumn {
		out := make(map[string]migrationTestColumn)
		for _, column := range migrationTestColumns(t, db, table) {
			out[column.Name] = column
		}
		return out
	}
	if column := columnsOf("failures")["run_id"]; column.NotNull != 0 {
		t.Errorf("failures.run_id is NOT NULL, want nullable for commit status failures")
	}
	if column := columnsOf("check_runs")["run_id"]; column.NotNull != 0 {
		t.Errorf("check_runs.run_id is NOT NULL, want nullable for non-Actions check runs")
	}
	if column := columnsOf("check_runs")["segment_id"]; column.NotNull == 0 {
		t.Errorf("check_runs.segment_id is nullable, want NOT NULL")
	}
	if column := columnsOf("events")["id"]; column.PK != 1 {
		t.Errorf("events.id is not the primary key: %+v", column)
	}
	if column := columnsOf("segments")["id"]; column.PK != 1 {
		t.Errorf("segments.id is not the primary key: %+v", column)
	}

	indexChecks := []struct {
		table   string
		columns []string
		unique  bool
		partial bool
	}{
		{"targets", []string{"repo", "target"}, true, false},
		{"segments", []string{"repo", "branch"}, true, true},
		{"segments", []string{"target", "state", "id"}, false, false},
		{"segments", []string{"ended"}, false, false},
		{"runs", []string{"github_run_id", "run_attempt"}, true, false},
		{"runs", []string{"segment_id"}, false, false},
		{"runs", []string{"started"}, false, false},
		{"runs", []string{"ended"}, false, false},
		{"check_runs", []string{"run_id", "check_run_id"}, true, false},
		{"check_runs", []string{"check_run_id"}, true, false},
		{"check_runs", []string{"segment_id"}, false, false},
		{"check_runs", []string{"run_id"}, false, false},
		{"check_runs", []string{"name", "completed"}, false, false},
		{"failures", []string{"run_id"}, false, false},
		{"failures", []string{"segment_id"}, false, false},
		{"actions", []string{"status", "created"}, false, false},
		{"events", []string{"target", "id"}, false, false},
		{"events", []string{"at"}, false, false},
	}
	for _, check := range indexChecks {
		if !migrationTestHasIndex(t, db, check.table, check.columns, check.unique, check.partial) {
			t.Errorf("%s has no index on %v (unique=%v partial=%v)", check.table, check.columns, check.unique, check.partial)
		}
	}

	var eventsSQL string
	if err := db.Raw("SELECT sql FROM sqlite_master WHERE type = 'table' AND name = 'events'").
		Row().Scan(&eventsSQL); err != nil {
		t.Fatalf("reading events table SQL: %v", err)
	}
	if !strings.Contains(strings.ToUpper(eventsSQL), "AUTOINCREMENT") {
		t.Errorf("events.id is not declared INTEGER PRIMARY KEY AUTOINCREMENT: %s", eventsSQL)
	}

	foreignKeys := []struct {
		table    string
		from     string
		toTable  string
		toColumn string
	}{
		{"runs", "segment_id", "segments", "id"},
		{"check_runs", "run_id", "runs", "id"},
		{"check_runs", "segment_id", "segments", "id"},
		{"failures", "segment_id", "segments", "id"},
		{"failures", "run_id", "runs", "id"},
	}
	for _, want := range foreignKeys {
		found := false
		for _, key := range migrationTestForeignKeys(t, db, want.table) {
			if key.From == want.from && key.Table == want.toTable && key.To == want.toColumn && strings.EqualFold(key.OnDelete, "CASCADE") {
				found = true
				break
			}
		}
		if !found {
			t.Errorf("%s.%s has no ON DELETE CASCADE foreign key to %s.%s", want.table, want.from, want.toTable, want.toColumn)
		}
	}
	if keys := migrationTestForeignKeys(t, db, "actions"); len(keys) != 0 {
		t.Errorf("actions declares foreign keys %v, want none", keys)
	}
	if keys := migrationTestForeignKeys(t, db, "segments"); len(keys) != 0 {
		t.Errorf("segments declares foreign keys %v, want none", keys)
	}
	var foreignKeysOn int
	if err := db.Raw("PRAGMA foreign_keys").Row().Scan(&foreignKeysOn); err != nil {
		t.Fatalf("reading foreign_keys pragma: %v", err)
	}
	if foreignKeysOn != 1 {
		t.Fatalf("foreign_keys = %d, want 1 for the migration test connection", foreignKeysOn)
	}
}

// TestMigration0002BackfillsCheckRunsSegment checks upgrading existing check_runs backfills segment_id and cascades deletes.
func TestMigration0002BackfillsCheckRunsSegment(t *testing.T) {
	dsn := filepath.Join(t.TempDir(), "upgrade.db") + "?_pragma=foreign_keys(1)"
	db, err := gorm.Open(sqlite.Dialector(dsn), &gorm.Config{Logger: logger.Discard})
	if err != nil {
		t.Fatalf("opening upgrade database: %v", err)
	}
	pool, err := db.DB()
	if err != nil {
		t.Fatalf("reaching upgrade pool: %v", err)
	}
	t.Cleanup(func() { _ = pool.Close() })

	resource := migrationsResource()
	apply := func(name string) {
		raw, err := fs.ReadFile(resource.FS, "sqlite/"+name)
		if err != nil {
			t.Fatalf("reading migration %s: %v", name, err)
		}
		for _, statement := range strings.Split(string(raw), ";") {
			statement = strings.TrimSpace(statement)
			if statement == "" {
				continue
			}
			if err := db.Exec(statement).Error; err != nil {
				t.Fatalf("applying %s statement %q: %v", name, statement, err)
			}
		}
	}
	apply("0001_init.sql")
	branch := "train/main/upgrade"
	if err := db.Exec(`INSERT INTO segments (repo, target, branch, kind, base, head, requested_by, state, accepted_at)
		VALUES ('acme/app', 'main', ?, 'segment', 'base', 'head', 'tester', 'checking', '2026-12-14T09:00:00Z')`, branch).Error; err != nil {
		t.Fatalf("inserting legacy segment: %v", err)
	}
	var segID int64
	if err := db.Raw("SELECT id FROM segments WHERE branch = ?", branch).Scan(&segID).Error; err != nil || segID == 0 {
		t.Fatalf("loading legacy segment: id=%d err=%v", segID, err)
	}
	if err := db.Exec(`INSERT INTO runs (segment_id, github_run_id, run_attempt) VALUES (?, 8001, 1)`, segID).Error; err != nil {
		t.Fatalf("inserting legacy run: %v", err)
	}
	var runID int64
	if err := db.Raw("SELECT id FROM runs WHERE github_run_id = 8001").Scan(&runID).Error; err != nil || runID == 0 {
		t.Fatalf("loading legacy run: id=%d err=%v", runID, err)
	}
	if err := db.Exec(`INSERT INTO check_runs (run_id, check_run_id, name, app_id, conclusion, state, started, completed)
		VALUES (?, 7101, 'unit', 1, 'failure', 'completed', '2026-12-14T08:58:40Z', '2026-12-14T09:00:00Z')`, runID).Error; err != nil {
		t.Fatalf("inserting legacy check run: %v", err)
	}
	apply("0002_check_runs_segment.sql")

	var backfilled struct {
		RunID      *int64 `gorm:"column:run_id"`
		SegmentID  int64  `gorm:"column:segment_id"`
		CheckRunID int64  `gorm:"column:check_run_id"`
		Name       string `gorm:"column:name"`
	}
	if err := db.Raw("SELECT run_id, segment_id, check_run_id, name FROM check_runs WHERE check_run_id = 7101").Take(&backfilled).Error; err != nil {
		t.Fatalf("loading backfilled check run: %v", err)
	}
	if backfilled.RunID == nil || *backfilled.RunID != runID || backfilled.SegmentID != segID || backfilled.Name != "unit" {
		t.Fatalf("backfilled check run = %+v, want run %d segment %d name unit", backfilled, runID, segID)
	}
	if err := db.Exec(`INSERT INTO check_runs (run_id, segment_id, check_run_id, name, app_id, conclusion, state, started, completed)
		VALUES (NULL, ?, 7102, 'external', 42, 'success', 'completed', '2026-12-14T08:58:40Z', '2026-12-14T09:00:00Z')`, segID).Error; err != nil {
		t.Fatalf("inserting non-Actions check run: %v", err)
	}
	if err := db.Exec("DELETE FROM segments WHERE id = ?", segID).Error; err != nil {
		t.Fatalf("deleting segment for cascade: %v", err)
	}
	var remaining int64
	if err := db.Raw("SELECT COUNT(*) FROM check_runs WHERE segment_id = ?", segID).Scan(&remaining).Error; err != nil {
		t.Fatalf("counting cascaded check runs: %v", err)
	}
	if remaining != 0 {
		t.Fatalf("check runs after segment delete = %d, want 0", remaining)
	}
}

// TestMigration0003BackfillsCleanedEventID checks upgrading a 0002 database initializes each target conservatively from its retained events or last cursor.
func TestMigration0003BackfillsCleanedEventID(t *testing.T) {
	dsn := filepath.Join(t.TempDir(), "upgrade.db") + "?_pragma=foreign_keys(1)"
	db, err := gorm.Open(sqlite.Dialector(dsn), &gorm.Config{Logger: logger.Discard})
	if err != nil {
		t.Fatalf("opening upgrade database: %v", err)
	}
	pool, err := db.DB()
	if err != nil {
		t.Fatalf("reaching upgrade pool: %v", err)
	}
	t.Cleanup(func() { _ = pool.Close() })

	resource := migrationsResource()
	apply := func(name string) {
		t.Helper()
		raw, err := fs.ReadFile(resource.FS, "sqlite/"+name)
		if err != nil {
			t.Fatalf("reading migration %s: %v", name, err)
		}
		for _, statement := range strings.Split(string(raw), ";") {
			statement = strings.TrimSpace(statement)
			if statement == "" {
				continue
			}
			if err := db.Exec(statement).Error; err != nil {
				t.Fatalf("applying %s statement %q: %v", name, statement, err)
			}
		}
	}
	apply("0001_init.sql")
	apply("0002_check_runs_segment.sql")

	updated := "2026-12-14T09:00:00Z"
	for _, row := range []struct {
		target     string
		lastCursor int64
	}{
		{target: "prior-clean", lastCursor: 9},
		{target: "with-events", lastCursor: 7},
		{target: "empty", lastCursor: 11},
	} {
		if err := db.Exec(`INSERT INTO targets (repo, target, last_cursor, updated) VALUES ('acme/app', ?, ?, ?)`,
			row.target, row.lastCursor, updated).Error; err != nil {
			t.Fatalf("inserting target %s: %v", row.target, err)
		}
	}
	insertEvents := func(target string, count int) {
		t.Helper()
		for i := 0; i < count; i++ {
			if err := db.Exec(`INSERT INTO events (repo, target, at, type, payload) VALUES ('acme/app', ?, ?, 'target_paused', '{}')`,
				target, updated).Error; err != nil {
				t.Fatalf("inserting event for %s: %v", target, err)
			}
		}
	}
	insertEvents("prior-clean", 5)
	if err := db.Exec("DELETE FROM events WHERE repo = 'acme/app' AND target = 'prior-clean'").Error; err != nil {
		t.Fatalf("cleaning prior-clean events: %v", err)
	}
	insertEvents("with-events", 2)
	insertEvents("prior-clean", 2)
	insertEvents("empty", 2)
	if err := db.Exec("DELETE FROM events WHERE repo = 'acme/app' AND target = 'empty'").Error; err != nil {
		t.Fatalf("cleaning empty-target events: %v", err)
	}

	apply("0003_targets_cleaned_event_id.sql")

	columns := map[string]migrationTestColumn{}
	for _, column := range migrationTestColumns(t, db, "targets") {
		columns[column.Name] = column
	}
	cleanedColumn, ok := columns["cleaned_event_id"]
	if !ok {
		t.Fatal("targets.cleaned_event_id is missing after migration 0003")
	}
	if cleanedColumn.NotNull != 1 {
		t.Errorf("targets.cleaned_event_id NotNull = %d, want 1", cleanedColumn.NotNull)
	}

	got := map[string]int64{}
	rows, err := db.Raw("SELECT target, cleaned_event_id FROM targets WHERE target IN ('prior-clean', 'with-events', 'empty')").Rows()
	if err != nil {
		t.Fatalf("reading migrated cleaned_event_id values: %v", err)
	}
	for rows.Next() {
		var target string
		var cleaned int64
		if err := rows.Scan(&target, &cleaned); err != nil {
			_ = rows.Close()
			t.Fatalf("scanning migrated cleaned_event_id: %v", err)
		}
		got[target] = cleaned
	}
	if err := rows.Close(); err != nil {
		t.Fatalf("closing migrated target rows: %v", err)
	}
	want := map[string]int64{
		"prior-clean": 7,
		"with-events": 5,
		"empty":       11,
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("migrated cleaned_event_id = %v, want %v", got, want)
	}

	if err := db.Exec(`INSERT INTO targets (repo, target, last_cursor, updated) VALUES ('acme/app', 'fresh', 0, ?)`, updated).Error; err != nil {
		t.Fatalf("inserting target after migration: %v", err)
	}
	var fresh int64
	if err := db.Raw("SELECT cleaned_event_id FROM targets WHERE target = 'fresh'").Row().Scan(&fresh); err != nil {
		t.Fatalf("reading fresh target cleaned_event_id: %v", err)
	}
	if fresh != 0 {
		t.Errorf("fresh target cleaned_event_id = %d, want 0", fresh)
	}
}
