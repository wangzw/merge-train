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
		}{{Module: ModuleName, File: "0001_init.sql"}}
		if !reflect.DeepEqual(records, wantRecords) {
			t.Errorf("applied migration records = %+v, want %+v", records, wantRecords)
		}
	}

	wantColumns := map[string][]string{
		"targets": {
			"repo", "target", "target_head", "next_base", "last_landed_head", "last_cursor",
			"observed_at", "invalid_at", "broken_at", "broken_head", "broken_detail",
			"broken_last_passed", "fix_segment_id", "paused", "paused_since", "paused_reason", "updated",
		},
		"segments": {
			"id", "repo", "target", "branch", "kind", "base", "head", "tag", "requested_by",
			"state", "check_pr", "accepted_at", "ended", "why", "accepted_failure",
			"accept_reason", "failed_at", "diff_files",
		},
		"runs": {
			"id", "segment_id", "github_run_id", "run_attempt", "url", "started", "ended",
			"verdict", "demand_json", "conclusion", "failed_jobs", "failed_tests",
		},
		"check_runs": {
			"id", "run_id", "check_run_id", "name", "app_id", "conclusion", "state",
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
