package host

import (
	"database/sql"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/vislake/speed/pkg/db"
)

func backupTestDSN(path string, pragmas ...string) string {
	locator := url.URL{Scheme: "file", Path: path}
	dsn := locator.String()
	for _, pragma := range pragmas {
		if strings.Contains(dsn, "?") {
			dsn += "&"
		} else {
			dsn += "?"
		}
		dsn += "_pragma=" + pragma
	}
	return dsn
}

func backupTestOpen(t *testing.T, path string, pragmas ...string) *sql.DB {
	t.Helper()
	conn, err := sql.Open("speed-db-sqlite", backupTestDSN(path, pragmas...))
	if err != nil {
		t.Fatalf("sql.Open(%q): %v", path, err)
	}
	conn.SetMaxOpenConns(1)
	return conn
}

func backupTestSeed(t *testing.T, path string) {
	t.Helper()
	conn := backupTestOpen(t, path, "busy_timeout(5000)")
	defer conn.Close()
	if _, err := conn.Exec("CREATE TABLE items (id INTEGER PRIMARY KEY, name TEXT NOT NULL)"); err != nil {
		t.Fatalf("creating items table: %v", err)
	}
	if _, err := conn.Exec("INSERT INTO items (id, name) VALUES (1, 'alpha')"); err != nil {
		t.Fatalf("inserting seed row: %v", err)
	}
}

func backupTestQueryNames(path string) ([]string, error) {
	conn, err := sql.Open("speed-db-sqlite", backupTestDSN(path, "busy_timeout(5000)"))
	if err != nil {
		return nil, err
	}
	defer conn.Close()
	rows, err := conn.Query("SELECT name FROM items ORDER BY id")
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var names []string
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			return nil, err
		}
		names = append(names, name)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return names, nil
}

func backupTestAssertFailure(t *testing.T, err error, identifier string) {
	t.Helper()
	if err == nil {
		t.Fatalf("error = nil, want %s", identifier)
	}
	var identified interface{ identifier() string }
	if !errors.As(err, &identified) {
		t.Fatalf("error %v (%T) does not expose identifier()", err, err)
	}
	if got := identified.identifier(); got != identifier {
		t.Errorf("identifier = %q, want %q", got, identifier)
	}
	if !strings.HasPrefix(err.Error(), identifier+": ") {
		t.Errorf("error text = %q, want prefix %q", err.Error(), identifier+": ")
	}
}

// TestBackupSkipsWhenDatabaseMissing checks that no backup directory or file is created without state.db.
func TestBackupSkipsWhenDatabaseMissing(t *testing.T) {
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "state.db")
	fingerprintPath := filepath.Join(dir, "schema.fingerprint")
	backupDir := filepath.Join(dir, "backups")
	now := time.Date(2026, 1, 4, 0, 0, 0, 0, time.UTC)

	got, err := maybeBackupDatabase(dbPath, fingerprintPath, backupDir, 5, now, "sha256:current")
	if err != nil {
		t.Fatalf("maybeBackupDatabase() error = %v", err)
	}
	if got != "" {
		t.Errorf("backupPath = %q, want empty", got)
	}
	if _, statErr := os.Stat(backupDir); !errors.Is(statErr, os.ErrNotExist) {
		t.Errorf("backup directory stat = %v, want not exist", statErr)
	}
}

// TestBackupSkipsWhenFingerprintMatches checks that an existing database with the same fingerprint is not backed up.
func TestBackupSkipsWhenFingerprintMatches(t *testing.T) {
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "state.db")
	fingerprintPath := filepath.Join(dir, "schema.fingerprint")
	backupDir := filepath.Join(dir, "backups")
	backupTestSeed(t, dbPath)
	if err := writeFingerprint(fingerprintPath, "sha256:current"); err != nil {
		t.Fatalf("writeFingerprint() error = %v", err)
	}
	if err := os.MkdirAll(backupDir, 0o755); err != nil {
		t.Fatalf("creating backup directory: %v", err)
	}

	got, err := maybeBackupDatabase(dbPath, fingerprintPath, backupDir, 5, time.Date(2026, 1, 4, 0, 0, 0, 0, time.UTC), "sha256:current")
	if err != nil {
		t.Fatalf("maybeBackupDatabase() error = %v", err)
	}
	if got != "" {
		t.Errorf("backupPath = %q, want empty", got)
	}
	entries, err := os.ReadDir(backupDir)
	if err != nil {
		t.Fatalf("reading backup directory: %v", err)
	}
	if len(entries) != 0 {
		t.Errorf("backup directory entries = %v, want empty", entries)
	}
}

// TestBackupWhenFingerprintMissingEmptyOrDifferent checks backup creation, permissions, UTC naming and contents.
func TestBackupWhenFingerprintMissingEmptyOrDifferent(t *testing.T) {
	now := time.Date(2026, 12, 14, 10, 15, 0, 0, time.FixedZone("CST", 8*60*60))
	const wantName = "state-20261214T021500Z.db"
	cases := []struct {
		name    string
		write   bool
		content string
	}{
		{name: "missing"},
		{name: "empty", write: true},
		{name: "blank", write: true, content: "\n"},
		{name: "different", write: true, content: "sha256:other\n"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			dbPath := filepath.Join(dir, "state.db")
			fingerprintPath := filepath.Join(dir, "schema.fingerprint")
			backupDir := filepath.Join(dir, "backups")
			backupTestSeed(t, dbPath)
			if tc.write {
				if err := os.WriteFile(fingerprintPath, []byte(tc.content), 0o644); err != nil {
					t.Fatalf("writing fingerprint file: %v", err)
				}
			}

			got, err := maybeBackupDatabase(dbPath, fingerprintPath, backupDir, 5, now, "sha256:current")
			if err != nil {
				t.Fatalf("maybeBackupDatabase() error = %v", err)
			}
			wantPath := filepath.Join(backupDir, wantName)
			if got != wantPath {
				t.Fatalf("backupPath = %q, want %q", got, wantPath)
			}
			info, err := os.Stat(got)
			if err != nil {
				t.Fatalf("stat backup: %v", err)
			}
			if info.Mode().Perm() != 0o600 {
				t.Errorf("backup permissions = %#o, want %#o", info.Mode().Perm(), 0o600)
			}
			stamp := strings.TrimSuffix(strings.TrimPrefix(filepath.Base(got), "state-"), ".db")
			parsed, err := time.Parse("20060102T150405Z", stamp)
			if err != nil {
				t.Fatalf("backup timestamp %q is not UTC basic format: %v", stamp, err)
			}
			if !parsed.Equal(now.UTC().Truncate(time.Second)) {
				t.Errorf("backup timestamp = %v, want %v", parsed, now.UTC())
			}
			names, err := backupTestQueryNames(got)
			if err != nil {
				t.Fatalf("reading backup database: %v", err)
			}
			if !slices.Equal(names, []string{"alpha"}) {
				t.Errorf("backup rows = %v, want [alpha]", names)
			}
			entries, err := os.ReadDir(backupDir)
			if err != nil {
				t.Fatalf("reading backup directory: %v", err)
			}
			if len(entries) != 1 || entries[0].Name() != wantName {
				t.Errorf("backup directory entries = %v, want only %s", entries, wantName)
			}
		})
	}
}

// TestBackupIncludesCommittedWALExcludesUncommitted checks snapshot contents when committed and uncommitted WAL data exist.
func TestBackupIncludesCommittedWALExcludesUncommitted(t *testing.T) {
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "state.db")
	fingerprintPath := filepath.Join(dir, "schema.fingerprint")
	backupDir := filepath.Join(dir, "backups")

	writer := backupTestOpen(t, dbPath, "busy_timeout(5000)", "journal_mode(WAL)", "wal_autocheckpoint(0)")
	defer writer.Close()
	if _, err := writer.Exec("CREATE TABLE items (id INTEGER PRIMARY KEY, name TEXT NOT NULL)"); err != nil {
		t.Fatalf("creating items table: %v", err)
	}
	if _, err := writer.Exec("INSERT INTO items (id, name) VALUES (1, 'committed')"); err != nil {
		t.Fatalf("inserting committed row: %v", err)
	}
	walInfo, err := os.Stat(dbPath + "-wal")
	if err != nil {
		t.Fatalf("stat WAL: %v", err)
	}
	if walInfo.Size() == 0 {
		t.Fatal("WAL file is empty, want committed row written to WAL")
	}

	mainCopyPath := filepath.Join(t.TempDir(), "state.db")
	mainBytes, err := os.ReadFile(dbPath)
	if err != nil {
		t.Fatalf("reading main database file: %v", err)
	}
	if err := os.WriteFile(mainCopyPath, mainBytes, 0o600); err != nil {
		t.Fatalf("writing main database copy: %v", err)
	}
	if names, err := backupTestQueryNames(mainCopyPath); err == nil && slices.Contains(names, "committed") {
		t.Fatal("main file alone contains the committed row; test requires data only in WAL")
	}

	tx, err := writer.Begin()
	if err != nil {
		t.Fatalf("beginning uncommitted transaction: %v", err)
	}
	defer tx.Rollback()
	if _, err := tx.Exec("INSERT INTO items (id, name) VALUES (2, 'uncommitted')"); err != nil {
		t.Fatalf("inserting uncommitted row: %v", err)
	}

	now := time.Date(2026, 12, 14, 10, 15, 0, 0, time.UTC)
	got, err := maybeBackupDatabase(dbPath, fingerprintPath, backupDir, 5, now, "sha256:current")
	if err != nil {
		t.Fatalf("maybeBackupDatabase() error = %v", err)
	}
	if got == "" {
		t.Fatal("backupPath is empty, want backup file")
	}
	names, err := backupTestQueryNames(got)
	if err != nil {
		t.Fatalf("reading backup database: %v", err)
	}
	if !slices.Equal(names, []string{"committed"}) {
		t.Errorf("backup rows = %v, want [committed]", names)
	}
	entries, err := os.ReadDir(backupDir)
	if err != nil {
		t.Fatalf("reading backup directory: %v", err)
	}
	if len(entries) != 1 || entries[0].Name() != filepath.Base(got) {
		t.Errorf("backup directory entries = %v, want only %s", entries, filepath.Base(got))
	}
}

// TestBackupRetention checks that only the newest keep state-*.db backups remain.
func TestBackupRetention(t *testing.T) {
	cases := []struct {
		name     string
		keep     int
		existing []string
		want     []string
	}{
		{
			name:     "keep two of four",
			keep:     2,
			existing: []string{"state-20260101T000000Z.db", "state-20260102T000000Z.db", "state-20260103T000000Z.db"},
			want:     []string{"state-20260103T000000Z.db", "state-20260104T000000Z.db"},
		},
		{
			name:     "keep one",
			keep:     1,
			existing: []string{"state-20260101T000000Z.db", "state-20260103T000000Z.db"},
			want:     []string{"state-20260104T000000Z.db"},
		},
		{
			name:     "keep more than present",
			keep:     5,
			existing: []string{"state-20260101T000000Z.db"},
			want:     []string{"state-20260101T000000Z.db", "state-20260104T000000Z.db"},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			dbPath := filepath.Join(dir, "state.db")
			fingerprintPath := filepath.Join(dir, "schema.fingerprint")
			backupDir := filepath.Join(dir, "backups")
			backupTestSeed(t, dbPath)
			if err := os.MkdirAll(backupDir, 0o755); err != nil {
				t.Fatalf("creating backup directory: %v", err)
			}
			for _, name := range tc.existing {
				if err := os.WriteFile(filepath.Join(backupDir, name), []byte("old backup"), 0o600); err != nil {
					t.Fatalf("writing old backup %q: %v", name, err)
				}
			}
			for _, name := range []string{"notes.txt", "state-backup.json"} {
				if err := os.WriteFile(filepath.Join(backupDir, name), []byte("keep"), 0o600); err != nil {
					t.Fatalf("writing non-backup file %q: %v", name, err)
				}
			}

			now := time.Date(2026, 1, 4, 0, 0, 0, 0, time.UTC)
			got, err := maybeBackupDatabase(dbPath, fingerprintPath, backupDir, tc.keep, now, "sha256:current")
			if err != nil {
				t.Fatalf("maybeBackupDatabase() error = %v", err)
			}
			wantPath := filepath.Join(backupDir, "state-20260104T000000Z.db")
			if got != wantPath {
				t.Fatalf("backupPath = %q, want %q", got, wantPath)
			}
			entries, err := os.ReadDir(backupDir)
			if err != nil {
				t.Fatalf("reading backup directory: %v", err)
			}
			var stateNames, otherNames []string
			for _, entry := range entries {
				name := entry.Name()
				if strings.HasPrefix(name, "state-") && strings.HasSuffix(name, ".db") {
					stateNames = append(stateNames, name)
				} else {
					otherNames = append(otherNames, name)
				}
			}
			sort.Strings(stateNames)
			if !slices.Equal(stateNames, tc.want) {
				t.Errorf("state backups = %v, want %v", stateNames, tc.want)
			}
			sort.Strings(otherNames)
			if !slices.Equal(otherNames, []string{"notes.txt", "state-backup.json"}) {
				t.Errorf("non-backup files = %v, want [notes.txt state-backup.json]", otherNames)
			}
		})
	}
}

// TestBackupSameSecondCollisionPreservesExisting checks a same-second backup refuses to overwrite an existing snapshot.
func TestBackupSameSecondCollisionPreservesExisting(t *testing.T) {
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "state.db")
	fingerprintPath := filepath.Join(dir, "schema.fingerprint")
	backupDir := filepath.Join(dir, "backups")
	backupTestSeed(t, dbPath)
	if err := os.MkdirAll(backupDir, 0o755); err != nil {
		t.Fatalf("creating backup directory: %v", err)
	}
	now := time.Date(2026, 1, 4, 0, 0, 0, 0, time.UTC)
	existingPath := filepath.Join(backupDir, "state-20260104T000000Z.db")
	existing := []byte("existing snapshot")
	if err := os.WriteFile(existingPath, existing, 0o600); err != nil {
		t.Fatalf("writing existing backup: %v", err)
	}

	got, err := maybeBackupDatabase(dbPath, fingerprintPath, backupDir, 5, now, "sha256:current")
	if got != "" {
		t.Errorf("backupPath = %q, want empty", got)
	}
	backupTestAssertFailure(t, err, "backup-failed")
	if !strings.Contains(err.Error(), existingPath) {
		t.Errorf("error text %q does not name existing backup %q", err.Error(), existingPath)
	}
	if data := backupTestReadFile(t, existingPath); !slices.Equal(data, existing) {
		t.Errorf("existing backup content = %q, want %q", data, existing)
	}
	entries, readErr := os.ReadDir(backupDir)
	if readErr != nil {
		t.Fatalf("reading backup directory: %v", readErr)
	}
	if len(entries) != 1 || entries[0].Name() != filepath.Base(existingPath) {
		t.Errorf("backup directory entries = %v, want only %s", entries, filepath.Base(existingPath))
	}
}

// TestBackupPruneProtectsNewBackupFromFutureTimestamps checks retention keeps the returned backup even when existing names sort later.
func TestBackupPruneProtectsNewBackupFromFutureTimestamps(t *testing.T) {
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "state.db")
	fingerprintPath := filepath.Join(dir, "schema.fingerprint")
	backupDir := filepath.Join(dir, "backups")
	backupTestSeed(t, dbPath)
	if err := os.MkdirAll(backupDir, 0o755); err != nil {
		t.Fatalf("creating backup directory: %v", err)
	}
	futurePath := filepath.Join(backupDir, "state-20990101T000000Z.db")
	if err := os.WriteFile(futurePath, []byte("future backup"), 0o600); err != nil {
		t.Fatalf("writing future backup: %v", err)
	}
	now := time.Date(2026, 1, 4, 0, 0, 0, 0, time.UTC)

	got, err := maybeBackupDatabase(dbPath, fingerprintPath, backupDir, 1, now, "sha256:current")
	if err != nil {
		t.Fatalf("maybeBackupDatabase() error = %v", err)
	}
	wantPath := filepath.Join(backupDir, "state-20260104T000000Z.db")
	if got != wantPath {
		t.Fatalf("backupPath = %q, want %q", got, wantPath)
	}
	if _, statErr := os.Stat(got); statErr != nil {
		t.Fatalf("stat returned backup %q: %v", got, statErr)
	}
	names, queryErr := backupTestQueryNames(got)
	if queryErr != nil {
		t.Fatalf("reading returned backup database: %v", queryErr)
	}
	if !slices.Equal(names, []string{"alpha"}) {
		t.Errorf("backup rows = %v, want [alpha]", names)
	}
	entries, readErr := os.ReadDir(backupDir)
	if readErr != nil {
		t.Fatalf("reading backup directory: %v", readErr)
	}
	if len(entries) != 1 || entries[0].Name() != filepath.Base(wantPath) {
		t.Errorf("backup directory entries = %v, want only %s", entries, filepath.Base(wantPath))
	}
}

// TestBackupSyncsDirectoryAfterRename checks the backup directory is flushed after the snapshot is renamed into place.
func TestBackupSyncsDirectoryAfterRename(t *testing.T) {
	t.Run("syncs directory with final backup present", func(t *testing.T) {
		dir := t.TempDir()
		dbPath := filepath.Join(dir, "state.db")
		fingerprintPath := filepath.Join(dir, "schema.fingerprint")
		backupDir := filepath.Join(dir, "backups")
		backupTestSeed(t, dbPath)

		original := backupSyncDir
		t.Cleanup(func() { backupSyncDir = original })
		var syncedDirs []string
		var entriesAtSync []string
		backupSyncDir = func(path string) error {
			syncedDirs = append(syncedDirs, path)
			entries, err := os.ReadDir(path)
			if err != nil {
				return err
			}
			for _, entry := range entries {
				entriesAtSync = append(entriesAtSync, entry.Name())
			}
			return original(path)
		}

		now := time.Date(2026, 1, 4, 0, 0, 0, 0, time.UTC)
		got, err := maybeBackupDatabase(dbPath, fingerprintPath, backupDir, 5, now, "sha256:current")
		if err != nil {
			t.Fatalf("maybeBackupDatabase() error = %v", err)
		}
		if len(syncedDirs) != 1 || syncedDirs[0] != backupDir {
			t.Fatalf("synced directories = %v, want [%s]", syncedDirs, backupDir)
		}
		wantName := filepath.Base(got)
		if !slices.Contains(entriesAtSync, wantName) {
			t.Errorf("entries during directory sync = %v, want %s already renamed", entriesAtSync, wantName)
		}
	})

	t.Run("directory sync failure reports backup-failed", func(t *testing.T) {
		dir := t.TempDir()
		dbPath := filepath.Join(dir, "state.db")
		fingerprintPath := filepath.Join(dir, "schema.fingerprint")
		backupDir := filepath.Join(dir, "backups")
		backupTestSeed(t, dbPath)

		original := backupSyncDir
		t.Cleanup(func() { backupSyncDir = original })
		syncErr := errors.New("sync failed")
		backupSyncDir = func(string) error { return syncErr }

		got, err := maybeBackupDatabase(dbPath, fingerprintPath, backupDir, 5, time.Date(2026, 1, 4, 0, 0, 0, 0, time.UTC), "sha256:current")
		if got != "" {
			t.Errorf("backupPath = %q, want empty", got)
		}
		backupTestAssertFailure(t, err, "backup-failed")
		if !errors.Is(err, syncErr) {
			t.Errorf("errors.Is(err, syncErr) = false: %v", err)
		}
		if !strings.Contains(err.Error(), backupDir) {
			t.Errorf("error text %q does not name backup directory %q", err.Error(), backupDir)
		}
	})
}

func backupTestReadFile(t *testing.T, path string) []byte {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("reading %s: %v", path, err)
	}
	return data
}

// TestBackupFailures checks backup-failed errors for unwritable directories, corrupt sources and failed renames.
func TestBackupFailures(t *testing.T) {
	t.Run("unwritable backup directory", func(t *testing.T) {
		if os.Geteuid() == 0 {
			t.Skip("running as root; permission bits are not enforced")
		}
		dir := t.TempDir()
		dbPath := filepath.Join(dir, "state.db")
		fingerprintPath := filepath.Join(dir, "schema.fingerprint")
		backupDir := filepath.Join(dir, "backups")
		backupTestSeed(t, dbPath)
		if err := os.MkdirAll(backupDir, 0o755); err != nil {
			t.Fatalf("creating backup directory: %v", err)
		}
		if err := os.Chmod(backupDir, 0o555); err != nil {
			t.Fatalf("making backup directory read-only: %v", err)
		}
		t.Cleanup(func() { _ = os.Chmod(backupDir, 0o755) })

		got, err := maybeBackupDatabase(dbPath, fingerprintPath, backupDir, 5, time.Date(2026, 1, 4, 0, 0, 0, 0, time.UTC), "sha256:current")
		if got != "" {
			t.Errorf("backupPath = %q, want empty", got)
		}
		backupTestAssertFailure(t, err, "backup-failed")
		if !errors.Is(err, os.ErrPermission) {
			t.Errorf("errors.Is(err, os.ErrPermission) = false: %v", err)
		}
		entries, readErr := os.ReadDir(backupDir)
		if readErr != nil {
			t.Fatalf("reading backup directory: %v", readErr)
		}
		if len(entries) != 0 {
			t.Errorf("backup directory entries = %v, want empty", entries)
		}
	})

	t.Run("backup directory path is a file", func(t *testing.T) {
		dir := t.TempDir()
		dbPath := filepath.Join(dir, "state.db")
		fingerprintPath := filepath.Join(dir, "schema.fingerprint")
		backupDir := filepath.Join(dir, "backups")
		backupTestSeed(t, dbPath)
		if err := os.WriteFile(backupDir, []byte("not a directory"), 0o600); err != nil {
			t.Fatalf("creating blocking backup file: %v", err)
		}

		got, err := maybeBackupDatabase(dbPath, fingerprintPath, backupDir, 5, time.Date(2026, 1, 4, 0, 0, 0, 0, time.UTC), "sha256:current")
		if got != "" {
			t.Errorf("backupPath = %q, want empty", got)
		}
		backupTestAssertFailure(t, err, "backup-failed")
	})

	t.Run("corrupt source database", func(t *testing.T) {
		dir := t.TempDir()
		dbPath := filepath.Join(dir, "state.db")
		fingerprintPath := filepath.Join(dir, "schema.fingerprint")
		backupDir := filepath.Join(dir, "backups")
		if err := os.WriteFile(dbPath, []byte("this is not a SQLite database"), 0o600); err != nil {
			t.Fatalf("writing corrupt database: %v", err)
		}

		got, err := maybeBackupDatabase(dbPath, fingerprintPath, backupDir, 5, time.Date(2026, 1, 4, 0, 0, 0, 0, time.UTC), "sha256:current")
		if got != "" {
			t.Errorf("backupPath = %q, want empty", got)
		}
		backupTestAssertFailure(t, err, "backup-failed")
		entries, readErr := os.ReadDir(backupDir)
		if readErr != nil {
			t.Fatalf("reading backup directory: %v", readErr)
		}
		if len(entries) != 0 {
			t.Errorf("backup directory entries = %v, want no leftover files", entries)
		}
	})

	t.Run("rename target is a directory", func(t *testing.T) {
		dir := t.TempDir()
		dbPath := filepath.Join(dir, "state.db")
		fingerprintPath := filepath.Join(dir, "schema.fingerprint")
		backupDir := filepath.Join(dir, "backups")
		backupTestSeed(t, dbPath)
		now := time.Date(2026, 4, 1, 0, 0, 0, 0, time.UTC)
		targetDir := filepath.Join(backupDir, "state-20260401T000000Z.db")
		if err := os.MkdirAll(targetDir, 0o755); err != nil {
			t.Fatalf("creating blocking rename target: %v", err)
		}

		got, err := maybeBackupDatabase(dbPath, fingerprintPath, backupDir, 5, now, "sha256:current")
		if got != "" {
			t.Errorf("backupPath = %q, want empty", got)
		}
		backupTestAssertFailure(t, err, "backup-failed")
		if !strings.Contains(err.Error(), targetDir) {
			t.Errorf("error text %q does not name target %q", err.Error(), targetDir)
		}
		entries, readErr := os.ReadDir(backupDir)
		if readErr != nil {
			t.Fatalf("reading backup directory: %v", readErr)
		}
		if len(entries) != 1 || entries[0].Name() != filepath.Base(targetDir) {
			t.Errorf("backup directory entries = %v, want only blocking target directory", entries)
		}
	})

	t.Run("pruning old backup fails", func(t *testing.T) {
		dir := t.TempDir()
		dbPath := filepath.Join(dir, "state.db")
		fingerprintPath := filepath.Join(dir, "schema.fingerprint")
		backupDir := filepath.Join(dir, "backups")
		backupTestSeed(t, dbPath)
		oldDir := filepath.Join(backupDir, "state-20250101T000000Z.db")
		if err := os.MkdirAll(oldDir, 0o755); err != nil {
			t.Fatalf("creating blocking old backup directory: %v", err)
		}
		if err := os.WriteFile(filepath.Join(oldDir, "keep"), []byte("x"), 0o600); err != nil {
			t.Fatalf("writing file into blocking old backup directory: %v", err)
		}

		got, err := maybeBackupDatabase(dbPath, fingerprintPath, backupDir, 1, time.Date(2026, 1, 4, 0, 0, 0, 0, time.UTC), "sha256:current")
		if got != "" {
			t.Errorf("backupPath = %q, want empty", got)
		}
		backupTestAssertFailure(t, err, "backup-failed")
	})

	t.Run("unreadable fingerprint path", func(t *testing.T) {
		dir := t.TempDir()
		dbPath := filepath.Join(dir, "state.db")
		fingerprintPath := filepath.Join(dir, "schema.fingerprint")
		backupDir := filepath.Join(dir, "backups")
		backupTestSeed(t, dbPath)
		if err := os.MkdirAll(fingerprintPath, 0o755); err != nil {
			t.Fatalf("creating blocking fingerprint directory: %v", err)
		}

		got, err := maybeBackupDatabase(dbPath, fingerprintPath, backupDir, 5, time.Date(2026, 1, 4, 0, 0, 0, 0, time.UTC), "sha256:current")
		if got != "" {
			t.Errorf("backupPath = %q, want empty", got)
		}
		backupTestAssertFailure(t, err, "backup-failed")
		if _, statErr := os.Stat(backupDir); !errors.Is(statErr, os.ErrNotExist) {
			t.Errorf("backup directory stat = %v, want not exist", statErr)
		}
	})
}

// TestMigrationErrorWrapping checks migration-failed wrapping of speed migration errors and passthrough of others.
func TestMigrationErrorWrapping(t *testing.T) {
	migrationErr := fmt.Errorf("%w: migration %q declared by module %q: executing it failed: boom", db.ErrMigrationFailed, "0001_init.sql", "train")

	t.Run("with backup", func(t *testing.T) {
		backupPath := filepath.Join(t.TempDir(), "state-20261214T101500Z.db")
		wrapped := wrapMigrationError(migrationErr, backupPath)
		backupTestAssertFailure(t, wrapped, "migration-failed")
		for _, want := range []string{"train", "0001_init.sql", backupPath} {
			if !strings.Contains(wrapped.Error(), want) {
				t.Errorf("error text %q does not contain %q", wrapped.Error(), want)
			}
		}
		if !errors.Is(wrapped, db.ErrMigrationFailed) {
			t.Error("errors.Is(wrapped, db.ErrMigrationFailed) = false, want true")
		}
	})

	t.Run("without backup", func(t *testing.T) {
		wrapped := wrapMigrationError(migrationErr, "")
		backupTestAssertFailure(t, wrapped, "migration-failed")
		for _, want := range []string{"train", "0001_init.sql"} {
			if !strings.Contains(wrapped.Error(), want) {
				t.Errorf("error text %q does not contain %q", wrapped.Error(), want)
			}
		}
		if !strings.Contains(strings.ToLower(wrapped.Error()), "no backup") {
			t.Errorf("error text %q does not say there is no backup", wrapped.Error())
		}
		if !errors.Is(wrapped, db.ErrMigrationFailed) {
			t.Error("errors.Is(wrapped, db.ErrMigrationFailed) = false, want true")
		}
	})

	t.Run("nested migration error", func(t *testing.T) {
		nested := fmt.Errorf("outer: %w", migrationErr)
		wrapped := wrapMigrationError(nested, "/tmp/backup.db")
		backupTestAssertFailure(t, wrapped, "migration-failed")
		if !errors.Is(wrapped, db.ErrMigrationFailed) {
			t.Error("errors.Is(wrapped, db.ErrMigrationFailed) = false, want true")
		}
	})

	t.Run("non-migration error unchanged", func(t *testing.T) {
		other := errors.New("boom")
		if got := wrapMigrationError(other, "/tmp/backup.db"); got != other {
			t.Errorf("wrapMigrationError(other) = %v, want original error %v", got, other)
		}
		wrappedOther := fmt.Errorf("outer: %w", other)
		if got := wrapMigrationError(wrappedOther, ""); got != wrappedOther {
			t.Errorf("wrapMigrationError(wrappedOther) = %v, want original error %v", got, wrappedOther)
		}
	})

	t.Run("nil error", func(t *testing.T) {
		if got := wrapMigrationError(nil, ""); got != nil {
			t.Errorf("wrapMigrationError(nil) = %v, want nil", got)
		}
	})
}
