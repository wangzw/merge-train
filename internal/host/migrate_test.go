package host

import (
	"bytes"
	"database/sql"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"reflect"
	"regexp"
	"strings"
	"testing"
)

func migrateTestWriteConfig(t *testing.T, paths runtimePaths, port, backupKeep int, daemon, client string) {
	t.Helper()
	if err := os.MkdirAll(paths.Dir, 0o755); err != nil {
		t.Fatalf("creating runtime directory: %v", err)
	}
	body := renderProjectConfig(port, backupKeep, daemon, client)
	if err := os.WriteFile(paths.Config, body, 0o644); err != nil {
		t.Fatalf("writing project config: %v", err)
	}
}

func migrateTestWriteDatabase(t *testing.T, dbPath string, statements ...string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(dbPath), 0o755); err != nil {
		t.Fatalf("creating database directory: %v", err)
	}
	locator := url.URL{Scheme: "file", Path: dbPath}
	db, err := sql.Open("speed-db-sqlite", locator.String()+"?_pragma=busy_timeout(5000)")
	if err != nil {
		t.Fatalf("opening database %s: %v", dbPath, err)
	}
	for _, statement := range statements {
		if _, err := db.Exec(statement); err != nil {
			_ = db.Close()
			t.Fatalf("executing %q on %s: %v", statement, dbPath, err)
		}
	}
	if err := db.Close(); err != nil {
		t.Fatalf("closing database %s: %v", dbPath, err)
	}
}

func migrateTestRun(t *testing.T, root string, paths runtimePaths) setupTestRunResult {
	t.Helper()
	cmd := parsedCommand{
		Kind:    commandMigrate,
		Project: root,
		Config:  paths.Config,
	}
	return setupTestRun(t, "migrate", root, cmd, "", setupSystemInfo{})
}

func migrateTestRequireFingerprint(t *testing.T, path string) string {
	t.Helper()
	fingerprint, exists, err := readFingerprint(path)
	if err != nil {
		t.Fatalf("readFingerprint: %v", err)
	}
	if !exists || !regexp.MustCompile(`^sha256:[0-9a-f]{64}$`).MatchString(fingerprint) {
		t.Fatalf("fingerprint = %q (exists %v), want sha256 hex", fingerprint, exists)
	}
	return fingerprint
}

// TestMigrateSucceedsWithOccupiedConfiguredPort checks migrate applies migrations without binding the configured port.
func TestMigrateSucceedsWithOccupiedConfiguredPort(t *testing.T) {
	root := t.TempDir()
	paths := setupTestPaths(root)
	occupied, _ := hostCfgTestOccupiedPort(t)
	migrateTestWriteConfig(t, paths, occupied, 5, "none", "merge-train")
	configBefore := append([]byte(nil), hostCfgTestReadFile(t, paths.Config)...)

	result := migrateTestRun(t, root, paths)
	if result.Error != "" {
		t.Fatalf("migrate error = %s", result.Error)
	}
	if got := hostCfgTestReadFile(t, paths.Config); !bytes.Equal(got, configBefore) {
		t.Errorf("migrate changed project config:\nbefore: %s\nafter: %s", configBefore, got)
	}
	setupTestRequireTrainTables(t, paths.Database)
	migrateTestRequireFingerprint(t, paths.Fingerprint)
	setupTestRequireMissing(t, paths.MCP)
	setupTestRequireMissing(t, paths.Runtime)
	if backups := setupTestBackupNames(t, paths.Backups); len(backups) != 0 {
		t.Errorf("backups = %v, want none", backups)
	}
}

// TestMigrateFingerprintDifferenceTriggersBackup checks a changed fingerprint backs up state.db before migrating and updates the stored fingerprint.
func TestMigrateFingerprintDifferenceTriggersBackup(t *testing.T) {
	root := t.TempDir()
	paths := setupTestPaths(root)
	info := setupTestInfo(t)
	if result := setupTestRunSetup(t, root, setupOptions{MCP: true}, setupTestMissingGlobal(t), info); result.Error != "" {
		t.Fatalf("setup error = %s", result.Error)
	}
	configBefore := append([]byte(nil), hostCfgTestReadFile(t, paths.Config)...)
	mcpBefore := append([]byte(nil), hostCfgTestReadFile(t, paths.MCP)...)
	oldFingerprint := "sha256:" + strings.Repeat("0", 64)
	if err := os.WriteFile(paths.Fingerprint, []byte(oldFingerprint+"\n"), 0o644); err != nil {
		t.Fatalf("writing old fingerprint: %v", err)
	}

	result := migrateTestRun(t, root, paths)
	if result.Error != "" {
		t.Fatalf("migrate error = %s", result.Error)
	}
	backups := setupTestBackupNames(t, paths.Backups)
	if len(backups) != 1 {
		t.Fatalf("backups = %v, want exactly one", backups)
	}
	if !regexp.MustCompile(`^state-\d{8}T\d{6}Z\.db$`).MatchString(backups[0]) {
		t.Errorf("backup name = %q, want state-<UTC>.db", backups[0])
	}
	backupPath := filepath.Join(paths.Backups, backups[0])
	backupInfo, err := os.Stat(backupPath)
	if err != nil {
		t.Fatalf("stat backup: %v", err)
	}
	if backupInfo.Mode().Perm() != 0o600 {
		t.Errorf("backup mode = %o, want 0600", backupInfo.Mode().Perm())
	}
	setupTestRequireTrainTables(t, backupPath)

	fingerprint := migrateTestRequireFingerprint(t, paths.Fingerprint)
	if fingerprint == oldFingerprint {
		t.Fatalf("fingerprint was not updated from %q", oldFingerprint)
	}
	expected := setupTestExpectedFingerprint(t)
	if fingerprint != expected {
		t.Errorf("fingerprint = %q, want %q", fingerprint, expected)
	}
	if got := hostCfgTestReadFile(t, paths.Config); !bytes.Equal(got, configBefore) {
		t.Errorf("migrate changed project config")
	}
	if got := hostCfgTestReadFile(t, paths.MCP); !bytes.Equal(got, mcpBefore) {
		t.Errorf("migrate changed .mcp.json")
	}

	if result := migrateTestRun(t, root, paths); result.Error != "" {
		t.Fatalf("second migrate error = %s", result.Error)
	}
	if backups := setupTestBackupNames(t, paths.Backups); len(backups) != 1 {
		t.Errorf("backups after same-fingerprint migrate = %v, want one", backups)
	}
}

// TestMigrateConflictReportsMigrationFailedWithBackupAndKeepsOldFingerprint checks a failed migration names the backup and preserves the old fingerprint.
func TestMigrateConflictReportsMigrationFailedWithBackupAndKeepsOldFingerprint(t *testing.T) {
	root := t.TempDir()
	paths := setupTestPaths(root)
	port := hostCfgTestFreePort(t)
	migrateTestWriteConfig(t, paths, port, 5, "none", "merge-train")
	migrateTestWriteDatabase(t, paths.Database, `CREATE TABLE targets (id INTEGER PRIMARY KEY)`)
	oldFingerprint := "sha256:" + strings.Repeat("a", 64)
	oldContent := []byte(oldFingerprint + "\n")
	if err := os.WriteFile(paths.Fingerprint, oldContent, 0o644); err != nil {
		t.Fatalf("writing old fingerprint: %v", err)
	}

	result := migrateTestRun(t, root, paths)
	setupTestRequireFailure(t, result, "migration-failed", 1)
	backups := setupTestBackupNames(t, paths.Backups)
	if len(backups) != 1 {
		t.Fatalf("backups = %v, want exactly one", backups)
	}
	backupPath := filepath.Join(paths.Backups, backups[0])
	for _, fragment := range []string{"0001_init.sql", "train", backupPath} {
		if !strings.Contains(result.Error, fragment) {
			t.Errorf("migration-failed error = %q, missing %q", result.Error, fragment)
		}
	}
	backupTables := setupTestTables(t, backupPath)
	foundTargets := false
	for _, table := range backupTables {
		if table == "targets" {
			foundTargets = true
			break
		}
	}
	if !foundTargets {
		t.Errorf("backup tables = %v, want pre-migration targets table", backupTables)
	}
	if got := hostCfgTestReadFile(t, paths.Fingerprint); !bytes.Equal(got, oldContent) {
		t.Errorf("fingerprint after failed migration = %q, want %q", got, oldContent)
	}
	if fingerprint, exists, err := readFingerprint(paths.Fingerprint); err != nil || !exists || fingerprint != oldFingerprint {
		t.Errorf("readFingerprint = %q/%v/%v, want %q", fingerprint, exists, err, oldFingerprint)
	}
}

// TestMigrateLockHeldRejectsWithoutTouchingFiles checks migrate refuses a held lock before reading invalid config.
func TestMigrateLockHeldRejectsWithoutTouchingFiles(t *testing.T) {
	root := t.TempDir()
	paths := setupTestPaths(root)
	if err := ensureRuntimeDir(paths); err != nil {
		t.Fatalf("ensureRuntimeDir: %v", err)
	}
	if err := os.WriteFile(paths.Config, []byte("not: valid: [yaml\n"), 0o644); err != nil {
		t.Fatalf("writing invalid config: %v", err)
	}
	handle, err := acquireLock(paths, lockHolder{
		PID:       os.Getpid(),
		Project:   root,
		StartedAt: "2026-12-14T10:00:00Z",
		Version:   "0.1.0",
		Address:   "127.0.0.1:41731",
		Config:    paths.Config,
	})
	if err != nil {
		t.Fatalf("acquireLock: %v", err)
	}
	defer func() { _ = handle.release() }()

	configBefore := append([]byte(nil), hostCfgTestReadFile(t, paths.Config)...)
	lockBefore := append([]byte(nil), hostCfgTestReadFile(t, paths.Lock)...)
	dirBefore := setupTestDirectorySnapshot(t, paths.Dir)

	result := migrateTestRun(t, root, paths)
	setupTestRequireFailure(t, result, "lock-held", 1)
	for _, fragment := range []string{
		fmt.Sprintf("pid %d", os.Getpid()),
		"started_at 2026-12-14T10:00:00Z",
		"address 127.0.0.1:41731",
	} {
		if !strings.Contains(result.Error, fragment) {
			t.Errorf("lock-held error = %q, missing %q", result.Error, fragment)
		}
	}
	if got := hostCfgTestReadFile(t, paths.Config); !bytes.Equal(got, configBefore) {
		t.Errorf("migrate rewrote config while lock held")
	}
	if got := hostCfgTestReadFile(t, paths.Lock); !bytes.Equal(got, lockBefore) {
		t.Errorf("migrate rewrote lock file while lock held")
	}
	if got := setupTestDirectorySnapshot(t, paths.Dir); !reflect.DeepEqual(got, dirBefore) {
		t.Errorf("runtime directory changed while lock held:\nbefore: %v\nafter: %v", dirBefore, got)
	}
}

// TestMigrateMissingConfigReportsConfigError checks migrate does not generate a missing project config.
func TestMigrateMissingConfigReportsConfigError(t *testing.T) {
	root := t.TempDir()
	paths := setupTestPaths(root)
	result := migrateTestRun(t, root, paths)
	setupTestRequireFailure(t, result, "config-error", 2)
	if !strings.Contains(result.Error, paths.Config) {
		t.Errorf("config-error = %q, want config path %q", result.Error, paths.Config)
	}
	if !strings.Contains(result.Error, "setup") {
		t.Errorf("config-error = %q, want setup hint", result.Error)
	}
	setupTestRequireMissing(t, paths.Config)
	setupTestRequireMissing(t, paths.MCP)
	setupTestRequireMissing(t, paths.Runtime)
}

// TestMigrateDoesNotTouchMCPOrManagedConfig checks migrate leaves an existing invalid .mcp.json alone and writes no managed config.
func TestMigrateDoesNotTouchMCPOrManagedConfig(t *testing.T) {
	root := t.TempDir()
	paths := setupTestPaths(root)
	port := hostCfgTestFreePort(t)
	migrateTestWriteConfig(t, paths, port, 5, "systemd", "merge-train")
	existingMCP := []byte("not json at all\n")
	if err := os.WriteFile(paths.MCP, existingMCP, 0o644); err != nil {
		t.Fatalf("writing .mcp.json: %v", err)
	}
	configBefore := append([]byte(nil), hostCfgTestReadFile(t, paths.Config)...)

	result := migrateTestRun(t, root, paths)
	if result.Error != "" {
		t.Fatalf("migrate error = %s", result.Error)
	}
	if got := hostCfgTestReadFile(t, paths.MCP); !bytes.Equal(got, existingMCP) {
		t.Errorf("migrate changed .mcp.json: %q", got)
	}
	if got := hostCfgTestReadFile(t, paths.Config); !bytes.Equal(got, configBefore) {
		t.Errorf("migrate changed project config")
	}
	setupTestRequireTrainTables(t, paths.Database)
	migrateTestRequireFingerprint(t, paths.Fingerprint)
}
