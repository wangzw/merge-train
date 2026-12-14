package host

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"github.com/vislake/speed/pkg/db"
	_ "github.com/vislake/speed/pkg/db/sqlite"
)

type backupFailure struct {
	detail string
	cause  error
}

func (e *backupFailure) Error() string      { return "backup-failed: " + e.detail }
func (e *backupFailure) Unwrap() error      { return e.cause }
func (e *backupFailure) identifier() string { return "backup-failed" }

func newBackupFailure(cause error, format string, args ...any) error {
	detail := fmt.Sprintf(format, args...)
	if cause != nil {
		detail = fmt.Sprintf("%s: %v", detail, cause)
	}
	return &backupFailure{detail: detail, cause: cause}
}

type migrationFailure struct {
	detail string
	cause  error
}

func (e *migrationFailure) Error() string      { return "migration-failed: " + e.detail }
func (e *migrationFailure) Unwrap() error      { return e.cause }
func (e *migrationFailure) identifier() string { return "migration-failed" }

func maybeBackupDatabase(dbPath, fingerprintPath, backupDir string, keep int, now time.Time, currentFingerprint string) (backupPath string, err error) {
	if _, err := os.Stat(dbPath); err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return "", nil
		}
		return "", newBackupFailure(err, "inspecting database %q", dbPath)
	}
	stored, exists, err := readFingerprint(fingerprintPath)
	if err != nil {
		return "", newBackupFailure(err, "reading schema fingerprint %q", fingerprintPath)
	}
	if exists && stored != "" && stored == currentFingerprint {
		return "", nil
	}
	if err := os.MkdirAll(backupDir, 0o755); err != nil {
		return "", newBackupFailure(err, "creating backup directory %q", backupDir)
	}
	temp, err := os.CreateTemp(backupDir, ".state-*.db.tmp")
	if err != nil {
		return "", newBackupFailure(err, "creating temporary backup file in %q", backupDir)
	}
	tempPath := temp.Name()
	removeTemp := true
	defer func() {
		if removeTemp {
			_ = os.Remove(tempPath)
		}
	}()
	if err := temp.Chmod(0o600); err != nil {
		_ = temp.Close()
		return "", newBackupFailure(err, "setting permissions on temporary backup %q", tempPath)
	}
	if err := temp.Close(); err != nil {
		return "", newBackupFailure(err, "closing temporary backup %q", tempPath)
	}
	if err := backupVacuumInto(context.Background(), dbPath, tempPath); err != nil {
		return "", newBackupFailure(err, "backing up database %q", dbPath)
	}
	if err := os.Chmod(tempPath, 0o600); err != nil {
		return "", newBackupFailure(err, "setting permissions on backup %q", tempPath)
	}
	if err := backupSyncFile(tempPath); err != nil {
		return "", newBackupFailure(err, "flushing backup %q", tempPath)
	}
	stamp := now.UTC().Format("20060102T150405") + "Z"
	finalPath := filepath.Join(backupDir, "state-"+stamp+".db")
	if _, err := os.Lstat(finalPath); err == nil {
		return "", newBackupFailure(nil, "backup %q already exists", finalPath)
	} else if !errors.Is(err, os.ErrNotExist) {
		return "", newBackupFailure(err, "checking backup %q", finalPath)
	}
	if err := os.Rename(tempPath, finalPath); err != nil {
		return "", newBackupFailure(err, "renaming backup %q to %q", tempPath, finalPath)
	}
	removeTemp = false
	if err := backupSyncDir(backupDir); err != nil {
		return "", newBackupFailure(err, "flushing backup directory %q", backupDir)
	}
	if err := backupPrune(backupDir, keep, filepath.Base(finalPath)); err != nil {
		return "", newBackupFailure(err, "pruning backups in %q", backupDir)
	}
	return finalPath, nil
}

func backupVacuumInto(ctx context.Context, dbPath, targetPath string) error {
	if !filepath.IsAbs(dbPath) {
		wd, err := os.Getwd()
		if err != nil {
			return err
		}
		dbPath = wd + string(filepath.Separator) + dbPath
	}
	locator := url.URL{Scheme: "file", Path: dbPath}
	dsn := locator.String() + "?_pragma=busy_timeout(5000)"
	conn, err := sql.Open("speed-db-sqlite", dsn)
	if err != nil {
		return err
	}
	conn.SetMaxOpenConns(1)
	statement := "VACUUM INTO '" + strings.ReplaceAll(targetPath, "'", "''") + "'"
	_, execErr := conn.ExecContext(ctx, statement)
	closeErr := conn.Close()
	if execErr != nil {
		return execErr
	}
	return closeErr
}

func backupSyncFile(path string) error {
	file, err := os.OpenFile(path, os.O_RDWR, 0)
	if err != nil {
		return err
	}
	syncErr := file.Sync()
	closeErr := file.Close()
	if syncErr != nil {
		return syncErr
	}
	return closeErr
}

var backupSyncDir = syncBackupDirectory

func syncBackupDirectory(path string) error {
	file, err := os.Open(path)
	if err != nil {
		return err
	}
	syncErr := file.Sync()
	closeErr := file.Close()
	if syncErr != nil {
		return syncErr
	}
	return closeErr
}

func backupPrune(backupDir string, keep int, protected string) error {
	entries, err := os.ReadDir(backupDir)
	if err != nil {
		return err
	}
	names := make([]string, 0, len(entries))
	for _, entry := range entries {
		name := entry.Name()
		if strings.HasPrefix(name, "state-") && strings.HasSuffix(name, ".db") {
			names = append(names, name)
		}
	}
	sort.Sort(sort.Reverse(sort.StringSlice(names)))
	if keep < 1 {
		keep = 1
	}
	others := make([]string, 0, len(names))
	for _, name := range names {
		if name != protected {
			others = append(others, name)
		}
	}
	allowed := keep - 1
	if allowed < 0 {
		allowed = 0
	}
	for _, name := range others[min(allowed, len(others)):] {
		if err := os.Remove(filepath.Join(backupDir, name)); err != nil {
			return fmt.Errorf("removing old backup %q: %w", name, err)
		}
	}
	return nil
}

func wrapMigrationError(err error, backupPath string) error {
	if err == nil {
		return nil
	}
	if !errors.Is(err, db.ErrMigrationFailed) {
		return err
	}
	backup := "no backup available"
	if backupPath != "" {
		backup = "backup available at " + backupPath
	}
	return &migrationFailure{
		detail: fmt.Sprintf("migration failed: %s; %s", err.Error(), backup),
		cause:  err,
	}
}
