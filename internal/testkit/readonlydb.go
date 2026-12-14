package testkit

import (
	"database/sql"
	"fmt"
	"net/url"
	"path/filepath"
)

const speedSQLiteDriver = "speed-db-sqlite"

func readOnlyDSN(path string) string {
	uri := (&url.URL{Scheme: "file", Path: filepath.ToSlash(path)}).String()
	return uri + "?mode=ro&_pragma=query_only(1)&_pragma=busy_timeout(5000)"
}

func openReadOnlySQLite(path string) (*sql.DB, error) {
	db, err := sql.Open(speedSQLiteDriver, readOnlyDSN(path))
	if err != nil {
		return nil, fmt.Errorf("testkit: opening read-only SQLite %s: %w", path, err)
	}
	db.SetMaxOpenConns(1)
	db.SetMaxIdleConns(1)
	if err := db.Ping(); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("testkit: pinging read-only SQLite %s: %w", path, err)
	}
	return db, nil
}

func withReadOnlySQLite(path string, fn func(*sql.DB) error) error {
	db, err := openReadOnlySQLite(path)
	if err != nil {
		return err
	}
	defer func() { _ = db.Close() }()
	return fn(db)
}

func (h *Harness) readOnlyDB() (*sql.DB, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.roDB != nil {
		return h.roDB, nil
	}
	db, err := openReadOnlySQLite(h.stateDB)
	if err != nil {
		return nil, err
	}
	h.roDB = db
	return db, nil
}

// ReadOnlyDB returns a single-connection read-only handle to the project state database.
func (h *Harness) ReadOnlyDB() *sql.DB {
	h.t.Helper()
	db, err := h.readOnlyDB()
	if err != nil {
		h.t.Fatalf("testkit: %v", err)
	}
	return db
}

func (h *Harness) closeReadOnlyDB() error {
	h.mu.Lock()
	db := h.roDB
	h.roDB = nil
	h.mu.Unlock()
	if db == nil {
		return nil
	}
	if err := db.Close(); err != nil {
		return fmt.Errorf("closing read-only database: %w", err)
	}
	return nil
}
