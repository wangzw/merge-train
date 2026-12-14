package testkit

import (
	"context"
	"database/sql"
	"strings"
	"testing"
	"time"
)

// TestReadOnlyDBRejectsWrites checks single-connection read-only access and refused writes.
func TestReadOnlyDBRejectsWrites(t *testing.T) {
	h := startHarness(t, WithTier(TierL1), WithTimeout(5*time.Second))
	db := h.ReadOnlyDB()
	if db == nil {
		t.Fatal("ReadOnlyDB() is nil")
	}
	if db != h.ReadOnlyDB() {
		t.Fatal("ReadOnlyDB() returned different handles")
	}
	if dsn := readOnlyDSN(h.stateDB); !strings.HasPrefix(dsn, "file:") || !strings.Contains(dsn, "mode=ro") {
		t.Fatalf("read-only DSN = %q, want file URI with mode=ro", dsn)
	}
	if stats := db.Stats(); stats.MaxOpenConnections != 1 {
		t.Fatalf("read-only MaxOpenConnections = %d, want 1", stats.MaxOpenConnections)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	var tables int
	if err := db.QueryRowContext(ctx, "SELECT COUNT(*) FROM sqlite_master WHERE type = 'table'").Scan(&tables); err != nil {
		t.Fatalf("querying schema metadata: %v", err)
	}
	if tables < 7 {
		t.Fatalf("table count = %d, want at least 7 train tables", tables)
	}
	var before int64
	if err := db.QueryRowContext(ctx, "SELECT COUNT(*) FROM targets").Scan(&before); err != nil {
		t.Fatalf("counting targets: %v", err)
	}
	if before != 1 {
		t.Fatalf("target count = %d, want 1 default target", before)
	}
	_, err := db.ExecContext(ctx,
		"INSERT INTO targets (repo, target, updated) VALUES (?, ?, ?)",
		"example/project", "other", time.Now().UTC().Format(time.RFC3339Nano))
	if err == nil {
		t.Fatal("write through ReadOnlyDB succeeded, want readonly failure")
	}
	if !strings.Contains(strings.ToLower(err.Error()), "readonly") {
		t.Fatalf("write error = %v, want SQLite readonly refusal", err)
	}
	var after int64
	if err := db.QueryRowContext(ctx, "SELECT COUNT(*) FROM targets").Scan(&after); err != nil {
		t.Fatalf("counting targets after refused write: %v", err)
	}
	if after != before {
		t.Fatalf("target count after refused write = %d, want %d", after, before)
	}
	if err := db.QueryRowContext(ctx, "SELECT state FROM segments WHERE id = ?", 999).Scan(new(string)); err != sql.ErrNoRows {
		t.Fatalf("querying missing segment error = %v, want sql.ErrNoRows", err)
	}
}
