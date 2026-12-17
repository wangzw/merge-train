package train

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"gorm.io/gorm"
)

type readOnlyTestEnv struct {
	*actorTestEnv
	actor *targetActor
}

func newReadOnlyTestEnv(t *testing.T) *readOnlyTestEnv {
	t.Helper()
	cfg := supportTestConfig()
	gh := newFakeGitHub()
	gh.setBranch("main", "head-main")
	clk := newTestClock(supportTestTime)
	svc, db := newSupportTestServiceWithDB(t, cfg, gh, clk, newWALStoreTestDB(t))
	env := &actorTestEnv{
		svc:  svc,
		db:   db,
		gh:   gh,
		clk:  clk,
		cfg:  cfg,
		repo: svc.repoKey(),
		now:  supportTestTime,
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), testHangTimeout)
		defer cancel()
		_ = svc.Stop(ctx)
	})
	actor, perr := svc.actorFor(context.Background(), "main", targetAutoRegister)
	if perr != nil {
		t.Fatalf("registering main target: %v", perr)
	}
	return &readOnlyTestEnv{actorTestEnv: env, actor: actor}
}

func (e *readOnlyTestEnv) seedReportSegment(t *testing.T) segmentRow {
	t.Helper()
	accepted := e.now.Add(-time.Hour)
	ended := e.now.Add(-30 * time.Minute)
	seg := segmentRow{
		Repo:        e.repo,
		Target:      "main",
		Branch:      "train/main/read-only-report",
		Kind:        "segment",
		Base:        "read-only-base",
		Head:        "read-only-head",
		RequestedBy: "tester",
		State:       "landed",
		AcceptedAt:  accepted,
		Ended:       &ended,
	}
	if err := e.svc.store.insertSegment(e.db, &seg); err != nil {
		t.Fatalf("inserting report segment: %v", err)
	}
	return seg
}

func (e *readOnlyTestEnv) seedEvents(t *testing.T) []Event {
	t.Helper()
	at := e.now.Add(-5 * time.Minute)
	drafts := []EventDraft{{
		Type: "target_paused",
		At:   at,
		Payload: TargetPausedPayload{
			Target:        "main",
			SchemaVersion: 1,
			Since:         at,
			Reason:        "read-only",
			RequestedBy:   "tester",
		},
	}}
	events, _ := storeTestAppend(t, e.db, e.svc.store, e.repo, "main", drafts...)
	return events
}

func holdWALWriteLock(t *testing.T, db *gorm.DB, repo, target string) {
	t.Helper()
	pool, err := db.DB()
	if err != nil {
		t.Fatalf("reaching test connection pool: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), testHangTimeout)
	t.Cleanup(cancel)
	conn, err := pool.Conn(ctx)
	if err != nil {
		t.Fatalf("taking holder connection: %v", err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	if _, err := conn.ExecContext(context.Background(), "BEGIN IMMEDIATE"); err != nil {
		t.Fatalf("starting writer transaction: %v", err)
	}
	t.Cleanup(func() {
		_, _ = conn.ExecContext(context.Background(), "ROLLBACK")
	})
	if _, err := conn.ExecContext(context.Background(),
		"UPDATE targets SET updated = ? WHERE repo = ? AND target = ?",
		"2000-01-01T00:00:00Z", repo, target); err != nil {
		t.Fatalf("taking write lock: %v", err)
	}
}

func callUnderWriteLock(t *testing.T, op string, call func(context.Context) error) time.Duration {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	started := time.Now()
	err := call(ctx)
	elapsed := time.Since(started)
	if err != nil {
		t.Fatalf("%s while another connection holds write lock failed after %s: %v", op, elapsed, err)
	}
	if elapsed >= 2*time.Second {
		t.Fatalf("%s took %s while another connection holds write lock, want under 2s", op, elapsed)
	}
	return elapsed
}

func TestReportReturnsWhileAnotherConnectionHoldsWriteLock(t *testing.T) {
	env := newReadOnlyTestEnv(t)
	seg := env.seedReportSegment(t)
	holdWALWriteLock(t, env.db, env.repo, "main")

	var resp ReportResponse
	callUnderWriteLock(t, "Report", func(ctx context.Context) error {
		var err error
		resp, err = env.svc.Report(ctx, ReportRequest{Target: "main", Limit: "10"})
		return err
	})
	if resp.Target != "main" {
		t.Errorf("report target = %q, want main", resp.Target)
	}
	if len(resp.Landed) != 1 || resp.Landed[0].SegmentID != seg.ID || resp.Landed[0].Head != seg.Head {
		t.Errorf("report landed = %+v, want one segment %d head %q", resp.Landed, seg.ID, seg.Head)
	}
}

func TestEventsReturnsWhileAnotherConnectionHoldsWriteLock(t *testing.T) {
	env := newReadOnlyTestEnv(t)
	seeded := env.seedEvents(t)
	holdWALWriteLock(t, env.db, env.repo, "main")

	var resp EventsResponse
	callUnderWriteLock(t, "Events", func(ctx context.Context) error {
		var err error
		resp, err = env.svc.Events(ctx, EventsRequest{Target: "main", Since: "0"})
		return err
	})
	if len(resp.Events) != 1 || resp.Events[0].ID != seeded[0].ID {
		t.Errorf("events = %+v, want one event %d", resp.Events, seeded[0].ID)
	}
	if resp.NextCursor != seeded[0].ID || resp.HasMore {
		t.Errorf("next_cursor=%d has_more=%v, want %d false", resp.NextCursor, resp.HasMore, seeded[0].ID)
	}
}

type readOnlyWriteLockProbe struct {
	conn  *sql.Conn
	mu    sync.Mutex
	armed bool
	ran   bool
	err   error
}

func (p *readOnlyWriteLockProbe) arm() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.armed = true
	p.ran = false
	p.err = nil
}

func (p *readOnlyWriteLockProbe) observe() {
	p.mu.Lock()
	defer p.mu.Unlock()
	if !p.armed || p.ran {
		return
	}
	p.ran = true
	ctx, cancel := context.WithTimeout(context.Background(), testHangTimeout)
	defer cancel()
	if _, err := p.conn.ExecContext(ctx, "BEGIN IMMEDIATE"); err != nil {
		p.err = err
		return
	}
	if _, err := p.conn.ExecContext(ctx, "ROLLBACK"); err != nil {
		p.err = fmt.Errorf("rolling back probe transaction: %w", err)
	}
}

func (p *readOnlyWriteLockProbe) requireNoWriteLock(t *testing.T, op string) {
	t.Helper()
	p.mu.Lock()
	defer p.mu.Unlock()
	p.armed = false
	if !p.ran {
		t.Fatalf("%s did not run a query inside a transaction", op)
	}
	if p.err != nil {
		t.Fatalf("%s held the write lock during its read transaction: %v", op, p.err)
	}
}

func TestReportAndEventsDoNotHoldWriteLockDuringReads(t *testing.T) {
	env := newReadOnlyTestEnv(t)
	env.seedReportSegment(t)
	seeded := env.seedEvents(t)

	pool, err := env.db.DB()
	if err != nil {
		t.Fatalf("reaching test connection pool: %v", err)
	}
	probeCtx, probeCancel := context.WithTimeout(context.Background(), testHangTimeout)
	defer probeCancel()
	probeConn, err := pool.Conn(probeCtx)
	if err != nil {
		t.Fatalf("taking probe connection: %v", err)
	}
	defer func() { _ = probeConn.Close() }()
	if _, err := probeConn.ExecContext(probeCtx, "PRAGMA busy_timeout = 0"); err != nil {
		t.Fatalf("disabling probe busy timeout: %v", err)
	}

	probe := &readOnlyWriteLockProbe{conn: probeConn}
	const callbackName = "test:read_only_write_lock_probe"
	env.db.Callback().Query().After("gorm:query").Register(callbackName, func(queryDB *gorm.DB) {
		if _, ok := queryDB.Statement.ConnPool.(*sql.Tx); !ok {
			return
		}
		probe.observe()
	})
	t.Cleanup(func() { env.db.Callback().Query().Remove(callbackName) })

	probe.arm()
	if _, err := env.svc.Report(context.Background(), ReportRequest{Target: "main", Limit: "10"}); err != nil {
		t.Fatalf("Report: %v", err)
	}
	probe.requireNoWriteLock(t, "Report")

	probe.arm()
	resp, err := env.svc.Events(context.Background(), EventsRequest{Target: "main", Since: "0"})
	if err != nil {
		t.Fatalf("Events: %v", err)
	}
	if len(resp.Events) != 1 || resp.Events[0].ID != seeded[0].ID {
		t.Errorf("events = %+v, want one event %d", resp.Events, seeded[0].ID)
	}
	probe.requireNoWriteLock(t, "Events")
}

func restrictTestPoolToOneConnection(t *testing.T, db *gorm.DB) {
	t.Helper()
	sqlDB, err := db.DB()
	if err != nil {
		t.Fatalf("reaching test connection pool: %v", err)
	}
	sqlDB.SetMaxOpenConns(1)
}

func waitReadOnlyTransactionRollback(db *gorm.DB) error {
	sqlDB, err := db.DB()
	if err != nil {
		return fmt.Errorf("reaching test connection pool: %w", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), testHangTimeout)
	defer cancel()
	conn, err := sqlDB.Conn(ctx)
	if err != nil {
		return fmt.Errorf("waiting for transaction rollback: %w", err)
	}
	return conn.Close()
}

func installFirstTransactionQueryHook(t *testing.T, db *gorm.DB, trigger func(*gorm.DB)) <-chan struct{} {
	t.Helper()
	entered := make(chan struct{})
	var once sync.Once
	const callbackName = "test:read_only_transaction_context_trigger"
	db.Callback().Query().Before("gorm:query").Register(callbackName, func(queryDB *gorm.DB) {
		if _, ok := queryDB.Statement.ConnPool.(*sql.Tx); !ok {
			return
		}
		once.Do(func() {
			close(entered)
			trigger(queryDB)
		})
	})
	t.Cleanup(func() { db.Callback().Query().Remove(callbackName) })
	return entered
}

func requireReadOnlyContextLog(t *testing.T, capture *captureLogHandler, wantLevel slog.Level, wantMsg, wantErrSubstr string) {
	t.Helper()
	records := capture.snapshot()
	if len(records) != 1 {
		t.Fatalf("logged %d records, want 1: %#v", len(records), records)
	}
	record := records[0]
	if record.level != wantLevel {
		t.Errorf("log level = %s, want %s (record %#v)", record.level, wantLevel, record)
	}
	if record.msg != wantMsg {
		t.Errorf("log message = %q, want %q", record.msg, wantMsg)
	}
	if !strings.Contains(record.attrs["error"], wantErrSubstr) {
		t.Errorf("log error attribute = %q, want substring %q", record.attrs["error"], wantErrSubstr)
	}
}

func TestReportCanceledDuringTransactionLogsCanceledAtInfo(t *testing.T) {
	env := newReadOnlyTestEnv(t)
	env.seedReportSegment(t)
	capture := &captureLogHandler{}
	env.svc.logger = slog.New(capture)
	restrictTestPoolToOneConnection(t, env.db)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var rollbackErr error
	entered := installFirstTransactionQueryHook(t, env.db, func(queryDB *gorm.DB) {
		cancel()
		rollbackErr = waitReadOnlyTransactionRollback(env.db)
		queryDB.AddError(errors.New("injected storage failure"))
	})

	if _, err := env.svc.Report(ctx, ReportRequest{Target: "main", Limit: "10"}); err == nil {
		t.Fatal("Report after request cancellation returned nil error")
	}
	select {
	case <-entered:
	default:
		t.Fatal("Report did not run a query inside a transaction")
	}
	if rollbackErr != nil {
		t.Fatalf("waiting for transaction rollback after cancellation: %v", rollbackErr)
	}
	requireReadOnlyContextLog(t, capture, slog.LevelInfo, "train request canceled by caller", "context canceled")
}

func TestReportTimeoutDuringTransactionLogsContextEnded(t *testing.T) {
	env := newReadOnlyTestEnv(t)
	env.seedReportSegment(t)
	capture := &captureLogHandler{}
	env.svc.logger = slog.New(capture)
	restrictTestPoolToOneConnection(t, env.db)

	ctx, cancel := context.WithTimeout(context.Background(), 250*time.Millisecond)
	defer cancel()
	var rollbackErr error
	entered := installFirstTransactionQueryHook(t, env.db, func(queryDB *gorm.DB) {
		<-ctx.Done()
		rollbackErr = waitReadOnlyTransactionRollback(env.db)
		queryDB.AddError(errors.New("injected storage failure"))
	})

	if _, err := env.svc.Report(ctx, ReportRequest{Target: "main", Limit: "10"}); err == nil {
		t.Fatal("Report after request timeout returned nil error")
	}
	select {
	case <-entered:
	default:
		t.Fatal("Report did not run a query inside a transaction")
	}
	if rollbackErr != nil {
		t.Fatalf("waiting for transaction rollback after timeout: %v", rollbackErr)
	}
	requireReadOnlyContextLog(t, capture, slog.LevelError, "train request context ended", "deadline exceeded")
}

func TestEventsCanceledDuringTransactionLogsCanceledAtInfo(t *testing.T) {
	env := newReadOnlyTestEnv(t)
	env.seedEvents(t)
	capture := &captureLogHandler{}
	env.svc.logger = slog.New(capture)
	restrictTestPoolToOneConnection(t, env.db)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var rollbackErr error
	entered := installFirstTransactionQueryHook(t, env.db, func(queryDB *gorm.DB) {
		cancel()
		rollbackErr = waitReadOnlyTransactionRollback(env.db)
		queryDB.AddError(errors.New("injected storage failure"))
	})

	if _, err := env.svc.Events(ctx, EventsRequest{Target: "main", Since: "0"}); err == nil {
		t.Fatal("Events after request cancellation returned nil error")
	}
	select {
	case <-entered:
	default:
		t.Fatal("Events did not run a query inside a transaction")
	}
	if rollbackErr != nil {
		t.Fatalf("waiting for transaction rollback after cancellation: %v", rollbackErr)
	}
	requireReadOnlyContextLog(t, capture, slog.LevelInfo, "train request canceled by caller", "context canceled")
}

func TestEventsTimeoutDuringTransactionLogsContextEnded(t *testing.T) {
	env := newReadOnlyTestEnv(t)
	env.seedEvents(t)
	capture := &captureLogHandler{}
	env.svc.logger = slog.New(capture)
	restrictTestPoolToOneConnection(t, env.db)

	ctx, cancel := context.WithTimeout(context.Background(), 250*time.Millisecond)
	defer cancel()
	var rollbackErr error
	entered := installFirstTransactionQueryHook(t, env.db, func(queryDB *gorm.DB) {
		<-ctx.Done()
		rollbackErr = waitReadOnlyTransactionRollback(env.db)
		queryDB.AddError(errors.New("injected storage failure"))
	})

	if _, err := env.svc.Events(ctx, EventsRequest{Target: "main", Since: "0"}); err == nil {
		t.Fatal("Events after request timeout returned nil error")
	}
	select {
	case <-entered:
	default:
		t.Fatal("Events did not run a query inside a transaction")
	}
	if rollbackErr != nil {
		t.Fatalf("waiting for transaction rollback after timeout: %v", rollbackErr)
	}
	requireReadOnlyContextLog(t, capture, slog.LevelError, "train request context ended", "deadline exceeded")
}
