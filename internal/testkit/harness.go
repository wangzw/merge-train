package testkit

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"gorm.io/gorm"

	speeddb "github.com/vislake/speed/pkg/db"

	"github.com/wangzw/merge-train/internal/testkit/assert"
	"github.com/wangzw/merge-train/internal/testkit/portalloc"
	"github.com/wangzw/merge-train/internal/testkit/repo"
	"github.com/wangzw/merge-train/internal/train"
)

// Harness owns the temporary project, repository fixture, fake GitHub, clock
// and database for one test case.
type Harness struct {
	t   *testing.T
	opt *config

	configDoc  map[string]any
	rootDir    string
	projectDir string
	logsDir    string
	stateDB    string
	tempDir    string
	packageTag string

	repo        *Repo
	fake        *FakeGitHub
	clock       *Clock
	githubOwner string
	githubRepo  string
	report      func(format string, args ...any)

	mu                sync.Mutex
	started           bool
	stopped           bool
	killed            bool
	service           *train.Service
	gormDB            *gorm.DB
	roDB              *sql.DB
	logFile           *os.File
	killDone          chan struct{}
	killErr           error
	l3PortReservation *portalloc.Reservation

	hookMu    sync.Mutex
	hookFired map[Hook]int
	onHook    func(Hook)
}

type tierDriver interface {
	start(*Harness) error
	stop(*Harness) error
	restart(*Harness) error
	killNow(*Harness, Hook, bool) error
	baseURL(*Harness) (string, error)
	waitIdle(*Harness) error
}

var tierDrivers = struct {
	sync.RWMutex
	byTier map[Tier]tierDriver
}{byTier: map[Tier]tierDriver{}}

func registerTierDriver(t Tier, driver tierDriver) {
	tierDrivers.Lock()
	tierDrivers.byTier[t] = driver
	tierDrivers.Unlock()
}

func tierDriverFor(t Tier) (tierDriver, error) {
	tierDrivers.RLock()
	driver := tierDrivers.byTier[t]
	tierDrivers.RUnlock()
	if driver == nil {
		return nil, fmt.Errorf("testkit: no harness driver is registered for tier %d", int(t))
	}
	return driver, nil
}

// NewHarness creates the sandbox layout, fake GitHub, clock and configuration
// for a test without starting the service.
func NewHarness(t *testing.T, opts ...Option) *Harness {
	t.Helper()
	cfg := defaultConfig()
	for _, opt := range opts {
		if opt != nil {
			opt(cfg)
		}
	}
	if cfg.tier == 0 {
		cfg.tier = TierL1
	}
	if cfg.timeout <= 0 {
		cfg.timeout = defaultHarnessTimeout
	}
	configDoc, err := cfg.buildConfigDocument()
	if err != nil {
		t.Fatalf("%v", err)
	}
	owner, err := configStringValue(configDoc, "github.owner", "example")
	if err != nil {
		t.Fatalf("testkit: reading github.owner: %v", err)
	}
	repository, err := configStringValue(configDoc, "github.repo", "project")
	if err != nil {
		t.Fatalf("testkit: reading github.repo: %v", err)
	}

	rootDir := t.TempDir()
	fixtureName := normalizeRepoFixtureName(cfg.repoFixture)
	repo := LoadRepoFixture(t, fixtureName, repo.WithRoot(rootDir))
	projectDir := repo.ProjectDir()
	clock := NewClock(cfg.clockStart)
	fake := NewFakeGitHub(FakeGitHubConfig{
		Owner:  owner,
		Repo:   repository,
		Remote: repo,
		Clock:  clock,
	})
	setConfigPathValue(configDoc, "github.base-url", fake.URL())
	setConfigPathValue(configDoc, "github.owner", owner)
	setConfigPathValue(configDoc, "github.repo", repository)

	h := &Harness{
		t:           t,
		opt:         cfg,
		configDoc:   configDoc,
		rootDir:     rootDir,
		projectDir:  projectDir,
		logsDir:     filepath.Join(projectDir, ".merge-train", "logs"),
		stateDB:     filepath.Join(projectDir, ".merge-train", "state.db"),
		tempDir:     t.TempDir(),
		packageTag:  callerPackageName(),
		repo:        repo,
		fake:        fake,
		clock:       clock,
		githubOwner: owner,
		githubRepo:  repository,
		hookFired:   map[Hook]int{},
	}
	h.report = func(format string, args ...any) {
		t.Helper()
		t.Errorf(format, args...)
	}
	unregister := assert.RegisterDiagnostics(t, h.diagnostics)
	t.Cleanup(func() {
		h.Stop()
		unregister()
	})
	return h
}

func normalizeRepoFixtureName(name string) string {
	name = strings.TrimSpace(name)
	name = strings.TrimPrefix(name, "testdata/")
	name = strings.TrimPrefix(name, "repos/")
	if name == "" {
		return "linear"
	}
	return filepath.ToSlash(name)
}

func setConfigPathValue(doc map[string]any, key string, value any) {
	if err := setConfigPath(doc, key, value); err != nil {
		panic("testkit: setting internal config path: " + err.Error())
	}
}

func callerPackageName() string {
	_, file, _, ok := runtime.Caller(2)
	if !ok || file == "" {
		return "testkit"
	}
	base := filepath.Base(filepath.Dir(file))
	if base == "." || base == string(filepath.Separator) || base == "" {
		return "testkit"
	}
	return base
}

// Start starts the harness at its configured tier.
func (h *Harness) Start() {
	h.t.Helper()
	if err := h.start(); err != nil {
		h.t.Fatalf("testkit: starting harness: %v", err)
	}
}

func (h *Harness) start() error {
	h.mu.Lock()
	if h.stopped {
		h.mu.Unlock()
		return errors.New("harness is stopped")
	}
	if h.started {
		h.mu.Unlock()
		return errors.New("harness is already started")
	}
	h.mu.Unlock()
	driver, err := tierDriverFor(h.opt.tier)
	if err != nil {
		return err
	}
	if err := driver.start(h); err != nil {
		return err
	}
	h.mu.Lock()
	h.started = true
	h.killed = false
	h.killDone = nil
	h.killErr = nil
	h.mu.Unlock()
	return nil
}

// Stop stops the service, records artifacts when requested, closes the
// database and fake GitHub and reports any leftover fake issues.
func (h *Harness) Stop() {
	h.t.Helper()
	for _, message := range h.stopMessages() {
		h.report("%s", message)
	}
}

func (h *Harness) stopMessages() []string {
	h.mu.Lock()
	if h.stopped {
		h.mu.Unlock()
		return nil
	}
	h.stopped = true
	started := h.started
	h.mu.Unlock()

	h.waitKillDone()
	var messages []string
	if driver, err := tierDriverFor(h.opt.tier); err == nil {
		if stopErr := driver.stop(h); stopErr != nil {
			messages = append(messages, fmt.Sprintf("testkit: stopping harness service: %v", stopErr))
		}
	} else if started {
		messages = append(messages, err.Error())
	}
	if err := h.releaseL3PortReservation(); err != nil {
		messages = append(messages, fmt.Sprintf("testkit: releasing L3 port reservation: %v", err))
	}
	messages = append(messages, h.collectFakeIssues()...)
	if err := h.copyArtifacts(); err != nil {
		messages = append(messages, fmt.Sprintf("testkit: recording test artifacts: %v", err))
	}
	if err := h.closeDBResources(); err != nil {
		messages = append(messages, fmt.Sprintf("testkit: %v", err))
	}
	if err := h.closeLogFile(); err != nil {
		messages = append(messages, fmt.Sprintf("testkit: %v", err))
	}
	if h.fake != nil {
		h.fake.Close()
	}
	h.mu.Lock()
	killErr := h.killErr
	h.started = false
	h.killDone = nil
	h.mu.Unlock()
	if killErr != nil {
		messages = append(messages, fmt.Sprintf("testkit: stopping killed harness service: %v", killErr))
	}
	return messages
}

func (h *Harness) collectFakeIssues() []string {
	if h.fake == nil {
		return nil
	}
	var messages []string
	if requests := h.fake.Unmodelled(); len(requests) > 0 {
		details := make([]string, 0, len(requests))
		for _, request := range requests {
			details = append(details, fmt.Sprintf("%s %s", request.Method, request.Path))
		}
		messages = append(messages, "testkit: unmodelled fake GitHub requests: "+strings.Join(details, ", "))
	}
	if faults := h.fake.UnconsumedFaults(); len(faults) > 0 {
		details := make([]string, 0, len(faults))
		for _, fault := range faults {
			details = append(details, fmt.Sprintf("endpoint=%q status=%d remaining=%d", fault.Endpoint, fault.Status, fault.Times))
		}
		messages = append(messages, "testkit: unconsumed fake GitHub faults: "+strings.Join(details, ", "))
	}
	if errs := h.fake.Errors(); len(errs) > 0 {
		details := make([]string, 0, len(errs))
		for _, err := range errs {
			details = append(details, err.Error())
		}
		messages = append(messages, "testkit: fake GitHub handler errors: "+strings.Join(details, "; "))
	}
	if len(messages) > 0 {
		messages = append(messages, h.diagnostics())
	}
	return messages
}

func (h *Harness) closeDBResources() error {
	var errs []error
	if err := h.closeReadOnlyDB(); err != nil {
		errs = append(errs, err)
	}
	h.mu.Lock()
	handle := h.gormDB
	h.gormDB = nil
	h.mu.Unlock()
	if handle != nil {
		if err := speeddb.Close(handle); err != nil {
			errs = append(errs, fmt.Errorf("closing state database: %w", err))
		}
	}
	return errors.Join(errs...)
}

func (h *Harness) closeLogFile() error {
	h.mu.Lock()
	file := h.logFile
	h.logFile = nil
	h.mu.Unlock()
	if file == nil {
		return nil
	}
	if err := file.Close(); err != nil {
		return fmt.Errorf("closing log file: %w", err)
	}
	return nil
}

func (h *Harness) waitKillDone() {
	h.mu.Lock()
	done := h.killDone
	h.mu.Unlock()
	if done == nil {
		return
	}
	select {
	case <-done:
	case <-time.After(h.opt.timeout + time.Second):
	}
}

// Restart stops the running service and starts it again on the same project
// directory, fake GitHub, repository and clock.
func (h *Harness) Restart() {
	h.t.Helper()
	if err := h.restart(); err != nil {
		h.t.Fatalf("testkit: restarting harness: %v", err)
	}
}

func (h *Harness) restart() error {
	h.mu.Lock()
	if h.stopped {
		h.mu.Unlock()
		return errors.New("harness is stopped")
	}
	h.mu.Unlock()
	h.waitKillDone()
	h.mu.Lock()
	killErr := h.killErr
	h.mu.Unlock()
	if killErr != nil {
		return fmt.Errorf("previous kill did not stop cleanly: %w", killErr)
	}
	driver, err := tierDriverFor(h.opt.tier)
	if err != nil {
		return err
	}
	if err := driver.restart(h); err != nil {
		return err
	}
	h.mu.Lock()
	h.started = true
	h.stopped = false
	h.killed = false
	h.killDone = nil
	h.killErr = nil
	h.mu.Unlock()
	return nil
}

// WaitIdle waits until the harness service has no queued or pending work.
func (h *Harness) WaitIdle() {
	h.t.Helper()
	if err := h.waitIdle(); err != nil {
		h.t.Fatalf("testkit: waiting for harness idle: %v", err)
	}
}

func (h *Harness) waitIdle() error {
	driver, err := tierDriverFor(h.opt.tier)
	if err != nil {
		return err
	}
	return driver.waitIdle(h)
}

// WaitCleanup advances the virtual clock and waits for retention cleanup rows to
// disappear from the state database.
func (h *Harness) WaitCleanup() {
	h.t.Helper()
	if err := h.waitCleanup(); err != nil {
		h.t.Fatalf("testkit: waiting for cleanup: %v", err)
	}
}

func (h *Harness) waitCleanup() error {
	if h.opt.tier == TierL3 {
		return errors.New("WaitCleanup is not available for L3 harnesses because time is not controllable")
	}
	interval, err := configDurationValue(h.configDoc, "train.cleanup-interval", time.Hour)
	if err != nil {
		return err
	}
	if interval <= 0 {
		interval = time.Hour
	}
	h.clock.Advance(interval)
	now := h.clock.Now().UTC()
	deadline := time.Now().Add(h.opt.timeout)
	for {
		count, err := h.cleanableRowCount(now)
		if err != nil {
			return err
		}
		if count == 0 {
			return nil
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("cleanable rows did not converge within %s\n%s", h.opt.timeout, h.diagnostics())
		}
		timer := time.NewTimer(2 * time.Millisecond)
		<-timer.C
	}
}

func (h *Harness) cleanableRowCount(now time.Time) (int64, error) {
	db, err := h.readOnlyDB()
	if err != nil {
		return 0, err
	}
	historyRetention, err := configDurationValue(h.configDoc, "train.history-retention", 90*24*time.Hour)
	if err != nil {
		return 0, err
	}
	eventRetention, err := configDurationValue(h.configDoc, "train.event-retention", 90*24*time.Hour)
	if err != nil {
		return 0, err
	}
	historyCutoff := now.Add(-historyRetention)
	eventCutoff := now.Add(-eventRetention)
	ctx, cancel := context.WithTimeout(context.Background(), h.opt.timeout)
	defer cancel()
	var total int64
	queries := []struct {
		query string
		args  []any
	}{
		{"SELECT COUNT(*) FROM segments WHERE state IN (?, ?) AND ended IS NOT NULL AND ended < ?", []any{"landed", "voided", historyCutoff}},
		{"SELECT COUNT(*) FROM actions WHERE status IN (?, ?) AND finished IS NOT NULL AND finished < ?", []any{"done", "failed", historyCutoff}},
		{"SELECT COUNT(*) FROM events WHERE at < ?", []any{eventCutoff}},
	}
	for _, item := range queries {
		var count int64
		if err := db.QueryRowContext(ctx, item.query, item.args...).Scan(&count); err != nil {
			return 0, fmt.Errorf("testkit: counting cleanable rows: %w", err)
		}
		total += count
	}
	return total, nil
}

// ProjectDir returns the sandbox project clone directory.
func (h *Harness) ProjectDir() string { return h.projectDir }

// GitHub returns the fake GitHub server owned by the harness.
func (h *Harness) GitHub() *FakeGitHub { return h.fake }

// Repo returns the sandbox repository fixture owned by the harness.
func (h *Harness) Repo() *Repo { return h.repo }

// Clock returns the controllable clock, or nil for L3 harnesses.
func (h *Harness) Clock() *Clock {
	if h.opt.tier == TierL3 {
		return nil
	}
	return h.clock
}

// Service returns the in-process train service for an L1 harness while it is running.
func (h *Harness) Service() *train.Service {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.service
}

// ServiceDB returns the in-process service database handle for an L1 or L2 harness while it is running.
func (h *Harness) ServiceDB() *gorm.DB {
	h.t.Helper()
	if h.opt.tier == TierL2 {
		rt := l2RuntimeIfPresent(h)
		if rt == nil {
			h.t.Fatal("testkit: L2 harness is not running")
		}
		rt.mu.Lock()
		db := rt.db
		running := rt.running
		rt.mu.Unlock()
		if !running || db == nil {
			h.t.Fatal("testkit: service database is not available")
		}
		return db
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.gormDB == nil {
		h.t.Fatal("testkit: service database is not available")
	}
	return h.gormDB
}

// BaseURL returns the HTTP base URL of an L2 or L3 harness.
func (h *Harness) BaseURL() string {
	h.t.Helper()
	url, err := h.baseURL()
	if err != nil {
		h.t.Fatalf("testkit: %v", err)
	}
	return url
}

func (h *Harness) baseURL() (string, error) {
	if h.opt.tier == TierL1 {
		return "", errors.New("BaseURL is not available for L1 harnesses: L1 does not expose HTTP")
	}
	driver, err := tierDriverFor(h.opt.tier)
	if err != nil {
		return "", err
	}
	return driver.baseURL(h)
}

func (h *Harness) logPath() string {
	return filepath.Join(h.logsDir, "daemon.log")
}

func (h *Harness) readStateDBPath() (string, error) {
	if _, err := os.Stat(h.stateDB); err != nil {
		return "", err
	}
	return h.stateDB, nil
}
