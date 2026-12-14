package testkit

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/merge-train/internal/train"
)

var testkitHTTPClient = &http.Client{
	Timeout: 5 * time.Second,
	Transport: &http.Transport{
		Proxy: nil,
	},
}

func fakeHTTPRequest(t *testing.T, method, url, body string) (int, []byte) {
	t.Helper()
	var reader io.Reader
	if body != "" {
		reader = strings.NewReader(body)
	}
	req, err := http.NewRequest(method, url, reader)
	if err != nil {
		t.Fatalf("building fake GitHub request: %v", err)
	}
	if body != "" {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := testkitHTTPClient.Do(req)
	if err != nil {
		t.Fatalf("%s %s: %v", method, url, err)
	}
	defer func() { _ = resp.Body.Close() }()
	data, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("reading response for %s %s: %v", method, url, err)
	}
	return resp.StatusCode, data
}

func startHarness(t *testing.T, opts ...Option) *Harness {
	t.Helper()
	h := NewHarness(t, opts...)
	h.Start()
	return h
}

// TestHarnessOptionsAndConfigMerge checks option application and config deep merge.
func TestHarnessOptionsAndConfigMerge(t *testing.T) {
	dir := t.TempDir()
	overridePath := filepath.Join(dir, "override.json")
	override := `{
		"train": {"poll_interval": "7s", "allowed_targets": ["main", "integ/*"]},
		"github": {"owner": "acme", "repo": "widget"}
	}`
	if err := os.WriteFile(overridePath, []byte(override), 0o644); err != nil {
		t.Fatalf("writing config override: %v", err)
	}
	start := time.Date(2026, 5, 6, 7, 8, 9, 0, time.UTC)
	h := NewHarness(t,
		WithTier(TierL1),
		WithRepoFixture("with-merge"),
		WithConfigFile(overridePath),
		WithConfigOverride("train.failure-timeout", 42*time.Second),
		WithClockStart(start),
		WithGitHubToken("explicit-token"),
		WithTimeout(2*time.Second),
	)
	if h.opt.tier != TierL1 || !h.opt.clockStart.Equal(start) || h.opt.githubToken != "explicit-token" || h.opt.timeout != 2*time.Second {
		t.Fatalf("options = %+v", h.opt)
	}
	if h.githubOwner != "acme" || h.githubRepo != "widget" {
		t.Fatalf("github coordinates = %s/%s, want acme/widget", h.githubOwner, h.githubRepo)
	}
	cfg, err := h.trainConfig()
	if err != nil {
		t.Fatalf("trainConfig() error = %v", err)
	}
	if cfg.PollInterval != 7*time.Second || cfg.FailureTimeout != 42*time.Second {
		t.Fatalf("train durations = poll %s failure %s", cfg.PollInterval, cfg.FailureTimeout)
	}
	if len(cfg.AllowedTargets) != 2 || cfg.AllowedTargets[0] != "main" || cfg.AllowedTargets[1] != "integ/*" {
		t.Fatalf("allowed targets = %#v", cfg.AllowedTargets)
	}
	if cfg.GitHub.BaseURL == "" || !strings.HasPrefix(cfg.GitHub.BaseURL, "http://127.0.0.1:") {
		t.Fatalf("train github base url = %q, want fake GitHub URL", cfg.GitHub.BaseURL)
	}
	if h.Repo().Head("feature") == "" {
		t.Fatal("with-merge fixture has no feature branch head")
	}
	if !h.Clock().Now().Equal(start) {
		t.Fatalf("clock now = %v, want %v", h.Clock().Now(), start)
	}
}

// TestHarnessL1SubmitCheckLandFlow checks a full L1 submit, check, land and event decode flow.
func TestHarnessL1SubmitCheckLandFlow(t *testing.T) {
	start := time.Date(2026, 3, 4, 5, 6, 7, 0, time.UTC)
	h := startHarness(t, WithTier(TierL1), WithRepoFixture("linear"), WithClockStart(start), WithTimeout(5*time.Second))
	root := filepath.Dir(h.ProjectDir())
	for _, path := range []string{
		filepath.Join(root, "remote.git"),
		h.ProjectDir(),
		filepath.Join(root, "sessions"),
	} {
		if info, err := os.Stat(path); err != nil || !info.IsDir() {
			t.Fatalf("sandbox path %s: info=%v err=%v", path, info, err)
		}
	}
	for _, path := range []string{
		filepath.Join(h.ProjectDir(), ".merge-train", "state.db"),
		filepath.Join(h.ProjectDir(), ".merge-train", "config.yaml"),
		filepath.Join(h.ProjectDir(), ".merge-train", ".gitignore"),
		filepath.Join(h.ProjectDir(), ".merge-train", "logs"),
		filepath.Join(h.ProjectDir(), ".merge-train", "backups"),
		filepath.Join(h.ProjectDir(), ".merge-train", "tmp"),
		filepath.Join(h.ProjectDir(), ".merge-train", "worktrees"),
	} {
		if _, err := os.Stat(path); err != nil {
			t.Fatalf("runtime layout path %s: %v", path, err)
		}
	}
	if _, err := h.baseURL(); err == nil || !strings.Contains(err.Error(), "L1") {
		t.Fatalf("baseURL() error = %v, want explicit L1 failure", err)
	}
	svc := h.Service()
	if svc == nil {
		t.Fatal("Service() is nil after Start")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := svc.TickNow(ctx, "main"); err != nil {
		t.Fatalf("initial TickNow(main): %v", err)
	}
	base := h.Repo().Head("main")
	status, err := svc.Status(ctx, train.StatusRequest{Target: "main"})
	if err != nil {
		t.Fatalf("initial Status: %v", err)
	}
	if status.TargetHead != base || status.NextBase != base {
		t.Fatalf("initial status = %+v, want target_head/next_base %s", status, base)
	}

	h.GitHub().SetProtection("main", RequiredCheck{Context: "unit", AppID: 1})
	h.GitHub().SetChecks(base, CheckRun{ID: 1, Name: "unit", AppID: 1, Status: "completed", Conclusion: "success", CheckSuiteID: 10})

	worktree := h.Repo().Worktree("session-a")
	head := worktree.Commit("train/main/seg1", map[string]string{"src/app.txt": "v3\n"})
	worktree.Push("train/main/seg1")
	h.GitHub().SetChecks(head, CheckRun{ID: 2, Name: "unit", AppID: 1, Status: "completed", Conclusion: "success", CheckSuiteID: 11})

	submitted, err := svc.Submit(ctx, train.SubmitRequest{
		Target:      "main",
		Branch:      "train/main/seg1",
		Head:        head,
		Base:        base,
		Tag:         "t1",
		RequestedBy: "dev",
	})
	if err != nil {
		t.Fatalf("Submit: %v", err)
	}
	if submitted.SegmentID == 0 || submitted.State != "accepted" || submitted.Position != 1 {
		t.Fatalf("submit response = %+v", submitted)
	}
	if err := svc.TickNow(ctx, "main"); err != nil {
		t.Fatalf("TickNow after submit: %v", err)
	}
	h.WaitIdle()
	if err := svc.TickNow(ctx, "main"); err != nil {
		t.Fatalf("TickNow after checks: %v", err)
	}
	h.WaitIdle()
	RequireSegmentState(t, h, int(submitted.SegmentID), "landed")

	status, err = svc.Status(ctx, train.StatusRequest{Target: "main"})
	if err != nil {
		t.Fatalf("Status after land: %v", err)
	}
	if status.TargetHead != head || status.NextBase != head || len(status.Segments) != 0 {
		t.Fatalf("status after land = %+v", status)
	}
	eventsResp, err := svc.Events(ctx, train.EventsRequest{Target: "main", Since: "0"})
	if err != nil {
		t.Fatalf("Events: %v", err)
	}
	raw, err := json.Marshal(eventsResp.Events)
	if err != nil {
		t.Fatalf("marshaling train events: %v", err)
	}
	var events []Event
	if err := json.Unmarshal(raw, &events); err != nil {
		t.Fatalf("decoding testkit events: %v", err)
	}
	RequireEvent(t, events, "segment_accepted", func(event Event) bool {
		return event.SegmentID != nil && *event.SegmentID == submitted.SegmentID && event.Fields["tag"] == "t1"
	})
	RequireEvent(t, events, "segment_landed", func(event Event) bool {
		return event.SegmentID != nil && *event.SegmentID == submitted.SegmentID && event.Target == "main" && event.SchemaVersion == 1
	})
}

// TestHarnessKillRestart checks that Kill preserves state and Restart recovers it.
func TestHarnessKillRestart(t *testing.T) {
	h := startHarness(t, WithTier(TierL1), WithTimeout(5*time.Second))
	originalService := h.Service()
	originalFake := h.GitHub()
	originalRepo := h.Repo()
	originalClock := h.Clock()
	originalDir := h.ProjectDir()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := originalService.TickNow(ctx, "main"); err != nil {
		t.Fatalf("initial TickNow: %v", err)
	}
	base := h.Repo().Head("main")
	worktree := h.Repo().Worktree("session-a")
	head := worktree.Commit("train/main/seg1", map[string]string{"file.txt": "change\n"})
	worktree.Push("train/main/seg1")
	submitted, err := originalService.Submit(ctx, train.SubmitRequest{
		Target: "main", Branch: "train/main/seg1", Head: head, Base: base, RequestedBy: "dev",
	})
	if err != nil {
		t.Fatalf("Submit: %v", err)
	}
	h.Kill("")
	if h.Service() != nil {
		t.Fatal("Service() is non-nil after Kill")
	}
	if _, err := os.Stat(h.stateDB); err != nil {
		t.Fatalf("state.db after Kill: %v", err)
	}
	db := h.ReadOnlyDB()
	var state string
	if err := db.QueryRow("SELECT state FROM segments WHERE id = ?", submitted.SegmentID).Scan(&state); err != nil {
		t.Fatalf("reading segment after Kill: %v", err)
	}
	if state != "accepted" {
		t.Fatalf("segment state after Kill = %q, want accepted", state)
	}
	h.Restart()
	if h.Service() == nil {
		t.Fatal("Service() is nil after Restart")
	}
	if h.GitHub() != originalFake || h.Repo() != originalRepo || h.Clock() != originalClock || h.ProjectDir() != originalDir {
		t.Fatal("Restart replaced sandbox substitutes or project directory")
	}
	h.WaitIdle()
	status, err := h.Service().Status(context.Background(), train.StatusRequest{Target: "main"})
	if err != nil {
		t.Fatalf("Status after Restart: %v", err)
	}
	if len(status.Segments) != 1 || status.Segments[0].SegmentID != submitted.SegmentID || status.Segments[0].Head != head {
		t.Fatalf("status after Restart = %+v", status)
	}
	if state := status.Segments[0].State; state != "accepted" && state != "checking" {
		t.Fatalf("segment state after Restart = %q, want accepted or checking", state)
	}
	if status.TargetHead != base {
		t.Fatalf("target head after Restart = %q, want %q", status.TargetHead, base)
	}
}

// TestHarnessWaitCleanup checks clock advancement and retention convergence.
func TestHarnessWaitCleanup(t *testing.T) {
	retention := 30 * 24 * time.Hour
	start := time.Date(2026, 2, 3, 4, 5, 6, 0, time.UTC)
	h := startHarness(t,
		WithTier(TierL1),
		WithClockStart(start),
		WithTimeout(5*time.Second),
		WithConfigOverride("train.cleanup-interval", time.Minute),
		WithConfigOverride("train.history-retention", retention),
		WithConfigOverride("train.event-retention", retention),
	)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if _, err := h.Service().Pause(ctx, train.PauseRequest{Target: "main", Reason: "maintenance", RequestedBy: "ops"}); err != nil {
		t.Fatalf("Pause: %v", err)
	}
	if _, err := h.Service().Resume(ctx, train.ResumeRequest{Target: "main", RequestedBy: "ops"}); err != nil {
		t.Fatalf("Resume: %v", err)
	}
	db := h.ReadOnlyDB()
	var before int
	if err := db.QueryRow("SELECT COUNT(*) FROM events").Scan(&before); err != nil {
		t.Fatalf("counting events before cleanup: %v", err)
	}
	if before != 2 {
		t.Fatalf("events before cleanup = %d, want 2", before)
	}
	h.Clock().Advance(retention + 24*time.Hour)
	h.WaitCleanup()
	if want := start.Add(retention + 24*time.Hour + time.Minute); !h.Clock().Now().Equal(want) {
		t.Fatalf("clock after WaitCleanup = %v, want %v", h.Clock().Now(), want)
	}
	var after int
	if err := db.QueryRow("SELECT COUNT(*) FROM events").Scan(&after); err != nil {
		t.Fatalf("counting events after cleanup: %v", err)
	}
	if after != 0 {
		t.Fatalf("events after cleanup = %d, want 0", after)
	}
	status, err := h.Service().Status(ctx, train.StatusRequest{Target: "main"})
	if err != nil {
		t.Fatalf("Status after cleanup: %v", err)
	}
	if status.Cursor != 2 {
		t.Fatalf("target cursor after cleanup = %d, want 2", status.Cursor)
	}
	if _, err := h.Service().Pause(ctx, train.PauseRequest{Target: "main", Reason: "again", RequestedBy: "ops"}); err != nil {
		t.Fatalf("Pause after cleanup: %v", err)
	}
	var nextID int64
	if err := db.QueryRow("SELECT MAX(id) FROM events").Scan(&nextID); err != nil {
		t.Fatalf("reading max event id: %v", err)
	}
	if nextID <= 2 {
		t.Fatalf("new event id = %d, want greater than 2", nextID)
	}
}

// TestHarnessTierAccessorsAndExplicitFailures checks tier-dependent clock, URL and cleanup behavior.
func TestHarnessTierAccessorsAndExplicitFailures(t *testing.T) {
	l1 := NewHarness(t, WithTier(TierL1))
	if l1.Clock() == nil {
		t.Fatal("L1 Clock() is nil")
	}
	if _, err := l1.baseURL(); err == nil || !strings.Contains(err.Error(), "L1") {
		t.Fatalf("L1 baseURL() error = %v", err)
	}
	l2 := NewHarness(t, WithTier(TierL2), WithRepoFixture("linear"))
	if l2.Clock() == nil {
		t.Fatal("L2 Clock() is nil")
	}
	if l2.Service() != nil {
		t.Fatal("L2 Service() is non-nil")
	}
	l3 := NewHarness(t, WithTier(TierL3), WithRepoFixture("linear"))
	if l3.Clock() != nil {
		t.Fatalf("L3 Clock() = %v, want nil", l3.Clock())
	}
	if err := l3.waitCleanup(); err == nil || !strings.Contains(err.Error(), "L3") {
		t.Fatalf("L3 waitCleanup() error = %v, want explicit failure", err)
	}
	if l3.Service() != nil {
		t.Fatal("L3 Service() is non-nil")
	}
}

// TestWaitCleanupAdvancesClockOnceAndPollsReadOnly checks WaitCleanup advances the clock once and every poll observes that fixed time without writing.
func TestWaitCleanupAdvancesClockOnceAndPollsReadOnly(t *testing.T) {
	start := time.Date(2026, 2, 3, 4, 5, 6, 0, time.UTC)
	interval := time.Minute
	h := NewHarness(t,
		WithTier(TierL1),
		WithClockStart(start),
		WithTimeout(2*time.Second),
		WithConfigOverride("train.cleanup-interval", interval),
	)
	probe := &cleanupProbe{clock: h.Clock(), nonzeroQueries: 15}
	db := sql.OpenDB(probe)
	h.mu.Lock()
	h.roDB = db
	h.mu.Unlock()

	if err := h.waitCleanup(); err != nil {
		t.Fatalf("waitCleanup() error = %v", err)
	}
	want := start.Add(interval)
	if got := h.Clock().Now(); !got.Equal(want) {
		t.Fatalf("clock after WaitCleanup = %v, want %v (single cleanup interval advance)", got, want)
	}
	if probe.execs != 0 {
		t.Fatalf("waitCleanup issued %d writes, want read-only polling", probe.execs)
	}
	if probe.queries != 18 {
		t.Fatalf("waitCleanup issued %d count queries, want 18 (six polls of three queries)", probe.queries)
	}
	for i, observed := range probe.observed {
		if !observed.Equal(want) {
			t.Fatalf("query %d observed clock %v, want fixed %v", i+1, observed, want)
		}
	}
}

type cleanupProbe struct {
	clock          *Clock
	nonzeroQueries int
	queries        int
	execs          int
	observed       []time.Time
}

func (p *cleanupProbe) Connect(context.Context) (driver.Conn, error) {
	return &cleanupProbeConn{probe: p}, nil
}

func (p *cleanupProbe) Driver() driver.Driver { return p }

func (p *cleanupProbe) Open(string) (driver.Conn, error) {
	return p.Connect(context.Background())
}

type cleanupProbeConn struct {
	probe *cleanupProbe
}

func (c *cleanupProbeConn) Prepare(string) (driver.Stmt, error) {
	return nil, errors.New("cleanup probe does not support prepared statements")
}

func (c *cleanupProbeConn) Close() error { return nil }

func (c *cleanupProbeConn) Begin() (driver.Tx, error) {
	return nil, errors.New("cleanup probe does not support transactions")
}

func (c *cleanupProbeConn) QueryContext(context.Context, string, []driver.NamedValue) (driver.Rows, error) {
	p := c.probe
	p.queries++
	p.observed = append(p.observed, p.clock.Now())
	value := int64(0)
	if p.queries <= p.nonzeroQueries {
		value = 1
	}
	return &cleanupProbeRows{value: value}, nil
}

func (c *cleanupProbeConn) ExecContext(context.Context, string, []driver.NamedValue) (driver.Result, error) {
	c.probe.execs++
	return nil, errors.New("cleanup probe is read-only")
}

type cleanupProbeRows struct {
	value    int64
	returned bool
}

func (r *cleanupProbeRows) Columns() []string { return []string{"count"} }

func (r *cleanupProbeRows) Close() error { return nil }

func (r *cleanupProbeRows) Next(dest []driver.Value) error {
	if r.returned {
		return io.EOF
	}
	r.returned = true
	dest[0] = r.value
	return nil
}
