package train

import (
	"bytes"
	"context"
	"fmt"
	"log/slog"
	"reflect"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"gorm.io/gorm"
)

type cleanupSyncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *cleanupSyncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *cleanupSyncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

type cleanupTestEnv struct {
	svc  *Service
	db   *gorm.DB
	clk  *testClock
	logs *cleanupSyncBuffer
}

func newCleanupTestEnv(t *testing.T, configure func(*Config)) *cleanupTestEnv {
	t.Helper()
	cfg := supportTestConfig()
	if configure != nil {
		configure(&cfg)
	}
	clk := newTestClock(supportTestTime)
	db := newStoreTestDB(t)
	logs := &cleanupSyncBuffer{}
	svc, err := New(Options{
		Config:   cfg,
		RepoRoot: t.TempDir(),
		DB:       db,
		Logger:   slog.New(slog.NewTextHandler(logs, &slog.HandlerOptions{Level: slog.LevelDebug})),
		Clock:    clk,
		GitHub:   newFakeGitHub(),
	})
	if err != nil {
		t.Fatalf("creating cleanup test service: %v", err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), testHangTimeout)
		defer cancel()
		_ = svc.Stop(ctx)
	})
	return &cleanupTestEnv{svc: svc, db: db, clk: clk, logs: logs}
}

func cleanupEventDraft(at time.Time, reason string) EventDraft {
	return EventDraft{
		Type:    "target_paused",
		At:      at.UTC(),
		Payload: map[string]any{"target": "main", "reason": reason, "requested_by": "tester"},
	}
}

func cleanupSegmentRow(repo, target, branch, state string, accepted time.Time, ended *time.Time) segmentRow {
	return segmentRow{
		Repo:        repo,
		Target:      target,
		Branch:      branch,
		Kind:        "segment",
		Base:        "base-" + branch,
		Head:        "head-" + branch,
		RequestedBy: "tester",
		State:       state,
		AcceptedAt:  accepted.UTC(),
		Ended:       ended,
	}
}

func cleanupSeedSegment(t *testing.T, env *cleanupTestEnv, row segmentRow, githubRunID int64, runEnded *time.Time, nullFailure bool) (segmentRow, runRow) {
	t.Helper()
	if err := env.svc.store.insertSegment(env.db, &row); err != nil {
		t.Fatalf("inserting segment %s: %v", row.Branch, err)
	}
	if githubRunID == 0 {
		return row, runRow{}
	}
	started := row.AcceptedAt
	run := runRow{
		SegmentID:   row.ID,
		GitHubRunID: githubRunID,
		RunAttempt:  1,
		URL:         fmt.Sprintf("https://example.test/runs/%d", githubRunID),
		Started:     &started,
		Ended:       runEnded,
		Verdict:     "failed",
		Conclusion:  "failure",
		FailedJobs:  `["unit"]`,
		FailedTests: `["TestExample"]`,
	}
	if err := env.svc.store.insertRun(env.db, &run); err != nil {
		t.Fatalf("inserting run %d: %v", githubRunID, err)
	}
	checkRun := storeTestCheckRun{
		RunID:      int64Ptr(run.ID),
		SegmentID:  row.ID,
		CheckRunID: githubRunID + 100000,
		Name:       "unit",
		AppID:      15368,
		Conclusion: "failure",
		State:      "completed",
		Started:    &started,
		Completed:  runEnded,
	}
	if err := storeTestCreateCheckRun(env.db, &checkRun); err != nil {
		t.Fatalf("inserting check run for %d: %v", githubRunID, err)
	}
	runID := run.ID
	failure := storeTestFailure{
		SegmentID:     row.ID,
		RunID:         &runID,
		Source:        "check_run",
		CheckName:     "unit",
		AppID:         15368,
		Context:       "unit",
		Test:          "TestExample",
		Job:           "unit",
		Conclusion:    "failure",
		Evidence:      `{}`,
		DiffFilesJSON: `[]`,
	}
	if err := storeTestCreateFailure(env.db, &failure); err != nil {
		t.Fatalf("inserting failure for segment %d: %v", row.ID, err)
	}
	if nullFailure {
		statusFailure := storeTestFailure{
			SegmentID:     row.ID,
			RunID:         nil,
			Source:        "commit_status",
			CheckName:     "ci/status",
			Context:       "ci/status",
			State:         "failure",
			TargetURL:     "https://example.test/status",
			Evidence:      `{}`,
			DiffFilesJSON: `[]`,
		}
		if err := storeTestCreateFailure(env.db, &statusFailure); err != nil {
			t.Fatalf("inserting commit status failure for segment %d: %v", row.ID, err)
		}
	}
	return row, run
}

func cleanupInsertAction(t *testing.T, env *cleanupTestEnv, target, kind, status string, created time.Time, finished *time.Time) int64 {
	t.Helper()
	id, err := env.svc.store.insertAction(env.db, actionRow{
		Repo:     env.svc.repoKey(),
		Target:   target,
		Kind:     kind,
		Intent:   `{}`,
		Status:   status,
		Created:  created.UTC(),
		Finished: finished,
	})
	if err != nil {
		t.Fatalf("inserting %s action: %v", status, err)
	}
	return id
}

func cleanupCount(t *testing.T, db *gorm.DB, table, where string, args ...any) int64 {
	t.Helper()
	var count int64
	query := db.Table(table)
	if where != "" {
		query = query.Where(where, args...)
	}
	if err := query.Count(&count).Error; err != nil {
		t.Fatalf("counting %s where %q: %v", table, where, err)
	}
	return count
}

func cleanupRequireCount(t *testing.T, db *gorm.DB, table, where string, want int64, args ...any) {
	t.Helper()
	if got := cleanupCount(t, db, table, where, args...); got != want {
		t.Errorf("%s count where %q = %d, want %d", table, where, got, want)
	}
}

func cleanupWaitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(testHangTimeout)
	for {
		if cond() {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(time.Millisecond)
	}
}

func cleanupBulkEvents(t *testing.T, db *gorm.DB, repo, target string, count int, at time.Time) (int64, int64) {
	t.Helper()
	var maxID int64
	if err := db.Table("events").Select("COALESCE(MAX(id), 0)").Scan(&maxID).Error; err != nil {
		t.Fatalf("reading max event id: %v", err)
	}
	rows := make([]eventRow, count)
	for i := range rows {
		rows[i] = eventRow{
			ID:      maxID + int64(i) + 1,
			Repo:    repo,
			Target:  target,
			At:      at.UTC(),
			Type:    "target_paused",
			Payload: `{"schema_version":1}`,
		}
	}
	if err := db.CreateInBatches(&rows, 200).Error; err != nil {
		t.Fatalf("bulk inserting events: %v", err)
	}
	last := maxID + int64(count)
	if err := db.Table("targets").Where("repo = ? AND target = ?", repo, target).
		UpdateColumn("last_cursor", gorm.Expr("MAX(last_cursor, ?)", last)).Error; err != nil {
		t.Fatalf("updating last_cursor: %v", err)
	}
	return maxID + 1, last
}

func cleanupBulkActions(t *testing.T, db *gorm.DB, repo, target string, count int, at time.Time, status string) (int64, int64) {
	t.Helper()
	var maxID int64
	if err := db.Table("actions").Select("COALESCE(MAX(id), 0)").Scan(&maxID).Error; err != nil {
		t.Fatalf("reading max action id: %v", err)
	}
	finished := at.UTC()
	rows := make([]actionRow, count)
	for i := range rows {
		rows[i] = actionRow{
			ID:       maxID + int64(i) + 1,
			Repo:     repo,
			Target:   target,
			Kind:     "land",
			Intent:   `{}`,
			Status:   status,
			Created:  at.UTC(),
			Finished: &finished,
		}
	}
	if err := db.CreateInBatches(&rows, 200).Error; err != nil {
		t.Fatalf("bulk inserting actions: %v", err)
	}
	return maxID + 1, maxID + int64(count)
}

func cleanupBulkSegments(t *testing.T, db *gorm.DB, repo, target string, count int, at time.Time) (int64, int64) {
	t.Helper()
	var maxID int64
	if err := db.Table("segments").Select("COALESCE(MAX(id), 0)").Scan(&maxID).Error; err != nil {
		t.Fatalf("reading max segment id: %v", err)
	}
	ended := at.UTC()
	accepted := at.Add(-time.Hour).UTC()
	rows := make([]segmentRow, count)
	for i := range rows {
		id := maxID + int64(i) + 1
		rows[i] = segmentRow{
			ID:          id,
			Repo:        repo,
			Target:      target,
			Branch:      fmt.Sprintf("train/%s/batch-%d", target, id),
			Kind:        "segment",
			Base:        fmt.Sprintf("base-%d", id),
			Head:        fmt.Sprintf("head-%d", id),
			RequestedBy: "tester",
			State:       "landed",
			AcceptedAt:  accepted,
			Ended:       &ended,
		}
	}
	if err := db.CreateInBatches(&rows, 200).Error; err != nil {
		t.Fatalf("bulk inserting segments: %v", err)
	}
	return maxID + 1, maxID + int64(count)
}

// TestCleanupRetentionRemovesExpiredHistory checks retention cleanup removes expired segments with cascades, finished actions and old events while keeping active and recent records.
func TestCleanupRetentionRemovesExpiredHistory(t *testing.T) {
	env := newCleanupTestEnv(t, func(cfg *Config) {
		cfg.HistoryRetention = 30 * 24 * time.Hour
		cfg.EventRetention = 45 * 24 * time.Hour
		cfg.CleanupInterval = time.Hour
	})
	repo := env.svc.repoKey()
	old := env.clk.Now()
	storeTestSeedTarget(t, env.db, env.svc.store, repo, "main")
	storeTestSeedTarget(t, env.db, env.svc.store, repo, "integ")

	oldEvents, _ := storeTestAppend(t, env.db, env.svc.store, repo, "main",
		cleanupEventDraft(old.Add(-2*time.Hour), "old-1"),
		cleanupEventDraft(old.Add(-time.Hour), "old-2"),
	)

	oldEnded := old.UTC()
	expiredLanded, expiredLandedRun := cleanupSeedSegment(t, env, cleanupSegmentRow(repo, "main", "train/main/expired-landed", "landed", old.Add(-3*time.Hour), &oldEnded), 9001, &oldEnded, true)
	expiredVoided, expiredVoidedRun := cleanupSeedSegment(t, env, cleanupSegmentRow(repo, "integ", "train/integ/expired-voided", "voided", old.Add(-4*time.Hour), &oldEnded), 9002, &oldEnded, false)

	pendingFinished := old.Add(-time.Minute)
	pendingActionOld := cleanupInsertAction(t, env, "main", "delete_branch", "pending", old.Add(-3*time.Hour), &pendingFinished)
	doneActionOld := cleanupInsertAction(t, env, "main", "delete_branch", "done", old.Add(-2*time.Hour), &oldEnded)
	failedActionOld := cleanupInsertAction(t, env, "integ", "land", "failed", old.Add(-2*time.Hour), &oldEnded)

	env.clk.Advance(60 * 24 * time.Hour)
	now := env.clk.Now()
	historyCutoff := now.Add(-env.svc.cfg.HistoryRetention)
	eventCutoff := now.Add(-env.svc.cfg.EventRetention)

	boundaryLanded, boundaryLandedRun := cleanupSeedSegment(t, env, cleanupSegmentRow(repo, "main", "train/main/boundary-landed", "landed", historyCutoff.Add(-time.Hour), &historyCutoff), 9003, &historyCutoff, false)
	recentEnded := now.Add(-time.Hour)
	recentLanded, recentLandedRun := cleanupSeedSegment(t, env, cleanupSegmentRow(repo, "main", "train/main/recent-landed", "landed", now.Add(-2*time.Hour), &recentEnded), 9004, &recentEnded, false)

	checkingStarted := old.Add(-5 * time.Hour)
	activeChecking, activeCheckingRun := cleanupSeedSegment(t, env, cleanupSegmentRow(repo, "main", "train/main/active-checking", "checking", checkingStarted, nil), 9005, nil, false)
	activePassed, _ := cleanupSeedSegment(t, env, cleanupSegmentRow(repo, "main", "train/main/active-passed", "passed", now.Add(-2*time.Hour), nil), 0, nil, false)
	activeFailed, _ := cleanupSeedSegment(t, env, cleanupSegmentRow(repo, "main", "train/main/active-failed", "failed", now.Add(-2*time.Hour), nil), 0, nil, false)
	activeAccepted, _ := cleanupSeedSegment(t, env, cleanupSegmentRow(repo, "integ", "train/integ/active-accepted", "accepted", old.Add(-10*time.Hour), nil), 0, nil, false)

	doneActionBoundary := cleanupInsertAction(t, env, "main", "delete_branch", "done", historyCutoff.Add(-time.Hour), &historyCutoff)
	doneActionRecent := cleanupInsertAction(t, env, "main", "delete_branch", "done", now.Add(-2*time.Hour), &recentEnded)
	failedActionRecent := cleanupInsertAction(t, env, "integ", "land", "failed", now.Add(-2*time.Hour), &recentEnded)
	otherActionOld := cleanupInsertAction(t, env, "main", "land", "running", old.Add(-2*time.Hour), &oldEnded)

	boundaryEventAt := eventCutoff
	recentEventAt := now.Add(-time.Hour)
	justExpiredEventAt := eventCutoff.Add(-time.Second)
	followingEvents, _ := storeTestAppend(t, env.db, env.svc.store, repo, "main",
		cleanupEventDraft(boundaryEventAt, "boundary"),
		cleanupEventDraft(recentEventAt, "recent"),
		cleanupEventDraft(justExpiredEventAt, "just-expired"),
	)
	if len(followingEvents) != 3 {
		t.Fatalf("following events = %d, want 3", len(followingEvents))
	}
	retainedEventIDs := map[int64]bool{
		followingEvents[0].ID: true,
		followingEvents[1].ID: true,
	}
	justExpiredEventID := followingEvents[2].ID

	mainBefore, found, err := env.svc.store.targetByKey(env.db, repo, "main")
	if err != nil || !found {
		t.Fatalf("loading main target before cleanup: found=%v err=%v", found, err)
	}
	integBefore, found, err := env.svc.store.targetByKey(env.db, repo, "integ")
	if err != nil || !found {
		t.Fatalf("loading integ target before cleanup: found=%v err=%v", found, err)
	}

	loop := newCleanupLoop(env.svc)
	stats, err := loop.runRound(context.Background())
	if err != nil {
		t.Fatalf("runRound: %v", err)
	}
	if stats.segments != 2 || stats.actions != 2 || stats.events != 3 {
		t.Errorf("cleanup stats = %+v, want segments=2 actions=2 events=3", stats)
	}
	if stats.batches != 3 || stats.maxBatch != 3 {
		t.Errorf("cleanup batches = %d max=%d, want 3/3", stats.batches, stats.maxBatch)
	}

	cleanupRequireCount(t, env.db, "segments", "id = ?", 0, expiredLanded.ID)
	cleanupRequireCount(t, env.db, "segments", "id = ?", 0, expiredVoided.ID)
	cleanupRequireCount(t, env.db, "runs", "segment_id = ?", 0, expiredLanded.ID)
	cleanupRequireCount(t, env.db, "runs", "segment_id = ?", 0, expiredVoided.ID)
	cleanupRequireCount(t, env.db, "check_runs", "run_id = ?", 0, expiredLandedRun.ID)
	cleanupRequireCount(t, env.db, "check_runs", "run_id = ?", 0, expiredVoidedRun.ID)
	cleanupRequireCount(t, env.db, "failures", "segment_id = ?", 0, expiredLanded.ID)
	cleanupRequireCount(t, env.db, "failures", "segment_id = ?", 0, expiredVoided.ID)

	for _, id := range []int64{
		boundaryLanded.ID,
		recentLanded.ID,
		activeChecking.ID,
		activePassed.ID,
		activeFailed.ID,
		activeAccepted.ID,
	} {
		cleanupRequireCount(t, env.db, "segments", "id = ?", 1, id)
	}
	cleanupRequireCount(t, env.db, "runs", "segment_id = ?", 1, boundaryLanded.ID)
	cleanupRequireCount(t, env.db, "runs", "segment_id = ?", 1, recentLanded.ID)
	cleanupRequireCount(t, env.db, "runs", "segment_id = ?", 1, activeChecking.ID)
	cleanupRequireCount(t, env.db, "check_runs", "run_id = ?", 1, boundaryLandedRun.ID)
	cleanupRequireCount(t, env.db, "check_runs", "run_id = ?", 1, recentLandedRun.ID)
	cleanupRequireCount(t, env.db, "check_runs", "run_id = ?", 1, activeCheckingRun.ID)
	cleanupRequireCount(t, env.db, "failures", "segment_id = ?", 1, boundaryLanded.ID)
	cleanupRequireCount(t, env.db, "failures", "segment_id = ?", 1, recentLanded.ID)
	cleanupRequireCount(t, env.db, "failures", "segment_id = ?", 1, activeChecking.ID)

	cleanupRequireCount(t, env.db, "actions", "id = ?", 0, doneActionOld)
	cleanupRequireCount(t, env.db, "actions", "id = ?", 0, failedActionOld)
	cleanupRequireCount(t, env.db, "actions", "id = ?", 1, pendingActionOld)
	cleanupRequireCount(t, env.db, "actions", "id = ?", 1, doneActionBoundary)
	cleanupRequireCount(t, env.db, "actions", "id = ?", 1, doneActionRecent)
	cleanupRequireCount(t, env.db, "actions", "id = ?", 1, failedActionRecent)
	cleanupRequireCount(t, env.db, "actions", "id = ?", 1, otherActionOld)

	for _, oldEvent := range oldEvents {
		cleanupRequireCount(t, env.db, "events", "id = ?", 0, oldEvent.ID)
	}
	cleanupRequireCount(t, env.db, "events", "id = ?", 0, justExpiredEventID)
	remainingEvents, err := env.svc.store.eventsAfter(env.db, repo, "main", 0, 0, 0)
	if err != nil {
		t.Fatalf("reading remaining events: %v", err)
	}
	if len(remainingEvents) != len(retainedEventIDs) {
		t.Errorf("remaining events = %d, want %d", len(remainingEvents), len(retainedEventIDs))
	}
	for _, event := range remainingEvents {
		if !retainedEventIDs[event.ID] {
			t.Errorf("unexpected retained event id=%d type=%s", event.ID, event.Type)
		}
	}

	mainAfter, found, err := env.svc.store.targetByKey(env.db, repo, "main")
	if err != nil || !found {
		t.Fatalf("loading main target after cleanup: found=%v err=%v", found, err)
	}
	wantMain := mainBefore
	wantMain.CleanedEventID = justExpiredEventID
	if !reflect.DeepEqual(mainAfter, wantMain) {
		t.Errorf("main target changed during cleanup: before=%+v after=%+v want cleaned=%d", mainBefore, mainAfter, justExpiredEventID)
	}
	integAfter, found, err := env.svc.store.targetByKey(env.db, repo, "integ")
	if err != nil || !found {
		t.Fatalf("loading integ target after cleanup: found=%v err=%v", found, err)
	}
	if !reflect.DeepEqual(integAfter, integBefore) {
		t.Errorf("integ target changed during cleanup: before=%+v after=%+v", integBefore, integAfter)
	}
	cleanupRequireCount(t, env.db, "targets", "", 2)
}

// TestCleanupBatchesAtMost1000 checks each cleanup batch selects at most 1000 rows and loops until every expired row is removed.
func TestCleanupBatchesAtMost1000(t *testing.T) {
	env := newCleanupTestEnv(t, func(cfg *Config) {
		cfg.HistoryRetention = 30 * 24 * time.Hour
		cfg.EventRetention = 30 * 24 * time.Hour
		cfg.CleanupInterval = time.Hour
	})
	repo := env.svc.repoKey()
	storeTestSeedTarget(t, env.db, env.svc.store, repo, "main")
	old := env.clk.Now().Add(-31 * 24 * time.Hour)

	cleanupBulkSegments(t, env.db, repo, "main", 1005, old)
	cleanupBulkActions(t, env.db, repo, "main", 1205, old, "done")
	firstEventID, lastEventID := cleanupBulkEvents(t, env.db, repo, "main", 2501, old)
	if firstEventID != 1 || lastEventID != 2501 {
		t.Fatalf("bulk events ids = %d..%d, want 1..2501", firstEventID, lastEventID)
	}

	now := env.clk.Now()
	recentEnded := now.Add(-time.Hour)
	recentSegment, _ := cleanupSeedSegment(t, env, cleanupSegmentRow(repo, "main", "train/main/recent", "landed", now.Add(-2*time.Hour), &recentEnded), 0, nil, false)
	recentAction := cleanupInsertAction(t, env, "main", "land", "done", now.Add(-2*time.Hour), &recentEnded)
	recentEvents, cursor := storeTestAppend(t, env.db, env.svc.store, repo, "main", cleanupEventDraft(now.Add(-time.Hour), "recent"))
	if cursor != 2502 || len(recentEvents) != 1 || recentEvents[0].ID != 2502 {
		t.Fatalf("recent event = %+v cursor=%d, want id 2502", recentEvents, cursor)
	}

	loop := newCleanupLoop(env.svc)
	stats, err := loop.runRound(context.Background())
	if err != nil {
		t.Fatalf("runRound: %v", err)
	}
	if stats.segments != 1005 || stats.actions != 1205 || stats.events != 2501 {
		t.Errorf("cleanup stats = %+v, want segments=1005 actions=1205 events=2501", stats)
	}
	if stats.maxBatch != 1000 {
		t.Errorf("cleanup max batch = %d, want 1000", stats.maxBatch)
	}
	if stats.batches != 7 {
		t.Errorf("cleanup batches = %d, want 7 (2 segments + 2 actions + 3 events)", stats.batches)
	}

	cleanupRequireCount(t, env.db, "segments", "", 1)
	cleanupRequireCount(t, env.db, "segments", "id = ?", 1, recentSegment.ID)
	cleanupRequireCount(t, env.db, "actions", "", 1)
	cleanupRequireCount(t, env.db, "actions", "id = ?", 1, recentAction)
	cleanupRequireCount(t, env.db, "events", "", 1)
	cleanupRequireCount(t, env.db, "events", "id = ?", 1, recentEvents[0].ID)

	row, found, err := env.svc.store.targetByKey(env.db, repo, "main")
	if err != nil || !found {
		t.Fatalf("loading target after batch cleanup: found=%v err=%v", found, err)
	}
	if row.LastCursor != 2502 {
		t.Errorf("last_cursor after batch cleanup = %d, want 2502", row.LastCursor)
	}
	if row.CleanedEventID != lastEventID {
		t.Errorf("cleaned_event_id after batch cleanup = %d, want %d", row.CleanedEventID, lastEventID)
	}
}

// TestCleanupFailureRetriesNextCycle checks a failed cleanup logs, leaves state untouched and succeeds on the next scheduled cycle.
func TestCleanupFailureRetriesNextCycle(t *testing.T) {
	env := newCleanupTestEnv(t, func(cfg *Config) {
		cfg.HistoryRetention = 30 * 24 * time.Hour
		cfg.EventRetention = 30 * 24 * time.Hour
		cfg.CleanupInterval = time.Hour
	})
	repo := env.svc.repoKey()
	storeTestSeedTarget(t, env.db, env.svc.store, repo, "main")
	old := env.clk.Now().Add(-31 * 24 * time.Hour)
	oldEnded := old.UTC()

	expiredSegment, expiredRun := cleanupSeedSegment(t, env, cleanupSegmentRow(repo, "main", "train/main/expired", "landed", old.Add(-time.Hour), &oldEnded), 9101, &oldEnded, true)
	expiredAction := cleanupInsertAction(t, env, "main", "land", "done", old, &oldEnded)
	expiredEvents, cursorBefore := storeTestAppend(t, env.db, env.svc.store, repo, "main", cleanupEventDraft(old, "expired"))
	if cursorBefore != 1 || len(expiredEvents) != 1 {
		t.Fatalf("expired event seed = %+v cursor=%d", expiredEvents, cursorBefore)
	}
	pendingAction := cleanupInsertAction(t, env, "main", "delete_branch", "pending", old, nil)
	activeAccepted := old.Add(-time.Hour)
	activeSegment, activeRun := cleanupSeedSegment(t, env, cleanupSegmentRow(repo, "main", "train/main/active", "checking", activeAccepted, nil), 9102, nil, false)

	targetBefore, found, err := env.svc.store.targetByKey(env.db, repo, "main")
	if err != nil || !found {
		t.Fatalf("loading target before cleanup: found=%v err=%v", found, err)
	}

	if err := env.db.Exec("CREATE TRIGGER cleanup_block_segments BEFORE DELETE ON segments BEGIN SELECT RAISE(ABORT, 'injected cleanup failure'); END").Error; err != nil {
		t.Fatalf("creating failure trigger: %v", err)
	}
	loop := newCleanupLoop(env.svc)
	if err := loop.Start(context.Background()); err != nil {
		t.Fatalf("starting cleanup loop: %v", err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), testHangTimeout)
		defer cancel()
		_ = loop.Stop(ctx)
	})

	env.clk.waitForAfter(t)
	env.clk.Advance(time.Hour)
	cleanupWaitFor(t, "cleanup failure log", func() bool {
		return strings.Contains(env.logs.String(), "train retention cleanup failed")
	})

	cleanupRequireCount(t, env.db, "segments", "id = ?", 1, expiredSegment.ID)
	cleanupRequireCount(t, env.db, "runs", "id = ?", 1, expiredRun.ID)
	cleanupRequireCount(t, env.db, "actions", "id = ?", 1, expiredAction)
	cleanupRequireCount(t, env.db, "events", "id = ?", 1, expiredEvents[0].ID)
	cleanupRequireCount(t, env.db, "segments", "id = ?", 1, activeSegment.ID)
	cleanupRequireCount(t, env.db, "runs", "id = ?", 1, activeRun.ID)
	cleanupRequireCount(t, env.db, "actions", "id = ?", 1, pendingAction)
	targetAfterFailure, found, err := env.svc.store.targetByKey(env.db, repo, "main")
	if err != nil || !found {
		t.Fatalf("loading target after failed cleanup: found=%v err=%v", found, err)
	}
	if !reflect.DeepEqual(targetAfterFailure, targetBefore) {
		t.Errorf("target changed after failed cleanup: before=%+v after=%+v", targetBefore, targetAfterFailure)
	}

	if err := env.db.Exec("DROP TRIGGER cleanup_block_segments").Error; err != nil {
		t.Fatalf("dropping failure trigger: %v", err)
	}
	env.clk.waitForAfter(t)
	env.clk.Advance(time.Hour)
	cleanupWaitFor(t, "retry cleanup deletion", func() bool {
		var count int64
		if err := env.db.Table("events").Where("id = ?", expiredEvents[0].ID).Count(&count).Error; err != nil {
			return false
		}
		return count == 0
	})

	cleanupRequireCount(t, env.db, "segments", "id = ?", 0, expiredSegment.ID)
	cleanupRequireCount(t, env.db, "runs", "id = ?", 0, expiredRun.ID)
	cleanupRequireCount(t, env.db, "check_runs", "run_id = ?", 0, expiredRun.ID)
	cleanupRequireCount(t, env.db, "failures", "segment_id = ?", 0, expiredSegment.ID)
	cleanupRequireCount(t, env.db, "actions", "id = ?", 0, expiredAction)
	cleanupRequireCount(t, env.db, "events", "id = ?", 0, expiredEvents[0].ID)
	cleanupRequireCount(t, env.db, "segments", "id = ?", 1, activeSegment.ID)
	cleanupRequireCount(t, env.db, "runs", "id = ?", 1, activeRun.ID)
	cleanupRequireCount(t, env.db, "actions", "id = ?", 1, pendingAction)
	targetAfterRetry, found, err := env.svc.store.targetByKey(env.db, repo, "main")
	if err != nil || !found {
		t.Fatalf("loading target after retry: found=%v err=%v", found, err)
	}
	wantAfterRetry := targetBefore
	wantAfterRetry.CleanedEventID = expiredEvents[0].ID
	if !reflect.DeepEqual(targetAfterRetry, wantAfterRetry) {
		t.Errorf("target changed after retry cleanup: before=%+v after=%+v want cleaned=%d", targetBefore, targetAfterRetry, expiredEvents[0].ID)
	}
}

// TestCleanupEventDeletionAndCleanedPositionRollBackTogether checks deleting events and updating cleaned_event_id commit or roll back as one transaction.
func TestCleanupEventDeletionAndCleanedPositionRollBackTogether(t *testing.T) {
	env := newCleanupTestEnv(t, func(cfg *Config) {
		cfg.HistoryRetention = 30 * 24 * time.Hour
		cfg.EventRetention = 30 * 24 * time.Hour
		cfg.CleanupInterval = time.Hour
	})
	repo := env.svc.repoKey()
	storeTestSeedTarget(t, env.db, env.svc.store, repo, "main")
	old := env.clk.Now().Add(-31 * 24 * time.Hour)
	expiredEvents, _ := storeTestAppend(t, env.db, env.svc.store, repo, "main",
		cleanupEventDraft(old, "expired-1"),
		cleanupEventDraft(old.Add(time.Minute), "expired-2"),
	)
	if len(expiredEvents) != 2 {
		t.Fatalf("seeded events = %d, want 2", len(expiredEvents))
	}
	targetBefore, found, err := env.svc.store.targetByKey(env.db, repo, "main")
	if err != nil || !found {
		t.Fatalf("loading target before cleanup: found=%v err=%v", found, err)
	}
	if err := env.db.Exec("CREATE TRIGGER cleanup_block_cleaned_event BEFORE UPDATE OF cleaned_event_id ON targets BEGIN SELECT RAISE(ABORT, 'injected cleaned update failure'); END").Error; err != nil {
		t.Fatalf("creating cleaned_event_id trigger: %v", err)
	}

	loop := newCleanupLoop(env.svc)
	if _, err := loop.runRound(context.Background()); err == nil {
		t.Fatal("runRound succeeded while cleaned_event_id update was blocked")
	}
	for _, event := range expiredEvents {
		cleanupRequireCount(t, env.db, "events", "id = ?", 1, event.ID)
	}
	targetAfterFailure, found, err := env.svc.store.targetByKey(env.db, repo, "main")
	if err != nil || !found {
		t.Fatalf("loading target after failed cleanup: found=%v err=%v", found, err)
	}
	if !reflect.DeepEqual(targetAfterFailure, targetBefore) {
		t.Errorf("target changed after failed cleanup: before=%+v after=%+v", targetBefore, targetAfterFailure)
	}

	if err := env.db.Exec("DROP TRIGGER cleanup_block_cleaned_event").Error; err != nil {
		t.Fatalf("dropping cleaned_event_id trigger: %v", err)
	}
	stats, err := loop.runRound(context.Background())
	if err != nil {
		t.Fatalf("runRound after dropping trigger: %v", err)
	}
	if stats.events != 2 {
		t.Errorf("cleanup deleted %d events, want 2", stats.events)
	}
	cleanupRequireCount(t, env.db, "events", "", 0)
	targetAfterRetry, found, err := env.svc.store.targetByKey(env.db, repo, "main")
	if err != nil || !found {
		t.Fatalf("loading target after retry cleanup: found=%v err=%v", found, err)
	}
	if targetAfterRetry.CleanedEventID != expiredEvents[1].ID {
		t.Errorf("cleaned_event_id after retry = %d, want %d", targetAfterRetry.CleanedEventID, expiredEvents[1].ID)
	}
}

// TestCleanupEventDeletionAndCleanedPositionMonotonic checks a later cleanup of a lower event id never lowers cleaned_event_id.
func TestCleanupEventDeletionAndCleanedPositionMonotonic(t *testing.T) {
	env := newCleanupTestEnv(t, func(cfg *Config) {
		cfg.HistoryRetention = 30 * 24 * time.Hour
		cfg.EventRetention = 30 * 24 * time.Hour
		cfg.CleanupInterval = time.Hour
	})
	repo := env.svc.repoKey()
	storeTestSeedTarget(t, env.db, env.svc.store, repo, "main")
	now := env.clk.Now()
	old := now.Add(-31 * 24 * time.Hour)
	seeded, cursor := storeTestAppend(t, env.db, env.svc.store, repo, "main",
		cleanupEventDraft(old, "old-1"),
		cleanupEventDraft(old.Add(time.Minute), "old-2"),
		cleanupEventDraft(now.Add(-time.Hour), "recent-3"),
		cleanupEventDraft(old.Add(3*time.Minute), "old-4"),
		cleanupEventDraft(old.Add(4*time.Minute), "old-5"),
	)
	if len(seeded) != 5 || seeded[0].ID != 1 || seeded[4].ID != 5 || cursor != 5 {
		t.Fatalf("seeded events = %+v cursor=%d, want ids 1..5 cursor 5", seeded, cursor)
	}

	loop := newCleanupLoop(env.svc)
	stats, err := loop.runRound(context.Background())
	if err != nil {
		t.Fatalf("first runRound: %v", err)
	}
	if stats.events != 4 {
		t.Errorf("first cleanup deleted %d events, want 4", stats.events)
	}
	for _, id := range []int64{1, 2, 4, 5} {
		cleanupRequireCount(t, env.db, "events", "id = ?", 0, id)
	}
	cleanupRequireCount(t, env.db, "events", "id = ?", 1, seeded[2].ID)
	row, found, err := env.svc.store.targetByKey(env.db, repo, "main")
	if err != nil || !found {
		t.Fatalf("loading target after first cleanup: found=%v err=%v", found, err)
	}
	if row.CleanedEventID != 5 {
		t.Fatalf("cleaned_event_id after first cleanup = %d, want 5", row.CleanedEventID)
	}

	env.clk.Advance(30 * 24 * time.Hour)
	stats, err = loop.runRound(context.Background())
	if err != nil {
		t.Fatalf("second runRound: %v", err)
	}
	if stats.events != 1 {
		t.Errorf("second cleanup deleted %d events, want 1", stats.events)
	}
	cleanupRequireCount(t, env.db, "events", "", 0)
	row, found, err = env.svc.store.targetByKey(env.db, repo, "main")
	if err != nil || !found {
		t.Fatalf("loading target after second cleanup: found=%v err=%v", found, err)
	}
	if row.CleanedEventID != 5 {
		t.Errorf("cleaned_event_id after lower id cleanup = %d, want 5", row.CleanedEventID)
	}
	_, err = env.svc.Events(context.Background(), EventsRequest{
		Target: "main",
		Since:  strconv.FormatInt(seeded[2].ID, 10),
	})
	code, status, ext := problemCode(t, err)
	if code != "urn:merge-train:cursor-expired" || status != 410 {
		t.Fatalf("since %d error = %s status %d, want cursor-expired 410", seeded[2].ID, code, status)
	}
	if ext["oldest_supported_cursor"] != int64(5) || ext["latest_cursor"] != int64(5) {
		t.Errorf("since %d extensions = %v, want oldest 5 latest 5", seeded[2].ID, ext)
	}
	empty, err := env.svc.Events(context.Background(), EventsRequest{Target: "main", Since: "5"})
	if err != nil {
		t.Fatalf("Events at cursor 5: %v", err)
	}
	if len(empty.Events) != 0 || empty.NextCursor != 5 || empty.HasMore {
		t.Errorf("Events at cursor 5 = %+v, want empty at 5", empty)
	}
}

// TestCleanupLoopStopsWithoutLeak checks the cleanup loop stops cleanly, is idempotent and leaves no goroutine behind.
func TestCleanupLoopStopsWithoutLeak(t *testing.T) {
	env := newCleanupTestEnv(t, func(cfg *Config) {
		cfg.HistoryRetention = 30 * 24 * time.Hour
		cfg.EventRetention = 30 * 24 * time.Hour
		cfg.CleanupInterval = time.Hour
	})
	repo := env.svc.repoKey()
	storeTestSeedTarget(t, env.db, env.svc.store, repo, "main")
	old := env.clk.Now().Add(-31 * 24 * time.Hour)
	oldEnded := old.UTC()
	expiredSegment, _ := cleanupSeedSegment(t, env, cleanupSegmentRow(repo, "main", "train/main/old", "landed", old.Add(-time.Hour), &oldEnded), 0, nil, false)
	expiredEvents, _ := storeTestAppend(t, env.db, env.svc.store, repo, "main", cleanupEventDraft(old, "old"))

	loop := newCleanupLoop(env.svc)
	if err := loop.Start(context.Background()); err != nil {
		t.Fatalf("starting cleanup loop: %v", err)
	}
	env.clk.waitForAfter(t)
	cleanupRequireCount(t, env.db, "segments", "id = ?", 1, expiredSegment.ID)
	cleanupRequireCount(t, env.db, "events", "id = ?", 1, expiredEvents[0].ID)
	env.clk.Advance(time.Hour)
	cleanupWaitFor(t, "cleanup round completion", func() bool {
		var segments, events int64
		if err := env.db.Table("segments").Where("id = ?", expiredSegment.ID).Count(&segments).Error; err != nil {
			return false
		}
		if err := env.db.Table("events").Where("id = ?", expiredEvents[0].ID).Count(&events).Error; err != nil {
			return false
		}
		return segments == 0 && events == 0
	})

	ctx, cancel := context.WithTimeout(context.Background(), testHangTimeout)
	defer cancel()
	if err := loop.Stop(ctx); err != nil {
		t.Fatalf("stopping cleanup loop: %v", err)
	}
	waitForGoroutineGone(t, "train.(*cleanupLoop).loop")
	if err := loop.Stop(ctx); err != nil {
		t.Errorf("second Stop: %v, want nil", err)
	}
	waitCtx, waitCancel := context.WithTimeout(context.Background(), testHangTimeout)
	defer waitCancel()
	if err := loop.WaitIdle(waitCtx); err != nil {
		t.Errorf("WaitIdle after Stop: %v", err)
	}
	loop.mu.Lock()
	started := loop.started
	loop.mu.Unlock()
	if started {
		t.Error("cleanup loop reports started after Stop")
	}
}

// TestCursorExpiredAfterCleanup checks cursor-expired and boundary cursors after retention cleanup deletes old events and the id sequence keeps advancing.
func TestCursorExpiredAfterCleanup(t *testing.T) {
	env := newCleanupTestEnv(t, func(cfg *Config) {
		cfg.HistoryRetention = 30 * 24 * time.Hour
		cfg.EventRetention = 30 * 24 * time.Hour
		cfg.CleanupInterval = time.Hour
	})
	repo := env.svc.repoKey()
	storeTestSeedTarget(t, env.db, env.svc.store, repo, "main")

	oldEvents, _ := storeTestAppend(t, env.db, env.svc.store, repo, "main",
		cleanupEventDraft(env.clk.Now().Add(-2*time.Hour), "old-1"),
		cleanupEventDraft(env.clk.Now().Add(-time.Hour), "old-2"),
	)
	env.clk.Advance(31 * 24 * time.Hour)
	now := env.clk.Now()
	recentEvents, cursor := storeTestAppend(t, env.db, env.svc.store, repo, "main",
		cleanupEventDraft(now.Add(-2*time.Hour), "recent-1"),
		cleanupEventDraft(now.Add(-time.Hour), "recent-2"),
	)
	if cursor != 4 || len(recentEvents) != 2 || recentEvents[0].ID != 3 || recentEvents[1].ID != 4 {
		t.Fatalf("seeded events = %+v cursor=%d, want ids 3,4 cursor 4", recentEvents, cursor)
	}

	loop := newCleanupLoop(env.svc)
	stats, err := loop.runRound(context.Background())
	if err != nil {
		t.Fatalf("first runRound: %v", err)
	}
	if stats.events != 2 {
		t.Errorf("first cleanup deleted %d events, want 2", stats.events)
	}
	for _, oldEvent := range oldEvents {
		cleanupRequireCount(t, env.db, "events", "id = ?", 0, oldEvent.ID)
	}
	cleanupRequireCount(t, env.db, "events", "id = ?", 1, recentEvents[0].ID)
	cleanupRequireCount(t, env.db, "events", "id = ?", 1, recentEvents[1].ID)
	row, found, err := env.svc.store.targetByKey(env.db, repo, "main")
	if err != nil || !found {
		t.Fatalf("loading target after cleanup: found=%v err=%v", found, err)
	}
	if row.LastCursor != 4 {
		t.Fatalf("last_cursor after cleanup = %d, want 4", row.LastCursor)
	}

	expiredCases := []string{"0", strconv.FormatInt(recentEvents[0].ID-2, 10)}
	for _, since := range expiredCases {
		_, err := env.svc.Events(context.Background(), EventsRequest{Target: "main", Since: since})
		code, status, ext := problemCode(t, err)
		if code != "urn:merge-train:cursor-expired" || status != 410 {
			t.Fatalf("since %s error = %s status %d, want cursor-expired 410", since, code, status)
		}
		if ext["oldest_supported_cursor"] != recentEvents[0].ID-1 || ext["latest_cursor"] != int64(4) {
			t.Errorf("since %s extensions = %v, want oldest %d latest 4", since, ext, recentEvents[0].ID-1)
		}
	}

	boundary, err := env.svc.Events(context.Background(), EventsRequest{
		Target: "main",
		Since:  strconv.FormatInt(recentEvents[0].ID-1, 10),
	})
	if err != nil {
		t.Fatalf("Events at oldest supported cursor: %v", err)
	}
	if got, want := eventsIDs(boundary.Events), []int64{3, 4}; !reflect.DeepEqual(got, want) {
		t.Errorf("boundary ids = %v, want %v", got, want)
	}
	if boundary.NextCursor != 4 || boundary.HasMore {
		t.Errorf("boundary next_cursor=%d has_more=%v, want 4/false", boundary.NextCursor, boundary.HasMore)
	}

	current, err := env.svc.Events(context.Background(), EventsRequest{Target: "main", Since: "4"})
	if err != nil {
		t.Fatalf("Events at current cursor: %v", err)
	}
	if len(current.Events) != 0 || current.NextCursor != 4 || current.HasMore {
		t.Errorf("current cursor response = %+v, want empty at 4", current)
	}

	newEvents, newCursor := storeTestAppend(t, env.db, env.svc.store, repo, "main", cleanupEventDraft(now, "new"))
	if newCursor != 5 || len(newEvents) != 1 || newEvents[0].ID != 5 {
		t.Fatalf("new event after cleanup = %+v cursor=%d, want id 5", newEvents, newCursor)
	}

	env.clk.Advance(31 * 24 * time.Hour)
	if _, err := loop.runRound(context.Background()); err != nil {
		t.Fatalf("second runRound: %v", err)
	}
	cleanupRequireCount(t, env.db, "events", "", 0)
	row, found, err = env.svc.store.targetByKey(env.db, repo, "main")
	if err != nil || !found {
		t.Fatalf("loading target after full cleanup: found=%v err=%v", found, err)
	}
	if row.LastCursor != 5 {
		t.Errorf("last_cursor after full cleanup = %d, want 5", row.LastCursor)
	}

	_, err = env.svc.Events(context.Background(), EventsRequest{Target: "main", Since: "4"})
	code, status, ext := problemCode(t, err)
	if code != "urn:merge-train:cursor-expired" || status != 410 {
		t.Fatalf("no retained events error = %s status %d, want cursor-expired 410", code, status)
	}
	if ext["oldest_supported_cursor"] != int64(5) || ext["latest_cursor"] != int64(5) {
		t.Errorf("no retained extensions = %v, want both 5", ext)
	}
	empty, err := env.svc.Events(context.Background(), EventsRequest{Target: "main", Since: "5"})
	if err != nil {
		t.Fatalf("Events at latest with no retained events: %v", err)
	}
	if len(empty.Events) != 0 || empty.NextCursor != 5 || empty.HasMore {
		t.Errorf("empty retained response = %+v, want empty at 5", empty)
	}
	afterDelete, afterDeleteCursor := storeTestAppend(t, env.db, env.svc.store, repo, "main", cleanupEventDraft(env.clk.Now(), "post-delete"))
	if afterDeleteCursor != 6 || len(afterDelete) != 1 || afterDelete[0].ID != 6 {
		t.Errorf("event after full deletion = %+v cursor=%d, want id 6", afterDelete, afterDeleteCursor)
	}
}

// TestCleanupGapBeforeNextEventNotCursorExpired checks cleanup keeps reading from the caller's last position when another target's events created an id gap.
func TestCleanupGapBeforeNextEventNotCursorExpired(t *testing.T) {
	env := newCleanupTestEnv(t, func(cfg *Config) {
		cfg.HistoryRetention = 30 * 24 * time.Hour
		cfg.EventRetention = 30 * 24 * time.Hour
		cfg.CleanupInterval = time.Hour
	})
	repo := env.svc.repoKey()
	storeTestSeedTarget(t, env.db, env.svc.store, repo, "main")
	storeTestSeedTarget(t, env.db, env.svc.store, repo, "integ")

	oldAt := env.clk.Now().Add(-2 * time.Hour)
	mainOld, _ := storeTestAppend(t, env.db, env.svc.store, repo, "main",
		cleanupEventDraft(oldAt, "old-main-1"),
		cleanupEventDraft(oldAt.Add(time.Minute), "old-main-2"),
	)
	integDrafts := make([]EventDraft, 8)
	for i := range integDrafts {
		integDrafts[i] = cleanupEventDraft(oldAt.Add(time.Duration(i+2)*time.Minute), fmt.Sprintf("old-integ-%d", i+1))
	}
	integOld, _ := storeTestAppend(t, env.db, env.svc.store, repo, "integ", integDrafts...)
	if len(mainOld) != 2 || mainOld[0].ID != 1 || mainOld[1].ID != 2 ||
		len(integOld) != 8 || integOld[0].ID != 3 || integOld[7].ID != 10 {
		t.Fatalf("seeded old events = main %+v, integ %+v, want ids 1,2 and 3..10", mainOld, integOld)
	}

	env.clk.Advance(31 * 24 * time.Hour)
	now := env.clk.Now()
	mainNew, mainNewCursor := storeTestAppend(t, env.db, env.svc.store, repo, "main", cleanupEventDraft(now, "new-main"))
	if len(mainNew) != 1 || mainNew[0].ID != 11 || mainNewCursor != 11 {
		t.Fatalf("new main event = %+v cursor=%d, want id 11", mainNew, mainNewCursor)
	}

	loop := newCleanupLoop(env.svc)
	stats, err := loop.runRound(context.Background())
	if err != nil {
		t.Fatalf("runRound: %v", err)
	}
	if stats.events != 10 {
		t.Errorf("cleanup deleted %d events, want 10", stats.events)
	}

	page, err := env.svc.Events(context.Background(), EventsRequest{Target: "main", Since: "2"})
	if err != nil {
		t.Fatalf("Events at last read cursor 2: %v", err)
	}
	if got, want := eventsIDs(page.Events), []int64{11}; !reflect.DeepEqual(got, want) {
		t.Errorf("events since 2 = %v, want %v", got, want)
	}
	if page.NextCursor != 11 || page.HasMore {
		t.Errorf("since 2 next_cursor=%d has_more=%v, want 11 false", page.NextCursor, page.HasMore)
	}

	_, err = env.svc.Events(context.Background(), EventsRequest{Target: "main", Since: "0"})
	code, status, ext := problemCode(t, err)
	if code != "urn:merge-train:cursor-expired" || status != 410 {
		t.Fatalf("since 0 error = %s status %d, want cursor-expired 410", code, status)
	}
	if ext["oldest_supported_cursor"] != int64(2) || ext["latest_cursor"] != int64(11) {
		t.Errorf("since 0 extensions = %v, want oldest 2 latest 11", ext)
	}

	for target, want := range map[string]int64{"main": 2, "integ": 10} {
		var cleaned int64
		if err := env.db.Raw("SELECT cleaned_event_id FROM targets WHERE repo = ? AND target = ?", repo, target).
			Row().Scan(&cleaned); err != nil {
			t.Fatalf("reading cleaned_event_id for %s: %v", target, err)
		}
		if cleaned != want {
			t.Errorf("cleaned_event_id for %s = %d, want %d", target, cleaned, want)
		}
	}
}

// TestCleanupEventsUpdatesCleanedAcrossBatchesAndTargets checks each cleanup batch advances the cleaned position for every affected repo and target.
func TestCleanupEventsUpdatesCleanedAcrossBatchesAndTargets(t *testing.T) {
	env := newCleanupTestEnv(t, func(cfg *Config) {
		cfg.HistoryRetention = 30 * 24 * time.Hour
		cfg.EventRetention = 30 * 24 * time.Hour
		cfg.CleanupInterval = time.Hour
	})
	repo := env.svc.repoKey()
	type targetKey struct {
		repo   string
		target string
	}
	keys := []targetKey{
		{repo: repo, target: "main"},
		{repo: repo, target: "integ"},
		{repo: "other/app", target: "main"},
	}
	for _, key := range keys {
		storeTestSeedTarget(t, env.db, env.svc.store, key.repo, key.target)
	}

	oldAt := env.clk.Now().Add(-2 * time.Hour)
	lastDeleted := make(map[targetKey]int64, len(keys))
	nextID := int64(0)
	for _, key := range keys {
		const count = 335
		drafts := make([]EventDraft, count)
		for i := range drafts {
			drafts[i] = cleanupEventDraft(oldAt.Add(time.Duration(i)*time.Second), fmt.Sprintf("%s-%s-%d", key.repo, key.target, i+1))
		}
		nextID += count
		lastDeleted[key] = nextID
		_, cursor := storeTestAppend(t, env.db, env.svc.store, key.repo, key.target, drafts...)
		if cursor != nextID {
			t.Fatalf("cursor for %s/%s = %d, want %d", key.repo, key.target, cursor, nextID)
		}
	}

	env.clk.Advance(31 * 24 * time.Hour)
	loop := newCleanupLoop(env.svc)
	stats, err := loop.runRound(context.Background())
	if err != nil {
		t.Fatalf("runRound: %v", err)
	}
	if stats.events != 1005 || stats.batches != 2 {
		t.Errorf("cleanup stats = events %d batches %d, want 1005 events in 2 batches", stats.events, stats.batches)
	}
	cleanupRequireCount(t, env.db, "events", "", 0)
	for _, key := range keys {
		var cleaned int64
		if err := env.db.Raw("SELECT cleaned_event_id FROM targets WHERE repo = ? AND target = ?", key.repo, key.target).
			Row().Scan(&cleaned); err != nil {
			t.Fatalf("reading cleaned_event_id for %s/%s: %v", key.repo, key.target, err)
		}
		if cleaned != lastDeleted[key] {
			t.Errorf("cleaned_event_id for %s/%s = %d, want %d", key.repo, key.target, cleaned, lastDeleted[key])
		}
	}
}

// TestCleanupReportWindowPreserved checks that records inside the last 30 days remain intact for reporting.
func TestCleanupReportWindowPreserved(t *testing.T) {
	env := newCleanupTestEnv(t, func(cfg *Config) {
		cfg.HistoryRetention = 30 * 24 * time.Hour
		cfg.EventRetention = 30 * 24 * time.Hour
		cfg.CleanupInterval = time.Hour
	})
	repo := env.svc.repoKey()
	storeTestSeedTarget(t, env.db, env.svc.store, repo, "main")
	now := env.clk.Now()
	cutoff := now.Add(-30 * 24 * time.Hour)

	oldAt := cutoff.Add(-time.Second)
	oldEnded := oldAt.UTC()
	oldSegment, _ := cleanupSeedSegment(t, env, cleanupSegmentRow(repo, "main", "train/main/window-old", "landed", oldAt.Add(-time.Hour), &oldEnded), 9201, &oldEnded, false)
	oldAction := cleanupInsertAction(t, env, "main", "land", "done", oldAt, &oldEnded)
	oldEvents, _ := storeTestAppend(t, env.db, env.svc.store, repo, "main", cleanupEventDraft(oldAt, "old"))

	cutoffEnded := cutoff.UTC()
	windowSegment, windowRun := cleanupSeedSegment(t, env, cleanupSegmentRow(repo, "main", "train/main/window-in", "landed", cutoff.Add(-time.Hour), &cutoffEnded), 9202, &cutoffEnded, false)
	windowAction := cleanupInsertAction(t, env, "main", "land", "done", cutoff, &cutoffEnded)
	windowEvents, _ := storeTestAppend(t, env.db, env.svc.store, repo, "main",
		cleanupEventDraft(cutoff, "boundary"),
		cleanupEventDraft(cutoff.Add(time.Hour), "inside"),
	)

	loop := newCleanupLoop(env.svc)
	stats, err := loop.runRound(context.Background())
	if err != nil {
		t.Fatalf("runRound: %v", err)
	}
	if stats.segments != 1 || stats.actions != 1 || stats.events != 1 {
		t.Errorf("cleanup stats = %+v, want 1/1/1", stats)
	}

	cleanupRequireCount(t, env.db, "segments", "id = ?", 0, oldSegment.ID)
	cleanupRequireCount(t, env.db, "actions", "id = ?", 0, oldAction)
	cleanupRequireCount(t, env.db, "events", "id = ?", 0, oldEvents[0].ID)

	cleanupRequireCount(t, env.db, "segments", "id = ?", 1, windowSegment.ID)
	cleanupRequireCount(t, env.db, "runs", "id = ?", 1, windowRun.ID)
	cleanupRequireCount(t, env.db, "check_runs", "run_id = ?", 1, windowRun.ID)
	cleanupRequireCount(t, env.db, "failures", "segment_id = ?", 1, windowSegment.ID)
	cleanupRequireCount(t, env.db, "actions", "id = ?", 1, windowAction)
	for _, event := range windowEvents {
		cleanupRequireCount(t, env.db, "events", "id = ?", 1, event.ID)
	}

	response, err := env.svc.Events(context.Background(), EventsRequest{
		Target: "main",
		Since:  strconv.FormatInt(windowEvents[0].ID-1, 10),
	})
	if err != nil {
		t.Fatalf("Events for window: %v", err)
	}
	if len(response.Events) != len(windowEvents) {
		t.Errorf("window Events returned %d events, want %d", len(response.Events), len(windowEvents))
	}
}
