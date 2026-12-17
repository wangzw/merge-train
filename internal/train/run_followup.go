package train

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"sort"
	"strings"
	"sync"
	"time"

	"gorm.io/gorm"

	"github.com/wangzw/merge-train/internal/clock"
	"github.com/wangzw/merge-train/internal/github"
)

const (
	runFollowupTrackAge    = 24 * time.Hour
	runFollowupMaxInterval = 10 * time.Minute
	runFollowupMaxItems    = 5
)

type runFollowupKey struct {
	runID   int64
	attempt int
}

type runFollowupItem struct {
	key       runFollowupKey
	rowID     int64
	segmentID int64
	target    string
	anchor    time.Time
	due       time.Time
}

type runFollowupCandidate struct {
	ID          int64      `gorm:"column:id"`
	SegmentID   int64      `gorm:"column:segment_id"`
	GitHubRunID int64      `gorm:"column:github_run_id"`
	RunAttempt  int        `gorm:"column:run_attempt"`
	URL         string     `gorm:"column:url"`
	Started     *time.Time `gorm:"column:started"`
	AcceptedAt  time.Time  `gorm:"column:accepted_at"`
	Target      string     `gorm:"column:target"`
}

type runFollower struct {
	svc      *Service
	clk      clock.Clock
	logger   *slog.Logger
	interval time.Duration

	items  map[runFollowupKey]*runFollowupItem
	gone   map[runFollowupKey]bool
	warned map[runFollowupKey]bool

	controlMu sync.Mutex
	roundMu   sync.Mutex
	mu        sync.Mutex
	started   bool
	cancel    context.CancelFunc
	done      chan struct{}
	roundDone chan struct{}
}

func newRunFollower(s *Service) *runFollower {
	f := &runFollower{
		svc:      s,
		clk:      clock.Real(),
		logger:   slog.Default(),
		interval: defaultPollInterval,
		items:    make(map[runFollowupKey]*runFollowupItem),
		gone:     make(map[runFollowupKey]bool),
		warned:   make(map[runFollowupKey]bool),
	}
	if s != nil {
		if s.clock != nil {
			f.clk = s.clock
		}
		if s.logger != nil {
			f.logger = s.logger
		}
		if s.cfg.PollInterval > 0 {
			f.interval = s.cfg.PollInterval
		}
	}
	return f
}

// Start launches the run follow-up loop.
func (f *runFollower) Start(ctx context.Context) error {
	if f == nil {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	f.controlMu.Lock()
	defer f.controlMu.Unlock()

	f.mu.Lock()
	if f.started {
		f.mu.Unlock()
		return nil
	}
	if f.svc == nil || f.svc.store == nil || f.svc.db == nil {
		f.mu.Unlock()
		return errors.New("train: run follower is not configured")
	}
	runCtx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	f.items = make(map[runFollowupKey]*runFollowupItem)
	f.gone = make(map[runFollowupKey]bool)
	f.warned = make(map[runFollowupKey]bool)
	f.roundDone = nil
	f.started = true
	f.cancel = cancel
	f.done = done
	f.mu.Unlock()

	go func() {
		defer close(done)
		f.loop(runCtx)
	}()
	return nil
}

// Stop cancels the run follow-up loop and waits for it to exit.
func (f *runFollower) Stop(ctx context.Context) error {
	if f == nil {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	f.controlMu.Lock()
	defer f.controlMu.Unlock()

	f.mu.Lock()
	if !f.started {
		f.mu.Unlock()
		return nil
	}
	cancel := f.cancel
	done := f.done
	f.mu.Unlock()

	if cancel != nil {
		cancel()
	}
	if done != nil {
		select {
		case <-done:
		case <-ctx.Done():
			return ctx.Err()
		}
	}

	f.mu.Lock()
	if f.done == done {
		f.started = false
		f.cancel = nil
		f.done = nil
	}
	f.mu.Unlock()
	return nil
}

// WaitIdle waits for an in-flight run follow-up round to finish.
func (f *runFollower) WaitIdle(ctx context.Context) error {
	if f == nil {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	for {
		f.mu.Lock()
		roundDone := f.roundDone
		f.mu.Unlock()
		if roundDone == nil {
			return nil
		}
		select {
		case <-roundDone:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

func (f *runFollower) loop(ctx context.Context) {
	for {
		interval := f.interval
		if interval <= 0 {
			interval = defaultPollInterval
		}
		select {
		case <-ctx.Done():
			return
		case <-f.clk.After(interval):
		}
		if ctx.Err() != nil {
			return
		}
		_ = f.runRound(ctx)
		if ctx.Err() != nil {
			return
		}
	}
}

// runRound executes one follow-up round.
func (f *runFollower) runRound(ctx context.Context) error {
	if f == nil || f.svc == nil {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	f.roundMu.Lock()
	defer f.roundMu.Unlock()

	done := make(chan struct{})
	f.mu.Lock()
	f.roundDone = done
	f.mu.Unlock()
	defer func() {
		f.mu.Lock()
		if f.roundDone == done {
			f.roundDone = nil
		}
		f.mu.Unlock()
		close(done)
	}()

	return f.executeRound(ctx)
}

func (f *runFollower) executeRound(ctx context.Context) error {
	now := f.now()
	raw, err := f.loadCandidates(ctx)
	if err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		f.logWarn("train run follow-up scan failed", "error", err)
		return err
	}
	f.reconcile(raw, now)
	due := f.dueItems(now)
	for _, item := range due {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := f.processItem(ctx, item); err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			return err
		}
	}
	return nil
}

func (f *runFollower) now() time.Time {
	if f != nil && f.clk != nil {
		return f.clk.Now().UTC()
	}
	return time.Now().UTC()
}

func (f *runFollower) loadCandidates(ctx context.Context) (map[runFollowupKey]runFollowupCandidate, error) {
	const query = `SELECT r.id AS id, r.segment_id AS segment_id, r.github_run_id AS github_run_id,
		r.run_attempt AS run_attempt, r.url AS url, r.started AS started,
		s.accepted_at AS accepted_at, s.target AS target
	FROM runs r
	JOIN segments s ON s.id = r.segment_id
	JOIN targets t ON t.repo = s.repo AND t.target = s.target
	WHERE r.ended IS NULL
		AND s.repo = ?
		AND t.invalid_at IS NULL
		AND (s.state <> ? OR EXISTS (
			SELECT 1 FROM runs r2
			WHERE r2.github_run_id = r.github_run_id AND r2.run_attempt > r.run_attempt
		))
	ORDER BY r.id ASC`
	var rows []runFollowupCandidate
	db := f.svc.db
	if db == nil {
		return nil, errors.New("train: database is not configured")
	}
	if err := f.svc.store.handle(db).WithContext(ctx).Raw(query, f.svc.repoKey(), checkStateChecking).Scan(&rows).Error; err != nil {
		return nil, err
	}
	out := make(map[runFollowupKey]runFollowupCandidate, len(rows))
	for _, row := range rows {
		attempt := row.RunAttempt
		if attempt <= 0 {
			attempt = 1
		}
		row.RunAttempt = attempt
		row.Started = utcTimePtr(row.Started)
		row.AcceptedAt = utcTime(row.AcceptedAt)
		key := runFollowupKey{runID: row.GitHubRunID, attempt: attempt}
		out[key] = row
	}
	return out, nil
}

func (f *runFollower) reconcile(raw map[runFollowupKey]runFollowupCandidate, now time.Time) {
	if f.items == nil {
		f.items = make(map[runFollowupKey]*runFollowupItem)
	}
	if f.gone == nil {
		f.gone = make(map[runFollowupKey]bool)
	}
	if f.warned == nil {
		f.warned = make(map[runFollowupKey]bool)
	}
	for key, item := range f.items {
		candidate, ok := raw[key]
		if !ok {
			delete(f.items, key)
			continue
		}
		anchor := followupAnchor(candidate)
		if followupExpired(anchor, now) {
			if !f.warned[key] {
				f.logWarn("train run follow-up expired",
					"segment_id", candidate.SegmentID,
					"run_id", candidate.GitHubRunID,
					"attempt", candidate.RunAttempt)
				f.warned[key] = true
			}
			delete(f.items, key)
			continue
		}
		item.rowID = candidate.ID
		item.segmentID = candidate.SegmentID
		item.target = candidate.Target
		item.anchor = anchor
	}
	for key, candidate := range raw {
		anchor := followupAnchor(candidate)
		if followupExpired(anchor, now) || f.gone[key] {
			continue
		}
		if _, exists := f.items[key]; exists {
			continue
		}
		f.items[key] = &runFollowupItem{
			key:       key,
			rowID:     candidate.ID,
			segmentID: candidate.SegmentID,
			target:    candidate.Target,
			anchor:    anchor,
			due:       now,
		}
	}
}

func (f *runFollower) dueItems(now time.Time) []*runFollowupItem {
	due := make([]*runFollowupItem, 0, len(f.items))
	for _, item := range f.items {
		if !item.due.After(now) {
			due = append(due, item)
		}
	}
	sort.Slice(due, func(i, j int) bool {
		if !due[i].due.Equal(due[j].due) {
			return due[i].due.Before(due[j].due)
		}
		if due[i].key.runID != due[j].key.runID {
			return due[i].key.runID < due[j].key.runID
		}
		return due[i].key.attempt < due[j].key.attempt
	})
	if len(due) > runFollowupMaxItems {
		due = due[:runFollowupMaxItems]
	}
	return due
}

func (f *runFollower) processItem(ctx context.Context, item *runFollowupItem) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	gh := f.svc.githubFor(item.target)
	if gh == nil {
		err := errors.New("GitHub client is not configured")
		f.logWarn("train run follow-up failed",
			"segment_id", item.segmentID,
			"run_id", item.key.runID,
			"attempt", item.key.attempt,
			"error", err)
		f.reschedule(item, f.now())
		return err
	}
	run, err := gh.WorkflowRunAttempt(ctx, item.key.runID, item.key.attempt)
	if err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if isGitHubKind(err, github.NotFound) {
			f.logInfo("train run follow-up not found",
				"segment_id", item.segmentID,
				"run_id", item.key.runID,
				"attempt", item.key.attempt)
			delete(f.items, item.key)
			f.gone[item.key] = true
			return nil
		}
		f.logWarn("train run follow-up failed",
			"segment_id", item.segmentID,
			"run_id", item.key.runID,
			"attempt", item.key.attempt,
			"error", err)
		f.reschedule(item, f.now())
		return err
	}
	if !workflowRunFinished(run) {
		f.reschedule(item, f.now())
		return nil
	}
	actor, ok := f.svc.actorByTarget(item.target)
	if !ok {
		f.reschedule(item, f.now())
		return nil
	}
	if err := f.commitFinished(ctx, actor, item, run); err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if errors.Is(err, errActorStopped) {
			f.reschedule(item, f.now())
			return nil
		}
		f.logWarn("train run follow-up commit failed",
			"segment_id", item.segmentID,
			"run_id", item.key.runID,
			"attempt", item.key.attempt,
			"error", err)
		f.reschedule(item, f.now())
		return err
	}
	f.reschedule(item, f.now())
	return nil
}

func (f *runFollower) commitFinished(ctx context.Context, actor *targetActor, item *runFollowupItem, attempt github.WorkflowRun) error {
	target := actor.target
	_, err := actor.commit(ctx, func(tx *gorm.DB, b *eventBatch) error {
		now := f.svc.clockNow()
		row, found, err := f.svc.store.runByID(tx, item.rowID)
		if err != nil {
			return err
		}
		if !found || row.Ended != nil {
			return nil
		}
		endedAt := workflowRunEndedAt(attempt, now)
		verdict := checkConclusionVerdict(attempt.Conclusion)
		updated, err := f.svc.store.finishRun(tx, row.ID, *endedAt, verdict, attempt.Conclusion)
		if err != nil {
			return err
		}
		if !updated {
			return nil
		}
		row.Ended = endedAt
		row.Verdict = verdict
		row.Conclusion = attempt.Conclusion
		runID := attempt.ID
		if runID == 0 {
			runID = row.GitHubRunID
		}
		runURL := row.URL
		if runURL == "" {
			runURL = attempt.URL
		}
		started := row.Started
		if started == nil && !attempt.StartedAt.IsZero() {
			value := attempt.StartedAt.UTC()
			started = &value
		}
		data := checkObservationData{
			obs:         runObservation{Run: github.WorkflowRun{ID: runID, URL: runURL}},
			row:         row,
			started:     started,
			ended:       endedAt,
			finished:    true,
			failedJobs:  decodeRunFailureList(row.FailedJobs),
			failedTests: decodeRunFailureList(row.FailedTests),
		}
		b.Add(checkRunFinishedDraft(target, row.SegmentID, data, row, now))
		return nil
	})
	return err
}

func (f *runFollower) reschedule(item *runFollowupItem, completed time.Time) {
	completed = completed.UTC()
	item.due = completed.Add(followupInterval(item.anchor, completed, f.interval))
}

func followupAnchor(candidate runFollowupCandidate) time.Time {
	if candidate.Started != nil && !candidate.Started.IsZero() {
		return candidate.Started.UTC()
	}
	if !candidate.AcceptedAt.IsZero() {
		return candidate.AcceptedAt.UTC()
	}
	return time.Time{}
}

func followupExpired(anchor, now time.Time) bool {
	if anchor.IsZero() {
		return false
	}
	return !now.Before(anchor.Add(runFollowupTrackAge))
}

func followupInterval(anchor, now time.Time, poll time.Duration) time.Duration {
	if poll <= 0 {
		poll = defaultPollInterval
	}
	elapsed := time.Duration(0)
	if !anchor.IsZero() && now.After(anchor) {
		elapsed = now.Sub(anchor)
	}
	interval := elapsed / 10
	upper := runFollowupMaxInterval
	if poll > upper {
		upper = poll
	}
	if interval < poll {
		interval = poll
	}
	if interval > upper {
		interval = upper
	}
	return interval
}

func decodeRunFailureList(raw string) []string {
	if strings.TrimSpace(raw) == "" {
		return []string{}
	}
	var out []string
	if err := json.Unmarshal([]byte(raw), &out); err != nil || out == nil {
		return []string{}
	}
	return out
}

func (f *runFollower) logWarn(msg string, args ...any) {
	if f != nil && f.logger != nil {
		f.logger.Warn(msg, args...)
	}
}

func (f *runFollower) logInfo(msg string, args ...any) {
	if f != nil && f.logger != nil {
		f.logger.Info(msg, args...)
	}
}

var _ backgroundService = (*runFollower)(nil)
