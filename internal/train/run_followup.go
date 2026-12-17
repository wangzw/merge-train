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
	runFollowupTrackAge            = 24 * time.Hour
	runFollowupMaxInterval         = 10 * time.Minute
	runFollowupMaxItems            = 5
	runFollowupLookupWindow        = 10 * time.Minute
	runFollowupLookupMinInterval   = time.Minute
	checkStateVoided               = "voided"
	runFollowupPullRequestEvent    = "pull_request"
	runFollowupCancelEventLogTitle = "train run follow-up cancelling run"
)

var errCheckRunNotTerminal = errors.New("train: matched check run is not completed")

type followupItemKind uint8

const (
	followupKindRun followupItemKind = iota
	followupKindSegment
)

type runFollowupKey struct {
	kind      followupItemKind
	runID     int64
	attempt   int
	segmentID int64
}

type runFollowupItem struct {
	key       runFollowupKey
	rowID     int64
	segmentID int64
	target    string
	anchor    time.Time
	due       time.Time
	branch    string
	head      string
	ended     time.Time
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

type segmentLookupCandidate struct {
	ID      int64     `gorm:"column:id"`
	Repo    string    `gorm:"column:repo"`
	Target  string    `gorm:"column:target"`
	Branch  string    `gorm:"column:branch"`
	Head    string    `gorm:"column:head"`
	Ended   time.Time `gorm:"column:ended"`
	CheckPR *int      `gorm:"column:check_pr"`
}

type segmentLookupRun struct {
	run     github.WorkflowRun
	attempt int
}

type segmentCancelledRun struct {
	segmentID int64
	runID     int64
	attempt   int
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
	runs, err := f.loadCandidates(ctx)
	if err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		f.logWarn("train run follow-up scan failed", "error", err)
		return err
	}
	segments, err := f.loadSegmentCandidates(ctx, now)
	if err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		f.logWarn("train run follow-up scan failed", "error", err)
		return err
	}
	f.reconcile(runs, segments, now)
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
		key := runFollowupKey{kind: followupKindRun, runID: row.GitHubRunID, attempt: attempt}
		out[key] = row
	}
	return out, nil
}

func (f *runFollower) loadSegmentCandidates(ctx context.Context, now time.Time) (map[runFollowupKey]segmentLookupCandidate, error) {
	const query = `SELECT s.id AS id, s.repo AS repo, s.target AS target, s.branch AS branch,
		s.head AS head, s.ended AS ended, s.check_pr AS check_pr
	FROM segments s
	JOIN targets t ON t.repo = s.repo AND t.target = s.target
	WHERE s.repo = ?
		AND s.state = ?
		AND s.ended IS NOT NULL
		AND s.ended >= ?
		AND t.invalid_at IS NULL
		AND NOT EXISTS (
			SELECT 1 FROM segments s2
			WHERE s2.repo = s.repo AND s2.id > s.id
				AND s2.branch = s.branch AND s2.head = s.head
		)
		AND (
			s.check_pr IS NOT NULL
			OR EXISTS (
				SELECT 1 FROM actions a
				WHERE a.repo = s.repo AND a.target = s.target
					AND a.kind = ? AND a.created >= s.ended
			)
		)
	ORDER BY s.id ASC`
	db := f.svc.db
	if db == nil {
		return nil, errors.New("train: database is not configured")
	}
	repo := f.svc.repoKey()
	cutoff := now.Add(-runFollowupLookupWindow)
	var rows []segmentLookupCandidate
	if err := f.svc.store.handle(db).WithContext(ctx).Raw(query, repo, checkStateVoided, cutoff, actionKindCloseCheckRequest).Scan(&rows).Error; err != nil {
		return nil, err
	}
	if len(rows) == 0 {
		return map[runFollowupKey]segmentLookupCandidate{}, nil
	}
	var actionRows []actionRow
	if err := f.svc.store.handle(db).WithContext(ctx).Table("actions").
		Where("repo = ? AND kind = ? AND created >= ?", repo, actionKindCloseCheckRequest, cutoff).
		Order("id ASC").
		Find(&actionRows).Error; err != nil {
		return nil, err
	}
	closeCreated := make(map[int64]time.Time)
	for _, row := range actionRows {
		var intent struct {
			SegmentID int64 `json:"segment_id"`
		}
		if err := json.Unmarshal([]byte(row.Intent), &intent); err != nil || intent.SegmentID <= 0 {
			continue
		}
		created := utcTime(row.Created)
		if existing, ok := closeCreated[intent.SegmentID]; !ok || created.After(existing) {
			closeCreated[intent.SegmentID] = created
		}
	}
	out := make(map[runFollowupKey]segmentLookupCandidate, len(rows))
	for _, row := range rows {
		row.Ended = utcTime(row.Ended)
		qualifies := row.CheckPR != nil
		if !qualifies {
			if created, ok := closeCreated[row.ID]; ok && !created.Before(row.Ended) {
				qualifies = true
			}
		}
		if !qualifies {
			continue
		}
		out[runFollowupKey{kind: followupKindSegment, segmentID: row.ID}] = row
	}
	return out, nil
}

func (f *runFollower) reconcile(runs map[runFollowupKey]runFollowupCandidate, segments map[runFollowupKey]segmentLookupCandidate, now time.Time) {
	if f.items == nil {
		f.items = make(map[runFollowupKey]*runFollowupItem)
	}
	if f.gone == nil {
		f.gone = make(map[runFollowupKey]bool)
	}
	if f.warned == nil {
		f.warned = make(map[runFollowupKey]bool)
	}
	for key := range f.warned {
		if _, ok := runs[key]; !ok {
			delete(f.warned, key)
		}
	}
	for key, item := range f.items {
		switch key.kind {
		case followupKindRun:
			candidate, ok := runs[key]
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
		case followupKindSegment:
			candidate, ok := segments[key]
			if !ok || segmentLookupExpired(candidate.Ended, now) {
				delete(f.items, key)
				continue
			}
			item.rowID = candidate.ID
			item.segmentID = candidate.ID
			item.target = candidate.Target
			item.anchor = candidate.Ended
			item.branch = candidate.Branch
			item.head = candidate.Head
			item.ended = candidate.Ended
		default:
			delete(f.items, key)
		}
	}
	for key, candidate := range runs {
		if f.gone[key] {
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
	for key, candidate := range segments {
		if segmentLookupExpired(candidate.Ended, now) || f.gone[key] {
			continue
		}
		if _, exists := f.items[key]; exists {
			continue
		}
		f.items[key] = &runFollowupItem{
			key:       key,
			rowID:     candidate.ID,
			segmentID: candidate.ID,
			target:    candidate.Target,
			anchor:    candidate.Ended,
			due:       now,
			branch:    candidate.Branch,
			head:      candidate.Head,
			ended:     candidate.Ended,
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
		if due[i].key.kind != due[j].key.kind {
			return due[i].key.kind < due[j].key.kind
		}
		if due[i].key.kind == followupKindSegment {
			return due[i].key.segmentID < due[j].key.segmentID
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
	if item == nil {
		return nil
	}
	switch item.key.kind {
	case followupKindRun:
		return f.processRunItem(ctx, item)
	case followupKindSegment:
		return f.processSegmentItem(ctx, item)
	default:
		return nil
	}
}

func (f *runFollower) processRunItem(ctx context.Context, item *runFollowupItem) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	actor, ok := f.svc.actorByTarget(item.target)
	if !ok {
		f.reschedule(item, f.now())
		return nil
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
	var checkRuns []github.CheckRun
	unfinished, err := f.unfinishedCheckRunsExist(item.rowID)
	if err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		f.logWarn("train run follow-up failed",
			"segment_id", item.segmentID,
			"run_id", item.key.runID,
			"attempt", item.key.attempt,
			"error", err)
		f.reschedule(item, f.now())
		return err
	}
	if unfinished && run.HeadSHA != "" {
		checkRuns, err = gh.CheckRuns(ctx, run.HeadSHA, github.CheckFilter{})
		if err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			f.logWarn("train run follow-up failed",
				"segment_id", item.segmentID,
				"run_id", item.key.runID,
				"attempt", item.key.attempt,
				"error", err)
			f.reschedule(item, f.now())
			return err
		}
	}
	if err := f.commitFinished(ctx, actor, item, run, checkRuns); err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if errors.Is(err, errActorStopped) || errors.Is(err, errCheckRunNotTerminal) {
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

func (f *runFollower) processSegmentItem(ctx context.Context, item *runFollowupItem) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	actor, ok := f.svc.actorByTarget(item.target)
	if !ok {
		f.rescheduleSegment(item, f.now())
		return nil
	}
	gh := f.svc.githubFor(item.target)
	if gh == nil {
		err := errors.New("GitHub client is not configured")
		f.logWarn("train run follow-up failed", "segment_id", item.segmentID, "error", err)
		f.rescheduleSegment(item, f.now())
		return err
	}
	lookupAt := f.now()
	if segmentLookupExpired(item.ended, lookupAt) {
		delete(f.items, item.key)
		return nil
	}
	runs, err := gh.WorkflowRuns(ctx, item.head, github.RunFilter{Events: []string{runFollowupPullRequestEvent}})
	if err != nil {
		return f.handleSegmentLookupError(ctx, item, "loading workflow runs", err)
	}
	candidates, err := f.unrecordedSegmentRuns(runs, item)
	if err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		f.logWarn("train run follow-up failed", "segment_id", item.segmentID, "error", err)
		f.rescheduleSegment(item, f.now())
		return err
	}
	if len(candidates) == 0 {
		f.rescheduleSegment(item, f.now())
		return nil
	}
	required, err := gh.RequiredChecks(ctx, item.target)
	if err != nil {
		return f.handleSegmentLookupError(ctx, item, "loading required checks", err)
	}
	reqs := uniqueRequiredChecks(required.Checks)
	all := required.All || len(reqs) == 0
	var filter github.CheckFilter
	if !all {
		filter.Checks = reqs
	}
	checkRuns, err := gh.CheckRuns(ctx, item.head, filter)
	if err != nil {
		return f.handleSegmentLookupError(ctx, item, "loading check runs", err)
	}
	suites := make(map[int64]bool, len(checkRuns))
	for _, run := range checkRuns {
		suites[run.CheckSuiteID] = true
	}
	filtered := make([]segmentLookupRun, 0, len(candidates))
	for _, candidate := range candidates {
		if suites[candidate.run.CheckSuiteID] {
			filtered = append(filtered, candidate)
		}
	}
	if len(filtered) == 0 {
		f.rescheduleSegment(item, f.now())
		return nil
	}

	var actionIDs []int64
	var cancelled []segmentCancelledRun
	applied := false
	_, err = actor.commitWithHooks(ctx, func(tx *gorm.DB, b *eventBatch) error {
		txNow := f.svc.clockNow()
		cur, found, err := f.svc.store.segmentByID(tx, item.segmentID)
		if err != nil {
			return err
		}
		if !found || cur.State != checkStateVoided || cur.Ended == nil || segmentLookupExpired(*cur.Ended, lookupAt) {
			return nil
		}
		target, found, err := f.svc.store.targetByKey(tx, cur.Repo, cur.Target)
		if err != nil {
			return err
		}
		if !found || target.InvalidAt != nil {
			return nil
		}
		hasCheckRequest, err := f.svc.store.segmentHadCheckRequest(tx, cur)
		if err != nil {
			return err
		}
		if !hasCheckRequest {
			return nil
		}
		newer, err := f.svc.store.hasNewerSegmentWithBranchHead(tx, cur.Repo, cur.ID, cur.Branch, cur.Head)
		if err != nil {
			return err
		}
		if newer {
			return nil
		}
		cancelByRun, err := f.svc.store.pendingCancelRunActionsForSegment(tx, cur.Repo, cur.Target, cur.ID)
		if err != nil {
			return err
		}
		for _, candidate := range filtered {
			attempt := candidate.attempt
			_, found, err := f.svc.store.runByGitHubAttempt(tx, candidate.run.ID, attempt)
			if err != nil {
				return err
			}
			if found {
				continue
			}
			started := utcTimePtrIfSet(candidate.run.StartedAt)
			row := runRow{
				SegmentID:   cur.ID,
				GitHubRunID: candidate.run.ID,
				RunAttempt:  attempt,
				URL:         candidate.run.URL,
				Started:     started,
				Verdict:     checkVerdictOther,
				DemandJSON:  "{}",
				FailedJobs:  checkJSONStringList(nil),
				FailedTests: checkJSONStringList(nil),
			}
			if err := f.svc.store.insertRun(tx, &row); err != nil {
				return err
			}
			data := checkObservationData{
				obs: runObservation{Run: github.WorkflowRun{
					ID:        candidate.run.ID,
					URL:       candidate.run.URL,
					StartedAt: candidate.run.StartedAt,
				}},
				attempt: attempt,
				row:     row,
				started: started,
			}
			b.Add(checkRunStartedDraft(cur.Target, cur.ID, data, txNow))
			if !cancelByRun[candidate.run.ID] {
				intent, err := json.Marshal(cancelRunIntent{RunID: candidate.run.ID, SegmentID: cur.ID})
				if err != nil {
					return err
				}
				actionID, err := f.svc.store.insertAction(tx, actionRow{
					Repo:    cur.Repo,
					Target:  cur.Target,
					Kind:    actionKindCancelRun,
					Intent:  string(intent),
					Status:  string(actionPending),
					Created: txNow,
				})
				if err != nil {
					return err
				}
				actionIDs = append(actionIDs, actionID)
				cancelByRun[candidate.run.ID] = true
				applied = true
				cancelled = append(cancelled, segmentCancelledRun{segmentID: cur.ID, runID: candidate.run.ID, attempt: attempt})
			}
		}
		return nil
	}, func(hookCtx context.Context, _ commitResult) error {
		if !applied {
			return nil
		}
		_ = f.svc.runVoidHooks(hookCtx, item.target, voidOutcome{ActionIDs: actionIDs})
		if f.svc.pendingActionHook == nil && f.svc.act != nil {
			f.svc.act.Kick()
		}
		return nil
	})
	if err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if errors.Is(err, errActorStopped) {
			f.rescheduleSegment(item, f.now())
			return nil
		}
		f.logWarn("train run follow-up commit failed", "segment_id", item.segmentID, "error", err)
		f.rescheduleSegment(item, f.now())
		return err
	}
	f.rescheduleSegment(item, f.now())
	for _, canceled := range cancelled {
		f.logInfo(runFollowupCancelEventLogTitle,
			"segment_id", canceled.segmentID,
			"run_id", canceled.runID,
			"attempt", canceled.attempt)
	}
	return nil
}

func (f *runFollower) unrecordedSegmentRuns(runs []github.WorkflowRun, item *runFollowupItem) ([]segmentLookupRun, error) {
	seen := make(map[runFollowupKey]bool, len(runs))
	out := make([]segmentLookupRun, 0, len(runs))
	for _, run := range runs {
		if run.ID <= 0 || run.HeadBranch != item.branch || workflowRunFinished(run) {
			continue
		}
		attempt := run.RunAttempt
		if attempt <= 0 {
			attempt = 1
		}
		key := runFollowupKey{kind: followupKindRun, runID: run.ID, attempt: attempt}
		if seen[key] {
			continue
		}
		_, found, err := f.svc.store.runByGitHubAttempt(f.svc.db, run.ID, attempt)
		if err != nil {
			return nil, err
		}
		if found {
			continue
		}
		seen[key] = true
		out = append(out, segmentLookupRun{run: run, attempt: attempt})
	}
	return out, nil
}

func (f *runFollower) handleSegmentLookupError(ctx context.Context, item *runFollowupItem, operation string, err error) error {
	if ctx.Err() != nil {
		return ctx.Err()
	}
	if isGitHubKind(err, github.NotFound) {
		f.logInfo("train run follow-up not found", "segment_id", item.segmentID)
		delete(f.items, item.key)
		f.gone[item.key] = true
		return nil
	}
	f.logWarn("train run follow-up failed",
		"segment_id", item.segmentID,
		"operation", operation,
		"error", err)
	f.rescheduleSegment(item, f.now())
	return err
}

func (f *runFollower) unfinishedCheckRunsExist(runID int64) (bool, error) {
	rows, err := f.svc.store.checkRunsForRun(f.svc.db, runID)
	if err != nil {
		return false, err
	}
	for _, row := range rows {
		if row.Completed == nil {
			return true, nil
		}
	}
	return false, nil
}

func (f *runFollower) finishUnfinishedCheckRuns(tx *gorm.DB, runID int64, fetched []github.CheckRun) error {
	if len(fetched) == 0 {
		return nil
	}
	byID := make(map[int64]github.CheckRun, len(fetched))
	for _, checkRun := range fetched {
		byID[checkRun.ID] = checkRun
	}
	rows, err := f.svc.store.checkRunsForRun(tx, runID)
	if err != nil {
		return err
	}
	for _, row := range rows {
		if row.Completed != nil {
			continue
		}
		checkRun, ok := byID[row.CheckRunID]
		if !ok {
			continue
		}
		if !strings.EqualFold(checkRun.Status, "completed") || checkRun.CompletedAt.IsZero() {
			return errCheckRunNotTerminal
		}
		if err := f.svc.store.completeCheckRun(tx, row.ID, checkRun.Status, checkRun.Conclusion,
			utcTimePtrIfSet(checkRun.StartedAt), utcTimePtrIfSet(checkRun.CompletedAt)); err != nil {
			return err
		}
	}
	return nil
}

func (f *runFollower) commitFinished(ctx context.Context, actor *targetActor, item *runFollowupItem, attempt github.WorkflowRun, checkRuns []github.CheckRun) error {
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
		if err := f.finishUnfinishedCheckRuns(tx, row.ID, checkRuns); err != nil {
			return err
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

func (f *runFollower) rescheduleSegment(item *runFollowupItem, completed time.Time) {
	if item == nil {
		return
	}
	completed = completed.UTC()
	interval := followupLookupInterval(f.interval)
	if item.ended.IsZero() {
		item.due = completed.Add(interval)
		return
	}
	ended := item.ended.UTC()
	deadline := ended.Add(runFollowupLookupWindow)
	if !completed.Before(deadline) {
		item.due = deadline.Add(interval)
		return
	}
	elapsed := completed.Sub(ended)
	if elapsed < 0 {
		elapsed = 0
	}
	steps := int64(elapsed/interval) + 1
	next := ended.Add(time.Duration(steps) * interval)
	if next.After(deadline) {
		next = deadline
	}
	item.due = next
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

func segmentLookupExpired(ended, now time.Time) bool {
	if ended.IsZero() {
		return false
	}
	return now.After(ended.Add(runFollowupLookupWindow))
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

func followupLookupInterval(poll time.Duration) time.Duration {
	if poll < runFollowupLookupMinInterval {
		return runFollowupLookupMinInterval
	}
	return poll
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
