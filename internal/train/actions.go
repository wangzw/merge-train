package train

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"time"

	"gorm.io/gorm"

	"github.com/wangzw/merge-train/internal/clock"
	"github.com/wangzw/merge-train/internal/github"
)

const (
	actionKindCreateCheckRequest = "create_check_request"
	actionKindCloseCheckRequest  = "close_check_request"
	actionKindDeleteBranch       = "delete_branch"
	actionKindLand               = "land"
	actionKindCancelRun          = "cancel_run"
	actionKindRerunFailedJobs    = "rerun_failed_jobs"

	actionBackoffBase = time.Second
	actionBackoffCap  = 20 * time.Second
)

type actionOutcome string

const (
	actionPending actionOutcome = "pending"
	actionDone    actionOutcome = "done"
	actionFailed  actionOutcome = "failed"
)

type actionIntent struct {
	Kind            string `json:"-"`
	Target          string `json:"target,omitempty"`
	SegmentID       int64  `json:"segment_id,omitempty"`
	Branch          string `json:"branch,omitempty"`
	Base            string `json:"base,omitempty"`
	Head            string `json:"head,omitempty"`
	SHA             string `json:"sha,omitempty"`
	Title           string `json:"title,omitempty"`
	Body            string `json:"body,omitempty"`
	RunID           int64  `json:"run_id,omitempty"`
	Number          int    `json:"number,omitempty"`
	PreviousAttempt int    `json:"previous_attempt,omitempty"`
}

type actionResult struct {
	Number       int    `json:"number,omitempty"`
	URL          string `json:"url,omitempty"`
	HeadSHA      string `json:"head_sha,omitempty"`
	RunID        int64  `json:"run_id,omitempty"`
	Attempt      int    `json:"attempt,omitempty"`
	Error        string `json:"error,omitempty"`
	ErrorKind    string `json:"error_kind,omitempty"`
	ConflictHead string `json:"conflict_head,omitempty"`
}

type actionHandler func(ctx context.Context, tx *gorm.DB, a actionRow) (actionResult, actionOutcome, error)

type actionRetryState struct {
	attempts     int
	due          time.Time
	checkAttempt bool
	uncertain    bool
}

type actionExecutor struct {
	s            *Service
	store        *store
	db           *gorm.DB
	clk          clock.Clock
	logger       *slog.Logger
	repo         string
	pollInterval time.Duration

	mu            sync.Mutex
	handlers      map[string]actionHandler
	defaults      map[string]actionHandler
	retries       map[int64]actionRetryState
	change        chan struct{}
	active        int
	kickSeq       uint64
	doneSeq       uint64
	workerStarted bool
	workerCancel  context.CancelFunc
	kickCh        chan struct{}
	stopped       bool
	wg            sync.WaitGroup
	cycleMu       sync.Mutex
}

func newActionExecutor(s *Service) *actionExecutor {
	x := &actionExecutor{
		s:        s,
		handlers: make(map[string]actionHandler),
		defaults: make(map[string]actionHandler),
		retries:  make(map[int64]actionRetryState),
		change:   make(chan struct{}),
		kickCh:   make(chan struct{}, 1),
	}
	if s != nil {
		x.store = s.store
		x.db = s.db
		x.clk = s.clock
		x.logger = s.logger
		x.repo = s.repoKey()
		x.pollInterval = s.cfg.PollInterval
		s.attachActionExecutor(x)
	}
	if x.clk == nil {
		x.clk = clock.Real()
	}
	if x.logger == nil {
		x.logger = slog.Default()
	}
	if x.pollInterval <= 0 {
		x.pollInterval = defaultPollInterval
	}
	if x.db == nil && s != nil {
		x.db = s.db
	}
	x.defaults[actionKindCloseCheckRequest] = x.defaultCloseCheckRequest
	x.defaults[actionKindDeleteBranch] = x.defaultDeleteBranch
	x.defaults[actionKindCancelRun] = x.defaultCancelRun
	return x
}

// Enqueue persists a pending action intent inside tx and returns its action row id.
func (x *actionExecutor) Enqueue(ctx context.Context, tx *gorm.DB, repo string, intent actionIntent) (int64, error) {
	return x.enqueueAction(ctx, tx, repo, intent, x.now())
}

func (x *actionExecutor) enqueueAction(ctx context.Context, tx *gorm.DB, repo string, intent actionIntent, created time.Time) (int64, error) {
	if x == nil || x.store == nil {
		return 0, errors.New("train: action executor is not configured")
	}
	if err := ctxErr(ctx); err != nil {
		return 0, err
	}
	if intent.Kind == "" {
		return 0, errors.New("train: action intent kind is required")
	}
	if repo == "" {
		repo = x.repo
	}
	raw, err := json.Marshal(intent)
	if err != nil {
		return 0, fmt.Errorf("encode %s intent: %w", intent.Kind, err)
	}
	return x.store.insertAction(tx, actionRow{
		Repo:    repo,
		Target:  intent.Target,
		Kind:    intent.Kind,
		Intent:  string(raw),
		Status:  string(actionPending),
		Created: utcTime(created),
	})
}

// Register installs h for kind, replacing any previously registered handler.
func (x *actionExecutor) Register(kind string, h actionHandler) {
	if x == nil || kind == "" {
		return
	}
	x.mu.Lock()
	defer x.mu.Unlock()
	if h == nil {
		delete(x.handlers, kind)
		return
	}
	x.handlers[kind] = h
}

// Kick wakes the executor to process due pending actions without waiting for them.
func (x *actionExecutor) Kick() {
	if x == nil {
		return
	}
	x.mu.Lock()
	if x.stopped {
		x.mu.Unlock()
		return
	}
	x.kickSeq++
	x.broadcastLocked()
	x.mu.Unlock()
	x.ensureWorker()
	select {
	case x.kickCh <- struct{}{}:
	default:
	}
}

// ReconcilePending reconciles every pending action against GitHub once, in creation order.
func (x *actionExecutor) ReconcilePending(ctx context.Context) error {
	if x == nil {
		return errors.New("train: action executor is nil")
	}
	if x.store == nil || x.db == nil {
		return errors.New("train: database is not configured")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	x.cycleMu.Lock()
	defer x.cycleMu.Unlock()
	if err := ctxErr(ctx); err != nil {
		return err
	}
	x.changeActive(1)
	defer x.changeActive(-1)

	rows, err := x.listPendingActions(ctx)
	if err != nil {
		return err
	}
	var firstErr error
	remaining := false
	for _, row := range rows {
		if err := ctxErr(ctx); err != nil {
			return err
		}
		if err := x.processRow(ctx, row, true); err != nil {
			if firstErr == nil {
				firstErr = err
			}
			x.logError("train action reconcile failed", "action_id", row.ID, "kind", row.Kind, "error", err)
			remaining = true
			continue
		}
		if x.isPending(x.db, row.ID) {
			remaining = true
		}
	}
	if remaining {
		x.Kick()
	}
	return firstErr
}

// Start launches the executor worker if it is not already running.
func (x *actionExecutor) Start(ctx context.Context) error {
	if x == nil {
		return errors.New("train: action executor is nil")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctxErr(ctx); err != nil {
		return err
	}
	x.mu.Lock()
	x.stopped = false
	x.mu.Unlock()
	x.ensureWorker()
	return nil
}

// Stop cancels the executor worker and waits for its current pass to exit.
func (x *actionExecutor) Stop(ctx context.Context) error {
	if x == nil {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	x.mu.Lock()
	started := x.workerStarted
	cancel := x.workerCancel
	x.stopped = true
	x.broadcastLocked()
	x.mu.Unlock()
	if !started {
		return nil
	}
	if cancel != nil {
		cancel()
	}
	done := make(chan struct{})
	go func() {
		x.wg.Wait()
		close(done)
	}()
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// WaitIdle waits until queued and executing actions, and any pending action due now, are handled.
func (x *actionExecutor) WaitIdle(ctx context.Context) error {
	if x == nil {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	for {
		if err := ctxErr(ctx); err != nil {
			return err
		}
		x.mu.Lock()
		stopped := x.stopped
		active := x.active
		pendingKick := x.kickSeq > x.doneSeq
		ch := x.change
		x.mu.Unlock()
		if stopped && active == 0 {
			return nil
		}
		if active > 0 || pendingKick {
			select {
			case <-ch:
				continue
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		rows, err := x.listPendingActions(ctx)
		if err != nil {
			return err
		}
		now := x.now()
		due := false
		x.mu.Lock()
		for _, row := range rows {
			state, ok := x.retries[row.ID]
			if !ok || !state.due.After(now) {
				due = true
				break
			}
		}
		active = x.active
		pendingKick = x.kickSeq > x.doneSeq
		x.mu.Unlock()
		if active > 0 || pendingKick {
			continue
		}
		if due {
			x.Kick()
			select {
			case <-ch:
			case <-ctx.Done():
				return ctx.Err()
			}
			continue
		}
		return nil
	}
}

func (x *actionExecutor) ensureWorker() {
	x.mu.Lock()
	if x.workerStarted || x.stopped {
		x.mu.Unlock()
		return
	}
	ctx, cancel := context.WithCancel(context.Background())
	x.workerStarted = true
	x.workerCancel = cancel
	x.wg.Add(1)
	x.mu.Unlock()
	go x.workerLoop(ctx)
}

func (x *actionExecutor) workerLoop(ctx context.Context) {
	defer func() {
		x.mu.Lock()
		x.workerStarted = false
		x.workerCancel = nil
		x.doneSeq = x.kickSeq
		x.broadcastLocked()
		x.mu.Unlock()
		x.wg.Done()
	}()
	for {
		select {
		case <-ctx.Done():
			return
		case <-x.kickCh:
		}
		for {
			seq := x.kickSnapshot()
			next, has := x.runPass(ctx)
			x.finishPass(seq)
			if ctx.Err() != nil {
				return
			}
			if x.kickSnapshot() > seq {
				continue
			}
			timer := x.timerFor(next, has)
			select {
			case <-ctx.Done():
				return
			case <-x.kickCh:
			case <-timer:
			}
			if ctx.Err() != nil {
				return
			}
		}
	}
}

func (x *actionExecutor) timerFor(next time.Time, has bool) <-chan time.Time {
	if !has {
		return nil
	}
	delay := next.Sub(x.now())
	if delay < 0 {
		delay = 0
	}
	return x.clk.After(delay)
}

func (x *actionExecutor) runPass(ctx context.Context) (time.Time, bool) {
	x.cycleMu.Lock()
	defer x.cycleMu.Unlock()
	if ctxErr(ctx) != nil {
		return time.Time{}, false
	}
	x.changeActive(1)
	defer x.changeActive(-1)
	rows, err := x.listPendingActions(ctx)
	if err != nil {
		if ctxErr(ctx) == nil {
			x.logError("train action scan failed", "error", err)
		}
		return time.Time{}, false
	}
	x.pruneRetries(rows)
	for _, row := range rows {
		if ctxErr(ctx) != nil {
			break
		}
		state := x.retryState(row.ID)
		now := x.now()
		if !state.due.IsZero() && state.due.After(now) {
			continue
		}
		if err := x.processRow(ctx, row, false); err != nil {
			x.logError("train action execution failed", "action_id", row.ID, "kind", row.Kind, "error", err)
			x.ensureRetry(row.ID, state, err)
		}
	}
	return x.nextRetryDue(rows)
}

func (x *actionExecutor) nextRetryDue(rows []actionRow) (time.Time, bool) {
	var earliest time.Time
	has := false
	x.mu.Lock()
	defer x.mu.Unlock()
	for _, row := range rows {
		state, ok := x.retries[row.ID]
		if !ok {
			continue
		}
		if !has || state.due.Before(earliest) {
			earliest = state.due
			has = true
		}
	}
	return earliest, has
}

func (x *actionExecutor) pruneRetries(rows []actionRow) {
	present := make(map[int64]struct{}, len(rows))
	for _, row := range rows {
		present[row.ID] = struct{}{}
	}
	x.mu.Lock()
	changed := false
	for id := range x.retries {
		if _, ok := present[id]; !ok {
			delete(x.retries, id)
			changed = true
		}
	}
	if changed {
		x.broadcastLocked()
	}
	x.mu.Unlock()
}

func (x *actionExecutor) processRow(ctx context.Context, row actionRow, reconcile bool) error {
	prev := x.retryState(row.ID)
	intent, err := decodeActionIntent(row)
	if err != nil {
		result := actionResult{Error: err.Error(), ErrorKind: "invalid-request"}
		if writeErr := x.writeTerminal(ctx, row.ID, result, actionFailed, x.now()); writeErr != nil {
			x.scheduleRetry(row, prev, writeErr)
			return writeErr
		}
		x.clearRetry(row.ID)
		return nil
	}

	handled, res, out, herr, infraErr := x.precheck(ctx, row, intent, reconcile, prev.checkAttempt, prev.uncertain)
	if infraErr != nil {
		x.scheduleRetry(row, prev, infraErr)
		return infraErr
	}
	if handled {
		if herr != nil {
			res, out = x.resolveOutcome(row, res, out, herr)
		}
		if out == actionDone {
			res = fillDoneResult(row.Kind, intent, res)
		}
		return x.applyOutcome(ctx, row, intent, res, out, herr, prev)
	}

	handler, custom := x.handlerFor(row.Kind)
	if handler == nil {
		return x.applyOutcome(ctx, row, intent, actionResult{}, actionPending, nil, prev)
	}
	resolve := func(raw actionResult, rawOut actionOutcome, handlerErr error) (actionResult, actionOutcome) {
		if row.Kind == actionKindRerunFailedJobs {
			return x.resolveRerunOutcome(ctx, row, intent, raw, rawOut, handlerErr)
		}
		res, out := x.resolveOutcome(row, raw, rawOut, handlerErr)
		if out == actionDone {
			res = fillDoneResult(row.Kind, intent, res)
		}
		return res, out
	}
	res, out, herr = x.invokeHandler(ctx, row, handler, custom, resolve)
	if out == actionPending && row.Kind == actionKindRerunFailedJobs && isMayHaveSucceededError(herr) {
		prev.uncertain = true
	}
	return x.applyOutcome(ctx, row, intent, res, out, herr, prev)
}

func (x *actionExecutor) precheck(ctx context.Context, row actionRow, intent actionIntent, reconcile, checkAttempt, uncertain bool) (bool, actionResult, actionOutcome, error, error) {
	switch row.Kind {
	case actionKindLand:
		if !reconcile {
			return false, actionResult{}, "", nil, nil
		}
		segHead, target, err := x.resolveLandIntent(row, intent)
		if err != nil {
			return false, actionResult{}, "", nil, err
		}
		if target == "" {
			return true, actionResult{Error: "land intent is missing target", ErrorKind: "invalid-request"}, actionFailed, nil, nil
		}
		if segHead == "" {
			return false, actionResult{}, "", nil, nil
		}
		client := x.clientFor(target)
		if client == nil {
			return true, actionResult{}, "", errors.New("GitHub client is not configured"), nil
		}
		head, err := client.BranchHead(ctx, target)
		if err != nil {
			return true, actionResult{}, "", err, nil
		}
		if head == segHead {
			if intent.SegmentID > 0 && x.store != nil && x.db != nil {
				seg, found, segErr := x.store.segmentByID(x.db, intent.SegmentID)
				if segErr != nil {
					return false, actionResult{}, "", nil, segErr
				}
				if found && (seg.Target == "" || seg.Target == target) {
					switch seg.State {
					case "landed":
						if seg.Head == "" || seg.Head == head {
							if err := x.completeReconciledLanding(ctx, target, seg); err != nil {
								return false, actionResult{}, "", nil, err
							}
						}
					case "passed":
						if seg.Ended != nil || (seg.Head != "" && seg.Head != head) {
							return false, actionResult{}, "", nil, nil
						}
						if err := x.completeReconciledLanding(ctx, target, seg); err != nil {
							return false, actionResult{}, "", nil, err
						}
					default:
						return false, actionResult{}, "", nil, nil
					}
				}
			}
			return true, actionResult{HeadSHA: head}, actionDone, nil, nil
		}
		return false, actionResult{}, "", nil, nil
	case actionKindDeleteBranch:
		if !reconcile {
			return false, actionResult{}, "", nil, nil
		}
		branch, target, err := x.resolveBranchIntent(row, intent)
		if err != nil {
			return false, actionResult{}, "", nil, err
		}
		if branch == "" {
			return true, actionResult{Error: "delete_branch intent is missing branch", ErrorKind: "invalid-request"}, actionFailed, nil, nil
		}
		client := x.clientFor(target)
		if client == nil {
			return true, actionResult{}, "", errors.New("GitHub client is not configured"), nil
		}
		if _, err := client.BranchHead(ctx, branch); err != nil {
			if isGitHubKind(err, github.NotFound) {
				return true, actionResult{}, actionDone, nil, nil
			}
			return true, actionResult{}, "", err, nil
		}
		return false, actionResult{}, "", nil, nil
	case actionKindCancelRun:
		if !reconcile {
			return false, actionResult{}, "", nil, nil
		}
		if intent.RunID <= 0 {
			return true, actionResult{Error: "cancel_run intent is missing run_id", ErrorKind: "invalid-request"}, actionFailed, nil, nil
		}
		client := x.clientFor(actionTarget(row, intent))
		if client == nil {
			return true, actionResult{}, "", errors.New("GitHub client is not configured"), nil
		}
		run, err := client.WorkflowRun(ctx, intent.RunID)
		if err != nil {
			if isGitHubKind(err, github.NotFound) {
				return true, actionResult{RunID: intent.RunID}, actionDone, nil, nil
			}
			return true, actionResult{}, "", err, nil
		}
		if workflowRunFinished(run) {
			return true, actionResult{RunID: intent.RunID}, actionDone, nil, nil
		}
		return false, actionResult{}, "", nil, nil
	case actionKindRerunFailedJobs:
		if !(reconcile || checkAttempt) {
			return false, actionResult{}, "", nil, nil
		}
		if intent.RunID <= 0 {
			return true, actionResult{Error: "rerun_failed_jobs intent is missing run_id", ErrorKind: "invalid-request"}, actionFailed, nil, nil
		}
		client := x.clientFor(actionTarget(row, intent))
		if client == nil {
			return true, actionResult{}, "", errors.New("GitHub client is not configured"), nil
		}
		run, err := client.WorkflowRun(ctx, intent.RunID)
		if err != nil {
			return true, actionResult{RunID: intent.RunID}, "", err, nil
		}
		if intent.PreviousAttempt > 0 && run.RunAttempt > intent.PreviousAttempt {
			return true, actionResult{RunID: intent.RunID, Attempt: run.RunAttempt}, actionDone, nil, nil
		}
		if uncertain {
			return true, actionResult{RunID: intent.RunID}, actionPending, nil, nil
		}
		return false, actionResult{}, "", nil, nil
	default:
		return false, actionResult{}, "", nil, nil
	}
}

func (x *actionExecutor) applyOutcome(ctx context.Context, row actionRow, intent actionIntent, res actionResult, out actionOutcome, retryErr error, prev actionRetryState) error {
	if out == "" {
		out = actionPending
	}
	if out == actionPending {
		x.scheduleRetry(row, prev, retryErr)
		return nil
	}
	if err := x.writeTerminal(ctx, row.ID, res, out, x.now()); err != nil {
		x.scheduleRetry(row, prev, err)
		return err
	}
	x.clearRetry(row.ID)
	return nil
}

func (x *actionExecutor) invokeHandler(ctx context.Context, row actionRow, handler actionHandler, custom bool, resolve func(actionResult, actionOutcome, error) (actionResult, actionOutcome)) (actionResult, actionOutcome, error) {
	var db *gorm.DB
	if custom {
		db = x.db
	}
	rawRes, rawOut, handlerErr := handler(ctx, db, row)
	res, out := resolve(rawRes, rawOut, handlerErr)
	return res, out, handlerErr
}

func (x *actionExecutor) resolveRerunOutcome(ctx context.Context, row actionRow, intent actionIntent, res actionResult, out actionOutcome, err error) (actionResult, actionOutcome) {
	if err != nil {
		var ghErr *github.Error
		if errors.As(err, &ghErr) && ghErr != nil && ghErr.MayHaveSucceeded {
			if run, runErr := x.workflowRun(ctx, actionTarget(row, intent), intent.RunID); runErr == nil &&
				intent.PreviousAttempt > 0 && run.RunAttempt > intent.PreviousAttempt {
				return actionResult{RunID: intent.RunID, Attempt: run.RunAttempt}, actionDone
			}
			return actionResult{}, actionPending
		}
	}
	res, out = x.resolveOutcome(row, res, out, err)
	if out == actionDone {
		res = fillDoneResult(row.Kind, intent, res)
	}
	return res, out
}

func (x *actionExecutor) resolveOutcome(row actionRow, res actionResult, out actionOutcome, err error) (actionResult, actionOutcome) {
	if err == nil {
		if out == "" {
			out = actionDone
		}
		return res, out
	}
	var ghErr *github.Error
	isGH := errors.As(err, &ghErr) && ghErr != nil
	if res.Error == "" {
		res.Error = err.Error()
	}
	if isGH {
		if ghErr.Kind == github.Conflict && res.ConflictHead == "" {
			res.ConflictHead = ghErr.CurrentHead
		}
		switch ghErr.Kind {
		case github.Auth:
			if res.ErrorKind == "" {
				res.ErrorKind = "auth-error"
			}
			return res, actionFailed
		case github.RateLimited:
			if res.ErrorKind == "" {
				res.ErrorKind = "rate-limited"
			}
			return res, actionPending
		case github.Conflict:
			if res.ErrorKind == "" {
				res.ErrorKind = "conflict"
			}
			if out != "" {
				return res, out
			}
			return res, actionFailed
		case github.BranchProtected:
			if res.ErrorKind == "" {
				res.ErrorKind = "branch-protected"
			}
			if out != "" {
				return res, out
			}
			return res, actionFailed
		case github.NotFound:
			if res.ErrorKind == "" {
				res.ErrorKind = "not-found"
			}
			if out != "" {
				return res, out
			}
			return res, actionFailed
		default:
			if res.ErrorKind == "" {
				res.ErrorKind = "github-error"
			}
			return res, actionPending
		}
	}
	if res.ErrorKind == "" {
		res.ErrorKind = "github-error"
	}
	if out != "" {
		return res, out
	}
	return res, actionPending
}

func fillDoneResult(kind string, intent actionIntent, res actionResult) actionResult {
	switch kind {
	case actionKindCreateCheckRequest:
		if res.HeadSHA == "" {
			res.HeadSHA = intent.Head
		}
	case actionKindCloseCheckRequest:
		if res.Number == 0 {
			res.Number = intent.Number
		}
		if res.HeadSHA == "" {
			res.HeadSHA = intent.Head
		}
	case actionKindLand:
		if res.HeadSHA == "" {
			res.HeadSHA = intentLandHead(intent)
		}
	case actionKindCancelRun:
		if res.RunID == 0 {
			res.RunID = intent.RunID
		}
	case actionKindRerunFailedJobs:
		if res.RunID == 0 {
			res.RunID = intent.RunID
		}
		if res.Attempt == 0 && intent.RunID > 0 {
			res.Attempt = intent.PreviousAttempt + 1
		}
	}
	return res
}

func (x *actionExecutor) handlerFor(kind string) (actionHandler, bool) {
	x.mu.Lock()
	defer x.mu.Unlock()
	if handler, ok := x.handlers[kind]; ok && handler != nil {
		return handler, true
	}
	if handler, ok := x.defaults[kind]; ok && handler != nil {
		return handler, false
	}
	return nil, false
}

func (x *actionExecutor) defaultCloseCheckRequest(ctx context.Context, _ *gorm.DB, row actionRow) (actionResult, actionOutcome, error) {
	intent, err := decodeActionIntent(row)
	if err != nil {
		return actionResult{Error: err.Error(), ErrorKind: "invalid-request"}, actionFailed, nil
	}
	if intent.Number <= 0 {
		return actionResult{Error: "close_check_request intent is missing number", ErrorKind: "invalid-request"}, actionFailed, nil
	}
	client := x.clientFor(actionTarget(row, intent))
	if client == nil {
		return actionResult{}, "", errors.New("GitHub client is not configured")
	}
	if err := client.CloseCheckRequest(ctx, intent.Number); err != nil {
		if isGitHubKind(err, github.NotFound) {
			return actionResult{}, actionDone, nil
		}
		return actionResult{}, "", err
	}
	return actionResult{}, actionDone, nil
}

func (x *actionExecutor) defaultDeleteBranch(ctx context.Context, _ *gorm.DB, row actionRow) (actionResult, actionOutcome, error) {
	intent, err := decodeActionIntent(row)
	if err != nil {
		return actionResult{Error: err.Error(), ErrorKind: "invalid-request"}, actionFailed, nil
	}
	branch, target, err := x.resolveBranchIntent(row, intent)
	if err != nil {
		return actionResult{}, actionPending, err
	}
	if branch == "" {
		return actionResult{Error: "delete_branch intent is missing branch", ErrorKind: "invalid-request"}, actionFailed, nil
	}
	client := x.clientFor(target)
	if client == nil {
		return actionResult{}, "", errors.New("GitHub client is not configured")
	}
	if err := client.DeleteBranch(ctx, branch); err != nil {
		if isGitHubKind(err, github.NotFound) {
			return actionResult{}, actionDone, nil
		}
		return actionResult{}, "", err
	}
	return actionResult{}, actionDone, nil
}

func (x *actionExecutor) defaultCancelRun(ctx context.Context, _ *gorm.DB, row actionRow) (actionResult, actionOutcome, error) {
	intent, err := decodeActionIntent(row)
	if err != nil {
		return actionResult{Error: err.Error(), ErrorKind: "invalid-request"}, actionFailed, nil
	}
	if intent.RunID <= 0 {
		return actionResult{Error: "cancel_run intent is missing run_id", ErrorKind: "invalid-request"}, actionFailed, nil
	}
	client := x.clientFor(actionTarget(row, intent))
	if client == nil {
		return actionResult{}, "", errors.New("GitHub client is not configured")
	}
	if err := client.CancelRun(ctx, intent.RunID); err != nil {
		if isGitHubKind(err, github.NotFound) || isGitHubKind(err, github.Conflict) {
			return actionResult{}, actionDone, nil
		}
		return actionResult{}, "", err
	}
	return actionResult{}, actionDone, nil
}

func (x *actionExecutor) resolveLandIntent(row actionRow, intent actionIntent) (string, string, error) {
	segHead := intentLandHead(intent)
	target := actionTarget(row, intent)
	if (segHead == "" || target == "") && intent.SegmentID > 0 && x.store != nil && x.db != nil {
		segment, found, err := x.store.segmentByID(x.db, intent.SegmentID)
		if err != nil {
			return "", "", err
		}
		if found {
			if segHead == "" {
				segHead = segment.Head
			}
			if target == "" {
				target = segment.Target
			}
		}
	}
	return segHead, target, nil
}

func (x *actionExecutor) resolveBranchIntent(row actionRow, intent actionIntent) (string, string, error) {
	branch := intent.Branch
	target := actionTarget(row, intent)
	if branch == "" && intent.SegmentID > 0 && x.store != nil && x.db != nil {
		segment, found, err := x.store.segmentByID(x.db, intent.SegmentID)
		if err != nil {
			return "", "", err
		}
		if found {
			branch = segment.Branch
			if target == "" {
				target = segment.Target
			}
		}
	}
	return branch, target, nil
}

func (x *actionExecutor) workflowRun(ctx context.Context, target string, runID int64) (github.WorkflowRun, error) {
	client := x.clientFor(target)
	if client == nil {
		return github.WorkflowRun{}, errors.New("GitHub client is not configured")
	}
	return client.WorkflowRun(ctx, runID)
}

func (x *actionExecutor) clientFor(target string) github.Client {
	if x == nil || x.s == nil {
		return nil
	}
	if target == "" {
		target = x.s.cfg.DefaultTarget
	}
	return x.s.githubFor(target)
}

func actionTarget(row actionRow, intent actionIntent) string {
	if row.Target != "" {
		return row.Target
	}
	return intent.Target
}

func intentLandHead(intent actionIntent) string {
	if intent.SHA != "" {
		return intent.SHA
	}
	return intent.Head
}

func workflowRunFinished(run github.WorkflowRun) bool {
	return strings.EqualFold(run.Status, "completed") || run.Conclusion != ""
}

func isGitHubKind(err error, want github.Kind) bool {
	kind, ok := github.KindOf(err)
	return ok && kind == want
}

func isMayHaveSucceededError(err error) bool {
	var ghErr *github.Error
	return errors.As(err, &ghErr) && ghErr != nil && ghErr.MayHaveSucceeded
}

func decodeActionResult(raw string) actionResult {
	var res actionResult
	if strings.TrimSpace(raw) == "" {
		return res
	}
	if err := json.Unmarshal([]byte(raw), &res); err != nil {
		return actionResult{}
	}
	return res
}

func decodeActionIntent(row actionRow) (actionIntent, error) {
	var intent actionIntent
	if strings.TrimSpace(row.Intent) == "" {
		return actionIntent{}, errors.New("empty action intent")
	}
	if err := json.Unmarshal([]byte(row.Intent), &intent); err != nil {
		return actionIntent{}, fmt.Errorf("decode %s intent: %w", row.Kind, err)
	}
	intent.Kind = row.Kind
	if intent.Target == "" {
		intent.Target = row.Target
	}
	return intent, nil
}

func (x *actionExecutor) listPendingActions(ctx context.Context) ([]actionRow, error) {
	if x == nil || x.db == nil {
		return nil, errors.New("train: database is not configured")
	}
	if err := ctxErr(ctx); err != nil {
		return nil, err
	}
	var rows []actionRow
	if err := x.db.WithContext(ctx).Table("actions").
		Where("status = ?", string(actionPending)).
		Order("created ASC, id ASC").
		Find(&rows).Error; err != nil {
		return nil, err
	}
	for i := range rows {
		rows[i].Created = utcTime(rows[i].Created)
		rows[i].Finished = utcTimePtr(rows[i].Finished)
	}
	return rows, nil
}

func (x *actionExecutor) isPending(db *gorm.DB, id int64) bool {
	var count int64
	if err := db.Table("actions").Where("id = ? AND status = ?", id, string(actionPending)).Count(&count).Error; err != nil {
		return true
	}
	return count > 0
}

func (x *actionExecutor) writePendingResult(ctx context.Context, id int64, res actionResult) error {
	if x == nil || x.db == nil || id <= 0 {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	raw, err := json.Marshal(res)
	if err != nil {
		return fmt.Errorf("encode action %d result: %w", id, err)
	}
	return x.db.WithContext(ctx).Table("actions").
		Where("id = ? AND status = ?", id, string(actionPending)).
		Update("result", string(raw)).Error
}

func (x *actionExecutor) writeTerminal(ctx context.Context, id int64, res actionResult, out actionOutcome, now time.Time) error {
	return x.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		return x.writeTerminalTx(tx, id, res, out, now)
	})
}

func (x *actionExecutor) writeTerminalTx(tx *gorm.DB, id int64, res actionResult, out actionOutcome, now time.Time) error {
	raw, err := json.Marshal(res)
	if err != nil {
		return fmt.Errorf("encode action %d result: %w", id, err)
	}
	return tx.Table("actions").
		Where("id = ? AND status = ?", id, string(actionPending)).
		Updates(map[string]any{
			"status":   string(out),
			"result":   string(raw),
			"finished": utcTime(now),
		}).Error
}

func (x *actionExecutor) scheduleRetry(row actionRow, prev actionRetryState, retryErr error) {
	attempts := prev.attempts + 1
	now := x.now()
	due := now.Add(x.retryDelay(attempts, now, retryErr))
	x.mu.Lock()
	x.retries[row.ID] = actionRetryState{
		attempts:     attempts,
		due:          due,
		checkAttempt: row.Kind == actionKindRerunFailedJobs || prev.checkAttempt,
		uncertain:    prev.uncertain,
	}
	x.broadcastLocked()
	x.mu.Unlock()
}

func (x *actionExecutor) ensureRetry(id int64, prev actionRetryState, err error) {
	now := x.now()
	x.mu.Lock()
	state, ok := x.retries[id]
	if ok && state.due.After(now) {
		x.mu.Unlock()
		return
	}
	attempts := state.attempts
	if attempts < prev.attempts {
		attempts = prev.attempts
	}
	attempts++
	due := now.Add(x.retryDelay(attempts, now, err))
	x.retries[id] = actionRetryState{
		attempts:     attempts,
		due:          due,
		checkAttempt: state.checkAttempt || prev.checkAttempt,
		uncertain:    state.uncertain || prev.uncertain,
	}
	x.broadcastLocked()
	x.mu.Unlock()
}

func (x *actionExecutor) retryState(id int64) actionRetryState {
	x.mu.Lock()
	defer x.mu.Unlock()
	return x.retries[id]
}

func (x *actionExecutor) clearRetry(id int64) {
	x.mu.Lock()
	if _, ok := x.retries[id]; ok {
		delete(x.retries, id)
	}
	x.broadcastLocked()
	x.mu.Unlock()
}

func (x *actionExecutor) retryDelay(attempt int, now time.Time, err error) time.Duration {
	delay := x.backoffDelay(attempt)
	var ghErr *github.Error
	if errors.As(err, &ghErr) && ghErr != nil && ghErr.Kind == github.RateLimited {
		if ghErr.ResetAt.After(now) {
			if wait := ghErr.ResetAt.Sub(now); wait > delay {
				delay = wait
			}
		} else if ghErr.RetryAfter > delay {
			delay = ghErr.RetryAfter
		}
	}
	return delay
}

func (x *actionExecutor) backoffDelay(attempt int) time.Duration {
	limit := actionBackoffCap
	if x != nil && x.pollInterval > 0 && x.pollInterval < limit {
		limit = x.pollInterval
	}
	if limit <= 0 {
		limit = actionBackoffCap
	}
	delay := actionBackoffBase
	if delay > limit {
		return limit
	}
	for i := 1; i < attempt; i++ {
		if delay >= limit || delay > limit/2 {
			return limit
		}
		delay *= 2
	}
	if delay > limit {
		return limit
	}
	return delay
}

func (x *actionExecutor) now() time.Time {
	if x == nil || x.clk == nil {
		return time.Now().UTC()
	}
	return x.clk.Now().UTC()
}

func (x *actionExecutor) changeActive(delta int) {
	x.mu.Lock()
	x.active += delta
	x.broadcastLocked()
	x.mu.Unlock()
}

func (x *actionExecutor) kickSnapshot() uint64 {
	x.mu.Lock()
	defer x.mu.Unlock()
	return x.kickSeq
}

func (x *actionExecutor) finishPass(seq uint64) {
	x.mu.Lock()
	if seq > x.doneSeq {
		x.doneSeq = seq
	}
	x.broadcastLocked()
	x.mu.Unlock()
}

func (x *actionExecutor) broadcastLocked() {
	if x.change != nil {
		close(x.change)
	}
	x.change = make(chan struct{})
}

func (x *actionExecutor) logError(msg string, args ...any) {
	if x != nil && x.logger != nil {
		x.logger.Error(msg, args...)
	}
}
