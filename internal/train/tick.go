package train

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net/http"
	"sync"
	"time"

	"gorm.io/gorm"

	"github.com/wangzw/merge-train/internal/github"
	"github.com/wangzw/merge-train/internal/metrics"
)

const tickDurationMetricName = "merge_train_tick_duration_seconds"

func (a *targetActor) runTick(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if a == nil || a.s == nil {
		return errActorStopped
	}
	done := a.s.trackRound()
	unlock, err := a.lockWork(ctx)
	if err != nil {
		done()
		return err
	}
	if serviceStoppingContext(ctx) {
		unlock()
		done()
		return errServiceStopping
	}
	if err := ctx.Err(); err != nil {
		unlock()
		done()
		return err
	}
	svcCtx := a.s.workContext()
	if svcCtx.Err() != nil {
		unlock()
		done()
		return errServiceStopping
	}
	if a.isStopping() {
		unlock()
		done()
		return errActorStopped
	}
	if deadline, ok := tickDeadlineFromContext(ctx); ok && !a.s.clockNow().Before(deadline) {
		unlock()
		done()
		return errSyncDeadline
	}
	tickDone := make(chan error, 1)
	var (
		mu            sync.Mutex
		callerWaiting = true
		tickFinished  bool
		resultReady   bool
		tickResult    error
	)
	go func() {
		tickErr := a.tick(svcCtx)
		if svcCtx.Err() != nil {
			tickErr = errServiceStopping
		}
		mu.Lock()
		tickFinished = true
		tickResult = tickErr
		mu.Unlock()
		unlock()
		done()
		mu.Lock()
		if callerWaiting {
			callerWaiting = false
			resultReady = true
			tickDone <- tickErr
			mu.Unlock()
			return
		}
		mu.Unlock()
		if tickErr != nil && !errors.Is(tickErr, errServiceStopping) && a.s.logger != nil {
			a.s.logger.Warn("train target tick failed", "target", a.target, "error", tickErr)
		}
	}()
	select {
	case err := <-tickDone:
		return err
	case <-ctx.Done():
		mu.Lock()
		if resultReady {
			err := tickResult
			mu.Unlock()
			return err
		}
		if tickFinished {
			mu.Unlock()
			return <-tickDone
		}
		callerWaiting = false
		mu.Unlock()
		return ctx.Err()
	}
}

func (a *targetActor) tryTick(ctx context.Context) (bool, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if a == nil || a.s == nil {
		return false, errActorStopped
	}
	if a.s.isActorGoroutine(a.target, currentGoroutineID()) {
		return false, errWorkLockOnActor
	}
	if err := ctx.Err(); err != nil {
		return false, err
	}
	done := a.s.trackRound()
	unlock, ok := a.s.workLock(a.target).tryLock()
	if !ok {
		done()
		return false, nil
	}
	svcCtx := a.s.workContext()
	if svcCtx.Err() != nil {
		unlock()
		done()
		return false, nil
	}
	if a.isStopping() {
		unlock()
		done()
		return false, nil
	}
	tickErr := a.tick(svcCtx)
	if svcCtx.Err() != nil {
		tickErr = errServiceStopping
	}
	unlock()
	done()
	return true, tickErr
}

func (a *targetActor) tick(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if a.s == nil || a.s.store == nil || a.s.db == nil {
		return errors.New("train: database is not configured")
	}
	row, found, err := a.s.store.targetByKey(a.s.db, a.repo, a.target)
	if err != nil {
		return err
	}
	if !found {
		return newNotFoundProblem("target not found", "target is not registered")
	}
	if row.InvalidAt != nil {
		return nil
	}
	start := a.s.clock.Now()
	defer a.s.recordTickDuration(a.target, start)
	gh := a.s.githubFor(a.target)
	if gh == nil {
		return newProblemError(http.StatusBadGateway, errorCodeGitHubError, "GitHub request failed", "GitHub client is not configured", nil, nil)
	}

	readAt := a.s.clockNow()
	head, err := gh.BranchHead(ctx, a.target)
	if err != nil {
		if isGitHubNotFound(err) {
			return a.tickTargetMissing(ctx, newTargetSnapshot(row), readAt)
		}
		if isContextError(err) {
			return err
		}
		return problemFromGitHub(err, "target branch not found", "")
	}

	if !targetHasBaseline(row) {
		if err := a.tickTargetInitialize(ctx, head, readAt); err != nil {
			return err
		}
		return a.finishStaleLandIntents(ctx)
	}

	judge, err := a.judgeTargetHead(ctx, gh, head, readAt)
	if err != nil {
		return err
	}
	if judge.abort {
		return nil
	}
	if judge.stop {
		return a.finishStaleLandIntents(ctx)
	}
	var (
		changed       []int64
		branchHookErr error
	)
	if !judge.skipBranches {
		changed, branchHookErr, err = a.tickBranchHeads(ctx, gh, head, readAt)
		if err != nil {
			return err
		}
	}
	st, err := a.committedTickState(readAt)
	if err != nil {
		return err
	}
	st.BranchChanged = changed
	extErr := a.extendTickState(ctx, st)
	settleErr := a.finishStaleLandIntents(ctx)
	return errors.Join(judge.hookErr, branchHookErr, extErr, settleErr)
}

func (s *Service) recordTickDuration(target string, start time.Time) {
	if s == nil || s.recorder == nil || target == "" {
		return
	}
	end := time.Now()
	if s.clock != nil {
		end = s.clock.Now()
	}
	seconds := end.Sub(start).Seconds()
	if seconds < 0 || math.IsNaN(seconds) || math.IsInf(seconds, 0) {
		seconds = 0
	}
	s.recorder.RecordHistogram(tickDurationMetricName, metrics.Labels{"target": target}, seconds)
}

func (a *targetActor) committedTickState(now time.Time) (*tickState, error) {
	row, found, err := a.s.store.targetByKey(a.s.db, a.repo, a.target)
	if err != nil {
		return nil, err
	}
	if !found {
		return nil, newNotFoundProblem("target not found", "target is not registered")
	}
	open, err := a.s.store.openSegments(a.s.db, a.repo, a.target)
	if err != nil {
		return nil, err
	}
	return &tickState{Target: row, Open: open, At: now, ObservedAt: now}, nil
}

func (a *targetActor) extendTickState(ctx context.Context, st *tickState) error {
	if a.s == nil || a.s.tickExtension == nil {
		return nil
	}
	return a.s.tickExtension.ExtendTick(ctx, a, st)
}

func (a *targetActor) extendTick(ctx context.Context, now time.Time) error {
	if a.s == nil || a.s.tickExtension == nil {
		return nil
	}
	st, err := a.committedTickState(now)
	if err != nil {
		return err
	}
	return a.extendTickState(ctx, st)
}

func (s *Service) runVoidHooks(ctx context.Context, target string, outcome voidOutcome) error {
	if s == nil {
		return nil
	}
	var errs []error
	if s.voidSegmentHook != nil && len(outcome.VoidedSegments) > 0 {
		ids := append([]int64(nil), outcome.VoidedSegments...)
		if err := s.voidSegmentHook.SegmentsVoided(ctx, target, ids); err != nil {
			wrapped := fmt.Errorf("train: segments voided hook: %w", err)
			errs = append(errs, wrapped)
			if s.logger != nil {
				s.logger.Error("train post-commit hook failed", "hook", "segments_voided", "target", target, "error", wrapped)
			}
		}
	}
	if s.pendingActionHook != nil && len(outcome.ActionIDs) > 0 {
		ids := append([]int64(nil), outcome.ActionIDs...)
		if err := s.pendingActionHook.PendingActions(ctx, target, ids); err != nil {
			wrapped := fmt.Errorf("train: pending actions hook: %w", err)
			errs = append(errs, wrapped)
			if s.logger != nil {
				s.logger.Error("train post-commit hook failed", "hook", "pending_actions", "target", target, "error", wrapped)
			}
		}
	}
	return errors.Join(errs...)
}

func (s *Service) runTargetMissingHook(ctx context.Context, a *targetActor, st *tickState, outcome voidOutcome) error {
	if s == nil || s.targetMissingHook == nil {
		return nil
	}
	copied := outcome
	copied.VoidedSegments = append([]int64(nil), outcome.VoidedSegments...)
	copied.ActionIDs = append([]int64(nil), outcome.ActionIDs...)
	if err := s.targetMissingHook.CleanupTargetMissing(ctx, a, st, copied); err != nil {
		wrapped := fmt.Errorf("train: target_missing cleanup hook: %w", err)
		if s.logger != nil {
			s.logger.Error("train post-commit hook failed", "hook", "target_missing_cleanup", "target", a.target, "error", wrapped)
		}
		return wrapped
	}
	return nil
}

func (a *targetActor) tickTargetInitialize(ctx context.Context, head string, now time.Time) error {
	applied := false
	_, err := a.commit(ctx, func(tx *gorm.DB, _ *eventBatch) error {
		txNow := a.s.clockNow()
		cur, found, err := a.s.store.targetByKey(tx, a.repo, a.target)
		if err != nil {
			return err
		}
		if !found {
			return newNotFoundProblem("target not found", "target is not registered")
		}
		if cur.InvalidAt != nil || targetHasBaseline(cur) {
			return nil
		}
		updated := cur
		updated.TargetHead = head
		updated.LastLandedHead = head
		updated.NextBase = head
		observed := laterObservedAt(cur, now)
		updated.ObservedAt = &observed
		updated.Updated = txNow
		if err := a.s.store.updateTarget(tx, updated); err != nil {
			return err
		}
		applied = true
		return nil
	})
	if err != nil {
		return err
	}
	if !applied {
		return nil
	}
	return a.extendTick(ctx, now)
}

type targetSnapshot struct {
	Updated        time.Time
	TargetHead     string
	NextBase       string
	LastLandedHead string
	HasBaseline    bool
}

func newTargetSnapshot(row targetRow) targetSnapshot {
	return targetSnapshot{
		Updated:        row.Updated,
		TargetHead:     row.TargetHead,
		NextBase:       row.NextBase,
		LastLandedHead: row.LastLandedHead,
		HasBaseline:    targetHasBaseline(row),
	}
}

func (snap targetSnapshot) matches(row targetRow) bool {
	return row.Updated.Equal(snap.Updated) &&
		row.TargetHead == snap.TargetHead &&
		row.NextBase == snap.NextBase &&
		row.LastLandedHead == snap.LastLandedHead &&
		targetHasBaseline(row) == snap.HasBaseline
}

func (a *targetActor) tickTargetMissing(ctx context.Context, snapshot targetSnapshot, now time.Time) error {
	var outcome voidOutcome
	var updatedTarget targetRow
	applied := false
	post := func(hookCtx context.Context, _ commitResult) error {
		if !applied {
			return nil
		}
		a.s.retireActor(a)
		a.closeWatchersGraceful()
		hookErr := a.s.runVoidHooks(hookCtx, a.target, outcome)
		st := &tickState{Target: updatedTarget, Open: []segmentRow{}, At: now, ObservedAt: now}
		if loaded, loadErr := a.committedTickState(now); loadErr != nil {
			hookErr = errors.Join(hookErr, loadErr)
		} else {
			st = loaded
		}
		hookErr = errors.Join(hookErr, a.s.runTargetMissingHook(hookCtx, a, st, outcome))
		return hookErr
	}
	result, err := a.commitWithHooks(ctx, func(tx *gorm.DB, b *eventBatch) error {
		txNow := a.s.clockNow()
		cur, found, err := a.s.store.targetByKey(tx, a.repo, a.target)
		if err != nil {
			return err
		}
		if !found {
			return newNotFoundProblem("target not found", "target is not registered")
		}
		if cur.InvalidAt != nil || !snapshot.matches(cur) {
			return nil
		}
		lastHead := cur.TargetHead
		updated := cur
		updated.InvalidAt = &txNow
		updated.Updated = txNow
		if err := a.s.store.updateTarget(tx, updated); err != nil {
			return err
		}
		open, err := a.s.store.openSegments(tx, a.repo, a.target)
		if err != nil {
			return err
		}
		fromID := int64(0)
		if len(open) > 0 {
			fromID = open[0].ID
		}
		outcome, err = voidSegmentsTx(ctx, tx, a.s.store, a.repo, b, voidRequest{
			Target:        updated,
			FromID:        fromID,
			VoidedAt:      txNow,
			TargetReason:  "target_missing",
			NextReason:    "target_missing",
			ReasonDetail:  "",
			By:            "system",
			FinalNextBase: lastHead,
			Why:           "",
		})
		if err != nil {
			return err
		}
		updated.NextBase = outcome.NextBase
		updatedTarget = updated
		b.Add(EventDraft{
			Type: "target_missing",
			At:   txNow,
			Payload: TargetMissingPayload{
				Target:         a.target,
				SchemaVersion:  storeEventSchemaVersion,
				LastHead:       lastHead,
				VoidedSegments: outcome.VoidedSegments,
			},
		})
		applied = true
		return nil
	}, post)
	if err != nil {
		return err
	}
	return result.HookErr
}

type headJudgment struct {
	skipBranches bool
	stop         bool
	abort        bool
	hookErr      error
}

type judgeInputs struct {
	target        *targetRow
	firstPassed   *segmentRow
	unknownSeg    *segmentRow
	unknownAction *actionRow
	unknownAt     time.Time
}

func (in judgeInputs) ancestryNeeded(head string) bool {
	if in.target == nil || in.firstPassed == nil || in.unknownSeg == nil || in.unknownAction == nil {
		return false
	}
	return head != in.firstPassed.Head && head != in.target.LastLandedHead
}

func (a *targetActor) readJudgeInputs(db *gorm.DB, repo, target string) (judgeInputs, error) {
	in := judgeInputs{}
	cur, found, err := a.s.store.targetByKey(db, repo, target)
	if err != nil || !found {
		return in, err
	}
	in.target = &cur
	if cur.InvalidAt != nil {
		return in, nil
	}
	open, err := a.s.store.openSegments(db, repo, target)
	if err != nil {
		return in, err
	}
	if len(open) == 0 || open[0].State != "passed" {
		return in, nil
	}
	seg := open[0]
	in.firstPassed = &seg
	row, err := findPendingLandAction(a.s, db, repo, target, seg.ID, seg.Head)
	if err != nil {
		return in, err
	}
	if row != nil {
		in.unknownSeg = in.firstPassed
		in.unknownAction = row
		in.unknownAt = landResultUnknownAt(*row)
	}
	return in, nil
}

func judgeInputsMatch(pre judgeInputs, cur targetRow, firstPassed, unknownSeg *segmentRow, unknownAction *actionRow, unknownAt time.Time) bool {
	if pre.target == nil || pre.firstPassed == nil || pre.unknownSeg == nil || pre.unknownAction == nil {
		return false
	}
	if pre.target.LastLandedHead != cur.LastLandedHead {
		return false
	}
	if firstPassed == nil || pre.firstPassed.ID != firstPassed.ID || pre.firstPassed.Head != firstPassed.Head {
		return false
	}
	if unknownSeg == nil || pre.unknownSeg.ID != unknownSeg.ID || pre.unknownSeg.Head != unknownSeg.Head {
		return false
	}
	if unknownAction == nil || pre.unknownAction.ID != unknownAction.ID {
		return false
	}
	return pre.unknownAt.Equal(unknownAt)
}

func (a *targetActor) judgeTargetHead(ctx context.Context, gh github.Client, head string, readAt time.Time) (headJudgment, error) {
	s := a.s
	repo := a.repo
	target := a.target
	pre, err := a.readJudgeInputs(s.db, repo, target)
	if err != nil {
		return headJudgment{}, err
	}
	var (
		preAncestry bool
		relation    github.CommitRelation
		relErr      error
	)
	if pre.ancestryNeeded(head) {
		preAncestry = true
		relation, relErr = a.compareLandingAncestry(ctx, gh, pre.unknownSeg.Head, head)
		if err := ctx.Err(); err != nil {
			return headJudgment{}, err
		}
	}
	var (
		judge   headJudgment
		outcome voidOutcome
		hasVoid bool
		landed  []int64
	)
	post := func(hookCtx context.Context, _ commitResult) error {
		var errs []error
		for _, id := range landed {
			errs = append(errs, s.runLandedHook(hookCtx, target, id))
		}
		if hasVoid {
			errs = append(errs, s.runVoidHooks(hookCtx, target, outcome))
		}
		return errors.Join(errs...)
	}
	result, err := a.commitWithHooks(ctx, func(tx *gorm.DB, b *eventBatch) error {
		cur, found, err := s.store.targetByKey(tx, repo, target)
		if err != nil {
			return err
		}
		if !found {
			return newNotFoundProblem("target not found", "target is not registered")
		}
		if cur.InvalidAt != nil {
			if preAncestry {
				judge.abort = true
			} else {
				judge.stop = true
			}
			return nil
		}
		commitNow := s.clockNow()
		open, err := s.store.openSegments(tx, repo, target)
		if err != nil {
			return err
		}
		var firstPassed *segmentRow
		if len(open) > 0 && open[0].State == "passed" {
			seg := open[0]
			firstPassed = &seg
		}
		var (
			unknownSeg    *segmentRow
			unknownAction *actionRow
			unknownAt     time.Time
		)
		if firstPassed != nil {
			row, err := findPendingLandAction(s, tx, repo, target, firstPassed.ID, firstPassed.Head)
			if err != nil {
				return err
			}
			if row != nil {
				unknownSeg = firstPassed
				unknownAction = row
				unknownAt = landResultUnknownAt(*row)
			}
		}
		needAncestry := unknownSeg != nil && head != firstPassed.Head && head != cur.LastLandedHead
		if preAncestry && !judgeInputsMatch(pre, cur, firstPassed, unknownSeg, unknownAction, unknownAt) {
			judge.abort = true
			return nil
		}
		if needAncestry && !preAncestry {
			judge.abort = true
			return nil
		}
		if firstPassed != nil && firstPassed.Head != "" && head == firstPassed.Head {
			if err := completeLandingTx(ctx, s, s.failureActionExecutor(), tx, repo, target, firstPassed.ID, commitNow, b); err != nil {
				return err
			}
			landed = append(landed, firstPassed.ID)
			return nil
		}
		if unknownSeg != nil {
			waitElapsed := readAt.Sub(unknownAt) >= s.landingUnknownWaitPeriod()
			if head == cur.LastLandedHead {
				if waitElapsed {
					if err := failLandIntentUnconfirmedTx(s, tx, *unknownAction, "landing result could not be confirmed", commitNow); err != nil {
						return err
					}
				}
				return nil
			}
			if useErr := ctx.Err(); useErr != nil {
				return useErr
			}
			if relation == github.CommitAhead && relErr == nil {
				if err := completeLandingTx(ctx, s, s.failureActionExecutor(), tx, repo, target, unknownSeg.ID, commitNow, b); err != nil {
					return err
				}
				landed = append(landed, unknownSeg.ID)
				cur, found, err = s.store.targetByKey(tx, repo, target)
				if err != nil {
					return err
				}
				if !found {
					return newNotFoundProblem("target not found", "target is not registered")
				}
				outcome, err = a.applyExternalChangeTx(ctx, s, tx, b, cur, head, unknownSeg.Head, readAt, commitNow)
				if err != nil {
					return err
				}
				hasVoid = true
				judge.skipBranches = true
				return nil
			}
			if relation == github.CommitDiverged && relErr == nil {
				if err := failLandIntentUnconfirmedTx(s, tx, *unknownAction, "target head diverged from the landing segment head", commitNow); err != nil {
					return err
				}
				previous := cur.TargetHead
				if previous == "" {
					previous = cur.LastLandedHead
				}
				outcome, err = a.applyExternalChangeTx(ctx, s, tx, b, cur, head, previous, readAt, commitNow)
				if err != nil {
					return err
				}
				hasVoid = true
				judge.skipBranches = true
				return nil
			}
			if relErr != nil || relation == github.CommitBehind {
				reason := "target head is an ancestor of the landing segment head"
				if relErr != nil {
					reason = "landing ancestry could not be determined: " + relErr.Error()
				}
				if s.logger != nil {
					s.logger.Warn("train landing target head could not be confirmed", "target", target, "action_id", unknownAction.ID, "head", head, "reason", reason)
				}
				if !waitElapsed {
					judge.stop = true
					return nil
				}
				if err := failLandIntentUnconfirmedTx(s, tx, *unknownAction, reason, commitNow); err != nil {
					return err
				}
				previous := cur.TargetHead
				if previous == "" {
					previous = cur.LastLandedHead
				}
				outcome, err = a.applyExternalChangeTx(ctx, s, tx, b, cur, head, previous, readAt, commitNow)
				if err != nil {
					return err
				}
				hasVoid = true
				judge.skipBranches = true
				return nil
			}
			if relation == github.CommitIdentical && relErr == nil {
				if err := completeLandingTx(ctx, s, s.failureActionExecutor(), tx, repo, target, unknownSeg.ID, commitNow, b); err != nil {
					return err
				}
				landed = append(landed, unknownSeg.ID)
				return nil
			}
			return nil
		}
		if head != cur.LastLandedHead {
			previous := cur.TargetHead
			if previous == "" {
				previous = cur.LastLandedHead
			}
			outcome, err = a.applyExternalChangeTx(ctx, s, tx, b, cur, head, previous, readAt, commitNow)
			if err != nil {
				return err
			}
			hasVoid = true
			judge.skipBranches = true
			return nil
		}
		return nil
	}, post)
	if err != nil {
		return headJudgment{}, err
	}
	judge.hookErr = result.HookErr
	return judge, nil
}

func laterObservedAt(row targetRow, candidate time.Time) time.Time {
	candidate = utcTime(candidate)
	if row.ObservedAt != nil {
		existing := utcTime(*row.ObservedAt)
		if existing.After(candidate) {
			return existing
		}
	}
	return candidate
}

func (a *targetActor) applyExternalChangeTx(ctx context.Context, s *Service, tx *gorm.DB, b *eventBatch, cur targetRow, head, previous string, readAt, now time.Time) (voidOutcome, error) {
	updated := cur
	updated.TargetHead = head
	updated.LastLandedHead = head
	updated.NextBase = head
	observed := laterObservedAt(cur, readAt)
	updated.ObservedAt = &observed
	updated.Updated = now
	if err := s.store.updateTarget(tx, updated); err != nil {
		return voidOutcome{}, err
	}
	open, err := s.store.openSegments(tx, a.repo, a.target)
	if err != nil {
		return voidOutcome{}, err
	}
	fromID := int64(0)
	if len(open) > 0 {
		fromID = open[0].ID
	}
	outcome, err := voidSegmentsTx(ctx, tx, s.store, a.repo, b, voidRequest{
		Target:        updated,
		FromID:        fromID,
		VoidedAt:      now,
		TargetReason:  "target_changed",
		NextReason:    "target_changed",
		ReasonDetail:  "",
		By:            "system",
		FinalNextBase: head,
		Why:           "",
	})
	if err != nil {
		return voidOutcome{}, err
	}
	updated.NextBase = outcome.NextBase
	b.Add(EventDraft{
		Type: "target_changed_externally",
		At:   now,
		Payload: TargetChangedExternallyPayload{
			Target:         a.target,
			SchemaVersion:  storeEventSchemaVersion,
			PreviousHead:   previous,
			NewHead:        head,
			VoidedSegments: outcome.VoidedSegments,
		},
	})
	return outcome, nil
}

func failLandIntentUnconfirmedTx(s *Service, tx *gorm.DB, row actionRow, message string, now time.Time) error {
	if row.ID <= 0 {
		return nil
	}
	raw, err := json.Marshal(actionResult{Error: message, ErrorKind: "unconfirmed"})
	if err != nil {
		return err
	}
	return finishActionRowTx(s, tx, row.ID, string(actionFailed), string(raw), utcTime(now))
}

func (a *targetActor) tickBranchHeads(ctx context.Context, gh github.Client, head string, readAt time.Time) ([]int64, error, error) {
	s := a.s
	repo := a.repo
	target := a.target
	open, err := s.store.openSegments(s.db, repo, target)
	if err != nil {
		return nil, nil, err
	}
	unknownID := int64(0)
	if len(open) > 0 && open[0].State == "passed" {
		row, err := findPendingLandAction(s, s.db, repo, target, open[0].ID, open[0].Head)
		if err != nil {
			return nil, nil, err
		}
		if row != nil {
			unknownID = open[0].ID
		}
	}
	var changed []int64
	var mismatchID int64
	for _, seg := range open {
		branchHead, err := gh.BranchHead(ctx, seg.Branch)
		if err != nil {
			if isGitHubNotFound(err) {
				if seg.ID == unknownID {
					changed = append(changed, seg.ID)
					continue
				}
				mismatchID = seg.ID
				break
			}
			if isContextError(err) {
				return nil, nil, err
			}
			return nil, nil, problemFromGitHub(err, "segment branch not found", "")
		}
		if branchHead != seg.Head {
			if seg.ID == unknownID {
				changed = append(changed, seg.ID)
				continue
			}
			mismatchID = seg.ID
			break
		}
	}
	var (
		outcome  voidOutcome
		voided   bool
		commitAt time.Time
	)
	post := func(hookCtx context.Context, _ commitResult) error {
		if !voided {
			return nil
		}
		return s.runVoidHooks(hookCtx, target, outcome)
	}
	result, err := a.commitWithHooks(ctx, func(tx *gorm.DB, b *eventBatch) error {
		cur, found, err := s.store.targetByKey(tx, repo, target)
		if err != nil {
			return err
		}
		if !found {
			return newNotFoundProblem("target not found", "target is not registered")
		}
		if cur.InvalidAt != nil {
			return nil
		}
		open, err := s.store.openSegments(tx, repo, target)
		if err != nil {
			return err
		}
		commitAt = s.clockNow()
		updated := cur
		updated.TargetHead = head
		observed := laterObservedAt(cur, readAt)
		updated.ObservedAt = &observed
		updated.Updated = commitAt
		if mismatchID != 0 {
			idx := -1
			for i := range open {
				if open[i].ID == mismatchID {
					idx = i
					break
				}
			}
			if idx >= 0 {
				finalBase := head
				if idx > 0 {
					finalBase = open[idx-1].Head
				}
				if err := s.store.updateTarget(tx, updated); err != nil {
					return err
				}
				outcome, err = voidSegmentsTx(ctx, tx, s.store, repo, b, voidRequest{
					Target:        updated,
					FromID:        mismatchID,
					VoidedAt:      commitAt,
					TargetReason:  "branch_changed",
					NextReason:    "superseded",
					ReasonDetail:  "",
					By:            "system",
					FinalNextBase: finalBase,
					Why:           "",
				})
				if err != nil {
					return err
				}
				updated.NextBase = outcome.NextBase
				voided = true
				return nil
			}
		}
		return s.store.updateTarget(tx, updated)
	}, post)
	if err != nil {
		return nil, nil, err
	}
	return changed, result.HookErr, nil
}

func (a *targetActor) finishStaleLandIntents(ctx context.Context) error {
	if a == nil || a.s == nil || a.s.store == nil || a.s.db == nil {
		return nil
	}
	rows, err := listLandActions(a.s, a.s.db, a.repo, a.target)
	if err != nil {
		return err
	}
	hasPending := false
	for _, row := range rows {
		if row.Status == string(actionPending) {
			hasPending = true
			break
		}
	}
	if !hasPending {
		return nil
	}
	writeCtx := context.WithoutCancel(ctx)
	_, err = a.commit(writeCtx, func(tx *gorm.DB, _ *eventBatch) error {
		open, err := a.s.store.openSegments(tx, a.repo, a.target)
		if err != nil {
			return err
		}
		var firstID int64
		firstHead := ""
		if len(open) > 0 && open[0].State == "passed" {
			firstID = open[0].ID
			firstHead = open[0].Head
		}
		rows, err := listLandActions(a.s, tx, a.repo, a.target)
		if err != nil {
			return err
		}
		now := a.s.clockNow()
		for _, row := range rows {
			if row.Status != string(actionPending) {
				continue
			}
			intent, err := decodeActionIntent(row)
			if err != nil {
				raw, marshalErr := json.Marshal(actionResult{Error: "segment ended before landing completed", ErrorKind: "segment-ended"})
				if marshalErr != nil {
					return marshalErr
				}
				if err := finishActionRowTx(a.s, tx, row.ID, string(actionFailed), string(raw), now); err != nil {
					return err
				}
				continue
			}
			if firstID != 0 && landIntentMatches(intent, firstID, firstHead) {
				continue
			}
			var (
				seg   segmentRow
				found bool
			)
			if intent.SegmentID > 0 {
				seg, found, err = a.s.store.segmentByID(tx, intent.SegmentID)
				if err != nil {
					return err
				}
			}
			if found && seg.State == "landed" {
				head := intentLandHead(intent)
				if head == "" {
					head = seg.Head
				}
				raw, err := json.Marshal(actionResult{HeadSHA: head})
				if err != nil {
					return err
				}
				if err := finishActionRowTx(a.s, tx, row.ID, string(actionDone), string(raw), now); err != nil {
					return err
				}
				continue
			}
			raw, err := json.Marshal(actionResult{Error: "segment ended before landing completed", ErrorKind: "segment-ended"})
			if err != nil {
				return err
			}
			if err := finishActionRowTx(a.s, tx, row.ID, string(actionFailed), string(raw), now); err != nil {
				return err
			}
		}
		return nil
	})
	return err
}

var errLocalAncestryUnavailable = errors.New("train: local ancestry unavailable")

func (a *targetActor) compareLandingAncestry(ctx context.Context, gh github.Client, base, head string) (github.CommitRelation, error) {
	if base == head {
		return github.CommitIdentical, nil
	}
	judgeCtx, cancel := context.WithTimeout(ctx, a.s.landingJudgmentTimeoutPeriod())
	defer cancel()
	rel, err := a.localLandingAncestry(judgeCtx, base, head)
	if err == nil {
		return rel, nil
	}
	if ctx.Err() != nil {
		return "", ctx.Err()
	}
	if judgeCtx.Err() != nil {
		return "", fmt.Errorf("%w: %v", errLocalAncestryUnavailable, judgeCtx.Err())
	}
	if gh == nil {
		return "", fmt.Errorf("%w: %v", errLocalAncestryUnavailable, err)
	}
	rel, cmpErr := gh.CompareCommits(judgeCtx, base, head)
	if cmpErr == nil && judgeCtx.Err() == nil {
		return rel, nil
	}
	if ctx.Err() != nil {
		return "", ctx.Err()
	}
	if judgeCtx.Err() != nil {
		return "", fmt.Errorf("%w: %v", errLocalAncestryUnavailable, judgeCtx.Err())
	}
	return "", fmt.Errorf("%w: %v", errLocalAncestryUnavailable, cmpErr)
}

func (a *targetActor) localLandingAncestry(ctx context.Context, base, head string) (github.CommitRelation, error) {
	root := ""
	if a.s != nil {
		root = a.s.repoRoot
	}
	if root == "" {
		return "", errLocalAncestryUnavailable
	}
	g := newGitRepo(root)
	if !g.hasCommit(ctx, base) || !g.hasCommit(ctx, head) {
		return "", errLocalAncestryUnavailable
	}
	ahead, err := g.isAncestor(ctx, base, head)
	if err != nil {
		return "", err
	}
	if ahead {
		return github.CommitAhead, nil
	}
	behind, err := g.isAncestor(ctx, head, base)
	if err != nil {
		return "", err
	}
	if behind {
		return github.CommitBehind, nil
	}
	return github.CommitDiverged, nil
}
