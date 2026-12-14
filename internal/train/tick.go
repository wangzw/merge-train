package train

import (
	"context"
	"errors"
	"fmt"
	"math"
	"net/http"
	"time"

	"gorm.io/gorm"

	"github.com/wangzw/merge-train/internal/metrics"
)

const tickDurationMetricName = "merge_train_tick_duration_seconds"

func (a *targetActor) tick(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if a.s == nil || a.s.store == nil || a.s.db == nil {
		return errors.New("train: database is not configured")
	}
	now := a.s.clock.Now().UTC()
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

	head, err := gh.BranchHead(ctx, a.target)
	if err != nil {
		if isGitHubNotFound(err) {
			return a.tickTargetMissing(ctx, now)
		}
		if isContextError(err) {
			return err
		}
		return problemFromGitHub(err, "target branch not found", "")
	}

	if !targetHasBaseline(row) {
		return a.tickTargetInitialize(ctx, head, now)
	}
	if head != row.LastLandedHead {
		landing, err := a.landingExpected(head)
		if err != nil {
			return err
		}
		if !landing {
			return a.tickTargetExternal(ctx, head, now)
		}
	}

	open, err := a.s.store.openSegments(a.s.db, a.repo, a.target)
	if err != nil {
		return err
	}
	var mismatchID int64
	for _, seg := range open {
		branchHead, err := gh.BranchHead(ctx, seg.Branch)
		if err != nil {
			if isGitHubNotFound(err) {
				mismatchID = seg.ID
				break
			}
			if isContextError(err) {
				return err
			}
			return problemFromGitHub(err, "segment branch not found", "")
		}
		if branchHead != seg.Head {
			mismatchID = seg.ID
			break
		}
	}
	return a.tickTargetBranches(ctx, head, mismatchID, now)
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

func (a *targetActor) extendTick(ctx context.Context, now time.Time) error {
	if a.s == nil || a.s.tickExtension == nil {
		return nil
	}
	st, err := a.committedTickState(now)
	if err != nil {
		return err
	}
	return a.s.tickExtension.ExtendTick(ctx, a, st)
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
		updated.ObservedAt = &now
		updated.Updated = now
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

func (a *targetActor) tickTargetMissing(ctx context.Context, now time.Time) error {
	var outcome voidOutcome
	var updatedTarget targetRow
	applied := false
	post := func(hookCtx context.Context, _ commitResult) error {
		a.s.retireActor(a)
		a.closeWatchersGraceful()
		if !applied {
			return nil
		}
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
		cur, found, err := a.s.store.targetByKey(tx, a.repo, a.target)
		if err != nil {
			return err
		}
		if !found {
			return newNotFoundProblem("target not found", "target is not registered")
		}
		if cur.InvalidAt != nil {
			return nil
		}
		lastHead := cur.TargetHead
		updated := cur
		updated.InvalidAt = &now
		updated.Updated = now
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
			VoidedAt:      now,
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
			At:   now,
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

func (a *targetActor) tickTargetExternal(ctx context.Context, head string, now time.Time) error {
	var outcome voidOutcome
	applied := false
	post := func(hookCtx context.Context, _ commitResult) error {
		if !applied {
			return nil
		}
		return a.s.runVoidHooks(hookCtx, a.target, outcome)
	}
	result, err := a.commitWithHooks(ctx, func(tx *gorm.DB, b *eventBatch) error {
		cur, found, err := a.s.store.targetByKey(tx, a.repo, a.target)
		if err != nil {
			return err
		}
		if !found {
			return newNotFoundProblem("target not found", "target is not registered")
		}
		if cur.InvalidAt != nil {
			return nil
		}
		previous := cur.TargetHead
		if previous == "" {
			previous = cur.LastLandedHead
		}
		updated := cur
		updated.TargetHead = head
		updated.LastLandedHead = head
		updated.NextBase = head
		updated.ObservedAt = &now
		updated.Updated = now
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
			VoidedAt:      now,
			TargetReason:  "target_changed",
			NextReason:    "target_changed",
			ReasonDetail:  "",
			By:            "system",
			FinalNextBase: head,
			Why:           "",
		})
		if err != nil {
			return err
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
		applied = true
		return nil
	}, post)
	if err != nil {
		return err
	}
	if !applied {
		return nil
	}
	extErr := a.extendTick(ctx, now)
	return errors.Join(result.HookErr, extErr)
}

func (a *targetActor) tickTargetBranches(ctx context.Context, head string, mismatchID int64, now time.Time) error {
	var outcome voidOutcome
	voided := false
	applied := false
	post := func(hookCtx context.Context, _ commitResult) error {
		if !applied || !voided {
			return nil
		}
		return a.s.runVoidHooks(hookCtx, a.target, outcome)
	}
	result, err := a.commitWithHooks(ctx, func(tx *gorm.DB, b *eventBatch) error {
		cur, found, err := a.s.store.targetByKey(tx, a.repo, a.target)
		if err != nil {
			return err
		}
		if !found {
			return newNotFoundProblem("target not found", "target is not registered")
		}
		if cur.InvalidAt != nil {
			return nil
		}
		open, err := a.s.store.openSegments(tx, a.repo, a.target)
		if err != nil {
			return err
		}
		updated := cur
		updated.TargetHead = head
		updated.ObservedAt = &now
		updated.Updated = now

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
				if err := a.s.store.updateTarget(tx, updated); err != nil {
					return err
				}
				outcome, err = voidSegmentsTx(ctx, tx, a.s.store, a.repo, b, voidRequest{
					Target:        updated,
					FromID:        mismatchID,
					VoidedAt:      now,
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
				applied = true
				return nil
			}
		}

		if err := a.s.store.updateTarget(tx, updated); err != nil {
			return err
		}
		applied = true
		return nil
	}, post)
	if err != nil {
		return err
	}
	if !applied {
		return nil
	}
	extErr := a.extendTick(ctx, now)
	return errors.Join(result.HookErr, extErr)
}
