package train

import (
	"context"
	"errors"
	"time"

	"gorm.io/gorm"

	"github.com/wangzw/merge-train/internal/problem"
)

func stageFailureTimeout(ctx context.Context, s *Service, _ *arbiter, _ *actionExecutor, a *targetActor, st *tickState, now time.Time, timeout time.Duration) ([]int64, error) {
	voided := make([]int64, 0)
	if ctx == nil {
		ctx = context.Background()
	}
	if s == nil || s.store == nil || s.db == nil {
		return voided, nil
	}
	if err := ctxErr(ctx); err != nil {
		return voided, err
	}
	if timeout <= 0 {
		return voided, nil
	}
	targetName := checkStageTarget(a, st)
	if targetName == "" {
		return voided, nil
	}
	actor, err := checkStageActor(s, a, targetName)
	if err != nil {
		return voided, err
	}
	now = now.UTC()
	repo := checkStageRepo(s, actor)
	var outcome voidOutcome
	applied := false
	post := func(hookCtx context.Context, _ commitResult) error {
		if !applied {
			return nil
		}
		return s.runVoidHooks(hookCtx, targetName, outcome)
	}
	result, err := actor.commitWithHooks(ctx, func(tx *gorm.DB, b *eventBatch) error {
		txNow := s.clockNow().UTC()
		target, found, err := s.store.targetByKey(tx, repo, targetName)
		if err != nil {
			return err
		}
		if !found || target.InvalidAt != nil {
			return nil
		}
		open, err := s.store.openSegments(tx, repo, targetName)
		if err != nil {
			return err
		}
		var due *segmentRow
		for i := range open {
			seg := &open[i]
			if seg.State != "failed" || seg.Ended != nil || seg.FailedAt == nil {
				continue
			}
			if now.Sub(seg.FailedAt.UTC()) >= timeout {
				due = seg
				break
			}
		}
		if due == nil {
			return nil
		}
		finalNextBase, ok := cancelPreviousOpenHead(target, open, due.ID)
		if !ok {
			return nil
		}
		outcome, err = voidSegmentsTx(ctx, tx, s.store, repo, b, voidRequest{
			Target:        target,
			FromID:        due.ID,
			VoidedAt:      txNow,
			TargetReason:  "timeout",
			NextReason:    "timeout",
			ReasonDetail:  "",
			By:            "system",
			FinalNextBase: finalNextBase,
			Why:           "",
		})
		if err != nil {
			return err
		}
		applied = true
		return nil
	}, post)
	if err != nil {
		return voided, failureTimeoutProblem(s, err)
	}
	if applied {
		voided = append(voided, outcome.VoidedSegments...)
	}
	if result.HookErr != nil {
		return voided, result.HookErr
	}
	return voided, nil
}

func failureTimeoutProblem(s *Service, err error) *problem.Error {
	var perr *problem.Error
	if errors.As(err, &perr) && perr != nil {
		return perr
	}
	if isContextError(err) {
		return contextProblem(s, err)
	}
	if errors.Is(err, errActorStopped) {
		return newInternalProblem(s, err)
	}
	return newStoreProblem(s, "voiding timed out segment", err)
}
