package train

import (
	"context"
	"errors"
	"time"

	"gorm.io/gorm"
)

// Retry moves a failed segment back to checking, appends one
// segment_retry_requested event and queues pending rerun_failed_jobs actions
// for each failed workflow run. It returns invalid-request for malformed input,
// not-found when the segment or target is missing, and invalid-state when the
// segment is not failed, the target is paused, a normal segment runs under a
// broken target, or the failure has no workflow run to retry.
func (s *Service) Retry(ctx context.Context, in RetryRequest) (RetryResponse, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if perr := validateRequestedByField(in.RequestedBy); perr != nil {
		return RetryResponse{}, perr
	}
	if s == nil || s.store == nil || s.db == nil {
		return RetryResponse{}, newInternalProblem(s, errors.New("train: database is not configured"))
	}
	repo := s.repoKey()
	segment, found, err := s.store.segmentByID(s.db, in.ID)
	if err != nil {
		return RetryResponse{}, newStoreProblem(s, "loading segment", err)
	}
	if !found || segment.Repo != repo {
		return RetryResponse{}, newNotFoundProblem("segment not found", "")
	}
	if perr := retryableSegmentProblem(segment); perr != nil {
		return RetryResponse{}, perr
	}
	actor, err := s.ensureActor(segment.Target)
	if err != nil {
		return RetryResponse{}, failureActionActorProblem(s, err)
	}
	act := s.failureActionExecutor()
	arb := s.failureArbiter()
	var now time.Time
	var actionIDs []int64
	var pools map[string]int
	var targetName string
	var segmentKind string
	var acceptedAt time.Time
	applied := false
	result, err := actor.commitWithHooks(ctx, func(tx *gorm.DB, b *eventBatch) error {
		now = s.clockNow()
		cur, ok, err := s.store.segmentByID(tx, in.ID)
		if err != nil {
			return err
		}
		if !ok || cur.Repo != repo {
			return newNotFoundProblem("segment not found", "")
		}
		if perr := retryableSegmentProblem(cur); perr != nil {
			return perr
		}
		target, ok, err := s.store.targetByKey(tx, repo, cur.Target)
		if err != nil {
			return err
		}
		if !ok {
			return newNotFoundProblem("target not found", "target is not registered")
		}
		if perr := retryTargetProblem(target, cur); perr != nil {
			return perr
		}
		runs, err := failedRunsForSegment(s.store, tx, cur.ID)
		if err != nil {
			return err
		}
		if len(runs) == 0 {
			return newInvalidStateProblem("no workflow runs to retry", "the failure has no associated workflow run to retry", nil)
		}
		pools = latestSegmentDemand(s.store, tx, cur.ID)
		cur.State = "checking"
		cur.FailedAt = nil
		cur.CheckWaitCount = 0
		cur.CheckWaitNames = ""
		if err := s.store.updateSegment(tx, cur); err != nil {
			return err
		}
		runIDs := make([]int64, 0, len(runs))
		ids := make([]int64, 0, len(runs))
		for _, run := range runs {
			runIDs = append(runIDs, run.RunID)
			id, err := enqueueActionIntent(ctx, s, act, tx, repo, actionIntent{
				Kind:            actionKindRerunFailedJobs,
				Target:          target.Target,
				SegmentID:       cur.ID,
				RunID:           run.RunID,
				PreviousAttempt: run.PreviousAttempt,
			}, now)
			if err != nil {
				return err
			}
			ids = append(ids, id)
		}
		b.Add(EventDraft{
			Type: "segment_retry_requested",
			At:   now,
			Payload: SegmentRetryRequestedPayload{
				Target:        target.Target,
				SchemaVersion: storeEventSchemaVersion,
				SegmentID:     cur.ID,
				RequestedBy:   in.RequestedBy,
				RunIDs:        runIDs,
			},
		})
		actionIDs = ids
		targetName = target.Target
		segmentKind = cur.Kind
		acceptedAt = cur.AcceptedAt
		applied = true
		return nil
	}, func(hookCtx context.Context, _ commitResult) error {
		if !applied {
			return nil
		}
		if arb != nil {
			arb.RestoreReservation(targetName, int(in.ID), segmentKind, acceptedAt, pools, now)
		}
		_ = s.runVoidHooks(hookCtx, targetName, voidOutcome{ActionIDs: actionIDs})
		if act != nil && s.pendingActionHook == nil {
			act.Kick()
		}
		return nil
	})
	if err != nil {
		return RetryResponse{}, failureActionProblem(s, "retrying segment", err)
	}
	return RetryResponse{State: "checking", Cursor: result.Cursor}, nil
}

// Accept marks a failed segment as passed without rerunning checks, records
// the accepted failure and reason, and appends segment_passed. It returns
// invalid-request for malformed input, not-found when the segment or target is
// missing, and invalid-state when the segment is not failed.
func (s *Service) Accept(ctx context.Context, in AcceptRequest) (AcceptResponse, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if perr := validateAcceptRequest(in); perr != nil {
		return AcceptResponse{}, perr
	}
	if s == nil || s.store == nil || s.db == nil {
		return AcceptResponse{}, newInternalProblem(s, errors.New("train: database is not configured"))
	}
	repo := s.repoKey()
	segment, found, err := s.store.segmentByID(s.db, in.ID)
	if err != nil {
		return AcceptResponse{}, newStoreProblem(s, "loading segment", err)
	}
	if !found || segment.Repo != repo {
		return AcceptResponse{}, newNotFoundProblem("segment not found", "")
	}
	if perr := acceptableSegmentProblem(segment); perr != nil {
		return AcceptResponse{}, perr
	}
	actor, err := s.ensureActor(segment.Target)
	if err != nil {
		return AcceptResponse{}, failureActionActorProblem(s, err)
	}
	now := s.clock.Now().UTC()
	result, err := actor.commit(ctx, func(tx *gorm.DB, b *eventBatch) error {
		cur, ok, err := s.store.segmentByID(tx, in.ID)
		if err != nil {
			return err
		}
		if !ok || cur.Repo != repo {
			return newNotFoundProblem("segment not found", "")
		}
		if perr := acceptableSegmentProblem(cur); perr != nil {
			return perr
		}
		target, ok, err := s.store.targetByKey(tx, repo, cur.Target)
		if err != nil {
			return err
		}
		if !ok {
			return newNotFoundProblem("target not found", "target is not registered")
		}
		runs, err := failedRunsForSegment(s.store, tx, cur.ID)
		if err != nil {
			return err
		}
		runIDs := make([]int64, 0, len(runs))
		for _, run := range runs {
			runIDs = append(runIDs, run.RunID)
		}
		cur.State = "passed"
		cur.AcceptedFailure = true
		cur.AcceptReason = in.Reason
		cur.FailedAt = nil
		if err := s.store.updateSegment(tx, cur); err != nil {
			return err
		}
		b.Add(EventDraft{
			Type: "segment_passed",
			At:   now,
			Payload: SegmentPassedPayload{
				Target:          target.Target,
				SchemaVersion:   storeEventSchemaVersion,
				SegmentID:       cur.ID,
				RunIDs:          runIDs,
				AcceptedFailure: true,
				Reason:          in.Reason,
			},
		})
		return nil
	})
	if err != nil {
		return AcceptResponse{}, failureActionProblem(s, "accepting failed segment", err)
	}
	return AcceptResponse{State: "passed", Cursor: result.Cursor}, nil
}
