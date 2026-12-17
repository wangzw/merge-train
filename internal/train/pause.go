package train

import (
	"context"
	"errors"
	"strings"
	"time"

	"gorm.io/gorm"

	"github.com/wangzw/merge-train/internal/problem"
)

const pauseReasonMaxBytes = 1024

// Pause records a manual pause for an existing target; repeating while paused
// returns the existing state, since and reason without another event. Disallowed
// targets or invalid fields yield invalid-request, unregistered or invalid targets not-found.
func (s *Service) Pause(ctx context.Context, in PauseRequest) (PauseResponse, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if perr := validatePauseFields(in.RequestedBy, in.Reason); perr != nil {
		return PauseResponse{}, perr
	}
	actor, perr := s.actorFor(ctx, in.Target, targetExistingOnly)
	if perr != nil {
		return PauseResponse{}, perr
	}

	var response PauseResponse
	_, err := actor.commit(ctx, func(tx *gorm.DB, b *eventBatch) error {
		row, found, err := s.store.targetByKey(tx, actor.repo, actor.target)
		if err != nil {
			return err
		}
		if !found || row.InvalidAt != nil {
			return newNotFoundProblem("target not found", "target is not registered or is invalid")
		}
		if row.Paused {
			unknownSeg, _, err := findUnknownLandingSegment(s, tx, actor.repo, actor.target)
			if err != nil {
				return err
			}
			response = PauseResponse{State: "paused", Since: pauseSinceOf(row), Reason: row.PausedReason}
			if unknownSeg != nil {
				response.LandingSegmentID = unknownSeg.ID
			}
			return nil
		}
		now := s.clock.Now().UTC()
		row.Paused = true
		row.PausedSince = &now
		row.PausedReason = in.Reason
		row.Updated = now
		if err := s.store.updateTarget(tx, row); err != nil {
			return err
		}
		b.Add(EventDraft{
			Type: "target_paused",
			At:   now,
			Payload: TargetPausedPayload{
				Target:        actor.target,
				SchemaVersion: storeEventSchemaVersion,
				Since:         now,
				Reason:        in.Reason,
				RequestedBy:   in.RequestedBy,
			},
		})
		unknownSeg, _, err := findUnknownLandingSegment(s, tx, actor.repo, actor.target)
		if err != nil {
			return err
		}
		response = PauseResponse{State: "paused", Since: now, Reason: in.Reason}
		if unknownSeg != nil {
			response.LandingSegmentID = unknownSeg.ID
		}
		return nil
	})
	if err != nil {
		return PauseResponse{}, pauseOperationProblem(s, err)
	}
	return response, nil
}

// Resume clears the manual pause for an existing target and appends
// target_resumed. It returns invalid-state when not paused and reports broken
// while breakage remains; disallowed targets and invalid fields yield
// invalid-request, unregistered or invalid targets not-found.
func (s *Service) Resume(ctx context.Context, in ResumeRequest) (ResumeResponse, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if perr := validatePauseFields(in.RequestedBy, in.Reason); perr != nil {
		return ResumeResponse{}, perr
	}
	actor, perr := s.actorFor(ctx, in.Target, targetExistingOnly)
	if perr != nil {
		return ResumeResponse{}, perr
	}

	var response ResumeResponse
	_, err := actor.commit(ctx, func(tx *gorm.DB, b *eventBatch) error {
		row, found, err := s.store.targetByKey(tx, actor.repo, actor.target)
		if err != nil {
			return err
		}
		if !found || row.InvalidAt != nil {
			return newNotFoundProblem("target not found", "target is not registered or is invalid")
		}
		if !row.Paused {
			return newInvalidStateProblem("target is not paused", "target is not paused", nil)
		}
		now := s.clock.Now().UTC()
		pausedSince := pauseSinceOf(row)
		row.Paused = false
		row.PausedSince = nil
		row.PausedReason = ""
		row.Updated = now
		if err := s.store.updateTarget(tx, row); err != nil {
			return err
		}
		b.Add(EventDraft{
			Type: "target_resumed",
			At:   now,
			Payload: TargetResumedPayload{
				Target:        actor.target,
				SchemaVersion: storeEventSchemaVersion,
				Since:         pausedSince,
				Reason:        in.Reason,
				RequestedBy:   in.RequestedBy,
			},
		})
		response = ResumeResponse{State: "running"}
		if pauseTargetIsBroken(row) {
			response.State = "broken"
		}
		return nil
	})
	if err != nil {
		return ResumeResponse{}, pauseOperationProblem(s, err)
	}
	return response, nil
}

func validatePauseFields(requestedBy, reason string) *problem.Error {
	if strings.TrimSpace(requestedBy) == "" {
		return newInvalidRequestProblem("requested_by is required", nil)
	}
	if len(reason) > pauseReasonMaxBytes {
		return newInvalidRequestProblem("reason must not exceed 1024 bytes", nil)
	}
	return nil
}

func pauseSinceOf(row targetRow) time.Time {
	if row.PausedSince == nil {
		return time.Time{}
	}
	return row.PausedSince.UTC()
}

func pauseTargetIsBroken(row targetRow) bool {
	return row.BrokenAt != nil || row.BrokenHead != ""
}

func pauseOperationProblem(s *Service, err error) *problem.Error {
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
	return newStoreProblem(s, "updating target pause state", err)
}
