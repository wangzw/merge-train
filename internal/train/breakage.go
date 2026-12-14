package train

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"gorm.io/gorm"

	"github.com/wangzw/merge-train/internal/github"
)

func failedCheckInputs(failures []failedCheck) []failedCheckInput {
	inputs := make([]failedCheckInput, 0, len(failures))
	for _, failure := range failures {
		inputs = append(inputs, failedCheckInput{
			GitHubRunID:   failure.WorkflowRunID,
			Source:        failure.Source,
			CheckName:     failure.CheckName,
			AppID:         failure.AppID,
			CommitContext: failure.CommitContext,
			Conclusion:    failure.Conclusion,
			State:         failure.State,
			JobName:       failure.JobName,
			JobID:         failure.JobID,
			LogURL:        failure.URL,
			TargetURL:     failure.TargetURL,
		})
	}
	return inputs
}

func stageBreakage(ctx context.Context, s *Service, a *targetActor, now time.Time) error {
	if s == nil || s.store == nil || s.db == nil || a == nil {
		return nil
	}
	if err := ctxErr(ctx); err != nil {
		return err
	}
	repo := a.repo
	if repo == "" {
		repo = s.repoKey()
	}
	target, found, err := s.store.targetByKey(s.db, repo, a.target)
	if err != nil {
		return err
	}
	if !found || target.InvalidAt != nil {
		return nil
	}
	head := target.TargetHead
	if head == "" {
		return nil
	}
	client := s.githubFor(a.target)
	if client == nil {
		return nil
	}
	required, err := client.RequiredChecks(ctx, a.target)
	if err != nil {
		return handleTargetCheckError(ctx, s, a, err)
	}
	evaluation, err := evaluateTargetChecks(ctx, client, required, head)
	if err != nil {
		return handleTargetCheckError(ctx, s, a, err)
	}
	if evaluation.State == checkStateChecking {
		return nil
	}
	if evaluation.State == checkStateFailed {
		return applyBreakageFailure(ctx, s, a, repo, head, client, evaluation, now)
	}
	if evaluation.State == checkStatePassed {
		return applyBreakagePassed(ctx, s, a, repo, head, now)
	}
	return nil
}

func handleTargetCheckError(ctx context.Context, s *Service, a *targetActor, err error) error {
	if ctxErr(ctx) != nil {
		return err
	}
	var ghErr *github.Error
	if errors.As(err, &ghErr) && ghErr != nil {
		if s.logger != nil {
			s.logger.Warn("train target checks failed; retrying next tick", "target", a.target, "error", err)
		}
		return nil
	}
	return err
}

func applyBreakageFailure(ctx context.Context, s *Service, a *targetActor, repo, head string, client github.Client, evaluation checkEvaluation, now time.Time) error {
	failing, err := buildTargetFailure(ctx, client, failedCheckInputs(evaluation.Failures))
	if err != nil {
		return err
	}
	if failing == nil {
		failing = []FailureCheck{}
	}
	detail, err := json.Marshal(failing)
	if err != nil {
		return err
	}
	_, err = a.commit(ctx, func(tx *gorm.DB, b *eventBatch) error {
		target, found, err := s.store.targetByKey(tx, repo, a.target)
		if err != nil {
			return err
		}
		if !found || target.InvalidAt != nil || target.TargetHead != head {
			return nil
		}
		updated := target
		updated.BrokenDetail = string(detail)
		updated.Updated = now
		if target.BrokenAt == nil {
			since := now
			updated.BrokenAt = &since
			updated.BrokenHead = head
			updated.FixSegmentID = nil
			if b != nil {
				b.Add(EventDraft{
					Type: "target_breakage_opened",
					At:   now,
					Payload: TargetBreakageOpenedPayload{
						Target:        a.target,
						SchemaVersion: storeEventSchemaVersion,
						Since:         since,
						Failing:       failing,
						LastPassed:    updated.BrokenLastPassed,
					},
				})
			}
		}
		return s.store.updateTarget(tx, updated)
	})
	return err
}

func applyBreakagePassed(ctx context.Context, s *Service, a *targetActor, repo, head string, now time.Time) error {
	_, err := a.commit(ctx, func(tx *gorm.DB, b *eventBatch) error {
		target, found, err := s.store.targetByKey(tx, repo, a.target)
		if err != nil {
			return err
		}
		if !found || target.InvalidAt != nil || target.TargetHead != head {
			return nil
		}
		if target.BrokenAt != nil {
			if head == target.BrokenHead {
				if target.BrokenLastPassed == head {
					return nil
				}
				updated := target
				updated.BrokenLastPassed = head
				updated.Updated = now
				return s.store.updateTarget(tx, updated)
			}
			since := target.BrokenAt.UTC()
			var fixedBy int64
			if target.FixSegmentID != nil {
				fixedBy = *target.FixSegmentID
			}
			updated := target
			updated.BrokenAt = nil
			updated.BrokenHead = ""
			updated.BrokenDetail = ""
			updated.FixSegmentID = nil
			updated.BrokenLastPassed = head
			updated.Updated = now
			if err := s.store.updateTarget(tx, updated); err != nil {
				return err
			}
			if b != nil {
				b.Add(EventDraft{
					Type: "target_breakage_closed",
					At:   now,
					Payload: TargetBreakageClosedPayload{
						Target:        a.target,
						SchemaVersion: storeEventSchemaVersion,
						Since:         since,
						ClosedAt:      now,
						FixedBy: FixedBy{
							SegmentID: fixedBy,
							Head:      head,
						},
					},
				})
			}
			return nil
		}
		if target.BrokenLastPassed == head {
			return nil
		}
		updated := target
		updated.BrokenLastPassed = head
		updated.Updated = now
		return s.store.updateTarget(tx, updated)
	})
	return err
}
