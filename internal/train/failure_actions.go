package train

import (
	"context"
	"encoding/json"
	"errors"
	"sort"
	"strings"

	"gorm.io/gorm"

	"github.com/wangzw/merge-train/internal/problem"
)

const failureActionMaxTextBytes = 1024

type failedRunRequest struct {
	RunID           int64
	PreviousAttempt int
}

func validateRequestedByField(requestedBy string) *problem.Error {
	if strings.TrimSpace(requestedBy) == "" {
		return newInvalidRequestProblem("requested_by is required", nil)
	}
	if len(requestedBy) > failureActionMaxTextBytes {
		return newInvalidRequestProblem("requested_by must be at most 1024 bytes", nil)
	}
	return nil
}

func validateAcceptRequest(in AcceptRequest) *problem.Error {
	if perr := validateRequestedByField(in.RequestedBy); perr != nil {
		return perr
	}
	if strings.TrimSpace(in.Reason) == "" {
		return newInvalidRequestProblem("reason is required", nil)
	}
	if len(in.Reason) > failureActionMaxTextBytes {
		return newInvalidRequestProblem("reason must be at most 1024 bytes", nil)
	}
	return nil
}

func retryableSegmentProblem(segment segmentRow) *problem.Error {
	if segment.State != "failed" || segment.Ended != nil {
		return newInvalidStateProblem("segment is not failed", "only failed segments can be retried", nil)
	}
	return nil
}

func acceptableSegmentProblem(segment segmentRow) *problem.Error {
	if segment.State != "failed" || segment.Ended != nil {
		return newInvalidStateProblem("segment is not failed", "only failed segments can accept a failure", nil)
	}
	return nil
}

func retryTargetProblem(target targetRow, segment segmentRow) *problem.Error {
	if target.InvalidAt != nil {
		return newInvalidStateProblem("target is invalid", "the target is invalid; the segment cannot be retried", nil)
	}
	if target.Paused {
		return newInvalidStateProblem("target is paused", "a paused target cannot retry a segment", nil)
	}
	if failureTargetBroken(target) && segment.Kind != "urgent" {
		return newInvalidStateProblem("target is broken", "a broken target can only retry urgent segments", nil)
	}
	return nil
}

func failureTargetBroken(target targetRow) bool {
	return target.BrokenAt != nil || target.BrokenHead != ""
}

func failedRunsForSegment(s *store, db *gorm.DB, segmentID int64) ([]failedRunRequest, error) {
	failures, err := s.failuresForSegment(db, segmentID)
	if err != nil {
		return nil, err
	}
	runs, err := s.runsForSegment(db, segmentID)
	if err != nil {
		return nil, err
	}
	runByID := make(map[int64]runRow, len(runs))
	for _, run := range runs {
		runByID[run.ID] = run
	}
	attempts := make(map[int64]int)
	for _, failure := range failures {
		if failure.RunID == nil {
			continue
		}
		run, ok := runByID[*failure.RunID]
		if !ok || run.GitHubRunID <= 0 {
			continue
		}
		attempt := run.RunAttempt
		if attempt < 1 {
			attempt = 1
		}
		if attempt > attempts[run.GitHubRunID] {
			attempts[run.GitHubRunID] = attempt
		}
	}
	ids := make([]int64, 0, len(attempts))
	for id := range attempts {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	result := make([]failedRunRequest, 0, len(ids))
	for _, id := range ids {
		result = append(result, failedRunRequest{RunID: id, PreviousAttempt: attempts[id]})
	}
	return result, nil
}

func latestSegmentDemand(s *store, db *gorm.DB, segmentID int64) map[string]int {
	runs, err := s.runsForSegment(db, segmentID)
	if err != nil {
		return nil
	}
	for i := len(runs) - 1; i >= 0; i-- {
		raw := strings.TrimSpace(runs[i].DemandJSON)
		if raw == "" || raw == "{}" || raw == "null" {
			continue
		}
		var parsed map[string]int
		if err := json.Unmarshal([]byte(raw), &parsed); err != nil {
			continue
		}
		cleaned := make(map[string]int, len(parsed))
		for pool, demand := range parsed {
			if pool != "" && demand > 0 {
				cleaned[pool] = demand
			}
		}
		if len(cleaned) > 0 {
			return cleaned
		}
	}
	return nil
}

func failureActionProblem(s *Service, action string, err error) *problem.Error {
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
	return newStoreProblem(s, action, err)
}

func failureActionActorProblem(s *Service, err error) *problem.Error {
	if errors.Is(err, errActorStopped) {
		return newInternalProblem(s, err)
	}
	return newStoreProblem(s, "resolving target actor", err)
}

func registerRerunFailedJobsHandler(s *Service, act *actionExecutor) {
	if s == nil || act == nil {
		return
	}
	act.Register(actionKindRerunFailedJobs, rerunFailedJobsHandler(s, act))
}

func rerunFailedJobsHandler(s *Service, _ *actionExecutor) actionHandler {
	return func(ctx context.Context, _ *gorm.DB, row actionRow) (actionResult, actionOutcome, error) {
		if ctx == nil {
			ctx = context.Background()
		}
		if s == nil {
			return actionResult{Error: "train: service is nil", ErrorKind: "invalid-request"}, actionFailed, nil
		}
		intent, err := decodeActionIntent(row)
		if err != nil {
			return actionResult{Error: err.Error(), ErrorKind: "invalid-request"}, actionFailed, nil
		}
		if intent.RunID <= 0 {
			return actionResult{Error: "rerun_failed_jobs intent is missing run_id", ErrorKind: "invalid-request"}, actionFailed, nil
		}
		target := actionTarget(row, intent)
		if target == "" {
			target = s.cfg.DefaultTarget
		}
		active, activeErr := checkActionSegmentActive(s, intent.SegmentID, target, "")
		if activeErr != nil {
			return actionResult{Error: activeErr.Error(), ErrorKind: "github-error"}, actionPending, activeErr
		}
		if !active {
			return actionResult{}, actionDone, nil
		}
		gh := s.githubFor(target)
		if gh == nil {
			err := errors.New("GitHub client is not configured")
			return actionResult{Error: err.Error(), ErrorKind: "github-error"}, actionPending, err
		}
		rerun, err := gh.RerunFailedJobs(ctx, intent.RunID)
		if err != nil {
			return actionResult{}, "", err
		}
		runID := rerun.RunID
		if runID <= 0 {
			runID = intent.RunID
		}
		return actionResult{RunID: runID}, actionDone, nil
	}
}
