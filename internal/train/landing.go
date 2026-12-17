package train

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"gorm.io/gorm"

	"github.com/wangzw/merge-train/internal/github"
)

const (
	defaultLandingPushTimeout     = 30 * time.Second
	defaultLandingJudgmentTimeout = 15 * time.Second
	defaultLandingUnknownWait     = 45 * time.Second
)

func (s *Service) landingPushTimeoutPeriod() time.Duration {
	if s != nil && s.pushTimeout > 0 {
		return s.pushTimeout
	}
	return defaultLandingPushTimeout
}

func (s *Service) landingJudgmentTimeoutPeriod() time.Duration {
	if s != nil && s.judgmentTimeout > 0 {
		return s.judgmentTimeout
	}
	return defaultLandingJudgmentTimeout
}

func (s *Service) landingUnknownWaitPeriod() time.Duration {
	if s != nil && s.landingWait > 0 {
		return s.landingWait
	}
	return defaultLandingUnknownWait
}

func stageLandAndBreakage(ctx context.Context, s *Service, arb *arbiter, act *actionExecutor, repoRoot string, a *targetActor, st *tickState) error {
	if s == nil || a == nil || st == nil {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	landErr := stageLanding(ctx, s, arb, act, a, st)
	if err := ctxErr(ctx); err != nil {
		return joinStageErrors(landErr, err)
	}
	breakErr := stageBreakage(ctx, s, a)
	return joinStageErrors(landErr, breakErr)
}

func joinStageErrors(first, second error) error {
	switch {
	case first != nil && second != nil:
		return errors.Join(first, second)
	case first != nil:
		return first
	default:
		return second
	}
}

func stageLanding(ctx context.Context, s *Service, arb *arbiter, act *actionExecutor, a *targetActor, st *tickState) error {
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
	if !found || target.InvalidAt != nil || target.Paused {
		return nil
	}
	open, err := s.store.openSegments(s.db, repo, a.target)
	if err != nil {
		return err
	}
	if len(open) == 0 {
		return nil
	}
	seg := open[0]
	if seg.State != "passed" {
		return nil
	}
	if st != nil && st.hasBranchChanged(seg.ID) {
		return nil
	}
	blocked, err := earlierUnlandedBlocking(s, s.db, repo, a.target, seg.ID)
	if err != nil {
		return err
	}
	if blocked {
		return nil
	}
	head := target.TargetHead
	if head == "" {
		head = target.LastLandedHead
	}
	if head != seg.Base {
		return nil
	}
	conflicted, err := hasConflictLandFailure(s, s.db, repo, a.target, seg.ID, seg.Head)
	if err != nil {
		return err
	}
	if conflicted {
		return nil
	}
	attemptStart := s.clockNow()
	attempt, err := ensureLandIntent(ctx, s, act, a, repo, a.target, seg, attemptStart)
	if err != nil {
		return err
	}
	client := s.githubFor(a.target)
	if client == nil {
		return errors.New("train: GitHub client is not configured")
	}
	pushCtx, cancel := context.WithTimeout(ctx, s.landingPushTimeoutPeriod())
	updateErr := client.UpdateRef(pushCtx, a.target, seg.Head)
	cancel()
	if updateErr == nil {
		writeCtx := context.WithoutCancel(ctx)
		if completeErr := completeLanding(writeCtx, s, act, a, repo, seg); completeErr != nil {
			return completeErr
		}
		if arb != nil {
			arb.Release(a.target, int(seg.ID))
		}
		if act != nil {
			act.Kick()
		}
		return nil
	}
	return handleLandingError(ctx, s, a, act, attempt, seg, updateErr)
}

func earlierUnlandedBlocking(s *Service, db *gorm.DB, repo, target string, id int64) (bool, error) {
	var count int64
	err := s.store.handle(db).Table("segments").
		Where("repo = ? AND target = ? AND id < ? AND state NOT IN ?", repo, target, id, []string{"landed", "voided"}).
		Count(&count).Error
	if err != nil {
		return false, err
	}
	return count > 0, nil
}

type landAttempt struct {
	ActionID       int64
	PriorUnknown   bool
	PriorUnknownAt time.Time
	PriorResult    actionResult
}

func ensureLandIntent(ctx context.Context, s *Service, act *actionExecutor, a *targetActor, repo, target string, seg segmentRow, attemptStart time.Time) (landAttempt, error) {
	attempt := landAttempt{}
	start := utcTime(attemptStart)
	write := func(tx *gorm.DB) error {
		existing, err := findPendingLandAction(s, tx, repo, target, seg.ID, seg.Head)
		if err != nil {
			return err
		}
		if existing != nil {
			prior := storedActionResult(existing.Result)
			unknownAt := landResultUnknownAt(*existing)
			prior.UnknownAt = &unknownAt
			attempt.ActionID = existing.ID
			attempt.PriorUnknown = true
			attempt.PriorUnknownAt = unknownAt
			attempt.PriorResult = prior
			updated := prior
			updated.UnknownAt = &start
			return writePendingActionResultTx(s, tx, existing.ID, updated)
		}
		id, err := enqueueActionIntent(ctx, s, act, tx, repo, actionIntent{
			Kind:      actionKindLand,
			Target:    target,
			SegmentID: seg.ID,
			Branch:    seg.Branch,
			Base:      seg.Base,
			Head:      seg.Head,
			SHA:       seg.Head,
		}, start)
		if err != nil {
			return err
		}
		attempt.ActionID = id
		return writePendingActionResultTx(s, tx, id, actionResult{UnknownAt: &start})
	}
	if a != nil {
		if _, err := a.commit(ctx, func(tx *gorm.DB, _ *eventBatch) error { return write(tx) }); err != nil {
			return landAttempt{}, err
		}
	} else if err := s.db.Transaction(write); err != nil {
		return landAttempt{}, err
	}
	return attempt, nil
}

func landResultUnknownAt(row actionRow) time.Time {
	result := storedActionResult(row.Result)
	if result.UnknownAt != nil && !result.UnknownAt.IsZero() {
		return utcTime(*result.UnknownAt)
	}
	return utcTime(row.Created)
}

func writePendingActionResultTx(s *Service, tx *gorm.DB, actionID int64, result actionResult) error {
	if actionID <= 0 {
		return nil
	}
	raw, err := json.Marshal(result)
	if err != nil {
		return err
	}
	return s.store.handle(tx).Table("actions").
		Where("id = ? AND status = ?", actionID, string(actionPending)).
		Update("result", string(raw)).Error
}

func (s *Service) runLandedHook(ctx context.Context, target string, segmentID int64) error {
	if s == nil {
		return nil
	}
	type landedHook interface {
		SegmentLanded(ctx context.Context, target string, segmentID int64) error
	}
	if hook, ok := s.voidSegmentHook.(landedHook); ok {
		return hook.SegmentLanded(ctx, target, segmentID)
	}
	if hook, ok := s.pendingActionHook.(landedHook); ok {
		return hook.SegmentLanded(ctx, target, segmentID)
	}
	if hook, ok := s.targetMissingHook.(landedHook); ok {
		return hook.SegmentLanded(ctx, target, segmentID)
	}
	if s.arb != nil {
		s.arb.Release(target, int(segmentID))
	}
	if s.act != nil {
		s.act.Kick()
	}
	return nil
}

func enqueueActionIntent(ctx context.Context, s *Service, act *actionExecutor, tx *gorm.DB, repo string, intent actionIntent, created time.Time) (int64, error) {
	if act != nil {
		return act.enqueueAction(ctx, tx, repo, intent, created)
	}
	raw, err := json.Marshal(intent)
	if err != nil {
		return 0, fmt.Errorf("encode %s intent: %w", intent.Kind, err)
	}
	return s.store.insertAction(tx, actionRow{
		Repo:    repo,
		Target:  intent.Target,
		Kind:    intent.Kind,
		Intent:  string(raw),
		Status:  string(actionPending),
		Created: utcTime(created),
	})
}

func listLandActions(s *Service, db *gorm.DB, repo, target string) ([]actionRow, error) {
	var rows []actionRow
	err := s.store.handle(db).Table("actions").
		Where("repo = ? AND target = ? AND kind = ?", repo, target, actionKindLand).
		Order("id ASC").
		Find(&rows).Error
	if err != nil {
		return nil, err
	}
	return rows, nil
}

func findPendingLandAction(s *Service, db *gorm.DB, repo, target string, segmentID int64, head string) (*actionRow, error) {
	rows, err := listLandActions(s, db, repo, target)
	if err != nil {
		return nil, err
	}
	for i := range rows {
		if rows[i].Status != string(actionPending) {
			continue
		}
		intent, err := decodeActionIntent(rows[i])
		if err != nil {
			continue
		}
		if landIntentMatches(intent, segmentID, head) {
			row := rows[i]
			return &row, nil
		}
	}
	return nil, nil
}

func hasConflictLandFailure(s *Service, db *gorm.DB, repo, target string, segmentID int64, head string) (bool, error) {
	rows, err := listLandActions(s, db, repo, target)
	if err != nil {
		return false, err
	}
	for i := len(rows) - 1; i >= 0; i-- {
		row := rows[i]
		if row.Status != string(actionFailed) {
			continue
		}
		intent, err := decodeActionIntent(row)
		if err != nil {
			continue
		}
		if !landIntentMatches(intent, segmentID, head) {
			continue
		}
		if storedActionResult(row.Result).ErrorKind == "conflict" {
			return true, nil
		}
	}
	return false, nil
}

func landIntentMatches(intent actionIntent, segmentID int64, head string) bool {
	if segmentID > 0 && intent.SegmentID == segmentID {
		return head == "" || intentLandHead(intent) == head
	}
	if intent.SegmentID == 0 && head != "" {
		return intentLandHead(intent) == head
	}
	return false
}

func storedActionResult(raw string) actionResult {
	if raw == "" {
		return actionResult{}
	}
	var result actionResult
	_ = json.Unmarshal([]byte(raw), &result)
	return result
}

func handleLandingError(ctx context.Context, s *Service, a *targetActor, act *actionExecutor, attempt landAttempt, seg segmentRow, updateErr error) error {
	writeCtx := context.WithoutCancel(ctx)
	var ghErr *github.Error
	isGH := errors.As(updateErr, &ghErr) && ghErr != nil
	unknown := true
	if isGH && !ghErr.MayHaveSucceeded {
		unknown = false
	}
	if unknown {
		if s.logger != nil {
			s.logger.Warn("train landing result unknown", "target", a.target, "action_id", attempt.ActionID, "error", updateErr)
		}
		if err := ctxErr(ctx); err != nil {
			return err
		}
		return nil
	}
	if attempt.PriorUnknown {
		if err := restoreLandAttemptPending(writeCtx, s, a, attempt); err != nil {
			return err
		}
		if s.logger != nil {
			s.logger.Warn("train landing failed after an earlier unknown attempt; keeping intent pending", "target", a.target, "action_id", attempt.ActionID, "error", updateErr)
		}
		if err := ctxErr(ctx); err != nil {
			return err
		}
		return nil
	}
	finished := s.clockNow()
	var (
		result    actionResult
		returnErr error
		warn      bool
	)
	switch {
	case isGH && ghErr.Kind == github.Conflict:
		if ghErr.CurrentHead != "" && ghErr.CurrentHead != seg.Base && ghErr.CurrentHead != seg.Head {
			result = actionResult{Error: updateErr.Error(), ErrorKind: "conflict", ConflictHead: ghErr.CurrentHead}
		} else {
			result = actionResult{Error: updateErr.Error(), ErrorKind: "github-error"}
			warn = true
		}
	case isGH && ghErr.Status == 0:
		result = actionResult{Error: updateErr.Error(), ErrorKind: "not-sent"}
		warn = true
	case isGH:
		switch ghErr.Kind {
		case github.BranchProtected:
			result = actionResult{Error: updateErr.Error(), ErrorKind: "branch-protected"}
			returnErr = problemFromGitHub(updateErr, "", "target branch protection rejected the update")
			if s.logger != nil {
				s.logger.Warn("train landing rejected by branch protection", "target", a.target, "action_id", attempt.ActionID, "error", updateErr)
			}
		case github.Auth:
			result = actionResult{Error: updateErr.Error(), ErrorKind: "auth-error"}
			returnErr = problemFromGitHub(updateErr, "", "")
		case github.NotFound:
			result = actionResult{Error: updateErr.Error(), ErrorKind: "not-found"}
			returnErr = problemFromGitHub(updateErr, "target branch not found", "")
		case github.RateLimited:
			result = actionResult{Error: updateErr.Error(), ErrorKind: "rate-limited"}
			warn = true
		default:
			result = actionResult{Error: updateErr.Error(), ErrorKind: "github-error"}
			warn = true
		}
	default:
		result = actionResult{Error: updateErr.Error(), ErrorKind: "github-error"}
		warn = true
	}
	if err := markLandActionFailed(writeCtx, s, a, attempt.ActionID, result, finished); err != nil {
		return err
	}
	if warn && s.logger != nil {
		s.logger.Warn("train landing failed", "target", a.target, "action_id", attempt.ActionID, "error", updateErr)
	}
	if err := ctxErr(ctx); err != nil {
		return err
	}
	return returnErr
}

func restoreLandAttemptPending(ctx context.Context, s *Service, a *targetActor, attempt landAttempt) error {
	if attempt.ActionID <= 0 {
		return nil
	}
	restored := attempt.PriorResult
	unknownAt := utcTime(attempt.PriorUnknownAt)
	restored.UnknownAt = &unknownAt
	write := func(tx *gorm.DB) error {
		return writePendingActionResultTx(s, tx, attempt.ActionID, restored)
	}
	if a != nil {
		_, err := a.commit(ctx, func(tx *gorm.DB, _ *eventBatch) error { return write(tx) })
		return err
	}
	return s.db.Transaction(write)
}

func markLandActionFailed(ctx context.Context, s *Service, a *targetActor, actionID int64, result actionResult, finished time.Time) error {
	if actionID <= 0 {
		return nil
	}
	raw, err := json.Marshal(result)
	if err != nil {
		return err
	}
	finish := func(tx *gorm.DB) error {
		return finishActionRowTx(s, tx, actionID, string(actionFailed), string(raw), utcTime(finished))
	}
	if a != nil {
		_, err = a.commit(ctx, func(tx *gorm.DB, _ *eventBatch) error {
			return finish(tx)
		})
		return err
	}
	return s.db.Transaction(finish)
}

func finishActionRowTx(s *Service, tx *gorm.DB, id int64, status, result string, now time.Time) error {
	return s.store.handle(tx).Table("actions").
		Where("id = ? AND status = ?", id, string(actionPending)).
		Updates(map[string]any{
			"status":   status,
			"result":   result,
			"finished": utcTime(now),
		}).Error
}

func completeLanding(ctx context.Context, s *Service, act *actionExecutor, a *targetActor, repo string, seg segmentRow) error {
	finish := func(tx *gorm.DB, b *eventBatch) error {
		return completeLandingTx(ctx, s, act, tx, repo, seg.Target, seg.ID, s.clockNow(), b)
	}
	if a == nil {
		if foundActor, ok := s.actorByTarget(seg.Target); ok {
			a = foundActor
		}
	}
	if a != nil {
		_, err := a.commit(ctx, finish)
		return err
	}
	return s.db.Transaction(func(tx *gorm.DB) error {
		b := &eventBatch{}
		if err := finish(tx, b); err != nil {
			return err
		}
		if _, _, err := s.store.appendEvents(tx, repo, seg.Target, b.drafts); err != nil {
			return err
		}
		return nil
	})
}

func completeLandingTx(ctx context.Context, s *Service, act *actionExecutor, tx *gorm.DB, repo, targetName string, segID int64, now time.Time, b *eventBatch) error {
	if err := ctxErr(ctx); err != nil {
		return err
	}
	target, found, err := s.store.targetByKey(tx, repo, targetName)
	if err != nil {
		return err
	}
	if !found {
		return fmt.Errorf("land segment %d: target %s/%s: %w", segID, repo, targetName, gorm.ErrRecordNotFound)
	}
	seg, found, err := s.store.segmentByID(tx, segID)
	if err != nil {
		return err
	}
	if !found {
		return fmt.Errorf("land segment %d: %w", segID, gorm.ErrRecordNotFound)
	}
	if seg.State != "landed" {
		if seg.State != "passed" {
			return newInvalidStateProblem("segment is not passed", "only a passed segment can land", nil)
		}
		ended := now
		seg.State = "landed"
		seg.Ended = &ended
		if err := s.store.updateSegment(tx, seg); err != nil {
			return err
		}
		open, err := s.store.openSegments(tx, repo, targetName)
		if err != nil {
			return err
		}
		nextBase := seg.Head
		if len(open) > 0 {
			nextBase = open[len(open)-1].Head
		}
		observed := now
		updated := target
		updated.TargetHead = seg.Head
		updated.LastLandedHead = seg.Head
		updated.NextBase = nextBase
		updated.ObservedAt = &observed
		updated.Updated = now
		if updated.BrokenAt != nil {
			id := seg.ID
			updated.FixSegmentID = &id
		}
		if err := s.store.updateTarget(tx, updated); err != nil {
			return err
		}
		if b != nil {
			b.Add(EventDraft{
				Type: "segment_landed",
				At:   now,
				Payload: SegmentLandedPayload{
					Target:          targetName,
					SchemaVersion:   storeEventSchemaVersion,
					SegmentID:       seg.ID,
					Base:            seg.Base,
					Head:            seg.Head,
					LandedAt:        now,
					DurationSeconds: floorReportDurationSeconds(now.Sub(seg.AcceptedAt.UTC())),
				},
			})
		}
		if err := enqueueLandingCleanupActions(ctx, s, act, tx, repo, targetName, seg, now); err != nil {
			return err
		}
	}
	return finishPendingLandActionsTx(s, tx, repo, targetName, seg.ID, seg.Head, now)
}

func enqueueLandingCleanupActions(ctx context.Context, s *Service, act *actionExecutor, tx *gorm.DB, repo, target string, seg segmentRow, now time.Time) error {
	if seg.CheckPR != nil {
		raw, err := json.Marshal(closeCheckRequestIntent{
			Number: *seg.CheckPR,
			Branch: seg.Branch,
			Head:   seg.Head,
		})
		if err != nil {
			return fmt.Errorf("encode close_check_request intent for segment %d: %w", seg.ID, err)
		}
		if _, err := s.store.insertAction(tx, actionRow{
			Repo:    repo,
			Target:  target,
			Kind:    actionKindCloseCheckRequest,
			Intent:  string(raw),
			Status:  string(actionPending),
			Created: utcTime(now),
		}); err != nil {
			return fmt.Errorf("insert close_check_request action for segment %d: %w", seg.ID, err)
		}
	}
	if _, err := enqueueActionIntent(ctx, s, act, tx, repo, actionIntent{
		Kind:      actionKindDeleteBranch,
		Target:    target,
		SegmentID: seg.ID,
		Branch:    seg.Branch,
		Head:      seg.Head,
	}, now); err != nil {
		return err
	}
	return nil
}

func finishPendingLandActionsTx(s *Service, tx *gorm.DB, repo, target string, segmentID int64, head string, now time.Time) error {
	rows, err := listLandActions(s, tx, repo, target)
	if err != nil {
		return err
	}
	resultJSON, err := json.Marshal(actionResult{HeadSHA: head})
	if err != nil {
		return err
	}
	for _, row := range rows {
		if row.Status != string(actionPending) {
			continue
		}
		intent, err := decodeActionIntent(row)
		if err != nil {
			continue
		}
		if !landIntentMatches(intent, segmentID, head) {
			continue
		}
		if err := finishActionRowTx(s, tx, row.ID, string(actionDone), string(resultJSON), now); err != nil {
			return err
		}
	}
	return nil
}

// findUnknownLandingSegment returns the first unlanded passed segment when a
// pending land intent for it exists.
func findUnknownLandingSegment(s *Service, db *gorm.DB, repo, target string) (*segmentRow, *actionRow, error) {
	if s == nil || s.store == nil || db == nil {
		return nil, nil, errors.New("train: database is not configured")
	}
	open, err := s.store.openSegments(db, repo, target)
	if err != nil {
		return nil, nil, err
	}
	if len(open) == 0 || open[0].State != "passed" {
		return nil, nil, nil
	}
	seg := open[0]
	row, err := findPendingLandAction(s, db, repo, target, seg.ID, seg.Head)
	if err != nil {
		return nil, nil, err
	}
	if row == nil {
		return nil, nil, nil
	}
	return &seg, row, nil
}

// finishPendingLandIntentsForSegmentTx ends the pending land intents of a
// segment inside the transaction that voids it.
func finishPendingLandIntentsForSegmentTx(tx *gorm.DB, repo, target string, segment segmentRow, now time.Time) error {
	if tx == nil {
		return errors.New("train: missing transaction")
	}
	var rows []actionRow
	if err := tx.Table("actions").
		Where("repo = ? AND target = ? AND kind = ? AND status = ?", repo, target, actionKindLand, string(actionPending)).
		Order("id ASC").
		Find(&rows).Error; err != nil {
		return err
	}
	raw, err := json.Marshal(actionResult{Error: "segment ended before landing completed", ErrorKind: "segment-ended"})
	if err != nil {
		return err
	}
	for _, row := range rows {
		intent, err := decodeActionIntent(row)
		if err != nil {
			continue
		}
		if !landIntentMatches(intent, segment.ID, segment.Head) {
			continue
		}
		if err := tx.Table("actions").
			Where("id = ? AND status = ?", row.ID, string(actionPending)).
			Updates(map[string]any{
				"status":   string(actionFailed),
				"result":   string(raw),
				"finished": utcTime(now),
			}).Error; err != nil {
			return err
		}
	}
	return nil
}
