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

func stageLandAndBreakage(ctx context.Context, s *Service, arb *arbiter, act *actionExecutor, repoRoot string, a *targetActor, st *tickState, now time.Time) error {
	if s == nil || a == nil || st == nil {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	now = utcTime(now)
	landErr := stageLanding(ctx, s, arb, act, a, now)
	if err := ctxErr(ctx); err != nil {
		return joinStageErrors(landErr, err)
	}
	breakErr := stageBreakage(ctx, s, a, now)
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

func stageLanding(ctx context.Context, s *Service, arb *arbiter, act *actionExecutor, a *targetActor, now time.Time) error {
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
	if head == seg.Head {
		if err := completeLanding(ctx, s, act, a, repo, seg, now); err != nil {
			return err
		}
		if arb != nil {
			arb.Release(a.target, int(seg.ID))
		}
		if act != nil {
			act.Kick()
		}
		return nil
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
	actionID, err := ensureLandIntent(ctx, s, act, a, repo, a.target, seg, now)
	if err != nil {
		return err
	}
	client := s.githubFor(a.target)
	if client == nil {
		return errors.New("train: GitHub client is not configured")
	}
	a.beginLanding(seg.Head)
	updateErr := client.UpdateRef(ctx, a.target, seg.Head)
	if updateErr == nil {
		completeErr := completeLanding(ctx, s, act, a, repo, seg, now)
		a.endLanding()
		if completeErr != nil {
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
	a.endLanding()
	return handleLandingError(ctx, s, a, act, actionID, updateErr, now)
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

func ensureLandIntent(ctx context.Context, s *Service, act *actionExecutor, a *targetActor, repo, target string, seg segmentRow, now time.Time) (int64, error) {
	existing, err := findPendingLandAction(s, s.db, repo, target, seg.ID, seg.Head)
	if err != nil {
		return 0, err
	}
	if existing != nil {
		return existing.ID, nil
	}
	var actionID int64
	_, err = a.commit(ctx, func(tx *gorm.DB, _ *eventBatch) error {
		id, err := enqueueActionIntent(ctx, s, act, tx, repo, actionIntent{
			Kind:      actionKindLand,
			Target:    target,
			SegmentID: seg.ID,
			Branch:    seg.Branch,
			Base:      seg.Base,
			Head:      seg.Head,
			SHA:       seg.Head,
		}, now)
		if err != nil {
			return err
		}
		actionID = id
		return nil
	})
	if err != nil {
		return 0, err
	}
	return actionID, nil
}

func enqueueActionIntent(ctx context.Context, s *Service, act *actionExecutor, tx *gorm.DB, repo string, intent actionIntent, created time.Time) (int64, error) {
	if act != nil {
		return act.Enqueue(ctx, tx, repo, intent)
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

func handleLandingError(ctx context.Context, s *Service, a *targetActor, act *actionExecutor, actionID int64, updateErr error, now time.Time) error {
	if err := ctxErr(ctx); err != nil {
		return err
	}
	var ghErr *github.Error
	if !errors.As(updateErr, &ghErr) || ghErr == nil {
		return updateErr
	}
	switch ghErr.Kind {
	case github.Conflict:
		result := actionResult{Error: updateErr.Error(), ErrorKind: "conflict", ConflictHead: ghErr.CurrentHead}
		if err := markLandActionFailed(ctx, s, a, actionID, result, now); err != nil {
			return err
		}
		return nil
	case github.BranchProtected:
		result := actionResult{Error: updateErr.Error(), ErrorKind: "branch-protected"}
		if err := markLandActionFailed(ctx, s, a, actionID, result, now); err != nil {
			return err
		}
		if s.logger != nil {
			s.logger.Warn("train landing rejected by branch protection", "target", a.target, "action_id", actionID, "error", updateErr)
		}
		return problemFromGitHub(updateErr, "", "target branch protection rejected the update")
	case github.Auth:
		result := actionResult{Error: updateErr.Error(), ErrorKind: "auth-error"}
		if err := markLandActionFailed(ctx, s, a, actionID, result, now); err != nil {
			return err
		}
		return problemFromGitHub(updateErr, "", "")
	case github.NotFound:
		result := actionResult{Error: updateErr.Error(), ErrorKind: "not-found"}
		if err := markLandActionFailed(ctx, s, a, actionID, result, now); err != nil {
			return err
		}
		return problemFromGitHub(updateErr, "target branch not found", "")
	default:
		if s.logger != nil {
			s.logger.Warn("train landing failed; retrying later", "target", a.target, "error", updateErr)
		}
		if act != nil {
			act.Kick()
		}
		return nil
	}
}

func markLandActionFailed(ctx context.Context, s *Service, a *targetActor, actionID int64, result actionResult, now time.Time) error {
	if actionID <= 0 {
		return nil
	}
	raw, err := json.Marshal(result)
	if err != nil {
		return err
	}
	finish := func(tx *gorm.DB) error {
		return finishActionRowTx(s, tx, actionID, string(actionFailed), string(raw), now)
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

func completeLanding(ctx context.Context, s *Service, act *actionExecutor, a *targetActor, repo string, seg segmentRow, now time.Time) error {
	finish := func(tx *gorm.DB, b *eventBatch) error {
		return completeLandingTx(ctx, s, act, tx, repo, seg.Target, seg.ID, now, b)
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

func registerLandHandler(s *Service, act *actionExecutor) {
	if s == nil || act == nil {
		return
	}
	act.Register(actionKindLand, landHandler(s, act))
}

func (a *targetActor) landingExpected(head string) (bool, error) {
	if a == nil || head == "" {
		return false, nil
	}
	if a.isLandingHead(head) {
		return true, nil
	}
	if a.s == nil || a.s.store == nil || a.s.db == nil {
		return false, nil
	}
	repo := a.repo
	if repo == "" {
		repo = a.s.repoKey()
	}
	landRows, err := listLandActions(a.s, a.s.db, repo, a.target)
	if err != nil {
		return false, err
	}
	open, err := a.s.store.openSegments(a.s.db, repo, a.target)
	if err != nil {
		return false, err
	}
	type landRecord struct {
		status string
		intent actionIntent
	}
	records := make([]landRecord, 0, len(landRows))
	for _, row := range landRows {
		intent, derr := decodeActionIntent(row)
		if derr != nil {
			continue
		}
		records = append(records, landRecord{status: row.Status, intent: intent})
	}
	for _, rec := range records {
		segHead := intentLandHead(rec.intent)
		segFound := false
		segPassed := false
		if rec.intent.SegmentID > 0 {
			seg, found, serr := a.s.store.segmentByID(a.s.db, rec.intent.SegmentID)
			if serr != nil {
				return false, serr
			}
			if found && (seg.Target == "" || seg.Target == a.target) {
				segFound = true
				if segHead == "" {
					segHead = seg.Head
				}
				segPassed = seg.State == "passed" && seg.Ended == nil
			}
		}
		if segHead == "" || segHead != head {
			continue
		}
		if rec.status == string(actionPending) && (!segFound || segPassed) {
			return true, nil
		}
		if segFound && segPassed {
			return true, nil
		}
	}
	if len(open) > 0 && open[0].State == "passed" && open[0].Head == head {
		return true, nil
	}
	for _, seg := range open {
		if seg.State != "passed" || seg.Head != head {
			continue
		}
		for _, rec := range records {
			if landIntentMatches(rec.intent, seg.ID, seg.Head) {
				return true, nil
			}
		}
	}
	return false, nil
}

func (x *actionExecutor) completeReconciledLanding(ctx context.Context, target string, seg segmentRow) error {
	if x == nil || x.s == nil {
		return nil
	}
	repo := seg.Repo
	if repo == "" {
		repo = x.repo
	}
	now := x.now()
	actor, ok := x.s.actorByTarget(target)
	if ok && actor != nil {
		if err := actor.run(ctx, func() error {
			return completeLanding(ctx, x.s, x, actor, repo, seg, now)
		}); err != nil {
			return err
		}
	} else if err := completeLanding(ctx, x.s, x, nil, repo, seg, now); err != nil {
		return err
	}
	x.Kick()
	return nil
}

func landHandler(s *Service, act *actionExecutor) actionHandler {
	return func(ctx context.Context, _ *gorm.DB, row actionRow) (actionResult, actionOutcome, error) {
		if s == nil || s.store == nil || s.db == nil {
			return actionResult{}, actionFailed, errors.New("train: database is not configured")
		}
		if ctx == nil {
			ctx = context.Background()
		}
		intent, err := decodeActionIntent(row)
		if err != nil {
			return actionResult{Error: err.Error(), ErrorKind: "invalid-request"}, actionFailed, nil
		}
		target := actionTarget(row, intent)
		head := intentLandHead(intent)
		if target == "" {
			return actionResult{Error: "land intent is missing target", ErrorKind: "invalid-request"}, actionFailed, nil
		}
		actor, ok := s.actorByTarget(target)
		if !ok || actor == nil {
			actor, err = s.ensureActor(target)
			if err != nil {
				return actionResult{}, "", err
			}
		}
		var res actionResult
		var out actionOutcome
		var handlerErr error
		runErr := actor.run(ctx, func() error {
			res, out, handlerErr = executeLandAction(ctx, s, act, actor, row, intent, target, head)
			return nil
		})
		if runErr != nil {
			if handlerErr != nil {
				return res, out, handlerErr
			}
			return actionResult{}, "", runErr
		}
		return res, out, handlerErr
	}
}

func executeLandAction(ctx context.Context, s *Service, act *actionExecutor, actor *targetActor, row actionRow, intent actionIntent, target, head string) (actionResult, actionOutcome, error) {
	repo := row.Repo
	if repo == "" {
		repo = s.repoKey()
	}
	targetRow, targetFound, err := s.store.targetByKey(s.db, repo, target)
	if err != nil {
		return actionResult{}, "", err
	}
	var seg segmentRow
	hasSeg := false
	if intent.SegmentID > 0 {
		seg, hasSeg, err = s.store.segmentByID(s.db, intent.SegmentID)
		if err != nil {
			return actionResult{}, "", err
		}
		if hasSeg && seg.Target != "" && seg.Target != target {
			return actionResult{Error: "segment target does not match land intent", ErrorKind: "invalid-request"}, actionFailed, nil
		}
	}
	if hasSeg && seg.State == "landed" {
		return actionResult{HeadSHA: head}, actionDone, nil
	}
	if targetFound {
		if targetRow.InvalidAt != nil {
			return actionResult{}, actionPending, nil
		}
		if targetRow.Paused {
			return actionResult{}, actionPending, nil
		}
	}
	base := intent.Base
	if hasSeg {
		if seg.State != "passed" {
			return actionResult{Error: "segment is not passed", ErrorKind: "invalid-state"}, actionFailed, nil
		}
		if head == "" {
			head = seg.Head
		}
		if seg.Head != "" && head != seg.Head {
			return actionResult{Error: "land intent head does not match segment head", ErrorKind: "invalid-state"}, actionFailed, nil
		}
		if seg.Base != "" {
			base = seg.Base
		}
	}
	if head == "" {
		return actionResult{Error: "land intent is missing head", ErrorKind: "invalid-request"}, actionFailed, nil
	}
	client := s.githubFor(target)
	if client == nil {
		return actionResult{}, "", errors.New("train: GitHub client is not configured")
	}
	remoteHead, err := client.BranchHead(ctx, target)
	if err != nil {
		return actionResult{}, "", err
	}
	if remoteHead != head {
		if base == "" || remoteHead != base {
			return actionResult{
				Error:        "target head is neither segment base nor segment head",
				ErrorKind:    "conflict",
				ConflictHead: remoteHead,
			}, actionFailed, nil
		}
		actor.beginLanding(head)
		updateErr := client.UpdateRef(ctx, target, head)
		actor.endLanding()
		if updateErr != nil {
			return actionResult{}, "", updateErr
		}
	}
	if hasSeg && seg.State != "landed" {
		now := s.clock.Now().UTC()
		segRepo := seg.Repo
		if segRepo == "" {
			segRepo = repo
		}
		if err := completeLanding(ctx, s, act, actor, segRepo, seg, now); err != nil {
			return actionResult{}, "", err
		}
		if act != nil {
			act.Kick()
		}
	}
	return actionResult{HeadSHA: head}, actionDone, nil
}
