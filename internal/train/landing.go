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

type landingClaim struct {
	ActionID      int64
	SegmentID     int64
	Base          string
	Head          string
	PrevUnknownAt *time.Time // 本次认领之前最近一次未知尝试的时间，没有则为 nil
}

func (a *targetActor) landingRepo() string {
	if a == nil {
		return ""
	}
	if a.repo != "" {
		return a.repo
	}
	if a.s != nil {
		return a.s.repoKey()
	}
	return ""
}

func stageLanding(ctx context.Context, s *Service, arb *arbiter, act *actionExecutor, a *targetActor, st *tickState) error {
	if s == nil || s.store == nil || s.db == nil || a == nil {
		return nil
	}
	if err := ctxErr(ctx); err != nil {
		return err
	}
	client := s.githubFor(a.target)
	if client == nil {
		return errors.New("train: GitHub client is not configured")
	}
	claim, err := a.claimLanding(ctx, st)
	if err != nil {
		return err
	}
	if claim == nil {
		return nil
	}
	pushCtx, cancel := context.WithTimeout(ctx, s.landingPushTimeoutPeriod())
	updateErr := client.UpdateRef(pushCtx, a.target, claim.Head)
	cancel()
	if err := a.recordLanding(*claim, updateErr); err != nil {
		return err
	}
	if updateErr == nil {
		if arb != nil {
			arb.Release(a.target, int(claim.SegmentID))
		}
		if act != nil {
			act.Kick()
		}
	}
	return nil
}

// claimLanding rechecks every landing precondition in one actor commit and
// writes or reuses the pending land intent with this attempt's unknown_at.
func (a *targetActor) claimLanding(ctx context.Context, st *tickState) (*landingClaim, error) {
	if a == nil || a.s == nil || a.s.store == nil || a.s.db == nil {
		return nil, errors.New("train: database is not configured")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if a.s.githubFor(a.target) == nil {
		return nil, errors.New("train: GitHub client is not configured")
	}
	repo := a.landingRepo()
	var claim *landingClaim
	_, err := a.commit(ctx, func(tx *gorm.DB, _ *eventBatch) error {
		txNow := a.s.clockNow()
		target, found, err := a.s.store.targetByKey(tx, repo, a.target)
		if err != nil {
			return err
		}
		if !found || target.InvalidAt != nil || target.Paused {
			return nil
		}
		open, err := a.s.store.openSegments(tx, repo, a.target)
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
		if st.hasBranchChanged(seg.ID) {
			return nil
		}
		blocked, err := earlierUnlandedBlocking(a.s, tx, repo, a.target, seg.ID)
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
		existing, err := findPendingLandAction(a.s, tx, repo, a.target, seg.ID, seg.Head)
		if err != nil {
			return err
		}
		if existing != nil {
			prior := storedActionResult(existing.Result)
			previous := landResultUnknownAt(*existing)
			prior.UnknownAt = &txNow
			if err := writePendingActionResultTx(a.s, tx, existing.ID, prior); err != nil {
				return err
			}
			claim = &landingClaim{
				ActionID:      existing.ID,
				SegmentID:     seg.ID,
				Base:          seg.Base,
				Head:          seg.Head,
				PrevUnknownAt: &previous,
			}
			return nil
		}
		id, err := enqueueActionIntent(ctx, a.s, nil, tx, repo, actionIntent{
			Kind:      actionKindLand,
			Target:    a.target,
			SegmentID: seg.ID,
			Branch:    seg.Branch,
			Base:      seg.Base,
			Head:      seg.Head,
			SHA:       seg.Head,
		}, txNow)
		if err != nil {
			return err
		}
		if err := writePendingActionResultTx(a.s, tx, id, actionResult{UnknownAt: &txNow}); err != nil {
			return err
		}
		claim = &landingClaim{ActionID: id, SegmentID: seg.ID, Base: seg.Base, Head: seg.Head}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return claim, nil
}

func landActionByID(s *Service, tx *gorm.DB, id int64) (actionRow, bool, error) {
	var row actionRow
	err := s.store.handle(tx).Table("actions").Where("id = ?", id).Take(&row).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return actionRow{}, false, nil
	}
	if err != nil {
		return actionRow{}, false, err
	}
	return row, true, nil
}

func validateLandingRecordTx(s *Service, tx *gorm.DB, target string, claim landingClaim) (actionRow, segmentRow, error) {
	if claim.ActionID <= 0 {
		return actionRow{}, segmentRow{}, fmt.Errorf("land segment %d: missing land intent id", claim.SegmentID)
	}
	row, found, err := landActionByID(s, tx, claim.ActionID)
	if err != nil {
		return actionRow{}, segmentRow{}, err
	}
	if !found {
		return actionRow{}, segmentRow{}, fmt.Errorf("land segment %d: land intent %d: %w", claim.SegmentID, claim.ActionID, gorm.ErrRecordNotFound)
	}
	if row.Status != string(actionPending) {
		return actionRow{}, segmentRow{}, fmt.Errorf("land segment %d: land intent %d is %q, want pending", claim.SegmentID, claim.ActionID, row.Status)
	}
	seg, found, err := s.store.segmentByID(tx, claim.SegmentID)
	if err != nil {
		return actionRow{}, segmentRow{}, err
	}
	if !found {
		return actionRow{}, segmentRow{}, fmt.Errorf("land segment %d: %w", claim.SegmentID, gorm.ErrRecordNotFound)
	}
	if seg.State != "passed" || seg.Ended != nil {
		return actionRow{}, segmentRow{}, fmt.Errorf("land segment %d: state %q ended %v, want open passed", claim.SegmentID, seg.State, seg.Ended)
	}
	return row, seg, nil
}

// recordLanding writes the push result in one uncancellable actor commit.
func (a *targetActor) recordLanding(claim landingClaim, pushErr error) error {
	if a == nil || a.s == nil || a.s.store == nil || a.s.db == nil {
		return errors.New("train: database is not configured")
	}
	s := a.s
	repo := a.landingRepo()
	if pushErr != nil {
		var ghErr *github.Error
		isGH := errors.As(pushErr, &ghErr) && ghErr != nil
		unknown := true
		if isGH && !ghErr.MayHaveSucceeded {
			unknown = false
		}
		if unknown {
			if s.logger != nil {
				s.logger.Warn("train landing result unknown", "target", a.target, "action_id", claim.ActionID, "error", pushErr)
			}
			return nil
		}
		if claim.PrevUnknownAt != nil {
			_, err := a.commit(context.Background(), func(tx *gorm.DB, _ *eventBatch) error {
				row, _, err := validateLandingRecordTx(s, tx, a.target, claim)
				if err != nil {
					return err
				}
				restored := storedActionResult(row.Result)
				prev := utcTime(*claim.PrevUnknownAt)
				restored.UnknownAt = &prev
				return writePendingActionResultTx(s, tx, claim.ActionID, restored)
			})
			if err != nil {
				return err
			}
			if s.logger != nil {
				s.logger.Warn("train landing failed after an earlier unknown attempt; keeping intent pending", "target", a.target, "action_id", claim.ActionID, "error", pushErr)
			}
			return nil
		}
		var (
			result    actionResult
			returnErr error
			warn      bool
			special   bool
		)
		switch {
		case isGH && ghErr.Kind == github.Conflict:
			if ghErr.CurrentHead != "" && ghErr.CurrentHead != claim.Base && ghErr.CurrentHead != claim.Head {
				result = actionResult{Error: pushErr.Error(), ErrorKind: "conflict", ConflictHead: ghErr.CurrentHead}
			} else {
				result = actionResult{Error: pushErr.Error(), ErrorKind: "github-error"}
				warn = true
			}
		case isGH && ghErr.Status == 0:
			result = actionResult{Error: pushErr.Error(), ErrorKind: "not-sent"}
			warn = true
		case isGH:
			switch ghErr.Kind {
			case github.BranchProtected:
				result = actionResult{Error: pushErr.Error(), ErrorKind: "branch-protected"}
				returnErr = problemFromGitHub(pushErr, "", "target branch protection rejected the update")
				special = true
			case github.Auth:
				result = actionResult{Error: pushErr.Error(), ErrorKind: "auth-error"}
				returnErr = problemFromGitHub(pushErr, "", "")
			case github.NotFound:
				result = actionResult{Error: pushErr.Error(), ErrorKind: "not-found"}
				returnErr = problemFromGitHub(pushErr, "target branch not found", "")
			case github.RateLimited:
				result = actionResult{Error: pushErr.Error(), ErrorKind: "rate-limited"}
				warn = true
			default:
				result = actionResult{Error: pushErr.Error(), ErrorKind: "github-error"}
				warn = true
			}
		default:
			result = actionResult{Error: pushErr.Error(), ErrorKind: "github-error"}
			warn = true
		}
		raw, err := json.Marshal(result)
		if err != nil {
			return err
		}
		_, err = a.commit(context.Background(), func(tx *gorm.DB, _ *eventBatch) error {
			txNow := s.clockNow()
			if _, _, err := validateLandingRecordTx(s, tx, a.target, claim); err != nil {
				return err
			}
			return finishActionRowTx(s, tx, claim.ActionID, string(actionFailed), string(raw), txNow)
		})
		if err != nil {
			return err
		}
		if special && s.logger != nil {
			s.logger.Warn("train landing rejected by branch protection", "target", a.target, "action_id", claim.ActionID, "error", pushErr)
		}
		if warn && s.logger != nil {
			s.logger.Warn("train landing failed", "target", a.target, "action_id", claim.ActionID, "error", pushErr)
		}
		return returnErr
	}
	_, err := a.commit(context.Background(), func(tx *gorm.DB, b *eventBatch) error {
		txNow := s.clockNow()
		if _, _, err := validateLandingRecordTx(s, tx, a.target, claim); err != nil {
			return err
		}
		return completeLandingTx(context.Background(), s, s.failureActionExecutor(), tx, repo, a.target, claim.SegmentID, txNow, b)
	})
	return err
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

func finishActionRowTx(s *Service, tx *gorm.DB, id int64, status, result string, now time.Time) error {
	return s.store.handle(tx).Table("actions").
		Where("id = ? AND status = ?", id, string(actionPending)).
		Updates(map[string]any{
			"status":   status,
			"result":   result,
			"finished": utcTime(now),
		}).Error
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
