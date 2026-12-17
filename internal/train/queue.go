package train

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"gorm.io/gorm"
)

type eventBatch struct {
	drafts []EventDraft
}

// Add appends d to the batch.
func (b *eventBatch) Add(d EventDraft) {
	if b == nil {
		return
	}
	b.drafts = append(b.drafts, d)
}

type voidRequest struct {
	Target        targetRow
	FromID        int64
	VoidedAt      time.Time
	TargetReason  string
	NextReason    string
	ReasonDetail  string
	By            string
	FinalNextBase string
	Why           string
}

type voidOutcome struct {
	VoidedSegments []int64
	ActionIDs      []int64
	NextBase       string
}

func nextBaseFor(target targetRow, open []segmentRow) string {
	if len(open) == 0 {
		return target.TargetHead
	}
	head := open[0].Head
	maxID := open[0].ID
	for _, segment := range open[1:] {
		if segment.ID > maxID {
			maxID = segment.ID
			head = segment.Head
		}
	}
	return head
}

func openPosition(open []segmentRow, id int64) int {
	found := false
	position := 1
	for _, segment := range open {
		if segment.ID == id {
			found = true
		}
		if segment.ID < id {
			position++
		}
	}
	if !found {
		return 0
	}
	return position
}

// closeCheckRequestIntent is the canonical intent JSON for close_check_request actions.
type closeCheckRequestIntent struct {
	Number int    `json:"number"`
	Branch string `json:"branch"`
	Head   string `json:"head"`
}

// cancelRunIntent is the canonical intent JSON for cancel_run actions.
type cancelRunIntent struct {
	RunID     int64 `json:"run_id"`
	SegmentID int64 `json:"segment_id"`
}

func voidSegmentsTx(ctx context.Context, tx *gorm.DB, s *store, repo string, b *eventBatch, req voidRequest) (voidOutcome, error) {
	outcome := voidOutcome{
		VoidedSegments: []int64{},
		ActionIDs:      []int64{},
		NextBase:       req.FinalNextBase,
	}
	if s == nil {
		return outcome, fmt.Errorf("void segments: missing store")
	}
	if tx == nil {
		return outcome, fmt.Errorf("void segments: missing transaction")
	}
	if err := ctxErr(ctx); err != nil {
		return outcome, err
	}
	target, found, err := s.targetByKey(tx, repo, req.Target.Target)
	if err != nil {
		return outcome, fmt.Errorf("load target %s/%s: %w", repo, req.Target.Target, err)
	}
	if !found {
		return outcome, fmt.Errorf("void target %s/%s: %w", repo, req.Target.Target, gorm.ErrRecordNotFound)
	}
	open, err := s.openSegments(tx, repo, req.Target.Target)
	if err != nil {
		return outcome, fmt.Errorf("list open segments for %s/%s: %w", repo, req.Target.Target, err)
	}

	startDrafts := 0
	if b != nil {
		startDrafts = len(b.drafts)
	}
	fail := func(err error) (voidOutcome, error) {
		if b != nil && len(b.drafts) > startDrafts {
			b.drafts = b.drafts[:startDrafts]
		}
		return voidOutcome{VoidedSegments: []int64{}, ActionIDs: []int64{}, NextBase: req.FinalNextBase}, err
	}

	voidedAt := utcTime(req.VoidedAt)
	by := req.By
	if by == "" {
		by = "system"
	}
	nextReason := req.NextReason
	if nextReason == "" {
		nextReason = req.TargetReason
	}
	first := true
	for _, segment := range open {
		if segment.ID < req.FromID {
			continue
		}
		if err := ctxErr(ctx); err != nil {
			return fail(err)
		}
		reason := req.TargetReason
		if !first {
			reason = nextReason
		}
		first = false

		ended := voidedAt
		segment.State = "voided"
		segment.Ended = &ended
		segment.Why = req.Why
		if err := s.updateSegment(tx, segment); err != nil {
			return fail(fmt.Errorf("void segment %d: %w", segment.ID, err))
		}
		if err := finishPendingLandIntentsForSegmentTx(tx, repo, req.Target.Target, segment, voidedAt); err != nil {
			return fail(fmt.Errorf("end land intents for segment %d: %w", segment.ID, err))
		}
		actionIDs, err := writeVoidActions(tx, s, repo, req.Target.Target, voidedAt, segment)
		if err != nil {
			return fail(err)
		}
		outcome.ActionIDs = append(outcome.ActionIDs, actionIDs...)
		if b != nil {
			b.Add(EventDraft{
				Type: "segment_voided",
				At:   voidedAt,
				Payload: SegmentVoidedPayload{
					Target:        req.Target.Target,
					SchemaVersion: storeEventSchemaVersion,
					SegmentID:     segment.ID,
					Branch:        segment.Branch,
					Head:          segment.Head,
					Reason:        reason,
					ReasonDetail:  req.ReasonDetail,
					By:            by,
					NextBase:      req.FinalNextBase,
				},
			})
		}
		outcome.VoidedSegments = append(outcome.VoidedSegments, segment.ID)
	}

	target.NextBase = req.FinalNextBase
	if err := s.updateTarget(tx, target); err != nil {
		return fail(fmt.Errorf("update target %s/%s next_base: %w", repo, req.Target.Target, err))
	}
	return outcome, nil
}

func writeVoidActions(tx *gorm.DB, s *store, repo, target string, createdAt time.Time, segment segmentRow) ([]int64, error) {
	actionIDs := []int64{}
	if segment.CheckPR != nil {
		intent, err := json.Marshal(closeCheckRequestIntent{
			Number: *segment.CheckPR,
			Branch: segment.Branch,
			Head:   segment.Head,
		})
		if err != nil {
			return actionIDs, fmt.Errorf("encode close_check_request intent for segment %d: %w", segment.ID, err)
		}
		id, err := s.insertAction(tx, actionRow{
			Repo:    repo,
			Target:  target,
			Kind:    "close_check_request",
			Intent:  string(intent),
			Status:  "pending",
			Created: createdAt,
		})
		if err != nil {
			return actionIDs, fmt.Errorf("insert close_check_request action for segment %d: %w", segment.ID, err)
		}
		actionIDs = append(actionIDs, id)
	}
	runs, err := s.runsForSegment(tx, segment.ID)
	if err != nil {
		return actionIDs, fmt.Errorf("list runs for segment %d: %w", segment.ID, err)
	}
	for _, run := range runs {
		if run.Ended != nil {
			continue
		}
		intent, err := json.Marshal(cancelRunIntent{
			RunID:     run.GitHubRunID,
			SegmentID: segment.ID,
		})
		if err != nil {
			return actionIDs, fmt.Errorf("encode cancel_run intent for run %d: %w", run.GitHubRunID, err)
		}
		id, err := s.insertAction(tx, actionRow{
			Repo:    repo,
			Target:  target,
			Kind:    "cancel_run",
			Intent:  string(intent),
			Status:  "pending",
			Created: createdAt,
		})
		if err != nil {
			return actionIDs, fmt.Errorf("insert cancel_run action for run %d: %w", run.GitHubRunID, err)
		}
		actionIDs = append(actionIDs, id)
	}
	return actionIDs, nil
}

func ctxErr(ctx context.Context) error {
	if ctx == nil {
		return nil
	}
	return ctx.Err()
}
