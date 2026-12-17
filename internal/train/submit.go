package train

import (
	"context"
	"database/sql"
	"errors"
	"net/http"
	"strings"
	"time"

	"gorm.io/gorm"

	"github.com/wangzw/merge-train/internal/problem"
)

const (
	submitModeNormal     = "normal"
	submitModeUrgent     = "urgent"
	submitMaxReasonBytes = 1024
	defaultSubmitTimeout = 60 * time.Second
)

func (s *Service) submitTimeLimit() time.Duration {
	if s != nil && s.submitTimeout > 0 {
		return s.submitTimeout
	}
	return defaultSubmitTimeout
}

type submitBranchInFlight struct {
	ID int64
}

type submitUrgentAcceptedPayload struct {
	Target         string  `json:"target,omitempty"`
	SchemaVersion  int     `json:"schema_version,omitempty"`
	SegmentID      int64   `json:"segment_id"`
	Kind           string  `json:"kind"`
	Branch         string  `json:"branch"`
	Base           string  `json:"base"`
	Head           string  `json:"head"`
	Tag            string  `json:"tag,omitempty"`
	RequestedBy    string  `json:"requested_by"`
	Reason         string  `json:"reason"`
	VoidedSegments []int64 `json:"voided_segments"`
}

// Error returns "train: branch is already in flight".
func (e submitBranchInFlight) Error() string {
	return "train: branch is already in flight"
}

// Submit validates and accepts a merge segment for a target.
func (s *Service) Submit(ctx context.Context, in SubmitRequest) (SubmitResponse, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if s == nil {
		return SubmitResponse{}, newInternalProblem(nil, errors.New("train: service is nil"))
	}
	ctx, cancel := context.WithTimeoutCause(ctx, s.submitTimeLimit(), errSubmitTimeLimit)
	defer cancel()
	req := in
	mode, perr := submitNormalizeRequest(&req)
	if perr != nil {
		return SubmitResponse{}, perr
	}
	if !s.cfg.allowsTarget(req.Target) {
		allowed := append([]string(nil), s.cfg.AllowedTargets...)
		return SubmitResponse{}, newInvalidRequestProblem("target is not allowed", problem.Extensions{
			"target":          req.Target,
			"allowed_targets": allowed,
		})
	}
	if strings.HasPrefix(req.Target, "train/") {
		return SubmitResponse{}, newInvalidRequestProblem("target must not start with train/", nil)
	}
	if _, perr := s.actorFor(ctx, req.Target, targetAutoRegister); perr != nil {
		return SubmitResponse{}, perr
	}
	if err := ctxErr(ctx); err != nil {
		if perr := submitTimeLimitProblem(ctx, s, err); perr != nil {
			return SubmitResponse{}, perr
		}
		return SubmitResponse{}, contextProblem(s, err)
	}
	gh := s.githubFor(req.Target)
	if gh == nil {
		return SubmitResponse{}, newProblemError(http.StatusBadGateway, errorCodeGitHubError, "GitHub request failed", "GitHub client is not configured", nil, nil)
	}
	if _, err := gh.BranchHead(ctx, req.Target); err != nil {
		if perr := submitTimeLimitProblem(ctx, s, err); perr != nil {
			return SubmitResponse{}, perr
		}
		return SubmitResponse{}, submitBranchHeadProblem(s, err, "target not found", "target branch does not exist")
	}
	actualHead, branchErr := gh.BranchHead(ctx, req.Branch)

	var facts submitFacts
	err := s.db.Transaction(func(tx *gorm.DB) error {
		var loadErr error
		facts, loadErr = s.loadSubmitFacts(tx, req.Target, req.Branch)
		return loadErr
	}, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		if perr := submitTimeLimitProblem(ctx, s, err); perr != nil {
			return SubmitResponse{}, perr
		}
		if isContextError(err) {
			return SubmitResponse{}, contextProblem(s, err)
		}
		return SubmitResponse{}, newStoreProblem(s, "loading submit facts", err)
	}
	if !facts.Found {
		return SubmitResponse{}, addSubmitBranchInFlight(newNotFoundProblem("target not found", "target is not registered or is invalid"), facts)
	}
	if branchErr != nil {
		if perr := submitTimeLimitProblem(ctx, s, branchErr); perr != nil {
			return SubmitResponse{}, perr
		}
		return SubmitResponse{}, addSubmitBranchInFlight(submitBranchHeadProblem(s, branchErr, "branch not found", "segment branch does not exist"), facts)
	}
	if actualHead != req.Head {
		fields := problem.Extensions{"actual_head": actualHead}
		if facts.SameBranch != nil {
			fields["branch_in_flight"] = facts.SameBranch.ID
		}
		ext := submitConflictFields(mode, facts.Target, facts.Open, fields)
		return SubmitResponse{}, newConflictProblem("head mismatch", "submitted head does not match the remote branch head", ext)
	}
	if !strings.HasPrefix(req.Branch, "train/"+req.Target+"/") || req.Branch == req.Target {
		return SubmitResponse{}, newInvalidRequestProblem("branch must start with train/<target>/ and must not be the target", submitBranchInFlightFields(facts))
	}
	plan, perr := decideSubmit(facts.Target, facts.Open, facts.SameBranch, facts.Undecided, req, mode, s.cfg.TrainCapacity)
	if perr != nil {
		return SubmitResponse{}, perr
	}
	if plan.Replay != nil {
		return submitReplayResponse(facts.Target, facts.Open, *plan.Replay), nil
	}
	if err := s.gitRepo().validateLinear(ctx, req.Base, req.Head); err != nil {
		if perr := submitTimeLimitProblem(ctx, s, err); perr != nil {
			return SubmitResponse{}, perr
		}
		if isContextError(err) {
			return SubmitResponse{}, contextProblem(s, err)
		}
		ext := submitConflictFields(mode, facts.Target, facts.Open, nil)
		switch {
		case errors.Is(err, errNotDescendant):
			return SubmitResponse{}, newConflictProblem("head is not a linear descendant of base", "base must be an ancestor of head", ext)
		case errors.Is(err, errMergeCommit):
			return SubmitResponse{}, newConflictProblem("history contains a merge commit", "base..head must not contain merge commits", ext)
		default:
			if s != nil && s.logger != nil {
				s.logger.Warn("train linear validation failed", "target", req.Target, "error", err)
			}
			return SubmitResponse{}, newProblemError(http.StatusBadGateway, errorCodeGitHubError, "linear validation failed", "could not validate linear history", nil, nil)
		}
	}

	for attempt := 0; attempt < 2; attempt++ {
		resp, err := s.submitWriteAttempt(ctx, req, mode)
		if err == nil {
			return resp, nil
		}
		if errors.Is(err, errActorStopped) {
			continue
		}
		var perr *problem.Error
		if errors.As(err, &perr) && perr != nil {
			return SubmitResponse{}, perr
		}
		if perr := submitTimeLimitProblem(ctx, s, err); perr != nil {
			return SubmitResponse{}, perr
		}
		if isContextError(err) {
			return SubmitResponse{}, contextProblem(s, err)
		}
		return SubmitResponse{}, newStoreProblem(s, "submitting segment", err)
	}
	return SubmitResponse{}, newStoreProblem(s, "submitting segment", errActorStopped)
}

func submitNormalizeRequest(req *SubmitRequest) (string, *problem.Error) {
	if req.Target == "" {
		return "", newInvalidRequestProblem("target is required", nil)
	}
	if req.Branch == "" {
		return "", newInvalidRequestProblem("branch is required", nil)
	}
	if req.Head == "" {
		return "", newInvalidRequestProblem("head is required", nil)
	}
	if !submitIsSHA(req.Head) {
		return "", newInvalidRequestProblem("head must be a 40-character lowercase hex commit SHA", nil)
	}
	if req.Base == "" {
		return "", newInvalidRequestProblem("base is required", nil)
	}
	if !submitIsSHA(req.Base) {
		return "", newInvalidRequestProblem("base must be a 40-character lowercase hex commit SHA", nil)
	}
	if strings.TrimSpace(req.RequestedBy) == "" {
		return "", newInvalidRequestProblem("requested_by is required", nil)
	}
	mode := req.Mode
	if mode == "" {
		mode = submitModeNormal
	}
	switch mode {
	case submitModeNormal, submitModeUrgent:
	default:
		return "", newInvalidRequestProblem("mode must be normal or urgent", nil)
	}
	req.Mode = mode
	return mode, nil
}

func submitIsSHA(value string) bool {
	if len(value) != 40 {
		return false
	}
	for i := 0; i < len(value); i++ {
		c := value[i]
		if (c < '0' || c > '9') && (c < 'a' || c > 'f') {
			return false
		}
	}
	return true
}

func (s *Service) submitWriteAttempt(ctx context.Context, req SubmitRequest, mode string) (SubmitResponse, error) {
	actor, perr := s.actorFor(ctx, req.Target, targetExistingOnly)
	if perr != nil {
		return SubmitResponse{}, perr
	}
	repo := s.repoKey()
	var (
		resp          SubmitResponse
		replayed      bool
		inserted      bool
		latestFacts   submitFacts
		voidedOutcome voidOutcome
	)
	commitFn := func(tx *gorm.DB, b *eventBatch) error {
		if actor.isStopping() {
			return errActorStopped
		}
		now := s.clockNow()
		facts, err := s.loadSubmitFacts(tx, req.Target, req.Branch)
		if err != nil {
			return err
		}
		latestFacts = facts
		if !facts.Found {
			return newNotFoundProblem("target not found", "target is not registered or is invalid")
		}
		plan, perr := decideSubmit(facts.Target, facts.Open, facts.SameBranch, facts.Undecided, req, mode, s.cfg.TrainCapacity)
		if perr != nil {
			return perr
		}
		if plan.Replay != nil {
			resp = submitReplayResponse(facts.Target, facts.Open, *plan.Replay)
			replayed = true
			return nil
		}
		if mode == submitModeNormal {
			seg := segmentRow{
				Repo:        repo,
				Target:      req.Target,
				Branch:      req.Branch,
				Kind:        "segment",
				Base:        req.Base,
				Head:        req.Head,
				Tag:         req.Tag,
				RequestedBy: req.RequestedBy,
				State:       "accepted",
				AcceptedAt:  now,
			}
			if err := s.store.insertSegment(tx, &seg); err != nil {
				return submitInsertError(tx, repo, req.Branch, err)
			}
			inserted = true
			updated := facts.Target
			updated.NextBase = req.Head
			updated.Updated = now
			if err := s.store.updateTarget(tx, updated); err != nil {
				return err
			}
			b.Add(EventDraft{
				Type: "segment_accepted",
				At:   now,
				Payload: SegmentAcceptedPayload{
					Target:        req.Target,
					SchemaVersion: storeEventSchemaVersion,
					SegmentID:     seg.ID,
					Kind:          seg.Kind,
					Branch:        req.Branch,
					Base:          req.Base,
					Head:          req.Head,
					Tag:           req.Tag,
					RequestedBy:   req.RequestedBy,
				},
			})
			updatedOpen := append(append([]segmentRow(nil), facts.Open...), seg)
			resp = SubmitResponse{
				SegmentID:      seg.ID,
				State:          "accepted",
				Position:       openPosition(updatedOpen, seg.ID),
				AcceptedAt:     seg.AcceptedAt.UTC(),
				VoidedSegments: []int64{},
			}
			return nil
		}
		voided := []int64{}
		if plan.VoidFromID > 0 {
			outcome, err := voidSegmentsTx(ctx, tx, s.store, repo, b, voidRequest{
				Target:        facts.Target,
				FromID:        plan.VoidFromID,
				VoidedAt:      now,
				TargetReason:  "urgent_insert",
				NextReason:    "urgent_insert",
				ReasonDetail:  req.Reason,
				By:            req.RequestedBy,
				FinalNextBase: req.Head,
				Why:           req.Reason,
			})
			if err != nil {
				return err
			}
			voidedOutcome = outcome
			if outcome.VoidedSegments != nil {
				voided = outcome.VoidedSegments
			}
		}
		seg := segmentRow{
			Repo:        repo,
			Target:      req.Target,
			Branch:      req.Branch,
			Kind:        "urgent",
			Base:        req.Base,
			Head:        req.Head,
			Tag:         req.Tag,
			RequestedBy: req.RequestedBy,
			State:       "accepted",
			AcceptedAt:  now,
		}
		if err := s.store.insertSegment(tx, &seg); err != nil {
			return submitInsertError(tx, repo, req.Branch, err)
		}
		inserted = true
		updated := facts.Target
		updated.NextBase = req.Head
		updated.Updated = now
		if err := s.store.updateTarget(tx, updated); err != nil {
			return err
		}
		b.Add(EventDraft{
			Type: "segment_accepted",
			At:   now,
			Payload: submitUrgentAcceptedPayload{
				Target:         req.Target,
				SchemaVersion:  storeEventSchemaVersion,
				SegmentID:      seg.ID,
				Kind:           seg.Kind,
				Branch:         req.Branch,
				Base:           req.Base,
				Head:           req.Head,
				Tag:            req.Tag,
				RequestedBy:    req.RequestedBy,
				Reason:         req.Reason,
				VoidedSegments: voided,
			},
		})
		remaining := submitRemainingAfterVoid(facts.Open, plan.VoidFromID)
		updatedOpen := append(append([]segmentRow(nil), remaining...), seg)
		resp = SubmitResponse{
			SegmentID:      seg.ID,
			State:          "accepted",
			Position:       openPosition(updatedOpen, seg.ID),
			AcceptedAt:     seg.AcceptedAt.UTC(),
			VoidedSegments: voided,
		}
		return nil
	}
	post := func(hookCtx context.Context, _ commitResult) error {
		if replayed {
			return nil
		}
		if mode == submitModeUrgent {
			_ = s.runVoidHooks(hookCtx, req.Target, voidedOutcome)
		}
		if inserted {
			s.queueSchedule(hookCtx, actor, resp.SegmentID)
		}
		return nil
	}
	result, err := actor.commitWithHooks(ctx, commitFn, post)
	if err != nil {
		if errors.Is(err, errActorStopped) {
			return SubmitResponse{}, err
		}
		if perr := submitTimeLimitProblem(ctx, s, err); perr != nil {
			return SubmitResponse{}, perr
		}
		return SubmitResponse{}, submitCommitProblem(s, repo, mode, latestFacts.Target, latestFacts.Open, req, err)
	}
	if replayed {
		return resp, nil
	}
	resp.Cursor = result.Cursor
	return resp, nil
}

type submitPlan struct {
	Replay     *segmentRow
	VoidFromID int64
}

type submitFacts struct {
	Target     targetRow
	Found      bool
	Open       []segmentRow
	SameBranch *segmentRow
	Undecided  *segmentRow
}

func (s *Service) loadSubmitFacts(tx *gorm.DB, target, branch string) (submitFacts, error) {
	repo := s.repoKey()
	var facts submitFacts
	row, found, err := s.store.targetByKey(tx, repo, target)
	if err != nil {
		return submitFacts{}, err
	}
	facts.Target = row
	facts.Found = found && row.InvalidAt == nil
	open, err := s.store.openSegments(tx, repo, target)
	if err != nil {
		return submitFacts{}, err
	}
	facts.Open = open
	sameBranch, ok, err := submitOpenSegmentByBranch(tx, repo, branch)
	if err != nil {
		return submitFacts{}, err
	}
	if ok {
		same := sameBranch
		facts.SameBranch = &same
	}
	undecided, _, err := findUnknownLandingSegment(s, tx, repo, target)
	if err != nil {
		return submitFacts{}, err
	}
	if undecided != nil {
		facts.Undecided = undecided
	}
	return facts, nil
}

func decideSubmit(target targetRow, open []segmentRow, sameBranch *segmentRow, undecided *segmentRow, req SubmitRequest, mode string, capacity int) (submitPlan, *problem.Error) {
	wantKind := submitKindForMode(mode)
	if sameBranch != nil {
		inTarget := sameBranch.Repo == target.Repo && sameBranch.Target == target.Target
		if inTarget && sameBranch.Head == req.Head {
			if sameBranch.Kind == wantKind {
				replay := *sameBranch
				return submitPlan{Replay: &replay}, nil
			}
			ext := submitConflictFields(mode, target, open, problem.Extensions{"branch_in_flight": sameBranch.ID})
			return submitPlan{}, newConflictProblem("branch is already in flight", "branch already has an open segment with a different mode", ext)
		}
		ext := submitConflictFields(mode, target, open, problem.Extensions{"branch_in_flight": sameBranch.ID})
		return submitPlan{}, newConflictProblem("branch is already in flight", "branch already has an open segment", ext)
	}

	nextBase := nextBaseFor(target, open)
	if mode == submitModeNormal {
		if req.Base != nextBase {
			ext := submitConflictFields(mode, target, open, problem.Extensions{
				"next_base":           nextBase,
				"current_target_head": target.TargetHead,
			})
			return submitPlan{}, newConflictProblem("base is stale", "base must equal next_base", ext)
		}
		if submitTargetBroken(target) {
			return submitPlan{}, newInvalidStateProblem("target is broken", "target is broken and does not accept normal submissions", nil)
		}
		if target.Paused {
			return submitPlan{}, newInvalidStateProblem("target is paused", "target is paused", nil)
		}
		if len(open) >= capacity {
			ext := submitConflictFields(mode, target, open, problem.Extensions{"capacity": capacity})
			return submitPlan{}, newConflictProblem("train capacity reached", "open segments have reached train_capacity", ext)
		}
		return submitPlan{}, nil
	}

	if strings.TrimSpace(req.Reason) == "" {
		return submitPlan{}, newInvalidRequestProblem("reason is required for urgent mode", nil)
	}
	if len(req.Reason) > submitMaxReasonBytes {
		return submitPlan{}, newInvalidRequestProblem("reason must be at most 1024 bytes", nil)
	}
	if target.Paused {
		return submitPlan{}, newInvalidStateProblem("target is paused", "target is paused", nil)
	}
	insertionIdx := -1
	if req.Base != target.TargetHead {
		insertionIdx = -2
		for i, seg := range open {
			if seg.Head == req.Base {
				insertionIdx = i
				break
			}
		}
		if insertionIdx == -2 {
			ext := submitConflictFields(mode, target, open, problem.Extensions{
				"next_base":     nextBase,
				"insert_points": submitInsertPoints(target, open),
			})
			return submitPlan{}, newConflictProblem("base is not an insert point", "urgent base must be the target head or the head of an open segment", ext)
		}
	}
	remaining := open[:insertionIdx+1]
	if len(remaining)+1 > capacity {
		ext := submitConflictFields(mode, target, open, problem.Extensions{"capacity": capacity})
		return submitPlan{}, newConflictProblem("train capacity reached", "urgent insert would exceed train_capacity", ext)
	}
	if undecided != nil {
		unknownIdx := -1
		for i, seg := range open {
			if seg.ID == undecided.ID {
				unknownIdx = i
				break
			}
		}
		if unknownIdx > insertionIdx {
			return submitPlan{}, urgentLandingUnknownProblem(undecided.ID)
		}
	}
	voidFromID := int64(0)
	if insertionIdx+1 < len(open) {
		voidFromID = open[insertionIdx+1].ID
	}
	return submitPlan{VoidFromID: voidFromID}, nil
}

func submitRemainingAfterVoid(open []segmentRow, voidFromID int64) []segmentRow {
	if voidFromID == 0 {
		return open
	}
	remaining := make([]segmentRow, 0, len(open))
	for _, seg := range open {
		if seg.ID < voidFromID {
			remaining = append(remaining, seg)
		}
	}
	return remaining
}

func submitReplayResponse(target targetRow, open []segmentRow, seg segmentRow) SubmitResponse {
	return SubmitResponse{
		SegmentID:      seg.ID,
		State:          seg.State,
		Position:       openPosition(open, seg.ID),
		AcceptedAt:     seg.AcceptedAt.UTC(),
		VoidedSegments: []int64{},
		Cursor:         target.LastCursor,
	}
}

func submitKindForMode(mode string) string {
	if mode == submitModeUrgent {
		return "urgent"
	}
	return "segment"
}

func submitTargetBroken(target targetRow) bool {
	return target.BrokenAt != nil || target.BrokenHead != ""
}

func submitInsertPoints(target targetRow, open []segmentRow) []string {
	points := make([]string, 0, len(open)+1)
	points = append(points, target.TargetHead)
	for _, seg := range open {
		points = append(points, seg.Head)
	}
	return points
}

func submitBranchInFlightFields(facts submitFacts) problem.Extensions {
	if facts.SameBranch == nil {
		return nil
	}
	return problem.Extensions{"branch_in_flight": facts.SameBranch.ID}
}

func addSubmitBranchInFlight(perr *problem.Error, facts submitFacts) *problem.Error {
	if perr == nil || facts.SameBranch == nil {
		return perr
	}
	ext := make(problem.Extensions, len(perr.Ext)+1)
	for key, value := range perr.Ext {
		ext[key] = value
	}
	ext["branch_in_flight"] = facts.SameBranch.ID
	perr.Ext = ext
	return perr
}

func submitConflictFields(mode string, target targetRow, open []segmentRow, fields problem.Extensions) problem.Extensions {
	var ext problem.Extensions
	if mode == submitModeUrgent {
		ext = problem.Extensions{
			"next_base":     nextBaseFor(target, open),
			"insert_points": submitInsertPoints(target, open),
		}
	}
	for key, value := range fields {
		if ext == nil {
			ext = problem.Extensions{}
		}
		ext[key] = value
	}
	return ext
}

func submitBranchHeadProblem(s *Service, err error, notFoundTitle, notFoundDetail string) *problem.Error {
	if isGitHubNotFound(err) {
		return newNotFoundProblem(notFoundTitle, notFoundDetail)
	}
	if isContextError(err) {
		return githubContextProblem(s, err)
	}
	return problemFromGitHub(err, notFoundDetail, "")
}

func submitOpenSegmentByBranch(db *gorm.DB, repo, branch string) (segmentRow, bool, error) {
	var row segmentRow
	err := db.Table("segments").
		Where("repo = ? AND branch = ? AND ended IS NULL", repo, branch).
		Order("id ASC").
		Take(&row).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return segmentRow{}, false, nil
	}
	if err != nil {
		return segmentRow{}, false, err
	}
	return canonicalSegment(row), true, nil
}

func submitInsertError(tx *gorm.DB, repo, branch string, err error) error {
	if !submitIsUniqueConstraint(err) {
		return err
	}
	existing, ok, queryErr := submitOpenSegmentByBranch(tx, repo, branch)
	if queryErr == nil && ok {
		return submitBranchInFlight{ID: existing.ID}
	}
	return submitBranchInFlight{}
}

func submitIsUniqueConstraint(err error) bool {
	if err == nil {
		return false
	}
	text := strings.ToUpper(err.Error())
	return strings.Contains(text, "UNIQUE CONSTRAINT") || strings.Contains(text, "CONSTRAINT UNIQUE")
}

func submitCommitProblem(s *Service, repo, mode string, target targetRow, open []segmentRow, req SubmitRequest, err error) error {
	var inFlight submitBranchInFlight
	if errors.As(err, &inFlight) {
		id := inFlight.ID
		if id == 0 && s != nil && s.db != nil {
			if existing, ok, queryErr := submitOpenSegmentByBranch(s.db, repo, req.Branch); queryErr == nil && ok {
				id = existing.ID
			}
		}
		ext := submitConflictFields(mode, target, open, problem.Extensions{"branch_in_flight": id})
		return newConflictProblem("branch is already in flight", "branch already has an open segment", ext)
	}
	var perr *problem.Error
	if errors.As(err, &perr) && perr != nil {
		return perr
	}
	if isContextError(err) {
		return contextProblem(s, err)
	}
	return newStoreProblem(s, "committing segment", err)
}
