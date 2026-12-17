package train

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"gorm.io/gorm"

	"github.com/wangzw/merge-train/internal/problem"
)

const (
	statusBlockedFailurePending       = "failure_pending"
	statusBlockedBranchProtected      = "branch_protected"
	statusBlockedBreakage             = "breakage"
	statusBlockedPaused               = "paused"
	statusBlockedResources            = "resources"
	statusBlockedPredecessorNotLanded = "predecessor_not_landed"
	statusBlockedWaitingForCheck      = "waiting_for_check"
	statusBlockedNone                 = "none"
	statusHostedPool                  = "hosted"
	statusFallbackResourceReason      = "resources unavailable"
	statusFallbackCheckReason         = "required checks pending"
)

type defaultStatusSource struct {
	cfg Config
}

var _ statusSource = defaultStatusSource{}

// Resources returns the default zero-usage resource pools for target.
func (d defaultStatusSource) Resources(string) map[string]ResourceStatus {
	resources := make(map[string]ResourceStatus, 1+len(d.cfg.SelfHostedLabels))
	inProgress := 0
	hosted := ResourceStatus{
		MaxConcurrentJobs: cloneInt(d.cfg.MaxConcurrentJobs),
		InProgress:        &inProgress,
	}
	if d.cfg.MaxConcurrentJobs != nil {
		available := *d.cfg.MaxConcurrentJobs
		hosted.Available = &available
	}
	resources[statusHostedPool] = hosted
	for _, label := range d.cfg.SelfHostedLabels {
		online := 0
		busy := 0
		available := 0
		resources[label] = ResourceStatus{
			Online:    &online,
			Busy:      &busy,
			Pending:   0,
			Available: &available,
		}
	}
	return resources
}

// SegmentRuntime returns zero runtime information for a segment.
func (d defaultStatusSource) SegmentRuntime(*gorm.DB, segmentRow) (segmentRuntimeInfo, error) {
	return segmentRuntimeInfo{}, nil
}

// TargetRuntime returns zero runtime information for a target.
func (d defaultStatusSource) TargetRuntime(*gorm.DB, targetRow) (targetRuntimeInfo, error) {
	return targetRuntimeInfo{}, nil
}

// Status returns the persisted snapshot of one target, registering or
// recovering the target through GitHub when no valid record exists.
func (s *Service) Status(ctx context.Context, in StatusRequest) (StatusResponse, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if s == nil {
		return StatusResponse{}, newInternalProblem(nil, errors.New("train: service is nil"))
	}
	if _, perr := s.actorFor(ctx, in.Target, targetAutoRegister); perr != nil {
		return StatusResponse{}, perr
	}
	response, err := s.statusSnapshotContext(ctx, in.Target)
	if err != nil {
		var pe *problem.Error
		if errors.As(err, &pe) && pe != nil {
			return StatusResponse{}, pe
		}
		if ctxErr := ctx.Err(); ctxErr != nil {
			return StatusResponse{}, contextProblem(s, ctxErr)
		}
		if isContextError(err) {
			return StatusResponse{}, contextProblem(s, err)
		}
		return StatusResponse{}, newStoreProblem(s, "reading status snapshot", err)
	}
	return response, nil
}

func (s *Service) statusSnapshotContext(ctx context.Context, target string) (StatusResponse, error) {
	if s.store == nil || s.db == nil {
		return StatusResponse{}, errors.New("train: database is not configured")
	}
	repo := s.repoKey()
	src := s.resolveStatusSource()

	var (
		row        targetRow
		open       []segmentRow
		targetInfo targetRuntimeInfo
		segInfos   []segmentRuntimeInfo
	)
	err := s.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		var found bool
		var err error
		row, found, err = s.store.targetByKey(tx, repo, target)
		if err != nil {
			return err
		}
		if !found || row.InvalidAt != nil {
			return newNotFoundProblem("target not found", "target is not registered or is invalid")
		}
		targetInfo, err = src.TargetRuntime(tx, row)
		if err != nil {
			return err
		}
		open, err = s.store.openSegments(tx, repo, target)
		if err != nil {
			return err
		}
		segInfos = make([]segmentRuntimeInfo, len(open))
		for index, seg := range open {
			segInfos[index], err = src.SegmentRuntime(tx, seg)
			if err != nil {
				return err
			}
		}
		return nil
	}, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return StatusResponse{}, err
	}

	blockedSource, _ := src.(resourceBlockedStatusSource)
	for index, seg := range open {
		if seg.State != "accepted" || segInfos[index].ResourceBlocked || blockedSource == nil {
			continue
		}
		segInfos[index].ResourceBlocked, segInfos[index].ResourceBlockedDetail = blockedSource.resourceBlocked(seg)
	}
	resources := src.Resources(target)
	if resources == nil {
		resources = defaultStatusSource{cfg: s.cfg}.Resources(target)
	}

	nextBase := row.NextBase
	if nextBase == "" {
		if len(open) > 0 {
			nextBase = open[len(open)-1].Head
		} else if row.TargetHead != "" {
			nextBase = row.TargetHead
		} else {
			nextBase = row.LastLandedHead
		}
	}

	segments := make([]SegmentStatus, 0, len(open))
	for index, seg := range open {
		info := segInfos[index]
		blockedBy, blockedDetail := statusBlockedBy(seg, index, open, row, targetInfo, info)
		var failure *FailureEvidence
		if seg.State == "failed" {
			failure = info.Failure
		}
		segments = append(segments, SegmentStatus{
			SegmentID:     seg.ID,
			Kind:          seg.Kind,
			Branch:        seg.Branch,
			Base:          seg.Base,
			Head:          seg.Head,
			State:         seg.State,
			CheckPR:       statusIntCopy(seg.CheckPR),
			Tag:           seg.Tag,
			RequestedBy:   seg.RequestedBy,
			AcceptedAt:    seg.AcceptedAt.UTC(),
			BlockedBy:     blockedBy,
			BlockedDetail: blockedDetail,
			Failure:       failure,
		})
	}

	var broken *BreakageStatus
	if row.BrokenAt != nil {
		failing := make([]FailureCheck, len(targetInfo.Failing))
		copy(failing, targetInfo.Failing)
		broken = &BreakageStatus{
			Since:      row.BrokenAt.UTC(),
			Failing:    failing,
			LastPassed: row.BrokenLastPassed,
		}
	}

	paused := PausedStatus{}
	if row.Paused {
		paused.Paused = true
		paused.Reason = row.PausedReason
		if row.PausedSince != nil {
			paused.Since = row.PausedSince.UTC()
		}
	}

	var observedAt time.Time
	if row.ObservedAt != nil {
		observedAt = row.ObservedAt.UTC()
	}

	return StatusResponse{
		Target:     row.Target,
		TargetHead: row.TargetHead,
		NextBase:   nextBase,
		Segments:   segments,
		Resources:  resources,
		Broken:     broken,
		Paused:     paused,
		ObservedAt: observedAt,
		Cursor:     row.LastCursor,
	}, nil
}

func statusBlockedBy(seg segmentRow, index int, open []segmentRow, target targetRow, targetInfo targetRuntimeInfo, info segmentRuntimeInfo) (string, *string) {
	if seg.State == "failed" {
		return statusBlockedFailurePending, nil
	}
	if seg.State == "passed" && info.BranchProtectedDetail != "" {
		return statusBlockedBranchProtected, statusStringCopy(info.BranchProtectedDetail)
	}
	if target.BrokenAt != nil && seg.State == "accepted" && seg.Kind == "segment" {
		return statusBlockedBreakage, statusStringCopy(statusBreakageDetail(target, targetInfo))
	}
	if target.Paused && statusPausedState(seg.State) {
		return statusBlockedPaused, statusStringCopy(statusPausedDetail(target))
	}
	if seg.State == "accepted" && info.ResourceBlocked {
		detail := info.ResourceBlockedDetail
		if detail == "" {
			detail = statusFallbackResourceReason
		}
		return statusBlockedResources, statusStringCopy(detail)
	}
	if seg.State == "passed" && index > 0 {
		return statusBlockedPredecessorNotLanded, statusStringCopy(strconv.FormatInt(open[index-1].ID, 10))
	}
	if seg.State == "checking" {
		detail := info.WaitingForCheck
		if detail == "" {
			detail = statusFallbackCheckReason
		}
		return statusBlockedWaitingForCheck, statusStringCopy(detail)
	}
	return statusBlockedNone, nil
}

func statusPausedState(state string) bool {
	return state == "accepted" || state == "checking" || state == "passed"
}

func statusPausedDetail(target targetRow) string {
	if target.PausedSince == nil {
		if target.PausedReason != "" {
			return "paused: " + target.PausedReason
		}
		return "paused"
	}
	since := target.PausedSince.UTC().Format(time.RFC3339)
	if target.PausedReason != "" {
		return fmt.Sprintf("paused since %s: %s", since, target.PausedReason)
	}
	return "paused since " + since
}

func statusBreakageDetail(target targetRow, info targetRuntimeInfo) string {
	if info.BreakageDetail != "" {
		return info.BreakageDetail
	}
	since := ""
	if target.BrokenAt != nil {
		since = target.BrokenAt.UTC().Format(time.RFC3339)
	}
	names := make([]string, 0, len(info.Failing))
	for _, check := range info.Failing {
		if check.Check != "" {
			names = append(names, check.Check)
		}
	}
	switch {
	case since != "" && len(names) > 0:
		return fmt.Sprintf("broken since %s: failing %s", since, strings.Join(names, ", "))
	case since != "" && target.BrokenDetail != "":
		return fmt.Sprintf("broken since %s: %s", since, target.BrokenDetail)
	case since != "":
		return "broken since " + since
	case len(names) > 0:
		return "failing " + strings.Join(names, ", ")
	default:
		return target.BrokenDetail
	}
}

func statusStringCopy(value string) *string {
	copied := value
	return &copied
}

func statusIntCopy(value *int) *int {
	if value == nil {
		return nil
	}
	copied := *value
	return &copied
}
