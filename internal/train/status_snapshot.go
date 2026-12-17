package train

import (
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"gorm.io/gorm"
)

type serviceStatusSource struct {
	svc *Service
}

var _ statusSource = (*serviceStatusSource)(nil)

type resourceBlockedStatusSource interface {
	resourceBlocked(seg segmentRow) (bool, string)
}

var _ resourceBlockedStatusSource = (*serviceStatusSource)(nil)

// Resources returns the arbiter resource view translated to status resources.
func (q *serviceStatusSource) Resources(string) map[string]ResourceStatus {
	if q == nil || q.svc == nil {
		return nil
	}
	arb := q.svc.failureArbiter()
	if arb == nil {
		return defaultStatusSource{cfg: q.svc.cfg}.Resources("")
	}
	view := arb.ResourceView()
	resources := make(map[string]ResourceStatus, len(view))
	for pool, snapshot := range view {
		resources[pool] = resourceStatusFromSnapshot(pool, snapshot)
	}
	return resources
}

func resourceStatusFromSnapshot(pool string, snapshot ResourceSnapshot) ResourceStatus {
	if pool == arbiterHostedPool || snapshot.InProgress != nil {
		return ResourceStatus{
			MaxConcurrentJobs: cloneInt(snapshot.MaxConcurrentJobs),
			InProgress:        copyIntPtr(snapshot.InProgress),
			Pending:           snapshot.Pending,
			Available:         copyIntPtr(snapshot.Available),
		}
	}
	online := snapshot.Online
	busy := snapshot.Busy
	return ResourceStatus{
		Online:    &online,
		Busy:      &busy,
		Pending:   snapshot.Pending,
		Available: copyIntPtr(snapshot.Available),
	}
}

func copyIntPtr(value *int) *int {
	if value == nil {
		return nil
	}
	copied := *value
	return &copied
}

// SegmentRuntime derives persisted failure, protection and pending-check runtime data for one segment from tx.
func (q *serviceStatusSource) SegmentRuntime(tx *gorm.DB, seg segmentRow) (segmentRuntimeInfo, error) {
	if q == nil || q.svc == nil {
		return segmentRuntimeInfo{}, nil
	}
	info := segmentRuntimeInfo{}
	var err error
	if seg.State == "failed" {
		info.Failure, err = q.segmentFailure(tx, seg)
		if err != nil {
			return segmentRuntimeInfo{}, err
		}
	}
	if seg.State == "checking" {
		info.WaitingForCheck, err = q.waitingForCheck(tx, seg)
		if err != nil {
			return segmentRuntimeInfo{}, err
		}
	}
	if seg.State == "passed" {
		info.BranchProtectedDetail, err = q.branchProtectedDetail(tx, seg)
		if err != nil {
			return segmentRuntimeInfo{}, err
		}
	}
	return info, nil
}

// TargetRuntime derives breakage failure details from the persisted target row.
func (q *serviceStatusSource) TargetRuntime(_ *gorm.DB, target targetRow) (targetRuntimeInfo, error) {
	info := targetRuntimeInfo{}
	if target.BrokenAt == nil {
		return info, nil
	}
	raw := strings.TrimSpace(target.BrokenDetail)
	if raw == "" {
		return info, nil
	}
	var checks []FailureCheck
	if err := json.Unmarshal([]byte(raw), &checks); err != nil {
		return info, nil
	}
	if checks == nil {
		checks = []FailureCheck{}
	}
	for i := range checks {
		if checks[i].Tests == nil {
			checks[i].Tests = []string{}
		}
	}
	info.Failing = checks
	if len(checks) == 0 {
		info.BreakageDetail = "broken since " + target.BrokenAt.UTC().Format(time.RFC3339)
	}
	return info, nil
}

func (q *serviceStatusSource) segmentFailure(tx *gorm.DB, seg segmentRow) (*FailureEvidence, error) {
	if q.svc.store == nil || q.svc.db == nil || tx == nil || seg.ID <= 0 {
		return nil, nil
	}
	rows, err := q.svc.store.failuresForSegment(tx, seg.ID)
	if err != nil {
		return nil, err
	}
	if len(rows) == 0 {
		return nil, nil
	}
	runs, err := q.svc.store.runsForSegment(tx, seg.ID)
	if err != nil {
		return nil, err
	}
	runByID := make(map[int64]runRow, len(runs))
	attempts := 1
	for _, run := range runs {
		runByID[run.ID] = run
		if run.RunAttempt > attempts {
			attempts = run.RunAttempt
		}
	}

	diffFiles := []string{}
	for _, row := range rows {
		if parsed := parseFailureDiffFiles(row.DiffFilesJSON); len(parsed) > 0 {
			diffFiles = parsed
			break
		}
	}
	if len(diffFiles) == 0 {
		if parsed := parseFailureDiffFiles(seg.DiffFiles); len(parsed) > 0 {
			diffFiles = parsed
		}
	}
	if diffFiles == nil {
		diffFiles = []string{}
	}
	diffCount := 0
	for _, row := range rows {
		if row.DiffFileCount > diffCount {
			diffCount = row.DiffFileCount
		}
	}
	if diffCount == 0 && len(diffFiles) > 0 {
		diffCount = len(diffFiles)
	}

	type failureAccumulator struct {
		row    failureRecord
		check  FailureCheck
		parsed bool
		tests  []string
		seen   map[string]bool
	}
	order := make([]string, 0)
	byKey := make(map[string]*failureAccumulator)
	for _, row := range rows {
		runPart := "run:-"
		if row.RunID != nil {
			runPart = fmt.Sprintf("run:%d", *row.RunID)
		}
		key := strings.Join([]string{row.Source, row.CheckName, fmt.Sprintf("%d", row.AppID), row.Context, runPart}, "\x00")
		acc := byKey[key]
		if acc == nil {
			acc = &failureAccumulator{row: row, seen: make(map[string]bool)}
			byKey[key] = acc
			order = append(order, key)
		}
		if row.Test != "" && !acc.seen[row.Test] {
			acc.seen[row.Test] = true
			acc.tests = append(acc.tests, row.Test)
		}
		if !acc.parsed && strings.TrimSpace(row.Evidence) != "" {
			var parsed FailureCheck
			if err := json.Unmarshal([]byte(row.Evidence), &parsed); err == nil {
				if parsed.Tests == nil {
					parsed.Tests = []string{}
				}
				acc.check = parsed
				acc.parsed = true
			}
		}
	}

	checks := make([]FailureCheck, 0, len(order))
	for _, key := range order {
		acc := byKey[key]
		check := acc.check
		if !acc.parsed || check.Check == "" {
			check = failureCheckFromRecord(acc.row, runByID)
		}
		if check.Tests == nil {
			check.Tests = []string{}
		}
		seenTests := make(map[string]bool, len(check.Tests))
		for _, test := range check.Tests {
			seenTests[test] = true
		}
		for _, test := range acc.tests {
			if !seenTests[test] {
				seenTests[test] = true
				check.Tests = append(check.Tests, test)
			}
		}
		checks = append(checks, check)
	}
	return &FailureEvidence{
		Checks:        checks,
		DiffFiles:     diffFiles,
		DiffFileCount: diffCount,
		Attempts:      attempts,
	}, nil
}

func parseFailureDiffFiles(raw string) []string {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return nil
	}
	var files []string
	if err := json.Unmarshal([]byte(trimmed), &files); err != nil {
		return nil
	}
	if files == nil {
		return []string{}
	}
	return files
}

func failureCheckFromRecord(row failureRecord, runs map[int64]runRow) FailureCheck {
	check := FailureCheck{
		Check:  row.CheckName,
		AppID:  row.AppID,
		Source: row.Source,
		Tests:  []string{},
	}
	if row.Source == "commit_status" {
		if row.State != "" {
			state := row.State
			check.State = &state
		}
		if row.TargetURL != "" {
			targetURL := row.TargetURL
			check.TargetURL = &targetURL
		}
		return check
	}
	if row.RunID != nil {
		if run, ok := runs[*row.RunID]; ok && run.GitHubRunID > 0 {
			runID := run.GitHubRunID
			check.RunID = &runID
		}
	}
	if row.Job != "" {
		job := row.Job
		check.Job = &job
	}
	if row.Conclusion != "" {
		conclusion := row.Conclusion
		check.Conclusion = &conclusion
	}
	if row.LogURL != "" {
		logURL := row.LogURL
		check.LogURL = &logURL
	}
	return check
}

func (q *serviceStatusSource) waitingForCheck(tx *gorm.DB, seg segmentRow) (string, error) {
	var names []string
	if raw := strings.TrimSpace(seg.CheckWaitNames); raw != "" {
		if err := json.Unmarshal([]byte(raw), &names); err != nil {
			names = nil
		}
	}
	names = uniqueNonEmptyStrings(names)
	if len(names) > 0 || seg.CheckWaitCount > 0 {
		count := seg.CheckWaitCount
		if count < len(names) {
			count = len(names)
		}
		if len(names) > 0 {
			return fmt.Sprintf("%d required checks pending: %s", count, strings.Join(names, ", ")), nil
		}
		return fmt.Sprintf("%d required checks pending", count), nil
	}
	if q.svc.store == nil || q.svc.db == nil || tx == nil || seg.ID <= 0 {
		return "", nil
	}
	runs, err := q.svc.store.runsForSegment(tx, seg.ID)
	if err != nil {
		return "", err
	}
	if len(runs) == 0 {
		return "", nil
	}
	maxAttempt := 0
	for _, run := range runs {
		if run.RunAttempt > maxAttempt {
			maxAttempt = run.RunAttempt
		}
	}
	pendingNames := make([]string, 0)
	seen := make(map[string]bool)
	pendingRuns := 0
	for _, run := range runs {
		if maxAttempt > 0 && run.RunAttempt != maxAttempt {
			continue
		}
		checkRuns, err := q.svc.store.checkRunsForRun(tx, run.ID)
		if err != nil {
			return "", err
		}
		foundPendingCheck := false
		for _, check := range checkRuns {
			if strings.EqualFold(strings.TrimSpace(check.State), "completed") || check.Conclusion != "" {
				continue
			}
			foundPendingCheck = true
			if check.Name != "" && !seen[check.Name] {
				seen[check.Name] = true
				pendingNames = append(pendingNames, check.Name)
			}
		}
		if run.Ended == nil && !foundPendingCheck {
			pendingRuns++
		}
	}
	if len(pendingNames) > 0 {
		return fmt.Sprintf("%d required checks pending: %s", len(pendingNames), strings.Join(pendingNames, ", ")), nil
	}
	if pendingRuns > 0 {
		return fmt.Sprintf("%d required checks pending", pendingRuns), nil
	}
	return "", nil
}

func (q *serviceStatusSource) resourceBlocked(seg segmentRow) (bool, string) {
	arb := q.svc.failureArbiter()
	if arb == nil {
		return false, ""
	}
	arb.mu.Lock()
	defer arb.mu.Unlock()
	key := arbiterSegmentKey{Target: seg.Target, SegmentID: int(seg.ID)}
	if arb.conflicts[key] {
		return true, arbiterPoolConflictDetail
	}
	if arb.hasReservationsLocked(key) {
		return false, ""
	}
	pools := arb.resolvePoolsLocked(segmentCandidate{
		Target:     seg.Target,
		SegmentID:  int(seg.ID),
		Kind:       seg.Kind,
		AcceptedAt: seg.AcceptedAt,
	})
	if arb.poolsConflictLocked(pools) {
		return true, arbiterPoolConflictDetail
	}
	if ok, detail := arb.fitsLocked(pools); !ok {
		return true, detail
	}
	return false, ""
}

func (q *serviceStatusSource) branchProtectedDetail(tx *gorm.DB, seg segmentRow) (string, error) {
	if q.svc.store == nil || q.svc.db == nil || tx == nil || seg.ID <= 0 {
		return "", nil
	}
	repo := seg.Repo
	if repo == "" {
		repo = q.svc.repoKey()
	}
	rows, err := listLandActions(q.svc, tx, repo, seg.Target)
	if err != nil {
		return "", err
	}
	for i := len(rows) - 1; i >= 0; i-- {
		row := rows[i]
		intent, err := decodeActionIntent(row)
		if err != nil {
			continue
		}
		if !landIntentMatches(intent, seg.ID, seg.Head) {
			continue
		}
		if row.Status != string(actionFailed) {
			return "", nil
		}
		result := storedActionResult(row.Result)
		if result.ErrorKind != "branch-protected" {
			return "", nil
		}
		if detail := strings.TrimSpace(result.Error); detail != "" {
			return detail, nil
		}
		return "branch protection rejected the update", nil
	}
	return "", nil
}

func (s *Service) resolveStatusSource() statusSource {
	if s == nil {
		return nil
	}
	if s.statusSource != nil {
		return s.statusSource
	}
	return defaultStatusSource{cfg: s.cfg}
}
