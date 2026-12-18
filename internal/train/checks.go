package train

import (
	"context"
	"fmt"
	"time"

	"github.com/wangzw/merge-train/internal/github"
)

type checkEvaluation struct {
	State        string
	PendingCount int
	PendingNames []string
	Failures     []failedCheck
	Runs         []runObservation
	CheckRuns    []github.CheckRun
	Statuses     []github.CommitStatus
}

type failedCheck struct {
	Source        string
	CheckName     string
	AppID         int64
	CheckRunID    int64
	SuiteID       int64
	WorkflowRunID int64
	CommitContext string
	Conclusion    string
	State         string
	URL           string
	TargetURL     string
	JobName       string
	JobID         int64
	PushRun       bool
}

type runObservation struct {
	Run  github.WorkflowRun
	Jobs []github.Job
	Push bool
}

const (
	checkStateChecking = "checking"
	checkStatePassed   = "passed"
	checkStateFailed   = "failed"
)

type checkOutcome struct {
	pendingName string
	run         github.CheckRun
	hasRun      bool
	status      github.CommitStatus
	hasStatus   bool
}

func evaluateSegmentChecks(ctx context.Context, gh github.Client, required github.RequiredChecks, sha string, pr int, branch string) (checkEvaluation, error) {
	return evaluateChecks(ctx, gh, required, sha, false, pr, branch)
}

func evaluateTargetChecks(ctx context.Context, gh github.Client, required github.RequiredChecks, sha string) (checkEvaluation, error) {
	return evaluateChecks(ctx, gh, required, sha, true, 0, "")
}

func evaluateChecks(ctx context.Context, gh github.Client, required github.RequiredChecks, sha string, target bool, pr int, branch string) (checkEvaluation, error) {
	reqs := uniqueRequiredChecks(required.Checks)
	all := required.All || len(reqs) == 0

	segmentDeclared := !target && !all && branch != ""
	var checkFilter github.CheckFilter
	if !all && !segmentDeclared {
		checkFilter.Checks = reqs
	}
	rawCheckRuns, err := gh.CheckRuns(ctx, sha, checkFilter)
	if err != nil {
		return checkEvaluation{}, err
	}
	if segmentDeclared {
		rawCheckRuns = retainRequiredCheckRuns(rawCheckRuns, reqs)
	}

	var rawStatuses []github.CommitStatus
	if all {
		rawStatuses, err = gh.CommitStatuses(ctx, sha, nil)
		if err != nil {
			return checkEvaluation{}, err
		}
	} else if unbound := unboundRequiredContexts(reqs); len(unbound) > 0 {
		rawStatuses, err = gh.CommitStatuses(ctx, sha, unbound)
		if err != nil {
			return checkEvaluation{}, err
		}
	}

	var segmentRuns []github.WorkflowRun
	if !target && len(rawCheckRuns) > 0 {
		rawSuites := uniqueCheckSuites(rawCheckRuns)
		runs, err := gh.WorkflowRuns(ctx, sha, github.RunFilter{CheckSuites: rawSuites})
		if err != nil {
			return checkEvaluation{}, err
		}
		segmentRuns = runs
		if branch != "" {
			rawCheckRuns = filterCheckRunsForBranch(rawCheckRuns, segmentRuns, branch)
		}
	}

	if all {
		return evaluateAllChecks(ctx, gh, rawCheckRuns, rawStatuses, sha, target, pr, branch, segmentRuns)
	}
	return evaluateDeclaredChecks(ctx, gh, reqs, rawCheckRuns, rawStatuses, sha, target, pr, branch, segmentRuns)
}

func evaluateDeclaredChecks(ctx context.Context, gh github.Client, reqs []github.RequiredCheck, rawCheckRuns []github.CheckRun, rawStatuses []github.CommitStatus, sha string, target bool, pr int, branch string, segmentRuns []github.WorkflowRun) (checkEvaluation, error) {
	unboundSet := make(map[string]bool)
	for _, contextName := range unboundRequiredContexts(reqs) {
		unboundSet[contextName] = true
	}
	var statusByContext map[string]github.CommitStatus
	if len(unboundSet) > 0 {
		statusByContext, _ = selectLatestCommitStatuses(rawStatuses, unboundSet)
	}

	outcomes := make([]checkOutcome, 0, len(reqs))
	var selectedRuns []github.CheckRun
	var selectedStatuses []github.CommitStatus
	seenRuns := make(map[int64]bool)
	seenStatuses := make(map[string]bool)
	for _, req := range reqs {
		run, hasRun := latestCheckRunFor(rawCheckRuns, req)
		var status github.CommitStatus
		hasStatus := false
		if req.AppID == 0 {
			status, hasStatus = statusByContext[req.Context]
		}
		if !hasRun && !hasStatus {
			outcomes = append(outcomes, checkOutcome{pendingName: req.Context})
			continue
		}
		if hasStatus && (!hasRun || status.CreatedAt.After(checkRunEventTime(run))) {
			outcomes = append(outcomes, checkOutcome{status: status, hasStatus: true})
			if !seenStatuses[status.Context] {
				seenStatuses[status.Context] = true
				selectedStatuses = append(selectedStatuses, status)
			}
			continue
		}
		outcomes = append(outcomes, checkOutcome{run: run, hasRun: true})
		if !seenRuns[run.ID] {
			seenRuns[run.ID] = true
			selectedRuns = append(selectedRuns, run)
		}
	}

	var observations []runObservation
	var err error
	if target {
		observations, err = observeCheckRuns(ctx, gh, selectedRuns, sha, target, pr)
	} else {
		observations, err = observeSegmentRuns(ctx, gh, selectedRuns, segmentRuns, pr, branch)
	}
	if err != nil {
		return checkEvaluation{}, err
	}
	ev := checkEvaluation{
		Runs:      observations,
		CheckRuns: selectedRuns,
		Statuses:  selectedStatuses,
	}
	evaluateOutcomes(&ev, outcomes, observations, target)
	return ev, nil
}

func evaluateAllChecks(ctx context.Context, gh github.Client, rawCheckRuns []github.CheckRun, rawStatuses []github.CommitStatus, sha string, target bool, pr int, branch string, segmentRuns []github.WorkflowRun) (checkEvaluation, error) {
	var pushRuns []github.WorkflowRun
	if target {
		allCheckRuns := rawCheckRuns
		rawSuites := uniqueCheckSuites(allCheckRuns)
		if len(rawSuites) == 0 {
			rawCheckRuns = nil
		} else {
			runs, err := gh.WorkflowRuns(ctx, sha, github.RunFilter{Events: []string{"push"}, CheckSuites: rawSuites})
			if err != nil {
				return checkEvaluation{}, err
			}
			rawSuiteSet := make(map[int64]bool, len(rawSuites))
			for _, id := range rawSuites {
				rawSuiteSet[id] = true
			}
			pushSuites := make(map[int64]bool)
			for _, run := range runs {
				if run.Event != "push" || !rawSuiteSet[run.CheckSuiteID] {
					continue
				}
				pushRuns = append(pushRuns, run)
				pushSuites[run.CheckSuiteID] = true
			}
			filtered := make([]github.CheckRun, 0, len(allCheckRuns))
			for _, run := range allCheckRuns {
				if pushSuites[run.CheckSuiteID] {
					filtered = append(filtered, run)
				}
			}
			rawCheckRuns = filtered
		}
	}

	checkRuns := latestCheckRunsByName(rawCheckRuns)
	statusByContext, orderedStatuses := selectLatestCommitStatuses(rawStatuses, nil)

	var selectedRuns []github.CheckRun
	var selectedStatuses []github.CommitStatus
	outcomes := make([]checkOutcome, 0, len(checkRuns)+len(orderedStatuses))
	consumedStatus := make(map[string]bool, len(statusByContext))
	for _, run := range checkRuns {
		if status, ok := statusByContext[run.Name]; ok {
			consumedStatus[run.Name] = true
			if status.CreatedAt.After(checkRunEventTime(run)) {
				selectedStatuses = append(selectedStatuses, status)
				outcomes = append(outcomes, checkOutcome{status: status, hasStatus: true})
			} else {
				selectedRuns = append(selectedRuns, run)
				outcomes = append(outcomes, checkOutcome{run: run, hasRun: true})
			}
			continue
		}
		selectedRuns = append(selectedRuns, run)
		outcomes = append(outcomes, checkOutcome{run: run, hasRun: true})
	}
	for _, status := range orderedStatuses {
		if consumedStatus[status.Context] {
			continue
		}
		selectedStatuses = append(selectedStatuses, status)
		outcomes = append(outcomes, checkOutcome{status: status, hasStatus: true})
	}

	var observations []runObservation
	var err error
	if target {
		selectedSuites := make(map[int64]bool)
		for _, id := range uniqueCheckSuites(selectedRuns) {
			selectedSuites[id] = true
		}
		observations, err = observeRuns(ctx, gh, pushRuns, func(run github.WorkflowRun) bool {
			return run.Event == "push" && selectedSuites[run.CheckSuiteID]
		})
	} else {
		observations, err = observeSegmentRuns(ctx, gh, selectedRuns, segmentRuns, pr, branch)
	}
	if err != nil {
		return checkEvaluation{}, err
	}
	ev := checkEvaluation{
		Runs:      observations,
		CheckRuns: selectedRuns,
		Statuses:  selectedStatuses,
	}
	evaluateOutcomes(&ev, outcomes, observations, target)
	appendPendingWorkflowRuns(&ev, observations)
	return ev, nil
}

func appendPendingWorkflowRuns(ev *checkEvaluation, observations []runObservation) {
	seen := make(map[int64]bool, len(observations))
	for _, observation := range observations {
		run := observation.Run
		if seen[run.ID] {
			continue
		}
		seen[run.ID] = true
		if run.Status == "completed" {
			continue
		}
		name := run.Name
		if name == "" {
			name = fmt.Sprintf("workflow run %d", run.ID)
		}
		ev.PendingNames = append(ev.PendingNames, name)
	}
	if len(ev.PendingNames) > 0 {
		ev.PendingCount = len(ev.PendingNames)
		ev.State = checkStateChecking
	}
}

func evaluateOutcomes(ev *checkEvaluation, outcomes []checkOutcome, observations []runObservation, target bool) {
	for _, outcome := range outcomes {
		switch {
		case outcome.pendingName != "":
			ev.PendingNames = append(ev.PendingNames, outcome.pendingName)
		case outcome.hasRun:
			run := outcome.run
			if run.Status != "completed" {
				ev.PendingNames = append(ev.PendingNames, run.Name)
				continue
			}
			if checkConclusionPasses(run.Conclusion) {
				continue
			}
			ev.Failures = appendFailureUnique(ev.Failures, buildCheckRunFailure(run, observations, target))
		case outcome.hasStatus:
			status := outcome.status
			switch status.State {
			case "success":
			case "failure", "error":
				ev.Failures = appendFailureUnique(ev.Failures, buildCommitStatusFailure(status))
			default:
				ev.PendingNames = append(ev.PendingNames, status.Context)
			}
		}
	}
	ev.PendingCount = len(ev.PendingNames)
	switch {
	case ev.PendingCount > 0:
		ev.State = checkStateChecking
	case len(ev.Failures) > 0:
		ev.State = checkStateFailed
	case len(outcomes) == 0:
		ev.State = checkStateChecking
	default:
		ev.State = checkStatePassed
	}
}

func retainRequiredCheckRuns(runs []github.CheckRun, reqs []github.RequiredCheck) []github.CheckRun {
	retained := make([]github.CheckRun, 0, len(runs))
	for _, run := range runs {
		for _, req := range reqs {
			if run.Name != req.Context {
				continue
			}
			if req.AppID != 0 && run.AppID != req.AppID {
				continue
			}
			retained = append(retained, run)
			break
		}
	}
	return retained
}

func filterCheckRunsForBranch(checkRuns []github.CheckRun, runs []github.WorkflowRun, branch string) []github.CheckRun {
	excluded := make(map[int64]bool)
	for _, run := range runs {
		if run.HeadBranch == "" || run.HeadBranch == branch {
			continue
		}
		excluded[run.CheckSuiteID] = true
	}
	if len(excluded) == 0 {
		return checkRuns
	}
	filtered := make([]github.CheckRun, 0, len(checkRuns))
	for _, checkRun := range checkRuns {
		if excluded[checkRun.CheckSuiteID] {
			continue
		}
		filtered = append(filtered, checkRun)
	}
	return filtered
}

func observeSegmentRuns(ctx context.Context, gh github.Client, checkRuns []github.CheckRun, runs []github.WorkflowRun, pr int, branch string) ([]runObservation, error) {
	if len(checkRuns) == 0 {
		return nil, nil
	}
	allowedSuites := make(map[int64]bool)
	for _, id := range uniqueCheckSuites(checkRuns) {
		allowedSuites[id] = true
	}
	return observeRuns(ctx, gh, runs, func(run github.WorkflowRun) bool {
		if !allowedSuites[run.CheckSuiteID] {
			return false
		}
		if branch != "" && run.HeadBranch != "" && run.HeadBranch != branch {
			return false
		}
		if pr > 0 && !(branch != "" && run.HeadBranch == branch) && !workflowRunHasPullRequest(run, pr) {
			return false
		}
		return true
	})
}

func observeCheckRuns(ctx context.Context, gh github.Client, checkRuns []github.CheckRun, sha string, target bool, pr int) ([]runObservation, error) {
	if len(checkRuns) == 0 {
		return nil, nil
	}
	suites := uniqueCheckSuites(checkRuns)
	filter := github.RunFilter{CheckSuites: suites}
	if target {
		filter.Events = []string{"push"}
	} else if pr > 0 {
		filter.PullRequests = []int{pr}
	}
	runs, err := gh.WorkflowRuns(ctx, sha, filter)
	if err != nil {
		return nil, err
	}
	allowedSuites := make(map[int64]bool, len(suites))
	for _, id := range suites {
		allowedSuites[id] = true
	}
	return observeRuns(ctx, gh, runs, func(run github.WorkflowRun) bool {
		if !allowedSuites[run.CheckSuiteID] {
			return false
		}
		if target {
			return run.Event == "push"
		}
		if pr > 0 {
			return workflowRunHasPullRequest(run, pr)
		}
		return true
	})
}

func observeRuns(ctx context.Context, gh github.Client, runs []github.WorkflowRun, allow func(github.WorkflowRun) bool) ([]runObservation, error) {
	seen := make(map[int64]bool, len(runs))
	var observations []runObservation
	for _, run := range runs {
		if allow != nil && !allow(run) {
			continue
		}
		if seen[run.ID] {
			continue
		}
		seen[run.ID] = true
		jobs, err := gh.RunJobs(ctx, run.ID)
		if err != nil {
			return nil, err
		}
		observations = append(observations, runObservation{Run: run, Jobs: jobs, Push: run.Event == "push"})
	}
	return observations, nil
}

func buildCheckRunFailure(run github.CheckRun, observations []runObservation, target bool) failedCheck {
	failed := failedCheck{
		Source:     "check_run",
		CheckName:  run.Name,
		AppID:      run.AppID,
		CheckRunID: run.ID,
		SuiteID:    run.CheckSuiteID,
		Conclusion: run.Conclusion,
	}
	if !target {
		// Segment evidence keeps the check-run link; target evidence maps only push runs.
		failed.URL = run.DetailsURL
	}
	for _, observation := range observations {
		if observation.Run.CheckSuiteID != run.CheckSuiteID {
			continue
		}
		failed.WorkflowRunID = observation.Run.ID
		failed.PushRun = observation.Push
		for _, job := range observation.Jobs {
			if job.Name != run.Name {
				continue
			}
			failed.JobName = job.Name
			failed.JobID = job.ID
			if job.URL != "" {
				failed.URL = job.URL
			} else if observation.Run.URL != "" {
				failed.URL = observation.Run.URL
			}
			break
		}
		if failed.JobID == 0 && failed.URL == "" && observation.Run.URL != "" {
			failed.URL = observation.Run.URL
		}
		break
	}
	return failed
}

func buildCommitStatusFailure(status github.CommitStatus) failedCheck {
	return failedCheck{
		Source:        "commit_status",
		CheckName:     status.Context,
		CommitContext: status.Context,
		State:         status.State,
		TargetURL:     status.TargetURL,
	}
}

func appendFailureUnique(failures []failedCheck, next failedCheck) []failedCheck {
	for _, existing := range failures {
		if existing.Source != next.Source {
			continue
		}
		if next.Source == "check_run" && existing.CheckRunID == next.CheckRunID {
			return failures
		}
		if next.Source == "commit_status" && existing.CommitContext == next.CommitContext {
			return failures
		}
	}
	return append(failures, next)
}

func checkConclusionPasses(conclusion string) bool {
	switch conclusion {
	case "success", "neutral", "skipped":
		return true
	default:
		return false
	}
}

func uniqueRequiredChecks(checks []github.RequiredCheck) []github.RequiredCheck {
	if len(checks) == 0 {
		return nil
	}
	seen := make(map[github.RequiredCheck]bool, len(checks))
	out := make([]github.RequiredCheck, 0, len(checks))
	for _, check := range checks {
		if seen[check] {
			continue
		}
		seen[check] = true
		out = append(out, check)
	}
	return out
}

func unboundRequiredContexts(reqs []github.RequiredCheck) []string {
	seen := make(map[string]bool, len(reqs))
	var contexts []string
	for _, req := range reqs {
		if req.AppID != 0 || seen[req.Context] {
			continue
		}
		seen[req.Context] = true
		contexts = append(contexts, req.Context)
	}
	return contexts
}

func latestCheckRunFor(runs []github.CheckRun, req github.RequiredCheck) (github.CheckRun, bool) {
	var best github.CheckRun
	found := false
	for _, run := range runs {
		if run.Name != req.Context {
			continue
		}
		if req.AppID != 0 && run.AppID != req.AppID {
			continue
		}
		if !found || checkRunLater(run, best) {
			best = run
			found = true
		}
	}
	return best, found
}

func latestCheckRunsByName(runs []github.CheckRun) []github.CheckRun {
	if len(runs) == 0 {
		return nil
	}
	order := make([]string, 0, len(runs))
	best := make(map[string]github.CheckRun, len(runs))
	for _, run := range runs {
		current, ok := best[run.Name]
		if !ok {
			order = append(order, run.Name)
			best[run.Name] = run
			continue
		}
		if checkRunLater(run, current) {
			best[run.Name] = run
		}
	}
	out := make([]github.CheckRun, 0, len(order))
	for _, name := range order {
		out = append(out, best[name])
	}
	return out
}

func checkRunLater(candidate, current github.CheckRun) bool {
	if candidate.StartedAt.After(current.StartedAt) {
		return true
	}
	if candidate.StartedAt.Equal(current.StartedAt) {
		return candidate.ID > current.ID
	}
	return false
}

func checkRunEventTime(run github.CheckRun) time.Time {
	if run.CompletedAt.After(run.StartedAt) {
		return run.CompletedAt
	}
	return run.StartedAt
}

func selectLatestCommitStatuses(statuses []github.CommitStatus, allowed map[string]bool) (map[string]github.CommitStatus, []github.CommitStatus) {
	if len(statuses) == 0 {
		return nil, nil
	}
	latest := make(map[string]github.CommitStatus, len(statuses))
	var order []string
	for _, status := range statuses {
		if allowed != nil && !allowed[status.Context] {
			continue
		}
		current, ok := latest[status.Context]
		if !ok {
			order = append(order, status.Context)
			latest[status.Context] = status
			continue
		}
		if !status.CreatedAt.Before(current.CreatedAt) {
			latest[status.Context] = status
		}
	}
	if len(order) == 0 {
		return nil, nil
	}
	ordered := make([]github.CommitStatus, 0, len(order))
	for _, contextName := range order {
		ordered = append(ordered, latest[contextName])
	}
	return latest, ordered
}

func uniqueCheckSuites(runs []github.CheckRun) []int64 {
	seen := make(map[int64]bool, len(runs))
	var suites []int64
	for _, run := range runs {
		if seen[run.CheckSuiteID] {
			continue
		}
		seen[run.CheckSuiteID] = true
		suites = append(suites, run.CheckSuiteID)
	}
	return suites
}

func workflowRunHasPullRequest(run github.WorkflowRun, pr int) bool {
	for _, number := range run.PullRequests {
		if number == pr {
			return true
		}
	}
	return false
}
