package github

import (
	"context"
	"encoding/json"
	"fmt"
	"net/url"
	"strconv"
)

const maxInProgressRunCount = 200

func (v *clientView) readRunsRepoPath(suffix string) string {
	return fmt.Sprintf("/repos/%s/%s%s",
		url.PathEscape(v.factory.owner),
		url.PathEscape(v.factory.repo),
		suffix)
}

// WorkflowRuns returns the workflow runs triggered by sha that satisfy filter.
func (v *clientView) WorkflowRuns(ctx context.Context, sha string, filter RunFilter) ([]WorkflowRun, error) {
	query := url.Values{}
	query.Set("head_sha", sha)
	if len(filter.Events) == 1 {
		query.Set("event", filter.Events[0])
	}
	var runs []WorkflowRun
	err := v.listJSON(ctx, "WorkflowRuns", v.readRunsRepoPath("/actions/runs"), query, true, func(body []byte) error {
		page, err := decodeWorkflowRunsPage(body)
		if err != nil {
			return err
		}
		runs = append(runs, projectWorkflowRuns(page, sha, filter)...)
		return nil
	})
	if err != nil {
		return nil, err
	}
	return runs, nil
}

// WorkflowRun returns the workflow run with the given ID.
func (v *clientView) WorkflowRun(ctx context.Context, runID int64) (WorkflowRun, error) {
	path := v.readRunsRepoPath("/actions/runs/" + strconv.FormatInt(runID, 10))
	var body json.RawMessage
	if err := v.getJSON(ctx, "WorkflowRun", path, nil, true, &body); err != nil {
		return WorkflowRun{}, err
	}
	return decodeWorkflowRun(body)
}

// WorkflowRunAttempt returns the given attempt of the workflow run with the given ID.
func (v *clientView) WorkflowRunAttempt(ctx context.Context, runID int64, attempt int) (WorkflowRun, error) {
	path := v.readRunsRepoPath("/actions/runs/" + strconv.FormatInt(runID, 10) +
		"/attempts/" + strconv.Itoa(attempt))
	var body json.RawMessage
	if err := v.getJSON(ctx, "WorkflowRunAttempt", path, nil, true, &body); err != nil {
		return WorkflowRun{}, err
	}
	return decodeWorkflowRun(body)
}

// RunJobs returns every job of the workflow run with the given ID.
func (v *clientView) RunJobs(ctx context.Context, runID int64) ([]Job, error) {
	path := v.readRunsRepoPath("/actions/runs/" + strconv.FormatInt(runID, 10) + "/jobs")
	var jobs []Job
	err := v.listJSON(ctx, "RunJobs", path, nil, true, func(body []byte) error {
		page, err := decodeJobsPage(body)
		if err != nil {
			return err
		}
		jobs = append(jobs, page...)
		return nil
	})
	if err != nil {
		return nil, err
	}
	return jobs, nil
}

// JobLog returns up to the trailing maxBytes of the log of jobID.
func (v *clientView) JobLog(ctx context.Context, jobID int64, maxBytes int64) (string, error) {
	path := v.readRunsRepoPath("/actions/jobs/" + strconv.FormatInt(jobID, 10) + "/logs")
	return v.getTail(ctx, "JobLog", path, maxBytes)
}

// InProgressJobs returns the number of hosted jobs that are queued or in progress.
func (v *clientView) InProgressJobs(ctx context.Context) (int, error) {
	runsPath := v.readRunsRepoPath("/actions/runs")
	var runIDs []int64
	seen := make(map[int64]struct{})
	for _, status := range []string{"queued", "in_progress"} {
		query := url.Values{}
		query.Set("status", status)
		err := v.listJSON(ctx, "InProgressJobs", runsPath, query, true, func(body []byte) error {
			runs, err := decodeWorkflowRunsPage(body)
			if err != nil {
				return err
			}
			for _, run := range runs {
				if _, duplicate := seen[run.ID]; duplicate {
					continue
				}
				if len(runIDs) >= maxInProgressRunCount {
					return &Error{Kind: GitHub, Message: "too many active workflow runs"}
				}
				seen[run.ID] = struct{}{}
				runIDs = append(runIDs, run.ID)
			}
			return nil
		})
		if err != nil {
			return 0, err
		}
	}
	total := 0
	for _, runID := range runIDs {
		jobsPath := v.readRunsRepoPath("/actions/runs/" + strconv.FormatInt(runID, 10) + "/jobs")
		err := v.listJSON(ctx, "InProgressJobs", jobsPath, nil, true, func(body []byte) error {
			jobs, err := decodeJobsPage(body)
			if err != nil {
				return err
			}
			total += countHostedActiveJobs(jobs)
			return nil
		})
		if err != nil {
			return 0, err
		}
	}
	return total, nil
}
