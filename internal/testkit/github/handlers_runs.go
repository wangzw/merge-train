package github

import (
	"net/http"
	"strconv"
	"strings"
)

func init() {
	registerRoute(http.MethodGet, "/repos/{owner}/{repo}/actions/runs", true, listWorkflowRunsHandler)
	registerRoute(http.MethodGet, "/repos/{owner}/{repo}/actions/runs/{run_id}", false, getWorkflowRunHandler)
	registerRoute(http.MethodGet, "/repos/{owner}/{repo}/actions/runs/{run_id}/attempts/{attempt_number}", false, getWorkflowRunAttemptHandler)
	registerRoute(http.MethodGet, "/repos/{owner}/{repo}/actions/runs/{run_id}/jobs", true, listJobsHandler)
	registerRoute(http.MethodGet, "/repos/{owner}/{repo}/actions/jobs/{job_id}/logs", false, jobLogsHandler)
	registerRoute(http.MethodGet, "/repos/{owner}/{repo}/actions/jobs/{job_id}/logs/content", false, jobLogContentHandler)
	registerRoute(http.MethodPost, "/repos/{owner}/{repo}/actions/runs/{run_id}/rerun-failed-jobs", false, rerunFailedJobsHandler)
	registerRoute(http.MethodPost, "/repos/{owner}/{repo}/actions/runs/{run_id}/cancel", false, cancelRunHandler)
}

type onlinePullRequestRef struct {
	Number int `json:"number"`
}

type onlineWorkflowRun struct {
	ID           int64                  `json:"id"`
	Name         string                 `json:"name"`
	Event        string                 `json:"event"`
	Status       string                 `json:"status"`
	Conclusion   *string                `json:"conclusion"`
	HeadSHA      string                 `json:"head_sha"`
	HeadBranch   *string                `json:"head_branch"`
	CheckSuiteID int64                  `json:"check_suite_id"`
	RunAttempt   int                    `json:"run_attempt"`
	RunStartedAt *string                `json:"run_started_at"`
	UpdatedAt    *string                `json:"updated_at"`
	HTMLURL      string                 `json:"html_url"`
	PullRequests []onlinePullRequestRef `json:"pull_requests"`
}

type onlineStep struct {
	Name       string  `json:"name"`
	Status     string  `json:"status"`
	Conclusion *string `json:"conclusion"`
}

type onlineJob struct {
	ID         int64        `json:"id"`
	RunID      int64        `json:"run_id"`
	Name       string       `json:"name"`
	Status     string       `json:"status"`
	Conclusion *string      `json:"conclusion"`
	Labels     []string     `json:"labels"`
	Steps      []onlineStep `json:"steps"`
	HTMLURL    string       `json:"html_url"`
}

type workflowRunsEnvelope struct {
	TotalCount   int                 `json:"total_count"`
	WorkflowRuns []onlineWorkflowRun `json:"workflow_runs"`
}

type jobsEnvelope struct {
	TotalCount int         `json:"total_count"`
	Jobs       []onlineJob `json:"jobs"`
}

func parsePathID(raw string) (int64, bool) {
	id, err := strconv.ParseInt(raw, 10, 64)
	if err != nil {
		return 0, false
	}
	return id, true
}

func toOnlineWorkflowRun(run WorkflowRun) onlineWorkflowRun {
	pullRequests := make([]onlinePullRequestRef, len(run.PullRequests))
	for i, number := range run.PullRequests {
		pullRequests[i] = onlinePullRequestRef{Number: number}
	}
	return onlineWorkflowRun{
		ID:           run.ID,
		Name:         run.Name,
		Event:        run.Event,
		Status:       run.Status,
		Conclusion:   optionalString(run.Conclusion),
		HeadSHA:      run.HeadSHA,
		HeadBranch:   optionalString(run.HeadBranch),
		CheckSuiteID: run.CheckSuiteID,
		RunAttempt:   run.RunAttempt,
		RunStartedAt: optionalTimestamp(run.StartedAt),
		UpdatedAt:    optionalTimestamp(run.UpdatedAt),
		HTMLURL:      run.URL,
		PullRequests: pullRequests,
	}
}

func toOnlineJobs(jobs []Job) []onlineJob {
	out := make([]onlineJob, len(jobs))
	for i, job := range jobs {
		labels := make([]string, len(job.Labels))
		copy(labels, job.Labels)
		steps := make([]onlineStep, len(job.Steps))
		for j, step := range job.Steps {
			steps[j] = onlineStep{
				Name:       step.Name,
				Status:     step.Status,
				Conclusion: optionalString(step.Conclusion),
			}
		}
		out[i] = onlineJob{
			ID:         job.ID,
			RunID:      job.RunID,
			Name:       job.Name,
			Status:     job.Status,
			Conclusion: optionalString(job.Conclusion),
			Labels:     labels,
			Steps:      steps,
			HTMLURL:    job.URL,
		}
	}
	return out
}

func listWorkflowRunsHandler(f *FakeGitHub, req *routeRequest) routeResponse {
	query := req.HTTP.URL.Query()
	runs := f.store.runsMatching(query.Get("head_sha"), query.Get("event"), query.Get("status"))
	online := make([]onlineWorkflowRun, len(runs))
	for i, run := range runs {
		online[i] = toOnlineWorkflowRun(run)
	}
	return listResponse(online, func(page []onlineWorkflowRun, total int) any {
		return workflowRunsEnvelope{TotalCount: total, WorkflowRuns: page}
	})
}

func getWorkflowRunHandler(f *FakeGitHub, req *routeRequest) routeResponse {
	runID, ok := parsePathID(req.Params["run_id"])
	if !ok {
		return errorResponse(http.StatusNotFound, "Not Found")
	}
	run, found := f.store.runByID(runID)
	if !found {
		return errorResponse(http.StatusNotFound, "Not Found")
	}
	return jsonResponse(http.StatusOK, toOnlineWorkflowRun(run))
}

func getWorkflowRunAttemptHandler(f *FakeGitHub, req *routeRequest) routeResponse {
	runID, ok := parsePathID(req.Params["run_id"])
	if !ok {
		return errorResponse(http.StatusNotFound, "Not Found")
	}
	attempt, err := strconv.Atoi(req.Params["attempt_number"])
	if err != nil {
		return errorResponse(http.StatusNotFound, "Not Found")
	}
	run, found := f.store.runAttemptByID(runID, attempt)
	if !found {
		return errorResponse(http.StatusNotFound, "Not Found")
	}
	return jsonResponse(http.StatusOK, toOnlineWorkflowRun(run))
}

func listJobsHandler(f *FakeGitHub, req *routeRequest) routeResponse {
	runID, ok := parsePathID(req.Params["run_id"])
	if !ok {
		return errorResponse(http.StatusNotFound, "Not Found")
	}
	if _, found := f.store.runByID(runID); !found {
		return errorResponse(http.StatusNotFound, "Not Found")
	}
	online := toOnlineJobs(f.store.jobsFor(runID))
	return listResponse(online, func(page []onlineJob, total int) any {
		return jobsEnvelope{TotalCount: total, Jobs: page}
	})
}

func jobLogsHandler(f *FakeGitHub, req *routeRequest) routeResponse {
	jobID, ok := parsePathID(req.Params["job_id"])
	if !ok {
		return errorResponse(http.StatusGone, "Gone")
	}
	text, exists := f.store.jobLog(jobID)
	if !exists {
		return errorResponse(http.StatusGone, "Gone")
	}
	location := "/repos/" + f.owner + "/" + f.repo + "/actions/jobs/" + strconv.FormatInt(jobID, 10) + "/logs/content"
	response := redirectResponse(location)
	response.ETagSeed = text
	return response
}

func jobLogContentHandler(f *FakeGitHub, req *routeRequest) routeResponse {
	jobID, ok := parsePathID(req.Params["job_id"])
	if !ok {
		return errorResponse(http.StatusGone, "Gone")
	}
	text, exists := f.store.jobLog(jobID)
	if !exists {
		return errorResponse(http.StatusGone, "Gone")
	}
	body := []byte(text)
	if limit, ok := logByteLimit(req.HTTP); ok && int64(len(body)) > limit {
		body = body[len(body)-int(limit):]
	}
	return textResponse(http.StatusOK, "text/plain", body)
}

func logByteLimit(r *http.Request) (int64, bool) {
	var limit int64
	found := false
	if raw := r.URL.Query().Get("max_bytes"); raw != "" {
		if parsed, err := strconv.ParseInt(raw, 10, 64); err == nil && parsed >= 0 {
			limit = parsed
			found = true
		}
	}
	if raw := strings.TrimSpace(r.Header.Get("Range")); raw != "" {
		lower := strings.ToLower(raw)
		if strings.HasPrefix(lower, "bytes=-") {
			suffix := strings.TrimSpace(raw[len("bytes=-"):])
			if parsed, err := strconv.ParseInt(suffix, 10, 64); err == nil && parsed >= 0 {
				if !found || parsed < limit {
					limit = parsed
					found = true
				}
			}
		}
	}
	return limit, found
}

func rerunFailedJobsHandler(f *FakeGitHub, req *routeRequest) routeResponse {
	runID, ok := parsePathID(req.Params["run_id"])
	if !ok {
		return errorResponse(http.StatusNotFound, "Not Found")
	}
	if _, found := f.store.rerunFailedJobs(runID, f.now()); !found {
		return errorResponse(http.StatusNotFound, "Not Found")
	}
	return emptyResponse(http.StatusCreated)
}

func cancelRunHandler(f *FakeGitHub, req *routeRequest) routeResponse {
	runID, ok := parsePathID(req.Params["run_id"])
	if !ok {
		return errorResponse(http.StatusNotFound, "Not Found")
	}
	found, finished := f.store.cancelRun(runID, f.now())
	if !found {
		return errorResponse(http.StatusNotFound, "Not Found")
	}
	if finished {
		return errorResponse(http.StatusConflict, "Cannot cancel a completed run")
	}
	return emptyResponse(http.StatusAccepted)
}
