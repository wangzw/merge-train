package github

import (
	"bytes"
	"encoding/json"
	"fmt"
	"time"
)

func decodeResponseError(what string, err error) *Error {
	return &Error{Kind: GitHub, Message: fmt.Sprintf("decode %s: %v", what, err)}
}

type githubTimestamp struct {
	time.Time
}

func (t *githubTimestamp) UnmarshalJSON(data []byte) error {
	trimmed := bytes.TrimSpace(data)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		t.Time = time.Time{}
		return nil
	}
	var raw string
	if err := json.Unmarshal(trimmed, &raw); err != nil {
		return err
	}
	if raw == "" {
		t.Time = time.Time{}
		return nil
	}
	parsed, err := time.Parse(time.RFC3339Nano, raw)
	if err != nil {
		return err
	}
	t.Time = parsed
	return nil
}

func decodeBranchHead(body []byte) (string, error) {
	var payload struct {
		Object *struct {
			SHA string `json:"sha"`
		} `json:"object"`
	}
	if err := json.Unmarshal(body, &payload); err != nil {
		return "", decodeResponseError("branch head", err)
	}
	if payload.Object != nil && payload.Object.SHA != "" {
		return payload.Object.SHA, nil
	}
	return "", &Error{Kind: GitHub, Message: "decode branch head: missing object.sha"}
}

type rawCheckRun struct {
	ID          int64           `json:"id"`
	Name        string          `json:"name"`
	Status      string          `json:"status"`
	Conclusion  string          `json:"conclusion"`
	HeadSHA     string          `json:"head_sha"`
	StartedAt   githubTimestamp `json:"started_at"`
	CompletedAt githubTimestamp `json:"completed_at"`
	DetailsURL  string          `json:"details_url"`
	App         *struct {
		ID int64 `json:"id"`
	} `json:"app"`
	CheckSuite *struct {
		ID int64 `json:"id"`
	} `json:"check_suite"`
	Output *struct {
		Title   string `json:"title"`
		Summary string `json:"summary"`
	} `json:"output"`
}

func decodeCheckRunsPage(body []byte) (runs []CheckRun, total int, err error) {
	var payload struct {
		TotalCount int           `json:"total_count"`
		CheckRuns  []rawCheckRun `json:"check_runs"`
	}
	if err := json.Unmarshal(body, &payload); err != nil {
		return nil, 0, decodeResponseError("check runs", err)
	}
	if payload.CheckRuns == nil {
		return nil, payload.TotalCount, nil
	}
	runs = make([]CheckRun, 0, len(payload.CheckRuns))
	for _, item := range payload.CheckRuns {
		run := CheckRun{
			ID:          item.ID,
			Name:        item.Name,
			Status:      item.Status,
			Conclusion:  item.Conclusion,
			HeadSHA:     item.HeadSHA,
			StartedAt:   item.StartedAt.Time,
			CompletedAt: item.CompletedAt.Time,
			DetailsURL:  item.DetailsURL,
		}
		if item.App != nil {
			run.AppID = item.App.ID
		}
		if item.CheckSuite != nil {
			run.CheckSuiteID = item.CheckSuite.ID
		}
		if item.Output != nil {
			run.Output = CheckRunOutput{Title: item.Output.Title, Summary: item.Output.Summary}
		}
		runs = append(runs, run)
	}
	return runs, payload.TotalCount, nil
}

type rawCommitStatus struct {
	ID          int64           `json:"id"`
	Context     string          `json:"context"`
	State       string          `json:"state"`
	Description string          `json:"description"`
	TargetURL   string          `json:"target_url"`
	CreatedAt   githubTimestamp `json:"created_at"`
}

type commitStatusRecord struct {
	status CommitStatus
	id     int64
}

func decodeCommitStatusesRecords(body []byte) ([]commitStatusRecord, error) {
	trimmed := bytes.TrimSpace(body)
	var raw []rawCommitStatus
	switch {
	case len(trimmed) > 0 && trimmed[0] == '[':
		if err := json.Unmarshal(trimmed, &raw); err != nil {
			return nil, decodeResponseError("commit statuses", err)
		}
	case len(trimmed) > 0 && trimmed[0] == '{':
		var payload struct {
			Statuses []rawCommitStatus `json:"statuses"`
		}
		if err := json.Unmarshal(trimmed, &payload); err != nil {
			return nil, decodeResponseError("commit statuses", err)
		}
		raw = payload.Statuses
	default:
		if err := json.Unmarshal(body, &raw); err != nil {
			return nil, decodeResponseError("commit statuses", err)
		}
	}
	if raw == nil {
		return nil, nil
	}
	records := make([]commitStatusRecord, 0, len(raw))
	for _, item := range raw {
		records = append(records, commitStatusRecord{
			id: item.ID,
			status: CommitStatus{
				Context:     item.Context,
				State:       item.State,
				Description: item.Description,
				TargetURL:   item.TargetURL,
				CreatedAt:   item.CreatedAt.Time,
			},
		})
	}
	return records, nil
}

func decodeCommitStatusesPage(body []byte) ([]CommitStatus, error) {
	records, err := decodeCommitStatusesRecords(body)
	if err != nil {
		return nil, err
	}
	if records == nil {
		return nil, nil
	}
	items := make([]CommitStatus, 0, len(records))
	for _, record := range records {
		items = append(items, record.status)
	}
	return items, nil
}

type rawWorkflowRun struct {
	ID           int64           `json:"id"`
	Name         string          `json:"name"`
	Event        string          `json:"event"`
	Status       string          `json:"status"`
	Conclusion   string          `json:"conclusion"`
	HeadSHA      string          `json:"head_sha"`
	HeadBranch   string          `json:"head_branch"`
	CheckSuiteID int64           `json:"check_suite_id"`
	RunAttempt   int             `json:"run_attempt"`
	RunStartedAt githubTimestamp `json:"run_started_at"`
	UpdatedAt    githubTimestamp `json:"updated_at"`
	HTMLURL      string          `json:"html_url"`
	PullRequests []*struct {
		Number int `json:"number"`
	} `json:"pull_requests"`
}

func (r rawWorkflowRun) workflowRun() WorkflowRun {
	run := WorkflowRun{
		ID:           r.ID,
		Name:         r.Name,
		Event:        r.Event,
		Status:       r.Status,
		Conclusion:   r.Conclusion,
		HeadSHA:      r.HeadSHA,
		HeadBranch:   r.HeadBranch,
		CheckSuiteID: r.CheckSuiteID,
		RunAttempt:   r.RunAttempt,
		StartedAt:    r.RunStartedAt.Time,
		UpdatedAt:    r.UpdatedAt.Time,
		URL:          r.HTMLURL,
	}
	if r.PullRequests != nil {
		run.PullRequests = make([]int, 0, len(r.PullRequests))
		for _, pr := range r.PullRequests {
			if pr == nil {
				continue
			}
			run.PullRequests = append(run.PullRequests, pr.Number)
		}
	}
	return run
}

func decodeWorkflowRunsPage(body []byte) ([]WorkflowRun, error) {
	var payload struct {
		WorkflowRuns []rawWorkflowRun `json:"workflow_runs"`
	}
	if err := json.Unmarshal(body, &payload); err != nil {
		return nil, decodeResponseError("workflow runs", err)
	}
	if payload.WorkflowRuns == nil {
		return nil, nil
	}
	runs := make([]WorkflowRun, 0, len(payload.WorkflowRuns))
	for _, item := range payload.WorkflowRuns {
		runs = append(runs, item.workflowRun())
	}
	return runs, nil
}

func decodeWorkflowRun(body []byte) (WorkflowRun, error) {
	var raw rawWorkflowRun
	if err := json.Unmarshal(body, &raw); err != nil {
		return WorkflowRun{}, decodeResponseError("workflow run", err)
	}
	return raw.workflowRun(), nil
}

type rawJob struct {
	ID         int64    `json:"id"`
	RunID      int64    `json:"run_id"`
	Name       string   `json:"name"`
	Status     string   `json:"status"`
	Conclusion string   `json:"conclusion"`
	Labels     []string `json:"labels"`
	Steps      []struct {
		Name       string `json:"name"`
		Status     string `json:"status"`
		Conclusion string `json:"conclusion"`
	} `json:"steps"`
	HTMLURL string `json:"html_url"`
}

func decodeJobsPage(body []byte) ([]Job, error) {
	var payload struct {
		Jobs []rawJob `json:"jobs"`
	}
	if err := json.Unmarshal(body, &payload); err != nil {
		return nil, decodeResponseError("jobs", err)
	}
	if payload.Jobs == nil {
		return nil, nil
	}
	jobs := make([]Job, 0, len(payload.Jobs))
	for _, item := range payload.Jobs {
		job := Job{
			ID:         item.ID,
			RunID:      item.RunID,
			Name:       item.Name,
			Status:     item.Status,
			Conclusion: item.Conclusion,
			Labels:     item.Labels,
			URL:        item.HTMLURL,
		}
		if item.Steps != nil {
			job.Steps = make([]Step, 0, len(item.Steps))
			for _, step := range item.Steps {
				job.Steps = append(job.Steps, Step{
					Name:       step.Name,
					Status:     step.Status,
					Conclusion: step.Conclusion,
				})
			}
		}
		jobs = append(jobs, job)
	}
	return jobs, nil
}

func decodeCheckAppID(id int64) int64 {
	if id < 0 {
		return 0
	}
	return id
}

func decodeIntegrationAppID(id int64) int64 {
	if id <= 0 {
		return 0
	}
	return id
}

func decodeProtectionRequiredChecks(body []byte) (checks []RequiredCheck, declared bool, err error) {
	var payload struct {
		RequiredStatusChecks *struct {
			Contexts []string `json:"contexts"`
			Checks   []struct {
				Context string `json:"context"`
				AppID   int64  `json:"app_id"`
			} `json:"checks"`
		} `json:"required_status_checks"`
	}
	if err := json.Unmarshal(body, &payload); err != nil {
		return nil, false, decodeResponseError("branch protection required checks", err)
	}
	rsc := payload.RequiredStatusChecks
	if rsc == nil {
		return nil, false, nil
	}
	switch {
	case len(rsc.Checks) > 0:
		checks = make([]RequiredCheck, 0, len(rsc.Checks))
		for _, item := range rsc.Checks {
			checks = append(checks, RequiredCheck{Context: item.Context, AppID: decodeCheckAppID(item.AppID)})
		}
	case len(rsc.Contexts) > 0:
		checks = make([]RequiredCheck, 0, len(rsc.Contexts))
		for _, context := range rsc.Contexts {
			checks = append(checks, RequiredCheck{Context: context})
		}
	}
	return checks, true, nil
}

type rawRuleRequiredStatusCheck struct {
	Context       string `json:"context"`
	IntegrationID int64  `json:"integration_id"`
}

type rawRuleParameters struct {
	RequiredStatusChecks []rawRuleRequiredStatusCheck `json:"required_status_checks"`
}

type rawRulesetRule struct {
	Type       string             `json:"type"`
	Parameters *rawRuleParameters `json:"parameters"`
}

func decodeRulesetRequiredChecks(body []byte) (checks []RequiredCheck, declared bool, err error) {
	rules, err := decodeRulesetRules(body)
	if err != nil {
		return nil, false, err
	}
	for _, rule := range rules {
		if rule.Type != "required_status_checks" {
			continue
		}
		declared = true
		if rule.Parameters == nil {
			continue
		}
		for _, item := range rule.Parameters.RequiredStatusChecks {
			checks = append(checks, RequiredCheck{
				Context: item.Context,
				AppID:   decodeIntegrationAppID(item.IntegrationID),
			})
		}
	}
	return checks, declared, nil
}

func decodeRulesetRules(body []byte) ([]rawRulesetRule, error) {
	trimmed := bytes.TrimSpace(body)
	if len(trimmed) == 0 {
		return nil, decodeResponseError("ruleset required checks", fmt.Errorf("empty body"))
	}
	switch trimmed[0] {
	case '[':
		var rules []rawRulesetRule
		if err := json.Unmarshal(trimmed, &rules); err != nil {
			return nil, decodeResponseError("ruleset required checks", err)
		}
		return rules, nil
	case '{':
		var wrapper struct {
			Rules      json.RawMessage    `json:"rules"`
			Type       string             `json:"type"`
			Parameters *rawRuleParameters `json:"parameters"`
		}
		if err := json.Unmarshal(trimmed, &wrapper); err != nil {
			return nil, decodeResponseError("ruleset required checks", err)
		}
		if raw := bytes.TrimSpace(wrapper.Rules); len(raw) > 0 && !bytes.Equal(raw, []byte("null")) {
			var rules []rawRulesetRule
			if err := json.Unmarshal(raw, &rules); err != nil {
				return nil, decodeResponseError("ruleset required checks", err)
			}
			return rules, nil
		}
		if wrapper.Type != "" {
			return []rawRulesetRule{{Type: wrapper.Type, Parameters: wrapper.Parameters}}, nil
		}
		return nil, nil
	default:
		var rules []rawRulesetRule
		if err := json.Unmarshal(trimmed, &rules); err != nil {
			return nil, decodeResponseError("ruleset required checks", err)
		}
		return rules, nil
	}
}

type runnerLabelName string

func (l *runnerLabelName) UnmarshalJSON(data []byte) error {
	trimmed := bytes.TrimSpace(data)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		*l = ""
		return nil
	}
	if trimmed[0] == '"' {
		var raw string
		if err := json.Unmarshal(trimmed, &raw); err != nil {
			return err
		}
		*l = runnerLabelName(raw)
		return nil
	}
	var obj struct {
		Name string `json:"name"`
	}
	if err := json.Unmarshal(trimmed, &obj); err != nil {
		return err
	}
	*l = runnerLabelName(obj.Name)
	return nil
}

type rawRunner struct {
	ID     int64             `json:"id"`
	Name   string            `json:"name"`
	Status string            `json:"status"`
	Busy   bool              `json:"busy"`
	Labels []runnerLabelName `json:"labels"`
}

func decodeRunnersPage(body []byte) ([]Runner, error) {
	var payload struct {
		Runners []rawRunner `json:"runners"`
	}
	if err := json.Unmarshal(body, &payload); err != nil {
		return nil, decodeResponseError("runners", err)
	}
	if payload.Runners == nil {
		return nil, nil
	}
	runners := make([]Runner, 0, len(payload.Runners))
	for _, item := range payload.Runners {
		runner := Runner{
			ID:     item.ID,
			Name:   item.Name,
			Status: item.Status,
			Busy:   item.Busy,
		}
		if item.Labels != nil {
			runner.Labels = make([]string, 0, len(item.Labels))
			for _, label := range item.Labels {
				runner.Labels = append(runner.Labels, string(label))
			}
		}
		runners = append(runners, runner)
	}
	return runners, nil
}

type pullRequest struct {
	Number  int
	URL     string
	State   string
	HeadSHA string
	HeadRef string
	BaseRef string
}

type rawPullRequest struct {
	Number  int    `json:"number"`
	HTMLURL string `json:"html_url"`
	State   string `json:"state"`
	Head    *struct {
		SHA string `json:"sha"`
		Ref string `json:"ref"`
	} `json:"head"`
	Base *struct {
		Ref string `json:"ref"`
	} `json:"base"`
}

func (r rawPullRequest) pullRequest() pullRequest {
	pr := pullRequest{
		Number: r.Number,
		URL:    r.HTMLURL,
		State:  r.State,
	}
	if r.Head != nil {
		pr.HeadSHA = r.Head.SHA
		pr.HeadRef = r.Head.Ref
	}
	if r.Base != nil {
		pr.BaseRef = r.Base.Ref
	}
	return pr
}

func decodeOpenPullRequests(body []byte) ([]pullRequest, error) {
	var raw []*rawPullRequest
	if err := json.Unmarshal(body, &raw); err != nil {
		return nil, decodeResponseError("pull requests", err)
	}
	if raw == nil {
		return nil, nil
	}
	prs := make([]pullRequest, 0, len(raw))
	for _, item := range raw {
		if item == nil {
			continue
		}
		prs = append(prs, item.pullRequest())
	}
	return prs, nil
}

func decodeCreatedPullRequest(body []byte) (pullRequest, error) {
	var raw rawPullRequest
	if err := json.Unmarshal(body, &raw); err != nil {
		return pullRequest{}, decodeResponseError("created pull request", err)
	}
	return raw.pullRequest(), nil
}
