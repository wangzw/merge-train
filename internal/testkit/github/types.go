// Package github provides an httptest-backed fake GitHub REST server and its
// scripted state for tests.
package github

import (
	"net/http"
	"net/url"
	"time"
)

// RequiredCheck is a required status check identity.
type RequiredCheck struct {
	// Context is the check context name.
	Context string `json:"context"`
	// AppID binds the check to a GitHub App; zero leaves it unbound.
	AppID int64 `json:"app_id"`
}

// CheckRunOutput is the output block of a check-run.
type CheckRunOutput struct {
	// Title is the output title.
	Title string `json:"title"`
	// Summary is the output summary.
	Summary string `json:"summary"`
}

// CheckRun is a scripted check-run for one commit head.
type CheckRun struct {
	// ID is the check-run identifier.
	ID int64 `json:"id"`
	// Name is the check-run name.
	Name string `json:"name"`
	// Status is the raw GitHub status.
	Status string `json:"status"`
	// Conclusion is the raw GitHub conclusion; empty before completion.
	Conclusion string `json:"conclusion"`
	// AppID is the GitHub App identifier.
	AppID int64 `json:"app_id"`
	// CheckSuiteID is the associated check suite identifier.
	CheckSuiteID int64 `json:"check_suite_id"`
	// HeadSHA is the commit head; empty uses the head given to SetChecks.
	HeadSHA string `json:"head_sha"`
	// StartedAt is when the check-run started; zero uses the fake clock.
	StartedAt time.Time `json:"started_at"`
	// CompletedAt is when the check-run completed; zero uses the fake clock when completed.
	CompletedAt time.Time `json:"completed_at"`
	// DetailsURL links to check-run details.
	DetailsURL string `json:"details_url"`
	// Output is the check-run output block.
	Output CheckRunOutput `json:"output"`
}

// Status is a scripted commit status for one commit head.
type Status struct {
	// ID is the status identifier used to break same-time ties; zero leaves it unset.
	ID int64 `json:"id"`
	// Context is the status context name.
	Context string `json:"context"`
	// State is the raw GitHub state.
	State string `json:"state"`
	// Description describes the status.
	Description string `json:"description"`
	// TargetURL links to the status target.
	TargetURL string `json:"target_url"`
	// CreatedAt is when the status was created; zero uses the fake clock.
	CreatedAt time.Time `json:"created_at"`
}

// Step is one step of a workflow job.
type Step struct {
	// Name is the step name.
	Name string `json:"name"`
	// Status is the raw GitHub status.
	Status string `json:"status"`
	// Conclusion is the raw GitHub conclusion.
	Conclusion string `json:"conclusion"`
}

// Job is a scripted workflow job.
type Job struct {
	// ID is the job identifier.
	ID int64 `json:"id"`
	// RunID is the owning workflow run identifier.
	RunID int64 `json:"run_id"`
	// Name is the job name.
	Name string `json:"name"`
	// Status is the raw GitHub status.
	Status string `json:"status"`
	// Conclusion is the raw GitHub conclusion.
	Conclusion string `json:"conclusion"`
	// Labels are the runner labels requested by the job.
	Labels []string `json:"labels"`
	// Steps are the job steps.
	Steps []Step `json:"steps"`
	// URL links to the job page.
	URL string `json:"url"`
}

// WorkflowRun is a scripted workflow run.
type WorkflowRun struct {
	// ID is the workflow run identifier.
	ID int64 `json:"id"`
	// Name is the workflow name.
	Name string `json:"name"`
	// Event is the triggering event.
	Event string `json:"event"`
	// Status is the raw GitHub status.
	Status string `json:"status"`
	// Conclusion is the raw GitHub conclusion.
	Conclusion string `json:"conclusion"`
	// HeadSHA is the commit the run ran on.
	HeadSHA string `json:"head_sha"`
	// HeadBranch is the branch that triggered the run; empty is serialized as null.
	HeadBranch string `json:"head_branch"`
	// CheckSuiteID is the associated check suite identifier.
	CheckSuiteID int64 `json:"check_suite_id"`
	// RunAttempt is the attempt number.
	RunAttempt int `json:"run_attempt"`
	// StartedAt is when the run started; zero uses the fake clock.
	StartedAt time.Time `json:"started_at"`
	// UpdatedAt is when the run was updated; zero uses the fake clock.
	UpdatedAt time.Time `json:"updated_at"`
	// URL links to the run page.
	URL string `json:"url"`
	// PullRequests are the associated pull request numbers.
	PullRequests []int `json:"pull_requests"`
}

// Runner is a scripted self-hosted or hosted runner.
type Runner struct {
	// ID is the runner identifier.
	ID int64 `json:"id"`
	// Name is the runner name.
	Name string `json:"name"`
	// Status is the raw GitHub status.
	Status string `json:"status"`
	// Busy reports whether the runner is executing a job.
	Busy bool `json:"busy"`
	// Labels are the runner labels.
	Labels []string `json:"labels"`
}

// Fault describes a response fault injected for matching requests.
type Fault struct {
	// Endpoint is a "<METHOD> <path-pattern>" spec; empty matches every modelled endpoint.
	Endpoint string
	// Status is the HTTP status to return; zero defaults to 500 for fault responses.
	Status int
	// Body is the response body; empty uses a default fault message.
	Body string
	// Headers are extra response headers.
	Headers map[string]string
	// Times is how many matching requests consume the fault; non-positive means once.
	Times int
	// Delay is waited before the handler runs or the fault responds.
	Delay time.Duration
	// ApplyThenFail runs the handler and its side effect before returning Status.
	ApplyThenFail bool
}

// Request is a recorded HTTP request received by the fake server.
type Request struct {
	// Seq is the arrival sequence number starting at one.
	Seq int
	// Method is the HTTP method.
	Method string
	// Path is the decoded request path.
	Path string
	// Query holds decoded query parameters.
	Query url.Values
	// Headers holds request headers.
	Headers http.Header
	// Body is the request body.
	Body []byte
	// Route is the canonical route template; empty for unmodelled requests.
	Route string
	// Modelled reports whether the request matched a registered route.
	Modelled bool
	// Status is the response status written by the server.
	Status int
	// At is when the request arrived.
	At time.Time
}

// HookPoint identifies when a request hook runs relative to handler side effects.
type HookPoint int

const (
	// HookBefore runs before the endpoint handler mutates state.
	HookBefore HookPoint = iota
	// HookAfter runs after the endpoint handler and before the response is written.
	HookAfter
)

func cloneRequiredChecks(in []RequiredCheck) []RequiredCheck {
	if in == nil {
		return nil
	}
	out := make([]RequiredCheck, len(in))
	copy(out, in)
	return out
}

func cloneCheckRun(in CheckRun) CheckRun {
	return in
}

func cloneStatus(in Status) Status {
	return in
}

func cloneStep(in Step) Step {
	return in
}

func cloneJob(in Job) Job {
	out := in
	if in.Labels != nil {
		out.Labels = append([]string(nil), in.Labels...)
	}
	if in.Steps != nil {
		out.Steps = make([]Step, len(in.Steps))
		for i, step := range in.Steps {
			out.Steps[i] = cloneStep(step)
		}
	}
	return out
}

func cloneWorkflowRun(in WorkflowRun) WorkflowRun {
	out := in
	if in.PullRequests != nil {
		out.PullRequests = append([]int(nil), in.PullRequests...)
	}
	return out
}

func cloneRunner(in Runner) Runner {
	out := in
	if in.Labels != nil {
		out.Labels = append([]string(nil), in.Labels...)
	}
	return out
}

func cloneFault(in Fault) Fault {
	out := in
	if in.Headers != nil {
		out.Headers = make(map[string]string, len(in.Headers))
		for k, v := range in.Headers {
			out.Headers[k] = v
		}
	}
	return out
}

func cloneRequest(in Request) Request {
	out := in
	if in.Query != nil {
		out.Query = make(url.Values, len(in.Query))
		for k, values := range in.Query {
			out.Query[k] = append([]string(nil), values...)
		}
	}
	if in.Headers != nil {
		out.Headers = in.Headers.Clone()
	}
	if in.Body != nil {
		out.Body = append([]byte(nil), in.Body...)
	}
	return out
}

func cloneRequests(in []Request) []Request {
	if in == nil {
		return nil
	}
	out := make([]Request, len(in))
	for i, req := range in {
		out[i] = cloneRequest(req)
	}
	return out
}
