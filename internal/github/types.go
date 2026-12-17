// Package github provides the GitHub REST client used by train.
package github

import (
	"context"
	"time"
)

// Client is the GitHub API surface used by train, bound to one target for request budget accounting.
type Client interface {
	// BranchHead returns the remote head SHA of branch.
	BranchHead(ctx context.Context, branch string) (string, error)
	// CheckRuns returns the check-runs on sha matching filter, or all when filter is empty.
	CheckRuns(ctx context.Context, sha string, filter CheckFilter) ([]CheckRun, error)
	// CommitStatuses returns the commit statuses on sha matching contexts, or all when contexts is empty.
	CommitStatuses(ctx context.Context, sha string, contexts []string) ([]CommitStatus, error)
	// WorkflowRuns returns the workflow runs triggered by sha that satisfy filter.
	WorkflowRuns(ctx context.Context, sha string, filter RunFilter) ([]WorkflowRun, error)
	// WorkflowRun returns the workflow run with the given ID.
	WorkflowRun(ctx context.Context, runID int64) (WorkflowRun, error)
	// WorkflowRunAttempt returns the given attempt of the workflow run with the given ID.
	WorkflowRunAttempt(ctx context.Context, runID int64, attempt int) (WorkflowRun, error)
	// RunJobs returns every job of the workflow run with the given ID.
	RunJobs(ctx context.Context, runID int64) ([]Job, error)
	// InProgressJobs returns the number of hosted jobs that are queued or in progress.
	InProgressJobs(ctx context.Context) (int, error)
	// JobLog returns up to the trailing maxBytes of the log of jobID.
	JobLog(ctx context.Context, jobID int64, maxBytes int64) (string, error)
	// RequiredChecks returns the required checks declared for branch.
	RequiredChecks(ctx context.Context, branch string) (RequiredChecks, error)
	// Runners returns the runner summary filtered by labels.
	Runners(ctx context.Context, labels []string) (RunnerStatus, error)

	// EnsureCheckRequest finds or creates the pull request for req and verifies its head and base.
	EnsureCheckRequest(ctx context.Context, req CheckRequest) (CheckRequestRef, error)
	// CloseCheckRequest closes the pull request number; a missing pull request succeeds.
	CloseCheckRequest(ctx context.Context, number int) error
	// DeleteBranch deletes the remote branch; a missing branch succeeds.
	DeleteBranch(ctx context.Context, branch string) error
	// CompareCommits returns how head relates to base.
	CompareCommits(ctx context.Context, base, head string) (CommitRelation, error)
	// UpdateRef fast-forwards branch to sha without force; a non-fast-forward
	// fails with Conflict. Errors after an unknown attempt carry
	// MayHaveSucceeded; context errors are returned as-is and must be treated as
	// an unknown outcome.
	UpdateRef(ctx context.Context, branch, sha string) error
	// RerunFailedJobs reruns the failed jobs of runID.
	RerunFailedJobs(ctx context.Context, runID int64) (Rerun, error)
	// CancelRun cancels the workflow run runID; a missing or finished run succeeds.
	CancelRun(ctx context.Context, runID int64) error
}

// Factory shares one HTTP client, ETag cache, rate-limit gate and global
// budget across targets; View returns a Client view bound to one target with a
// fresh per-tick request budget counter.
type Factory interface {
	// View returns a Client bound to target with a fresh per-tick budget counter.
	View(target string) Client
}

// TokenSource supplies the bearer token for each request.
type TokenSource interface {
	// Token returns the current token; an error or empty token is reported as Auth.
	Token(ctx context.Context) (string, error)
}

// CheckFilter narrows check-run reads to required-check identities. An empty Checks returns all check-runs.
type CheckFilter struct {
	// Checks are the required-check identities to match.
	Checks []RequiredCheck
}

// RunFilter narrows workflow-run reads. Non-empty conditions must all hold; empty conditions do not restrict.
type RunFilter struct {
	// PullRequests matches runs whose pull request list contains any of these numbers.
	PullRequests []int
	// Events matches runs whose event is one of these names.
	Events []string
	// CheckSuites matches runs whose check suite ID is one of these IDs.
	CheckSuites []int64
}

// CheckRun is a check-run on a commit. Status and Conclusion are returned as GitHub reports them.
type CheckRun struct {
	// ID is the check-run identifier.
	ID int64
	// Name is the check-run name.
	Name string
	// Status is the raw GitHub status.
	Status string
	// Conclusion is the raw GitHub conclusion.
	Conclusion string
	// AppID is the GitHub App that created the check-run.
	AppID int64
	// CheckSuiteID is the check suite the check-run belongs to.
	CheckSuiteID int64
	// HeadSHA is the commit the check-run ran on.
	HeadSHA string
	// StartedAt is when the check-run started; zero when not provided.
	StartedAt time.Time
	// CompletedAt is when the check-run completed; zero when not provided.
	CompletedAt time.Time
	// DetailsURL links to the check-run details.
	DetailsURL string
	// Output is the check-run summary output.
	Output CheckRunOutput
}

// CheckRunOutput is the title and summary a check-run reports.
type CheckRunOutput struct {
	// Title is the output title.
	Title string
	// Summary is the output summary.
	Summary string
}

// CommitStatus is a commit status on a commit.
type CommitStatus struct {
	// Context is the status context name.
	Context string
	// State is the raw GitHub state.
	State string
	// Description describes the status.
	Description string
	// TargetURL links to the status target.
	TargetURL string
	// CreatedAt is when the status was created; zero when not provided.
	CreatedAt time.Time
}

// WorkflowRun is a GitHub Actions workflow run.
type WorkflowRun struct {
	// ID is the workflow run identifier.
	ID int64
	// Name is the workflow run name.
	Name string
	// Event is the event that triggered the run.
	Event string
	// Status is the raw GitHub status.
	Status string
	// Conclusion is the raw GitHub conclusion.
	Conclusion string
	// HeadSHA is the commit the run ran on.
	HeadSHA string
	// HeadBranch is the branch that triggered the run; empty when GitHub did not provide it.
	HeadBranch string
	// CheckSuiteID is the check suite associated with the run.
	CheckSuiteID int64
	// RunAttempt is the run attempt number.
	RunAttempt int
	// StartedAt is the run start time; zero when not provided.
	StartedAt time.Time
	// UpdatedAt is the last update time; zero when not provided.
	UpdatedAt time.Time
	// URL is the run's HTML URL.
	URL string
	// PullRequests are the numbers of pull requests associated with the run.
	PullRequests []int
}

// Job is an execution unit inside a workflow run.
type Job struct {
	// ID is the job identifier.
	ID int64
	// RunID is the workflow run the job belongs to.
	RunID int64
	// Name is the job name.
	Name string
	// Status is the raw GitHub status.
	Status string
	// Conclusion is the raw GitHub conclusion.
	Conclusion string
	// Labels are the runner labels requested by the job.
	Labels []string
	// Steps are the job's steps in order.
	Steps []Step
	// URL is the job's HTML URL.
	URL string
}

// Step is one step of a job.
type Step struct {
	// Name is the step name.
	Name string
	// Status is the raw GitHub status.
	Status string
	// Conclusion is the raw GitHub conclusion.
	Conclusion string
}

// RequiredChecks is the set of status checks required on a branch.
type RequiredChecks struct {
	// All is true when no required checks are declared, so every check counts as required.
	All bool
	// Checks are the declared required checks.
	Checks []RequiredCheck
	// Sources lists the contributing sources: branch_protection and ruleset.
	Sources []string
}

// RequiredCheck identifies a required status check by context name and optional bound app.
type RequiredCheck struct {
	// Context is the check context name.
	Context string
	// AppID is the bound GitHub App, or zero when no app is bound.
	AppID int64
}

// Runner is a self-hosted Actions runner.
type Runner struct {
	// ID is the runner identifier.
	ID int64
	// Name is the runner name.
	Name string
	// Status is online or offline.
	Status string
	// Busy is true while the runner is busy.
	Busy bool
	// Labels are the runner's labels.
	Labels []string
}

// RunnerStatus summarizes online runners by label.
type RunnerStatus struct {
	// Total is the number of online runners.
	Total int
	// ByLabel holds online and busy counts for each counted label.
	ByLabel map[string]LabelCount
}

// LabelCount counts online and busy runners for one label.
type LabelCount struct {
	// Online is the number of online runners with the label.
	Online int
	// Busy is the number of busy runners with the label.
	Busy int
}

// CheckRequest is the input for creating or finding a check request pull request.
type CheckRequest struct {
	// HeadBranch is the merge segment branch used as the pull request head.
	HeadBranch string
	// BaseBranch is the target branch used as the pull request base.
	BaseBranch string
	// Title is the pull request title, opaque to the client.
	Title string
	// Body is the pull request body, opaque to the client.
	Body string
	// HeadSHA is the expected head commit SHA.
	HeadSHA string
}

// CheckRequestRef identifies an existing or newly created check request pull request.
type CheckRequestRef struct {
	// Number is the pull request number.
	Number int
	// URL is the pull request's HTML URL.
	URL string
	// HeadSHA is the pull request head commit SHA.
	HeadSHA string
}

// CommitRelation describes where head sits relative to base.
type CommitRelation string

const (
	// CommitIdentical reports that base and head name the same commit.
	CommitIdentical CommitRelation = "identical"
	// CommitAhead reports that head contains base.
	CommitAhead CommitRelation = "ahead"
	// CommitBehind reports that base contains head.
	CommitBehind CommitRelation = "behind"
	// CommitDiverged reports that neither commit contains the other.
	CommitDiverged CommitRelation = "diverged"
)

// Rerun identifies a workflow run whose failed jobs were requested to rerun.
type Rerun struct {
	// RunID is the workflow run identifier.
	RunID int64
}

// Kind classifies a GitHub API failure.
type Kind string

const (
	// Auth reports invalid or insufficient credentials or permissions.
	Auth Kind = "auth"
	// NotFound reports a missing branch, pull request, run, or log.
	NotFound Kind = "not-found"
	// Conflict reports a concurrent change or non-fast-forward update.
	Conflict Kind = "conflict"
	// BranchProtected reports a branch protection or repository rule rejection.
	BranchProtected Kind = "branch-protected"
	// RateLimited reports a primary or secondary GitHub rate limit.
	RateLimited Kind = "rate-limited"
	// GitHub reports any other GitHub, transport, timeout, or decode failure.
	GitHub Kind = "github-error"
)

// Error is a classified GitHub API failure. It never carries request credentials.
type Error struct {
	// Kind is the failure classification.
	Kind Kind
	// Status is the raw HTTP status code, or zero when no response was received.
	Status int
	// Message describes the failure without credentials or request headers.
	Message string
	// CurrentHead is the observed branch head for conflicts that report one.
	CurrentHead string
	// RetryAfter is the wait before retrying a rate-limited request. An
	// ordinary rate-limit response fills it for a 429 or secondary limit and
	// leaves it zero for a primary limit; a rate-limit wait that ends at the
	// service deadline fills it with the remaining wait until the window opens.
	RetryAfter time.Duration
	// ResetAt is the rate-limit reset time when the response carried a reset
	// header, including secondary responses; it is zero in a rate-limit wait
	// deadline error when only a secondary window applies.
	ResetAt time.Time
	// MayHaveSucceeded is true when a write request's outcome is unknown, as for
	// RerunFailedJobs and UpdateRef.
	MayHaveSucceeded bool
}

// ServiceDeadlineCause is implemented by a context cause that marks the
// service's own operation deadline. A wait for a rate-limit window ended by
// such a cause returns RateLimited with the remaining wait; a caller deadline
// or another cause keeps the ordinary GitHub timeout error.
type ServiceDeadlineCause interface {
	error
	ServiceDeadlineCause()
}
