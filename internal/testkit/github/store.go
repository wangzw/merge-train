package github

import (
	"fmt"
	"sync"
	"time"
)

const syntheticIDBase int64 = 1_000_000_000

type pullRecord struct {
	Number  int
	State   string
	Title   string
	Body    string
	Head    string
	Base    string
	HeadSHA string
	URL     string
	HTMLURL string
}

type store struct {
	mu               sync.Mutex
	protection       map[string][]RequiredCheck
	ruleset          map[string][]RequiredCheck
	pushRestrictions map[string]string
	checks           map[string][]CheckRun
	statuses         map[string][]Status
	runs             []WorkflowRun
	runAttempts      map[int64]map[int]WorkflowRun
	jobs             map[int64][]Job
	jobLogs          map[int64]string
	inProgressJobs   int
	syntheticAt      time.Time
	runners          []Runner
	pulls            []pullRecord
	nextPullNumber   int
}

func newStore() *store {
	return &store{
		protection:       make(map[string][]RequiredCheck),
		ruleset:          make(map[string][]RequiredCheck),
		pushRestrictions: make(map[string]string),
		checks:           make(map[string][]CheckRun),
		statuses:         make(map[string][]Status),
		runAttempts:      make(map[int64]map[int]WorkflowRun),
		jobs:             make(map[int64][]Job),
		jobLogs:          make(map[int64]string),
		nextPullNumber:   1,
	}
}

// SetProtection replaces the branch protection required checks for ref.
func (f *FakeGitHub) SetProtection(ref string, checks ...RequiredCheck) {
	copied := cloneRequiredChecks(checks)
	if copied == nil {
		copied = []RequiredCheck{}
	}
	f.store.mu.Lock()
	f.store.protection[ref] = copied
	f.store.mu.Unlock()
}

// SetRuleset replaces the ruleset required checks for ref.
func (f *FakeGitHub) SetRuleset(ref string, checks ...RequiredCheck) {
	copied := cloneRequiredChecks(checks)
	if copied == nil {
		copied = []RequiredCheck{}
	}
	f.store.mu.Lock()
	f.store.ruleset[ref] = copied
	f.store.mu.Unlock()
}

// SetPushRestriction sets or clears the push restriction rule for ref.
func (f *FakeGitHub) SetPushRestriction(ref string, rule string) {
	f.store.mu.Lock()
	if rule == "" {
		delete(f.store.pushRestrictions, ref)
	} else {
		f.store.pushRestrictions[ref] = rule
	}
	f.store.mu.Unlock()
}

// SetChecks replaces the check-runs scripted for head.
func (f *FakeGitHub) SetChecks(head string, runs ...CheckRun) {
	now := f.clock.Now()
	copied := make([]CheckRun, len(runs))
	for i, run := range runs {
		current := cloneCheckRun(run)
		if current.StartedAt.IsZero() {
			current.StartedAt = now
		}
		if current.Status == "completed" && current.CompletedAt.IsZero() {
			current.CompletedAt = now
		}
		if current.HeadSHA == "" {
			current.HeadSHA = head
		}
		copied[i] = current
	}
	f.store.mu.Lock()
	f.store.checks[head] = copied
	f.store.mu.Unlock()
}

// CompleteCheck completes the check-run identified by checkRunID under head.
func (f *FakeGitHub) CompleteCheck(head string, checkRunID int64, conclusion string) {
	now := f.clock.Now()
	f.store.mu.Lock()
	found := false
	checks := f.store.checks[head]
	for i := range checks {
		if checks[i].ID == checkRunID {
			checks[i].Status = "completed"
			checks[i].Conclusion = conclusion
			checks[i].CompletedAt = now
			f.store.checks[head] = checks
			found = true
			break
		}
	}
	f.store.mu.Unlock()
	if !found {
		f.recordError(fmt.Errorf("check-run %d not found for head %q", checkRunID, head))
	}
}

// SetCommitStatuses replaces the commit statuses scripted for head.
func (f *FakeGitHub) SetCommitStatuses(head string, statuses ...Status) {
	now := f.clock.Now()
	copied := make([]Status, len(statuses))
	for i, status := range statuses {
		current := cloneStatus(status)
		if current.CreatedAt.IsZero() {
			current.CreatedAt = now
		}
		copied[i] = current
	}
	f.store.mu.Lock()
	f.store.statuses[head] = copied
	f.store.mu.Unlock()
}

// SetWorkflowRuns replaces the scripted workflow runs.
func (f *FakeGitHub) SetWorkflowRuns(runs ...WorkflowRun) {
	now := f.clock.Now()
	copied := make([]WorkflowRun, len(runs))
	for i, run := range runs {
		current := cloneWorkflowRun(run)
		if current.StartedAt.IsZero() {
			current.StartedAt = now
		}
		if current.UpdatedAt.IsZero() {
			current.UpdatedAt = now
		}
		copied[i] = current
	}
	f.store.mu.Lock()
	f.store.runs = copied
	f.store.mu.Unlock()
}

// SetJobs replaces the jobs scripted for runID.
func (f *FakeGitHub) SetJobs(runID int64, jobs ...Job) {
	copied := make([]Job, len(jobs))
	for i, job := range jobs {
		copied[i] = cloneJob(job)
	}
	f.store.mu.Lock()
	f.store.jobs[runID] = copied
	f.store.mu.Unlock()
}

// SetJobLog sets the scripted log text for jobID.
func (f *FakeGitHub) SetJobLog(jobID int64, text string) {
	f.store.mu.Lock()
	f.store.jobLogs[jobID] = text
	f.store.mu.Unlock()
}

// SetInProgressJobs sets how many synthetic in-progress jobs and runs exist.
func (f *FakeGitHub) SetInProgressJobs(n int) {
	now := f.clock.Now()
	f.store.mu.Lock()
	if n <= 0 {
		f.store.inProgressJobs = 0
		f.store.syntheticAt = time.Time{}
	} else {
		f.store.inProgressJobs = n
		f.store.syntheticAt = now
	}
	f.store.mu.Unlock()
}

// SetRunners replaces the scripted runners.
func (f *FakeGitHub) SetRunners(runners ...Runner) {
	copied := make([]Runner, len(runners))
	for i, runner := range runners {
		copied[i] = cloneRunner(runner)
	}
	f.store.mu.Lock()
	f.store.runners = copied
	f.store.mu.Unlock()
}

func (s *store) protectionFor(ref string) ([]RequiredCheck, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	checks, ok := s.protection[ref]
	if !ok {
		return nil, false
	}
	return cloneRequiredChecks(checks), true
}

func (s *store) rulesetFor(ref string) []RequiredCheck {
	s.mu.Lock()
	defer s.mu.Unlock()
	checks := cloneRequiredChecks(s.ruleset[ref])
	if checks == nil {
		return []RequiredCheck{}
	}
	return checks
}

func (s *store) pushRestrictionFor(ref string) string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.pushRestrictions[ref]
}

func (s *store) checksFor(head string) []CheckRun {
	s.mu.Lock()
	defer s.mu.Unlock()
	source := s.checks[head]
	if source == nil {
		return nil
	}
	out := make([]CheckRun, len(source))
	for i, run := range source {
		out[i] = cloneCheckRun(run)
	}
	return out
}

func (s *store) statusesFor(head string) []Status {
	s.mu.Lock()
	defer s.mu.Unlock()
	source := s.statuses[head]
	if source == nil {
		return nil
	}
	out := make([]Status, len(source))
	for i, status := range source {
		out[i] = cloneStatus(status)
	}
	return out
}

func (s *store) runsSnapshot() []WorkflowRun {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.runs == nil {
		return nil
	}
	out := make([]WorkflowRun, len(s.runs))
	for i, run := range s.runs {
		out[i] = cloneWorkflowRun(run)
	}
	return out
}

func (s *store) runsMatching(headSHA, event, status string) []WorkflowRun {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]WorkflowRun, 0, len(s.runs)+1)
	for _, run := range s.runs {
		if headSHA != "" && run.HeadSHA != headSHA {
			continue
		}
		if event != "" && run.Event != event {
			continue
		}
		if status != "" && run.Status != status {
			continue
		}
		out = append(out, cloneWorkflowRun(run))
	}
	if status != "" && headSHA == "" && event == "" {
		if run, _, ok := s.syntheticStateLocked(); ok && run.Status == status {
			out = append(out, run)
		}
	}
	return out
}

func (s *store) jobsFor(runID int64) []Job {
	s.mu.Lock()
	defer s.mu.Unlock()
	if run, jobs, ok := s.syntheticStateLocked(); ok && run.ID == runID {
		return jobs
	}
	source := s.jobs[runID]
	if source == nil {
		return nil
	}
	out := make([]Job, len(source))
	for i, job := range source {
		out[i] = cloneJob(job)
	}
	return out
}

func (s *store) jobLog(jobID int64) (string, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	text, ok := s.jobLogs[jobID]
	return text, ok
}

func (s *store) runnersSnapshot() []Runner {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.runners == nil {
		return nil
	}
	out := make([]Runner, len(s.runners))
	for i, runner := range s.runners {
		out[i] = cloneRunner(runner)
	}
	return out
}

func (s *store) runAttemptByID(runID int64, attempt int) (WorkflowRun, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	index := -1
	for i := range s.runs {
		if s.runs[i].ID == runID {
			index = i
			break
		}
	}
	if index >= 0 {
		if attempt == s.runs[index].RunAttempt {
			return cloneWorkflowRun(s.runs[index]), true
		}
		if saved, ok := s.runAttempts[runID][attempt]; ok {
			return cloneWorkflowRun(saved), true
		}
		return WorkflowRun{}, false
	}
	if run, _, ok := s.syntheticStateLocked(); ok && run.ID == runID && run.RunAttempt == attempt {
		return run, true
	}
	return WorkflowRun{}, false
}

func (s *store) runByID(runID int64) (WorkflowRun, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, run := range s.runs {
		if run.ID == runID {
			return cloneWorkflowRun(run), true
		}
	}
	if run, _, ok := s.syntheticStateLocked(); ok && run.ID == runID {
		return run, true
	}
	return WorkflowRun{}, false
}

func (s *store) syntheticIDsLocked(count int) (int64, []int64) {
	used := make(map[int64]struct{}, len(s.runs)+len(s.jobs)+count+1)
	for _, run := range s.runs {
		used[run.ID] = struct{}{}
	}
	for runID, jobs := range s.jobs {
		used[runID] = struct{}{}
		for _, job := range jobs {
			used[job.ID] = struct{}{}
		}
	}
	cursor := syntheticIDBase
	next := func() int64 {
		for {
			if _, taken := used[cursor]; !taken {
				used[cursor] = struct{}{}
				id := cursor
				cursor++
				return id
			}
			cursor++
		}
	}
	runID := next()
	jobIDs := make([]int64, count)
	for i := range jobIDs {
		jobIDs[i] = next()
	}
	return runID, jobIDs
}

func (s *store) syntheticStateLocked() (WorkflowRun, []Job, bool) {
	if s.inProgressJobs <= 0 {
		return WorkflowRun{}, nil, false
	}
	runID, jobIDs := s.syntheticIDsLocked(s.inProgressJobs)
	run := WorkflowRun{
		ID:           runID,
		Name:         "in-progress",
		Status:       "in_progress",
		CheckSuiteID: runID,
		RunAttempt:   1,
		StartedAt:    s.syntheticAt,
		UpdatedAt:    s.syntheticAt,
		PullRequests: []int{},
	}
	jobs := make([]Job, s.inProgressJobs)
	for i := range jobs {
		jobs[i] = Job{
			ID:     jobIDs[i],
			RunID:  runID,
			Name:   fmt.Sprintf("in-progress-%d", i+1),
			Status: "in_progress",
			Labels: []string{},
			Steps:  []Step{},
		}
	}
	return run, jobs, true
}

func (s *store) syntheticState() (WorkflowRun, []Job, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.syntheticStateLocked()
}

func (s *store) rerunFailedJobs(runID int64, now time.Time) (WorkflowRun, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	index := -1
	for i := range s.runs {
		if s.runs[i].ID == runID {
			index = i
			break
		}
	}
	if index < 0 {
		return WorkflowRun{}, false
	}
	if s.runAttempts == nil {
		s.runAttempts = make(map[int64]map[int]WorkflowRun)
	}
	if s.runAttempts[runID] == nil {
		s.runAttempts[runID] = make(map[int]WorkflowRun)
	}
	s.runAttempts[runID][s.runs[index].RunAttempt] = cloneWorkflowRun(s.runs[index])
	s.runs[index].RunAttempt++
	s.runs[index].Status = "queued"
	s.runs[index].Conclusion = ""
	s.runs[index].StartedAt = now
	s.runs[index].UpdatedAt = now
	if jobs, ok := s.jobs[runID]; ok {
		for i := range jobs {
			if isFailedConclusion(jobs[i].Conclusion) {
				jobs[i].Status = "queued"
				jobs[i].Conclusion = ""
			}
		}
		s.jobs[runID] = jobs
	}
	suiteID := s.runs[index].CheckSuiteID
	for head, checks := range s.checks {
		changed := false
		for i := range checks {
			if checks[i].CheckSuiteID == suiteID && isFailedConclusion(checks[i].Conclusion) {
				checks[i].Status = "queued"
				checks[i].Conclusion = ""
				checks[i].CompletedAt = time.Time{}
				checks[i].StartedAt = now
				changed = true
			}
		}
		if changed {
			s.checks[head] = checks
		}
	}
	return cloneWorkflowRun(s.runs[index]), true
}

func (s *store) cancelRun(runID int64, now time.Time) (found bool, finished bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	index := -1
	for i := range s.runs {
		if s.runs[i].ID == runID {
			index = i
			break
		}
	}
	if index < 0 {
		return false, false
	}
	if s.runs[index].Status == "completed" {
		return true, true
	}
	if jobs, ok := s.jobs[runID]; ok {
		for i := range jobs {
			if jobs[i].Status == "in_progress" {
				jobs[i].Status = "completed"
				jobs[i].Conclusion = "cancelled"
			}
		}
		s.jobs[runID] = jobs
	}
	s.runs[index].Status = "completed"
	s.runs[index].Conclusion = "cancelled"
	s.runs[index].UpdatedAt = now
	return true, false
}

func isFailedConclusion(conclusion string) bool {
	switch conclusion {
	case "failure", "timed_out", "cancelled":
		return true
	default:
		return false
	}
}
