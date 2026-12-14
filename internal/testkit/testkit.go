// Package testkit exposes the external-boundary test doubles, repository
// fixtures and assertion helpers used by merge-train tests.
package testkit

import (
	"testing"
	"time"

	"github.com/wangzw/merge-train/internal/testkit/assert"
	"github.com/wangzw/merge-train/internal/testkit/clock"
	"github.com/wangzw/merge-train/internal/testkit/github"
	"github.com/wangzw/merge-train/internal/testkit/repo"
)

// FakeGitHub is the fake GitHub REST server type.
type FakeGitHub = github.FakeGitHub

// Repo is the sandbox git repository fixture type.
type Repo = repo.Repo

// Clock is the controllable virtual clock type.
type Clock = clock.Clock

// Request is a request recorded by FakeGitHub.
type Request = github.Request

// Fault is a response fault injected into FakeGitHub.
type Fault = github.Fault

// RequiredCheck is a required status check identity.
type RequiredCheck = github.RequiredCheck

// CheckRun is a scripted check-run for one commit head.
type CheckRun = github.CheckRun

// CheckRunOutput is the output block of a check-run.
type CheckRunOutput = github.CheckRunOutput

// Status is a scripted commit status for one commit head.
type Status = github.Status

// WorkflowRun is a scripted workflow run.
type WorkflowRun = github.WorkflowRun

// Job is a scripted workflow job.
type Job = github.Job

// Step is one step of a workflow job.
type Step = github.Step

// Runner is a scripted self-hosted or hosted runner.
type Runner = github.Runner

// HookPoint identifies when a request hook runs relative to handler side effects.
type HookPoint = github.HookPoint

// FakeGitHubConfig configures a FakeGitHub instance.
type FakeGitHubConfig = github.Config

// RepoOption configures NewRepo.
type RepoOption = repo.RepoOption

// Worktree is an independent clone under the sandbox sessions directory.
type Worktree = repo.Worktree

// Event is the event view shared by assertions and test harnesses.
type Event = assert.Event

// NewClock returns a controllable Clock whose virtual time starts at start.
func NewClock(start time.Time) *Clock {
	return clock.NewClock(start)
}

// NewRepo creates a sandbox git repository fixture under opts and fails t when
// git is unavailable or fixture initialization fails.
func NewRepo(t *testing.T, opts ...RepoOption) *Repo {
	t.Helper()
	return repo.NewRepo(t, opts...)
}

// NewFakeGitHub starts a fake GitHub server on a loopback ephemeral port.
func NewFakeGitHub(cfg FakeGitHubConfig) *FakeGitHub {
	return github.New(cfg)
}

// Eventually polls cond until it returns true and fails t when timeout expires.
func Eventually(t *testing.T, timeout time.Duration, cond func() bool) {
	t.Helper()
	assert.Eventually(t, timeout, cond)
}

// RequireEvent fails t unless events contains an event with type typ accepted
// by match. A nil match accepts any event of that type.
func RequireEvent(t *testing.T, events []Event, typ string, match func(Event) bool) {
	t.Helper()
	assert.RequireEvent(t, events, typ, match)
}

// RequireRequests fails t unless the requests recorded by f match want in
// length, order and the non-zero fields of each expected request.
func RequireRequests(t *testing.T, f *FakeGitHub, want []Request) {
	t.Helper()
	assert.RequireRequests(t, f.Requests(), want)
}
