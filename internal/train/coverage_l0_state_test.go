package train

import (
	"reflect"
	"testing"
	"time"

	"github.com/wangzw/merge-train/internal/github"
	"github.com/wangzw/merge-train/internal/problem"
)

func l0TimePtr(t time.Time) *time.Time {
	copied := t.UTC()
	return &copied
}

func l0RequireProblem(t *testing.T, err *problem.Error, status int, code, title, detail string) {
	t.Helper()
	if err == nil {
		t.Fatalf("problem = nil, want status %d type %s title %q detail %q", status, code, title, detail)
	}
	if err.Status != status || err.Type != problem.ProblemTypePrefix+code || err.Title != title || err.Detail != detail {
		t.Fatalf("problem = {status:%d type:%q title:%q detail:%q}, want {status:%d type:%q title:%q detail:%q}",
			err.Status, err.Type, err.Title, err.Detail, status, problem.ProblemTypePrefix+code, title, detail)
	}
}

// TestL0FailedActionGuards checks retry, accept, and cancel guards across open, ended, terminal, and unknown states.
func TestL0FailedActionGuards(t *testing.T) {
	cases := []struct {
		name         string
		state        string
		ended        bool
		wantRetry    bool
		wantAccept   bool
		wantCancel   bool
		cancelTitle  string
		cancelDetail string
	}{
		{name: "accepted open", state: "accepted", wantCancel: true},
		{name: "checking open", state: "checking", wantCancel: true},
		{name: "passed open", state: "passed", wantCancel: true},
		{name: "failed open", state: "failed", wantRetry: true, wantAccept: true, wantCancel: true},
		{name: "failed ended", state: "failed", ended: true, cancelTitle: "segment is not open", cancelDetail: "an ended segment cannot be cancelled"},
		{name: "accepted ended", state: "accepted", ended: true, cancelTitle: "segment is not open", cancelDetail: "an ended segment cannot be cancelled"},
		{name: "landed ended", state: "landed", ended: true, cancelTitle: "segment already landed", cancelDetail: "a landed segment cannot be cancelled"},
		{name: "voided ended", state: "voided", ended: true, cancelTitle: "segment already voided", cancelDetail: "a voided segment cannot be cancelled"},
		{name: "landed without ended", state: "landed", cancelTitle: "segment already landed", cancelDetail: "a landed segment cannot be cancelled"},
		{name: "unknown open", state: "bogus", cancelTitle: "segment is not open", cancelDetail: "the segment is not open"},
		{name: "unknown ended", state: "bogus", ended: true, cancelTitle: "segment is not open", cancelDetail: "the segment is not open"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			seg := segmentRow{State: tc.state}
			if tc.ended {
				seg.Ended = l0TimePtr(time.Date(2026, 12, 15, 9, 0, 0, 0, time.UTC))
			}
			retryErr := retryableSegmentProblem(seg)
			acceptErr := acceptableSegmentProblem(seg)
			cancelErr := cancelSegmentStateProblem(seg)
			if (retryErr == nil) != tc.wantRetry {
				t.Fatalf("retryableSegmentProblem() = %v, want nil=%v", retryErr, tc.wantRetry)
			}
			if (acceptErr == nil) != tc.wantAccept {
				t.Fatalf("acceptableSegmentProblem() = %v, want nil=%v", acceptErr, tc.wantAccept)
			}
			if (cancelErr == nil) != tc.wantCancel {
				t.Fatalf("cancelSegmentStateProblem() = %v, want nil=%v", cancelErr, tc.wantCancel)
			}
			if !tc.wantRetry {
				l0RequireProblem(t, retryErr, 409, errorCodeInvalidState, "segment is not failed", "only failed segments can be retried")
			}
			if !tc.wantAccept {
				l0RequireProblem(t, acceptErr, 409, errorCodeInvalidState, "segment is not failed", "only failed segments can accept a failure")
			}
			if !tc.wantCancel {
				l0RequireProblem(t, cancelErr, 409, errorCodeInvalidState, tc.cancelTitle, tc.cancelDetail)
			}
			if (tc.wantRetry || tc.wantAccept) && !tc.wantCancel {
				t.Fatalf("failed action guards allow retry/accept without cancel for state %q", tc.state)
			}
		})
	}
}

// TestL0RetryTargetGuards checks retry target preconditions and their precedence for invalid, paused, and broken targets.
func TestL0RetryTargetGuards(t *testing.T) {
	now := time.Date(2026, 12, 15, 9, 0, 0, 0, time.UTC)
	cases := []struct {
		name        string
		target      targetRow
		seg         segmentRow
		wantBroken  bool
		wantAllowed bool
		wantTitle   string
		wantDetail  string
	}{
		{name: "healthy normal", target: targetRow{}, seg: segmentRow{Kind: "segment"}, wantAllowed: true},
		{name: "healthy urgent", target: targetRow{}, seg: segmentRow{Kind: "urgent"}, wantAllowed: true},
		{
			name:       "invalid target",
			target:     targetRow{InvalidAt: l0TimePtr(now)},
			seg:        segmentRow{Kind: "segment"},
			wantTitle:  "target is invalid",
			wantDetail: "the target is invalid; the segment cannot be retried",
		},
		{
			name:       "paused target",
			target:     targetRow{Paused: true},
			seg:        segmentRow{Kind: "segment"},
			wantTitle:  "target is paused",
			wantDetail: "a paused target cannot retry a segment",
		},
		{
			name:       "broken via timestamp",
			target:     targetRow{BrokenAt: l0TimePtr(now)},
			seg:        segmentRow{Kind: "segment"},
			wantBroken: true,
			wantTitle:  "target is broken",
			wantDetail: "a broken target can only retry urgent segments",
		},
		{
			name:       "broken via head only",
			target:     targetRow{BrokenHead: "abc123"},
			seg:        segmentRow{Kind: "segment"},
			wantBroken: true,
			wantTitle:  "target is broken",
			wantDetail: "a broken target can only retry urgent segments",
		},
		{
			name:        "broken urgent",
			target:      targetRow{BrokenAt: l0TimePtr(now), BrokenHead: "abc123"},
			seg:         segmentRow{Kind: "urgent"},
			wantBroken:  true,
			wantAllowed: true,
		},
		{
			name:       "invalid precedes paused",
			target:     targetRow{InvalidAt: l0TimePtr(now), Paused: true},
			seg:        segmentRow{Kind: "segment"},
			wantTitle:  "target is invalid",
			wantDetail: "the target is invalid; the segment cannot be retried",
		},
		{
			name:       "paused precedes broken for urgent",
			target:     targetRow{Paused: true, BrokenAt: l0TimePtr(now)},
			seg:        segmentRow{Kind: "urgent"},
			wantBroken: true,
			wantTitle:  "target is paused",
			wantDetail: "a paused target cannot retry a segment",
		},
		{
			name:       "invalid precedes broken for urgent",
			target:     targetRow{InvalidAt: l0TimePtr(now), BrokenHead: "abc123"},
			seg:        segmentRow{Kind: "urgent"},
			wantBroken: true,
			wantTitle:  "target is invalid",
			wantDetail: "the target is invalid; the segment cannot be retried",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := failureTargetBroken(tc.target); got != tc.wantBroken {
				t.Fatalf("failureTargetBroken() = %v, want %v", got, tc.wantBroken)
			}
			err := retryTargetProblem(tc.target, tc.seg)
			if tc.wantAllowed {
				if err != nil {
					t.Fatalf("retryTargetProblem() = %v, want nil", err)
				}
				return
			}
			l0RequireProblem(t, err, 409, errorCodeInvalidState, tc.wantTitle, tc.wantDetail)
		})
	}
}

// TestL0PausedStateScope checks which segment states count as paused when the target pauses.
func TestL0PausedStateScope(t *testing.T) {
	cases := []struct {
		state string
		want  bool
	}{
		{state: "accepted", want: true},
		{state: "checking", want: true},
		{state: "passed", want: true},
		{state: "failed", want: false},
		{state: "landed", want: false},
		{state: "voided", want: false},
		{state: "", want: false},
		{state: "unknown", want: false},
	}
	for _, tc := range cases {
		if got := statusPausedState(tc.state); got != tc.want {
			t.Errorf("statusPausedState(%q) = %v, want %v", tc.state, got, tc.want)
		}
	}
}

// TestL0CheckConclusionPasses checks which completed conclusions count as passing.
func TestL0CheckConclusionPasses(t *testing.T) {
	cases := []struct {
		conclusion string
		want       bool
	}{
		{conclusion: "success", want: true},
		{conclusion: "neutral", want: true},
		{conclusion: "skipped", want: true},
		{conclusion: "failure", want: false},
		{conclusion: "timed_out", want: false},
		{conclusion: "cancelled", want: false},
		{conclusion: "action_required", want: false},
		{conclusion: "startup_failure", want: false},
		{conclusion: "stale", want: false},
		{conclusion: "", want: false},
		{conclusion: "SUCCESS", want: false},
		{conclusion: "successful", want: false},
	}
	for _, tc := range cases {
		if got := checkConclusionPasses(tc.conclusion); got != tc.want {
			t.Errorf("checkConclusionPasses(%q) = %v, want %v", tc.conclusion, got, tc.want)
		}
	}
}

type l0WantFailure struct {
	source     string
	checkName  string
	appID      int64
	checkRunID int64
	context    string
	state      string
	conclusion string
}

// TestL0CheckOutcomeVerdict checks outcome aggregation across pending, passing, and failing checks and commit statuses.
func TestL0CheckOutcomeVerdict(t *testing.T) {
	passingRun := checkOutcome{hasRun: true, run: github.CheckRun{ID: 1, Name: "unit", Status: "completed", Conclusion: "success"}}
	neutralRun := checkOutcome{hasRun: true, run: github.CheckRun{ID: 2, Name: "lint", Status: "completed", Conclusion: "neutral"}}
	skippedRun := checkOutcome{hasRun: true, run: github.CheckRun{ID: 3, Name: "docs", Status: "completed", Conclusion: "skipped"}}
	failingRun := checkOutcome{hasRun: true, run: github.CheckRun{ID: 11, Name: "unit", Status: "completed", Conclusion: "failure", AppID: 501}}
	timedOutRun := checkOutcome{hasRun: true, run: github.CheckRun{ID: 12, Name: "integration", Status: "completed", Conclusion: "timed_out", AppID: 502}}
	emptyConclusionRun := checkOutcome{hasRun: true, run: github.CheckRun{ID: 13, Name: "odd", Status: "completed", Conclusion: ""}}
	inProgressRun := checkOutcome{hasRun: true, run: github.CheckRun{ID: 14, Name: "slow", Status: "in_progress", Conclusion: ""}}
	failedStatus := checkOutcome{hasStatus: true, status: github.CommitStatus{Context: "ci/context", State: "failure", TargetURL: "https://example.test/status"}}
	erroredStatus := checkOutcome{hasStatus: true, status: github.CommitStatus{Context: "ci/error", State: "error"}}
	pendingStatus := checkOutcome{hasStatus: true, status: github.CommitStatus{Context: "ci/pending", State: "pending"}}
	successStatus := checkOutcome{hasStatus: true, status: github.CommitStatus{Context: "ci/ok", State: "success"}}

	cases := []struct {
		name        string
		outcomes    []checkOutcome
		wantState   string
		wantPending []string
		wantFailed  []l0WantFailure
	}{
		{name: "all passing runs", outcomes: []checkOutcome{passingRun, neutralRun, skippedRun}, wantState: checkStatePassed},
		{name: "empty outcomes", outcomes: nil, wantState: checkStateChecking},
		{name: "named pending check", outcomes: []checkOutcome{{pendingName: "lint"}}, wantState: checkStateChecking, wantPending: []string{"lint"}},
		{name: "incomplete run", outcomes: []checkOutcome{inProgressRun}, wantState: checkStateChecking, wantPending: []string{"slow"}},
		{name: "completed failure run", outcomes: []checkOutcome{failingRun}, wantState: checkStateFailed, wantFailed: []l0WantFailure{{source: "check_run", checkName: "unit", appID: 501, checkRunID: 11, conclusion: "failure"}}},
		{name: "completed timed out run", outcomes: []checkOutcome{timedOutRun}, wantState: checkStateFailed, wantFailed: []l0WantFailure{{source: "check_run", checkName: "integration", appID: 502, checkRunID: 12, conclusion: "timed_out"}}},
		{name: "completed empty conclusion", outcomes: []checkOutcome{emptyConclusionRun}, wantState: checkStateFailed, wantFailed: []l0WantFailure{{source: "check_run", checkName: "odd", checkRunID: 13, conclusion: ""}}},
		{name: "successful commit status", outcomes: []checkOutcome{successStatus}, wantState: checkStatePassed},
		{name: "pending commit status", outcomes: []checkOutcome{pendingStatus}, wantState: checkStateChecking, wantPending: []string{"ci/pending"}},
		{name: "failed commit status", outcomes: []checkOutcome{failedStatus}, wantState: checkStateFailed, wantFailed: []l0WantFailure{{source: "commit_status", checkName: "ci/context", context: "ci/context", state: "failure"}}},
		{name: "errored commit status", outcomes: []checkOutcome{erroredStatus}, wantState: checkStateFailed, wantFailed: []l0WantFailure{{source: "commit_status", checkName: "ci/error", context: "ci/error", state: "error"}}},
		{
			name:        "pending dominates failure",
			outcomes:    []checkOutcome{failingRun, pendingStatus},
			wantState:   checkStateChecking,
			wantPending: []string{"ci/pending"},
			wantFailed:  []l0WantFailure{{source: "check_run", checkName: "unit", appID: 501, checkRunID: 11, conclusion: "failure"}},
		},
		{
			name:       "failure dominates pass",
			outcomes:   []checkOutcome{passingRun, failedStatus},
			wantState:  checkStateFailed,
			wantFailed: []l0WantFailure{{source: "commit_status", checkName: "ci/context", context: "ci/context", state: "failure"}},
		},
		{
			name:      "both failure sources kept",
			outcomes:  []checkOutcome{failingRun, erroredStatus},
			wantState: checkStateFailed,
			wantFailed: []l0WantFailure{
				{source: "check_run", checkName: "unit", appID: 501, checkRunID: 11, conclusion: "failure"},
				{source: "commit_status", checkName: "ci/error", context: "ci/error", state: "error"},
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ev := checkEvaluation{}
			evaluateOutcomes(&ev, tc.outcomes, nil, false)
			if ev.State != tc.wantState {
				t.Fatalf("evaluateOutcomes() state = %q, want %q", ev.State, tc.wantState)
			}
			if ev.PendingCount != len(ev.PendingNames) {
				t.Fatalf("PendingCount = %d, len(PendingNames) = %d", ev.PendingCount, len(ev.PendingNames))
			}
			if len(ev.PendingNames) != len(tc.wantPending) {
				t.Fatalf("PendingNames = %v, want %v", ev.PendingNames, tc.wantPending)
			}
			for i, name := range tc.wantPending {
				if ev.PendingNames[i] != name {
					t.Fatalf("PendingNames[%d] = %q, want %q (all %v)", i, ev.PendingNames[i], name, ev.PendingNames)
				}
			}
			if len(ev.Failures) != len(tc.wantFailed) {
				t.Fatalf("Failures = %+v, want %d entries", ev.Failures, len(tc.wantFailed))
			}
			for i, want := range tc.wantFailed {
				got := ev.Failures[i]
				if got.Source != want.source || got.CheckName != want.checkName || got.AppID != want.appID ||
					got.CheckRunID != want.checkRunID || got.CommitContext != want.context ||
					got.State != want.state || got.Conclusion != want.conclusion {
					t.Fatalf("Failures[%d] = %+v, want %+v", i, got, want)
				}
			}
		})
	}
}

// TestL0RequiredCheckIdentity checks required check deduplication and unbound context extraction.
func TestL0RequiredCheckIdentity(t *testing.T) {
	uniqueCases := []struct {
		name string
		in   []github.RequiredCheck
		want []github.RequiredCheck
	}{
		{name: "nil", in: nil, want: nil},
		{name: "empty", in: []github.RequiredCheck{}, want: nil},
		{name: "distinct kept in order", in: []github.RequiredCheck{{Context: "b"}, {Context: "a", AppID: 2}}, want: []github.RequiredCheck{{Context: "b"}, {Context: "a", AppID: 2}}},
		{name: "exact duplicate removed", in: []github.RequiredCheck{{Context: "test", AppID: 1}, {Context: "test", AppID: 1}, {Context: "test", AppID: 2}}, want: []github.RequiredCheck{{Context: "test", AppID: 1}, {Context: "test", AppID: 2}}},
		{name: "unbound and bound same context kept", in: []github.RequiredCheck{{Context: "test"}, {Context: "test", AppID: 3}}, want: []github.RequiredCheck{{Context: "test"}, {Context: "test", AppID: 3}}},
	}
	for _, tc := range uniqueCases {
		t.Run("unique "+tc.name, func(t *testing.T) {
			got := uniqueRequiredChecks(tc.in)
			if len(got) != len(tc.want) {
				t.Fatalf("uniqueRequiredChecks() = %v, want %v", got, tc.want)
			}
			for i := range tc.want {
				if got[i] != tc.want[i] {
					t.Fatalf("uniqueRequiredChecks()[%d] = %+v, want %+v", i, got[i], tc.want[i])
				}
			}
		})
	}

	unboundCases := []struct {
		name string
		in   []github.RequiredCheck
		want []string
	}{
		{name: "nil", in: nil, want: nil},
		{name: "only bound", in: []github.RequiredCheck{{Context: "test", AppID: 7}}, want: nil},
		{name: "mixed order and dedupe", in: []github.RequiredCheck{{Context: "ci", AppID: 7}, {Context: "test"}, {Context: "lint"}, {Context: "test"}}, want: []string{"test", "lint"}},
		{name: "empty context unbound kept", in: []github.RequiredCheck{{Context: "", AppID: 0}}, want: []string{""}},
	}
	for _, tc := range unboundCases {
		t.Run("unbound "+tc.name, func(t *testing.T) {
			got := unboundRequiredContexts(tc.in)
			if len(got) != len(tc.want) {
				t.Fatalf("unboundRequiredContexts() = %v, want %v", got, tc.want)
			}
			for i := range tc.want {
				if got[i] != tc.want[i] {
					t.Fatalf("unboundRequiredContexts()[%d] = %q, want %q", i, got[i], tc.want[i])
				}
			}
		})
	}
}

// TestL0LatestCheckRunSelection checks latest check-run selection by name, app binding, start time, and id.
func TestL0LatestCheckRunSelection(t *testing.T) {
	start := time.Date(2026, 12, 15, 9, 0, 0, 0, time.UTC)
	runs := []github.CheckRun{
		{ID: 10, Name: "test", AppID: 1, StartedAt: start},
		{ID: 11, Name: "test", AppID: 2, StartedAt: start.Add(2 * time.Minute)},
		{ID: 12, Name: "test", AppID: 1, StartedAt: start.Add(time.Minute)},
		{ID: 13, Name: "lint", AppID: 1, StartedAt: start.Add(3 * time.Minute)},
		{ID: 14, Name: "lint", AppID: 1, StartedAt: start.Add(3 * time.Minute)},
	}
	forCases := []struct {
		name      string
		req       github.RequiredCheck
		wantFound bool
		wantID    int64
	}{
		{name: "bound app picks latest for app", req: github.RequiredCheck{Context: "test", AppID: 1}, wantFound: true, wantID: 12},
		{name: "bound app excludes other apps", req: github.RequiredCheck{Context: "test", AppID: 3}},
		{name: "unbound picks latest across apps", req: github.RequiredCheck{Context: "test"}, wantFound: true, wantID: 11},
		{name: "name mismatch", req: github.RequiredCheck{Context: "missing"}},
		{name: "start time tie prefers higher id", req: github.RequiredCheck{Context: "lint", AppID: 1}, wantFound: true, wantID: 14},
	}
	for _, tc := range forCases {
		t.Run(tc.name, func(t *testing.T) {
			got, ok := latestCheckRunFor(runs, tc.req)
			if ok != tc.wantFound {
				t.Fatalf("latestCheckRunFor() found = %v, want %v (run %+v)", ok, tc.wantFound, got)
			}
			if ok && got.ID != tc.wantID {
				t.Fatalf("latestCheckRunFor() id = %d, want %d", got.ID, tc.wantID)
			}
		})
	}

	byNameCases := []struct {
		name string
		in   []github.CheckRun
		want []int64
	}{
		{name: "nil", in: nil, want: nil},
		{name: "unique preserve order", in: []github.CheckRun{{ID: 3, Name: "b", StartedAt: start}, {ID: 1, Name: "a", StartedAt: start}}, want: []int64{3, 1}},
		{name: "duplicate latest keeps first position", in: []github.CheckRun{{ID: 1, Name: "a", StartedAt: start}, {ID: 2, Name: "b", StartedAt: start}, {ID: 3, Name: "a", StartedAt: start.Add(time.Minute)}}, want: []int64{3, 2}},
		{name: "older duplicate ignored", in: []github.CheckRun{{ID: 1, Name: "a", StartedAt: start.Add(time.Minute)}, {ID: 2, Name: "a", StartedAt: start}}, want: []int64{1}},
		{name: "tie prefers higher id", in: []github.CheckRun{{ID: 1, Name: "a", StartedAt: start}, {ID: 2, Name: "a", StartedAt: start}}, want: []int64{2}},
	}
	for _, tc := range byNameCases {
		t.Run("by name "+tc.name, func(t *testing.T) {
			got := latestCheckRunsByName(tc.in)
			if len(got) != len(tc.want) {
				t.Fatalf("latestCheckRunsByName() = %+v, want ids %v", got, tc.want)
			}
			for i, id := range tc.want {
				if got[i].ID != id {
					t.Fatalf("latestCheckRunsByName()[%d].ID = %d, want %d", i, got[i].ID, id)
				}
			}
		})
	}
}

// TestL0CommitStatusSelection checks latest commit status selection, ordering, and allowed-context filtering.
func TestL0CommitStatusSelection(t *testing.T) {
	start := time.Date(2026, 12, 15, 9, 0, 0, 0, time.UTC)
	statuses := []github.CommitStatus{
		{Context: "ci/lint", State: "pending", CreatedAt: start},
		{Context: "ci/test", State: "failure", CreatedAt: start.Add(2 * time.Minute)},
		{Context: "ci/lint", State: "success", CreatedAt: start.Add(time.Minute)},
		{Context: "ci/test", State: "success", CreatedAt: start.Add(2 * time.Minute)},
	}
	cases := []struct {
		name        string
		in          []github.CommitStatus
		allowed     map[string]bool
		wantOrdered []string
		wantStates  map[string]string
	}{
		{name: "nil", in: nil, wantOrdered: nil},
		{name: "newest per context", in: statuses, wantOrdered: []string{"ci/lint", "ci/test"}, wantStates: map[string]string{"ci/lint": "success", "ci/test": "success"}},
		{name: "allowed filter excludes", in: statuses, allowed: map[string]bool{"ci/lint": true}, wantOrdered: []string{"ci/lint"}, wantStates: map[string]string{"ci/lint": "success"}},
		{name: "empty allowed filters all", in: statuses, allowed: map[string]bool{}, wantOrdered: nil},
		{name: "unknown allowed none", in: statuses, allowed: map[string]bool{"other": true}, wantOrdered: nil},
		{
			name:        "tie prefers later input",
			in:          []github.CommitStatus{{Context: "ci/x", State: "failure", CreatedAt: start}, {Context: "ci/x", State: "success", CreatedAt: start}},
			wantOrdered: []string{"ci/x"},
			wantStates:  map[string]string{"ci/x": "success"},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			latest, ordered := selectLatestCommitStatuses(tc.in, tc.allowed)
			if len(ordered) != len(tc.wantOrdered) || len(latest) != len(tc.wantStates) {
				t.Fatalf("selectLatestCommitStatuses() = ordered %v latest %v, want ordered %v latest %v", ordered, latest, tc.wantOrdered, tc.wantStates)
			}
			for i, context := range tc.wantOrdered {
				if ordered[i].Context != context {
					t.Fatalf("ordered[%d] = %q, want %q", i, ordered[i].Context, context)
				}
				if latest[context].State != tc.wantStates[context] {
					t.Fatalf("latest[%q].State = %q, want %q", context, latest[context].State, tc.wantStates[context])
				}
			}
		})
	}
}

// TestL0WorkflowRunPullRequestMatch checks workflow run pull request association.
func TestL0WorkflowRunPullRequestMatch(t *testing.T) {
	cases := []struct {
		name string
		run  github.WorkflowRun
		pr   int
		want bool
	}{
		{name: "single match", run: github.WorkflowRun{PullRequests: []int{7}}, pr: 7, want: true},
		{name: "among several", run: github.WorkflowRun{PullRequests: []int{3, 7, 9}}, pr: 7, want: true},
		{name: "missing", run: github.WorkflowRun{PullRequests: []int{3, 9}}, pr: 7, want: false},
		{name: "empty list", run: github.WorkflowRun{}, pr: 7, want: false},
		{name: "zero pr not associated", run: github.WorkflowRun{}, pr: 0, want: false},
	}
	for _, tc := range cases {
		if got := workflowRunHasPullRequest(tc.run, tc.pr); got != tc.want {
			t.Errorf("%s: workflowRunHasPullRequest() = %v, want %v", tc.name, got, tc.want)
		}
	}
}

// TestL0FailureDedup checks failure deduplication preserves first-seen contents and source order.
func TestL0FailureDedup(t *testing.T) {
	base := []failedCheck{{Source: "check_run", CheckRunID: 10, CheckName: "unit"}}
	cases := []struct {
		name string
		in   []failedCheck
		add  failedCheck
		want []failedCheck
	}{
		{
			name: "same check run id deduped",
			in:   base,
			add:  failedCheck{Source: "check_run", CheckRunID: 10, CheckName: "other"},
			want: []failedCheck{{Source: "check_run", CheckRunID: 10, CheckName: "unit"}},
		},
		{
			name: "new check run id appended",
			in:   base,
			add:  failedCheck{Source: "check_run", CheckRunID: 11, CheckName: "unit"},
			want: []failedCheck{
				{Source: "check_run", CheckRunID: 10, CheckName: "unit"},
				{Source: "check_run", CheckRunID: 11, CheckName: "unit"},
			},
		},
		{
			name: "same status context deduped",
			in:   []failedCheck{{Source: "commit_status", CommitContext: "ci/x"}},
			add:  failedCheck{Source: "commit_status", CommitContext: "ci/x"},
			want: []failedCheck{{Source: "commit_status", CommitContext: "ci/x"}},
		},
		{
			name: "different status context appended",
			in:   []failedCheck{{Source: "commit_status", CommitContext: "ci/x"}},
			add:  failedCheck{Source: "commit_status", CommitContext: "ci/y"},
			want: []failedCheck{
				{Source: "commit_status", CommitContext: "ci/x"},
				{Source: "commit_status", CommitContext: "ci/y"},
			},
		},
		{
			name: "same identity across sources kept",
			in:   base,
			add:  failedCheck{Source: "commit_status", CheckRunID: 10, CommitContext: "unit"},
			want: []failedCheck{
				{Source: "check_run", CheckRunID: 10, CheckName: "unit"},
				{Source: "commit_status", CheckRunID: 10, CommitContext: "unit"},
			},
		},
		{
			name: "empty input appends",
			in:   nil,
			add:  failedCheck{Source: "check_run", CheckRunID: 1},
			want: []failedCheck{{Source: "check_run", CheckRunID: 1}},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := appendFailureUnique(append([]failedCheck(nil), tc.in...), tc.add)
			if !reflect.DeepEqual(got, tc.want) {
				t.Fatalf("appendFailureUnique() = %+v, want %+v", got, tc.want)
			}
		})
	}
}
