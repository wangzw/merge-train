package github

import (
	"reflect"
	"testing"
)

// TestFilterLatestCheckRun checks app-bound matching and the StartedAt then ID tie-break rules for selecting the latest check-run.
func TestFilterLatestCheckRun(t *testing.T) {
	t1 := decodeTestTime(t, "2024-01-02T03:04:05Z")
	t2 := decodeTestTime(t, "2024-01-02T04:04:05Z")
	tests := []struct {
		name      string
		runs      []CheckRun
		appID     int64
		want      CheckRun
		wantFound bool
	}{
		{
			name: "unbound picks latest across apps",
			runs: []CheckRun{
				{ID: 1, Name: "ci", AppID: 11, StartedAt: t1},
				{ID: 2, Name: "ci", AppID: 22, StartedAt: t2},
			},
			appID:     0,
			want:      CheckRun{ID: 2, Name: "ci", AppID: 22, StartedAt: t2},
			wantFound: true,
		},
		{
			name: "unbound tie picks larger ID",
			runs: []CheckRun{
				{ID: 200, Name: "ci", AppID: 22, StartedAt: t1},
				{ID: 100, Name: "ci", AppID: 11, StartedAt: t1},
			},
			appID:     0,
			want:      CheckRun{ID: 200, Name: "ci", AppID: 22, StartedAt: t1},
			wantFound: true,
		},
		{
			name: "later start beats larger ID",
			runs: []CheckRun{
				{ID: 500, Name: "ci", AppID: 11, StartedAt: t1},
				{ID: 100, Name: "ci", AppID: 22, StartedAt: t2},
			},
			appID:     0,
			want:      CheckRun{ID: 100, Name: "ci", AppID: 22, StartedAt: t2},
			wantFound: true,
		},
		{
			name: "bound app ignores newer other app",
			runs: []CheckRun{
				{ID: 1, Name: "ci", AppID: 7, StartedAt: t1},
				{ID: 2, Name: "ci", AppID: 8, StartedAt: t2},
			},
			appID:     7,
			want:      CheckRun{ID: 1, Name: "ci", AppID: 7, StartedAt: t1},
			wantFound: true,
		},
		{
			name: "bound app picks latest matching app",
			runs: []CheckRun{
				{ID: 1, Name: "ci", AppID: 7, StartedAt: t1},
				{ID: 2, Name: "ci", AppID: 7, StartedAt: t1},
				{ID: 3, Name: "ci", AppID: 7, StartedAt: t1},
			},
			appID:     7,
			want:      CheckRun{ID: 3, Name: "ci", AppID: 7, StartedAt: t1},
			wantFound: true,
		},
		{
			name:      "bound app without match",
			runs:      []CheckRun{{ID: 1, Name: "ci", AppID: 8, StartedAt: t2}},
			appID:     7,
			wantFound: false,
		},
		{
			name:      "empty runs",
			runs:      nil,
			appID:     0,
			wantFound: false,
		},
		{
			name: "zero start tie picks larger ID",
			runs: []CheckRun{
				{ID: 10, Name: "ci"},
				{ID: 20, Name: "ci"},
			},
			appID:     0,
			want:      CheckRun{ID: 20, Name: "ci"},
			wantFound: true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, found := latestCheckRun(tt.runs, tt.appID)
			if found != tt.wantFound {
				t.Fatalf("found = %v; want %v", found, tt.wantFound)
			}
			if !reflect.DeepEqual(got, tt.want) {
				t.Fatalf("latestCheckRun = %#v; want %#v", got, tt.want)
			}
		})
	}
}

// TestFilterCommitStatuses checks context filtering, latest replacement, and original ID tie-break for decoded statuses.
func TestFilterCommitStatuses(t *testing.T) {
	t1 := decodeTestTime(t, "2024-03-04T05:06:07Z")
	t2 := decodeTestTime(t, "2024-03-04T06:06:07Z")
	tests := []struct {
		name     string
		items    []CommitStatus
		contexts []string
		want     []CommitStatus
	}{
		{
			name: "empty contexts keeps all in order",
			items: []CommitStatus{
				{Context: "b", State: "success", CreatedAt: t2},
				{Context: "a", State: "failure", CreatedAt: t1},
			},
			contexts: nil,
			want: []CommitStatus{
				{Context: "b", State: "success", CreatedAt: t2},
				{Context: "a", State: "failure", CreatedAt: t1},
			},
		},
		{
			name: "filters other contexts",
			items: []CommitStatus{
				{Context: "ci/test", State: "success", CreatedAt: t1},
				{Context: "ci/lint", State: "failure", CreatedAt: t1},
			},
			contexts: []string{"ci/test"},
			want: []CommitStatus{
				{Context: "ci/test", State: "success", CreatedAt: t1},
			},
		},
		{
			name: "newer replaces older regardless of order",
			items: []CommitStatus{
				{Context: "ci/test", State: "success", CreatedAt: t2},
				{Context: "ci/test", State: "pending", CreatedAt: t1},
			},
			contexts: []string{"ci/test"},
			want: []CommitStatus{
				{Context: "ci/test", State: "success", CreatedAt: t2},
			},
		},
		{
			name: "newer later in slice replaces older",
			items: []CommitStatus{
				{Context: "ci/test", State: "pending", CreatedAt: t1},
				{Context: "ci/test", State: "success", CreatedAt: t2},
			},
			contexts: []string{"ci/test"},
			want: []CommitStatus{
				{Context: "ci/test", State: "success", CreatedAt: t2},
			},
		},
		{
			name: "equal time later item wins",
			items: []CommitStatus{
				{Context: "ci/test", State: "failure", CreatedAt: t1},
				{Context: "ci/test", State: "success", CreatedAt: t1},
			},
			contexts: []string{"ci/test"},
			want: []CommitStatus{
				{Context: "ci/test", State: "success", CreatedAt: t1},
			},
		},
		{
			name: "output follows requested context order and dedups",
			items: []CommitStatus{
				{Context: "ci/test", State: "success", CreatedAt: t1},
				{Context: "ci/lint", State: "failure", CreatedAt: t1},
			},
			contexts: []string{"ci/lint", "ci/test", "ci/lint"},
			want: []CommitStatus{
				{Context: "ci/lint", State: "failure", CreatedAt: t1},
				{Context: "ci/test", State: "success", CreatedAt: t1},
			},
		},
		{
			name: "absent requested context omitted",
			items: []CommitStatus{
				{Context: "ci/test", State: "success", CreatedAt: t1},
			},
			contexts: []string{"ci/missing"},
			want:     nil,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := projectCommitStatuses(tt.items, tt.contexts)
			if !reflect.DeepEqual(got, tt.want) {
				t.Fatalf("projectCommitStatuses = %#v; want %#v", got, tt.want)
			}
		})
	}

	raw := `[
		{"id":10,"context":"ci/test","state":"failure","created_at":"2024-03-04T05:06:07Z"},
		{"id":20,"context":"ci/test","state":"success","created_at":"2024-03-04T05:06:07Z"}
	]`
	records, err := decodeCommitStatusesRecords([]byte(raw))
	if err != nil {
		t.Fatalf("decodeCommitStatusesRecords error: %v", err)
	}
	got := projectCommitStatusRecords(records, []string{"ci/test"})
	if len(got) != 1 || got[0].State != "success" {
		t.Fatalf("decoded tie project = %#v; want id 20 success", got)
	}
}

// TestFilterWorkflowRuns checks HeadSHA equality, PR intersection, event and check suite matching, AND semantics, and input order.
func TestFilterWorkflowRuns(t *testing.T) {
	runs := []WorkflowRun{
		{ID: 1, HeadSHA: "sha1", Event: "pull_request", CheckSuiteID: 10, PullRequests: []int{101}},
		{ID: 2, HeadSHA: "sha1", Event: "push", CheckSuiteID: 20, PullRequests: nil},
		{ID: 3, HeadSHA: "sha1", Event: "pull_request", CheckSuiteID: 30, PullRequests: []int{201, 202}},
		{ID: 4, HeadSHA: "other", Event: "pull_request", CheckSuiteID: 10, PullRequests: []int{101}},
		{ID: 5, HeadSHA: "sha1", Event: "pull_request_target", CheckSuiteID: 10, PullRequests: []int{101, 202}},
	}
	tests := []struct {
		name   string
		sha    string
		filter RunFilter
		want   []int64
	}{
		{
			name:   "empty filter keeps all matching head sha",
			sha:    "sha1",
			filter: RunFilter{},
			want:   []int64{1, 2, 3, 5},
		},
		{
			name:   "head sha mismatch drops run",
			sha:    "sha1",
			filter: RunFilter{Events: []string{"pull_request"}},
			want:   []int64{1, 3},
		},
		{
			name:   "query other head sha",
			sha:    "other",
			filter: RunFilter{},
			want:   []int64{4},
		},
		{
			name:   "pull requests intersect",
			sha:    "sha1",
			filter: RunFilter{PullRequests: []int{101, 999}},
			want:   []int64{1, 5},
		},
		{
			name:   "event matches exactly",
			sha:    "sha1",
			filter: RunFilter{Events: []string{"push"}},
			want:   []int64{2},
		},
		{
			name:   "check suite matches",
			sha:    "sha1",
			filter: RunFilter{CheckSuites: []int64{10, 999}},
			want:   []int64{1, 5},
		},
		{
			name: "all non-empty conditions hold together",
			sha:  "sha1",
			filter: RunFilter{
				PullRequests: []int{202},
				Events:       []string{"pull_request_target"},
				CheckSuites:  []int64{10},
			},
			want: []int64{5},
		},
		{
			name: "and semantics reject partial match",
			sha:  "sha1",
			filter: RunFilter{
				PullRequests: []int{202},
				Events:       []string{"push"},
				CheckSuites:  []int64{10},
			},
			want: nil,
		},
		{
			name:   "head sha mismatch with all conditions matching",
			sha:    "sha1",
			filter: RunFilter{PullRequests: []int{101}, Events: []string{"pull_request"}, CheckSuites: []int64{10}},
			want:   []int64{1},
		},
		{
			name:   "empty run pull requests rejected by non-empty filter",
			sha:    "sha1",
			filter: RunFilter{PullRequests: []int{101}},
			want:   []int64{1, 5},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := projectWorkflowRuns(runs, tt.sha, tt.filter)
			gotIDs := make([]int64, 0, len(got))
			for _, run := range got {
				gotIDs = append(gotIDs, run.ID)
			}
			if len(gotIDs) == 0 {
				gotIDs = nil
			}
			if !reflect.DeepEqual(gotIDs, tt.want) {
				t.Fatalf("projected run IDs = %v; want %v", gotIDs, tt.want)
			}
		})
	}
}

// TestSummarizeRunners checks online-only totals, busy counts, label filtering, requested-label aggregation, and self-label aggregation.
func TestSummarizeRunners(t *testing.T) {
	runners := []Runner{
		{ID: 1, Status: "online", Busy: true, Labels: []string{"self-hosted", "linux"}},
		{ID: 2, Status: "online", Busy: false, Labels: []string{"linux", "linux"}},
		{ID: 3, Status: "online", Busy: false, Labels: []string{"mac"}},
		{ID: 4, Status: "offline", Busy: true, Labels: []string{"linux"}},
	}
	tests := []struct {
		name    string
		runners []Runner
		labels  []string
		want    RunnerStatus
	}{
		{
			name:    "empty request summarizes runner labels",
			runners: runners,
			labels:  nil,
			want: RunnerStatus{
				Total: 3,
				ByLabel: map[string]LabelCount{
					"self-hosted": {Online: 1, Busy: 1},
					"linux":       {Online: 2, Busy: 1},
					"mac":         {Online: 1, Busy: 0},
				},
			},
		},
		{
			name:    "requested labels filter by any match",
			runners: runners,
			labels:  []string{"linux", "mac", "missing"},
			want: RunnerStatus{
				Total: 3,
				ByLabel: map[string]LabelCount{
					"linux": {Online: 2, Busy: 1},
					"mac":   {Online: 1, Busy: 0},
				},
			},
		},
		{
			name:    "runner matching multiple requested labels counts in each",
			runners: []Runner{{ID: 1, Status: "online", Busy: true, Labels: []string{"self-hosted", "linux"}}},
			labels:  []string{"self-hosted", "linux"},
			want: RunnerStatus{
				Total: 1,
				ByLabel: map[string]LabelCount{
					"self-hosted": {Online: 1, Busy: 1},
					"linux":       {Online: 1, Busy: 1},
				},
			},
		},
		{
			name:    "duplicate requested labels counted once",
			runners: []Runner{{ID: 1, Status: "online", Busy: false, Labels: []string{"linux"}}},
			labels:  []string{"linux", "linux"},
			want: RunnerStatus{
				Total:   1,
				ByLabel: map[string]LabelCount{"linux": {Online: 1, Busy: 0}},
			},
		},
		{
			name:    "offline runners excluded",
			runners: []Runner{{ID: 1, Status: "offline", Busy: true, Labels: []string{"linux"}}},
			labels:  nil,
			want:    RunnerStatus{Total: 0, ByLabel: map[string]LabelCount{}},
		},
		{
			name:    "no runners",
			runners: nil,
			labels:  nil,
			want:    RunnerStatus{Total: 0, ByLabel: map[string]LabelCount{}},
		},
		{
			name:    "no matching requested label",
			runners: []Runner{{ID: 1, Status: "online", Busy: false, Labels: []string{"linux"}}},
			labels:  []string{"windows"},
			want:    RunnerStatus{Total: 0, ByLabel: map[string]LabelCount{}},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := summarizeRunners(tt.runners, tt.labels)
			if !reflect.DeepEqual(got, tt.want) {
				t.Fatalf("summarizeRunners = %#v; want %#v", got, tt.want)
			}
		})
	}
}

// TestSummarizeHostedActiveJobs checks active-job counting excludes self-hosted labels and non-active statuses.
func TestSummarizeHostedActiveJobs(t *testing.T) {
	tests := []struct {
		name string
		jobs []Job
		want int
	}{
		{
			name: "queued and in progress hosted jobs",
			jobs: []Job{
				{ID: 1, Status: "queued", Labels: []string{"ubuntu-latest"}},
				{ID: 2, Status: "in_progress", Labels: []string{"ubuntu-latest"}},
				{ID: 3, Status: "completed", Labels: []string{"ubuntu-latest"}},
				{ID: 4, Status: "waiting", Labels: []string{"ubuntu-latest"}},
			},
			want: 2,
		},
		{
			name: "self-hosted jobs excluded",
			jobs: []Job{
				{ID: 1, Status: "queued", Labels: []string{"self-hosted", "linux"}},
				{ID: 2, Status: "in_progress", Labels: []string{"linux", "self-hosted"}},
				{ID: 3, Status: "queued", Labels: []string{"ubuntu-latest"}},
			},
			want: 1,
		},
		{
			name: "missing or empty labels count as hosted",
			jobs: []Job{
				{ID: 1, Status: "queued", Labels: nil},
				{ID: 2, Status: "in_progress", Labels: []string{}},
				{ID: 3, Status: "completed", Labels: nil},
			},
			want: 2,
		},
		{
			name: "status match is exact",
			jobs: []Job{
				{ID: 1, Status: "Queued", Labels: []string{"ubuntu-latest"}},
				{ID: 2, Status: "in_progress ", Labels: []string{"ubuntu-latest"}},
			},
			want: 0,
		},
		{
			name: "empty jobs",
			jobs: nil,
			want: 0,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := countHostedActiveJobs(tt.jobs); got != tt.want {
				t.Fatalf("countHostedActiveJobs = %d; want %d", got, tt.want)
			}
		})
	}
}

// TestMergeRequiredChecks checks two-source union, deduplication, source attribution, empty declarations, and app normalization.
func TestMergeRequiredChecks(t *testing.T) {
	tests := []struct {
		name               string
		protection         []RequiredCheck
		ruleset            []RequiredCheck
		protectionDeclared bool
		rulesetDeclared    bool
		want               RequiredChecks
	}{
		{
			name:               "union deduplicates across sources",
			protection:         []RequiredCheck{{Context: "unit", AppID: 1}, {Context: "lint"}},
			ruleset:            []RequiredCheck{{Context: "lint"}, {Context: "build", AppID: 2}, {Context: "unit", AppID: 1}},
			protectionDeclared: true,
			rulesetDeclared:    true,
			want: RequiredChecks{
				Checks:  []RequiredCheck{{Context: "unit", AppID: 1}, {Context: "lint"}, {Context: "build", AppID: 2}},
				Sources: []string{"branch_protection", "ruleset"},
			},
		},
		{
			name:               "protection only",
			protection:         []RequiredCheck{{Context: "unit", AppID: 5}},
			protectionDeclared: true,
			want: RequiredChecks{
				Checks:  []RequiredCheck{{Context: "unit", AppID: 5}},
				Sources: []string{"branch_protection"},
			},
		},
		{
			name:            "ruleset only",
			ruleset:         []RequiredCheck{{Context: "lint", AppID: 7}},
			rulesetDeclared: true,
			want: RequiredChecks{
				Checks:  []RequiredCheck{{Context: "lint", AppID: 7}},
				Sources: []string{"ruleset"},
			},
		},
		{
			name: "neither declared",
			want: RequiredChecks{All: true},
		},
		{
			name:               "both declared empty",
			protectionDeclared: true,
			rulesetDeclared:    true,
			want:               RequiredChecks{All: true},
		},
		{
			name:               "protection empty ruleset contributes",
			ruleset:            []RequiredCheck{{Context: "unit"}},
			protectionDeclared: true,
			rulesetDeclared:    true,
			want: RequiredChecks{
				Checks:  []RequiredCheck{{Context: "unit"}},
				Sources: []string{"ruleset"},
			},
		},
		{
			name:               "duplicates within one source dedup and app -1 normalizes",
			protection:         []RequiredCheck{{Context: "unit", AppID: -1}, {Context: "unit", AppID: 0}, {Context: "lint", AppID: 5}},
			protectionDeclared: true,
			want: RequiredChecks{
				Checks:  []RequiredCheck{{Context: "unit"}, {Context: "lint", AppID: 5}},
				Sources: []string{"branch_protection"},
			},
		},
		{
			name:               "same context different apps kept",
			protection:         []RequiredCheck{{Context: "ci", AppID: 1}, {Context: "ci", AppID: 2}},
			ruleset:            []RequiredCheck{{Context: "ci"}},
			protectionDeclared: true,
			rulesetDeclared:    true,
			want: RequiredChecks{
				Checks:  []RequiredCheck{{Context: "ci", AppID: 1}, {Context: "ci", AppID: 2}, {Context: "ci"}},
				Sources: []string{"branch_protection", "ruleset"},
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := mergeRequiredChecks(tt.protection, tt.ruleset, tt.protectionDeclared, tt.rulesetDeclared)
			if !reflect.DeepEqual(got, tt.want) {
				t.Fatalf("mergeRequiredChecks = %#v; want %#v", got, tt.want)
			}
		})
	}
}
