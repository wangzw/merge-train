package github

import (
	"errors"
	"reflect"
	"testing"
	"time"
)

func decodeTestTime(t *testing.T, value string) time.Time {
	t.Helper()
	parsed, err := time.Parse(time.RFC3339, value)
	if err != nil {
		t.Fatalf("parse test time %q: %v", value, err)
	}
	return parsed
}

func requireDecodeGitHubError(t *testing.T, err error) {
	t.Helper()
	if err == nil {
		t.Fatal("got nil error; want github-error")
	}
	var githubErr *Error
	if !errors.As(err, &githubErr) {
		t.Fatalf("error %v (%T) does not wrap *Error; want github-error", err, err)
	}
	if githubErr.Kind != GitHub {
		t.Fatalf("error kind = %q; want %q", githubErr.Kind, GitHub)
	}
	if githubErr.Status != 0 {
		t.Fatalf("error status = %d; want 0", githubErr.Status)
	}
}

// TestDecodeBranchHead checks object.sha decoding and rejection of missing or malformed responses.
func TestDecodeBranchHead(t *testing.T) {
	tests := []struct {
		name    string
		body    string
		want    string
		wantErr bool
	}{
		{
			name: "object sha",
			body: `{"ref":"refs/heads/main","object":{"type":"commit","sha":"def456"}}`,
			want: "def456",
		},
		{
			name:    "commit sha only is rejected",
			body:    `{"ref":"refs/heads/main","commit":{"sha":"abc123","url":"https://example.test/commit"}}`,
			wantErr: true,
		},
		{
			name:    "missing object",
			body:    `{"ref":"refs/heads/main"}`,
			wantErr: true,
		},
		{
			name:    "null object sha",
			body:    `{"object":{"sha":null}}`,
			wantErr: true,
		},
		{
			name:    "null body",
			body:    `null`,
			wantErr: true,
		},
		{
			name:    "malformed json",
			body:    `{"object":`,
			wantErr: true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := decodeBranchHead([]byte(tt.body))
			if tt.wantErr {
				requireDecodeGitHubError(t, err)
				return
			}
			if err != nil {
				t.Fatalf("decodeBranchHead error: %v", err)
			}
			if got != tt.want {
				t.Fatalf("decodeBranchHead = %q; want %q", got, tt.want)
			}
		})
	}
}

// TestDecodeCheckRunsPage checks check-run field mapping, null fields, total_count, and decode failures.
func TestDecodeCheckRunsPage(t *testing.T) {
	body := `{
		"total_count": 1500,
		"check_runs": [
			{
				"id": 101,
				"name": "build",
				"status": "completed",
				"conclusion": "success",
				"head_sha": "abc123",
				"started_at": "2024-01-02T03:04:05Z",
				"completed_at": "2024-01-02T03:05:06Z",
				"details_url": "https://example.test/run/101",
				"app": {"id": 15368, "slug": "github-actions"},
				"check_suite": {"id": 777},
				"output": {"title": "Build passed", "summary": "All good"}
			},
			{
				"id": 102,
				"name": "lint",
				"status": "in_progress",
				"conclusion": null,
				"head_sha": "abc123",
				"started_at": null,
				"completed_at": null,
				"details_url": "",
				"app": null,
				"check_suite": null,
				"output": null
			}
		]
	}`
	got, total, err := decodeCheckRunsPage([]byte(body))
	if err != nil {
		t.Fatalf("decodeCheckRunsPage error: %v", err)
	}
	if total != 1500 {
		t.Fatalf("total = %d; want 1500", total)
	}
	want := []CheckRun{
		{
			ID:           101,
			Name:         "build",
			Status:       "completed",
			Conclusion:   "success",
			AppID:        15368,
			CheckSuiteID: 777,
			HeadSHA:      "abc123",
			StartedAt:    decodeTestTime(t, "2024-01-02T03:04:05Z"),
			CompletedAt:  decodeTestTime(t, "2024-01-02T03:05:06Z"),
			DetailsURL:   "https://example.test/run/101",
			Output:       CheckRunOutput{Title: "Build passed", Summary: "All good"},
		},
		{
			ID:         102,
			Name:       "lint",
			Status:     "in_progress",
			HeadSHA:    "abc123",
			AppID:      0,
			DetailsURL: "",
		},
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("runs = %#v; want %#v", got, want)
	}

	tests := []struct {
		name      string
		body      string
		wantTotal int
		wantNil   bool
		wantCount int
		wantErr   bool
	}{
		{
			name:      "null check_runs",
			body:      `{"total_count":7,"check_runs":null}`,
			wantTotal: 7,
			wantNil:   true,
		},
		{
			name:      "missing check_runs",
			body:      `{"total_count":0}`,
			wantTotal: 0,
			wantNil:   true,
		},
		{
			name:      "empty check_runs",
			body:      `{"total_count":0,"check_runs":[]}`,
			wantTotal: 0,
			wantCount: 0,
		},
		{
			name:    "invalid timestamp",
			body:    `{"total_count":1,"check_runs":[{"id":1,"started_at":"not-a-time"}]}`,
			wantErr: true,
		},
		{
			name:    "malformed json",
			body:    `{"total_count":`,
			wantErr: true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			runs, total, err := decodeCheckRunsPage([]byte(tt.body))
			if tt.wantErr {
				requireDecodeGitHubError(t, err)
				return
			}
			if err != nil {
				t.Fatalf("decodeCheckRunsPage error: %v", err)
			}
			if total != tt.wantTotal {
				t.Fatalf("total = %d; want %d", total, tt.wantTotal)
			}
			if tt.wantNil && runs != nil {
				t.Fatalf("runs = %#v; want nil", runs)
			}
			if !tt.wantNil && runs == nil {
				t.Fatal("runs = nil; want non-nil slice")
			}
			if len(runs) != tt.wantCount {
				t.Fatalf("len(runs) = %d; want %d", len(runs), tt.wantCount)
			}
		})
	}
}

// TestDecodeCommitStatusesPage checks commit status field mapping, null times, wrapper payloads, and decode errors.
func TestDecodeCommitStatusesPage(t *testing.T) {
	body := `[
		{
			"id": 9,
			"context": "ci/test",
			"state": "success",
			"description": "tests passed",
			"target_url": "https://example.test/status/9",
			"created_at": "2024-03-04T05:06:07Z"
		},
		{
			"id": 10,
			"context": "ci/lint",
			"state": "pending",
			"description": "",
			"target_url": "",
			"created_at": null
		}
	]`
	got, err := decodeCommitStatusesPage([]byte(body))
	if err != nil {
		t.Fatalf("decodeCommitStatusesPage error: %v", err)
	}
	want := []CommitStatus{
		{
			Context:     "ci/test",
			State:       "success",
			Description: "tests passed",
			TargetURL:   "https://example.test/status/9",
			CreatedAt:   decodeTestTime(t, "2024-03-04T05:06:07Z"),
		},
		{
			Context: "ci/lint",
			State:   "pending",
		},
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("statuses = %#v; want %#v", got, want)
	}

	ordered, err := decodeCommitStatusesPage([]byte(`[
		{"id":20,"context":"b","created_at":"2024-03-04T05:06:07Z"},
		{"id":10,"context":"a","created_at":"2024-03-04T05:06:07Z"}
	]`))
	if err != nil {
		t.Fatalf("decodeCommitStatusesPage order fixture error: %v", err)
	}
	if len(ordered) != 2 || ordered[0].Context != "b" || ordered[1].Context != "a" {
		t.Fatalf("statuses order = %#v, want API order b then a", ordered)
	}

	tests := []struct {
		name      string
		body      string
		wantNil   bool
		wantCount int
		wantErr   bool
	}{
		{
			name:      "combined status wrapper",
			body:      `{"state":"success","statuses":[{"id":1,"context":"ci","state":"success","created_at":"2024-01-01T00:00:00Z"}],"total_count":1}`,
			wantCount: 1,
		},
		{
			name:    "null array",
			body:    `null`,
			wantNil: true,
		},
		{
			name:      "empty array",
			body:      `[]`,
			wantCount: 0,
		},
		{
			name:    "invalid timestamp",
			body:    `[{"id":1,"context":"ci","created_at":"bad"}]`,
			wantErr: true,
		},
		{
			name:    "malformed json",
			body:    `[{"id":1`,
			wantErr: true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			items, err := decodeCommitStatusesPage([]byte(tt.body))
			if tt.wantErr {
				requireDecodeGitHubError(t, err)
				return
			}
			if err != nil {
				t.Fatalf("decodeCommitStatusesPage error: %v", err)
			}
			if tt.wantNil && items != nil {
				t.Fatalf("items = %#v; want nil", items)
			}
			if !tt.wantNil && items == nil {
				t.Fatal("items = nil; want non-nil slice")
			}
			if len(items) != tt.wantCount {
				t.Fatalf("len(items) = %d; want %d", len(items), tt.wantCount)
			}
		})
	}
}

// TestDecodeWorkflowRunsPage checks workflow run list field mapping including run_started_at, html_url, check_suite_id, and pull_requests.
func TestDecodeWorkflowRunsPage(t *testing.T) {
	body := `{
		"total_count": 2,
		"workflow_runs": [
			{
				"id": 5001,
				"name": "CI",
				"event": "pull_request",
				"status": "completed",
				"conclusion": "failure",
				"head_sha": "abc123",
				"check_suite_id": 9001,
				"run_attempt": 2,
				"created_at": "2024-02-03T03:00:00Z",
				"run_started_at": "2024-02-03T04:05:06Z",
				"updated_at": "2024-02-03T04:10:00Z",
				"html_url": "https://example.test/runs/5001",
				"pull_requests": [{"number": 12}, {"number": 34}]
			},
			{
				"id": 5002,
				"name": "Push",
				"event": "push",
				"status": "in_progress",
				"conclusion": null,
				"head_sha": "def456",
				"check_suite_id": null,
				"run_attempt": 1,
				"run_started_at": null,
				"updated_at": null,
				"html_url": "https://example.test/runs/5002",
				"pull_requests": null
			}
		]
	}`
	got, err := decodeWorkflowRunsPage([]byte(body))
	if err != nil {
		t.Fatalf("decodeWorkflowRunsPage error: %v", err)
	}
	want := []WorkflowRun{
		{
			ID:           5001,
			Name:         "CI",
			Event:        "pull_request",
			Status:       "completed",
			Conclusion:   "failure",
			HeadSHA:      "abc123",
			CheckSuiteID: 9001,
			RunAttempt:   2,
			StartedAt:    decodeTestTime(t, "2024-02-03T04:05:06Z"),
			UpdatedAt:    decodeTestTime(t, "2024-02-03T04:10:00Z"),
			URL:          "https://example.test/runs/5001",
			PullRequests: []int{12, 34},
		},
		{
			ID:           5002,
			Name:         "Push",
			Event:        "push",
			Status:       "in_progress",
			HeadSHA:      "def456",
			CheckSuiteID: 0,
			RunAttempt:   1,
			URL:          "https://example.test/runs/5002",
		},
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("runs = %#v; want %#v", got, want)
	}

	tests := []struct {
		name      string
		body      string
		wantNil   bool
		wantCount int
		wantErr   bool
	}{
		{
			name:    "null workflow_runs",
			body:    `{"total_count":0,"workflow_runs":null}`,
			wantNil: true,
		},
		{
			name:      "empty workflow_runs",
			body:      `{"total_count":0,"workflow_runs":[]}`,
			wantCount: 0,
		},
		{
			name:    "invalid json",
			body:    `{"workflow_runs":`,
			wantErr: true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			runs, err := decodeWorkflowRunsPage([]byte(tt.body))
			if tt.wantErr {
				requireDecodeGitHubError(t, err)
				return
			}
			if err != nil {
				t.Fatalf("decodeWorkflowRunsPage error: %v", err)
			}
			if tt.wantNil && runs != nil {
				t.Fatalf("runs = %#v; want nil", runs)
			}
			if !tt.wantNil && runs == nil {
				t.Fatal("runs = nil; want non-nil slice")
			}
			if len(runs) != tt.wantCount {
				t.Fatalf("len(runs) = %d; want %d", len(runs), tt.wantCount)
			}
		})
	}
}

// TestDecodeWorkflowRun checks single workflow run mapping and malformed response errors.
func TestDecodeWorkflowRun(t *testing.T) {
	body := `{
		"id": 6001,
		"name": "Release",
		"event": "workflow_dispatch",
		"status": "completed",
		"conclusion": "success",
		"head_sha": "sha-6001",
		"check_suite_id": 7001,
		"run_attempt": 3,
		"run_started_at": "2024-04-05T06:07:08Z",
		"updated_at": "2024-04-05T06:08:09Z",
		"html_url": "https://example.test/runs/6001",
		"pull_requests": [{"number": 99}]
	}`
	got, err := decodeWorkflowRun([]byte(body))
	if err != nil {
		t.Fatalf("decodeWorkflowRun error: %v", err)
	}
	want := WorkflowRun{
		ID:           6001,
		Name:         "Release",
		Event:        "workflow_dispatch",
		Status:       "completed",
		Conclusion:   "success",
		HeadSHA:      "sha-6001",
		CheckSuiteID: 7001,
		RunAttempt:   3,
		StartedAt:    decodeTestTime(t, "2024-04-05T06:07:08Z"),
		UpdatedAt:    decodeTestTime(t, "2024-04-05T06:08:09Z"),
		URL:          "https://example.test/runs/6001",
		PullRequests: []int{99},
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("run = %#v; want %#v", got, want)
	}

	nullFields, err := decodeWorkflowRun([]byte(`{"id":6002,"conclusion":null,"run_started_at":null,"updated_at":null,"pull_requests":[]}`))
	if err != nil {
		t.Fatalf("decodeWorkflowRun null fields error: %v", err)
	}
	if !nullFields.StartedAt.IsZero() || !nullFields.UpdatedAt.IsZero() {
		t.Fatalf("null times = %v, %v; want zero values", nullFields.StartedAt, nullFields.UpdatedAt)
	}
	if nullFields.Conclusion != "" {
		t.Fatalf("null conclusion = %q; want empty", nullFields.Conclusion)
	}
	if nullFields.PullRequests == nil || len(nullFields.PullRequests) != 0 {
		t.Fatalf("empty pull_requests = %#v; want non-nil empty slice", nullFields.PullRequests)
	}

	_, err = decodeWorkflowRun([]byte(`{"id":`))
	requireDecodeGitHubError(t, err)
}

// TestDecodeJobsPage checks job, label, step, and html_url mapping through the paginated wrapper.
func TestDecodeJobsPage(t *testing.T) {
	body := `{
		"total_count": 2,
		"jobs": [
			{
				"id": 70,
				"run_id": 5001,
				"name": "build",
				"status": "completed",
				"conclusion": "failure",
				"labels": ["self-hosted", "linux"],
				"html_url": "https://example.test/job/70",
				"steps": [
					{"name": "checkout", "status": "completed", "conclusion": "success"},
					{"name": "test", "status": "completed", "conclusion": "failure"}
				]
			},
			{
				"id": 71,
				"run_id": 5001,
				"name": "lint",
				"status": "queued",
				"conclusion": null,
				"labels": null,
				"html_url": "",
				"steps": null
			}
		]
	}`
	got, err := decodeJobsPage([]byte(body))
	if err != nil {
		t.Fatalf("decodeJobsPage error: %v", err)
	}
	want := []Job{
		{
			ID:         70,
			RunID:      5001,
			Name:       "build",
			Status:     "completed",
			Conclusion: "failure",
			Labels:     []string{"self-hosted", "linux"},
			URL:        "https://example.test/job/70",
			Steps: []Step{
				{Name: "checkout", Status: "completed", Conclusion: "success"},
				{Name: "test", Status: "completed", Conclusion: "failure"},
			},
		},
		{
			ID:     71,
			RunID:  5001,
			Name:   "lint",
			Status: "queued",
		},
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("jobs = %#v; want %#v", got, want)
	}

	tests := []struct {
		name      string
		body      string
		wantNil   bool
		wantCount int
		wantErr   bool
	}{
		{
			name:    "null jobs",
			body:    `{"total_count":0,"jobs":null}`,
			wantNil: true,
		},
		{
			name:      "empty jobs",
			body:      `{"total_count":0,"jobs":[]}`,
			wantCount: 0,
		},
		{
			name:    "malformed json",
			body:    `{"jobs":[`,
			wantErr: true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			jobs, err := decodeJobsPage([]byte(tt.body))
			if tt.wantErr {
				requireDecodeGitHubError(t, err)
				return
			}
			if err != nil {
				t.Fatalf("decodeJobsPage error: %v", err)
			}
			if tt.wantNil && jobs != nil {
				t.Fatalf("jobs = %#v; want nil", jobs)
			}
			if !tt.wantNil && jobs == nil {
				t.Fatal("jobs = nil; want non-nil slice")
			}
			if len(jobs) != tt.wantCount {
				t.Fatalf("len(jobs) = %d; want %d", len(jobs), tt.wantCount)
			}
		})
	}
}

// TestDecodeProtectionRequiredChecks checks branch protection required_status_checks mapping, app_id normalization, contexts fallback, and declared flags.
func TestDecodeProtectionRequiredChecks(t *testing.T) {
	tests := []struct {
		name         string
		body         string
		wantChecks   []RequiredCheck
		wantDeclared bool
		wantErr      bool
	}{
		{
			name: "checks with app bindings",
			body: `{"required_status_checks":{"strict":true,"contexts":["ci/test","lint"],"checks":[
				{"context":"ci/test","app_id":15368},
				{"context":"lint","app_id":null},
				{"context":"any","app_id":-1},
				{"context":"zero","app_id":0}
			]}}`,
			wantChecks: []RequiredCheck{
				{Context: "ci/test", AppID: 15368},
				{Context: "lint", AppID: 0},
				{Context: "any", AppID: 0},
				{Context: "zero", AppID: 0},
			},
			wantDeclared: true,
		},
		{
			name: "legacy contexts fallback",
			body: `{"required_status_checks":{"contexts":["legacy-a","legacy-b"]}}`,
			wantChecks: []RequiredCheck{
				{Context: "legacy-a"},
				{Context: "legacy-b"},
			},
			wantDeclared: true,
		},
		{
			name:         "empty checks falls back to contexts",
			body:         `{"required_status_checks":{"contexts":["legacy"],"checks":[]}}`,
			wantChecks:   []RequiredCheck{{Context: "legacy"}},
			wantDeclared: true,
		},
		{
			name:         "null declaration",
			body:         `{"required_status_checks":null}`,
			wantDeclared: false,
		},
		{
			name:         "missing declaration",
			body:         `{"url":"https://example.test/protection"}`,
			wantDeclared: false,
		},
		{
			name:         "empty declared object",
			body:         `{"required_status_checks":{}}`,
			wantDeclared: true,
		},
		{
			name:    "malformed json",
			body:    `{"required_status_checks":`,
			wantErr: true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			checks, declared, err := decodeProtectionRequiredChecks([]byte(tt.body))
			if tt.wantErr {
				requireDecodeGitHubError(t, err)
				return
			}
			if err != nil {
				t.Fatalf("decodeProtectionRequiredChecks error: %v", err)
			}
			if declared != tt.wantDeclared {
				t.Fatalf("declared = %v; want %v", declared, tt.wantDeclared)
			}
			if !reflect.DeepEqual(checks, tt.wantChecks) {
				t.Fatalf("checks = %#v; want %#v", checks, tt.wantChecks)
			}
		})
	}
}

// TestDecodeRulesetRequiredChecks checks ruleset rule filtering, integration_id normalization, multiple rules, and wrapper or null shapes.
func TestDecodeRulesetRequiredChecks(t *testing.T) {
	tests := []struct {
		name         string
		body         string
		wantChecks   []RequiredCheck
		wantDeclared bool
		wantErr      bool
	}{
		{
			name: "branch rules array",
			body: `[
				{"type":"creation","parameters":{}},
				{"type":"required_status_checks","parameters":{"required_status_checks":[
					{"context":"ci/test","integration_id":15368},
					{"context":"lint","integration_id":0},
					{"context":"any","integration_id":null}
				]}},
				{"type":"required_status_checks","parameters":{"required_status_checks":[
					{"context":"build","integration_id":42}
				]}}
			]`,
			wantChecks: []RequiredCheck{
				{Context: "ci/test", AppID: 15368},
				{Context: "lint", AppID: 0},
				{Context: "any", AppID: 0},
				{Context: "build", AppID: 42},
			},
			wantDeclared: true,
		},
		{
			name: "rules wrapper object",
			body: `{"rules":[
				{"type":"required_status_checks","parameters":{"required_status_checks":[
					{"context":"unit","integration_id":7}
				]}}
			]}`,
			wantChecks:   []RequiredCheck{{Context: "unit", AppID: 7}},
			wantDeclared: true,
		},
		{
			name: "single rule object",
			body: `{"type":"required_status_checks","parameters":{"required_status_checks":[
				{"context":"lint","integration_id":0}
			]}}`,
			wantChecks:   []RequiredCheck{{Context: "lint", AppID: 0}},
			wantDeclared: true,
		},
		{
			name:         "only other rule types",
			body:         `[{"type":"creation","parameters":{}},{"type":"pull_request","parameters":{}}]`,
			wantDeclared: false,
		},
		{
			name:         "empty array",
			body:         `[]`,
			wantDeclared: false,
		},
		{
			name:         "rule with null parameters",
			body:         `[{"type":"required_status_checks","parameters":null}]`,
			wantDeclared: true,
		},
		{
			name:         "null body",
			body:         `null`,
			wantDeclared: false,
		},
		{
			name:    "malformed json",
			body:    `[{"type":`,
			wantErr: true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			checks, declared, err := decodeRulesetRequiredChecks([]byte(tt.body))
			if tt.wantErr {
				requireDecodeGitHubError(t, err)
				return
			}
			if err != nil {
				t.Fatalf("decodeRulesetRequiredChecks error: %v", err)
			}
			if declared != tt.wantDeclared {
				t.Fatalf("declared = %v; want %v", declared, tt.wantDeclared)
			}
			if !reflect.DeepEqual(checks, tt.wantChecks) {
				t.Fatalf("checks = %#v; want %#v", checks, tt.wantChecks)
			}
		})
	}
}

// TestDecodeRunnersPage checks runner fields, label name extraction from objects and strings, nulls, and decode errors.
func TestDecodeRunnersPage(t *testing.T) {
	body := `{
		"total_count": 2,
		"runners": [
			{
				"id": 1,
				"name": "runner-a",
				"status": "online",
				"busy": true,
				"labels": [
					{"id": 11, "name": "self-hosted", "type": "read-only"},
					{"id": 12, "name": "linux", "type": "custom"}
				]
			},
			{
				"id": 2,
				"name": "runner-b",
				"status": "offline",
				"busy": false,
				"labels": ["self-hosted", "mac"]
			}
		]
	}`
	got, err := decodeRunnersPage([]byte(body))
	if err != nil {
		t.Fatalf("decodeRunnersPage error: %v", err)
	}
	want := []Runner{
		{
			ID:     1,
			Name:   "runner-a",
			Status: "online",
			Busy:   true,
			Labels: []string{"self-hosted", "linux"},
		},
		{
			ID:     2,
			Name:   "runner-b",
			Status: "offline",
			Busy:   false,
			Labels: []string{"self-hosted", "mac"},
		},
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("runners = %#v; want %#v", got, want)
	}

	tests := []struct {
		name      string
		body      string
		wantNil   bool
		wantCount int
		wantErr   bool
	}{
		{
			name:    "null runners",
			body:    `{"total_count":0,"runners":null}`,
			wantNil: true,
		},
		{
			name:      "empty runners",
			body:      `{"total_count":0,"runners":[]}`,
			wantCount: 0,
		},
		{
			name:    "malformed label",
			body:    `{"total_count":1,"runners":[{"id":1,"labels":[123]}]}`,
			wantErr: true,
		},
		{
			name:    "malformed json",
			body:    `{"runners":`,
			wantErr: true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			runners, err := decodeRunnersPage([]byte(tt.body))
			if tt.wantErr {
				requireDecodeGitHubError(t, err)
				return
			}
			if err != nil {
				t.Fatalf("decodeRunnersPage error: %v", err)
			}
			if tt.wantNil && runners != nil {
				t.Fatalf("runners = %#v; want nil", runners)
			}
			if !tt.wantNil && runners == nil {
				t.Fatal("runners = nil; want non-nil slice")
			}
			if len(runners) != tt.wantCount {
				t.Fatalf("len(runners) = %d; want %d", len(runners), tt.wantCount)
			}
		})
	}
}

// TestDecodePullRequests checks pull request list and creation response decoding, including null head or base objects.
func TestDecodePullRequests(t *testing.T) {
	listBody := `[
		{
			"number": 12,
			"html_url": "https://example.test/pr/12",
			"state": "open",
			"head": {"sha": "head-sha-12", "ref": "train/main/seg-1"},
			"base": {"sha": "base-sha", "ref": "main"}
		},
		{
			"number": 13,
			"html_url": "https://example.test/pr/13",
			"state": "open",
			"head": null,
			"base": null
		}
	]`
	gotList, err := decodeOpenPullRequests([]byte(listBody))
	if err != nil {
		t.Fatalf("decodeOpenPullRequests error: %v", err)
	}
	wantList := []pullRequest{
		{
			Number:  12,
			URL:     "https://example.test/pr/12",
			State:   "open",
			HeadSHA: "head-sha-12",
			HeadRef: "train/main/seg-1",
			BaseRef: "main",
		},
		{
			Number: 13,
			URL:    "https://example.test/pr/13",
			State:  "open",
		},
	}
	if !reflect.DeepEqual(gotList, wantList) {
		t.Fatalf("open pull requests = %#v; want %#v", gotList, wantList)
	}

	createdBody := `{
		"number": 44,
		"html_url": "https://example.test/pr/44",
		"state": "open",
		"head": {"sha": "head-sha-44", "ref": "train/main/seg-2"},
		"base": {"sha": "base-sha", "ref": "main"}
	}`
	gotCreated, err := decodeCreatedPullRequest([]byte(createdBody))
	if err != nil {
		t.Fatalf("decodeCreatedPullRequest error: %v", err)
	}
	wantCreated := pullRequest{
		Number:  44,
		URL:     "https://example.test/pr/44",
		State:   "open",
		HeadSHA: "head-sha-44",
		HeadRef: "train/main/seg-2",
		BaseRef: "main",
	}
	if !reflect.DeepEqual(gotCreated, wantCreated) {
		t.Fatalf("created pull request = %#v; want %#v", gotCreated, wantCreated)
	}

	nullList, err := decodeOpenPullRequests([]byte(`null`))
	if err != nil {
		t.Fatalf("decodeOpenPullRequests null error: %v", err)
	}
	if nullList != nil {
		t.Fatalf("decodeOpenPullRequests(null) = %#v; want nil", nullList)
	}

	_, err = decodeOpenPullRequests([]byte(`{"number":1}`))
	requireDecodeGitHubError(t, err)
	_, err = decodeCreatedPullRequest([]byte(`[]`))
	requireDecodeGitHubError(t, err)
}
