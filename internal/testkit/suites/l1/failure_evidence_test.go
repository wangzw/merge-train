package l1

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/merge-train/internal/testkit"
	"github.com/wangzw/merge-train/internal/train"
)

type failEvRow struct {
	ID            int64
	SegmentID     int64
	RunID         sql.NullInt64
	Source        string
	CheckName     string
	AppID         int64
	Context       string
	Test          string
	Job           string
	Conclusion    string
	State         string
	LogURL        string
	TargetURL     string
	Evidence      string
	DiffFilesJSON string
	DiffFileCount int
}

type failEvObserved struct {
	SegmentID int64
	Head      string
	Failure   *train.FailureEvidence
	Rows      []failEvRow
	Events    []train.Event
}

const failEvJobURL = "https://example.test/jobs/9501"

func failEvStart(t *testing.T) (*testkit.Harness, context.Context, string) {
	t.Helper()
	h := testkit.NewHarness(t,
		testkit.WithTier(testkit.TierL1),
		testkit.WithRepoFixture("linear"),
		testkit.WithTimeout(testkit.HangTimeout),
		testkit.WithConfigOverride("train.poll-interval", time.Hour),
	)
	h.Start()
	ctx, cancel := context.WithTimeout(context.Background(), testkit.HangTimeout)
	t.Cleanup(cancel)
	if err := h.Service().TickNow(ctx, "main"); err != nil {
		t.Fatalf("initial TickNow(main): %v", err)
	}
	return h, ctx, h.Repo().Head("main")
}

func failEvStatus(t *testing.T, h *testkit.Harness, ctx context.Context) train.StatusResponse {
	t.Helper()
	status, err := h.Service().Status(ctx, train.StatusRequest{Target: "main"})
	if err != nil {
		t.Fatalf("Status: %v", err)
	}
	return status
}

func failEvSegment(t *testing.T, status train.StatusResponse, id int64) train.SegmentStatus {
	t.Helper()
	for _, seg := range status.Segments {
		if seg.SegmentID == id {
			return seg
		}
	}
	t.Fatalf("segment %d not found in status %+v", id, status)
	return train.SegmentStatus{}
}

func failEvReadRows(t *testing.T, h *testkit.Harness, ctx context.Context, segmentID int64) []failEvRow {
	t.Helper()
	db := h.ReadOnlyDB()
	rows, err := db.QueryContext(ctx,
		`SELECT id, segment_id, run_id, source, check_name, app_id, context, test, job, conclusion, state, log_url, target_url, evidence, diff_files_json, diff_file_count
		 FROM failures WHERE segment_id = ? ORDER BY id`, segmentID)
	if err != nil {
		t.Fatalf("querying failures: %v", err)
	}
	defer func() { _ = rows.Close() }()
	var out []failEvRow
	for rows.Next() {
		var row failEvRow
		if err := rows.Scan(
			&row.ID, &row.SegmentID, &row.RunID, &row.Source, &row.CheckName, &row.AppID,
			&row.Context, &row.Test, &row.Job, &row.Conclusion, &row.State, &row.LogURL,
			&row.TargetURL, &row.Evidence, &row.DiffFilesJSON, &row.DiffFileCount,
		); err != nil {
			t.Fatalf("scanning failure row: %v", err)
		}
		out = append(out, row)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("iterating failures: %v", err)
	}
	return out
}

func failEvSeedFailure(t *testing.T, h *testkit.Harness, ctx context.Context, base, branch string, files map[string]string, logText string) (int64, string) {
	t.Helper()
	h.GitHub().SetProtection("main", testkit.RequiredCheck{Context: "unit", AppID: 1})
	h.GitHub().SetChecks(base, testkit.CheckRun{
		ID: 9001, Name: "unit", AppID: 1, Status: "completed", Conclusion: "success", CheckSuiteID: 9101,
	})
	if len(files) == 0 {
		files = map[string]string{"change.txt": "change\n"}
	}
	name := strings.ReplaceAll(strings.TrimPrefix(branch, "train/main/"), "/", "-")
	if name == "" {
		name = "failure"
	}
	wt := h.Repo().Worktree("failure-" + name)
	head := wt.Commit(branch, files)
	wt.Push(branch)
	submitted, err := h.Service().Submit(ctx, train.SubmitRequest{
		Target:      "main",
		Branch:      branch,
		Head:        head,
		Base:        base,
		Tag:         "failure",
		RequestedBy: "session-a",
	})
	if err != nil {
		t.Fatalf("Submit: %v", err)
	}
	if err := h.Service().TickNow(ctx, "main"); err != nil {
		t.Fatalf("TickNow starting checks: %v", err)
	}
	h.WaitIdle()
	status := failEvStatus(t, h, ctx)
	seg := failEvSegment(t, status, submitted.SegmentID)
	if seg.CheckPR == nil {
		t.Fatalf("segment %d has no check request after starting checks: %+v", submitted.SegmentID, seg)
	}
	pr := *seg.CheckPR
	h.GitHub().SetChecks(head, testkit.CheckRun{
		ID: 9201, Name: "unit", AppID: 1, Status: "completed", Conclusion: "failure",
		CheckSuiteID: 9301, HeadSHA: head, DetailsURL: "https://example.test/checks/9201",
	})
	h.GitHub().SetWorkflowRuns(testkit.WorkflowRun{
		ID: 9401, Name: "ci", Event: "pull_request", Status: "completed", Conclusion: "failure",
		HeadSHA: head, CheckSuiteID: 9301, RunAttempt: 1, URL: "https://example.test/runs/9401",
		PullRequests: []int{pr},
	})
	h.GitHub().SetJobs(9401, testkit.Job{
		ID: 9501, RunID: 9401, Name: "unit", Status: "completed", Conclusion: "failure", URL: failEvJobURL,
	})
	h.GitHub().SetJobLog(9501, logText)
	if err := h.Service().TickNow(ctx, "main"); err != nil {
		t.Fatalf("TickNow polling failed checks: %v", err)
	}
	h.WaitIdle()
	testkit.RequireSegmentState(t, h, int(submitted.SegmentID), "failed")
	return submitted.SegmentID, head
}

func failEvRun(t *testing.T, logText string, files map[string]string) failEvObserved {
	t.Helper()
	h, ctx, base := failEvStart(t)
	segmentID, head := failEvSeedFailure(t, h, ctx, base, "train/main/failure", files, logText)
	status := failEvStatus(t, h, ctx)
	seg := failEvSegment(t, status, segmentID)
	if seg.Failure == nil {
		t.Fatalf("failed segment %d has nil failure evidence: %+v", segmentID, seg)
	}
	rows := failEvReadRows(t, h, ctx, segmentID)
	eventsResp, err := h.Service().Events(ctx, train.EventsRequest{Target: "main", Since: "0", Limit: "1000"})
	if err != nil {
		t.Fatalf("Events: %v", err)
	}
	return failEvObserved{
		SegmentID: segmentID,
		Head:      head,
		Failure:   seg.Failure,
		Rows:      rows,
		Events:    eventsResp.Events,
	}
}

func failEvSegmentFailedEvent(t *testing.T, obs failEvObserved) train.Event {
	t.Helper()
	for _, event := range obs.Events {
		if event.Type == "segment_failed" && event.SegmentID == obs.SegmentID {
			if event.Failure == nil {
				t.Fatalf("segment_failed event has nil failure: %+v", event)
			}
			return event
		}
	}
	t.Fatalf("segment_failed event for segment %d not found in %+v", obs.SegmentID, obs.Events)
	return train.Event{}
}

func failEvAssertEvidence(t *testing.T, obs failEvObserved, wantTests []string, wantDiffCount int) {
	t.Helper()
	if len(obs.Failure.Checks) != 1 {
		t.Fatalf("failure checks len = %d, want 1", len(obs.Failure.Checks))
	}
	check := obs.Failure.Checks[0]
	if check.Check != "unit" || check.AppID != 1 || check.Source != "check_run" {
		t.Fatalf("failure check identity = %+v, want unit app 1 check_run", check)
	}
	if !slices.Equal(check.Tests, wantTests) || check.Tests == nil {
		t.Fatalf("failure check tests = %#v, want %#v", check.Tests, wantTests)
	}
	if check.RunID == nil || *check.RunID != 9401 {
		t.Fatalf("failure check run_id = %v, want 9401", check.RunID)
	}
	if check.Job == nil || *check.Job != "unit" {
		t.Fatalf("failure check job = %v, want unit", check.Job)
	}
	if check.Conclusion == nil || *check.Conclusion != "failure" {
		t.Fatalf("failure check conclusion = %v, want failure", check.Conclusion)
	}
	if check.LogURL == nil || *check.LogURL != failEvJobURL {
		t.Fatalf("failure check log_url = %v, want %s", check.LogURL, failEvJobURL)
	}
	if check.State != nil || check.TargetURL != nil {
		t.Fatalf("failure check state/target_url = %v/%v, want nil", check.State, check.TargetURL)
	}

	wantRows := len(wantTests)
	if wantRows == 0 {
		wantRows = 1
	}
	if len(obs.Rows) != wantRows {
		t.Fatalf("failure rows len = %d, want %d: %+v", len(obs.Rows), wantRows, obs.Rows)
	}
	for i, row := range obs.Rows {
		wantTest := ""
		if len(wantTests) > 0 {
			wantTest = wantTests[i]
		}
		if row.SegmentID != obs.SegmentID || !row.RunID.Valid || row.Source != "check_run" ||
			row.CheckName != "unit" || row.AppID != 1 || row.Context != "" || row.Test != wantTest ||
			row.Job != "unit" || row.Conclusion != "failure" || row.State != "" ||
			row.LogURL != failEvJobURL || row.TargetURL != "" || row.Evidence == "" ||
			row.DiffFileCount != wantDiffCount {
			t.Fatalf("failure row %d = %+v, want test %q run/check/job metadata and diff count %d", i, row, wantTest, wantDiffCount)
		}
		var diffFiles []string
		if err := json.Unmarshal([]byte(row.DiffFilesJSON), &diffFiles); err != nil {
			t.Fatalf("failure row %d diff_files_json %q: %v", i, row.DiffFilesJSON, err)
		}
		if len(diffFiles) != wantDiffCount {
			t.Fatalf("failure row %d diff files = %d, want %d", i, len(diffFiles), wantDiffCount)
		}
	}

	event := failEvSegmentFailedEvent(t, obs)
	if len(event.Failure.Checks) != 1 {
		t.Fatalf("segment_failed event checks len = %d, want 1", len(event.Failure.Checks))
	}
	if !slices.Equal(event.Failure.Checks[0].Tests, wantTests) {
		t.Fatalf("segment_failed event tests = %#v, want %#v", event.Failure.Checks[0].Tests, wantTests)
	}
	if event.Failure.DiffFileCount != wantDiffCount {
		t.Fatalf("segment_failed event diff_file_count = %d, want %d", event.Failure.DiffFileCount, wantDiffCount)
	}
}

func failEvDecodeEvents(t *testing.T, events []train.Event) []testkit.Event {
	t.Helper()
	raw, err := json.Marshal(events)
	if err != nil {
		t.Fatalf("marshaling train events: %v", err)
	}
	var decoded []testkit.Event
	if err := json.Unmarshal(raw, &decoded); err != nil {
		t.Fatalf("decoding testkit events: %v", err)
	}
	return decoded
}

// TestFailureEvidenceLogFormats checks failed test extraction for every supported log format with positive and negative logs.
func TestFailureEvidenceLogFormats(t *testing.T) {
	cases := []struct {
		name         string
		positiveLog  string
		want         []string
		negativeLog  string
		negativeWant []string
	}{
		{
			name:        "go",
			positiveLog: "=== RUN   TestCacheEviction\n--- FAIL: TestCacheEviction (0.01s)\n    --- FAIL: TestCacheEviction/expired (0.00s)\n",
			want:        []string{"TestCacheEviction", "TestCacheEviction/expired"},
			negativeLog: "=== RUN   TestCacheEviction\n--- PASS: TestCacheEviction (0.01s)\nPASS\nok  github.com/example/cache  0.012s\n",
		},
		{
			name:        "jest",
			positiveLog: "  ✕ renders missing files (12 ms)\n  ● cache › evicts oldest entry\n",
			want:        []string{"renders missing files", "cache › evicts oldest entry"},
			negativeLog: "PASS src/cache.test.ts\nTests: 2 passed, 2 total\n",
		},
		{
			name:        "vitest",
			positiveLog: "   × vitest failure name\n",
			want:        []string{"vitest failure name"},
			negativeLog: " ✓ vitest success name\nTests 2 passed\n",
		},
		{
			name:        "pytest",
			positiveLog: "FAILED tests/test_cache.py::test_eviction - AssertionError: assert 1 == 2\n",
			want:        []string{"tests/test_cache.py::test_eviction"},
			negativeLog: "tests/test_cache.py::test_eviction PASSED\n1 passed in 0.02s\n",
		},
		{
			name:        "maven",
			positiveLog: "[ERROR] com.example.CacheTest.testEvictsAll FAILED\n[ERROR] testEvictsOldest(com.example.CacheTest) Time elapsed: 0.01 s <<< FAILURE!\n",
			want:        []string{"com.example.CacheTest.testEvictsAll", "testEvictsOldest(com.example.CacheTest)"},
			negativeLog: "[INFO] BUILD SUCCESS\nTests run: 10, Failures: 0, Errors: 0, Skipped: 0\n",
		},
		{
			name:        "gradle",
			positiveLog: "com.example.CacheTest > testEvictsOldest FAILED\n",
			want:        []string{"com.example.CacheTest > testEvictsOldest"},
			negativeLog: "> Task :app:test FAILED\nBUILD FAILED\n",
		},
		{
			name:        "generic fail line",
			positiveLog: "FAIL: generic failure name\nFAIL: another generic - expected 1\n",
			want:        []string{"generic failure name", "another generic"},
			negativeLog: "XFAIL: known issue\n--- FAIL:\nFAIL\n",
		},
		{
			name: "ansi escapes",
			positiveLog: "\x1b[31m--- FAIL:\x1b[0m \x1b[1mTestColored\x1b[0m (0.01s)\n" +
				"\x1b[33m  ✕ \x1b[0mcolored jest name\x1b[0m\n" +
				"\x1b]8;;https://example.test\x07--- FAIL: TestOSC\x1b]8;;\x07\n",
			want:        []string{"TestColored", "colored jest name", "TestOSC"},
			negativeLog: "\x1b[32mPASS\x1b[0m\n\x1b[32mok  github.com/example/cache\x1b[0m\n",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name+"/positive", func(t *testing.T) {
			obs := failEvRun(t, tc.positiveLog, nil)
			failEvAssertEvidence(t, obs, tc.want, 1)
		})
		t.Run(tc.name+"/negative", func(t *testing.T) {
			obs := failEvRun(t, tc.negativeLog, nil)
			failEvAssertEvidence(t, obs, tc.negativeWant, 1)
		})
	}
}

// TestFailureEvidenceTailTruncatesToOneMiB checks test names are extracted only from the trailing 1 MiB of a job log.
func TestFailureEvidenceTailTruncatesToOneMiB(t *testing.T) {
	noiseUnit := "noise line without failure markers\n"
	noise := strings.Repeat(noiseUnit, (1<<20)/len(noiseUnit)+64)
	headOnly := "--- FAIL: HeadOnly (0.00s)\n" + noise

	t.Run("marker in tail is extracted", func(t *testing.T) {
		obs := failEvRun(t, headOnly+"  ✕ TailOnly (3 ms)\n", nil)
		failEvAssertEvidence(t, obs, []string{"TailOnly"}, 1)
	})

	t.Run("marker before tail is ignored", func(t *testing.T) {
		obs := failEvRun(t, headOnly, nil)
		failEvAssertEvidence(t, obs, nil, 1)
	})
}

// TestFailureEvidenceDedupAndLimit checks first-seen deduplication and the 50-name cap.
func TestFailureEvidenceDedupAndLimit(t *testing.T) {
	t.Run("duplicate names are removed in first-seen order", func(t *testing.T) {
		logText := strings.Join([]string{
			"--- FAIL: TestAlpha (0.01s)",
			"  ✕ renders view (5 ms)",
			"FAILED tests/test_x.py::test_y - boom",
			"--- FAIL: TestAlpha (0.02s)",
			"  ● renders view",
			"FAIL: TestAlpha",
			"  ✕ tests/test_x.py::test_y",
		}, "\n")
		obs := failEvRun(t, logText, nil)
		failEvAssertEvidence(t, obs, []string{"TestAlpha", "renders view", "tests/test_x.py::test_y"}, 1)
	})

	t.Run("at most fifty unique names are kept", func(t *testing.T) {
		var b strings.Builder
		for i := 0; i < 60; i++ {
			fmt.Fprintf(&b, "--- FAIL: Test%02d (0.00s)\n", i)
			if i < 10 {
				fmt.Fprintf(&b, "  ✕ Test%02d\n", i)
			}
		}
		want := make([]string, 50)
		for i := range want {
			want[i] = fmt.Sprintf("Test%02d", i)
		}
		obs := failEvRun(t, b.String(), nil)
		failEvAssertEvidence(t, obs, want, 1)
		if len(obs.Rows) != 50 {
			t.Fatalf("failure rows len = %d, want 50", len(obs.Rows))
		}
		if obs.Rows[0].Test != "Test00" || obs.Rows[49].Test != "Test49" {
			t.Fatalf("failure rows bounds = %q..%q, want Test00..Test49", obs.Rows[0].Test, obs.Rows[49].Test)
		}
	})
}

// TestFailureEvidenceDiffFilesCappedInEvent checks events cap diff files at 100 while the failure table holds the full list.
func TestFailureEvidenceDiffFilesCappedInEvent(t *testing.T) {
	files := make(map[string]string, 105)
	expected := make([]string, 0, 105)
	for i := 0; i < 105; i++ {
		name := fmt.Sprintf("diff/f%03d.txt", i)
		files[name] = fmt.Sprintf("file %d\n", i)
		expected = append(expected, name)
	}
	obs := failEvRun(t, "--- FAIL: TestBigDiff\n", files)
	failEvAssertEvidence(t, obs, []string{"TestBigDiff"}, 105)
	if obs.Failure.DiffFileCount != 105 {
		t.Fatalf("status failure diff_file_count = %d, want 105", obs.Failure.DiffFileCount)
	}

	event := failEvSegmentFailedEvent(t, obs)
	if len(event.Failure.DiffFiles) != 100 || event.Failure.DiffFileCount != 105 {
		t.Fatalf("segment_failed event diff_files = %d diff_file_count = %d, want 100/105",
			len(event.Failure.DiffFiles), event.Failure.DiffFileCount)
	}
	if !slices.Equal(event.Failure.DiffFiles, expected[:100]) {
		t.Fatalf("segment_failed event diff_files = %v, want first 100 files", event.Failure.DiffFiles)
	}

	var rowDiff []string
	if err := json.Unmarshal([]byte(obs.Rows[0].DiffFilesJSON), &rowDiff); err != nil {
		t.Fatalf("decoding row diff_files_json: %v", err)
	}
	if !slices.Equal(rowDiff, expected) {
		t.Fatalf("failure row diff files = %d entries, want full 105-file list", len(rowDiff))
	}

	decoded := failEvDecodeEvents(t, obs.Events)
	testkit.RequireEvent(t, decoded, "segment_failed", func(e testkit.Event) bool {
		return e.SegmentID != nil && *e.SegmentID == obs.SegmentID && e.Target == "main"
	})
}

// TestFailureEvidenceNoMatchPreservesMetadata checks unrecognized logs keep mutation metadata with an empty test name.
func TestFailureEvidenceNoMatchPreservesMetadata(t *testing.T) {
	logText := strings.Join([]string{
		"PASS",
		"ok  github.com/example/cache  0.002s",
		"XFAIL: known issue",
		"BUILD FAILED",
		"> Task :app:test FAILED",
		"Tests run: 1, Failures: 1, Errors: 0, Skipped: 0",
		"--- FAIL:",
		"FAIL",
	}, "\n")
	obs := failEvRun(t, logText, nil)
	failEvAssertEvidence(t, obs, nil, 1)
}
