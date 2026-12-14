package l1

import (
	"encoding/json"
	"fmt"
	"net/http"
	"reflect"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/merge-train/internal/testkit"
	"github.com/wangzw/merge-train/internal/train"
)

func ghUnreachRequestsSince(f *testkit.FakeGitHub, from int) []testkit.Request {
	all := f.Requests()
	if from >= len(all) {
		return []testkit.Request{}
	}
	out := make([]testkit.Request, len(all)-from)
	copy(out, all[from:])
	return out
}

func ghUnreachStateFingerprint(t *testing.T, h *testkit.Harness) string {
	t.Helper()
	db := h.ReadOnlyDB()
	parts := []string{}
	segRows, err := db.Query("SELECT id, state, COALESCE(check_pr, 0), COALESCE(CAST(ended AS TEXT), '') FROM segments ORDER BY id ASC")
	if err != nil {
		t.Fatalf("querying segment fingerprint: %v", err)
	}
	for segRows.Next() {
		var id, pr int64
		var state, ended string
		if err := segRows.Scan(&id, &state, &pr, &ended); err != nil {
			_ = segRows.Close()
			t.Fatalf("scanning segment fingerprint: %v", err)
		}
		parts = append(parts, fmt.Sprintf("seg:%d:%s:%d:%s", id, state, pr, ended))
	}
	if err := segRows.Err(); err != nil {
		_ = segRows.Close()
		t.Fatalf("iterating segment fingerprint: %v", err)
	}
	_ = segRows.Close()

	targetRows, err := db.Query(
		"SELECT target, target_head, next_base, last_landed_head, last_cursor, COALESCE(paused, 0), COALESCE(CAST(paused_since AS TEXT), ''), paused_reason, COALESCE(CAST(observed_at AS TEXT), ''), COALESCE(CAST(invalid_at AS TEXT), ''), COALESCE(CAST(broken_at AS TEXT), ''), broken_head, broken_detail, broken_last_passed, COALESCE(fix_segment_id, 0), COALESCE(CAST(updated AS TEXT), '') FROM targets ORDER BY target ASC",
	)
	if err != nil {
		t.Fatalf("querying targets fingerprint: %v", err)
	}
	targetCount := 0
	for targetRows.Next() {
		var target, targetHead, nextBase, lastLanded, pausedSince, pausedReason, observedAt, invalidAt, brokenAt, brokenHead, brokenDetail, brokenLastPassed, updated string
		var cursor, paused, fixSegmentID int64
		if err := targetRows.Scan(
			&target, &targetHead, &nextBase, &lastLanded, &cursor, &paused, &pausedSince, &pausedReason,
			&observedAt, &invalidAt, &brokenAt, &brokenHead, &brokenDetail, &brokenLastPassed, &fixSegmentID, &updated,
		); err != nil {
			_ = targetRows.Close()
			t.Fatalf("scanning targets fingerprint: %v", err)
		}
		targetCount++
		parts = append(parts, fmt.Sprintf(
			"target:%s:%s:%s:%s:%d:%d:%s:%s:%s:%s:%s:%s:%s:%s:%d:%s",
			target, targetHead, nextBase, lastLanded, cursor, paused, pausedSince, pausedReason,
			observedAt, invalidAt, brokenAt, brokenHead, brokenDetail, brokenLastPassed, fixSegmentID, updated,
		))
	}
	if err := targetRows.Err(); err != nil {
		_ = targetRows.Close()
		t.Fatalf("iterating targets fingerprint: %v", err)
	}
	_ = targetRows.Close()
	parts = append(parts, fmt.Sprintf("targets:%d", targetCount))

	var eventCount, eventMax int64
	if err := db.QueryRow("SELECT COUNT(*), COALESCE(MAX(id), 0) FROM events").Scan(&eventCount, &eventMax); err != nil {
		t.Fatalf("querying event fingerprint: %v", err)
	}
	parts = append(parts, fmt.Sprintf("events:%d:%d", eventCount, eventMax))

	actionRows, err := db.Query("SELECT id, kind, status, COALESCE(result, '') FROM actions ORDER BY id ASC")
	if err != nil {
		t.Fatalf("querying action fingerprint: %v", err)
	}
	for actionRows.Next() {
		var id int64
		var kind, status, result string
		if err := actionRows.Scan(&id, &kind, &status, &result); err != nil {
			_ = actionRows.Close()
			t.Fatalf("scanning action fingerprint: %v", err)
		}
		parts = append(parts, fmt.Sprintf("action:%d:%s:%s:%s", id, kind, status, result))
	}
	if err := actionRows.Err(); err != nil {
		_ = actionRows.Close()
		t.Fatalf("iterating action fingerprint: %v", err)
	}
	_ = actionRows.Close()
	return strings.Join(parts, "\n")
}

func ghUnreachTargetNextBase(t *testing.T, h *testkit.Harness) string {
	t.Helper()
	var nextBase string
	if err := h.ReadOnlyDB().QueryRow("SELECT next_base FROM targets WHERE target = ?", "main").Scan(&nextBase); err != nil {
		t.Fatalf("reading target next_base: %v", err)
	}
	return nextBase
}

func ghUnreachActionKinds(rows []ghFaultActionRow) map[string]int {
	counts := map[string]int{}
	for _, row := range rows {
		counts[row.Kind]++
	}
	return counts
}

// TestGitHubUnreachableMatrix checks each operation's accept or reject outcome while GitHub faults every request and the recovery of pending actions.
func TestGitHubUnreachableMatrix(t *testing.T) {
	ctx := ghFaultContext(t)
	h := ghFaultHarness(t, testkit.WithConfigOverride("train.allowed-targets", []string{"main", "integ/*"}))
	svc := ghFaultInitTarget(t, ctx, h)
	base := h.Repo().Head("main")
	ghFaultProtectMain(t, h, base)

	worktree := h.Repo().Worktree("session-a")
	branches := []string{"train/main/seg1", "train/main/seg2", "train/main/seg3"}
	segIDs := make([]int64, len(branches))
	heads := make([]string, len(branches))
	parentBase := base
	for i, branch := range branches {
		head := worktree.Commit(branch, map[string]string{"src/seg.txt": branch + "\n"})
		worktree.Push(branch)
		resp, err := svc.Submit(ctx, train.SubmitRequest{
			Target:      "main",
			Branch:      branch,
			Head:        head,
			Base:        parentBase,
			Tag:         branch,
			RequestedBy: "dev",
		})
		if err != nil {
			t.Fatalf("Submit(%s): %v", branch, err)
		}
		segIDs[i] = resp.SegmentID
		heads[i] = head
		parentBase = head
	}

	if err := svc.TickNow(ctx, "main"); err != nil {
		t.Fatalf("TickNow starting checks: %v", err)
	}
	h.WaitIdle()
	status := ghFaultStatus(t, ctx, svc)
	if len(status.Segments) != len(branches) {
		t.Fatalf("open segments after starting checks = %d, want %d", len(status.Segments), len(branches))
	}
	prByID := map[int64]int{}
	for _, segment := range status.Segments {
		if segment.CheckPR == nil || *segment.CheckPR <= 0 {
			t.Fatalf("segment %d has no check_pr", segment.SegmentID)
		}
		prByID[segment.SegmentID] = *segment.CheckPR
	}

	h.GitHub().SetChecks(heads[0], testkit.CheckRun{
		ID: 201, Name: "unit", AppID: 1, Status: "completed", Conclusion: "failure", CheckSuiteID: 301, DetailsURL: "https://example.test/checks/201",
	})
	h.GitHub().SetChecks(heads[1], testkit.CheckRun{
		ID: 202, Name: "unit", AppID: 1, Status: "completed", Conclusion: "failure", CheckSuiteID: 302, DetailsURL: "https://example.test/checks/202",
	})
	h.GitHub().SetChecks(heads[2], testkit.CheckRun{
		ID: 203, Name: "unit", AppID: 1, Status: "in_progress", CheckSuiteID: 303,
	})
	h.GitHub().SetWorkflowRuns(
		testkit.WorkflowRun{
			ID: 901, Name: "ci", Event: "pull_request", Status: "completed", Conclusion: "failure",
			HeadSHA: heads[0], CheckSuiteID: 301, RunAttempt: 1, URL: "https://example.test/runs/901", PullRequests: []int{prByID[segIDs[0]]},
		},
		testkit.WorkflowRun{
			ID: 902, Name: "ci", Event: "pull_request", Status: "completed", Conclusion: "failure",
			HeadSHA: heads[1], CheckSuiteID: 302, RunAttempt: 1, URL: "https://example.test/runs/902", PullRequests: []int{prByID[segIDs[1]]},
		},
		testkit.WorkflowRun{
			ID: 903, Name: "ci", Event: "pull_request", Status: "in_progress",
			HeadSHA: heads[2], CheckSuiteID: 303, RunAttempt: 1, URL: "https://example.test/runs/903", PullRequests: []int{prByID[segIDs[2]]},
		},
	)
	h.GitHub().SetJobs(901, testkit.Job{ID: 9011, RunID: 901, Name: "unit", Status: "completed", Conclusion: "failure"})
	h.GitHub().SetJobs(902, testkit.Job{ID: 9021, RunID: 902, Name: "unit", Status: "completed", Conclusion: "failure"})
	h.GitHub().SetJobs(903, testkit.Job{ID: 9031, RunID: 903, Name: "unit", Status: "in_progress"})
	h.GitHub().SetJobLog(9011, "    --- FAIL: TestOne (0.00s)\n")
	h.GitHub().SetJobLog(9021, "    --- FAIL: TestTwo (0.00s)\n")

	if err := svc.TickNow(ctx, "main"); err != nil {
		t.Fatalf("TickNow polling checks: %v", err)
	}
	h.WaitIdle()
	for i := 0; i < 2; i++ {
		testkit.RequireSegmentState(t, h, int(segIDs[i]), "failed")
	}
	testkit.RequireSegmentState(t, h, int(segIDs[2]), "checking")

	head4 := worktree.Commit("train/main/seg4", map[string]string{"src/seg.txt": "train/main/seg4\n"})
	worktree.Push("train/main/seg4")

	beforeStatus := ghFaultStatus(t, ctx, svc)
	beforeEvents, err := svc.Events(ctx, train.EventsRequest{Target: "main", Since: "0"})
	if err != nil {
		t.Fatalf("Events before outage: %v", err)
	}
	beforeReport, err := svc.Report(ctx, train.ReportRequest{Target: "main", Limit: "10"})
	if err != nil {
		t.Fatalf("Report before outage: %v", err)
	}
	beforeConfig, err := svc.Config(ctx)
	if err != nil {
		t.Fatalf("Config before outage: %v", err)
	}
	outageStart := len(h.GitHub().Requests())
	h.GitHub().Inject(testkit.Fault{
		Status:        http.StatusUnprocessableEntity,
		Body:          `{"message":"GitHub is unreachable"}`,
		ApplyThenFail: true,
		Times:         6,
	})

	t.Run("train.status reads SQLite snapshot", func(t *testing.T) {
		reqBefore := len(h.GitHub().Requests())
		got, err := svc.Status(ctx, train.StatusRequest{Target: "main"})
		if err != nil {
			t.Fatalf("Status during outage: %v", err)
		}
		if !reflect.DeepEqual(got, beforeStatus) {
			t.Fatalf("status during outage = %+v, want %+v", got, beforeStatus)
		}
		if len(h.GitHub().Requests()) != reqBefore {
			t.Fatal("Status during outage called GitHub")
		}
	})

	t.Run("train.events reads SQLite snapshot", func(t *testing.T) {
		reqBefore := len(h.GitHub().Requests())
		got, err := svc.Events(ctx, train.EventsRequest{Target: "main", Since: "0"})
		if err != nil {
			t.Fatalf("Events during outage: %v", err)
		}
		if !reflect.DeepEqual(got, beforeEvents) {
			t.Fatalf("events during outage differ from snapshot: got %d events, want %d", len(got.Events), len(beforeEvents.Events))
		}
		if len(h.GitHub().Requests()) != reqBefore {
			t.Fatal("Events during outage called GitHub")
		}
	})

	t.Run("train.report reads SQLite snapshot", func(t *testing.T) {
		reqBefore := len(h.GitHub().Requests())
		got, err := svc.Report(ctx, train.ReportRequest{Target: "main", Limit: "10"})
		if err != nil {
			t.Fatalf("Report during outage: %v", err)
		}
		if !reflect.DeepEqual(got, beforeReport) {
			t.Fatalf("report during outage = %+v, want %+v", got, beforeReport)
		}
		if len(h.GitHub().Requests()) != reqBefore {
			t.Fatal("Report during outage called GitHub")
		}
	})

	t.Run("train.config reads SQLite snapshot", func(t *testing.T) {
		reqBefore := len(h.GitHub().Requests())
		got, err := svc.Config(ctx)
		if err != nil {
			t.Fatalf("Config during outage: %v", err)
		}
		if !reflect.DeepEqual(got, beforeConfig) {
			t.Fatalf("config during outage = %+v, want %+v", got, beforeConfig)
		}
		if len(h.GitHub().Requests()) != reqBefore {
			t.Fatal("Config during outage called GitHub")
		}
	})

	t.Run("train.status for unregistered target rejected with github-error 502", func(t *testing.T) {
		reqBefore := len(h.GitHub().Requests())
		fingerprint := ghUnreachStateFingerprint(t, h)
		_, err := svc.Status(ctx, train.StatusRequest{Target: "integ/slow"})
		perr := ghFaultRequireProblem(t, err, http.StatusBadGateway, "github-error")
		if !strings.Contains(perr.Detail, "unreachable") {
			t.Fatalf("problem detail = %q, want GitHub unreachable detail", perr.Detail)
		}
		reqs := ghUnreachRequestsSince(h.GitHub(), reqBefore)
		if len(reqs) != 1 || reqs[0].Method != http.MethodGet || reqs[0].Status != http.StatusUnprocessableEntity {
			t.Fatalf("requests for unregistered status = %+v, want one GET 422", reqs)
		}
		if got := ghUnreachStateFingerprint(t, h); got != fingerprint {
			t.Fatalf("unregistered status changed state:\n%s\nwant:\n%s", got, fingerprint)
		}
		var ghostTargets int
		if err := h.ReadOnlyDB().QueryRow("SELECT COUNT(*) FROM targets WHERE target = ?", "integ/slow").Scan(&ghostTargets); err != nil {
			t.Fatalf("counting integ/slow targets: %v", err)
		}
		if ghostTargets != 0 {
			t.Fatalf("ghost integ/slow target rows after rejected registration = %d, want 0", ghostTargets)
		}
	})

	t.Run("train.submit rejected with github-error 502 and no state change", func(t *testing.T) {
		reqBefore := len(h.GitHub().Requests())
		fingerprint := ghUnreachStateFingerprint(t, h)
		_, err := svc.Submit(ctx, train.SubmitRequest{
			Target:      "main",
			Branch:      "train/main/seg4",
			Head:        head4,
			Base:        heads[2],
			RequestedBy: "dev",
		})
		ghFaultRequireProblem(t, err, http.StatusBadGateway, "github-error")
		reqs := ghUnreachRequestsSince(h.GitHub(), reqBefore)
		if len(reqs) != 1 || reqs[0].Method != http.MethodGet || reqs[0].Status != http.StatusUnprocessableEntity {
			t.Fatalf("requests for submit = %+v, want one GET 422", reqs)
		}
		if got := ghUnreachStateFingerprint(t, h); got != fingerprint {
			t.Fatalf("rejected submit changed state:\n%s\nwant:\n%s", got, fingerprint)
		}
	})

	t.Run("train.sync rejected with github-error 502 and no state change", func(t *testing.T) {
		reqBefore := len(h.GitHub().Requests())
		fingerprint := ghUnreachStateFingerprint(t, h)
		_, err := svc.Sync(ctx, train.SyncRequest{Target: "main"})
		ghFaultRequireProblem(t, err, http.StatusBadGateway, "github-error")
		reqs := ghUnreachRequestsSince(h.GitHub(), reqBefore)
		if len(reqs) != 1 || reqs[0].Method != http.MethodGet || reqs[0].Status != http.StatusUnprocessableEntity {
			t.Fatalf("requests for sync = %+v, want one GET 422", reqs)
		}
		if got := ghUnreachStateFingerprint(t, h); got != fingerprint {
			t.Fatalf("rejected sync changed state:\n%s\nwant:\n%s", got, fingerprint)
		}
	})

	t.Run("train.pause advances locally without GitHub", func(t *testing.T) {
		reqBefore := len(h.GitHub().Requests())
		resp, err := svc.Pause(ctx, train.PauseRequest{Target: "main", Reason: "maintenance", RequestedBy: "ops"})
		if err != nil {
			t.Fatalf("Pause during outage: %v", err)
		}
		if resp.State != "paused" || resp.Reason != "maintenance" {
			t.Fatalf("Pause response = %+v, want paused maintenance", resp)
		}
		if len(h.GitHub().Requests()) != reqBefore {
			t.Fatal("Pause during outage called GitHub")
		}
		got := ghFaultStatus(t, ctx, svc)
		if !got.Paused.Paused || got.Paused.Reason != "maintenance" {
			t.Fatalf("status paused = %+v, want maintenance", got.Paused)
		}
	})

	t.Run("train.resume advances locally without GitHub", func(t *testing.T) {
		reqBefore := len(h.GitHub().Requests())
		resp, err := svc.Resume(ctx, train.ResumeRequest{Target: "main", RequestedBy: "ops"})
		if err != nil {
			t.Fatalf("Resume during outage: %v", err)
		}
		if resp.State != "running" {
			t.Fatalf("Resume response state = %q, want running", resp.State)
		}
		if len(h.GitHub().Requests()) != reqBefore {
			t.Fatal("Resume during outage called GitHub")
		}
		got := ghFaultStatus(t, ctx, svc)
		if got.Paused.Paused {
			t.Fatalf("status paused = %+v, want not paused", got.Paused)
		}
	})

	t.Run("train.accept advances locally without GitHub", func(t *testing.T) {
		reqBefore := len(h.GitHub().Requests())
		resp, err := svc.Accept(ctx, train.AcceptRequest{ID: segIDs[0], Reason: "known failure", RequestedBy: "ops"})
		if err != nil {
			t.Fatalf("Accept during outage: %v", err)
		}
		if resp.State != "passed" {
			t.Fatalf("Accept response state = %q, want passed", resp.State)
		}
		if len(h.GitHub().Requests()) != reqBefore {
			t.Fatal("Accept during outage called GitHub")
		}
		if got := ghFaultSegmentState(t, h, segIDs[0]); got != "passed" {
			t.Fatalf("segment state after accept = %q, want passed", got)
		}
	})

	t.Run("train.retry advances locally and leaves pending action", func(t *testing.T) {
		reqBefore := len(h.GitHub().Requests())
		resp, err := svc.Retry(ctx, train.RetryRequest{ID: segIDs[1], RequestedBy: "ops"})
		if err != nil {
			t.Fatalf("Retry during outage: %v", err)
		}
		if resp.State != "checking" {
			t.Fatalf("Retry response state = %q, want checking", resp.State)
		}
		h.WaitIdle()
		reqs := ghUnreachRequestsSince(h.GitHub(), reqBefore)
		if len(reqs) != 1 || reqs[0].Method != http.MethodPost || reqs[0].Status != http.StatusUnprocessableEntity {
			t.Fatalf("requests for retry = %+v, want one POST 422", reqs)
		}
		wantPath := "/repos/example/project/actions/runs/902/rerun-failed-jobs"
		if reqs[0].Path != wantPath {
			t.Fatalf("retry request path = %q, want %q", reqs[0].Path, wantPath)
		}
		pending := ghFaultPendingActions(ghFaultActionRows(t, h))
		if len(pending) != 1 || pending[0].Kind != "rerun_failed_jobs" {
			t.Fatalf("pending actions after retry = %+v, want one rerun_failed_jobs", pending)
		}
		if got := ghFaultSegmentState(t, h, segIDs[1]); got != "checking" {
			t.Fatalf("segment state after retry = %q, want checking", got)
		}
	})

	t.Run("train.cancel advances locally and leaves pending actions", func(t *testing.T) {
		reqBefore := len(h.GitHub().Requests())
		resp, err := svc.Cancel(ctx, train.CancelRequest{ID: segIDs[2], Reason: "obsolete", RequestedBy: "ops"})
		if err != nil {
			t.Fatalf("Cancel during outage: %v", err)
		}
		if len(resp.VoidedSegments) != 1 || resp.VoidedSegments[0] != segIDs[2] {
			t.Fatalf("Cancel voided segments = %v, want [%d]", resp.VoidedSegments, segIDs[2])
		}
		if resp.NextBase != heads[1] {
			t.Fatalf("Cancel next_base = %q, want %q", resp.NextBase, heads[1])
		}
		h.WaitIdle()
		reqs := ghUnreachRequestsSince(h.GitHub(), reqBefore)
		if len(reqs) != 2 {
			t.Fatalf("requests for cancel = %+v, want two", reqs)
		}
		wantPaths := map[string]string{
			http.MethodPatch: "/repos/example/project/pulls/" + strconv.Itoa(prByID[segIDs[2]]),
			http.MethodPost:  "/repos/example/project/actions/runs/903/cancel",
		}
		for _, req := range reqs {
			if req.Status != http.StatusUnprocessableEntity {
				t.Fatalf("cancel request = %s %s status %d, want 422", req.Method, req.Path, req.Status)
			}
			if wantPaths[req.Method] != req.Path {
				t.Fatalf("cancel request = %s %s, want %s %s", req.Method, req.Path, req.Method, wantPaths[req.Method])
			}
		}
		pending := ghFaultPendingActions(ghFaultActionRows(t, h))
		if len(pending) != 3 {
			t.Fatalf("pending actions after cancel = %+v, want three", pending)
		}
		kinds := ghUnreachActionKinds(pending)
		for _, kind := range []string{"rerun_failed_jobs", "close_check_request", "cancel_run"} {
			if kinds[kind] != 1 {
				t.Fatalf("pending action kinds = %v, want one %s", kinds, kind)
			}
		}
		if got := ghFaultSegmentState(t, h, segIDs[2]); got != "voided" {
			t.Fatalf("segment state after cancel = %q, want voided", got)
		}
		if got := ghUnreachTargetNextBase(t, h); got != heads[1] {
			t.Fatalf("target next_base after cancel = %q, want %q", got, heads[1])
		}
	})

	outageRequests := ghUnreachRequestsSince(h.GitHub(), outageStart)
	if len(outageRequests) != 6 {
		t.Fatalf("outage requests = %d, want 6: %+v", len(outageRequests), outageRequests)
	}
	for _, req := range outageRequests {
		if req.Status != http.StatusUnprocessableEntity {
			t.Fatalf("outage request %s %s status = %d, want 422", req.Method, req.Path, req.Status)
		}
	}
	if faults := h.GitHub().UnconsumedFaults(); len(faults) != 0 {
		t.Fatalf("unconsumed faults at recovery boundary = %+v, want none", faults)
	}

	t.Run("recovery reconciles pending actions without duplicate rerun", func(t *testing.T) {
		h.Clock().Advance(2 * time.Second)
		h.WaitIdle()
		rows := ghFaultActionRows(t, h)
		if pending := ghFaultPendingActions(rows); len(pending) != 0 {
			t.Fatalf("pending actions after recovery = %+v, want none", pending)
		}
		for _, row := range rows {
			if row.Status != "done" {
				t.Fatalf("action %d kind %s status = %q, want done", row.ID, row.Kind, row.Status)
			}
		}
		rerunRows := ghFaultActionsByKind(rows, "rerun_failed_jobs")
		if len(rerunRows) != 1 || rerunRows[0].Status != "done" {
			t.Fatalf("rerun actions = %+v, want one done", rerunRows)
		}
		var result struct {
			RunID   int64 `json:"run_id"`
			Attempt int   `json:"attempt"`
		}
		if err := json.Unmarshal([]byte(rerunRows[0].Result), &result); err != nil {
			t.Fatalf("decoding rerun action result %q: %v", rerunRows[0].Result, err)
		}
		if result.RunID != 902 || result.Attempt != 2 {
			t.Fatalf("rerun action result = %+v, want run 902 attempt 2", result)
		}

		rerunPath := "/repos/example/project/actions/runs/902/rerun-failed-jobs"
		rerunReqs := ghFaultRequests(h.GitHub(), func(req testkit.Request) bool {
			return req.Method == http.MethodPost && req.Path == rerunPath
		})
		if len(rerunReqs) != 1 || rerunReqs[0].Status != http.StatusUnprocessableEntity {
			t.Fatalf("rerun requests = %+v, want one 422 with no resend", rerunReqs)
		}
		closePath := "/repos/example/project/pulls/" + strconv.Itoa(prByID[segIDs[2]])
		closeReqs := ghFaultRequests(h.GitHub(), func(req testkit.Request) bool {
			return req.Method == http.MethodPatch && req.Path == closePath
		})
		if len(closeReqs) != 2 || closeReqs[0].Status != http.StatusUnprocessableEntity || closeReqs[1].Status != http.StatusOK {
			t.Fatalf("close check request calls = %+v, want [422 200]", closeReqs)
		}
		cancelReqs := ghFaultRequests(h.GitHub(), func(req testkit.Request) bool {
			return req.Method == http.MethodPost && req.Path == "/repos/example/project/actions/runs/903/cancel"
		})
		if len(cancelReqs) != 2 || cancelReqs[0].Status != http.StatusUnprocessableEntity || cancelReqs[1].Status != http.StatusConflict {
			t.Fatalf("cancel run calls = %+v, want [422 409]", cancelReqs)
		}
		runReads := ghFaultRequests(h.GitHub(), func(req testkit.Request) bool {
			return req.Method == http.MethodGet && req.Path == "/repos/example/project/actions/runs/902"
		})
		if len(runReads) == 0 || runReads[len(runReads)-1].Status != http.StatusOK {
			t.Fatalf("rerun reconciliation run reads = %+v, want a 200", runReads)
		}

		h.Clock().Advance(2 * time.Second)
		h.WaitIdle()
		rerunReqs = ghFaultRequests(h.GitHub(), func(req testkit.Request) bool {
			return req.Method == http.MethodPost && req.Path == rerunPath
		})
		if len(rerunReqs) != 1 {
			t.Fatalf("rerun requests after extra idle cycle = %d, want 1", len(rerunReqs))
		}
		if got := ghFaultSegmentState(t, h, segIDs[0]); got != "passed" {
			t.Fatalf("segment 1 state after recovery = %q, want passed", got)
		}
		if got := ghFaultSegmentState(t, h, segIDs[1]); got != "checking" {
			t.Fatalf("segment 2 state after recovery = %q, want checking", got)
		}
		if got := ghFaultSegmentState(t, h, segIDs[2]); got != "voided" {
			t.Fatalf("segment 3 state after recovery = %q, want voided", got)
		}
		if got := ghUnreachTargetNextBase(t, h); got != heads[1] {
			t.Fatalf("target next_base after recovery = %q, want %q", got, heads[1])
		}
	})
}
