package l1

import (
	"context"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/merge-train/internal/testkit"
	"github.com/wangzw/merge-train/internal/train"
)

func checksSourcesStart(t *testing.T, opts ...testkit.Option) (*testkit.Harness, context.Context, string) {
	t.Helper()
	options := []testkit.Option{
		testkit.WithTier(testkit.TierL1),
		testkit.WithRepoFixture("linear"),
		testkit.WithTimeout(testkit.HangTimeout),
		testkit.WithConfigOverride("train.poll-interval", time.Hour),
	}
	h := testkit.NewHarness(t, append(options, opts...)...)
	h.Start()
	ctx, cancel := context.WithTimeout(context.Background(), testkit.HangTimeout)
	t.Cleanup(cancel)
	if err := h.Service().TickNow(ctx, "main"); err != nil {
		t.Fatalf("initial TickNow(main): %v", err)
	}
	return h, ctx, h.Repo().Head("main")
}

func checksSourcesSubmitChecking(t *testing.T, h *testkit.Harness, ctx context.Context, base, branch string) (int64, string, int) {
	t.Helper()
	name := strings.ReplaceAll(branch, "/", "-")
	wt := h.Repo().Worktree("checks-" + name)
	head := wt.Commit("train/main/"+branch, map[string]string{"checks/" + name + ".txt": branch + "\n"})
	wt.Push("train/main/" + branch)
	submitted, err := h.Service().Submit(ctx, train.SubmitRequest{
		Target:      "main",
		Branch:      "train/main/" + branch,
		Head:        head,
		Base:        base,
		Tag:         "checks",
		RequestedBy: "session-a",
	})
	if err != nil {
		t.Fatalf("Submit(%s): %v", branch, err)
	}
	if err := h.Service().TickNow(ctx, "main"); err != nil {
		t.Fatalf("TickNow starting checks: %v", err)
	}
	h.WaitIdle()
	testkit.RequireSegmentState(t, h, int(submitted.SegmentID), "checking")
	status := checksSourcesStatus(t, h, ctx)
	seg := checksSourcesSegment(t, status, submitted.SegmentID)
	if seg.CheckPR == nil {
		t.Fatalf("segment %d has no check request after starting checks: %+v", submitted.SegmentID, seg)
	}
	return submitted.SegmentID, head, *seg.CheckPR
}

func checksSourcesTick(t *testing.T, h *testkit.Harness, ctx context.Context) {
	t.Helper()
	if err := h.Service().TickNow(ctx, "main"); err != nil {
		t.Fatalf("TickNow: %v", err)
	}
	h.WaitIdle()
}

func checksSourcesStatus(t *testing.T, h *testkit.Harness, ctx context.Context) train.StatusResponse {
	t.Helper()
	status, err := h.Service().Status(ctx, train.StatusRequest{Target: "main"})
	if err != nil {
		t.Fatalf("Status: %v", err)
	}
	return status
}

func checksSourcesSegment(t *testing.T, status train.StatusResponse, id int64) train.SegmentStatus {
	t.Helper()
	for _, seg := range status.Segments {
		if seg.SegmentID == id {
			return seg
		}
	}
	t.Fatalf("segment %d not found in status %+v", id, status)
	return train.SegmentStatus{}
}

func checksSourcesRequireChecking(t *testing.T, h *testkit.Harness, ctx context.Context, id int64) train.SegmentStatus {
	t.Helper()
	testkit.RequireSegmentState(t, h, int(id), "checking")
	status := checksSourcesStatus(t, h, ctx)
	seg := checksSourcesSegment(t, status, id)
	if seg.State != "checking" {
		t.Fatalf("segment %d state = %q, want checking", id, seg.State)
	}
	if seg.BlockedBy != "waiting_for_check" {
		t.Fatalf("segment %d blocked_by = %q, want waiting_for_check", id, seg.BlockedBy)
	}
	return seg
}

func checksSourcesRequireLanded(t *testing.T, h *testkit.Harness, ctx context.Context, id int64, head string) {
	t.Helper()
	testkit.RequireSegmentState(t, h, int(id), "landed")
	status := checksSourcesStatus(t, h, ctx)
	if status.TargetHead != head {
		t.Fatalf("target head = %s, want %s", status.TargetHead, head)
	}
	if remote, ok := h.Repo().RemoteHead("main"); !ok || remote != head {
		t.Fatalf("remote main head = %q (exists=%t), want %s", remote, ok, head)
	}
}

func checksSourcesCheckRunQuery(t *testing.T, h *testkit.Harness, head, name, appID string) testkit.Request {
	t.Helper()
	for _, req := range h.GitHub().Requests() {
		if req.Method != "GET" || !strings.HasSuffix(req.Path, "/commits/"+head+"/check-runs") {
			continue
		}
		if req.Query.Get("check_name") != name || req.Query.Get("filter") != "latest" {
			continue
		}
		if req.Query.Get("app_id") != appID {
			continue
		}
		return req
	}
	t.Fatalf("no check-runs query for head %s name %q app_id %q; requests: %s", head, name, appID, checksSourcesRequestSummary(h))
	return testkit.Request{}
}

func checksSourcesRequireStatusRequest(t *testing.T, h *testkit.Harness, head string) testkit.Request {
	t.Helper()
	for _, req := range h.GitHub().Requests() {
		if req.Method == "GET" && strings.HasSuffix(req.Path, "/commits/"+head+"/status") {
			return req
		}
	}
	t.Fatalf("no commit status request for head %s; requests: %s", head, checksSourcesRequestSummary(h))
	return testkit.Request{}
}

func checksSourcesAssertNoStatusRequests(t *testing.T, h *testkit.Harness, head string) {
	t.Helper()
	for _, req := range h.GitHub().Requests() {
		if req.Method == "GET" && strings.HasSuffix(req.Path, "/commits/"+head+"/status") {
			t.Errorf("unexpected commit status request for head %s: %+v", head, req)
		}
	}
}

func checksSourcesRequestSummary(h *testkit.Harness) string {
	var b strings.Builder
	for _, req := range h.GitHub().Requests() {
		b.WriteString("\n  ")
		b.WriteString(req.Method)
		b.WriteString(" ")
		b.WriteString(req.Path)
		if len(req.Query) > 0 {
			b.WriteString("?")
			for key, values := range req.Query {
				b.WriteString(key)
				b.WriteString("=")
				b.WriteString(strings.Join(values, ","))
				b.WriteString("&")
			}
		}
	}
	return b.String()
}

func checksSourcesDaemonLog(t *testing.T, h *testkit.Harness) string {
	t.Helper()
	path := filepath.Join(h.ProjectDir(), ".merge-train", "logs", "daemon.log")
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("reading daemon log %s: %v", path, err)
	}
	return string(data)
}

func checksSourcesLastSeq(h *testkit.Harness) int {
	last := 0
	for _, req := range h.GitHub().Requests() {
		if req.Seq > last {
			last = req.Seq
		}
	}
	return last
}

func checksSourcesRequestsAfter(h *testkit.Harness, seq int) []testkit.Request {
	var out []testkit.Request
	for _, req := range h.GitHub().Requests() {
		if req.Seq > seq {
			out = append(out, req)
		}
	}
	return out
}

func checksSourcesRequirePlanLimitThenRuleset(t *testing.T, h *testkit.Harness, afterSeq int, protectionPath, rulesetPath string) {
	t.Helper()
	protectionSeq := 0
	for _, req := range checksSourcesRequestsAfter(h, afterSeq) {
		if req.Method != http.MethodGet {
			continue
		}
		if req.Path == protectionPath {
			if req.Status != http.StatusForbidden {
				t.Fatalf("post-injection protection request status = %d, want 403; requests: %s", req.Status, checksSourcesRequestSummary(h))
			}
			protectionSeq = req.Seq
			break
		}
	}
	if protectionSeq == 0 {
		t.Fatalf("no post-injection protection request recorded; requests: %s", checksSourcesRequestSummary(h))
	}
	for _, req := range checksSourcesRequestsAfter(h, protectionSeq) {
		if req.Method == http.MethodGet && req.Path == rulesetPath {
			return
		}
	}
	t.Fatalf("no ruleset request after protection 403 at seq %d; requests: %s", protectionSeq, checksSourcesRequestSummary(h))
}

// TestChecksSourcesPlanUnavailableProtection checks a plan-limited protection 403 is treated as no declaration under periodic ticks and logs no failure.
func TestChecksSourcesPlanUnavailableProtection(t *testing.T) {
	h, ctx, base := checksSourcesStart(t,
		testkit.WithConfigOverride("train.cleanup-interval", 2*time.Hour),
	)
	protectionPath := "/repos/example/project/branches/main/protection"
	rulesetPath := "/repos/example/project/rules/branches/main"
	injectedSeq := checksSourcesLastSeq(h)
	h.GitHub().Inject(testkit.Fault{
		Endpoint: "GET " + protectionPath,
		Status:   http.StatusForbidden,
		Body:     `{"message":"Upgrade to GitHub Pro or make this repository public to enable this feature."}`,
		Times:    3,
	})

	id, head, _ := checksSourcesSubmitChecking(t, h, ctx, base, "plan-unavailable")
	checksSourcesRequirePlanLimitThenRuleset(t, h, injectedSeq, protectionPath, rulesetPath)

	h.GitHub().SetChecks(head, testkit.CheckRun{
		ID: 3101, Name: "unit", AppID: 1, Status: "completed", Conclusion: "success", CheckSuiteID: 3201,
	})
	periodicSeq := checksSourcesLastSeq(h)
	h.Clock().Advance(time.Hour)
	testkit.Eventually(t, testkit.HangTimeout, func() bool {
		for _, req := range checksSourcesRequestsAfter(h, periodicSeq) {
			if req.Method == http.MethodGet && strings.HasSuffix(req.Path, "/commits/"+head+"/status") {
				return true
			}
		}
		return false
	})
	h.WaitIdle()
	checksSourcesRequireLanded(t, h, ctx, id, head)
	checksSourcesRequirePlanLimitThenRuleset(t, h, periodicSeq, protectionPath, rulesetPath)

	var unfilteredCheckRuns, statusRequests bool
	for _, req := range checksSourcesRequestsAfter(h, periodicSeq) {
		if req.Method != http.MethodGet {
			continue
		}
		switch {
		case strings.HasSuffix(req.Path, "/commits/"+head+"/check-runs"):
			if req.Query.Get("check_name") == "" && req.Query.Get("app_id") == "" {
				unfilteredCheckRuns = true
			}
		case strings.HasSuffix(req.Path, "/commits/"+head+"/status"):
			statusRequests = true
		}
	}
	if !unfilteredCheckRuns {
		t.Fatalf("no unfiltered check-runs query for head %s under All=true; requests: %s", head, checksSourcesRequestSummary(h))
	}
	if !statusRequests {
		t.Fatalf("no commit status request for head %s under All=true; requests: %s", head, checksSourcesRequestSummary(h))
	}

	const secondTickMarker = "second-tick-marker"
	h.GitHub().Inject(testkit.Fault{
		Endpoint: "GET " + protectionPath,
		Status:   http.StatusForbidden,
		Body:     `{"message":"Resource not accessible by integration ` + secondTickMarker + `"}`,
		Times:    1,
	})
	// tickerLoop, capacityPoller and runFollower all arm After(poll-interval);
	// cleanup uses a different interval, so three pending 1h timers mean the ticker re-armed.
	waitCtx, cancelWait := context.WithTimeout(context.Background(), testkit.HangTimeout)
	defer cancelWait()
	if err := h.Clock().WaitForPendingAfter(waitCtx, time.Hour, 3); err != nil {
		t.Fatalf("waiting for periodic ticker to re-arm: %v", err)
	}
	h.Clock().Advance(time.Hour)
	logPath := filepath.Join(h.ProjectDir(), ".merge-train", "logs", "daemon.log")
	testkit.Eventually(t, testkit.HangTimeout, func() bool {
		data, err := os.ReadFile(logPath)
		return err == nil && strings.Contains(string(data), secondTickMarker)
	})
	h.WaitIdle()

	logText := checksSourcesDaemonLog(t, h)
	var tickFailedLines []string
	for _, line := range strings.Split(logText, "\n") {
		if strings.Contains(line, "train target tick failed") {
			tickFailedLines = append(tickFailedLines, line)
		}
	}
	if len(tickFailedLines) != 1 {
		t.Fatalf("target tick failed log lines = %d, want 1 from the marked second tick:\n%s", len(tickFailedLines), logText)
	}
	if !strings.Contains(tickFailedLines[0], secondTickMarker) {
		t.Fatalf("target tick failed log line = %q, want second-tick marker %q", tickFailedLines[0], secondTickMarker)
	}
	if strings.Contains(logText, "Upgrade to GitHub Pro") {
		t.Fatalf("daemon log contains plan-limited protection error:\n%s", logText)
	}
}

// TestChecksSourcesUnionAndSingleSources checks that branch protection, rulesets and their union contribute required checks.
func TestChecksSourcesUnionAndSingleSources(t *testing.T) {
	t.Run("branch protection only enforces its required check", func(t *testing.T) {
		h, ctx, base := checksSourcesStart(t)
		h.GitHub().SetProtection("main", testkit.RequiredCheck{Context: "unit", AppID: 1})
		id, head, _ := checksSourcesSubmitChecking(t, h, ctx, base, "protection")
		h.GitHub().SetChecks(head, testkit.CheckRun{
			ID: 1101, Name: "other", AppID: 1, Status: "completed", Conclusion: "success", CheckSuiteID: 1201,
		})
		checksSourcesTick(t, h, ctx)
		checksSourcesRequireChecking(t, h, ctx, id)
		checksSourcesCheckRunQuery(t, h, head, "unit", "1")
		checksSourcesAssertNoStatusRequests(t, h, head)

		h.GitHub().SetChecks(head, testkit.CheckRun{
			ID: 1102, Name: "unit", AppID: 1, Status: "completed", Conclusion: "success", CheckSuiteID: 1202,
		})
		checksSourcesTick(t, h, ctx)
		checksSourcesRequireLanded(t, h, ctx, id, head)
	})

	t.Run("ruleset only enforces its unbound check", func(t *testing.T) {
		h, ctx, base := checksSourcesStart(t)
		h.GitHub().SetRuleset("main", testkit.RequiredCheck{Context: "lint"})
		id, head, _ := checksSourcesSubmitChecking(t, h, ctx, base, "ruleset")
		h.GitHub().SetChecks(head, testkit.CheckRun{
			ID: 1301, Name: "other", AppID: 3, Status: "completed", Conclusion: "success", CheckSuiteID: 1401,
		})
		checksSourcesTick(t, h, ctx)
		checksSourcesRequireChecking(t, h, ctx, id)
		checksSourcesCheckRunQuery(t, h, head, "lint", "")
		checksSourcesRequireStatusRequest(t, h, head)

		h.GitHub().SetChecks(head, testkit.CheckRun{
			ID: 1302, Name: "lint", AppID: 7, Status: "completed", Conclusion: "success", CheckSuiteID: 1402,
		})
		checksSourcesTick(t, h, ctx)
		checksSourcesRequireLanded(t, h, ctx, id, head)
	})

	t.Run("union enforces ruleset check alongside protection", func(t *testing.T) {
		h, ctx, base := checksSourcesStart(t)
		h.GitHub().SetProtection("main", testkit.RequiredCheck{Context: "unit", AppID: 1})
		h.GitHub().SetRuleset("main", testkit.RequiredCheck{Context: "lint"})
		id, head, _ := checksSourcesSubmitChecking(t, h, ctx, base, "union-ruleset")
		h.GitHub().SetChecks(head,
			testkit.CheckRun{ID: 1501, Name: "unit", AppID: 1, Status: "completed", Conclusion: "success", CheckSuiteID: 1601},
			testkit.CheckRun{ID: 1502, Name: "other", AppID: 1, Status: "completed", Conclusion: "success", CheckSuiteID: 1602},
		)
		checksSourcesTick(t, h, ctx)
		checksSourcesRequireChecking(t, h, ctx, id)
		checksSourcesCheckRunQuery(t, h, head, "unit", "1")
		checksSourcesCheckRunQuery(t, h, head, "lint", "")

		h.GitHub().SetCommitStatuses(head, testkit.Status{ID: 1, Context: "lint", State: "success"})
		checksSourcesTick(t, h, ctx)
		checksSourcesRequireLanded(t, h, ctx, id, head)
	})

	t.Run("union enforces protection check alongside ruleset", func(t *testing.T) {
		h, ctx, base := checksSourcesStart(t)
		h.GitHub().SetProtection("main", testkit.RequiredCheck{Context: "unit", AppID: 1})
		h.GitHub().SetRuleset("main", testkit.RequiredCheck{Context: "lint"})
		id, head, _ := checksSourcesSubmitChecking(t, h, ctx, base, "union-protection")
		h.GitHub().SetCommitStatuses(head, testkit.Status{ID: 2, Context: "lint", State: "success"})
		h.GitHub().SetChecks(head, testkit.CheckRun{
			ID: 1701, Name: "other", AppID: 1, Status: "completed", Conclusion: "success", CheckSuiteID: 1801,
		})
		checksSourcesTick(t, h, ctx)
		checksSourcesRequireChecking(t, h, ctx, id)
		checksSourcesCheckRunQuery(t, h, head, "unit", "1")
		checksSourcesCheckRunQuery(t, h, head, "lint", "")

		h.GitHub().SetChecks(head, testkit.CheckRun{
			ID: 1702, Name: "unit", AppID: 1, Status: "completed", Conclusion: "success", CheckSuiteID: 1802,
		})
		checksSourcesTick(t, h, ctx)
		checksSourcesRequireLanded(t, h, ctx, id, head)
	})
}

// TestChecksBindingAndCommitStatusIdentity checks app binding and commit status eligibility for required checks.
func TestChecksBindingAndCommitStatusIdentity(t *testing.T) {
	t.Run("bound check rejects wrong app and commit status", func(t *testing.T) {
		h, ctx, base := checksSourcesStart(t)
		h.GitHub().SetProtection("main", testkit.RequiredCheck{Context: "unit", AppID: 1})
		id, head, _ := checksSourcesSubmitChecking(t, h, ctx, base, "bound")
		h.GitHub().SetChecks(head,
			testkit.CheckRun{ID: 2101, Name: "unit", AppID: 2, Status: "completed", Conclusion: "success", CheckSuiteID: 2201},
			testkit.CheckRun{ID: 2102, Name: "other", AppID: 1, Status: "completed", Conclusion: "success", CheckSuiteID: 2202},
		)
		h.GitHub().SetCommitStatuses(head, testkit.Status{ID: 1, Context: "unit", State: "success"})
		checksSourcesTick(t, h, ctx)
		checksSourcesRequireChecking(t, h, ctx, id)
		checksSourcesCheckRunQuery(t, h, head, "unit", "1")
		checksSourcesAssertNoStatusRequests(t, h, head)

		h.GitHub().SetChecks(head, testkit.CheckRun{
			ID: 2103, Name: "unit", AppID: 1, Status: "completed", Conclusion: "success", CheckSuiteID: 2203,
		})
		checksSourcesTick(t, h, ctx)
		checksSourcesRequireLanded(t, h, ctx, id, head)
	})

	t.Run("unbound check accepts any app check run", func(t *testing.T) {
		h, ctx, base := checksSourcesStart(t)
		h.GitHub().SetProtection("main", testkit.RequiredCheck{Context: "lint"})
		id, head, _ := checksSourcesSubmitChecking(t, h, ctx, base, "unbound-run")
		h.GitHub().SetChecks(head, testkit.CheckRun{
			ID: 2301, Name: "lint", AppID: 77, Status: "completed", Conclusion: "success", CheckSuiteID: 2401,
		})
		checksSourcesTick(t, h, ctx)
		checksSourcesRequireLanded(t, h, ctx, id, head)
		checksSourcesCheckRunQuery(t, h, head, "lint", "")
	})

	t.Run("unbound check can be satisfied by commit status", func(t *testing.T) {
		h, ctx, base := checksSourcesStart(t)
		h.GitHub().SetProtection("main", testkit.RequiredCheck{Context: "lint"})
		id, head, _ := checksSourcesSubmitChecking(t, h, ctx, base, "unbound-status")
		h.GitHub().SetChecks(head, testkit.CheckRun{
			ID: 2501, Name: "other", AppID: 1, Status: "completed", Conclusion: "success", CheckSuiteID: 2601,
		})
		h.GitHub().SetCommitStatuses(head, testkit.Status{ID: 2, Context: "lint", State: "success", Description: "ok"})
		checksSourcesTick(t, h, ctx)
		checksSourcesRequireLanded(t, h, ctx, id, head)
		checksSourcesCheckRunQuery(t, h, head, "lint", "")
		checksSourcesRequireStatusRequest(t, h, head)
	})
}

// TestChecksQueryFilterUsesLatest checks that latest check-run selection uses started time and filter parameters.
func TestChecksQueryFilterUsesLatest(t *testing.T) {
	t.Run("newer success overrides older failure", func(t *testing.T) {
		h, ctx, base := checksSourcesStart(t)
		h.GitHub().SetProtection("main", testkit.RequiredCheck{Context: "unit", AppID: 1})
		id, head, _ := checksSourcesSubmitChecking(t, h, ctx, base, "latest-success")
		now := h.Clock().Now()
		h.GitHub().SetChecks(head,
			testkit.CheckRun{
				ID: 2701, Name: "unit", AppID: 1, Status: "completed", Conclusion: "failure", CheckSuiteID: 2801,
				StartedAt: now.Add(-2 * time.Minute), CompletedAt: now.Add(-2 * time.Minute),
			},
			testkit.CheckRun{
				ID: 2702, Name: "unit", AppID: 1, Status: "completed", Conclusion: "success", CheckSuiteID: 2802,
				StartedAt: now.Add(-time.Minute), CompletedAt: now.Add(-time.Minute),
			},
		)
		checksSourcesTick(t, h, ctx)
		checksSourcesRequireLanded(t, h, ctx, id, head)
		checksSourcesCheckRunQuery(t, h, head, "unit", "1")
	})

	t.Run("newer failure overrides older success", func(t *testing.T) {
		h, ctx, base := checksSourcesStart(t)
		h.GitHub().SetProtection("main", testkit.RequiredCheck{Context: "unit", AppID: 1})
		id, head, _ := checksSourcesSubmitChecking(t, h, ctx, base, "latest-failure")
		now := h.Clock().Now()
		h.GitHub().SetChecks(head,
			testkit.CheckRun{
				ID: 2901, Name: "unit", AppID: 1, Status: "completed", Conclusion: "success", CheckSuiteID: 3001,
				StartedAt: now.Add(-2 * time.Minute), CompletedAt: now.Add(-2 * time.Minute),
			},
			testkit.CheckRun{
				ID: 2902, Name: "unit", AppID: 1, Status: "completed", Conclusion: "failure", CheckSuiteID: 3002,
				StartedAt: now.Add(-time.Minute), CompletedAt: now.Add(-time.Minute),
			},
		)
		checksSourcesTick(t, h, ctx)
		testkit.RequireSegmentState(t, h, int(id), "failed")
		checksSourcesCheckRunQuery(t, h, head, "unit", "1")
	})
}
