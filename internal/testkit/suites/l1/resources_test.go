package l1

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/merge-train/internal/testkit"
	"github.com/wangzw/merge-train/internal/train"
)

type resourcesRunnerSpec struct {
	pool string
	busy bool
}

func resourcesL1Runners(specs ...resourcesRunnerSpec) []testkit.Runner {
	out := make([]testkit.Runner, 0, len(specs))
	for i, spec := range specs {
		out = append(out, testkit.Runner{
			ID:     int64(i + 1),
			Name:   fmt.Sprintf("runner-%d", i+1),
			Status: "online",
			Busy:   spec.busy,
			Labels: []string{"self-hosted", spec.pool},
		})
	}
	return out
}

func resourcesL1Harness(t *testing.T, prepare func(*testkit.Harness), opts ...testkit.Option) *testkit.Harness {
	t.Helper()
	base := []testkit.Option{
		testkit.WithTier(testkit.TierL1),
		testkit.WithRepoFixture("linear"),
		testkit.WithTimeout(testkit.HangTimeout),
	}
	base = append(base, opts...)
	h := testkit.NewHarness(t, base...)
	if prepare != nil {
		prepare(h)
	}
	h.Start()
	return h
}

func resourcesL1Context(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), testkit.HangTimeout)
	t.Cleanup(cancel)
	return ctx
}

func resourcesL1Baseline(t *testing.T, h *testkit.Harness, ctx context.Context) string {
	t.Helper()
	if err := h.Service().TickNow(ctx, "main"); err != nil {
		t.Fatalf("initial TickNow(main): %v", err)
	}
	h.WaitIdle()
	return h.Repo().Head("main")
}

func resourcesL1Commit(t *testing.T, wt *testkit.Worktree, branch, marker string) string {
	t.Helper()
	head := wt.Commit(branch, map[string]string{"resources.txt": marker + "\n"})
	wt.Push(branch)
	return head
}

func resourcesL1Submit(t *testing.T, h *testkit.Harness, ctx context.Context, target, branch, head, base string) int64 {
	t.Helper()
	resp, err := h.Service().Submit(ctx, train.SubmitRequest{
		Target:      target,
		Branch:      branch,
		Head:        head,
		Base:        base,
		Tag:         "resources",
		RequestedBy: "session-resources",
	})
	if err != nil {
		t.Fatalf("Submit(%s): %v", branch, err)
	}
	if resp.State != "accepted" {
		t.Fatalf("Submit(%s) state = %q, want accepted", branch, resp.State)
	}
	return resp.SegmentID
}

func resourcesL1Tick(t *testing.T, h *testkit.Harness, ctx context.Context, target string) {
	t.Helper()
	if err := h.Service().TickNow(ctx, target); err != nil {
		t.Fatalf("TickNow(%s): %v", target, err)
	}
	h.WaitIdle()
}

func resourcesL1Status(t *testing.T, h *testkit.Harness, ctx context.Context, target string) train.StatusResponse {
	t.Helper()
	status, err := h.Service().Status(ctx, train.StatusRequest{Target: target})
	if err != nil {
		t.Fatalf("Status(%s): %v", target, err)
	}
	return status
}

func resourcesL1Segment(t *testing.T, status train.StatusResponse, id int64) train.SegmentStatus {
	t.Helper()
	for _, seg := range status.Segments {
		if seg.SegmentID == id {
			return seg
		}
	}
	t.Fatalf("segment %d not found in status %+v", id, status)
	return train.SegmentStatus{}
}

func resourcesL1CheckPR(t *testing.T, h *testkit.Harness, id int64) int {
	t.Helper()
	var pr sql.NullInt64
	if err := h.ReadOnlyDB().QueryRow("SELECT check_pr FROM segments WHERE id = ?", id).Scan(&pr); err != nil {
		t.Fatalf("reading check_pr for segment %d: %v", id, err)
	}
	if !pr.Valid || pr.Int64 <= 0 {
		t.Fatalf("segment %d check_pr = %v, want a pull request number", id, pr)
	}
	return int(pr.Int64)
}

func resourcesL1InProgressRequestCount(h *testkit.Harness) int {
	count := 0
	for _, req := range h.GitHub().Requests() {
		if req.Method == http.MethodGet &&
			req.Path == "/repos/example/project/actions/runs" &&
			req.Query.Get("status") == "queued" {
			count++
		}
	}
	return count
}

func resourcesL1RequiredChecksRequestCount(h *testkit.Harness) int {
	count := 0
	for _, req := range h.GitHub().Requests() {
		if req.Method == http.MethodGet && req.Path == "/repos/example/project/branches/main/protection" {
			count++
		}
	}
	return count
}

func resourcesL1WaitForTimers(t *testing.T, h *testkit.Harness, interval time.Duration) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), testkit.HangTimeout)
	defer cancel()
	deadline := h.Clock().Now().Add(interval)
	if err := h.Clock().WaitForWaiters(ctx, deadline, 2); err != nil {
		t.Fatalf("waiting for ticker and capacity poller timers at %v: %v", deadline, err)
	}
}

func resourcesL1AdvanceForRefresh(t *testing.T, h *testkit.Harness, interval time.Duration) {
	t.Helper()
	resourcesL1WaitForTimers(t, h, interval)
	before := resourcesL1InProgressRequestCount(h)
	h.Clock().Advance(interval)
	testkit.Eventually(t, testkit.HangTimeout, func() bool {
		return resourcesL1InProgressRequestCount(h) > before
	})
	h.WaitIdle()
}

func resourcesL1RequirePtr(t *testing.T, what string, got *int, want int) {
	t.Helper()
	if got == nil {
		t.Fatalf("%s = nil, want %d", what, want)
	}
	if *got != want {
		t.Fatalf("%s = %d, want %d", what, *got, want)
	}
}

func resourcesL1RequireNil(t *testing.T, what string, got *int) {
	t.Helper()
	if got != nil {
		t.Fatalf("%s = %d, want nil", what, *got)
	}
}

func resourcesL1RequireSelfHosted(t *testing.T, status train.StatusResponse, pool string, online, busy, pending, available int) {
	t.Helper()
	res, ok := status.Resources[pool]
	if !ok {
		t.Fatalf("resources missing pool %q: %+v", pool, status.Resources)
	}
	resourcesL1RequirePtr(t, pool+".online", res.Online, online)
	resourcesL1RequirePtr(t, pool+".busy", res.Busy, busy)
	if res.Pending != pending {
		t.Fatalf("%s.pending = %d, want %d", pool, res.Pending, pending)
	}
	resourcesL1RequirePtr(t, pool+".available", res.Available, available)
	resourcesL1RequireNil(t, pool+".max_concurrent_jobs", res.MaxConcurrentJobs)
	resourcesL1RequireNil(t, pool+".in_progress", res.InProgress)
}

func resourcesL1RequireHosted(t *testing.T, status train.StatusResponse, max *int, inProgress, pending int, available *int) {
	t.Helper()
	res, ok := status.Resources["hosted"]
	if !ok {
		t.Fatalf("resources missing hosted pool: %+v", status.Resources)
	}
	resourcesL1RequireNil(t, "hosted.online", res.Online)
	resourcesL1RequireNil(t, "hosted.busy", res.Busy)
	if max == nil {
		resourcesL1RequireNil(t, "hosted.max_concurrent_jobs", res.MaxConcurrentJobs)
	} else {
		resourcesL1RequirePtr(t, "hosted.max_concurrent_jobs", res.MaxConcurrentJobs, *max)
	}
	resourcesL1RequirePtr(t, "hosted.in_progress", res.InProgress, inProgress)
	if res.Pending != pending {
		t.Fatalf("hosted.pending = %d, want %d", res.Pending, pending)
	}
	if available == nil {
		resourcesL1RequireNil(t, "hosted.available", res.Available)
	} else {
		resourcesL1RequirePtr(t, "hosted.available", res.Available, *available)
	}
}

func resourcesL1RequireBlocked(t *testing.T, seg train.SegmentStatus, blockedBy, detail string) {
	t.Helper()
	if seg.BlockedBy != blockedBy {
		t.Fatalf("segment %d blocked_by = %q, want %q", seg.SegmentID, seg.BlockedBy, blockedBy)
	}
	if seg.BlockedDetail == nil {
		t.Fatalf("segment %d blocked_detail = nil, want %q", seg.SegmentID, detail)
	}
	if *seg.BlockedDetail != detail {
		t.Fatalf("segment %d blocked_detail = %q, want %q", seg.SegmentID, *seg.BlockedDetail, detail)
	}
}

func resourcesL1IntPtr(value int) *int {
	copied := value
	return &copied
}

// TestResourcesCapacityFormulas checks the self-hosted, hosted and unlimited hosted capacity formulas through status snapshots.
func TestResourcesCapacityFormulas(t *testing.T) {
	interval := time.Minute

	t.Run("self-hosted subtracts busy and pending", func(t *testing.T) {
		h := resourcesL1Harness(t, func(h *testkit.Harness) {
			h.GitHub().SetRunners(resourcesL1Runners(
				resourcesRunnerSpec{pool: "linux", busy: true},
				resourcesRunnerSpec{pool: "linux", busy: false},
			)...)
		},
			testkit.WithConfigOverride("train.poll-interval", interval),
			testkit.WithConfigOverride("train.self-hosted-labels", []string{"linux"}),
		)
		ctx := resourcesL1Context(t)
		base := resourcesL1Baseline(t, h, ctx)
		status := resourcesL1Status(t, h, ctx, "main")
		resourcesL1RequireSelfHosted(t, status, "linux", 2, 1, 0, 1)
		resourcesL1RequireHosted(t, status, nil, 0, 0, nil)

		wt := h.Repo().Worktree("res-l1-formula-sh")
		head1 := resourcesL1Commit(t, wt, "train/main/res-formula-1", "formula-1")
		id1 := resourcesL1Submit(t, h, ctx, "main", "train/main/res-formula-1", head1, base)
		resourcesL1Tick(t, h, ctx, "main")
		testkit.RequireSegmentState(t, h, int(id1), "checking")
		status = resourcesL1Status(t, h, ctx, "main")
		resourcesL1RequireSelfHosted(t, status, "linux", 2, 1, 1, 0)

		head2 := resourcesL1Commit(t, wt, "train/main/res-formula-2", "formula-2")
		id2 := resourcesL1Submit(t, h, ctx, "main", "train/main/res-formula-2", head2, head1)
		resourcesL1Tick(t, h, ctx, "main")
		testkit.RequireSegmentState(t, h, int(id2), "accepted")
		status = resourcesL1Status(t, h, ctx, "main")
		seg2 := resourcesL1Segment(t, status, id2)
		resourcesL1RequireBlocked(t, seg2, "resources", "pool=linux demand=1 available=0")
		resourcesL1RequireSelfHosted(t, status, "linux", 2, 1, 1, 0)
	})

	t.Run("hosted subtracts in_progress and pending", func(t *testing.T) {
		h := resourcesL1Harness(t, func(h *testkit.Harness) {
			h.GitHub().SetInProgressJobs(2)
		},
			testkit.WithConfigOverride("train.poll-interval", interval),
			testkit.WithConfigOverride("train.max-concurrent-jobs", 3),
		)
		ctx := resourcesL1Context(t)
		base := resourcesL1Baseline(t, h, ctx)
		status := resourcesL1Status(t, h, ctx, "main")
		resourcesL1RequireHosted(t, status, resourcesL1IntPtr(3), 2, 0, resourcesL1IntPtr(1))

		wt := h.Repo().Worktree("res-l1-formula-hosted")
		head1 := resourcesL1Commit(t, wt, "train/main/res-hosted-1", "hosted-1")
		id1 := resourcesL1Submit(t, h, ctx, "main", "train/main/res-hosted-1", head1, base)
		resourcesL1Tick(t, h, ctx, "main")
		testkit.RequireSegmentState(t, h, int(id1), "checking")
		status = resourcesL1Status(t, h, ctx, "main")
		resourcesL1RequireHosted(t, status, resourcesL1IntPtr(3), 2, 1, resourcesL1IntPtr(0))

		head2 := resourcesL1Commit(t, wt, "train/main/res-hosted-2", "hosted-2")
		id2 := resourcesL1Submit(t, h, ctx, "main", "train/main/res-hosted-2", head2, head1)
		resourcesL1Tick(t, h, ctx, "main")
		testkit.RequireSegmentState(t, h, int(id2), "accepted")
		status = resourcesL1Status(t, h, ctx, "main")
		seg2 := resourcesL1Segment(t, status, id2)
		resourcesL1RequireBlocked(t, seg2, "resources", "pool=hosted demand=1 available=0")
		resourcesL1RequireHosted(t, status, resourcesL1IntPtr(3), 2, 1, resourcesL1IntPtr(0))
	})

	t.Run("unlimited hosted reports null availability", func(t *testing.T) {
		h := resourcesL1Harness(t, func(h *testkit.Harness) {
			h.GitHub().SetInProgressJobs(4)
		},
			testkit.WithConfigOverride("train.poll-interval", interval),
		)
		ctx := resourcesL1Context(t)
		base := resourcesL1Baseline(t, h, ctx)
		status := resourcesL1Status(t, h, ctx, "main")
		resourcesL1RequireHosted(t, status, nil, 4, 0, nil)

		wt := h.Repo().Worktree("res-l1-formula-unlimited")
		head := resourcesL1Commit(t, wt, "train/main/res-unlimited", "unlimited")
		id := resourcesL1Submit(t, h, ctx, "main", "train/main/res-unlimited", head, base)
		resourcesL1Tick(t, h, ctx, "main")
		testkit.RequireSegmentState(t, h, int(id), "checking")
		status = resourcesL1Status(t, h, ctx, "main")
		resourcesL1RequireHosted(t, status, nil, 4, 0, nil)
	})
}

// TestResourcesPendingVisible checks pending reservations become visible only when GitHub occupancy includes their jobs.
func TestResourcesPendingVisible(t *testing.T) {
	interval := time.Minute

	t.Run("hosted queued job stays pending until snapshot counts it", func(t *testing.T) {
		h := resourcesL1Harness(t, func(h *testkit.Harness) {
			h.GitHub().SetInProgressJobs(0)
		},
			testkit.WithConfigOverride("train.poll-interval", interval),
			testkit.WithConfigOverride("train.max-concurrent-jobs", 4),
		)
		ctx := resourcesL1Context(t)
		base := resourcesL1Baseline(t, h, ctx)
		wt := h.Repo().Worktree("res-l1-visible-hosted")
		head := resourcesL1Commit(t, wt, "train/main/res-visible-hosted", "visible-hosted")
		id := resourcesL1Submit(t, h, ctx, "main", "train/main/res-visible-hosted", head, base)
		resourcesL1Tick(t, h, ctx, "main")
		testkit.RequireSegmentState(t, h, int(id), "checking")
		status := resourcesL1Status(t, h, ctx, "main")
		resourcesL1RequireHosted(t, status, resourcesL1IntPtr(4), 0, 1, resourcesL1IntPtr(3))

		pr := resourcesL1CheckPR(t, h, id)
		const suiteID, runID, checkID, jobID = int64(6101), int64(6102), int64(6103), int64(6104)
		h.GitHub().SetChecks(head, testkit.CheckRun{
			ID: checkID, Name: "unit", AppID: 1, Status: "in_progress", CheckSuiteID: suiteID,
		})
		h.GitHub().SetWorkflowRuns(testkit.WorkflowRun{
			ID: runID, Name: "ci", Event: "pull_request", Status: "completed", Conclusion: "success",
			HeadSHA: head, CheckSuiteID: suiteID, RunAttempt: 1, PullRequests: []int{pr},
			URL: "https://example.test/runs/6102",
		})
		h.GitHub().SetJobs(runID, testkit.Job{
			ID: jobID, RunID: runID, Name: "unit", Status: "queued", Labels: []string{"ubuntu-latest"},
		})
		resourcesL1Tick(t, h, ctx, "main")
		testkit.RequireSegmentState(t, h, int(id), "checking")
		status = resourcesL1Status(t, h, ctx, "main")
		resourcesL1RequireHosted(t, status, resourcesL1IntPtr(4), 0, 1, resourcesL1IntPtr(3))

		h.GitHub().SetInProgressJobs(1)
		resourcesL1AdvanceForRefresh(t, h, interval)
		resourcesL1Tick(t, h, ctx, "main")
		status = resourcesL1Status(t, h, ctx, "main")
		resourcesL1RequireHosted(t, status, resourcesL1IntPtr(4), 1, 0, resourcesL1IntPtr(3))
	})

	t.Run("self-hosted job becomes visible after busy runner includes it", func(t *testing.T) {
		h := resourcesL1Harness(t, func(h *testkit.Harness) {
			h.GitHub().SetRunners(resourcesL1Runners(
				resourcesRunnerSpec{pool: "linux", busy: false},
				resourcesRunnerSpec{pool: "linux", busy: false},
			)...)
		},
			testkit.WithConfigOverride("train.poll-interval", interval),
			testkit.WithConfigOverride("train.self-hosted-labels", []string{"linux"}),
		)
		ctx := resourcesL1Context(t)
		base := resourcesL1Baseline(t, h, ctx)
		wt := h.Repo().Worktree("res-l1-visible-self")
		head := resourcesL1Commit(t, wt, "train/main/res-visible-self", "visible-self")
		id := resourcesL1Submit(t, h, ctx, "main", "train/main/res-visible-self", head, base)
		resourcesL1Tick(t, h, ctx, "main")
		testkit.RequireSegmentState(t, h, int(id), "checking")
		status := resourcesL1Status(t, h, ctx, "main")
		resourcesL1RequireSelfHosted(t, status, "linux", 2, 0, 1, 1)

		pr := resourcesL1CheckPR(t, h, id)
		const suiteID, runID, checkID, jobID = int64(6201), int64(6202), int64(6203), int64(6204)
		h.GitHub().SetChecks(head, testkit.CheckRun{
			ID: checkID, Name: "unit", AppID: 1, Status: "in_progress", CheckSuiteID: suiteID,
		})
		h.GitHub().SetWorkflowRuns(testkit.WorkflowRun{
			ID: runID, Name: "ci", Event: "pull_request", Status: "completed", Conclusion: "success",
			HeadSHA: head, CheckSuiteID: suiteID, RunAttempt: 1, PullRequests: []int{pr},
			URL: "https://example.test/runs/6202",
		})
		h.GitHub().SetJobs(runID, testkit.Job{
			ID: jobID, RunID: runID, Name: "unit", Status: "queued", Labels: []string{"self-hosted", "linux"},
		})
		resourcesL1Tick(t, h, ctx, "main")
		status = resourcesL1Status(t, h, ctx, "main")
		resourcesL1RequireSelfHosted(t, status, "linux", 2, 0, 1, 1)

		h.GitHub().SetJobs(runID, testkit.Job{
			ID: jobID, RunID: runID, Name: "unit", Status: "in_progress", Labels: []string{"self-hosted", "linux"},
		})
		resourcesL1Tick(t, h, ctx, "main")
		status = resourcesL1Status(t, h, ctx, "main")
		resourcesL1RequireSelfHosted(t, status, "linux", 2, 0, 1, 1)

		h.GitHub().SetRunners(resourcesL1Runners(
			resourcesRunnerSpec{pool: "linux", busy: true},
			resourcesRunnerSpec{pool: "linux", busy: false},
		)...)
		resourcesL1AdvanceForRefresh(t, h, interval)
		resourcesL1Tick(t, h, ctx, "main")
		status = resourcesL1Status(t, h, ctx, "main")
		resourcesL1RequireSelfHosted(t, status, "linux", 2, 1, 0, 1)
	})
}

// TestResourcesDemandPerPool checks demand is recorded per pool from observed jobs and applied to later admissions.
func TestResourcesDemandPerPool(t *testing.T) {
	interval := time.Minute
	h := resourcesL1Harness(t, func(h *testkit.Harness) {
		h.GitHub().SetRunners(resourcesL1Runners(
			resourcesRunnerSpec{pool: "linux", busy: true},
			resourcesRunnerSpec{pool: "linux", busy: true},
			resourcesRunnerSpec{pool: "linux", busy: false},
			resourcesRunnerSpec{pool: "gpu", busy: true},
			resourcesRunnerSpec{pool: "gpu", busy: false},
		)...)
		h.GitHub().SetInProgressJobs(2)
	},
		testkit.WithConfigOverride("train.poll-interval", interval),
		testkit.WithConfigOverride("train.max-concurrent-jobs", 5),
		testkit.WithConfigOverride("train.self-hosted-labels", []string{"linux", "gpu"}),
	)
	ctx := resourcesL1Context(t)
	base := resourcesL1Baseline(t, h, ctx)
	status := resourcesL1Status(t, h, ctx, "main")
	resourcesL1RequireHosted(t, status, resourcesL1IntPtr(5), 2, 0, resourcesL1IntPtr(3))
	resourcesL1RequireSelfHosted(t, status, "linux", 3, 2, 0, 1)
	resourcesL1RequireSelfHosted(t, status, "gpu", 2, 1, 0, 1)

	wt := h.Repo().Worktree("res-l1-demand")
	head1 := resourcesL1Commit(t, wt, "train/main/res-demand-1", "demand-1")
	id1 := resourcesL1Submit(t, h, ctx, "main", "train/main/res-demand-1", head1, base)
	resourcesL1Tick(t, h, ctx, "main")
	testkit.RequireSegmentState(t, h, int(id1), "checking")
	status = resourcesL1Status(t, h, ctx, "main")
	resourcesL1RequireHosted(t, status, resourcesL1IntPtr(5), 2, 1, resourcesL1IntPtr(2))
	resourcesL1RequireSelfHosted(t, status, "linux", 3, 2, 1, 0)
	resourcesL1RequireSelfHosted(t, status, "gpu", 2, 1, 1, 0)

	pr := resourcesL1CheckPR(t, h, id1)
	const suiteID, runID, checkID = int64(6301), int64(6302), int64(6303)
	h.GitHub().SetChecks(head1, testkit.CheckRun{
		ID: checkID, Name: "unit", AppID: 1, Status: "in_progress", CheckSuiteID: suiteID,
	})
	h.GitHub().SetWorkflowRuns(testkit.WorkflowRun{
		ID: runID, Name: "ci", Event: "pull_request", Status: "completed", Conclusion: "success",
		HeadSHA: head1, CheckSuiteID: suiteID, RunAttempt: 1, PullRequests: []int{pr},
		URL: "https://example.test/runs/6302",
	})
	h.GitHub().SetJobs(runID,
		testkit.Job{ID: 1, RunID: runID, Name: "hosted-1", Status: "in_progress", Labels: []string{"ubuntu-latest"}},
		testkit.Job{ID: 2, RunID: runID, Name: "hosted-2", Status: "in_progress", Labels: []string{"ubuntu-latest"}},
		testkit.Job{ID: 3, RunID: runID, Name: "linux", Status: "in_progress", Labels: []string{"self-hosted", "linux"}},
		testkit.Job{ID: 4, RunID: runID, Name: "gpu", Status: "in_progress", Labels: []string{"self-hosted", "gpu"}},
	)
	resourcesL1Tick(t, h, ctx, "main")
	status = resourcesL1Status(t, h, ctx, "main")
	resourcesL1RequireHosted(t, status, resourcesL1IntPtr(5), 2, 0, resourcesL1IntPtr(3))
	resourcesL1RequireSelfHosted(t, status, "linux", 3, 2, 0, 1)
	resourcesL1RequireSelfHosted(t, status, "gpu", 2, 1, 0, 1)

	head2 := resourcesL1Commit(t, wt, "train/main/res-demand-2", "demand-2")
	id2 := resourcesL1Submit(t, h, ctx, "main", "train/main/res-demand-2", head2, head1)
	resourcesL1Tick(t, h, ctx, "main")
	testkit.RequireSegmentState(t, h, int(id2), "checking")
	status = resourcesL1Status(t, h, ctx, "main")
	resourcesL1RequireHosted(t, status, resourcesL1IntPtr(5), 2, 2, resourcesL1IntPtr(1))
	resourcesL1RequireSelfHosted(t, status, "linux", 3, 2, 1, 0)
	resourcesL1RequireSelfHosted(t, status, "gpu", 2, 1, 1, 0)

	head3 := resourcesL1Commit(t, wt, "train/main/res-demand-3", "demand-3")
	id3 := resourcesL1Submit(t, h, ctx, "main", "train/main/res-demand-3", head3, head2)
	resourcesL1Tick(t, h, ctx, "main")
	testkit.RequireSegmentState(t, h, int(id3), "accepted")
	status = resourcesL1Status(t, h, ctx, "main")
	seg3 := resourcesL1Segment(t, status, id3)
	resourcesL1RequireBlocked(t, seg3, "resources", "pool=gpu demand=1 available=0")
	resourcesL1RequireHosted(t, status, resourcesL1IntPtr(5), 2, 2, resourcesL1IntPtr(1))
}

// TestResourcesPendingExpiry checks pending reservations stay counted past three polling cycles, refresh on reconciliation, and release when checks finish.
func TestResourcesPendingExpiry(t *testing.T) {
	interval := time.Minute
	h := resourcesL1Harness(t, func(h *testkit.Harness) {
		h.GitHub().SetInProgressJobs(0)
	},
		testkit.WithConfigOverride("train.poll-interval", interval),
		testkit.WithConfigOverride("train.max-concurrent-jobs", 1),
	)
	ctx := resourcesL1Context(t)
	base := resourcesL1Baseline(t, h, ctx)
	wt := h.Repo().Worktree("res-l1-expiry")
	head := resourcesL1Commit(t, wt, "train/main/res-expiry", "expiry")
	id := resourcesL1Submit(t, h, ctx, "main", "train/main/res-expiry", head, base)
	resourcesL1Tick(t, h, ctx, "main")
	testkit.RequireSegmentState(t, h, int(id), "checking")
	status := resourcesL1Status(t, h, ctx, "main")
	resourcesL1RequireHosted(t, status, resourcesL1IntPtr(1), 0, 1, resourcesL1IntPtr(0))

	resourcesL1WaitForTimers(t, h, interval)
	before := resourcesL1InProgressRequestCount(h)
	h.Clock().Advance(3*interval + time.Second)
	testkit.Eventually(t, testkit.HangTimeout, func() bool {
		return resourcesL1InProgressRequestCount(h) > before
	})
	h.WaitIdle()
	testkit.RequireSegmentState(t, h, int(id), "checking")
	status = resourcesL1Status(t, h, ctx, "main")
	resourcesL1RequireHosted(t, status, resourcesL1IntPtr(1), 0, 1, resourcesL1IntPtr(0))

	resourcesL1WaitForTimers(t, h, interval)
	beforePoller := resourcesL1InProgressRequestCount(h)
	beforeTicker := resourcesL1RequiredChecksRequestCount(h)
	h.Clock().Advance(2 * interval)
	testkit.Eventually(t, testkit.HangTimeout, func() bool {
		return resourcesL1InProgressRequestCount(h) > beforePoller && resourcesL1RequiredChecksRequestCount(h) > beforeTicker
	})
	h.WaitIdle()
	// Each actor tick reads required checks for checking segments and target breakage.
	if delta := resourcesL1RequiredChecksRequestCount(h) - beforeTicker; delta != 2 {
		t.Fatalf("required-check polls within refreshed window = %d, want 2 from one periodic tick", delta)
	}
	testkit.RequireSegmentState(t, h, int(id), "checking")
	status = resourcesL1Status(t, h, ctx, "main")
	resourcesL1RequireHosted(t, status, resourcesL1IntPtr(1), 0, 1, resourcesL1IntPtr(0))

	h.GitHub().SetChecks(head, testkit.CheckRun{
		ID: 6701, Name: "unit", AppID: 1, Status: "completed", Conclusion: "success", CheckSuiteID: 6702,
	})
	resourcesL1Tick(t, h, ctx, "main")
	testkit.RequireSegmentState(t, h, int(id), "landed")
	status = resourcesL1Status(t, h, ctx, "main")
	resourcesL1RequireHosted(t, status, resourcesL1IntPtr(1), 0, 0, resourcesL1IntPtr(1))
}

// TestResourcesPoolConflict checks runner multi-pool labels block admission while job multi-label conflicts prevent visibility.
func TestResourcesPoolConflict(t *testing.T) {
	interval := time.Minute

	t.Run("runner carrying multiple configured pool labels", func(t *testing.T) {
		h := resourcesL1Harness(t, func(h *testkit.Harness) {
			h.GitHub().SetRunners(testkit.Runner{
				ID: 1, Name: "runner-shared", Status: "online", Busy: false,
				Labels: []string{"self-hosted", "linux", "gpu"},
			})
		},
			testkit.WithConfigOverride("train.poll-interval", interval),
			testkit.WithConfigOverride("train.self-hosted-labels", []string{"linux", "gpu"}),
		)
		ctx := resourcesL1Context(t)
		base := resourcesL1Baseline(t, h, ctx)
		wt := h.Repo().Worktree("res-l1-conflict-runner")
		head := resourcesL1Commit(t, wt, "train/main/res-conflict-runner", "conflict-runner")
		id := resourcesL1Submit(t, h, ctx, "main", "train/main/res-conflict-runner", head, base)
		resourcesL1Tick(t, h, ctx, "main")
		testkit.RequireSegmentState(t, h, int(id), "accepted")
		status := resourcesL1Status(t, h, ctx, "main")
		seg := resourcesL1Segment(t, status, id)
		resourcesL1RequireBlocked(t, seg, "resources", "pool_conflict")
		if seg.CheckPR != nil {
			t.Fatalf("segment %d check_pr = %d, want nil while pool conflicted", id, *seg.CheckPR)
		}
		resourcesL1RequireSelfHosted(t, status, "linux", 1, 0, 0, 1)
		resourcesL1RequireSelfHosted(t, status, "gpu", 1, 0, 0, 1)
	})

	t.Run("job carrying multiple configured pool labels", func(t *testing.T) {
		h := resourcesL1Harness(t, func(h *testkit.Harness) {
			h.GitHub().SetRunners(resourcesL1Runners(
				resourcesRunnerSpec{pool: "linux", busy: true},
				resourcesRunnerSpec{pool: "linux", busy: false},
				resourcesRunnerSpec{pool: "gpu", busy: true},
				resourcesRunnerSpec{pool: "gpu", busy: false},
			)...)
		},
			testkit.WithConfigOverride("train.poll-interval", interval),
			testkit.WithConfigOverride("train.self-hosted-labels", []string{"linux", "gpu"}),
		)
		ctx := resourcesL1Context(t)
		base := resourcesL1Baseline(t, h, ctx)
		wt := h.Repo().Worktree("res-l1-conflict-job")
		head := resourcesL1Commit(t, wt, "train/main/res-conflict-job", "conflict-job")
		id := resourcesL1Submit(t, h, ctx, "main", "train/main/res-conflict-job", head, base)
		resourcesL1Tick(t, h, ctx, "main")
		testkit.RequireSegmentState(t, h, int(id), "checking")
		status := resourcesL1Status(t, h, ctx, "main")
		resourcesL1RequireSelfHosted(t, status, "linux", 2, 1, 1, 0)
		resourcesL1RequireSelfHosted(t, status, "gpu", 2, 1, 1, 0)

		pr := resourcesL1CheckPR(t, h, id)
		const suiteID, runID, checkID, jobID = int64(6401), int64(6402), int64(6403), int64(6404)
		h.GitHub().SetChecks(head, testkit.CheckRun{
			ID: checkID, Name: "unit", AppID: 1, Status: "in_progress", CheckSuiteID: suiteID,
		})
		h.GitHub().SetWorkflowRuns(testkit.WorkflowRun{
			ID: runID, Name: "ci", Event: "pull_request", Status: "completed", Conclusion: "success",
			HeadSHA: head, CheckSuiteID: suiteID, RunAttempt: 1, PullRequests: []int{pr},
			URL: "https://example.test/runs/6402",
		})
		h.GitHub().SetJobs(runID, testkit.Job{
			ID: jobID, RunID: runID, Name: "unit", Status: "in_progress",
			Labels: []string{"self-hosted", "linux", "gpu"},
		})
		resourcesL1Tick(t, h, ctx, "main")
		status = resourcesL1Status(t, h, ctx, "main")
		resourcesL1RequireSelfHosted(t, status, "linux", 2, 1, 1, 0)
		resourcesL1RequireSelfHosted(t, status, "gpu", 2, 1, 1, 0)

		h.GitHub().SetJobs(runID, testkit.Job{
			ID: jobID, RunID: runID, Name: "unit", Status: "in_progress",
			Labels: []string{"self-hosted", "linux"},
		})
		resourcesL1Tick(t, h, ctx, "main")
		status = resourcesL1Status(t, h, ctx, "main")
		resourcesL1RequireSelfHosted(t, status, "linux", 2, 1, 0, 1)
		resourcesL1RequireSelfHosted(t, status, "gpu", 2, 1, 0, 1)
	})
}

// TestResourcesReservationRelease checks reservations release on start failure, voiding and failed check completion.
func TestResourcesReservationRelease(t *testing.T) {
	interval := time.Minute

	t.Run("start failure releases reservation", func(t *testing.T) {
		h := resourcesL1Harness(t, nil,
			testkit.WithConfigOverride("train.poll-interval", interval),
			testkit.WithConfigOverride("train.max-concurrent-jobs", 1),
		)
		ctx := resourcesL1Context(t)
		base := resourcesL1Baseline(t, h, ctx)
		wt := h.Repo().Worktree("res-l1-start-fail")
		head := resourcesL1Commit(t, wt, "train/main/res-start-fail", "start-fail")
		id := resourcesL1Submit(t, h, ctx, "main", "train/main/res-start-fail", head, base)
		h.GitHub().Inject(testkit.Fault{
			Endpoint: "POST /repos/example/project/pulls",
			Status:   http.StatusUnauthorized,
			Body:     `{"message":"Bad credentials"}`,
			Times:    1,
		})
		resourcesL1Tick(t, h, ctx, "main")
		testkit.RequireSegmentState(t, h, int(id), "accepted")
		status := resourcesL1Status(t, h, ctx, "main")
		resourcesL1RequireHosted(t, status, resourcesL1IntPtr(1), 0, 0, resourcesL1IntPtr(1))
		seg := resourcesL1Segment(t, status, id)
		if seg.CheckPR != nil {
			t.Fatalf("segment %d check_pr = %d, want nil after start failure", id, *seg.CheckPR)
		}
		var actionStatus, actionResult string
		if err := h.ReadOnlyDB().QueryRow(
			"SELECT status, result FROM actions WHERE kind = ? ORDER BY id DESC LIMIT 1", "create_check_request",
		).Scan(&actionStatus, &actionResult); err != nil {
			t.Fatalf("reading create_check_request action: %v", err)
		}
		if actionStatus != "failed" || !strings.Contains(actionResult, `"error_kind":"auth-error"`) {
			t.Fatalf("create_check_request action = status %q result %s, want failed auth-error", actionStatus, actionResult)
		}
	})

	t.Run("cancel releases reservation", func(t *testing.T) {
		h := resourcesL1Harness(t, nil,
			testkit.WithConfigOverride("train.poll-interval", interval),
			testkit.WithConfigOverride("train.max-concurrent-jobs", 1),
		)
		ctx := resourcesL1Context(t)
		base := resourcesL1Baseline(t, h, ctx)
		wt := h.Repo().Worktree("res-l1-cancel")
		head := resourcesL1Commit(t, wt, "train/main/res-cancel", "cancel")
		id := resourcesL1Submit(t, h, ctx, "main", "train/main/res-cancel", head, base)
		resourcesL1Tick(t, h, ctx, "main")
		testkit.RequireSegmentState(t, h, int(id), "checking")
		status := resourcesL1Status(t, h, ctx, "main")
		resourcesL1RequireHosted(t, status, resourcesL1IntPtr(1), 0, 1, resourcesL1IntPtr(0))

		cancelled, err := h.Service().Cancel(ctx, train.CancelRequest{
			ID: id, Reason: "cancelled by resources test", RequestedBy: "session-resources",
		})
		if err != nil {
			t.Fatalf("Cancel(%d): %v", id, err)
		}
		if len(cancelled.VoidedSegments) != 1 || cancelled.VoidedSegments[0] != id {
			t.Fatalf("Cancel(%d) voided_segments = %v, want [%d]", id, cancelled.VoidedSegments, id)
		}
		if cancelled.NextBase != base {
			t.Fatalf("Cancel(%d) next_base = %s, want %s", id, cancelled.NextBase, base)
		}
		h.WaitIdle()
		testkit.RequireSegmentState(t, h, int(id), "voided")
		status = resourcesL1Status(t, h, ctx, "main")
		if len(status.Segments) != 0 {
			t.Fatalf("open segments after cancel = %+v, want none", status.Segments)
		}
		resourcesL1RequireHosted(t, status, resourcesL1IntPtr(1), 0, 0, resourcesL1IntPtr(1))
	})

	t.Run("failed check releases reservation", func(t *testing.T) {
		h := resourcesL1Harness(t, nil,
			testkit.WithConfigOverride("train.poll-interval", interval),
			testkit.WithConfigOverride("train.max-concurrent-jobs", 1),
		)
		ctx := resourcesL1Context(t)
		base := resourcesL1Baseline(t, h, ctx)
		wt := h.Repo().Worktree("res-l1-check-fail")
		head := resourcesL1Commit(t, wt, "train/main/res-check-fail", "check-fail")
		id := resourcesL1Submit(t, h, ctx, "main", "train/main/res-check-fail", head, base)
		resourcesL1Tick(t, h, ctx, "main")
		testkit.RequireSegmentState(t, h, int(id), "checking")
		status := resourcesL1Status(t, h, ctx, "main")
		resourcesL1RequireHosted(t, status, resourcesL1IntPtr(1), 0, 1, resourcesL1IntPtr(0))

		h.GitHub().SetChecks(head, testkit.CheckRun{
			ID: 6501, Name: "unit", AppID: 1, Status: "completed", Conclusion: "failure", CheckSuiteID: 6502,
		})
		resourcesL1Tick(t, h, ctx, "main")
		testkit.RequireSegmentState(t, h, int(id), "failed")
		status = resourcesL1Status(t, h, ctx, "main")
		seg := resourcesL1Segment(t, status, id)
		if seg.BlockedBy != "failure_pending" {
			t.Fatalf("failed segment blocked_by = %q, want failure_pending", seg.BlockedBy)
		}
		resourcesL1RequireHosted(t, status, resourcesL1IntPtr(1), 0, 0, resourcesL1IntPtr(1))
	})
}

// TestResourcesRestartRebuild checks restart rebuilds pending and visible reservations from checking segments.
func TestResourcesRestartRebuild(t *testing.T) {
	interval := time.Minute

	t.Run("pending reservation rebuilt from checking segment", func(t *testing.T) {
		h := resourcesL1Harness(t, func(h *testkit.Harness) {
			h.GitHub().SetRunners(resourcesL1Runners(resourcesRunnerSpec{pool: "linux", busy: false})...)
		},
			testkit.WithConfigOverride("train.poll-interval", interval),
			testkit.WithConfigOverride("train.self-hosted-labels", []string{"linux"}),
		)
		ctx := resourcesL1Context(t)
		base := resourcesL1Baseline(t, h, ctx)
		wt := h.Repo().Worktree("res-l1-rebuild-pending")
		head1 := resourcesL1Commit(t, wt, "train/main/res-rebuild-pending-1", "rebuild-pending-1")
		id1 := resourcesL1Submit(t, h, ctx, "main", "train/main/res-rebuild-pending-1", head1, base)
		resourcesL1Tick(t, h, ctx, "main")
		testkit.RequireSegmentState(t, h, int(id1), "checking")
		status := resourcesL1Status(t, h, ctx, "main")
		resourcesL1RequireSelfHosted(t, status, "linux", 1, 0, 1, 0)

		h.Kill("")
		h.Restart()
		status = resourcesL1Status(t, h, ctx, "main")
		resourcesL1RequireSelfHosted(t, status, "linux", 1, 0, 1, 0)
		testkit.RequireSegmentState(t, h, int(id1), "checking")

		head2 := resourcesL1Commit(t, wt, "train/main/res-rebuild-pending-2", "rebuild-pending-2")
		id2 := resourcesL1Submit(t, h, ctx, "main", "train/main/res-rebuild-pending-2", head2, head1)
		resourcesL1Tick(t, h, ctx, "main")
		testkit.RequireSegmentState(t, h, int(id2), "accepted")
		status = resourcesL1Status(t, h, ctx, "main")
		seg2 := resourcesL1Segment(t, status, id2)
		resourcesL1RequireBlocked(t, seg2, "resources", "pool=linux demand=1 available=0")
		resourcesL1RequireSelfHosted(t, status, "linux", 1, 0, 1, 0)
	})

	t.Run("visible reservation and demand rebuilt from run jobs", func(t *testing.T) {
		h := resourcesL1Harness(t, func(h *testkit.Harness) {
			h.GitHub().SetRunners(resourcesL1Runners(
				resourcesRunnerSpec{pool: "linux", busy: false},
				resourcesRunnerSpec{pool: "linux", busy: false},
				resourcesRunnerSpec{pool: "linux", busy: false},
				resourcesRunnerSpec{pool: "linux", busy: false},
			)...)
		},
			testkit.WithConfigOverride("train.poll-interval", interval),
			testkit.WithConfigOverride("train.self-hosted-labels", []string{"linux"}),
		)
		ctx := resourcesL1Context(t)
		base := resourcesL1Baseline(t, h, ctx)
		wt := h.Repo().Worktree("res-l1-rebuild-visible")
		head1 := resourcesL1Commit(t, wt, "train/main/res-rebuild-visible-1", "rebuild-visible-1")
		id1 := resourcesL1Submit(t, h, ctx, "main", "train/main/res-rebuild-visible-1", head1, base)
		resourcesL1Tick(t, h, ctx, "main")
		testkit.RequireSegmentState(t, h, int(id1), "checking")
		status := resourcesL1Status(t, h, ctx, "main")
		resourcesL1RequireSelfHosted(t, status, "linux", 4, 0, 1, 3)

		pr := resourcesL1CheckPR(t, h, id1)
		const suiteID, runID, checkID = int64(6601), int64(6602), int64(6603)
		h.GitHub().SetChecks(head1, testkit.CheckRun{
			ID: checkID, Name: "unit", AppID: 1, Status: "in_progress", CheckSuiteID: suiteID,
		})
		h.GitHub().SetWorkflowRuns(testkit.WorkflowRun{
			ID: runID, Name: "ci", Event: "pull_request", Status: "completed", Conclusion: "success",
			HeadSHA: head1, CheckSuiteID: suiteID, RunAttempt: 1, PullRequests: []int{pr},
			URL: "https://example.test/runs/6602",
		})
		h.GitHub().SetJobs(runID,
			testkit.Job{ID: 1, RunID: runID, Name: "unit-1", Status: "in_progress", Labels: []string{"self-hosted", "linux"}},
			testkit.Job{ID: 2, RunID: runID, Name: "unit-2", Status: "in_progress", Labels: []string{"self-hosted", "linux"}},
		)
		resourcesL1Tick(t, h, ctx, "main")
		status = resourcesL1Status(t, h, ctx, "main")
		resourcesL1RequireSelfHosted(t, status, "linux", 4, 0, 2, 2)

		var demandRaw string
		if err := h.ReadOnlyDB().QueryRow("SELECT demand_json FROM runs WHERE segment_id = ?", id1).Scan(&demandRaw); err != nil {
			t.Fatalf("reading demand_json for segment %d: %v", id1, err)
		}
		var demand map[string]int
		if err := json.Unmarshal([]byte(demandRaw), &demand); err != nil {
			t.Fatalf("decoding demand_json %q: %v", demandRaw, err)
		}
		if len(demand) != 1 || demand["linux"] != 2 {
			t.Fatalf("demand_json = %v, want map[linux:2]", demand)
		}

		h.GitHub().SetRunners(resourcesL1Runners(
			resourcesRunnerSpec{pool: "linux", busy: true},
			resourcesRunnerSpec{pool: "linux", busy: true},
			resourcesRunnerSpec{pool: "linux", busy: false},
			resourcesRunnerSpec{pool: "linux", busy: false},
		)...)
		resourcesL1AdvanceForRefresh(t, h, interval)
		resourcesL1Tick(t, h, ctx, "main")
		status = resourcesL1Status(t, h, ctx, "main")
		resourcesL1RequireSelfHosted(t, status, "linux", 4, 2, 0, 2)

		h.Kill("")
		h.Restart()
		status = resourcesL1Status(t, h, ctx, "main")
		resourcesL1RequireSelfHosted(t, status, "linux", 4, 2, 0, 2)
		testkit.RequireSegmentState(t, h, int(id1), "checking")

		head2 := resourcesL1Commit(t, wt, "train/main/res-rebuild-visible-2", "rebuild-visible-2")
		id2 := resourcesL1Submit(t, h, ctx, "main", "train/main/res-rebuild-visible-2", head2, head1)
		resourcesL1Tick(t, h, ctx, "main")
		testkit.RequireSegmentState(t, h, int(id2), "checking")
		status = resourcesL1Status(t, h, ctx, "main")
		resourcesL1RequireSelfHosted(t, status, "linux", 4, 2, 2, 0)
	})
}
