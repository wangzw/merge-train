package l2

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/wangzw/merge-train/internal/testkit"
	"github.com/wangzw/merge-train/internal/train"
)

const resourcesL2Timeout = testkit.HangTimeout

var (
	resourcesL2ClockStart = time.Date(2026, 3, 4, 5, 6, 7, 0, time.UTC)
	resourcesL2Client     = &http.Client{
		Timeout:   resourcesL2Timeout,
		Transport: &http.Transport{Proxy: nil},
	}
)

type resourcesL2Result struct {
	status int
	body   []byte
	err    error
}

func resourcesL2Harness(t *testing.T, opts ...testkit.Option) *testkit.Harness {
	t.Helper()
	base := []testkit.Option{
		testkit.WithTier(testkit.TierL2),
		testkit.WithRepoFixture("linear"),
		testkit.WithClockStart(resourcesL2ClockStart),
		testkit.WithTimeout(resourcesL2Timeout),
	}
	base = append(base, opts...)
	h := testkit.NewHarness(t, base...)
	h.Start()
	return h
}

func resourcesL2TargetPath(target string) string {
	return url.PathEscape(strings.ReplaceAll(target, "/", "~"))
}

func resourcesL2Do(baseURL, method, path string, body any) (int, []byte, error) {
	var reader io.Reader
	if body != nil {
		raw, err := json.Marshal(body)
		if err != nil {
			return 0, nil, err
		}
		reader = bytes.NewReader(raw)
	}
	req, err := http.NewRequest(method, baseURL+path, reader)
	if err != nil {
		return 0, nil, err
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := resourcesL2Client.Do(req)
	if err != nil {
		return 0, nil, err
	}
	defer func() { _ = resp.Body.Close() }()
	data, err := io.ReadAll(resp.Body)
	if err != nil {
		return resp.StatusCode, nil, err
	}
	return resp.StatusCode, data, nil
}

func resourcesL2Request(t *testing.T, h *testkit.Harness, method, path string, body any, out any) []byte {
	t.Helper()
	status, data, err := resourcesL2Do(h.BaseURL(), method, path, body)
	if err != nil {
		t.Fatalf("%s %s: %v", method, path, err)
	}
	if status != http.StatusOK {
		t.Fatalf("%s %s status = %d, want 200, body=%s", method, path, status, data)
	}
	if out != nil {
		if err := json.Unmarshal(data, out); err != nil {
			t.Fatalf("decoding %s %s response %s: %v", method, path, data, err)
		}
	}
	return data
}

func resourcesL2RunConcurrent(t *testing.T, count int, fn func(index int) (int, []byte, error)) []resourcesL2Result {
	t.Helper()
	results := make([]resourcesL2Result, count)
	start := make(chan struct{})
	var wg sync.WaitGroup
	for i := 0; i < count; i++ {
		wg.Add(1)
		go func(index int) {
			defer wg.Done()
			<-start
			status, body, err := fn(index)
			results[index] = resourcesL2Result{status: status, body: body, err: err}
		}(i)
	}
	close(start)
	wg.Wait()
	return results
}

func resourcesL2Commit(t *testing.T, wt *testkit.Worktree, branch, marker string) string {
	t.Helper()
	head := wt.Commit(branch, map[string]string{"resources.txt": marker + "\n"})
	wt.Push(branch)
	return head
}

func resourcesL2InitTargets(t *testing.T, h *testkit.Harness, targets ...string) string {
	t.Helper()
	base := h.Repo().Head("main")
	for _, target := range targets {
		if target != "main" {
			h.Repo().ResetBranch(target, base)
		}
	}
	for _, target := range targets {
		var status train.StatusResponse
		resourcesL2Request(t, h, http.MethodGet, "/api/v1/trains/"+resourcesL2TargetPath(target)+"/status", nil, &status)
		if status.Target != target {
			t.Fatalf("status target = %q, want %q", status.Target, target)
		}
		if status.TargetHead != base || status.NextBase != base {
			t.Fatalf("target %s head/next_base = %s/%s, want %s", target, status.TargetHead, status.NextBase, base)
		}
	}
	return base
}

func resourcesL2Status(t *testing.T, h *testkit.Harness, target string) train.StatusResponse {
	t.Helper()
	var status train.StatusResponse
	resourcesL2Request(t, h, http.MethodGet, "/api/v1/trains/"+resourcesL2TargetPath(target)+"/status", nil, &status)
	return status
}

func resourcesL2SubmitBody(target, branch, head, base, mode, reason string) map[string]any {
	body := map[string]any{
		"target":       target,
		"branch":       branch,
		"head":         head,
		"base":         base,
		"tag":          "resources",
		"requested_by": "session-resources",
	}
	if mode != "" {
		body["mode"] = mode
	}
	if reason != "" {
		body["reason"] = reason
	}
	return body
}

func resourcesL2Submit(t *testing.T, h *testkit.Harness, target, branch, head, base, mode, reason string) train.SubmitResponse {
	t.Helper()
	var resp train.SubmitResponse
	resourcesL2Request(t, h, http.MethodPost, "/api/v1/trains/submit",
		resourcesL2SubmitBody(target, branch, head, base, mode, reason), &resp)
	if resp.State != "accepted" {
		t.Fatalf("submit %s/%s state = %q, want accepted", target, branch, resp.State)
	}
	return resp
}

func resourcesL2Sync(t *testing.T, h *testkit.Harness, target string) train.SyncResponse {
	t.Helper()
	var resp train.SyncResponse
	resourcesL2Request(t, h, http.MethodPost, "/api/v1/trains/"+resourcesL2TargetPath(target)+"/sync", nil, &resp)
	h.WaitIdle()
	return resp
}

func resourcesL2Segment(t *testing.T, status train.StatusResponse, id int64) train.SegmentStatus {
	t.Helper()
	for _, seg := range status.Segments {
		if seg.SegmentID == id {
			return seg
		}
	}
	t.Fatalf("segment %d not found in target %s status %+v", id, status.Target, status)
	return train.SegmentStatus{}
}

func resourcesL2RequireIntPtr(t *testing.T, what string, got *int, want int) {
	t.Helper()
	if got == nil {
		t.Fatalf("%s = nil, want %d", what, want)
	}
	if *got != want {
		t.Fatalf("%s = %d, want %d", what, *got, want)
	}
}

func resourcesL2RequireHosted(t *testing.T, status train.StatusResponse, max, inProgress, pending, available int) {
	t.Helper()
	res, ok := status.Resources["hosted"]
	if !ok {
		t.Fatalf("status %s resources missing hosted pool: %+v", status.Target, status.Resources)
	}
	resourcesL2RequireIntPtr(t, "hosted.max_concurrent_jobs", res.MaxConcurrentJobs, max)
	resourcesL2RequireIntPtr(t, "hosted.in_progress", res.InProgress, inProgress)
	if res.Pending != pending {
		t.Fatalf("hosted.pending = %d, want %d", res.Pending, pending)
	}
	resourcesL2RequireIntPtr(t, "hosted.available", res.Available, available)
}

func resourcesL2RequireBlocked(t *testing.T, seg train.SegmentStatus, blockedBy, detail string) {
	t.Helper()
	if seg.BlockedBy != blockedBy {
		t.Fatalf("segment %d blocked_by = %q, want %q", seg.SegmentID, seg.BlockedBy, blockedBy)
	}
	if detail == "" {
		return
	}
	if seg.BlockedDetail == nil {
		t.Fatalf("segment %d blocked_detail = nil, want %q", seg.SegmentID, detail)
	}
	if *seg.BlockedDetail != detail {
		t.Fatalf("segment %d blocked_detail = %q, want %q", seg.SegmentID, *seg.BlockedDetail, detail)
	}
}

func resourcesL2Cancel(t *testing.T, h *testkit.Harness, id int64) train.CancelResponse {
	t.Helper()
	var resp train.CancelResponse
	resourcesL2Request(t, h, http.MethodPost, "/api/v1/trains/segments/"+strconv.FormatInt(id, 10)+"/cancel",
		map[string]any{"reason": "release capacity", "requested_by": "session-resources"}, &resp)
	h.WaitIdle()
	testkit.RequireSegmentState(t, h, int(id), "voided")
	return resp
}

// TestResourcesMultiTargetContention checks concurrent cross-target requests never oversell and releasing capacity starts the waiting target.
func TestResourcesMultiTargetContention(t *testing.T) {
	h := resourcesL2Harness(t,
		testkit.WithConfigOverride("train.allowed-targets", []string{"main", "integ/a", "integ/hold"}),
		testkit.WithConfigOverride("train.max-concurrent-jobs", 1),
		testkit.WithConfigOverride("train.poll-interval", time.Hour),
	)
	base := resourcesL2InitTargets(t, h, "main", "integ/a", "integ/hold")
	wtHold := h.Repo().Worktree("res-l2-hold")
	headHold := resourcesL2Commit(t, wtHold, "train/integ/hold/res-l2-hold", "l2-hold")
	hold := resourcesL2Submit(t, h, "integ/hold", "train/integ/hold/res-l2-hold", headHold, base, "", "")
	h.WaitIdle()
	holdSeg := resourcesL2Segment(t, resourcesL2Status(t, h, "integ/hold"), hold.SegmentID)
	if holdSeg.State != "checking" || holdSeg.CheckPR == nil {
		t.Fatalf("hold segment = %+v, want checking with check_pr", holdSeg)
	}

	wtMain := h.Repo().Worktree("res-l2-main")
	headMain := resourcesL2Commit(t, wtMain, "train/main/res-l2-main", "l2-main")
	wtInteg := h.Repo().Worktree("res-l2-integ")
	headInteg := resourcesL2Commit(t, wtInteg, "train/integ/a/res-l2-integ", "l2-integ")

	submissions := []map[string]any{
		resourcesL2SubmitBody("main", "train/main/res-l2-main", headMain, base, "", ""),
		resourcesL2SubmitBody("integ/a", "train/integ/a/res-l2-integ", headInteg, base, "", ""),
	}
	results := resourcesL2RunConcurrent(t, len(submissions), func(index int) (int, []byte, error) {
		return resourcesL2Do(h.BaseURL(), http.MethodPost, "/api/v1/trains/submit", submissions[index])
	})
	segmentIDs := make([]int64, len(results))
	for index, result := range results {
		if result.err != nil {
			t.Fatalf("concurrent submit %d: %v", index, result.err)
		}
		if result.status != http.StatusOK {
			t.Fatalf("concurrent submit %d status = %d, want 200, body=%s", index, result.status, result.body)
		}
		var resp train.SubmitResponse
		if err := json.Unmarshal(result.body, &resp); err != nil {
			t.Fatalf("decoding submit %d response %s: %v", index, result.body, err)
		}
		if resp.State != "accepted" {
			t.Fatalf("submit %d state = %q, want accepted", index, resp.State)
		}
		segmentIDs[index] = resp.SegmentID
	}
	h.WaitIdle()
	resourcesL2Cancel(t, h, hold.SegmentID)

	targets := []string{"main", "integ/a"}
	syncResults := resourcesL2RunConcurrent(t, len(targets), func(index int) (int, []byte, error) {
		return resourcesL2Do(h.BaseURL(), http.MethodPost, "/api/v1/trains/"+resourcesL2TargetPath(targets[index])+"/sync", nil)
	})
	for index, result := range syncResults {
		if result.err != nil {
			t.Fatalf("concurrent sync %d: %v", index, result.err)
		}
		if result.status != http.StatusOK {
			t.Fatalf("concurrent sync %d status = %d, want 200, body=%s", index, result.status, result.body)
		}
	}
	h.WaitIdle()

	statuses := map[string]train.StatusResponse{}
	for _, target := range targets {
		status := resourcesL2Status(t, h, target)
		if len(status.Segments) != 1 {
			t.Fatalf("target %s open segments = %+v, want 1", target, status.Segments)
		}
		statuses[target] = status
		resourcesL2RequireHosted(t, status, 1, 0, 1, 0)
	}
	segmentByTarget := map[string]train.SegmentStatus{
		"main":    resourcesL2Segment(t, statuses["main"], segmentIDs[0]),
		"integ/a": resourcesL2Segment(t, statuses["integ/a"], segmentIDs[1]),
	}
	var winnerTarget, loserTarget string
	for _, target := range targets {
		seg := segmentByTarget[target]
		switch seg.State {
		case "checking":
			if winnerTarget != "" {
				t.Fatalf("both targets started checking: %s and %s", winnerTarget, target)
			}
			if seg.CheckPR == nil {
				t.Fatalf("checking segment %d has nil check_pr", seg.SegmentID)
			}
			winnerTarget = target
		case "accepted":
			if loserTarget != "" {
				t.Fatalf("both targets stayed accepted: %s and %s", loserTarget, target)
			}
			resourcesL2RequireBlocked(t, seg, "resources", "pool=hosted demand=1 available=0")
			loserTarget = target
		default:
			t.Fatalf("segment %d state = %q, want checking or accepted", seg.SegmentID, seg.State)
		}
	}
	if winnerTarget == "" || loserTarget == "" {
		t.Fatalf("segment states winner=%q loser=%q, want one checking and one accepted", winnerTarget, loserTarget)
	}
	if !segmentByTarget["main"].AcceptedAt.Equal(segmentByTarget["integ/a"].AcceptedAt) {
		t.Fatalf("accepted_at differ: main=%s integ/a=%s, want equal virtual time",
			segmentByTarget["main"].AcceptedAt, segmentByTarget["integ/a"].AcceptedAt)
	}
	if winnerTarget != "integ/a" {
		t.Fatalf("winner target = %q, want integ/a by target tie-break at equal accepted_at", winnerTarget)
	}
	winnerID := segmentByTarget[winnerTarget].SegmentID
	loserID := segmentByTarget[loserTarget].SegmentID

	cancelled := resourcesL2Cancel(t, h, winnerID)
	if len(cancelled.VoidedSegments) != 1 || cancelled.VoidedSegments[0] != winnerID {
		t.Fatalf("cancel %d voided_segments = %v, want [%d]", winnerID, cancelled.VoidedSegments, winnerID)
	}
	releasedStatus := resourcesL2Status(t, h, loserTarget)
	resourcesL2RequireHosted(t, releasedStatus, 1, 0, 0, 1)
	releasedSeg := resourcesL2Segment(t, releasedStatus, loserID)
	if releasedSeg.State != "accepted" {
		t.Fatalf("loser segment state after release = %q, want accepted", releasedSeg.State)
	}

	resourcesL2Sync(t, h, loserTarget)
	finalStatus := resourcesL2Status(t, h, loserTarget)
	resourcesL2RequireHosted(t, finalStatus, 1, 0, 1, 0)
	finalSeg := resourcesL2Segment(t, finalStatus, loserID)
	if finalSeg.State != "checking" || finalSeg.CheckPR == nil {
		t.Fatalf("loser segment after capacity release = %+v, want checking with check_pr", finalSeg)
	}
}

// TestResourcesAdmissionOrdering checks urgent segments start first, then earlier accepted_at, with pause and resume gating.
func TestResourcesAdmissionOrdering(t *testing.T) {
	h := resourcesL2Harness(t,
		testkit.WithConfigOverride("train.allowed-targets", []string{"main", "integ/*"}),
		testkit.WithConfigOverride("train.max-concurrent-jobs", 1),
		testkit.WithConfigOverride("train.poll-interval", time.Hour),
	)
	base := resourcesL2InitTargets(t, h, "main", "integ/a", "integ/b", "integ/hold")
	wtHold := h.Repo().Worktree("res-l2-order-hold")
	headHold := resourcesL2Commit(t, wtHold, "train/integ/hold/res-l2-order-hold", "order-hold")
	hold := resourcesL2Submit(t, h, "integ/hold", "train/integ/hold/res-l2-order-hold", headHold, base, "", "")
	h.WaitIdle()
	holdSeg := resourcesL2Segment(t, resourcesL2Status(t, h, "integ/hold"), hold.SegmentID)
	if holdSeg.State != "checking" || holdSeg.CheckPR == nil {
		t.Fatalf("hold segment = %+v, want checking with check_pr", holdSeg)
	}

	wtA := h.Repo().Worktree("res-l2-order-a")
	headA := resourcesL2Commit(t, wtA, "train/main/res-l2-order-a", "order-a")
	wtU := h.Repo().Worktree("res-l2-order-u")
	headU := resourcesL2Commit(t, wtU, "train/integ/a/res-l2-order-u", "order-u")
	wtC := h.Repo().Worktree("res-l2-order-c")
	headC := resourcesL2Commit(t, wtC, "train/integ/b/res-l2-order-c", "order-c")

	respA := resourcesL2Submit(t, h, "main", "train/main/res-l2-order-a", headA, base, "", "")
	h.Clock().Advance(time.Second)
	respU := resourcesL2Submit(t, h, "integ/a", "train/integ/a/res-l2-order-u", headU, base, "urgent", "urgent fix")
	h.Clock().Advance(time.Second)
	respC := resourcesL2Submit(t, h, "integ/b", "train/integ/b/res-l2-order-c", headC, base, "", "")
	h.WaitIdle()
	resourcesL2Cancel(t, h, hold.SegmentID)

	acceptedA := resourcesL2Segment(t, resourcesL2Status(t, h, "main"), respA.SegmentID).AcceptedAt
	acceptedU := resourcesL2Segment(t, resourcesL2Status(t, h, "integ/a"), respU.SegmentID).AcceptedAt
	acceptedC := resourcesL2Segment(t, resourcesL2Status(t, h, "integ/b"), respC.SegmentID).AcceptedAt
	if !acceptedA.Before(acceptedU) || !acceptedU.Before(acceptedC) {
		t.Fatalf("accepted_at order = A:%s U:%s C:%s, want strictly increasing", acceptedA, acceptedU, acceptedC)
	}

	var pauseResp train.PauseResponse
	resourcesL2Request(t, h, http.MethodPost, "/api/v1/trains/"+resourcesL2TargetPath("integ/b")+"/pause",
		map[string]any{"reason": "maintenance", "requested_by": "ops"}, &pauseResp)
	if pauseResp.State != "paused" {
		t.Fatalf("pause state = %q, want paused", pauseResp.State)
	}
	h.WaitIdle()

	resourcesL2Sync(t, h, "main")
	statusA := resourcesL2Status(t, h, "main")
	statusU := resourcesL2Status(t, h, "integ/a")
	statusC := resourcesL2Status(t, h, "integ/b")
	segU := resourcesL2Segment(t, statusU, respU.SegmentID)
	if segU.State != "checking" || segU.CheckPR == nil {
		t.Fatalf("urgent segment = %+v, want checking with check_pr", segU)
	}
	segA := resourcesL2Segment(t, statusA, respA.SegmentID)
	resourcesL2RequireBlocked(t, segA, "resources", "pool=hosted demand=1 available=0")
	segC := resourcesL2Segment(t, statusC, respC.SegmentID)
	resourcesL2RequireBlocked(t, segC, "paused", "")
	resourcesL2RequireHosted(t, statusA, 1, 0, 1, 0)
	resourcesL2RequireHosted(t, statusU, 1, 0, 1, 0)

	var resumeResp train.ResumeResponse
	resourcesL2Request(t, h, http.MethodPost, "/api/v1/trains/"+resourcesL2TargetPath("integ/b")+"/resume",
		map[string]any{"requested_by": "ops"}, &resumeResp)
	if resumeResp.State != "running" {
		t.Fatalf("resume state = %q, want running", resumeResp.State)
	}
	h.WaitIdle()

	resourcesL2Sync(t, h, "main")
	statusC = resourcesL2Status(t, h, "integ/b")
	if statusC.Paused.Paused {
		t.Fatal("integ/b is still paused after resume")
	}
	segC = resourcesL2Segment(t, statusC, respC.SegmentID)
	resourcesL2RequireBlocked(t, segC, "resources", "pool=hosted demand=1 available=0")
	segA = resourcesL2Segment(t, resourcesL2Status(t, h, "main"), respA.SegmentID)
	if segA.State != "accepted" {
		t.Fatalf("main segment state = %q, want accepted while urgent occupies capacity", segA.State)
	}

	cancelledU := resourcesL2Cancel(t, h, respU.SegmentID)
	if len(cancelledU.VoidedSegments) != 1 || cancelledU.VoidedSegments[0] != respU.SegmentID {
		t.Fatalf("cancel urgent voided_segments = %v, want [%d]", cancelledU.VoidedSegments, respU.SegmentID)
	}
	resourcesL2Sync(t, h, "main")
	statusA = resourcesL2Status(t, h, "main")
	statusC = resourcesL2Status(t, h, "integ/b")
	segA = resourcesL2Segment(t, statusA, respA.SegmentID)
	if segA.State != "checking" || segA.CheckPR == nil {
		t.Fatalf("earlier normal segment = %+v, want checking after urgent release", segA)
	}
	segC = resourcesL2Segment(t, statusC, respC.SegmentID)
	resourcesL2RequireBlocked(t, segC, "resources", "pool=hosted demand=1 available=0")
	resourcesL2RequireHosted(t, statusA, 1, 0, 1, 0)

	resourcesL2Cancel(t, h, respA.SegmentID)
	resourcesL2Sync(t, h, "main")
	statusC = resourcesL2Status(t, h, "integ/b")
	segC = resourcesL2Segment(t, statusC, respC.SegmentID)
	if segC.State != "checking" || segC.CheckPR == nil {
		t.Fatalf("later normal segment = %+v, want checking after earlier release", segC)
	}
	resourcesL2RequireHosted(t, statusC, 1, 0, 1, 0)
}
