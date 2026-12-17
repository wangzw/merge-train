package l3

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

const resourcesL3Timeout = testkit.HangTimeout

// resourcesL3PollInterval keeps pending reservation expiry beyond the test deadline so sync drives ticks deterministically.
const resourcesL3PollInterval = 10 * time.Minute

var resourcesL3Client = &http.Client{
	Timeout:   resourcesL3Timeout,
	Transport: &http.Transport{Proxy: nil},
}

type resourcesL3Result struct {
	status int
	body   []byte
	err    error
}

func resourcesL3TargetPath(target string) string {
	return url.PathEscape(strings.ReplaceAll(target, "/", "~"))
}

func resourcesL3Do(baseURL, method, path string, body any) (int, []byte, error) {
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
	resp, err := resourcesL3Client.Do(req)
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

func resourcesL3Request(t *testing.T, h *testkit.Harness, method, path string, body any, out any) {
	t.Helper()
	status, data, err := resourcesL3Do(h.BaseURL(), method, path, body)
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
}

func resourcesL3RunConcurrent(t *testing.T, count int, fn func(index int) (int, []byte, error)) []resourcesL3Result {
	t.Helper()
	results := make([]resourcesL3Result, count)
	start := make(chan struct{})
	var wg sync.WaitGroup
	for i := 0; i < count; i++ {
		wg.Add(1)
		go func(index int) {
			defer wg.Done()
			<-start
			status, body, err := fn(index)
			results[index] = resourcesL3Result{status: status, body: body, err: err}
		}(i)
	}
	close(start)
	wg.Wait()
	return results
}

func resourcesL3Status(t *testing.T, h *testkit.Harness, target string) train.StatusResponse {
	t.Helper()
	var status train.StatusResponse
	resourcesL3Request(t, h, http.MethodGet, "/api/v1/trains/"+resourcesL3TargetPath(target)+"/status", nil, &status)
	return status
}

func resourcesL3TryStatus(baseURL, target string) (train.StatusResponse, bool) {
	status, data, err := resourcesL3Do(baseURL, http.MethodGet, "/api/v1/trains/"+resourcesL3TargetPath(target)+"/status", nil)
	if err != nil || status != http.StatusOK {
		return train.StatusResponse{}, false
	}
	var response train.StatusResponse
	if err := json.Unmarshal(data, &response); err != nil {
		return train.StatusResponse{}, false
	}
	return response, true
}

func resourcesL3Segment(t *testing.T, status train.StatusResponse, id int64) train.SegmentStatus {
	t.Helper()
	for _, seg := range status.Segments {
		if seg.SegmentID == id {
			return seg
		}
	}
	t.Fatalf("segment %d not found in target %s status %+v", id, status.Target, status)
	return train.SegmentStatus{}
}

func resourcesL3RequireIntPtr(t *testing.T, what string, got *int, want int) {
	t.Helper()
	if got == nil {
		t.Fatalf("%s = nil, want %d", what, want)
	}
	if *got != want {
		t.Fatalf("%s = %d, want %d", what, *got, want)
	}
}

func resourcesL3RequireHosted(t *testing.T, status train.StatusResponse, max, inProgress, pending, available int) {
	t.Helper()
	res, ok := status.Resources["hosted"]
	if !ok {
		t.Fatalf("status %s resources missing hosted pool: %+v", status.Target, status.Resources)
	}
	resourcesL3RequireIntPtr(t, "hosted.max_concurrent_jobs", res.MaxConcurrentJobs, max)
	resourcesL3RequireIntPtr(t, "hosted.in_progress", res.InProgress, inProgress)
	if res.Pending != pending {
		t.Fatalf("hosted.pending = %d, want %d", res.Pending, pending)
	}
	resourcesL3RequireIntPtr(t, "hosted.available", res.Available, available)
}

func resourcesL3RequireBlocked(t *testing.T, seg train.SegmentStatus, blockedBy, detail string) {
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

// TestResourcesL3CrossTargetCapacity runs a short real-time two-target capacity contention across a real serve process.
func TestResourcesL3CrossTargetCapacity(t *testing.T) {
	h := testkit.NewHarness(t,
		testkit.WithTier(testkit.TierL3),
		testkit.WithRepoFixture("linear"),
		testkit.WithGitHubToken("testkit-github-token"),
		testkit.WithTimeout(testkit.HangTimeout),
		testkit.WithConfigOverride("train.allowed-targets", []string{"main", "integ/*"}),
		testkit.WithConfigOverride("train.max-concurrent-jobs", 1),
		testkit.WithConfigOverride("train.poll-interval", resourcesL3PollInterval),
	)
	h.Start()

	base := h.Repo().Head("main")
	h.Repo().ResetBranch("integ/a", base)
	wtMain := h.Repo().Worktree("res-l3-main")
	headMain := wtMain.Commit("train/main/res-l3-main", map[string]string{"resources.txt": "l3-main\n"})
	wtMain.Push("train/main/res-l3-main")
	wtInteg := h.Repo().Worktree("res-l3-integ")
	headInteg := wtInteg.Commit("train/integ/a/res-l3-integ", map[string]string{"resources.txt": "l3-integ\n"})
	wtInteg.Push("train/integ/a/res-l3-integ")

	targets := []string{"main", "integ/a"}
	for _, target := range targets {
		status := resourcesL3Status(t, h, target)
		if status.TargetHead != base || status.NextBase != base {
			t.Fatalf("target %s head/next_base = %s/%s, want %s", target, status.TargetHead, status.NextBase, base)
		}
	}

	submissions := []map[string]any{
		{
			"target": "main", "branch": "train/main/res-l3-main",
			"head": headMain, "base": base, "tag": "resources", "requested_by": "session-resources",
		},
		{
			"target": "integ/a", "branch": "train/integ/a/res-l3-integ",
			"head": headInteg, "base": base, "tag": "resources", "requested_by": "session-resources",
		},
	}
	results := resourcesL3RunConcurrent(t, len(submissions), func(index int) (int, []byte, error) {
		return resourcesL3Do(h.BaseURL(), http.MethodPost, "/api/v1/trains/submit", submissions[index])
	})
	segmentIDs := make(map[string]int64, len(results))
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
		target, _ := submissions[index]["target"].(string)
		segmentIDs[target] = resp.SegmentID
	}

	h.WaitIdle()
	baseURL := h.BaseURL()
	h.Eventually(testkit.HangTimeout, func() bool {
		statuses := make([]train.StatusResponse, 0, len(targets))
		for _, target := range targets {
			status, ok := resourcesL3TryStatus(baseURL, target)
			if !ok || len(status.Segments) != 1 {
				return false
			}
			statuses = append(statuses, status)
		}
		checking := 0
		accepted := 0
		for _, status := range statuses {
			switch status.Segments[0].State {
			case "checking":
				checking++
			case "accepted":
				accepted++
			}
		}
		return checking == 1 && accepted == 1
	})

	statuses := map[string]train.StatusResponse{}
	for _, target := range targets {
		status := resourcesL3Status(t, h, target)
		if len(status.Segments) != 1 {
			t.Fatalf("target %s open segments = %+v, want 1", target, status.Segments)
		}
		statuses[target] = status
		resourcesL3RequireHosted(t, status, 1, 0, 1, 0)
	}
	var winnerTarget, loserTarget string
	var winnerSeg, loserSeg train.SegmentStatus
	for _, target := range targets {
		seg := resourcesL3Segment(t, statuses[target], segmentIDs[target])
		switch seg.State {
		case "checking":
			if winnerTarget != "" {
				t.Fatalf("both targets started checking: %s and %s", winnerTarget, target)
			}
			winnerTarget, winnerSeg = target, seg
		case "accepted":
			if loserTarget != "" {
				t.Fatalf("both targets stayed accepted: %s and %s", loserTarget, target)
			}
			loserTarget, loserSeg = target, seg
		default:
			t.Fatalf("segment %d state = %q, want checking or accepted", seg.SegmentID, seg.State)
		}
	}
	if winnerTarget == "" || loserTarget == "" {
		t.Fatalf("segment states winner=%q loser=%q, want one checking and one accepted", winnerTarget, loserTarget)
	}
	if winnerSeg.CheckPR == nil {
		t.Fatalf("checking segment %d has nil check_pr", winnerSeg.SegmentID)
	}
	resourcesL3RequireBlocked(t, loserSeg, "resources", "pool=hosted demand=1 available=0")

	var cancelResp train.CancelResponse
	resourcesL3Request(t, h, http.MethodPost,
		"/api/v1/trains/segments/"+strconv.FormatInt(winnerSeg.SegmentID, 10)+"/cancel",
		map[string]any{"reason": "release capacity", "requested_by": "session-resources"}, &cancelResp)
	if len(cancelResp.VoidedSegments) != 1 || cancelResp.VoidedSegments[0] != winnerSeg.SegmentID {
		t.Fatalf("cancel %d voided_segments = %v, want [%d]", winnerSeg.SegmentID, cancelResp.VoidedSegments, winnerSeg.SegmentID)
	}
	h.WaitIdle()
	testkit.RequireSegmentState(t, h, int(winnerSeg.SegmentID), "voided")

	h.Eventually(testkit.HangTimeout, func() bool {
		status, ok := resourcesL3TryStatus(baseURL, loserTarget)
		if !ok || len(status.Segments) != 1 {
			return false
		}
		seg := status.Segments[0]
		return seg.State == "checking" && seg.CheckPR != nil
	})
	finalStatus := resourcesL3Status(t, h, loserTarget)
	resourcesL3RequireHosted(t, finalStatus, 1, 0, 1, 0)
	finalSeg := resourcesL3Segment(t, finalStatus, loserSeg.SegmentID)
	if finalSeg.State != "checking" || finalSeg.CheckPR == nil {
		t.Fatalf("loser segment after capacity release = %+v, want checking with check_pr", finalSeg)
	}
}
