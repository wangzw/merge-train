package l2

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"runtime"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/wangzw/merge-train/internal/testkit"
)

const (
	perfImmediateTimeout = 10 * time.Second
	perfRequestTimeout   = testkit.HangTimeout
	perfLongWait         = 30 * time.Second
	perfIdleInterval     = "24h"
)

var perfClient = &http.Client{Transport: &http.Transport{Proxy: nil}}

type perfHTTPResponse struct {
	status int
	header http.Header
	body   []byte
}

type perfAsyncResult struct {
	resp perfHTTPResponse
	err  error
}

type perfSegment struct {
	SegmentID int64  `json:"segment_id"`
	State     string `json:"state"`
	CheckPR   *int   `json:"check_pr"`
	BlockedBy string `json:"blocked_by"`
}

type perfStatus struct {
	Target     string        `json:"target"`
	TargetHead string        `json:"target_head"`
	NextBase   string        `json:"next_base"`
	Cursor     int64         `json:"cursor"`
	ObservedAt time.Time     `json:"observed_at"`
	Segments   []perfSegment `json:"segments"`
}

type perfSubmitResponse struct {
	SegmentID      int64   `json:"segment_id"`
	State          string  `json:"state"`
	Cursor         int64   `json:"cursor"`
	Position       int     `json:"position"`
	VoidedSegments []int64 `json:"voided_segments"`
}

type perfEventsResponse struct {
	Events     []json.RawMessage `json:"events"`
	NextCursor int64             `json:"next_cursor"`
	HasMore    bool              `json:"has_more"`
}

type perfChangePage struct {
	Cursor     int64             `json:"cursor"`
	NextCursor int64             `json:"next_cursor"`
	HasMore    bool              `json:"has_more"`
	Events     []json.RawMessage `json:"events"`
}

type perfResources struct {
	heapAlloc uint64
	fds       int
}

func perfRequest(ctx context.Context, method, rawURL, body string) (perfHTTPResponse, error) {
	var reader io.Reader
	if body != "" {
		reader = strings.NewReader(body)
	}
	req, err := http.NewRequestWithContext(ctx, method, rawURL, reader)
	if err != nil {
		return perfHTTPResponse{}, err
	}
	if body != "" {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := perfClient.Do(req)
	if err != nil {
		return perfHTTPResponse{}, err
	}
	defer func() { _ = resp.Body.Close() }()
	data, err := io.ReadAll(resp.Body)
	if err != nil {
		return perfHTTPResponse{}, err
	}
	return perfHTTPResponse{status: resp.StatusCode, header: resp.Header.Clone(), body: data}, nil
}

func perfDo(t *testing.T, h *testkit.Harness, method, path, body string) perfHTTPResponse {
	t.Helper()
	return perfDoWithin(t, h, method, path, body, perfRequestTimeout)
}

func perfDoWithin(t *testing.T, h *testkit.Harness, method, path, body string, timeout time.Duration) perfHTTPResponse {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	resp, err := perfRequest(ctx, method, h.BaseURL()+path, body)
	if err != nil {
		t.Fatalf("%s %s: %v", method, path, err)
	}
	return resp
}

func perfStartRequest(t *testing.T, h *testkit.Harness, method, path, body string) (chan perfAsyncResult, context.CancelFunc) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	result := make(chan perfAsyncResult, 1)
	go func() {
		resp, err := perfRequest(ctx, method, h.BaseURL()+path, body)
		result <- perfAsyncResult{resp: resp, err: err}
	}()
	return result, cancel
}

func perfAwaitResult(t *testing.T, result <-chan perfAsyncResult) perfAsyncResult {
	t.Helper()
	timer := time.NewTimer(perfRequestTimeout)
	defer timer.Stop()
	select {
	case res := <-result:
		if res.err != nil {
			t.Fatalf("awaiting HTTP response: %v", res.err)
		}
		return res
	case <-timer.C:
		t.Fatalf("HTTP response did not arrive within %s", perfRequestTimeout)
		return perfAsyncResult{}
	}
}

func perfAssertNotReturned(t *testing.T, result <-chan perfAsyncResult, when string) {
	t.Helper()
	select {
	case res := <-result:
		if res.err != nil {
			t.Fatalf("long-poll returned an error %s: %v", when, res.err)
		}
		t.Fatalf("long-poll returned %s: status=%d body=%s", when, res.resp.status, res.resp.body)
	default:
	}
}

func perfWaitForLongPollWait(t *testing.T, result <-chan perfAsyncResult) {
	t.Helper()
	deadline := time.Now().Add(perfRequestTimeout)
	buffer := make([]byte, 4<<20)
	for {
		select {
		case res := <-result:
			if res.err != nil {
				t.Fatalf("long-poll failed before fake clock advance: %v", res.err)
			}
			t.Fatalf("long-poll returned before fake clock advance: status=%d body=%s", res.resp.status, res.resp.body)
		default:
		}
		n := runtime.Stack(buffer, true)
		if perfStackHasBlockedEventsHandler(buffer[:n]) {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("long-poll handler did not enter its event wait within %s", perfRequestTimeout)
		}
		runtime.Gosched()
	}
}

func perfStackHasBlockedEventsHandler(stack []byte) bool {
	for _, block := range strings.Split(string(stack), "\n\n") {
		lines := strings.Split(block, "\n")
		if len(lines) < 2 || !strings.HasPrefix(lines[0], "goroutine ") || !strings.Contains(lines[0], "[select") {
			continue
		}
		for _, line := range lines[1:] {
			if strings.HasPrefix(line, "\t") {
				continue
			}
			if strings.Contains(line, "internal/train.(*Service).Events(") {
				return true
			}
			break
		}
	}
	return false
}

func perfDecodeJSON(t *testing.T, data []byte, out any) {
	t.Helper()
	if err := json.Unmarshal(data, out); err != nil {
		t.Fatalf("decoding response %s: %v", data, err)
	}
}

func perfAssertProblem(t *testing.T, resp perfHTTPResponse, wantStatus int, wantType string) map[string]any {
	t.Helper()
	if resp.status != wantStatus {
		t.Fatalf("problem status = %d, want %d; body=%s", resp.status, wantStatus, resp.body)
	}
	if contentType := resp.header.Get("Content-Type"); !strings.HasPrefix(contentType, "application/problem+json") {
		t.Fatalf("problem Content-Type = %q, want application/problem+json; body=%s", contentType, resp.body)
	}
	var document map[string]any
	perfDecodeJSON(t, resp.body, &document)
	if got, _ := document["type"].(string); got != wantType {
		t.Fatalf("problem type = %q, want %q; body=%s", got, wantType, resp.body)
	}
	if got, _ := document["status"].(float64); int(got) != wantStatus {
		t.Fatalf("problem document status = %v, want %d; body=%s", document["status"], wantStatus, resp.body)
	}
	return document
}

func perfGetStatus(t *testing.T, h *testkit.Harness, target string) perfStatus {
	t.Helper()
	resp := perfDo(t, h, http.MethodGet, "/api/v1/trains/"+target+"/status", "")
	if resp.status != http.StatusOK {
		t.Fatalf("GET train.status(%s) status = %d, body=%s", target, resp.status, resp.body)
	}
	var status perfStatus
	perfDecodeJSON(t, resp.body, &status)
	if status.Target != target {
		t.Fatalf("train.status target = %q, want %q", status.Target, target)
	}
	return status
}

func perfSubmit(t *testing.T, h *testkit.Harness, target, branch, head, base string) perfSubmitResponse {
	t.Helper()
	body, err := json.Marshal(map[string]any{
		"target":       target,
		"branch":       branch,
		"head":         head,
		"base":         base,
		"requested_by": "performance-test",
	})
	if err != nil {
		t.Fatalf("encoding submit request: %v", err)
	}
	resp := perfDo(t, h, http.MethodPost, "/api/v1/trains/submit", string(body))
	if resp.status != http.StatusOK {
		t.Fatalf("POST train.submit status = %d, body=%s", resp.status, resp.body)
	}
	var submitted perfSubmitResponse
	perfDecodeJSON(t, resp.body, &submitted)
	if submitted.State != "accepted" {
		t.Fatalf("submit state = %q, want accepted; body=%s", submitted.State, resp.body)
	}
	return submitted
}

func perfReadSegmentState(h *testkit.Harness, id int64) (string, error) {
	ctx, cancel := context.WithTimeout(context.Background(), perfRequestTimeout)
	defer cancel()
	var state string
	err := h.ReadOnlyDB().QueryRowContext(ctx, "SELECT state FROM segments WHERE id = ?", id).Scan(&state)
	return state, err
}

func perfWaitSegmentState(t *testing.T, h *testkit.Harness, id int64, want string) {
	t.Helper()
	h.Eventually(perfRequestTimeout, func() bool {
		state, err := perfReadSegmentState(h, id)
		return err == nil && state == want
	})
	state, err := perfReadSegmentState(h, id)
	if err != nil {
		t.Fatalf("reading segment %d state: %v", id, err)
	}
	if state != want {
		t.Fatalf("segment %d state = %q, want %q", id, state, want)
	}
}

func perfRequireSegmentState(t *testing.T, h *testkit.Harness, id int64, want string) {
	t.Helper()
	state, err := perfReadSegmentState(h, id)
	if err != nil {
		t.Fatalf("reading segment %d state: %v", id, err)
	}
	if state != want {
		t.Fatalf("segment %d state = %q, want %q", id, state, want)
	}
}

func perfWaitSignal(t *testing.T, signal <-chan struct{}, message string) {
	t.Helper()
	timer := time.NewTimer(perfRequestTimeout)
	defer timer.Stop()
	select {
	case <-signal:
	case <-timer.C:
		t.Fatalf("%s (timed out after %s)", message, perfRequestTimeout)
	}
}

func perfCountRefHeadRequests(h *testkit.Harness, branch string) int {
	want := "/git/ref/heads/" + branch
	count := 0
	for _, req := range h.GitHub().Requests() {
		if req.Method == http.MethodGet && strings.HasSuffix(req.Path, want) {
			count++
		}
	}
	return count
}

// perfMeasureResources forces collection twice per round and samples four
// rounds, keeping the minimum live heap and the median open descriptor count.
// The baseline and every growth point use the same routine, so each sample is
// taken after repeated GC rather than from the allocator's noisy current state.
func perfMeasureResources(t *testing.T) perfResources {
	t.Helper()
	minHeap := ^uint64(0)
	for round := 0; round < 4; round++ {
		runtime.GC()
		runtime.GC()
		var stats runtime.MemStats
		runtime.ReadMemStats(&stats)
		if stats.HeapAlloc < minHeap {
			minHeap = stats.HeapAlloc
		}
	}
	fdSamples := make([]int, 5)
	for i := range fdSamples {
		entries, err := os.ReadDir("/proc/self/fd")
		if err != nil {
			t.Fatalf("resource measurement requires Linux /proc/self/fd: %v", err)
		}
		fdSamples[i] = len(entries)
	}
	sort.Ints(fdSamples)
	if minHeap == ^uint64(0) {
		t.Fatal("resource measurement did not read the heap stats")
	}
	return perfResources{heapAlloc: minHeap, fds: fdSamples[len(fdSamples)/2]}
}

func perfAssertLinearGrowth(t *testing.T, label string, baseline, previous, current perfResources, units int, memoryPerUnit uint64, fdsPerUnit int, memorySlack uint64, fdsSlack int) {
	t.Helper()
	var heapDelta uint64
	if current.heapAlloc > previous.heapAlloc {
		heapDelta = current.heapAlloc - previous.heapAlloc
	}
	heapLimit := uint64(units)*memoryPerUnit + memorySlack
	if heapDelta > heapLimit {
		t.Errorf("%s heap growth = %d bytes over %d unit(s), limit %d bytes (baseline=%d previous=%d current=%d)",
			label, heapDelta, units, heapLimit, baseline.heapAlloc, previous.heapAlloc, current.heapAlloc)
	}
	fdDelta := current.fds - previous.fds
	if fdDelta < 0 {
		fdDelta = 0
	}
	fdLimit := units*fdsPerUnit + fdsSlack
	if fdDelta > fdLimit {
		t.Errorf("%s open FD growth = %d over %d unit(s), limit %d (baseline=%d previous=%d current=%d)",
			label, fdDelta, units, fdLimit, baseline.fds, previous.fds, current.fds)
	}
	t.Logf("%s: heap=%d bytes (%d over baseline), fds=%d (%d over baseline) for %d unit(s)",
		label, current.heapAlloc, int64(current.heapAlloc)-int64(baseline.heapAlloc), current.fds, current.fds-baseline.fds, units)
}

func perfRequireTargets(t *testing.T, h *testkit.Harness, want int) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), perfRequestTimeout)
	defer cancel()
	var count int
	if err := h.ReadOnlyDB().QueryRowContext(ctx, "SELECT COUNT(*) FROM targets WHERE invalid_at IS NULL").Scan(&count); err != nil {
		t.Fatalf("counting targets through ReadOnlyDB: %v", err)
	}
	if count != want {
		t.Fatalf("registered targets = %d, want %d", count, want)
	}
}

func perfRequireOpenSegments(t *testing.T, h *testkit.Harness, want int) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), perfRequestTimeout)
	defer cancel()
	var count int
	var notAccepted int
	if err := h.ReadOnlyDB().QueryRowContext(ctx, "SELECT COUNT(*) FROM segments WHERE ended IS NULL").Scan(&count); err != nil {
		t.Fatalf("counting open segments through ReadOnlyDB: %v", err)
	}
	if err := h.ReadOnlyDB().QueryRowContext(ctx, "SELECT COUNT(*) FROM segments WHERE ended IS NULL AND state <> ?", "accepted").Scan(&notAccepted); err != nil {
		t.Fatalf("counting non-accepted open segments through ReadOnlyDB: %v", err)
	}
	if count != want || notAccepted != 0 {
		t.Fatalf("open segments = %d (non-accepted %d), want %d accepted", count, notAccepted, want)
	}
}

// TestEventsTimeout checks train.events and observe.changes long-poll wait bounds,
// empty timeout results, pass-through and invalid wait rejection on the fake clock.
func TestEventsTimeout(t *testing.T) {
	h := testkit.NewHarness(t,
		testkit.WithTier(testkit.TierL2),
		testkit.WithTimeout(testkit.HangTimeout),
		testkit.WithConfigOverride("train.poll-interval", perfIdleInterval),
		testkit.WithConfigOverride("train.cleanup-interval", perfIdleInterval),
	)
	h.Start()
	cursor := perfGetStatus(t, h, "main").Cursor

	t.Run("zero wait returns immediately", func(t *testing.T) {
		eventsResp := perfDoWithin(t, h, http.MethodGet,
			fmt.Sprintf("/api/v1/trains/main/events?since=%d&wait=0", cursor), "", perfImmediateTimeout)
		if eventsResp.status != http.StatusOK {
			t.Fatalf("train.events wait=0 status = %d, body=%s", eventsResp.status, eventsResp.body)
		}
		var events perfEventsResponse
		perfDecodeJSON(t, eventsResp.body, &events)
		if len(events.Events) != 0 || events.NextCursor != cursor || events.HasMore {
			t.Fatalf("train.events wait=0 = %+v, want empty at cursor %d", events, cursor)
		}

		changesResp := perfDoWithin(t, h, http.MethodGet,
			fmt.Sprintf("/api/v1/observe/trains/main/changes?cursor=%d&wait=0", cursor), "", perfImmediateTimeout)
		if changesResp.status != http.StatusOK {
			t.Fatalf("observe.changes wait=0 status = %d, body=%s", changesResp.status, changesResp.body)
		}
		var page perfChangePage
		perfDecodeJSON(t, changesResp.body, &page)
		if len(page.Events) != 0 || page.Cursor != cursor || page.NextCursor != cursor || page.HasMore {
			t.Fatalf("observe.changes wait=0 = %+v, want empty at cursor %d", page, cursor)
		}
	})

	t.Run("out of range wait is invalid-request", func(t *testing.T) {
		trainPath := fmt.Sprintf("/api/v1/trains/main/events?since=%d&wait=", cursor)
		changesPath := fmt.Sprintf("/api/v1/observe/trains/main/changes?cursor=%d&wait=", cursor)
		cases := []struct {
			name string
			path string
		}{
			{name: "train.events above maximum", path: trainPath + "31"},
			{name: "train.events negative", path: trainPath + "-1"},
			{name: "train.events non-integer", path: trainPath + "abc"},
			{name: "observe.changes above maximum", path: changesPath + "31"},
			{name: "observe.changes negative", path: changesPath + "-1"},
			{name: "observe.changes non-integer", path: changesPath + "abc"},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				resp := perfDo(t, h, http.MethodGet, tc.path, "")
				document := perfAssertProblem(t, resp, http.StatusBadRequest, "urn:merge-train:invalid-request")
				detail, _ := document["detail"].(string)
				if !strings.Contains(strings.ToLower(detail), "wait") {
					t.Fatalf("%s detail = %q, want it to name wait", tc.name, detail)
				}
				if strings.Contains(tc.path, "observe") {
					if field, _ := document["field"].(string); field != "wait" {
						t.Fatalf("%s field = %v, want wait", tc.name, document["field"])
					}
				}
			})
		}
	})

	t.Run("train.events waits until 30 seconds then returns empty", func(t *testing.T) {
		result, _ := perfStartRequest(t, h, http.MethodGet,
			fmt.Sprintf("/api/v1/trains/main/events?since=%d&wait=30", cursor), "")
		perfWaitForLongPollWait(t, result)
		perfAssertNotReturned(t, result, "before fake clock advance")
		h.Clock().Advance(perfLongWait - time.Second)
		perfAssertNotReturned(t, result, "before the 30 second wait cap")
		h.Clock().Advance(time.Second)
		res := perfAwaitResult(t, result)
		if res.resp.status != http.StatusOK {
			t.Fatalf("train.events long poll status = %d, body=%s", res.resp.status, res.resp.body)
		}
		var page perfEventsResponse
		perfDecodeJSON(t, res.resp.body, &page)
		if len(page.Events) != 0 || page.NextCursor != cursor || page.HasMore {
			t.Fatalf("train.events timeout page = %+v, want empty at cursor %d", page, cursor)
		}
	})

	t.Run("observe.changes passes the wait through to train.events", func(t *testing.T) {
		result, _ := perfStartRequest(t, h, http.MethodGet,
			fmt.Sprintf("/api/v1/observe/trains/main/changes?cursor=%d&wait=30", cursor), "")
		perfWaitForLongPollWait(t, result)
		perfAssertNotReturned(t, result, "before fake clock advance")
		h.Clock().Advance(perfLongWait - time.Second)
		perfAssertNotReturned(t, result, "before the 30 second wait cap")
		h.Clock().Advance(time.Second)
		res := perfAwaitResult(t, result)
		if res.resp.status != http.StatusOK {
			t.Fatalf("observe.changes long poll status = %d, body=%s", res.resp.status, res.resp.body)
		}
		var page perfChangePage
		perfDecodeJSON(t, res.resp.body, &page)
		if len(page.Events) != 0 || page.Cursor != cursor || page.NextCursor != cursor || page.HasMore {
			t.Fatalf("observe.changes timeout page = %+v, want empty at cursor %d", page, cursor)
		}
	})
}

// TestPerformanceSubmitStartsCheck checks accepting a segment starts its check
// immediately without waiting for the next poll tick.
func TestPerformanceSubmitStartsCheck(t *testing.T) {
	h := testkit.NewHarness(t,
		testkit.WithTier(testkit.TierL2),
		testkit.WithTimeout(testkit.HangTimeout),
		testkit.WithConfigOverride("train.poll-interval", perfIdleInterval),
		testkit.WithConfigOverride("train.cleanup-interval", perfIdleInterval),
	)
	h.Start()
	status := perfGetStatus(t, h, "main")

	wt := h.Repo().Worktree("perf-submit-check")
	branch := "train/main/perf-submit-check"
	head := wt.Commit(branch, map[string]string{"perf-submit-check.txt": "check\n"})
	wt.Push(branch)
	submitted := perfSubmit(t, h, "main", branch, head, status.TargetHead)
	perfWaitCheckingWithPR(t, h, submitted.SegmentID)

	urgentWT := h.Repo().Worktree("perf-submit-urgent")
	urgentBranch := "train/main/perf-submit-urgent"
	urgentHead := urgentWT.Commit(urgentBranch, map[string]string{"perf-submit-urgent.txt": "urgent\n"})
	urgentWT.Push(urgentBranch)
	body, err := json.Marshal(map[string]any{
		"target":       "main",
		"branch":       urgentBranch,
		"head":         urgentHead,
		"base":         status.TargetHead,
		"mode":         "urgent",
		"reason":       "urgent check start",
		"requested_by": "performance-test",
	})
	if err != nil {
		t.Fatalf("encoding urgent submit request: %v", err)
	}
	resp := perfDo(t, h, http.MethodPost, "/api/v1/trains/submit", string(body))
	if resp.status != http.StatusOK {
		t.Fatalf("POST urgent train.submit status = %d, body=%s", resp.status, resp.body)
	}
	var urgent perfSubmitResponse
	perfDecodeJSON(t, resp.body, &urgent)
	if urgent.State != "accepted" {
		t.Fatalf("urgent submit state = %q, want accepted; body=%s", urgent.State, resp.body)
	}
	perfWaitCheckingWithPR(t, h, urgent.SegmentID)
	h.WaitIdle()
}

func perfWaitCheckingWithPR(t *testing.T, h *testkit.Harness, id int64) {
	t.Helper()
	read := func() (string, sql.NullInt64, error) {
		ctx, cancel := context.WithTimeout(context.Background(), perfRequestTimeout)
		defer cancel()
		var state string
		var pr sql.NullInt64
		err := h.ReadOnlyDB().QueryRowContext(ctx, "SELECT state, check_pr FROM segments WHERE id = ?", id).Scan(&state, &pr)
		return state, pr, err
	}
	h.Eventually(perfRequestTimeout, func() bool {
		state, pr, err := read()
		return err == nil && state == "checking" && pr.Valid && pr.Int64 > 0
	})
	state, pr, err := read()
	if err != nil {
		t.Fatalf("reading segment %d state and check_pr: %v", id, err)
	}
	if state != "checking" || !pr.Valid || pr.Int64 <= 0 {
		t.Fatalf("segment %d = state %q check_pr %v, want checking with a pull request", id, state, pr)
	}
}

// TestPerformancePollInterval checks advancing the fake clock by the configured
// poll interval triggers a tick without waiting on real time.
func TestPerformancePollInterval(t *testing.T) {
	h := testkit.NewHarness(t,
		testkit.WithTier(testkit.TierL2),
		testkit.WithTimeout(testkit.HangTimeout),
		testkit.WithConfigOverride("train.poll-interval", "30s"),
		testkit.WithConfigOverride("train.cleanup-interval", perfIdleInterval),
	)
	h.Start()
	h.GitHub().SetProtection("main", testkit.RequiredCheck{Context: "unit", AppID: 1})
	status := perfGetStatus(t, h, "main")

	wt := h.Repo().Worktree("perf-poll")
	head := wt.Commit("train/main/perf-poll", map[string]string{"perf-poll.txt": "poll\n"})
	wt.Push("train/main/perf-poll")
	submitted := perfSubmit(t, h, "main", "train/main/perf-poll", head, status.TargetHead)
	h.WaitIdle()
	perfWaitSegmentState(t, h, submitted.SegmentID, "checking")
	h.GitHub().SetChecks(head, testkit.CheckRun{
		ID: 1, Name: "unit", AppID: 1, Status: "completed", Conclusion: "success", CheckSuiteID: 1, HeadSHA: head,
	})

	before := perfCountRefHeadRequests(h, "main")
	h.Clock().Advance(29 * time.Second)
	perfRequireSegmentState(t, h, submitted.SegmentID, "checking")
	if got := perfCountRefHeadRequests(h, "main"); got != before {
		t.Fatalf("tick ran before the poll interval elapsed: ref-head requests %d -> %d", before, got)
	}

	h.Clock().Advance(time.Second)
	perfWaitSegmentState(t, h, submitted.SegmentID, "landed")
	after := perfCountRefHeadRequests(h, "main")
	if after <= before {
		t.Fatalf("advancing the poll interval did not trigger a tick: ref-head requests %d -> %d", before, after)
	}
	h.WaitIdle()
}

// TestPerformanceMultiTargetConcurrency checks two targets triggered together
// through concurrent HTTP operations progress in one step without blocking each other.
func TestPerformanceMultiTargetConcurrency(t *testing.T) {
	h := testkit.NewHarness(t,
		testkit.WithTier(testkit.TierL2),
		testkit.WithTimeout(testkit.HangTimeout),
		testkit.WithConfigOverride("train.allowed-targets", []string{"main", "release"}),
		testkit.WithConfigOverride("train.poll-interval", perfIdleInterval),
		testkit.WithConfigOverride("train.cleanup-interval", perfIdleInterval),
	)
	mainHead := h.Repo().Head("main")
	h.Repo().ResetBranch("release", mainHead)
	h.Start()

	mainStatus := perfGetStatus(t, h, "main")
	releaseStatus := perfGetStatus(t, h, "release")
	mainWT := h.Repo().Worktree("perf-main")
	mainHeadCommit := mainWT.Commit("train/main/perf", map[string]string{"perf-main.txt": "main\n"})
	mainWT.Push("train/main/perf")
	mainSubmitted := perfSubmit(t, h, "main", "train/main/perf", mainHeadCommit, mainStatus.TargetHead)

	releaseWT := h.Repo().Worktree("perf-release")
	releaseHeadCommit := releaseWT.Commit("train/release/perf", map[string]string{"perf-release.txt": "release\n"})
	releaseWT.Push("train/release/perf")
	releaseSubmitted := perfSubmit(t, h, "release", "train/release/perf", releaseHeadCommit, releaseStatus.TargetHead)
	h.WaitIdle()
	h.GitHub().SetChecks(mainHeadCommit, testkit.CheckRun{
		ID: 1, Name: "unit", AppID: 1, Status: "completed", Conclusion: "success", CheckSuiteID: 1, HeadSHA: mainHeadCommit,
	})
	h.GitHub().SetChecks(releaseHeadCommit, testkit.CheckRun{
		ID: 2, Name: "unit", AppID: 1, Status: "completed", Conclusion: "success", CheckSuiteID: 1, HeadSHA: releaseHeadCommit,
	})

	mainEntered := make(chan struct{})
	gate := make(chan struct{})
	var enterOnce sync.Once
	var gateOnce sync.Once
	releaseGate := func() { gateOnce.Do(func() { close(gate) }) }
	t.Cleanup(releaseGate)
	h.GitHub().KillOn("GET /repos/{owner}/{repo}/git/ref/heads/main", func() {
		enterOnce.Do(func() { close(mainEntered) })
		<-gate
	})

	ready := make(chan struct{}, 2)
	start := make(chan struct{})
	mainCh := make(chan perfAsyncResult, 1)
	releaseCh := make(chan perfAsyncResult, 1)
	mainCtx, mainCancel := context.WithCancel(context.Background())
	releaseCtx, releaseCancel := context.WithCancel(context.Background())
	t.Cleanup(mainCancel)
	t.Cleanup(releaseCancel)
	go func() {
		ready <- struct{}{}
		<-start
		resp, err := perfRequest(mainCtx, http.MethodPost, h.BaseURL()+"/api/v1/trains/main/sync", "")
		mainCh <- perfAsyncResult{resp: resp, err: err}
	}()
	go func() {
		ready <- struct{}{}
		<-start
		resp, err := perfRequest(releaseCtx, http.MethodPost, h.BaseURL()+"/api/v1/trains/release/sync", "")
		releaseCh <- perfAsyncResult{resp: resp, err: err}
	}()
	<-ready
	<-ready
	close(start)

	perfWaitSignal(t, mainEntered, "main target tick did not reach its gated GitHub request")
	releaseRes := perfAwaitResult(t, releaseCh)
	if releaseRes.resp.status != http.StatusOK {
		t.Fatalf("release train.sync status = %d, body=%s", releaseRes.resp.status, releaseRes.resp.body)
	}
	perfWaitSegmentState(t, h, releaseSubmitted.SegmentID, "landed")
	perfAssertNotReturned(t, mainCh, "while the main target was gated at its GitHub request")

	releaseGate()
	mainRes := perfAwaitResult(t, mainCh)
	if mainRes.resp.status != http.StatusOK {
		t.Fatalf("main train.sync status = %d, body=%s", mainRes.resp.status, mainRes.resp.body)
	}
	perfWaitSegmentState(t, h, mainSubmitted.SegmentID, "landed")
	h.WaitIdle()
}

// TestPerformanceResourceGrowth observes heap and open descriptor growth as
// registered targets and unlanded segments increase; it is serial and uses
// linear upper bounds with generous slack.
func TestPerformanceResourceGrowth(t *testing.T) {
	t.Run("targets", func(t *testing.T) {
		// Linear budget: 256 KiB live heap and 4 descriptors per target, plus a
		// 2 MiB heap and 16 descriptor slack for GC and runtime jitter. The
		// per-target allowance is far above one idle actor and its rows, so the
		// assertion rejects superlinear growth without pinning an exact size.
		const (
			warmTargets       = 2
			batchOne          = 6
			batchTwo          = 8
			memoryPerTarget   = 256 << 10
			descriptorsPerRef = 4
			memorySlack       = 2 << 20
			descriptorSlack   = 16
		)
		h := testkit.NewHarness(t,
			testkit.WithTier(testkit.TierL2),
			testkit.WithTimeout(testkit.HangTimeout),
			testkit.WithConfigOverride("train.allowed-targets", []string{"main", "scale-*"}),
			testkit.WithConfigOverride("train.poll-interval", perfIdleInterval),
			testkit.WithConfigOverride("train.cleanup-interval", perfIdleInterval),
		)
		total := warmTargets + batchOne + batchTwo
		names := make([]string, 0, total-1)
		mainHead := h.Repo().Head("main")
		for i := 1; i < total; i++ {
			name := fmt.Sprintf("scale-%02d", i-1)
			h.Repo().ResetBranch(name, mainHead)
			names = append(names, name)
		}
		h.Start()

		perfGetStatus(t, h, "main")
		perfGetStatus(t, h, names[0])
		h.WaitIdle()
		perfRequireTargets(t, h, warmTargets)
		baseline := perfMeasureResources(t)

		next := 1
		for _, name := range names[next : next+batchOne] {
			perfGetStatus(t, h, name)
		}
		next += batchOne
		h.WaitIdle()
		perfRequireTargets(t, h, warmTargets+batchOne)
		levelOne := perfMeasureResources(t)

		for _, name := range names[next : next+batchTwo] {
			perfGetStatus(t, h, name)
		}
		h.WaitIdle()
		perfRequireTargets(t, h, total)
		levelTwo := perfMeasureResources(t)

		perfAssertLinearGrowth(t, "targets batch one", baseline, baseline, levelOne,
			batchOne, memoryPerTarget, descriptorsPerRef, memorySlack, descriptorSlack)
		perfAssertLinearGrowth(t, "targets batch two", baseline, levelOne, levelTwo,
			batchTwo, memoryPerTarget, descriptorsPerRef, memorySlack, descriptorSlack)
		perfAssertLinearGrowth(t, "targets total", baseline, baseline, levelTwo,
			batchOne+batchTwo, memoryPerTarget, descriptorsPerRef, memorySlack, descriptorSlack)
	})

	t.Run("unlanded segments", func(t *testing.T) {
		// Linear budget: 256 KiB live heap and 4 descriptors per unlanded
		// segment, plus a 2 MiB heap and 16 descriptor slack. Rows and event
		// pages grow linearly in SQLite; the slack absorbs allocator and
		// database page-cache jitter while rejecting superlinear growth.
		const (
			warmSegments      = 4
			batchOne          = 8
			batchTwo          = 16
			memoryPerSegment  = 256 << 10
			descriptorsPerRef = 4
			memorySlack       = 2 << 20
			descriptorSlack   = 16
		)
		h := testkit.NewHarness(t,
			testkit.WithTier(testkit.TierL2),
			testkit.WithTimeout(testkit.HangTimeout),
			testkit.WithConfigOverride("train.train-capacity", 64),
			testkit.WithConfigOverride("train.self-hosted-labels", []string{"linux"}),
			testkit.WithConfigOverride("train.poll-interval", perfIdleInterval),
			testkit.WithConfigOverride("train.cleanup-interval", perfIdleInterval),
		)
		h.Start()
		status := perfGetStatus(t, h, "main")
		base := status.TargetHead
		wt := h.Repo().Worktree("perf-segments")
		submitted := 0
		addSegments := func(count int) {
			t.Helper()
			for i := 0; i < count; i++ {
				index := submitted + i
				branch := fmt.Sprintf("train/main/perf-%03d", index)
				head := wt.Commit(branch, map[string]string{
					fmt.Sprintf("perf/%03d.txt", index): fmt.Sprintf("%d\n", index),
				})
				wt.Push(branch)
				perfSubmit(t, h, "main", branch, head, base)
				base = head
			}
			submitted += count
		}

		addSegments(warmSegments)
		h.WaitIdle()
		perfRequireOpenSegments(t, h, warmSegments)
		baseline := perfMeasureResources(t)

		addSegments(batchOne)
		h.WaitIdle()
		perfRequireOpenSegments(t, h, warmSegments+batchOne)
		levelOne := perfMeasureResources(t)

		addSegments(batchTwo)
		h.WaitIdle()
		perfRequireOpenSegments(t, h, warmSegments+batchOne+batchTwo)
		levelTwo := perfMeasureResources(t)

		perfAssertLinearGrowth(t, "segments batch one", baseline, baseline, levelOne,
			batchOne, memoryPerSegment, descriptorsPerRef, memorySlack, descriptorSlack)
		perfAssertLinearGrowth(t, "segments batch two", baseline, levelOne, levelTwo,
			batchTwo, memoryPerSegment, descriptorsPerRef, memorySlack, descriptorSlack)
		perfAssertLinearGrowth(t, "segments total", baseline, baseline, levelTwo,
			batchOne+batchTwo, memoryPerSegment, descriptorsPerRef, memorySlack, descriptorSlack)
	})
}
