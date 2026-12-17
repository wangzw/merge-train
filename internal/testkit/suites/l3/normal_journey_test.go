package l3

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"slices"
	"testing"
	"time"

	"github.com/wangzw/merge-train/internal/testkit"
	testmcp "github.com/wangzw/merge-train/internal/testkit/mcp"
)

const (
	normalTestTimeout    = testkit.HangTimeout
	normalRequestTimeout = testkit.HangTimeout
	normalPollInterval   = time.Hour
	normalOwnerRepo      = "example/project"
)

type normalStatus struct {
	Target     string          `json:"target"`
	TargetHead string          `json:"target_head"`
	NextBase   string          `json:"next_base"`
	Cursor     int64           `json:"cursor"`
	Segments   []normalSegment `json:"segments"`
	Broken     *normalBreakage `json:"broken"`
}

type normalBreakage struct {
	Since      time.Time            `json:"since"`
	Failing    []normalFailureCheck `json:"failing"`
	LastPassed string               `json:"last_passed"`
}

type normalSegment struct {
	SegmentID     int64                  `json:"segment_id"`
	Kind          string                 `json:"kind"`
	Branch        string                 `json:"branch"`
	Base          string                 `json:"base"`
	Head          string                 `json:"head"`
	State         string                 `json:"state"`
	CheckPR       *int                   `json:"check_pr"`
	Tag           string                 `json:"tag"`
	RequestedBy   string                 `json:"requested_by"`
	BlockedBy     string                 `json:"blocked_by"`
	BlockedDetail *string                `json:"blocked_detail"`
	Failure       *normalFailureEvidence `json:"failure"`
}

type normalFailureEvidence struct {
	Checks        []normalFailureCheck `json:"checks"`
	DiffFiles     []string             `json:"diff_files"`
	DiffFileCount int                  `json:"diff_file_count"`
	Attempts      int                  `json:"attempts"`
}

type normalFailureCheck struct {
	Check      string   `json:"check"`
	AppID      int64    `json:"app_id"`
	Source     string   `json:"source"`
	RunID      *int64   `json:"run_id"`
	Job        *string  `json:"job"`
	Tests      []string `json:"tests"`
	Conclusion *string  `json:"conclusion"`
	State      *string  `json:"state"`
	LogURL     *string  `json:"log_url"`
	TargetURL  *string  `json:"target_url"`
}

type normalSubmitResponse struct {
	SegmentID      int64   `json:"segment_id"`
	State          string  `json:"state"`
	Position       int     `json:"position"`
	VoidedSegments []int64 `json:"voided_segments"`
	Cursor         int64   `json:"cursor"`
}

type normalRetryResponse struct {
	State  string `json:"state"`
	Cursor int64  `json:"cursor"`
}

type normalEventsResponse struct {
	Events     []testkit.Event `json:"events"`
	NextCursor int64           `json:"next_cursor"`
	HasMore    bool            `json:"has_more"`
}

type normalReportResponse struct {
	Landed []struct {
		SegmentID int64  `json:"segment_id"`
		Base      string `json:"base"`
		Head      string `json:"head"`
	} `json:"landed"`
}

func normalHTTPRequest(t *testing.T, method, target string, payload any) (int, []byte) {
	t.Helper()
	var body io.Reader
	if payload != nil {
		encoded, err := json.Marshal(payload)
		if err != nil {
			t.Fatalf("encoding %s %s body: %v", method, target, err)
		}
		body = bytes.NewReader(encoded)
	}
	request, err := http.NewRequest(method, target, body)
	if err != nil {
		t.Fatalf("building %s %s: %v", method, target, err)
	}
	if payload != nil {
		request.Header.Set("Content-Type", "application/json")
	}
	transport := &http.Transport{Proxy: nil}
	client := &http.Client{Timeout: normalRequestTimeout, Transport: transport}
	defer transport.CloseIdleConnections()
	response, err := client.Do(request)
	if err != nil {
		t.Fatalf("%s %s: %v", method, target, err)
	}
	defer func() { _ = response.Body.Close() }()
	data, err := io.ReadAll(response.Body)
	if err != nil {
		t.Fatalf("reading %s %s response: %v", method, target, err)
	}
	return response.StatusCode, data
}

func normalMustRequest(t *testing.T, method, target string, payload any) []byte {
	t.Helper()
	status, body := normalHTTPRequest(t, method, target, payload)
	if status < 200 || status >= 300 {
		t.Fatalf("%s %s returned %d: %s", method, target, status, body)
	}
	return body
}

func normalStart(t *testing.T) *testkit.Harness {
	t.Helper()
	h := testkit.NewHarness(t,
		testkit.WithTier(testkit.TierL3),
		testkit.WithRepoFixture("linear"),
		testkit.WithTimeout(normalTestTimeout),
		testkit.WithConfigOverride("train.poll-interval", normalPollInterval),
	)
	base := h.Repo().Head("main")
	h.GitHub().SetProtection("main",
		testkit.RequiredCheck{Context: "unit", AppID: 1},
		testkit.RequiredCheck{Context: "lint", AppID: 1},
	)
	h.GitHub().SetChecks(base,
		testkit.CheckRun{ID: 9101, Name: "unit", AppID: 1, Status: "completed", Conclusion: "success", CheckSuiteID: 9102},
		testkit.CheckRun{ID: 9103, Name: "lint", AppID: 1, Status: "completed", Conclusion: "success", CheckSuiteID: 9104},
	)
	h.Start()
	normalSync(t, h)
	return h
}

func normalSync(t *testing.T, h *testkit.Harness) {
	t.Helper()
	normalMustRequest(t, http.MethodPost, h.BaseURL()+"/api/v1/trains/main/sync", nil)
	h.WaitIdle()
}

func normalFetchStatus(h *testkit.Harness) (normalStatus, error) {
	transport := &http.Transport{Proxy: nil}
	client := &http.Client{Timeout: normalRequestTimeout, Transport: transport}
	defer transport.CloseIdleConnections()
	response, err := client.Get(h.BaseURL() + "/api/v1/trains/main/status")
	if err != nil {
		return normalStatus{}, err
	}
	defer func() { _ = response.Body.Close() }()
	data, err := io.ReadAll(response.Body)
	if err != nil {
		return normalStatus{}, err
	}
	if response.StatusCode < 200 || response.StatusCode >= 300 {
		return normalStatus{}, fmt.Errorf("train.status returned %d: %s", response.StatusCode, data)
	}
	var status normalStatus
	if err := json.Unmarshal(data, &status); err != nil {
		return normalStatus{}, fmt.Errorf("decoding train.status: %w", err)
	}
	return status, nil
}

func normalStatusNow(t *testing.T, h *testkit.Harness) normalStatus {
	t.Helper()
	status, err := normalFetchStatus(h)
	if err != nil {
		t.Fatalf("%v", err)
	}
	return status
}

func normalLookupSegment(status normalStatus, id int64) (normalSegment, bool) {
	for _, segment := range status.Segments {
		if segment.SegmentID == id {
			return segment, true
		}
	}
	return normalSegment{}, false
}

func normalSegmentNow(t *testing.T, h *testkit.Harness, id int64) normalSegment {
	t.Helper()
	status := normalStatusNow(t, h)
	segment, ok := normalLookupSegment(status, id)
	if !ok {
		t.Fatalf("segment %d not found in status %+v", id, status)
	}
	return segment
}

func normalWaitSegment(t *testing.T, h *testkit.Harness, id int64, cond func(normalSegment) bool) normalSegment {
	t.Helper()
	var got normalSegment
	h.Eventually(normalTestTimeout, func() bool {
		status, err := normalFetchStatus(h)
		if err != nil {
			return false
		}
		segment, ok := normalLookupSegment(status, id)
		if !ok {
			return false
		}
		if cond == nil || cond(segment) {
			got = segment
			return true
		}
		return false
	})
	return got
}

func normalWaitChecking(t *testing.T, h *testkit.Harness, id int64) normalSegment {
	t.Helper()
	h.WaitIdle()
	return normalWaitSegment(t, h, id, func(segment normalSegment) bool {
		return segment.State == "checking" && segment.CheckPR != nil
	})
}

func normalSubmit(t *testing.T, h *testkit.Harness, branch, head, base, tag, requestedBy string) normalSubmitResponse {
	t.Helper()
	body := normalMustRequest(t, http.MethodPost, h.BaseURL()+"/api/v1/trains/submit", map[string]any{
		"target":       "main",
		"branch":       branch,
		"head":         head,
		"base":         base,
		"tag":          tag,
		"requested_by": requestedBy,
	})
	var response normalSubmitResponse
	if err := json.Unmarshal(body, &response); err != nil {
		t.Fatalf("decoding submit response %s: %v", body, err)
	}
	return response
}

func normalSegmentEvents(t *testing.T, h *testkit.Harness) []testkit.Event {
	t.Helper()
	body := normalMustRequest(t, http.MethodGet, h.BaseURL()+"/api/v1/trains/main/events?since=0&limit=1000", nil)
	var response normalEventsResponse
	if err := json.Unmarshal(body, &response); err != nil {
		t.Fatalf("decoding events response %s: %v", body, err)
	}
	return response.Events
}

func normalRequireEvent(t *testing.T, events []testkit.Event, typ string, match func(testkit.Event) bool) testkit.Event {
	t.Helper()
	testkit.RequireEvent(t, events, typ, match)
	for _, event := range events {
		if event.Type == typ && (match == nil || match(event)) {
			return event
		}
	}
	t.Fatalf("event %q not found after RequireEvent", typ)
	return testkit.Event{}
}

func normalFieldString(t *testing.T, event testkit.Event, key string) string {
	t.Helper()
	value, ok := event.Fields[key]
	if !ok {
		t.Fatalf("event %s missing field %q: %+v", event.Type, key, event.Fields)
	}
	text, ok := value.(string)
	if !ok {
		t.Fatalf("event %s field %q = %#v, want string", event.Type, key, value)
	}
	return text
}

func normalFieldNumber(t *testing.T, event testkit.Event, key string) float64 {
	t.Helper()
	value, ok := event.Fields[key]
	if !ok {
		t.Fatalf("event %s missing field %q: %+v", event.Type, key, event.Fields)
	}
	number, ok := value.(float64)
	if !ok {
		t.Fatalf("event %s field %q = %#v, want number", event.Type, key, value)
	}
	return number
}

func normalHasRequest(h *testkit.Harness, method, path string) int {
	count := 0
	for _, request := range h.GitHub().Requests() {
		if request.Method == method && request.Path == path {
			count++
		}
	}
	return count
}

func normalPullCreateCount(h *testkit.Harness) int {
	count := 0
	for _, request := range h.GitHub().Requests() {
		if request.Method == http.MethodPost && request.Path == "/repos/"+normalOwnerRepo+"/pulls" {
			count++
		}
	}
	return count
}

func normalPullCloseRequested(h *testkit.Harness, number int) bool {
	path := fmt.Sprintf("/repos/%s/pulls/%d", normalOwnerRepo, number)
	for _, request := range h.GitHub().Requests() {
		if request.Method != http.MethodPatch || request.Path != path {
			continue
		}
		var payload struct {
			State string `json:"state"`
		}
		if err := json.Unmarshal(request.Body, &payload); err != nil {
			continue
		}
		if payload.State == "closed" {
			return true
		}
	}
	return false
}

func normalFakePulls(t *testing.T, h *testkit.Harness) map[int]string {
	t.Helper()
	body := normalMustRequest(t, http.MethodGet, h.GitHub().URL()+"/repos/"+normalOwnerRepo+"/pulls?state=all", nil)
	var pulls []struct {
		Number int    `json:"number"`
		State  string `json:"state"`
	}
	if err := json.Unmarshal(body, &pulls); err != nil {
		t.Fatalf("decoding fake pulls %s: %v", body, err)
	}
	states := make(map[int]string, len(pulls))
	for _, pull := range pulls {
		states[pull.Number] = pull.State
	}
	return states
}

func normalPushedProgress(t *testing.T, ctx context.Context, stream *testmcp.PushStream, token string) (testmcp.Progress, map[string]any, error) {
	progress, err := stream.Recv(ctx)
	if err != nil {
		return progress, nil, err
	}
	if fmt.Sprint(progress.Token) != token {
		return progress, nil, fmt.Errorf("progress token = %#v, want %q", progress.Token, token)
	}
	var object map[string]any
	if err := json.Unmarshal([]byte(progress.Message), &object); err != nil {
		return progress, nil, fmt.Errorf("decoding progress message %q: %w", progress.Message, err)
	}
	return progress, object, nil
}

func normalWaitPushedEvent(t *testing.T, ctx context.Context, stream *testmcp.PushStream, token, wantType string) testkit.Event {
	t.Helper()
	for {
		progress, object, err := normalPushedProgress(t, ctx, stream, token)
		if err != nil {
			t.Fatalf("waiting for pushed event %q: %v", wantType, err)
		}
		typ, _ := object["type"].(string)
		if typ != wantType {
			continue
		}
		var event testkit.Event
		if err := json.Unmarshal([]byte(progress.Message), &event); err != nil {
			t.Fatalf("decoding pushed event %q: %v", progress.Message, err)
		}
		return event
	}
}

// TestNormalJourney covers sequential submission, ordered landing, check requests and the landing journey.
func TestNormalJourney(t *testing.T) {
	t.Run("sequential submission and landing", func(t *testing.T) {
		h := normalStart(t)
		base := h.Repo().Head("main")
		initial := normalStatusNow(t, h)
		if initial.TargetHead != base || initial.NextBase != base || len(initial.Segments) != 0 {
			t.Fatalf("initial status = %+v, want empty queue at %s", initial, base)
		}

		worktree := h.Repo().Worktree("normal-session")
		branch1 := "train/main/normal-one"
		head1 := worktree.Commit(branch1, map[string]string{"normal/one.txt": "one\n"})
		worktree.Push(branch1)
		submitted1 := normalSubmit(t, h, branch1, head1, base, "issue-101", "engineer/session-a")
		if submitted1.SegmentID <= 0 || submitted1.State != "accepted" || submitted1.Position != 1 {
			t.Fatalf("first submit = %+v, want accepted at position 1", submitted1)
		}
		if len(submitted1.VoidedSegments) != 0 || submitted1.Cursor <= 0 {
			t.Fatalf("first submit voided/cursor = %+v", submitted1)
		}

		afterFirst := normalStatusNow(t, h)
		if afterFirst.NextBase != head1 {
			t.Fatalf("next_base after first submit = %s, want %s", afterFirst.NextBase, head1)
		}
		if len(afterFirst.Segments) != 1 || afterFirst.Segments[0].SegmentID != submitted1.SegmentID {
			t.Fatalf("segments after first submit = %+v, want [%d]", afterFirst.Segments, submitted1.SegmentID)
		}
		if afterFirst.Segments[0].Tag != "issue-101" || afterFirst.Segments[0].RequestedBy != "engineer/session-a" {
			t.Fatalf("first segment association = %+v, want issue-101 by session-a", afterFirst.Segments[0])
		}

		branch2 := "train/main/normal-two"
		head2 := worktree.Commit(branch2, map[string]string{"normal/two.txt": "two\n"})
		worktree.Push(branch2)
		submitted2 := normalSubmit(t, h, branch2, head2, head1, "issue-102", "engineer/session-b")
		if submitted2.SegmentID <= submitted1.SegmentID || submitted2.State != "accepted" || submitted2.Position != 2 {
			t.Fatalf("second submit = %+v, want accepted at position 2 after %d", submitted2, submitted1.SegmentID)
		}
		if len(submitted2.VoidedSegments) != 0 {
			t.Fatalf("second submit voided_segments = %v, want empty", submitted2.VoidedSegments)
		}

		queued := normalStatusNow(t, h)
		wantOrder := []int64{submitted1.SegmentID, submitted2.SegmentID}
		gotOrder := make([]int64, len(queued.Segments))
		for i, segment := range queued.Segments {
			gotOrder[i] = segment.SegmentID
		}
		if !slices.Equal(gotOrder, wantOrder) {
			t.Fatalf("snapshot segment order = %v, want acceptance order %v", gotOrder, wantOrder)
		}
		if queued.Segments[1].Tag != "issue-102" || queued.Segments[1].RequestedBy != "engineer/session-b" {
			t.Fatalf("second segment association = %+v, want issue-102 by session-b", queued.Segments[1])
		}

		seg1 := normalWaitChecking(t, h, submitted1.SegmentID)
		seg2 := normalWaitChecking(t, h, submitted2.SegmentID)
		pr1, pr2 := *seg1.CheckPR, *seg2.CheckPR
		if pr1 == pr2 {
			t.Fatalf("check requests share pr number %d", pr1)
		}
		if creates := normalPullCreateCount(h); creates != 2 {
			t.Fatalf("check request creates = %d, want 2", creates)
		}

		h.GitHub().SetChecks(head1,
			testkit.CheckRun{ID: 9201, Name: "unit", AppID: 1, Status: "completed", Conclusion: "success", CheckSuiteID: 9301},
			testkit.CheckRun{ID: 9202, Name: "lint", AppID: 1, Status: "in_progress", CheckSuiteID: 9302},
		)
		h.GitHub().SetChecks(head2,
			testkit.CheckRun{ID: 9211, Name: "unit", AppID: 1, Status: "completed", Conclusion: "success", CheckSuiteID: 9311},
			testkit.CheckRun{ID: 9212, Name: "lint", AppID: 1, Status: "completed", Conclusion: "success", CheckSuiteID: 9312},
		)
		normalSync(t, h)

		waiting := normalSegmentNow(t, h, submitted1.SegmentID)
		if waiting.State != "checking" || waiting.BlockedBy != "waiting_for_check" {
			t.Fatalf("segment 1 with incomplete required checks = %+v, want checking/waiting_for_check", waiting)
		}
		second := normalSegmentNow(t, h, submitted2.SegmentID)
		if second.State != "passed" || second.BlockedBy != "predecessor_not_landed" {
			t.Fatalf("segment 2 = %+v, want passed blocked by predecessor", second)
		}
		if remote, ok := h.Repo().RemoteHead("main"); !ok || remote != base {
			t.Fatalf("remote main before segment 1 passes = %s (ok=%t), want %s", remote, ok, base)
		}

		h.GitHub().SetChecks(head1,
			testkit.CheckRun{ID: 9203, Name: "unit", AppID: 1, Status: "completed", Conclusion: "success", CheckSuiteID: 9301},
			testkit.CheckRun{ID: 9204, Name: "lint", AppID: 1, Status: "completed", Conclusion: "success", CheckSuiteID: 9302},
		)
		normalSync(t, h)
		testkit.RequireSegmentState(t, h, int(submitted1.SegmentID), "landed")
		testkit.RequireSegmentState(t, h, int(submitted2.SegmentID), "landed")

		final := normalStatusNow(t, h)
		if final.TargetHead != head2 || final.NextBase != head2 || len(final.Segments) != 0 {
			t.Fatalf("final status = %+v, want target/next_base %s with no open segments", final, head2)
		}
		if remote, ok := h.Repo().RemoteHead("main"); !ok || remote != head2 {
			t.Fatalf("remote main after landing = %s (ok=%t), want %s", remote, ok, head2)
		}

		events := normalSegmentEvents(t, h)
		accepted1 := normalRequireEvent(t, events, "segment_accepted", func(event testkit.Event) bool {
			return event.SegmentID != nil && *event.SegmentID == submitted1.SegmentID
		})
		if normalFieldString(t, accepted1, "branch") != branch1 ||
			normalFieldString(t, accepted1, "base") != base ||
			normalFieldString(t, accepted1, "head") != head1 ||
			normalFieldString(t, accepted1, "tag") != "issue-101" ||
			normalFieldString(t, accepted1, "requested_by") != "engineer/session-a" {
			t.Fatalf("segment 1 accepted event = %+v", accepted1.Fields)
		}
		accepted2 := normalRequireEvent(t, events, "segment_accepted", func(event testkit.Event) bool {
			return event.SegmentID != nil && *event.SegmentID == submitted2.SegmentID
		})
		if normalFieldString(t, accepted2, "base") != head1 ||
			normalFieldString(t, accepted2, "head") != head2 ||
			normalFieldString(t, accepted2, "tag") != "issue-102" ||
			normalFieldString(t, accepted2, "requested_by") != "engineer/session-b" {
			t.Fatalf("segment 2 accepted event = %+v", accepted2.Fields)
		}

		var landedEvents []testkit.Event
		for _, event := range events {
			if event.Type == "segment_landed" {
				landedEvents = append(landedEvents, event)
			}
		}
		if len(landedEvents) != 2 {
			t.Fatalf("segment_landed events = %d, want 2: %+v", len(landedEvents), landedEvents)
		}
		if landedEvents[0].SegmentID == nil || *landedEvents[0].SegmentID != submitted1.SegmentID ||
			normalFieldString(t, landedEvents[0], "base") != base ||
			normalFieldString(t, landedEvents[0], "head") != head1 {
			t.Fatalf("first landed event = %+v, want segment 1 %s..%s", landedEvents[0].Fields, base, head1)
		}
		if landedEvents[1].SegmentID == nil || *landedEvents[1].SegmentID != submitted2.SegmentID ||
			normalFieldString(t, landedEvents[1], "base") != head1 ||
			normalFieldString(t, landedEvents[1], "head") != head2 {
			t.Fatalf("second landed event = %+v, want segment 2 %s..%s", landedEvents[1].Fields, head1, head2)
		}

		for _, item := range []struct {
			branch string
			pr     int
		}{{branch1, pr1}, {branch2, pr2}} {
			if !normalPullCloseRequested(h, item.pr) {
				t.Fatalf("check request %d for %s was not closed through fake GitHub", item.pr, item.branch)
			}
			path := "/repos/" + normalOwnerRepo + "/git/refs/heads/" + item.branch
			if count := normalHasRequest(h, http.MethodDelete, path); count != 1 {
				t.Fatalf("branch delete requests for %s = %d, want 1", item.branch, count)
			}
			if sha, ok := h.Repo().RemoteHead(item.branch); ok {
				t.Fatalf("remote branch %s still exists at %s after landing", item.branch, sha)
			}
		}
		for number, state := range normalFakePulls(t, h) {
			if state != "closed" {
				t.Fatalf("fake pull %d state = %q, want closed", number, state)
			}
		}
	})

	t.Run("journey land a change", func(t *testing.T) {
		h := normalStart(t)
		base := h.Repo().Head("main")
		ctx, cancel := context.WithTimeout(context.Background(), normalTestTimeout)
		defer cancel()

		session, err := h.MCP().Connect(ctx, testmcp.ConnectOptions{})
		if err != nil {
			t.Fatalf("connecting MCP session: %v", err)
		}
		defer func() { _ = session.Close() }()
		stream, err := session.CallPush(ctx, "train.watch", map[string]any{"target": "main"}, testmcp.CallOptions{ProgressToken: "normal-journey"})
		if err != nil {
			t.Fatalf("starting train.watch: %v", err)
		}
		defer func() { _ = stream.Close() }()
		progress, ready, err := normalPushedProgress(t, ctx, stream, "normal-journey")
		if err != nil {
			t.Fatalf("reading watch ready: %v", err)
		}
		if typ, _ := ready["type"].(string); typ != "ready" {
			t.Fatalf("first pushed message = %s, want ready", progress.Message)
		}
		if ready["target"] != "main" {
			t.Fatalf("ready target = %v, want main", ready["target"])
		}

		status := normalStatusNow(t, h)
		if status.TargetHead != base || status.NextBase != base || len(status.Segments) != 0 {
			t.Fatalf("step 1 status = %+v, want target and next_base %s", status, base)
		}
		if cursor, ok := ready["cursor"].(float64); !ok || int64(cursor) != status.Cursor {
			t.Fatalf("ready cursor = %v, want status cursor %d", ready["cursor"], status.Cursor)
		}

		worktree := h.Repo().Worktree("journey-session")
		branch := "train/main/journey"
		head := worktree.Commit(branch, map[string]string{"src/feature.txt": "feature\n"})
		worktree.Push(branch)
		submitted := normalSubmit(t, h, branch, head, status.NextBase, "issue-61", "engineer/session-a")
		if submitted.SegmentID <= 0 || submitted.State != "accepted" || submitted.Position != 1 {
			t.Fatalf("step 3 submit = %+v, want accepted at position 1", submitted)
		}
		if len(submitted.VoidedSegments) != 0 {
			t.Fatalf("submit voided_segments = %v, want empty", submitted.VoidedSegments)
		}

		checking := normalWaitChecking(t, h, submitted.SegmentID)
		if checking.CheckPR == nil {
			t.Fatalf("segment %d has no check request", submitted.SegmentID)
		}
		pr := *checking.CheckPR
		runURL := "https://example.test/runs/9401"
		jobURL := "https://example.test/jobs/9501"
		h.GitHub().SetChecks(head,
			testkit.CheckRun{ID: 9201, Name: "unit", AppID: 1, Status: "in_progress", CheckSuiteID: 9301, HeadSHA: head},
			testkit.CheckRun{ID: 9211, Name: "lint", AppID: 1, Status: "completed", Conclusion: "success", CheckSuiteID: 9302, HeadSHA: head},
		)
		h.GitHub().SetWorkflowRuns(testkit.WorkflowRun{
			ID: 9401, Name: "ci", Event: "pull_request", Status: "in_progress", HeadSHA: head,
			CheckSuiteID: 9301, RunAttempt: 1, URL: runURL, PullRequests: []int{pr},
		})
		h.GitHub().SetJobs(9401, testkit.Job{
			ID: 9501, RunID: 9401, Name: "unit", Status: "in_progress", Labels: []string{"ubuntu-latest"}, URL: jobURL,
		})
		normalSync(t, h)

		started := normalWaitPushedEvent(t, ctx, stream, "normal-journey", "run_started")
		if started.SegmentID == nil || *started.SegmentID != submitted.SegmentID ||
			normalFieldNumber(t, started, "run_id") != 9401 ||
			normalFieldString(t, started, "trigger") != "initial" ||
			normalFieldString(t, started, "run_url") != runURL {
			t.Fatalf("step 5 run_started push = %+v", started.Fields)
		}

		h.GitHub().SetChecks(head,
			testkit.CheckRun{ID: 9202, Name: "unit", AppID: 1, Status: "completed", Conclusion: "failure", CheckSuiteID: 9301, HeadSHA: head, DetailsURL: "https://example.test/checks/9202"},
			testkit.CheckRun{ID: 9212, Name: "lint", AppID: 1, Status: "completed", Conclusion: "success", CheckSuiteID: 9302, HeadSHA: head},
		)
		h.GitHub().SetWorkflowRuns(testkit.WorkflowRun{
			ID: 9401, Name: "ci", Event: "pull_request", Status: "completed", Conclusion: "failure", HeadSHA: head,
			CheckSuiteID: 9301, RunAttempt: 1, URL: runURL, PullRequests: []int{pr},
		})
		h.GitHub().SetJobs(9401, testkit.Job{
			ID: 9501, RunID: 9401, Name: "unit", Status: "completed", Conclusion: "failure",
			Labels: []string{"ubuntu-latest"}, URL: jobURL,
		})
		h.GitHub().SetJobLog(9501, "=== RUN   TestJourneyFailure\n--- FAIL: TestJourneyFailure (0.01s)\n")
		normalSync(t, h)

		failed := normalWaitSegment(t, h, submitted.SegmentID, func(segment normalSegment) bool {
			return segment.State == "failed"
		})
		if failed.Failure == nil {
			t.Fatalf("failed segment %d has no failure evidence", submitted.SegmentID)
		}
		if failed.BlockedBy != "failure_pending" {
			t.Fatalf("failed segment blocked_by = %q, want failure_pending", failed.BlockedBy)
		}
		if len(failed.Failure.Checks) != 1 {
			t.Fatalf("failure checks = %+v, want one", failed.Failure.Checks)
		}
		check := failed.Failure.Checks[0]
		if check.Check != "unit" || check.AppID != 1 || check.Source != "check_run" ||
			check.RunID == nil || *check.RunID != 9401 ||
			check.Job == nil || *check.Job != "unit" ||
			check.Conclusion == nil || *check.Conclusion != "failure" ||
			check.LogURL == nil || *check.LogURL != jobURL ||
			!slices.Equal(check.Tests, []string{"TestJourneyFailure"}) {
			t.Fatalf("step 6 failure check = %+v", check)
		}
		if !slices.Equal(failed.Failure.DiffFiles, []string{"src/feature.txt"}) ||
			failed.Failure.DiffFileCount != 1 || failed.Failure.Attempts != 1 {
			t.Fatalf("step 6 failure diff/attempts = %+v", failed.Failure)
		}
		if count := normalHasRequest(h, http.MethodGet, "/repos/"+normalOwnerRepo+"/actions/jobs/9501/logs"); count == 0 {
			t.Fatalf("service did not read failed job log 9501")
		}
		_ = normalWaitPushedEvent(t, ctx, stream, "normal-journey", "segment_failed")

		retryBody := normalMustRequest(t, http.MethodPost,
			fmt.Sprintf("%s/api/v1/trains/segments/%d/retry", h.BaseURL(), submitted.SegmentID),
			map[string]any{"requested_by": "engineer/session-a"})
		var retried normalRetryResponse
		if err := json.Unmarshal(retryBody, &retried); err != nil {
			t.Fatalf("decoding retry response %s: %v", retryBody, err)
		}
		if retried.State != "checking" || retried.Cursor <= 0 {
			t.Fatalf("step 7 retry response = %+v, want checking", retried)
		}
		h.WaitIdle()
		if count := normalHasRequest(h, http.MethodPost, "/repos/"+normalOwnerRepo+"/actions/runs/9401/rerun-failed-jobs"); count != 1 {
			t.Fatalf("rerun-failed-jobs requests = %d, want 1", count)
		}

		h.GitHub().SetChecks(head,
			testkit.CheckRun{ID: 9203, Name: "unit", AppID: 1, Status: "completed", Conclusion: "success", CheckSuiteID: 9301, HeadSHA: head},
			testkit.CheckRun{ID: 9213, Name: "lint", AppID: 1, Status: "completed", Conclusion: "success", CheckSuiteID: 9302, HeadSHA: head},
		)
		h.GitHub().SetWorkflowRuns(testkit.WorkflowRun{
			ID: 9401, Name: "ci", Event: "pull_request", Status: "completed", Conclusion: "success", HeadSHA: head,
			CheckSuiteID: 9301, RunAttempt: 2, URL: runURL, PullRequests: []int{pr},
		})
		h.GitHub().SetJobs(9401, testkit.Job{
			ID: 9501, RunID: 9401, Name: "unit", Status: "completed", Conclusion: "success",
			Labels: []string{"ubuntu-latest"}, URL: jobURL,
		})
		normalSync(t, h)
		testkit.RequireSegmentState(t, h, int(submitted.SegmentID), "landed")

		landed := normalWaitPushedEvent(t, ctx, stream, "normal-journey", "segment_landed")
		if landed.SegmentID == nil || *landed.SegmentID != submitted.SegmentID ||
			normalFieldString(t, landed, "base") != base ||
			normalFieldString(t, landed, "head") != head {
			t.Fatalf("step 9 pushed landing = %+v, want %s..%s", landed.Fields, base, head)
		}

		reportBody := normalMustRequest(t, http.MethodGet, h.BaseURL()+"/api/v1/trains/main/report", nil)
		var report normalReportResponse
		if err := json.Unmarshal(reportBody, &report); err != nil {
			t.Fatalf("decoding report %s: %v", reportBody, err)
		}
		foundRange := false
		for _, entry := range report.Landed {
			if entry.SegmentID == submitted.SegmentID {
				if entry.Base != base || entry.Head != head {
					t.Fatalf("report landed range = %s..%s, want %s..%s", entry.Base, entry.Head, base, head)
				}
				foundRange = true
			}
		}
		if !foundRange {
			t.Fatalf("report landed %+v missing segment %d", report.Landed, submitted.SegmentID)
		}

		final := normalStatusNow(t, h)
		if final.TargetHead != head || final.NextBase != head || len(final.Segments) != 0 {
			t.Fatalf("step 8/9 status = %+v, want target/next_base %s and empty queue", final, head)
		}
		if remote, ok := h.Repo().RemoteHead("main"); !ok || remote != head {
			t.Fatalf("remote main = %s (ok=%t), want %s", remote, ok, head)
		}
		if !normalPullCloseRequested(h, pr) {
			t.Fatalf("check request %d was not closed", pr)
		}
		if count := normalHasRequest(h, http.MethodDelete, "/repos/"+normalOwnerRepo+"/git/refs/heads/"+branch); count != 1 {
			t.Fatalf("branch delete requests = %d, want 1", count)
		}
		if sha, ok := h.Repo().RemoteHead(branch); ok {
			t.Fatalf("remote branch %s still exists at %s after landing", branch, sha)
		}
		if state := normalFakePulls(t, h)[pr]; state != "closed" {
			t.Fatalf("fake pull %d state = %q, want closed", pr, state)
		}
		if err := stream.Close(); err != nil {
			t.Fatalf("closing watch stream: %v", err)
		}
	})
}
