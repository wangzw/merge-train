package l3

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"slices"
	"testing"
	"time"

	"github.com/wangzw/merge-train/internal/testkit"
	"github.com/wangzw/merge-train/internal/train"
)

type urgentAPI struct {
	t      *testing.T
	base   string
	client *http.Client
}

type urgentEventsPage struct {
	Events     []testkit.Event `json:"events"`
	NextCursor int64           `json:"next_cursor"`
	HasMore    bool            `json:"has_more"`
}

type urgentMainPatch struct {
	SHA    string
	Force  bool
	Status int
}

func newUrgentAPI(t *testing.T, h *testkit.Harness) *urgentAPI {
	t.Helper()
	return &urgentAPI{
		t:      t,
		base:   h.BaseURL(),
		client: &http.Client{Timeout: testkit.HangTimeout, Transport: &http.Transport{Proxy: nil}},
	}
}

func (a *urgentAPI) do(method, path string, payload any) (int, []byte) {
	a.t.Helper()
	var body io.Reader
	if payload != nil {
		data, err := json.Marshal(payload)
		if err != nil {
			a.t.Fatalf("encoding %s %s payload: %v", method, path, err)
		}
		body = bytes.NewReader(data)
	}
	request, err := http.NewRequest(method, a.base+path, body)
	if err != nil {
		a.t.Fatalf("building %s %s: %v", method, path, err)
	}
	if payload != nil {
		request.Header.Set("Content-Type", "application/json")
	}
	response, err := a.client.Do(request)
	if err != nil {
		a.t.Fatalf("%s %s: %v", method, path, err)
	}
	defer func() { _ = response.Body.Close() }()
	data, err := io.ReadAll(response.Body)
	if err != nil {
		a.t.Fatalf("reading %s %s response: %v", method, path, err)
	}
	return response.StatusCode, data
}

func (a *urgentAPI) syncTarget(target string) {
	a.t.Helper()
	status, body := a.do(http.MethodPost, "/api/v1/trains/"+target+"/sync", nil)
	if status != http.StatusOK {
		a.t.Fatalf("sync %s status = %d body=%s, want 200", target, status, body)
	}
}

func (a *urgentAPI) submit(req train.SubmitRequest) (int, []byte) {
	a.t.Helper()
	return a.do(http.MethodPost, "/api/v1/trains/submit", req)
}

func (a *urgentAPI) status(target string) train.StatusResponse {
	a.t.Helper()
	status, body := a.do(http.MethodGet, "/api/v1/trains/"+target+"/status", nil)
	if status != http.StatusOK {
		a.t.Fatalf("status %s = %d body=%s, want 200", target, status, body)
	}
	var snapshot train.StatusResponse
	if err := json.Unmarshal(body, &snapshot); err != nil {
		a.t.Fatalf("decoding status %s: %v body=%s", target, err, body)
	}
	return snapshot
}

func (a *urgentAPI) eventsSince(target string, cursor int64) ([]testkit.Event, int64, bool) {
	a.t.Helper()
	path := fmt.Sprintf("/api/v1/trains/%s/events?since=%d&limit=1000", target, cursor)
	status, body := a.do(http.MethodGet, path, nil)
	if status != http.StatusOK {
		a.t.Fatalf("events since %d status = %d body=%s, want 200", cursor, status, body)
	}
	var page urgentEventsPage
	if err := json.Unmarshal(body, &page); err != nil {
		a.t.Fatalf("decoding events page %q: %v", body, err)
	}
	return page.Events, page.NextCursor, page.HasMore
}

func urgentWaitActions(t *testing.T, h *testkit.Harness) {
	t.Helper()
	testkit.Eventually(t, testkit.HangTimeout, func() bool {
		var pending int
		if err := h.ReadOnlyDB().QueryRow("SELECT COUNT(*) FROM actions WHERE status = 'pending'").Scan(&pending); err != nil {
			return false
		}
		return pending == 0
	})
	var failed int
	if err := h.ReadOnlyDB().QueryRow("SELECT COUNT(*) FROM actions WHERE status = 'failed'").Scan(&failed); err != nil {
		t.Fatalf("counting failed actions: %v", err)
	}
	if failed != 0 {
		t.Fatalf("failed actions = %d, want 0", failed)
	}
}

func urgentSegment(t *testing.T, snapshot train.StatusResponse, id int64) train.SegmentStatus {
	t.Helper()
	for _, segment := range snapshot.Segments {
		if segment.SegmentID == id {
			return segment
		}
	}
	t.Fatalf("segment %d not present in open segments %+v", id, snapshot.Segments)
	return train.SegmentStatus{}
}

func urgentProblem(t *testing.T, status int, body []byte, wantStatus int, wantType string) map[string]any {
	t.Helper()
	if status != wantStatus {
		t.Fatalf("problem status = %d body=%s, want %d", status, body, wantStatus)
	}
	var doc map[string]any
	if err := json.Unmarshal(body, &doc); err != nil {
		t.Fatalf("decoding problem body %q: %v", body, err)
	}
	if doc["type"] != wantType {
		t.Fatalf("problem type = %v, want %s; body=%s", doc["type"], wantType, body)
	}
	return doc
}

func urgentStringField(t *testing.T, fields map[string]any, key string) string {
	t.Helper()
	value, ok := fields[key]
	if !ok {
		t.Fatalf("field %q missing in %v", key, fields)
	}
	text, ok := value.(string)
	if !ok {
		t.Fatalf("field %q = %#v, want string", key, value)
	}
	return text
}

func urgentInt64Value(t *testing.T, value any, what string) int64 {
	t.Helper()
	switch number := value.(type) {
	case float64:
		return int64(number)
	case int64:
		return number
	case int:
		return int64(number)
	case json.Number:
		parsed, err := number.Int64()
		if err != nil {
			t.Fatalf("%s = %q, want integer", what, number)
		}
		return parsed
	default:
		t.Fatalf("%s = %#v, want integer", what, value)
		return 0
	}
}

func urgentInt64ListField(t *testing.T, fields map[string]any, key string) []int64 {
	t.Helper()
	value, ok := fields[key]
	if !ok {
		t.Fatalf("field %q missing in %v", key, fields)
	}
	items, ok := value.([]any)
	if !ok {
		t.Fatalf("field %q = %#v, want array", key, value)
	}
	out := make([]int64, len(items))
	for i, item := range items {
		out[i] = urgentInt64Value(t, item, fmt.Sprintf("%s[%d]", key, i))
	}
	return out
}

func urgentStringListField(t *testing.T, fields map[string]any, key string) []string {
	t.Helper()
	value, ok := fields[key]
	if !ok {
		t.Fatalf("field %q missing in %v", key, fields)
	}
	items, ok := value.([]any)
	if !ok {
		t.Fatalf("field %q = %#v, want array", key, value)
	}
	out := make([]string, len(items))
	for i, item := range items {
		text, ok := item.(string)
		if !ok {
			t.Fatalf("%s[%d] = %#v, want string", key, i, item)
		}
		out[i] = text
	}
	return out
}

func urgentEventsOfType(events []testkit.Event, typ string) []testkit.Event {
	out := make([]testkit.Event, 0)
	for _, event := range events {
		if event.Type == typ {
			out = append(out, event)
		}
	}
	return out
}

func urgentMainPatches(t *testing.T, requests []testkit.Request) []urgentMainPatch {
	t.Helper()
	out := make([]urgentMainPatch, 0)
	for _, request := range requests {
		if request.Method != http.MethodPatch || request.Path != "/repos/example/project/git/refs/heads/main" {
			continue
		}
		var body struct {
			SHA   string `json:"sha"`
			Force bool   `json:"force"`
		}
		if err := json.Unmarshal(request.Body, &body); err != nil {
			t.Fatalf("decoding landing PATCH body %q: %v", request.Body, err)
		}
		out = append(out, urgentMainPatch{SHA: body.SHA, Force: body.Force, Status: request.Status})
	}
	return out
}

func urgentPullHeads(t *testing.T, requests []testkit.Request) []string {
	t.Helper()
	out := make([]string, 0)
	for _, request := range requests {
		if request.Method != http.MethodPost || request.Path != "/repos/example/project/pulls" {
			continue
		}
		var body struct {
			Head string `json:"head"`
		}
		if err := json.Unmarshal(request.Body, &body); err != nil {
			t.Fatalf("decoding pull request body %q: %v", request.Body, err)
		}
		out = append(out, body.Head)
	}
	return out
}

func urgentCount(values []string, want string) int {
	count := 0
	for _, value := range values {
		if value == want {
			count++
		}
	}
	return count
}

func urgentFakePullStates(t *testing.T, h *testkit.Harness) map[int]string {
	t.Helper()
	transport := &http.Transport{Proxy: nil}
	client := &http.Client{Timeout: testkit.HangTimeout, Transport: transport}
	defer transport.CloseIdleConnections()
	response, err := client.Get(h.GitHub().URL() + "/repos/example/project/pulls?state=all")
	if err != nil {
		t.Fatalf("listing fake pulls: %v", err)
	}
	defer func() { _ = response.Body.Close() }()
	data, err := io.ReadAll(response.Body)
	if err != nil {
		t.Fatalf("reading fake pulls: %v", err)
	}
	if response.StatusCode != http.StatusOK {
		t.Fatalf("listing fake pulls = %d body=%s, want 200", response.StatusCode, data)
	}
	var pulls []struct {
		Number int    `json:"number"`
		State  string `json:"state"`
	}
	if err := json.Unmarshal(data, &pulls); err != nil {
		t.Fatalf("decoding fake pulls %s: %v", data, err)
	}
	states := make(map[int]string, len(pulls))
	for _, pull := range pulls {
		states[pull.Number] = pull.State
	}
	return states
}

func urgentPullCloseRequests(h *testkit.Harness, number int) int {
	path := fmt.Sprintf("/repos/example/project/pulls/%d", number)
	count := 0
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
			count++
		}
	}
	return count
}

func urgentCancelRunRequests(h *testkit.Harness, runID int64) int {
	path := fmt.Sprintf("/repos/example/project/actions/runs/%d/cancel", runID)
	count := 0
	for _, request := range h.GitHub().Requests() {
		if request.Method == http.MethodPost && request.Path == path {
			count++
		}
	}
	return count
}

func urgentFakeRunStatus(t *testing.T, h *testkit.Harness, runID int64) (string, string) {
	t.Helper()
	transport := &http.Transport{Proxy: nil}
	client := &http.Client{Timeout: testkit.HangTimeout, Transport: transport}
	defer transport.CloseIdleConnections()
	response, err := client.Get(fmt.Sprintf("%s/repos/example/project/actions/runs/%d", h.GitHub().URL(), runID))
	if err != nil {
		t.Fatalf("reading fake run %d: %v", runID, err)
	}
	defer func() { _ = response.Body.Close() }()
	data, err := io.ReadAll(response.Body)
	if err != nil {
		t.Fatalf("reading fake run %d body: %v", runID, err)
	}
	if response.StatusCode != http.StatusOK {
		t.Fatalf("fake run %d = %d body=%s, want 200", runID, response.StatusCode, data)
	}
	var run struct {
		Status     string `json:"status"`
		Conclusion string `json:"conclusion"`
	}
	if err := json.Unmarshal(data, &run); err != nil {
		t.Fatalf("decoding fake run %d %s: %v", runID, data, err)
	}
	return run.Status, run.Conclusion
}

func urgentActionStatusCounts(t *testing.T, h *testkit.Harness) map[string]int {
	t.Helper()
	rows, err := h.ReadOnlyDB().Query("SELECT kind, status FROM actions ORDER BY id")
	if err != nil {
		t.Fatalf("querying actions: %v", err)
	}
	defer func() { _ = rows.Close() }()
	counts := make(map[string]int)
	for rows.Next() {
		var kind, status string
		if err := rows.Scan(&kind, &status); err != nil {
			t.Fatalf("scanning action: %v", err)
		}
		counts[kind+":"+status]++
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("iterating actions: %v", err)
	}
	return counts
}

// TestUrgentInsertionAndBreakageLifecycle checks breakage opening, normal pause, urgent insert voiding and ordering, repair landing and breakage closure.
func TestUrgentInsertionAndBreakageLifecycle(t *testing.T) {
	h := testkit.NewHarness(t,
		testkit.WithTier(testkit.TierL3),
		testkit.WithRepoFixture("linear"),
		testkit.WithTimeout(testkit.HangTimeout),
		testkit.WithConfigOverride("train.poll-interval", time.Hour),
		testkit.WithConfigOverride("train.max-concurrent-jobs", 2),
	)
	h.GitHub().SetProtection("main", testkit.RequiredCheck{Context: "unit"})
	h.Start()
	api := newUrgentAPI(t, h)
	base, ok := h.Repo().RemoteHead("main")
	if !ok {
		t.Fatal("remote main branch is missing")
	}
	api.syncTarget("main")
	baseline := api.status("main")
	if baseline.TargetHead != base || baseline.NextBase != base || baseline.Broken != nil || len(baseline.Segments) != 0 {
		t.Fatalf("baseline status = %+v, want healthy %s with empty queue", baseline, base)
	}

	chain := h.Repo().Worktree("urgent-chain")
	branch1 := "train/main/urgent-s1"
	branch2 := "train/main/urgent-s2"
	branch3 := "train/main/urgent-s3"
	branch4 := "train/main/urgent-s4"
	branch5 := "train/main/urgent-s5"
	head1 := chain.Commit(branch1, map[string]string{"urgent/s1.txt": "s1\n"})
	chain.Push(branch1)
	head2 := chain.Commit(branch2, map[string]string{"urgent/s2.txt": "s2\n"})
	chain.Push(branch2)
	head3 := chain.Commit(branch3, map[string]string{"urgent/s3.txt": "s3\n"})
	chain.Push(branch3)
	head4 := chain.Commit(branch4, map[string]string{"urgent/s4.txt": "s4\n"})
	chain.Push(branch4)
	head5 := chain.Commit(branch5, map[string]string{"urgent/s5.txt": "s5\n"})
	chain.Push(branch5)

	fake := h.GitHub()
	fake.SetChecks(head2, testkit.CheckRun{ID: 9002, Name: "unit", Status: "in_progress"})
	fake.SetChecks(head3, testkit.CheckRun{ID: 9003, Name: "unit", Status: "in_progress"})

	status, body := api.submit(train.SubmitRequest{
		Target:      "main",
		Branch:      branch1,
		Head:        head1,
		Base:        base,
		Tag:         "urgent-s1",
		RequestedBy: "engineer/session-a",
	})
	if status != http.StatusOK {
		t.Fatalf("submit s1 status = %d body=%s, want 200", status, body)
	}
	var first train.SubmitResponse
	if err := json.Unmarshal(body, &first); err != nil {
		t.Fatalf("decoding s1 submit: %v body=%s", err, body)
	}
	if first.SegmentID != 1 || first.State != "accepted" || first.Position != 1 || len(first.VoidedSegments) != 0 {
		t.Fatalf("s1 submit response = %+v, want accepted first segment", first)
	}
	api.syncTarget("main")
	urgentWaitActions(t, h)
	snapshot := api.status("main")
	seg1 := urgentSegment(t, snapshot, 1)
	if seg1.State != "checking" || seg1.CheckPR == nil || snapshot.Broken != nil {
		t.Fatalf("s1 after first tick = %+v broken=%+v, want checking with check request", seg1, snapshot.Broken)
	}
	fake.SetChecks(head1, testkit.CheckRun{ID: 9001, Name: "unit", Status: "completed", Conclusion: "failure"})
	api.syncTarget("main")
	urgentWaitActions(t, h)
	snapshot = api.status("main")
	seg1 = urgentSegment(t, snapshot, 1)
	if seg1.State != "failed" || snapshot.Broken != nil {
		t.Fatalf("s1 after failure tick = %+v broken=%+v, want failed and healthy target", seg1, snapshot.Broken)
	}

	status, body = api.submit(train.SubmitRequest{
		Target:      "main",
		Branch:      branch2,
		Head:        head2,
		Base:        head1,
		Tag:         "urgent-s2",
		RequestedBy: "engineer/session-b",
	})
	if status != http.StatusOK {
		t.Fatalf("submit s2 status = %d body=%s, want 200", status, body)
	}
	status, body = api.submit(train.SubmitRequest{
		Target:      "main",
		Branch:      branch3,
		Head:        head3,
		Base:        head2,
		Tag:         "urgent-s3",
		RequestedBy: "engineer/session-c",
	})
	if status != http.StatusOK {
		t.Fatalf("submit s3 status = %d body=%s, want 200", status, body)
	}
	api.syncTarget("main")
	urgentWaitActions(t, h)
	snapshot = api.status("main")
	for _, id := range []int64{2, 3} {
		segment := urgentSegment(t, snapshot, id)
		if segment.State != "checking" || segment.CheckPR == nil {
			t.Fatalf("segment %d after check start = %+v, want checking with check request", id, segment)
		}
	}
	pr2 := *urgentSegment(t, snapshot, 2).CheckPR
	pr3 := *urgentSegment(t, snapshot, 3).CheckPR
	status, body = api.submit(train.SubmitRequest{
		Target:      "main",
		Branch:      branch4,
		Head:        head4,
		Base:        head3,
		Tag:         "urgent-s4",
		RequestedBy: "engineer/session-d",
	})
	if status != http.StatusOK {
		t.Fatalf("submit s4 status = %d body=%s, want 200", status, body)
	}
	fake.SetChecks(base, testkit.CheckRun{ID: 9000, Name: "unit", Status: "completed", Conclusion: "failure"})
	api.syncTarget("main")
	urgentWaitActions(t, h)
	snapshot = api.status("main")
	if snapshot.Broken == nil {
		t.Fatal("target did not enter breakage after the target head check failed")
	}
	if snapshot.TargetHead != base || snapshot.NextBase != head4 || len(snapshot.Segments) != 4 {
		t.Fatalf("status after breakage = target_head %q next_base %q segments %d", snapshot.TargetHead, snapshot.NextBase, len(snapshot.Segments))
	}
	seg4 := urgentSegment(t, snapshot, 4)
	if seg4.State != "accepted" || seg4.CheckPR != nil || seg4.BlockedBy != "breakage" {
		t.Fatalf("normal segment s4 during breakage = %+v, want accepted without check request blocked by breakage", seg4)
	}
	pullHeads := urgentPullHeads(t, fake.Requests())
	if got := urgentCount(pullHeads, branch4); got != 0 {
		t.Fatalf("s4 check requests created during breakage = %d, want 0", got)
	}
	for _, branch := range []string{branch1, branch2, branch3} {
		if got := urgentCount(pullHeads, branch); got != 1 {
			t.Fatalf("check requests for %s = %d, want 1", branch, got)
		}
	}

	events, _, _ := api.eventsSince("main", 0)
	openedEvents := urgentEventsOfType(events, "target_breakage_opened")
	if len(openedEvents) != 1 {
		t.Fatalf("target_breakage_opened events = %d, want 1", len(openedEvents))
	}
	opened := openedEvents[0]
	if opened.Target != "main" || opened.SegmentID != nil || opened.SchemaVersion != 1 {
		t.Fatalf("breakage opened event = %+v", opened)
	}
	openedSince := urgentStringField(t, opened.Fields, "since")
	if openedSince == "" {
		t.Fatalf("breakage opened since = %q, want timestamp", openedSince)
	}
	failing, ok := opened.Fields["failing"].([]any)
	if !ok || len(failing) != 1 {
		t.Fatalf("breakage opened failing = %#v, want one failed check", opened.Fields["failing"])
	}
	failingCheck, ok := failing[0].(map[string]any)
	if !ok || failingCheck["check"] != "unit" || failingCheck["conclusion"] != "failure" {
		t.Fatalf("breakage opened failing check = %#v, want unit failure", failing[0])
	}

	beforeReject := api.status("main")
	status, body = api.submit(train.SubmitRequest{
		Target:      "main",
		Branch:      branch5,
		Head:        head5,
		Base:        head4,
		Tag:         "rejected-normal",
		RequestedBy: "engineer/session-e",
	})
	rejected := urgentProblem(t, status, body, http.StatusConflict, "urn:merge-train:invalid-state")
	if rejected["title"] != "target is broken" {
		t.Fatalf("normal submit during breakage = %v, want broken target refusal", rejected)
	}
	afterReject := api.status("main")
	if afterReject.Cursor != beforeReject.Cursor || len(afterReject.Segments) != 4 {
		t.Fatalf("normal rejection changed state: before=%+v after=%+v", beforeReject, afterReject)
	}

	beforeInsert := api.status("main")
	status, body = api.submit(train.SubmitRequest{
		Target:      "main",
		Branch:      branch5,
		Head:        head5,
		Base:        head5,
		Mode:        "urgent",
		Reason:      "wrong insert point",
		Tag:         "bad-urgent",
		RequestedBy: "engineer/session-urgent",
	})
	badInsert := urgentProblem(t, status, body, http.StatusConflict, "urn:merge-train:conflict")
	if badInsert["title"] != "base is not an insert point" || badInsert["detail"] != "urgent base must be the target head or the head of an open segment" {
		t.Fatalf("invalid insert point problem = %v", badInsert)
	}
	if badInsert["next_base"] != head4 {
		t.Fatalf("invalid insert point next_base = %v, want %s", badInsert["next_base"], head4)
	}
	wantInsertPoints := []string{base, head1, head2, head3, head4}
	if got := urgentStringListField(t, badInsert, "insert_points"); !slices.Equal(got, wantInsertPoints) {
		t.Fatalf("insert_points = %v, want %v", got, wantInsertPoints)
	}
	if afterBad := api.status("main"); afterBad.Cursor != beforeInsert.Cursor || len(afterBad.Segments) != 4 {
		t.Fatalf("invalid urgent submit changed state: before=%+v after=%+v", beforeInsert, afterBad)
	}

	fixWorktree := h.Repo().Worktree("urgent-fix")
	fixBranch := "train/main/urgent-fix"
	fixWorktree.ResetBranch(fixBranch, head1)
	fixHead := fixWorktree.Commit(fixBranch, map[string]string{"urgent/fix.txt": "repair\n"})
	fixWorktree.Push(fixBranch)
	fake.SetChecks(fixHead, testkit.CheckRun{ID: 9004, Name: "unit", Status: "in_progress"})

	const urgentReason = "urgent fix for broken target"
	beforeInsertCursor := api.status("main").Cursor
	status, body = api.submit(train.SubmitRequest{
		Target:      "main",
		Branch:      fixBranch,
		Head:        fixHead,
		Base:        head1,
		Tag:         "urgent-fix",
		RequestedBy: "engineer/session-urgent",
		Mode:        "urgent",
		Reason:      urgentReason,
	})
	if status != http.StatusOK {
		t.Fatalf("urgent submit status = %d body=%s, want 200", status, body)
	}
	var inserted train.SubmitResponse
	if err := json.Unmarshal(body, &inserted); err != nil {
		t.Fatalf("decoding urgent submit: %v body=%s", err, body)
	}
	if inserted.SegmentID != 5 || inserted.State != "accepted" || inserted.Position != 2 || !slices.Equal(inserted.VoidedSegments, []int64{2, 3, 4}) {
		t.Fatalf("urgent submit response = %+v, want segment 5 accepted at position 2 voiding 2,3,4", inserted)
	}
	if inserted.Cursor <= beforeInsertCursor {
		t.Fatalf("urgent submit cursor = %d, want greater than %d", inserted.Cursor, beforeInsertCursor)
	}

	insertEvents, nextCursor, hasMore := api.eventsSince("main", beforeInsertCursor)
	if hasMore || nextCursor != inserted.Cursor || len(insertEvents) != 4 {
		t.Fatalf("urgent insert events: len=%d next_cursor=%d has_more=%v, want 4 events ending at %d", len(insertEvents), nextCursor, hasMore, inserted.Cursor)
	}
	wantVoided := []int64{2, 3, 4}
	wantVoidBranches := []string{branch2, branch3, branch4}
	wantVoidHeads := []string{head2, head3, head4}
	for i := range wantVoided {
		event := insertEvents[i]
		if event.Type != "segment_voided" || event.Target != "main" || event.SchemaVersion != 1 || event.SegmentID == nil || *event.SegmentID != wantVoided[i] {
			t.Fatalf("insert event %d = %+v, want segment_voided for %d", i, event, wantVoided[i])
		}
		if got := urgentStringField(t, event.Fields, "reason"); got != "urgent_insert" {
			t.Fatalf("segment_voided %d reason = %q, want urgent_insert", i, got)
		}
		if got := urgentStringField(t, event.Fields, "reason_detail"); got != urgentReason {
			t.Fatalf("segment_voided %d reason_detail = %q, want %q", i, got, urgentReason)
		}
		if got := urgentStringField(t, event.Fields, "by"); got != "engineer/session-urgent" {
			t.Fatalf("segment_voided %d by = %q, want engineer/session-urgent", i, got)
		}
		if got := urgentStringField(t, event.Fields, "next_base"); got != fixHead {
			t.Fatalf("segment_voided %d next_base = %q, want %q", i, got, fixHead)
		}
		if got := urgentStringField(t, event.Fields, "branch"); got != wantVoidBranches[i] {
			t.Fatalf("segment_voided %d branch = %q, want %q", i, got, wantVoidBranches[i])
		}
		if got := urgentStringField(t, event.Fields, "head"); got != wantVoidHeads[i] {
			t.Fatalf("segment_voided %d head = %q, want %q", i, got, wantVoidHeads[i])
		}
	}
	acceptedEvent := insertEvents[3]
	if acceptedEvent.Type != "segment_accepted" || acceptedEvent.SegmentID == nil || *acceptedEvent.SegmentID != 5 || acceptedEvent.SchemaVersion != 1 {
		t.Fatalf("urgent accepted event = %+v", acceptedEvent)
	}
	if got := urgentStringField(t, acceptedEvent.Fields, "kind"); got != "urgent" {
		t.Fatalf("urgent accepted kind = %q, want urgent", got)
	}
	if got := urgentStringField(t, acceptedEvent.Fields, "branch"); got != fixBranch {
		t.Fatalf("urgent accepted branch = %q, want %q", got, fixBranch)
	}
	if got := urgentStringField(t, acceptedEvent.Fields, "base"); got != head1 {
		t.Fatalf("urgent accepted base = %q, want %q", got, head1)
	}
	if got := urgentStringField(t, acceptedEvent.Fields, "head"); got != fixHead {
		t.Fatalf("urgent accepted head = %q, want %q", got, fixHead)
	}
	if got := urgentStringField(t, acceptedEvent.Fields, "reason"); got != urgentReason {
		t.Fatalf("urgent accepted reason = %q, want %q", got, urgentReason)
	}
	if got := urgentStringField(t, acceptedEvent.Fields, "requested_by"); got != "engineer/session-urgent" {
		t.Fatalf("urgent accepted requested_by = %q, want engineer/session-urgent", got)
	}
	if got := urgentStringField(t, acceptedEvent.Fields, "tag"); got != "urgent-fix" {
		t.Fatalf("urgent accepted tag = %q, want urgent-fix", got)
	}
	if got := urgentInt64ListField(t, acceptedEvent.Fields, "voided_segments"); !slices.Equal(got, wantVoided) {
		t.Fatalf("urgent accepted voided_segments = %v, want %v", got, wantVoided)
	}
	for _, id := range []int{2, 3, 4} {
		testkit.RequireSegmentState(t, h, id, "voided")
	}
	testkit.RequireSegmentState(t, h, 1, "failed")

	api.syncTarget("main")
	urgentWaitActions(t, h)
	pullStates := urgentFakePullStates(t, h)
	for _, pr := range []int{pr2, pr3} {
		if pullStates[pr] != "closed" {
			t.Fatalf("voided check request pull %d state = %q, want closed", pr, pullStates[pr])
		}
		if count := urgentPullCloseRequests(h, pr); count != 1 {
			t.Fatalf("close requests for voided check request pull %d = %d, want 1", pr, count)
		}
	}
	if counts := urgentActionStatusCounts(t, h); counts["close_check_request:done"] != 2 {
		t.Fatalf("urgent insert close_check_request actions done = %d, want 2; actions=%v", counts["close_check_request:done"], counts)
	}
	snapshot = api.status("main")
	if snapshot.Broken == nil || snapshot.TargetHead != base || len(snapshot.Segments) != 2 {
		t.Fatalf("status after urgent check start = broken=%+v target_head=%q next_base=%q segments=%d", snapshot.Broken, snapshot.TargetHead, snapshot.NextBase, len(snapshot.Segments))
	}
	urgentSegmentStatus := urgentSegment(t, snapshot, 5)
	if urgentSegmentStatus.State != "checking" || urgentSegmentStatus.CheckPR == nil {
		t.Fatalf("urgent segment after start = %+v, want checking with check request", urgentSegmentStatus)
	}
	if got := urgentCount(urgentPullHeads(t, fake.Requests()), fixBranch); got != 1 {
		t.Fatalf("urgent check requests for %s = %d, want 1", fixBranch, got)
	}

	status, body = api.do(http.MethodPost, "/api/v1/trains/segments/1/accept", map[string]any{
		"reason":       "accepted to unblock urgent landing",
		"requested_by": "operator",
	})
	if status != http.StatusOK {
		t.Fatalf("accept s1 status = %d body=%s, want 200", status, body)
	}
	var accepted train.AcceptResponse
	if err := json.Unmarshal(body, &accepted); err != nil || accepted.State != "passed" {
		t.Fatalf("accept s1 response = %+v err=%v, want passed", accepted, err)
	}
	api.syncTarget("main")
	urgentWaitActions(t, h)
	snapshot = api.status("main")
	if snapshot.Broken == nil || snapshot.TargetHead != head1 || snapshot.NextBase != fixHead || len(snapshot.Segments) != 1 {
		t.Fatalf("status after s1 landing = broken=%+v target_head=%q next_base=%q segments=%d", snapshot.Broken, snapshot.TargetHead, snapshot.NextBase, len(snapshot.Segments))
	}
	if remaining := urgentSegment(t, snapshot, 5); remaining.State != "checking" {
		t.Fatalf("urgent segment after s1 landing = %+v, want checking", remaining)
	}
	testkit.RequireSegmentState(t, h, 1, "landed")
	patches := urgentMainPatches(t, fake.Requests())
	if len(patches) != 1 || patches[0].SHA != head1 || patches[0].Force || patches[0].Status != http.StatusOK {
		t.Fatalf("landing PATCHes after s1 = %+v, want one fast-forward to %s", patches, head1)
	}
	events, _, _ = api.eventsSince("main", 0)
	if len(urgentEventsOfType(events, "target_breakage_closed")) != 0 {
		t.Fatal("breakage closed before the repair landed")
	}
	landedEvents := urgentEventsOfType(events, "segment_landed")
	if len(landedEvents) != 1 || landedEvents[0].SegmentID == nil || *landedEvents[0].SegmentID != 1 {
		t.Fatalf("landed events after s1 landing = %+v, want only segment 1", landedEvents)
	}

	fake.SetChecks(fixHead, testkit.CheckRun{ID: 9004, Name: "unit", Status: "completed", Conclusion: "success"})
	api.syncTarget("main")
	urgentWaitActions(t, h)
	snapshot = api.status("main")
	if snapshot.Broken != nil || snapshot.TargetHead != fixHead || snapshot.NextBase != fixHead || len(snapshot.Segments) != 0 {
		t.Fatalf("status after repair landing = broken=%+v target_head=%q next_base=%q segments=%d", snapshot.Broken, snapshot.TargetHead, snapshot.NextBase, len(snapshot.Segments))
	}
	testkit.RequireSegmentState(t, h, 5, "landed")
	remoteHead, ok := h.Repo().RemoteHead("main")
	if !ok || remoteHead != fixHead {
		t.Fatalf("remote main head = %q (ok=%v), want %s", remoteHead, ok, fixHead)
	}
	patches = urgentMainPatches(t, fake.Requests())
	wantPatches := []string{head1, fixHead}
	if len(patches) != 2 {
		t.Fatalf("landing PATCHes = %+v, want two", patches)
	}
	for i, wantSHA := range wantPatches {
		if patches[i].SHA != wantSHA || patches[i].Force || patches[i].Status != http.StatusOK {
			t.Fatalf("landing PATCH %d = %+v, want fast-forward to %s", i, patches[i], wantSHA)
		}
	}

	events, _, _ = api.eventsSince("main", 0)
	landedIDs := make([]int64, 0)
	for _, event := range events {
		if event.Type == "segment_landed" {
			if event.SegmentID == nil {
				t.Fatalf("segment_landed event missing segment_id: %+v", event)
			}
			landedIDs = append(landedIDs, *event.SegmentID)
		}
	}
	if !slices.Equal(landedIDs, []int64{1, 5}) {
		t.Fatalf("segment_landed order = %v, want [1 5]", landedIDs)
	}
	closedEvents := urgentEventsOfType(events, "target_breakage_closed")
	if len(closedEvents) != 1 {
		t.Fatalf("target_breakage_closed events = %d, want 1", len(closedEvents))
	}
	closed := closedEvents[0]
	if closed.Target != "main" || closed.SegmentID != nil {
		t.Fatalf("breakage closed event = %+v", closed)
	}
	if got := urgentStringField(t, closed.Fields, "since"); got != openedSince {
		t.Fatalf("breakage closed since = %q, want opened since %q", got, openedSince)
	}
	if got := urgentStringField(t, closed.Fields, "closed_at"); got == "" {
		t.Fatal("breakage closed event has empty closed_at")
	}
	fixedBy, ok := closed.Fields["fixed_by"].(map[string]any)
	if !ok {
		t.Fatalf("breakage closed fixed_by = %#v, want object", closed.Fields["fixed_by"])
	}
	if got := urgentInt64Value(t, fixedBy["segment_id"], "fixed_by.segment_id"); got != 5 {
		t.Fatalf("fixed_by.segment_id = %d, want 5", got)
	}
	if fixedBy["head"] != fixHead {
		t.Fatalf("fixed_by.head = %v, want %s", fixedBy["head"], fixHead)
	}
	lastClosedIndex := -1
	for i, event := range events {
		if event.Type == "target_breakage_closed" {
			lastClosedIndex = i
		}
	}
	lastLandedIndex := -1
	for i, event := range events {
		if event.Type == "segment_landed" && event.SegmentID != nil && *event.SegmentID == 5 {
			lastLandedIndex = i
		}
	}
	if lastLandedIndex < 0 || lastClosedIndex <= lastLandedIndex {
		t.Fatalf("target_breakage_closed index %d not after urgent landing index %d", lastClosedIndex, lastLandedIndex)
	}

	afterBranch := "train/main/urgent-after"
	afterHead := fixWorktree.Commit(afterBranch, map[string]string{"urgent/after.txt": "after\n"})
	fixWorktree.Push(afterBranch)
	fake.SetChecks(afterHead, testkit.CheckRun{ID: 9005, Name: "unit", Status: "in_progress"})
	status, body = api.submit(train.SubmitRequest{
		Target:      "main",
		Branch:      afterBranch,
		Head:        afterHead,
		Base:        fixHead,
		Tag:         "after-breakage",
		RequestedBy: "engineer/session-a",
	})
	if status != http.StatusOK {
		t.Fatalf("normal submit after breakage close status = %d body=%s, want 200", status, body)
	}
	var resumed train.SubmitResponse
	if err := json.Unmarshal(body, &resumed); err != nil {
		t.Fatalf("decoding resumed submit: %v body=%s", err, body)
	}
	if resumed.SegmentID != 6 || resumed.State != "accepted" || resumed.Position != 1 {
		t.Fatalf("resumed submit response = %+v, want accepted segment 6", resumed)
	}
	api.syncTarget("main")
	urgentWaitActions(t, h)
	snapshot = api.status("main")
	if snapshot.Broken != nil || len(snapshot.Segments) != 1 {
		t.Fatalf("status after resumed submit = broken=%+v segments=%d", snapshot.Broken, len(snapshot.Segments))
	}
	if resumedSegment := urgentSegment(t, snapshot, 6); resumedSegment.State != "checking" || resumedSegment.CheckPR == nil {
		t.Fatalf("resumed normal segment = %+v, want checking with check request", resumedSegment)
	}
}

// TestUrgentInsertAtTargetHeadVoidsOpenQueue checks urgent insertion at target head voids every open segment in order and cleans up their checks and runs.
func TestUrgentInsertAtTargetHeadVoidsOpenQueue(t *testing.T) {
	h := testkit.NewHarness(t,
		testkit.WithTier(testkit.TierL3),
		testkit.WithRepoFixture("linear"),
		testkit.WithTimeout(testkit.HangTimeout),
		testkit.WithConfigOverride("train.poll-interval", time.Hour),
	)
	h.GitHub().SetProtection("main", testkit.RequiredCheck{Context: "unit"})
	h.Start()
	api := newUrgentAPI(t, h)
	base, ok := h.Repo().RemoteHead("main")
	if !ok {
		t.Fatal("remote main branch is missing")
	}
	api.syncTarget("main")
	baseline := api.status("main")
	if baseline.TargetHead != base || baseline.NextBase != base || len(baseline.Segments) != 0 {
		t.Fatalf("baseline status = %+v, want healthy %s with empty queue", baseline, base)
	}

	fake := h.GitHub()
	chain := h.Repo().Worktree("urgent-head-chain")
	branch1 := "train/main/head-s1"
	branch2 := "train/main/head-s2"
	branch3 := "train/main/head-s3"
	head1 := chain.Commit(branch1, map[string]string{"urgent/head-s1.txt": "s1\n"})
	chain.Push(branch1)
	head2 := chain.Commit(branch2, map[string]string{"urgent/head-s2.txt": "s2\n"})
	chain.Push(branch2)
	head3 := chain.Commit(branch3, map[string]string{"urgent/head-s3.txt": "s3\n"})
	chain.Push(branch3)

	status, body := api.submit(train.SubmitRequest{
		Target:      "main",
		Branch:      branch1,
		Head:        head1,
		Base:        base,
		Tag:         "head-s1",
		RequestedBy: "engineer/session-a",
	})
	if status != http.StatusOK {
		t.Fatalf("submit s1 status = %d body=%s, want 200", status, body)
	}
	var first train.SubmitResponse
	if err := json.Unmarshal(body, &first); err != nil {
		t.Fatalf("decoding s1 submit: %v body=%s", err, body)
	}
	if first.SegmentID != 1 || first.State != "accepted" || first.Position != 1 {
		t.Fatalf("s1 submit response = %+v, want accepted first segment", first)
	}
	api.syncTarget("main")
	urgentWaitActions(t, h)
	snapshot := api.status("main")
	seg1 := urgentSegment(t, snapshot, 1)
	if seg1.State != "checking" || seg1.CheckPR == nil {
		t.Fatalf("s1 after check start = %+v, want checking with check request", seg1)
	}
	pr1 := *seg1.CheckPR

	const runID = int64(9601)
	fake.SetChecks(head1,
		testkit.CheckRun{ID: 9101, Name: "unit", AppID: 1, Status: "in_progress", CheckSuiteID: 9101, HeadSHA: head1},
	)
	fake.SetWorkflowRuns(testkit.WorkflowRun{
		ID: runID, Name: "ci", Event: "pull_request", Status: "in_progress", HeadSHA: head1,
		CheckSuiteID: 9101, RunAttempt: 1, URL: "https://example.test/runs/9601", PullRequests: []int{pr1},
	})
	fake.SetJobs(runID, testkit.Job{
		ID: 9501, RunID: runID, Name: "unit", Status: "in_progress",
		Labels: []string{"ubuntu-latest"}, URL: "https://example.test/jobs/9501",
	})
	api.syncTarget("main")
	urgentWaitActions(t, h)
	var activeRuns int
	if err := h.ReadOnlyDB().QueryRow("SELECT COUNT(*) FROM runs WHERE segment_id = 1 AND ended IS NULL").Scan(&activeRuns); err != nil {
		t.Fatalf("counting active runs for segment 1: %v", err)
	}
	if activeRuns != 1 {
		t.Fatalf("active runs for segment 1 = %d, want 1", activeRuns)
	}
	if snapshot = api.status("main"); urgentSegment(t, snapshot, 1).State != "checking" {
		t.Fatalf("s1 after run observation = %+v, want checking", snapshot)
	}

	status, body = api.submit(train.SubmitRequest{
		Target:      "main",
		Branch:      branch2,
		Head:        head2,
		Base:        head1,
		Tag:         "head-s2",
		RequestedBy: "engineer/session-b",
	})
	if status != http.StatusOK {
		t.Fatalf("submit s2 status = %d body=%s, want 200", status, body)
	}
	var second train.SubmitResponse
	if err := json.Unmarshal(body, &second); err != nil {
		t.Fatalf("decoding s2 submit: %v body=%s", err, body)
	}
	if second.SegmentID != 2 || second.State != "accepted" || second.Position != 2 {
		t.Fatalf("s2 submit response = %+v, want accepted second segment", second)
	}
	api.syncTarget("main")
	urgentWaitActions(t, h)
	snapshot = api.status("main")
	seg2 := urgentSegment(t, snapshot, 2)
	if seg2.State != "checking" || seg2.CheckPR == nil {
		t.Fatalf("s2 after check start = %+v, want checking with check request", seg2)
	}
	pr2 := *seg2.CheckPR

	status, body = api.submit(train.SubmitRequest{
		Target:      "main",
		Branch:      branch3,
		Head:        head3,
		Base:        head2,
		Tag:         "head-s3",
		RequestedBy: "engineer/session-c",
	})
	if status != http.StatusOK {
		t.Fatalf("submit s3 status = %d body=%s, want 200", status, body)
	}
	var third train.SubmitResponse
	if err := json.Unmarshal(body, &third); err != nil {
		t.Fatalf("decoding s3 submit: %v body=%s", err, body)
	}
	if third.SegmentID != 3 || third.State != "accepted" || third.Position != 3 {
		t.Fatalf("s3 submit response = %+v, want accepted third segment", third)
	}
	api.syncTarget("main")
	urgentWaitActions(t, h)
	snapshot = api.status("main")
	seg3 := urgentSegment(t, snapshot, 3)
	if seg3.State != "checking" || seg3.CheckPR == nil {
		t.Fatalf("s3 after check start = %+v, want checking with check request", seg3)
	}
	pr3 := *seg3.CheckPR

	urgentWorktree := h.Repo().Worktree("urgent-head-fix")
	urgentBranch := "train/main/head-urgent"
	urgentWorktree.ResetBranch(urgentBranch, base)
	urgentHead := urgentWorktree.Commit(urgentBranch, map[string]string{"urgent/head-urgent.txt": "urgent\n"})
	urgentWorktree.Push(urgentBranch)
	const urgentReason = "urgent insert at target head"
	beforeInsert := api.status("main")
	status, body = api.submit(train.SubmitRequest{
		Target:      "main",
		Branch:      urgentBranch,
		Head:        urgentHead,
		Base:        base,
		Mode:        "urgent",
		Reason:      urgentReason,
		Tag:         "head-urgent",
		RequestedBy: "engineer/session-urgent",
	})
	if status != http.StatusOK {
		t.Fatalf("urgent submit at target head status = %d body=%s, want 200", status, body)
	}
	var inserted train.SubmitResponse
	if err := json.Unmarshal(body, &inserted); err != nil {
		t.Fatalf("decoding urgent submit: %v body=%s", err, body)
	}
	wantVoided := []int64{1, 2, 3}
	if inserted.SegmentID != 4 || inserted.State != "accepted" || inserted.Position != 1 || !slices.Equal(inserted.VoidedSegments, wantVoided) {
		t.Fatalf("urgent submit response = %+v, want segment 4 accepted at position 1 voiding %v", inserted, wantVoided)
	}
	if inserted.Cursor <= beforeInsert.Cursor {
		t.Fatalf("urgent submit cursor = %d, want greater than %d", inserted.Cursor, beforeInsert.Cursor)
	}
	afterInsert := api.status("main")
	if afterInsert.TargetHead != base || afterInsert.NextBase != urgentHead || len(afterInsert.Segments) != 1 {
		t.Fatalf("status after urgent insert = target_head %q next_base %q segments %+v, want only urgent segment 4", afterInsert.TargetHead, afterInsert.NextBase, afterInsert.Segments)
	}
	if afterInsert.Segments[0].SegmentID != 4 || (afterInsert.Segments[0].State != "accepted" && afterInsert.Segments[0].State != "checking") {
		t.Fatalf("status after urgent insert segment = %+v, want accepted or checking segment 4", afterInsert.Segments[0])
	}

	events, nextCursor, hasMore := api.eventsSince("main", beforeInsert.Cursor)
	if hasMore || nextCursor != inserted.Cursor || len(events) != 4 {
		t.Fatalf("urgent insert events: len=%d next_cursor=%d has_more=%v, want 4 events ending at %d", len(events), nextCursor, hasMore, inserted.Cursor)
	}
	wantBranches := []string{branch1, branch2, branch3}
	wantHeads := []string{head1, head2, head3}
	for i, id := range wantVoided {
		event := events[i]
		if event.Type != "segment_voided" || event.Target != "main" || event.SchemaVersion != 1 || event.SegmentID == nil || *event.SegmentID != id {
			t.Fatalf("insert event %d = %+v, want segment_voided for %d", i, event, id)
		}
		if got := urgentStringField(t, event.Fields, "reason"); got != "urgent_insert" {
			t.Fatalf("segment_voided %d reason = %q, want urgent_insert", id, got)
		}
		if got := urgentStringField(t, event.Fields, "reason_detail"); got != urgentReason {
			t.Fatalf("segment_voided %d reason_detail = %q, want %q", id, got, urgentReason)
		}
		if got := urgentStringField(t, event.Fields, "by"); got != "engineer/session-urgent" {
			t.Fatalf("segment_voided %d by = %q, want engineer/session-urgent", id, got)
		}
		if got := urgentStringField(t, event.Fields, "next_base"); got != urgentHead {
			t.Fatalf("segment_voided %d next_base = %q, want %q", id, got, urgentHead)
		}
		if got := urgentStringField(t, event.Fields, "branch"); got != wantBranches[i] {
			t.Fatalf("segment_voided %d branch = %q, want %q", id, got, wantBranches[i])
		}
		if got := urgentStringField(t, event.Fields, "head"); got != wantHeads[i] {
			t.Fatalf("segment_voided %d head = %q, want %q", id, got, wantHeads[i])
		}
	}
	acceptedEvent := events[3]
	if acceptedEvent.Type != "segment_accepted" || acceptedEvent.SegmentID == nil || *acceptedEvent.SegmentID != 4 || acceptedEvent.SchemaVersion != 1 {
		t.Fatalf("urgent accepted event = %+v", acceptedEvent)
	}
	if got := urgentStringField(t, acceptedEvent.Fields, "kind"); got != "urgent" {
		t.Fatalf("urgent accepted kind = %q, want urgent", got)
	}
	if got := urgentStringField(t, acceptedEvent.Fields, "base"); got != base {
		t.Fatalf("urgent accepted base = %q, want %q", got, base)
	}
	if got := urgentStringField(t, acceptedEvent.Fields, "head"); got != urgentHead {
		t.Fatalf("urgent accepted head = %q, want %q", got, urgentHead)
	}
	if got := urgentStringField(t, acceptedEvent.Fields, "reason"); got != urgentReason {
		t.Fatalf("urgent accepted reason = %q, want %q", got, urgentReason)
	}
	if got := urgentStringField(t, acceptedEvent.Fields, "requested_by"); got != "engineer/session-urgent" {
		t.Fatalf("urgent accepted requested_by = %q, want engineer/session-urgent", got)
	}
	if got := urgentStringField(t, acceptedEvent.Fields, "tag"); got != "head-urgent" {
		t.Fatalf("urgent accepted tag = %q, want head-urgent", got)
	}
	if got := urgentInt64ListField(t, acceptedEvent.Fields, "voided_segments"); !slices.Equal(got, wantVoided) {
		t.Fatalf("urgent accepted voided_segments = %v, want %v", got, wantVoided)
	}
	for _, id := range wantVoided {
		testkit.RequireSegmentState(t, h, int(id), "voided")
	}

	urgentWaitActions(t, h)
	pullStates := urgentFakePullStates(t, h)
	for _, pr := range []int{pr1, pr2, pr3} {
		if pullStates[pr] != "closed" {
			t.Fatalf("voided check request pull %d state = %q, want closed", pr, pullStates[pr])
		}
		if count := urgentPullCloseRequests(h, pr); count != 1 {
			t.Fatalf("close requests for voided check request pull %d = %d, want 1", pr, count)
		}
	}
	if count := urgentCancelRunRequests(h, runID); count != 1 {
		t.Fatalf("cancel_run requests for run %d = %d, want 1", runID, count)
	}
	if runStatus, runConclusion := urgentFakeRunStatus(t, h, runID); runStatus != "completed" || runConclusion != "cancelled" {
		t.Fatalf("fake run %d after urgent void = status %q conclusion %q, want completed/cancelled", runID, runStatus, runConclusion)
	}
	actionCounts := urgentActionStatusCounts(t, h)
	if actionCounts["close_check_request:done"] != 3 {
		t.Fatalf("close_check_request actions done = %d, want 3; actions=%v", actionCounts["close_check_request:done"], actionCounts)
	}
	if actionCounts["cancel_run:done"] != 1 {
		t.Fatalf("cancel_run actions done = %d, want 1; actions=%v", actionCounts["cancel_run:done"], actionCounts)
	}

	api.syncTarget("main")
	urgentWaitActions(t, h)
	snapshot = api.status("main")
	if snapshot.TargetHead != base || snapshot.NextBase != urgentHead || len(snapshot.Segments) != 1 {
		t.Fatalf("status after urgent check start = target_head %q next_base %q segments=%+v, want only urgent segment 4", snapshot.TargetHead, snapshot.NextBase, snapshot.Segments)
	}
	urgentStatus := urgentSegment(t, snapshot, 4)
	if urgentStatus.State != "checking" || urgentStatus.CheckPR == nil {
		t.Fatalf("urgent segment after check start = %+v, want checking with check request", urgentStatus)
	}
}
