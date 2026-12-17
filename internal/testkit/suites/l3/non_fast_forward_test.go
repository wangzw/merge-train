package l3

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/wangzw/merge-train/internal/testkit"
	"github.com/wangzw/merge-train/internal/train"
)

type nffAPI struct {
	t      *testing.T
	base   string
	client *http.Client
}

type nffEventsPage struct {
	Events     []testkit.Event `json:"events"`
	NextCursor int64           `json:"next_cursor"`
	HasMore    bool            `json:"has_more"`
}

type nffLandPatch struct {
	SHA    string
	Force  bool
	Status int
}

type nffSyncResult struct {
	status int
	body   []byte
	err    error
}

func newNFFAPI(t *testing.T, h *testkit.Harness) *nffAPI {
	t.Helper()
	return &nffAPI{
		t:      t,
		base:   h.BaseURL(),
		client: &http.Client{Timeout: testkit.HangTimeout, Transport: &http.Transport{Proxy: nil}},
	}
}

func (a *nffAPI) raw(method, path string, payload any) (int, []byte, error) {
	var body io.Reader
	if payload != nil {
		data, err := json.Marshal(payload)
		if err != nil {
			return 0, nil, err
		}
		body = bytes.NewReader(data)
	}
	request, err := http.NewRequest(method, a.base+path, body)
	if err != nil {
		return 0, nil, err
	}
	if payload != nil {
		request.Header.Set("Content-Type", "application/json")
	}
	response, err := a.client.Do(request)
	if err != nil {
		return 0, nil, err
	}
	defer func() { _ = response.Body.Close() }()
	data, err := io.ReadAll(response.Body)
	if err != nil {
		return response.StatusCode, nil, err
	}
	return response.StatusCode, data, nil
}

func (a *nffAPI) do(method, path string, payload any) (int, []byte) {
	a.t.Helper()
	status, body, err := a.raw(method, path, payload)
	if err != nil {
		a.t.Fatalf("%s %s: %v", method, path, err)
	}
	return status, body
}

func (a *nffAPI) syncTarget(target string) {
	a.t.Helper()
	status, body := a.do(http.MethodPost, "/api/v1/trains/"+target+"/sync", nil)
	if status != http.StatusOK {
		a.t.Fatalf("sync %s status = %d body=%s, want 200", target, status, body)
	}
}

func (a *nffAPI) submit(req train.SubmitRequest) (int, []byte) {
	a.t.Helper()
	return a.do(http.MethodPost, "/api/v1/trains/submit", req)
}

func (a *nffAPI) status(target string) train.StatusResponse {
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

func (a *nffAPI) events(target string) ([]testkit.Event, int64, bool) {
	a.t.Helper()
	status, body := a.do(http.MethodGet, fmt.Sprintf("/api/v1/trains/%s/events?since=0&limit=1000", target), nil)
	if status != http.StatusOK {
		a.t.Fatalf("events status = %d body=%s, want 200", status, body)
	}
	var page nffEventsPage
	if err := json.Unmarshal(body, &page); err != nil {
		a.t.Fatalf("decoding events %q: %v", body, err)
	}
	return page.Events, page.NextCursor, page.HasMore
}

func nffWaitActions(t *testing.T, h *testkit.Harness) {
	t.Helper()
	testkit.Eventually(t, testkit.HangTimeout, func() bool {
		var pending int
		if err := h.ReadOnlyDB().QueryRow("SELECT COUNT(*) FROM actions WHERE status = 'pending'").Scan(&pending); err != nil {
			return false
		}
		return pending == 0
	})
}

func nffMainPatches(t *testing.T, requests []testkit.Request) []nffLandPatch {
	t.Helper()
	out := make([]nffLandPatch, 0)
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
		out = append(out, nffLandPatch{SHA: body.SHA, Force: body.Force, Status: request.Status})
	}
	return out
}

func nffLandActionResults(t *testing.T, h *testkit.Harness) []map[string]any {
	t.Helper()
	rows, err := h.ReadOnlyDB().Query("SELECT status, result FROM actions WHERE kind = 'land' ORDER BY id")
	if err != nil {
		t.Fatalf("querying land actions: %v", err)
	}
	defer func() { _ = rows.Close() }()
	out := make([]map[string]any, 0)
	for rows.Next() {
		var status, result string
		if err := rows.Scan(&status, &result); err != nil {
			t.Fatalf("scanning land action: %v", err)
		}
		entry := map[string]any{"status": status}
		var decoded map[string]any
		if err := json.Unmarshal([]byte(result), &decoded); err != nil {
			t.Fatalf("decoding land action result %q: %v", result, err)
		}
		entry["result"] = decoded
		out = append(out, entry)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("reading land actions: %v", err)
	}
	return out
}

func nffStringField(t *testing.T, fields map[string]any, key string) string {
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

func nffInt64ListField(t *testing.T, fields map[string]any, key string) []int64 {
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
		number, ok := item.(float64)
		if !ok {
			t.Fatalf("%s[%d] = %#v, want number", key, i, item)
		}
		out[i] = int64(number)
	}
	return out
}

func nffEventsOfType(events []testkit.Event, typ string) []testkit.Event {
	out := make([]testkit.Event, 0)
	for _, event := range events {
		if event.Type == typ {
			out = append(out, event)
		}
	}
	return out
}

// TestNonFastForwardLandingConflictReconciles checks a target advanced before landing PATCH yields 422, one PATCH, preserved target content and later reconciliation.
func TestNonFastForwardLandingConflictReconciles(t *testing.T) {
	h := testkit.NewHarness(t,
		testkit.WithTier(testkit.TierL3),
		testkit.WithRepoFixture("linear"),
		testkit.WithTimeout(testkit.HangTimeout),
		testkit.WithConfigOverride("train.poll-interval", time.Hour),
	)
	h.GitHub().SetProtection("main", testkit.RequiredCheck{Context: "unit"})
	h.Start()
	api := newNFFAPI(t, h)
	api.syncTarget("main")
	base, ok := h.Repo().RemoteHead("main")
	if !ok {
		t.Fatal("remote main branch is missing")
	}
	initial := api.status("main")
	if initial.TargetHead != base || initial.NextBase != base || len(initial.Segments) != 0 {
		t.Fatalf("initial status = %+v, want clean target %s", initial, base)
	}

	worktree := h.Repo().Worktree("nff-session")
	branch := "train/main/nff-segment"
	segmentHead := worktree.Commit(branch, map[string]string{"nff/segment.txt": "segment\n"})
	worktree.Push(branch)
	h.GitHub().SetChecks(segmentHead, testkit.CheckRun{ID: 9001, Name: "unit", Status: "completed", Conclusion: "success"})
	status, body := api.submit(train.SubmitRequest{
		Target:      "main",
		Branch:      branch,
		Head:        segmentHead,
		Base:        base,
		Tag:         "nff",
		RequestedBy: "engineer/session-nff",
	})
	if status != http.StatusOK {
		t.Fatalf("submit segment status = %d body=%s, want 200", status, body)
	}
	var submitted train.SubmitResponse
	if err := json.Unmarshal(body, &submitted); err != nil {
		t.Fatalf("decoding submit response %q: %v", body, err)
	}
	if submitted.SegmentID != 1 || submitted.State != "accepted" || submitted.Position != 1 {
		t.Fatalf("submit response = %+v, want accepted segment 1", submitted)
	}
	api.syncTarget("main")
	nffWaitActions(t, h)
	snapshot := api.status("main")
	if len(snapshot.Segments) != 1 {
		t.Fatalf("segments after check start = %+v, want one", snapshot.Segments)
	}
	segment := snapshot.Segments[0]
	if segment.State != "checking" || segment.CheckPR == nil {
		t.Fatalf("segment after check start = %+v, want checking with check request", segment)
	}

	externalHead := h.Repo().Commit("external-main", map[string]string{"external.txt": "direct\n"})
	reached := make(chan struct{})
	releaseCh := make(chan struct{})
	var reachedOnce, releaseOnce sync.Once
	release := func() {
		releaseOnce.Do(func() { close(releaseCh) })
	}
	defer release()
	h.GitHub().KillOn("PATCH /repos/example/project/git/refs/heads/main", func() {
		reachedOnce.Do(func() {
			close(reached)
			<-releaseCh
		})
	})

	resultCh := make(chan nffSyncResult, 1)
	go func() {
		status, body, err := api.raw(http.MethodPost, "/api/v1/trains/main/sync", nil)
		resultCh <- nffSyncResult{status: status, body: body, err: err}
	}()
	select {
	case <-reached:
	case <-time.After(testkit.HangTimeout):
		t.Fatal("landing PATCH hook did not fire")
	}
	h.Repo().ForcePush("main", externalHead)
	release()
	select {
	case result := <-resultCh:
		if result.err != nil || result.status != http.StatusOK {
			t.Fatalf("conflict sync result = status %d err=%v body=%s, want 200", result.status, result.err, result.body)
		}
	case <-time.After(testkit.HangTimeout):
		t.Fatal("conflict sync did not finish")
	}
	nffWaitActions(t, h)

	snapshot = api.status("main")
	if snapshot.TargetHead != base || snapshot.NextBase != segmentHead || len(snapshot.Segments) != 1 {
		t.Fatalf("status after 422 = target_head %q next_base %q segments=%d, want unchanged target %s and passed segment",
			snapshot.TargetHead, snapshot.NextBase, len(snapshot.Segments), base)
	}
	if got := snapshot.Segments[0]; got.SegmentID != 1 || got.State != "passed" {
		t.Fatalf("segment after 422 = %+v, want passed", got)
	}
	remoteHead, ok := h.Repo().RemoteHead("main")
	if !ok || remoteHead != externalHead || remoteHead == segmentHead {
		t.Fatalf("remote main head = %q (ok=%v), want external head %s", remoteHead, ok, externalHead)
	}
	patches := nffMainPatches(t, h.GitHub().Requests())
	if len(patches) != 1 {
		t.Fatalf("landing PATCHes after 422 = %+v, want exactly one", patches)
	}
	if patches[0].SHA != segmentHead || patches[0].Force || patches[0].Status != http.StatusUnprocessableEntity {
		t.Fatalf("landing PATCH = %+v, want fast-forward to %s rejected with 422", patches[0], segmentHead)
	}
	landActions := nffLandActionResults(t, h)
	if len(landActions) != 1 {
		t.Fatalf("land actions = %+v, want one", landActions)
	}
	if landActions[0]["status"] != "failed" {
		t.Fatalf("land action status = %v, want failed", landActions[0]["status"])
	}
	actionResult, ok := landActions[0]["result"].(map[string]any)
	if !ok || actionResult["error_kind"] != "conflict" {
		t.Fatalf("land action result = %#v, want conflict", landActions[0]["result"])
	}

	targetClone := h.Repo().Worktree("nff-target-content")
	externalData, err := os.ReadFile(filepath.Join(targetClone.Path(), "external.txt"))
	if err != nil {
		t.Fatalf("reading target content from fresh clone: %v", err)
	}
	if string(externalData) != "direct\n" {
		t.Fatalf("target external.txt = %q, want direct content", externalData)
	}
	if _, err := os.Stat(filepath.Join(targetClone.Path(), "nff", "segment.txt")); !os.IsNotExist(err) {
		t.Fatalf("target contains segment file after rejected landing: %v", err)
	}
	eventsAfterConflict, _, _ := api.events("main")
	if len(nffEventsOfType(eventsAfterConflict, "segment_landed")) != 0 {
		t.Fatalf("segment_landed emitted after 422: %+v", eventsAfterConflict)
	}
	if len(nffEventsOfType(eventsAfterConflict, "target_changed_externally")) != 0 {
		t.Fatalf("target_changed_externally emitted before reconciliation: %+v", eventsAfterConflict)
	}

	api.syncTarget("main")
	nffWaitActions(t, h)
	snapshot = api.status("main")
	if snapshot.TargetHead != externalHead || snapshot.NextBase != externalHead || len(snapshot.Segments) != 0 || snapshot.Broken != nil {
		t.Fatalf("status after reconciliation = target_head %q next_base %q segments=%d broken=%+v, want external head %s",
			snapshot.TargetHead, snapshot.NextBase, len(snapshot.Segments), snapshot.Broken, externalHead)
	}
	testkit.RequireSegmentState(t, h, 1, "voided")
	events, _, hasMore := api.events("main")
	if hasMore {
		t.Fatal("event page unexpectedly truncated")
	}
	voidedEvents := nffEventsOfType(events, "segment_voided")
	if len(voidedEvents) != 1 || voidedEvents[0].SegmentID == nil || *voidedEvents[0].SegmentID != 1 {
		t.Fatalf("segment_voided events = %+v, want one for segment 1", voidedEvents)
	}
	if got := nffStringField(t, voidedEvents[0].Fields, "reason"); got != "target_changed" {
		t.Fatalf("segment_voided reason = %q, want target_changed", got)
	}
	if got := nffStringField(t, voidedEvents[0].Fields, "by"); got != "system" {
		t.Fatalf("segment_voided by = %q, want system", got)
	}
	if got := nffStringField(t, voidedEvents[0].Fields, "next_base"); got != externalHead {
		t.Fatalf("segment_voided next_base = %q, want %s", got, externalHead)
	}
	changedEvents := nffEventsOfType(events, "target_changed_externally")
	if len(changedEvents) != 1 {
		t.Fatalf("target_changed_externally events = %+v, want one", changedEvents)
	}
	changed := changedEvents[0]
	if got := nffStringField(t, changed.Fields, "previous_head"); got != base {
		t.Fatalf("target_changed_externally previous_head = %q, want %s", got, base)
	}
	if got := nffStringField(t, changed.Fields, "new_head"); got != externalHead {
		t.Fatalf("target_changed_externally new_head = %q, want %s", got, externalHead)
	}
	if got := nffInt64ListField(t, changed.Fields, "voided_segments"); !slices.Equal(got, []int64{1}) {
		t.Fatalf("target_changed_externally voided_segments = %v, want [1]", got)
	}
	patches = nffMainPatches(t, h.GitHub().Requests())
	if len(patches) != 1 || patches[0].SHA != segmentHead {
		t.Fatalf("landing PATCHes after reconciliation = %+v, want only the original %s attempt", patches, segmentHead)
	}
	remoteHead, ok = h.Repo().RemoteHead("main")
	if !ok || remoteHead != externalHead {
		t.Fatalf("remote main head after reconciliation = %q (ok=%v), want %s", remoteHead, ok, externalHead)
	}
}
