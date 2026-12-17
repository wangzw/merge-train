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

type externalAPI struct {
	t      *testing.T
	base   string
	client *http.Client
}

type externalEventsPage struct {
	Events     []testkit.Event `json:"events"`
	NextCursor int64           `json:"next_cursor"`
	HasMore    bool            `json:"has_more"`
}

func newExternalAPI(t *testing.T, h *testkit.Harness) *externalAPI {
	t.Helper()
	return &externalAPI{
		t:      t,
		base:   h.BaseURL(),
		client: &http.Client{Timeout: testkit.HangTimeout, Transport: &http.Transport{Proxy: nil}},
	}
}

func (a *externalAPI) do(method, path string, payload any) (int, []byte) {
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

func (a *externalAPI) syncTarget(target string) {
	a.t.Helper()
	status, body := a.do(http.MethodPost, "/api/v1/trains/"+target+"/sync", nil)
	if status != http.StatusOK {
		a.t.Fatalf("sync %s status = %d body=%s, want 200", target, status, body)
	}
}

func (a *externalAPI) submit(req train.SubmitRequest) (int, []byte) {
	a.t.Helper()
	return a.do(http.MethodPost, "/api/v1/trains/submit", req)
}

func (a *externalAPI) status(target string) train.StatusResponse {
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

func (a *externalAPI) events(target string) ([]testkit.Event, int64, bool) {
	a.t.Helper()
	status, body := a.do(http.MethodGet, fmt.Sprintf("/api/v1/trains/%s/events?since=0&limit=1000", target), nil)
	if status != http.StatusOK {
		a.t.Fatalf("events status = %d body=%s, want 200", status, body)
	}
	var page externalEventsPage
	if err := json.Unmarshal(body, &page); err != nil {
		a.t.Fatalf("decoding events %q: %v", body, err)
	}
	return page.Events, page.NextCursor, page.HasMore
}

func externalWaitActions(t *testing.T, h *testkit.Harness) {
	t.Helper()
	testkit.Eventually(t, testkit.HangTimeout, func() bool {
		var pending int
		if err := h.ReadOnlyDB().QueryRow("SELECT COUNT(*) FROM actions WHERE status = 'pending'").Scan(&pending); err != nil {
			return false
		}
		return pending == 0
	})
}

func externalStringField(t *testing.T, fields map[string]any, key string) string {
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

func externalInt64ListField(t *testing.T, fields map[string]any, key string) []int64 {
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

func externalMainPatchCount(requests []testkit.Request) int {
	count := 0
	for _, request := range requests {
		if request.Method == http.MethodPatch && request.Path == "/repos/example/project/git/refs/heads/main" {
			count++
		}
	}
	return count
}

func externalDecodeSubmit(t *testing.T, body []byte) train.SubmitResponse {
	t.Helper()
	var response train.SubmitResponse
	if err := json.Unmarshal(body, &response); err != nil {
		t.Fatalf("decoding submit response %q: %v", body, err)
	}
	return response
}

// TestExternalChangeVoidsOpenSegments checks a direct target push voids all open segments with a new next_base and records both heads.
func TestExternalChangeVoidsOpenSegments(t *testing.T) {
	h := testkit.NewHarness(t,
		testkit.WithTier(testkit.TierL3),
		testkit.WithRepoFixture("linear"),
		testkit.WithTimeout(testkit.HangTimeout),
		testkit.WithConfigOverride("train.poll-interval", time.Hour),
	)
	h.Start()
	api := newExternalAPI(t, h)
	api.syncTarget("main")
	base, ok := h.Repo().RemoteHead("main")
	if !ok {
		t.Fatal("remote main branch is missing")
	}
	initial := api.status("main")
	if initial.TargetHead != base || initial.NextBase != base || len(initial.Segments) != 0 {
		t.Fatalf("initial status = %+v, want clean target %s", initial, base)
	}

	worktree := h.Repo().Worktree("external-session")
	branch1 := "train/main/external-1"
	branch2 := "train/main/external-2"
	head1 := worktree.Commit(branch1, map[string]string{"external/one.txt": "one\n"})
	worktree.Push(branch1)
	head2 := worktree.Commit(branch2, map[string]string{"external/two.txt": "two\n"})
	worktree.Push(branch2)

	status, body := api.submit(train.SubmitRequest{
		Target:      "main",
		Branch:      branch1,
		Head:        head1,
		Base:        base,
		Tag:         "external-1",
		RequestedBy: "engineer/session-a",
	})
	if status != http.StatusOK {
		t.Fatalf("submit segment 1 status = %d body=%s, want 200", status, body)
	}
	first := externalDecodeSubmit(t, body)
	if first.SegmentID != 1 || first.State != "accepted" || first.Position != 1 {
		t.Fatalf("segment 1 submit response = %+v, want accepted at position 1", first)
	}
	status, body = api.submit(train.SubmitRequest{
		Target:      "main",
		Branch:      branch2,
		Head:        head2,
		Base:        head1,
		Tag:         "external-2",
		RequestedBy: "engineer/session-b",
	})
	if status != http.StatusOK {
		t.Fatalf("submit segment 2 status = %d body=%s, want 200", status, body)
	}
	second := externalDecodeSubmit(t, body)
	if second.SegmentID != 2 || second.State != "accepted" || second.Position != 2 {
		t.Fatalf("segment 2 submit response = %+v, want accepted at position 2", second)
	}

	externalHead := h.Repo().Commit("main", map[string]string{"external/direct.txt": "direct\n"})
	if externalHead == base || externalHead == head2 {
		t.Fatalf("external head %s collides with fixture or segment head", externalHead)
	}
	h.Repo().Push("main")
	api.syncTarget("main")
	externalWaitActions(t, h)

	snapshot := api.status("main")
	if snapshot.TargetHead != externalHead || snapshot.NextBase != externalHead || snapshot.Broken != nil || len(snapshot.Segments) != 0 {
		t.Fatalf("status after external change = target_head %q next_base %q broken=%+v segments=%d, want new head %s and empty queue",
			snapshot.TargetHead, snapshot.NextBase, snapshot.Broken, len(snapshot.Segments), externalHead)
	}
	testkit.RequireSegmentState(t, h, 1, "voided")
	testkit.RequireSegmentState(t, h, 2, "voided")
	remoteHead, ok := h.Repo().RemoteHead("main")
	if !ok || remoteHead != externalHead {
		t.Fatalf("remote main head = %q (ok=%v), want %s", remoteHead, ok, externalHead)
	}
	if count := externalMainPatchCount(h.GitHub().Requests()); count != 0 {
		t.Fatalf("external change issued %d landing PATCH requests, want 0", count)
	}

	events, nextCursor, hasMore := api.events("main")
	if hasMore {
		t.Fatal("event page unexpectedly truncated")
	}
	wantTypes := []string{"segment_accepted", "segment_accepted", "segment_voided", "segment_voided", "target_changed_externally"}
	if len(events) != len(wantTypes) {
		t.Fatalf("events len = %d, want %d; events=%+v", len(events), len(wantTypes), events)
	}
	for i, wantType := range wantTypes {
		if events[i].Type != wantType || events[i].Target != "main" || events[i].SchemaVersion != 1 {
			t.Fatalf("event %d = %+v, want %s for main schema 1", i, events[i], wantType)
		}
	}
	if nextCursor != events[len(events)-1].ID || nextCursor != snapshot.Cursor {
		t.Fatalf("next_cursor = %d snapshot cursor = %d last event = %d", nextCursor, snapshot.Cursor, events[len(events)-1].ID)
	}
	for i, id := range []int64{1, 2} {
		event := events[2+i]
		if event.SegmentID == nil || *event.SegmentID != id {
			t.Fatalf("segment_voided %d event = %+v, want segment %d", i, event, id)
		}
		if got := externalStringField(t, event.Fields, "reason"); got != "target_changed" {
			t.Fatalf("segment_voided %d reason = %q, want target_changed", i, got)
		}
		if got := externalStringField(t, event.Fields, "reason_detail"); got != "" {
			t.Fatalf("segment_voided %d reason_detail = %q, want empty", i, got)
		}
		if got := externalStringField(t, event.Fields, "by"); got != "system" {
			t.Fatalf("segment_voided %d by = %q, want system", i, got)
		}
		if got := externalStringField(t, event.Fields, "next_base"); got != externalHead {
			t.Fatalf("segment_voided %d next_base = %q, want %s", i, got, externalHead)
		}
	}
	if head := externalStringField(t, events[2].Fields, "head"); head != head1 {
		t.Fatalf("segment_voided 1 head = %q, want %s", head, head1)
	}
	if head := externalStringField(t, events[3].Fields, "head"); head != head2 {
		t.Fatalf("segment_voided 2 head = %q, want %s", head, head2)
	}
	changed := events[4]
	if changed.SegmentID != nil {
		t.Fatalf("target_changed_externally carries segment_id %d", *changed.SegmentID)
	}
	if got := externalStringField(t, changed.Fields, "previous_head"); got != base {
		t.Fatalf("target_changed_externally previous_head = %q, want %s", got, base)
	}
	if got := externalStringField(t, changed.Fields, "new_head"); got != externalHead {
		t.Fatalf("target_changed_externally new_head = %q, want %s", got, externalHead)
	}
	if got := externalInt64ListField(t, changed.Fields, "voided_segments"); !slices.Equal(got, []int64{1, 2}) {
		t.Fatalf("target_changed_externally voided_segments = %v, want [1 2]", got)
	}
	if changed.Target != "main" {
		t.Fatalf("target_changed_externally target = %q, want main", changed.Target)
	}
}
