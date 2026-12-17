package l2

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/merge-train/internal/testkit"
)

var (
	frClockStart = time.Date(2026, 1, 15, 9, 0, 0, 0, time.UTC)
	frHTTPClient = &http.Client{
		Timeout: testkit.HangTimeout,
		Transport: &http.Transport{
			Proxy: nil,
		},
	}
)

type frSegmentView struct {
	SegmentID     int64     `json:"segment_id"`
	Kind          string    `json:"kind"`
	Branch        string    `json:"branch"`
	Base          string    `json:"base"`
	Head          string    `json:"head"`
	State         string    `json:"state"`
	CheckPR       *int      `json:"check_pr"`
	BlockedBy     string    `json:"blocked_by"`
	BlockedDetail *string   `json:"blocked_detail"`
	AcceptedAt    time.Time `json:"accepted_at"`
}

type frStatusView struct {
	Target     string                    `json:"target"`
	TargetHead string                    `json:"target_head"`
	NextBase   string                    `json:"next_base"`
	Segments   []frSegmentView           `json:"segments"`
	Resources  map[string]map[string]any `json:"resources"`
	Cursor     int64                     `json:"cursor"`
	ObservedAt time.Time                 `json:"observed_at"`
}

type frEventsResponse struct {
	Events     []testkit.Event `json:"events"`
	NextCursor int64           `json:"next_cursor"`
	HasMore    bool            `json:"has_more"`
}

func frStartHarness(t *testing.T, opts ...testkit.Option) *testkit.Harness {
	t.Helper()
	base := []testkit.Option{
		testkit.WithTier(testkit.TierL2),
		testkit.WithRepoFixture("linear"),
		testkit.WithClockStart(frClockStart),
		testkit.WithTimeout(testkit.HangTimeout),
		testkit.WithConfigOverride("train.poll-interval", "8760h"),
	}
	h := testkit.NewHarness(t, append(base, opts...)...)
	h.Start()
	return h
}

func frEncodedTarget(target string) string {
	return strings.ReplaceAll(target, "/", "~")
}

func frTargetPath(target, suffix string) string {
	return "/api/v1/trains/" + frEncodedTarget(target) + suffix
}

func frDo(t *testing.T, h *testkit.Harness, method, path, body string) (int, http.Header, []byte) {
	t.Helper()
	var reader io.Reader
	if body != "" {
		reader = strings.NewReader(body)
	}
	req, err := http.NewRequestWithContext(context.Background(), method, h.BaseURL()+path, reader)
	if err != nil {
		t.Fatalf("building request %s %s: %v", method, path, err)
	}
	if body != "" {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := frHTTPClient.Do(req)
	if err != nil {
		t.Fatalf("%s %s: %v", method, path, err)
	}
	defer func() { _ = resp.Body.Close() }()
	data, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("reading %s %s response: %v", method, path, err)
	}
	return resp.StatusCode, resp.Header.Clone(), data
}

func frDecodeMap(t *testing.T, body []byte) map[string]any {
	t.Helper()
	decoder := json.NewDecoder(bytes.NewReader(body))
	decoder.UseNumber()
	var document map[string]any
	if err := decoder.Decode(&document); err != nil {
		t.Fatalf("decoding JSON %s: %v", body, err)
	}
	return document
}

func frDoJSON(t *testing.T, h *testkit.Harness, method, path string, payload any) (int, map[string]any, []byte) {
	t.Helper()
	var body string
	if payload != nil {
		encoded, err := json.Marshal(payload)
		if err != nil {
			t.Fatalf("encoding request %s %s: %v", method, path, err)
		}
		body = string(encoded)
	}
	status, _, data := frDo(t, h, method, path, body)
	var document map[string]any
	if len(bytes.TrimSpace(data)) > 0 {
		document = frDecodeMap(t, data)
	}
	return status, document, data
}

func frRequireIntField(t *testing.T, document map[string]any, key string) int64 {
	t.Helper()
	value, ok := document[key]
	if !ok {
		t.Fatalf("response field %q is missing in %#v", key, document)
	}
	switch typed := value.(type) {
	case json.Number:
		parsed, err := typed.Int64()
		if err != nil {
			t.Fatalf("response field %q = %v, want integer", key, typed)
		}
		return parsed
	case float64:
		return int64(typed)
	case int64:
		return typed
	case int:
		return int64(typed)
	default:
		t.Fatalf("response field %q = %#v, want integer", key, value)
		return 0
	}
}

func frStringField(t *testing.T, document map[string]any, key string) string {
	t.Helper()
	value, ok := document[key]
	if !ok {
		t.Fatalf("response field %q is missing in %#v", key, document)
	}
	text, ok := value.(string)
	if !ok {
		t.Fatalf("response field %q = %#v, want string", key, value)
	}
	return text
}

func frSync(t *testing.T, h *testkit.Harness, target string) {
	t.Helper()
	status, document, body := frDoJSON(t, h, http.MethodPost, frTargetPath(target, "/sync"), nil)
	if status != http.StatusOK {
		t.Fatalf("POST train.sync(%s) status = %d, body=%s", target, status, body)
	}
	if _, ok := document["cursor"]; !ok {
		t.Fatalf("train.sync response = %s, want cursor", body)
	}
	h.WaitIdle()
}

func frStatus(t *testing.T, h *testkit.Harness, target string) frStatusView {
	t.Helper()
	status, _, body := frDo(t, h, http.MethodGet, frTargetPath(target, "/status"), "")
	if status != http.StatusOK {
		t.Fatalf("GET train.status(%s) status = %d, body=%s", target, status, body)
	}
	var view frStatusView
	if err := json.Unmarshal(body, &view); err != nil {
		t.Fatalf("decoding train.status response %s: %v", body, err)
	}
	return view
}

func frFindSegment(t *testing.T, view frStatusView, id int64) frSegmentView {
	t.Helper()
	for _, segment := range view.Segments {
		if segment.SegmentID == id {
			return segment
		}
	}
	t.Fatalf("segment %d not found in status %+v", id, view)
	return frSegmentView{}
}

func frSubmitSegment(t *testing.T, h *testkit.Harness, target, branch, head, base, tag string) int64 {
	t.Helper()
	payload := map[string]any{
		"target":       target,
		"branch":       branch,
		"head":         head,
		"base":         base,
		"tag":          tag,
		"requested_by": "session-a",
	}
	status, document, body := frDoJSON(t, h, http.MethodPost, "/api/v1/trains/submit", payload)
	if status != http.StatusOK {
		t.Fatalf("POST train.submit(%s) status = %d, body=%s", branch, status, body)
	}
	return frRequireIntField(t, document, "segment_id")
}

func frPrepareTarget(t *testing.T, h *testkit.Harness, target string) string {
	t.Helper()
	base := h.Repo().Head(target)
	h.GitHub().SetProtection(target, testkit.RequiredCheck{Context: "unit", AppID: 1})
	h.GitHub().SetChecks(base, testkit.CheckRun{
		ID: 900001, Name: "unit", AppID: 1, Status: "completed", Conclusion: "success", CheckSuiteID: 900002,
	})
	frSync(t, h, target)
	return base
}

func frSeedTargetSuccess(t *testing.T, h *testkit.Harness, head string, checkID, suiteID int64) {
	t.Helper()
	h.GitHub().SetChecks(head, testkit.CheckRun{
		ID: checkID, Name: "unit", AppID: 1, Status: "completed", Conclusion: "success", CheckSuiteID: suiteID,
	})
}

func frScriptFailedRun(t *testing.T, h *testkit.Harness, head string, pr int, runID, checkID, jobID, suiteID int64, logText string) {
	t.Helper()
	h.GitHub().SetChecks(head, testkit.CheckRun{
		ID: checkID, Name: "unit", AppID: 1, Status: "completed", Conclusion: "failure",
		CheckSuiteID: suiteID, HeadSHA: head, DetailsURL: fmt.Sprintf("https://example.test/checks/%d", checkID),
	})
	h.GitHub().SetWorkflowRuns(testkit.WorkflowRun{
		ID: runID, Name: "ci", Event: "pull_request", Status: "completed", Conclusion: "failure",
		HeadSHA: head, CheckSuiteID: suiteID, RunAttempt: 1,
		URL: fmt.Sprintf("https://example.test/runs/%d", runID), PullRequests: []int{pr},
	})
	h.GitHub().SetJobs(runID, testkit.Job{
		ID: jobID, RunID: runID, Name: "unit", Status: "completed", Conclusion: "failure",
		URL: fmt.Sprintf("https://example.test/jobs/%d", jobID),
	})
	h.GitHub().SetJobLog(jobID, logText)
}

func frScriptPassedRun(t *testing.T, h *testkit.Harness, head string, pr int, runID, checkID, suiteID int64) {
	t.Helper()
	h.GitHub().SetChecks(head, testkit.CheckRun{
		ID: checkID, Name: "unit", AppID: 1, Status: "completed", Conclusion: "success",
		CheckSuiteID: suiteID, HeadSHA: head, DetailsURL: fmt.Sprintf("https://example.test/checks/%d", checkID),
	})
	h.GitHub().SetWorkflowRuns(testkit.WorkflowRun{
		ID: runID, Name: "ci", Event: "pull_request", Status: "completed", Conclusion: "success",
		HeadSHA: head, CheckSuiteID: suiteID, RunAttempt: 1,
		URL: fmt.Sprintf("https://example.test/runs/%d", runID), PullRequests: []int{pr},
	})
}

func frCreateCheckingSegment(t *testing.T, h *testkit.Harness, target, worktreeName, branch, base, tag string, files map[string]string) (int64, string, int) {
	t.Helper()
	if files == nil {
		files = map[string]string{"src/" + worktreeName + ".txt": worktreeName + "\n"}
	}
	wt := h.Repo().Worktree(worktreeName)
	head := wt.Commit(branch, files)
	wt.Push(branch)
	id := frSubmitSegment(t, h, target, branch, head, base, tag)
	frSync(t, h, target)
	view := frStatus(t, h, target)
	segment := frFindSegment(t, view, id)
	if segment.State != "checking" {
		t.Fatalf("segment %d state = %q, want checking", id, segment.State)
	}
	if segment.CheckPR == nil {
		t.Fatalf("segment %d has no check request after starting checks", id)
	}
	return id, head, *segment.CheckPR
}

func frFailSegment(t *testing.T, h *testkit.Harness, target string, id int64, head string, pr int, runID, checkID, jobID, suiteID int64, logText string) {
	t.Helper()
	frScriptFailedRun(t, h, head, pr, runID, checkID, jobID, suiteID, logText)
	frSync(t, h, target)
	if state := frDBState(t, h, id); state != "failed" {
		t.Fatalf("segment %d state = %q, want failed", id, state)
	}
}

func frDBState(t *testing.T, h *testkit.Harness, id int64) string {
	t.Helper()
	var state string
	err := h.ReadOnlyDB().QueryRow("SELECT state FROM segments WHERE id = ?", id).Scan(&state)
	if err == sql.ErrNoRows {
		return ""
	}
	if err != nil {
		t.Fatalf("querying state of segment %d: %v", id, err)
	}
	return state
}

func frDBInt(t *testing.T, h *testkit.Harness, query string, args ...any) int64 {
	t.Helper()
	var value int64
	if err := h.ReadOnlyDB().QueryRow(query, args...).Scan(&value); err != nil {
		t.Fatalf("query %q args %v: %v", query, args, err)
	}
	return value
}

func frPostOK(t *testing.T, h *testkit.Harness, method, path string, payload any) map[string]any {
	t.Helper()
	status, document, body := frDoJSON(t, h, method, path, payload)
	if status != http.StatusOK {
		t.Fatalf("%s %s status = %d, body=%s", method, path, status, body)
	}
	return document
}

func frPause(t *testing.T, h *testkit.Harness, target, reason string) {
	t.Helper()
	frPostOK(t, h, http.MethodPost, frTargetPath(target, "/pause"), map[string]any{
		"reason": reason, "requested_by": "ops",
	})
}

func frResume(t *testing.T, h *testkit.Harness, target string) {
	t.Helper()
	frPostOK(t, h, http.MethodPost, frTargetPath(target, "/resume"), map[string]any{
		"requested_by": "ops",
	})
}

func frGetEvents(t *testing.T, h *testkit.Harness, target, since string) (int, frEventsResponse, map[string]any) {
	t.Helper()
	query := url.Values{}
	query.Set("since", since)
	query.Set("limit", "1000")
	path := frTargetPath(target, "/events?"+query.Encode())
	status, _, body := frDo(t, h, http.MethodGet, path, "")
	var response frEventsResponse
	if status == http.StatusOK {
		if err := json.Unmarshal(body, &response); err != nil {
			t.Fatalf("decoding train.events response %s: %v", body, err)
		}
		return status, response, nil
	}
	return status, response, frDecodeMap(t, body)
}

// TestFailureTimeout checks failure timeout boundaries, voiding, next-base rollback, accept and pause behavior.
func TestFailureTimeout(t *testing.T) {
	timeout := 30 * time.Minute

	t.Run("boundary voiding reason and next base", func(t *testing.T) {
		h := frStartHarness(t, testkit.WithConfigOverride("train.failure-timeout", timeout))
		base := frPrepareTarget(t, h, "main")
		wt := h.Repo().Worktree("ft-boundary")
		headA := wt.Commit("train/main/ft-a", map[string]string{"ft/a.txt": "a\n"})
		wt.Push("train/main/ft-a")
		idA := frSubmitSegment(t, h, "main", "train/main/ft-a", headA, base, "ft-a")
		headB := wt.Commit("train/main/ft-b", map[string]string{"ft/b.txt": "b\n"})
		wt.Push("train/main/ft-b")
		idB := frSubmitSegment(t, h, "main", "train/main/ft-b", headB, headA, "ft-b")
		headC := wt.Commit("train/main/ft-c", map[string]string{"ft/c.txt": "c\n"})
		wt.Push("train/main/ft-c")
		idC := frSubmitSegment(t, h, "main", "train/main/ft-c", headC, headB, "ft-c")
		frSync(t, h, "main")
		view := frStatus(t, h, "main")
		segmentA := frFindSegment(t, view, idA)
		if segmentA.State != "checking" || segmentA.CheckPR == nil {
			t.Fatalf("segment A = %+v, want checking with check_pr", segmentA)
		}
		frFailSegment(t, h, "main", idA, headA, *segmentA.CheckPR, 1101, 1102, 1103, 1104, "--- FAIL: TestTimeout\n")

		h.Clock().Advance(timeout - time.Second)
		frSync(t, h, "main")
		view = frStatus(t, h, "main")
		if got := frFindSegment(t, view, idA).State; got != "failed" {
			t.Fatalf("segment A state at deadline-1s = %q, want failed", got)
		}
		if got := frFindSegment(t, view, idB).State; got != "checking" {
			t.Fatalf("segment B state at deadline-1s = %q, want checking", got)
		}
		if got := frFindSegment(t, view, idC).State; got != "checking" {
			t.Fatalf("segment C state at deadline-1s = %q, want checking", got)
		}
		status, events, problem := frGetEvents(t, h, "main", "0")
		if status != http.StatusOK {
			t.Fatalf("train.events before deadline status = %d, problem=%v", status, problem)
		}
		for _, event := range events.Events {
			if event.Type == "segment_voided" {
				t.Fatalf("unexpected segment_voided before deadline: %+v", event)
			}
		}

		h.Clock().Advance(2 * time.Second)
		triggerAt := h.Clock().Now().UTC()
		frSync(t, h, "main")
		view = frStatus(t, h, "main")
		if view.TargetHead != base || view.NextBase != base || len(view.Segments) != 0 {
			t.Fatalf("status after timeout = head %s next_base %s segments %+v, want head/base %s and no open segments",
				view.TargetHead, view.NextBase, view.Segments, base)
		}
		for _, id := range []int64{idA, idB, idC} {
			if state := frDBState(t, h, id); state != "voided" {
				t.Fatalf("segment %d state after timeout = %q, want voided", id, state)
			}
			if ended := frDBInt(t, h, "SELECT COUNT(*) FROM segments WHERE id = ? AND ended IS NOT NULL", id); ended != 1 {
				t.Fatalf("segment %d ended column count = %d, want 1", id, ended)
			}
		}
		status, events, problem = frGetEvents(t, h, "main", "0")
		if status != http.StatusOK {
			t.Fatalf("train.events after timeout status = %d, problem=%v", status, problem)
		}
		voidedIDs := map[int64]bool{}
		for _, event := range events.Events {
			if event.Type != "segment_voided" {
				continue
			}
			if event.SegmentID == nil {
				t.Fatalf("segment_voided event lacked segment_id: %+v", event)
			}
			id := *event.SegmentID
			if id != idA && id != idB && id != idC {
				t.Fatalf("unexpected segment_voided for segment %d", id)
			}
			voidedIDs[id] = true
			if event.Fields["reason"] != "timeout" {
				t.Fatalf("segment_voided %d reason = %#v, want timeout", id, event.Fields["reason"])
			}
			if detail, present := event.Fields["reason_detail"]; present && detail != "" {
				t.Fatalf("segment_voided %d reason_detail = %#v, want empty", id, detail)
			}
			if event.Fields["by"] != "system" {
				t.Fatalf("segment_voided %d by = %#v, want system", id, event.Fields["by"])
			}
			if event.Fields["next_base"] != base {
				t.Fatalf("segment_voided %d next_base = %#v, want %s", id, event.Fields["next_base"], base)
			}
			if !event.At.Equal(triggerAt) {
				t.Fatalf("segment_voided %d at = %s, want %s", id, event.At, triggerAt)
			}
		}
		if len(voidedIDs) != 3 || !voidedIDs[idA] || !voidedIDs[idB] || !voidedIDs[idC] {
			t.Fatalf("voided segments = %v, want %d,%d,%d", voidedIDs, idA, idB, idC)
		}
	})

	t.Run("accept prevents timeout", func(t *testing.T) {
		h := frStartHarness(t, testkit.WithConfigOverride("train.failure-timeout", timeout))
		base := frPrepareTarget(t, h, "main")
		id, head, pr := frCreateCheckingSegment(t, h, "main", "ft-accept", "train/main/ft-accept", base, "ft-accept", nil)
		frFailSegment(t, h, "main", id, head, pr, 1201, 1202, 1203, 1204, "--- FAIL: TestAccept\n")
		accepted := frPostOK(t, h, http.MethodPost, fmt.Sprintf("/api/v1/trains/segments/%d/accept", id), map[string]any{
			"reason": "known failure", "requested_by": "ops",
		})
		if state := frStringField(t, accepted, "state"); state != "passed" {
			t.Fatalf("accept state = %q, want passed", state)
		}
		frSeedTargetSuccess(t, h, head, 1205, 1206)
		h.Clock().Advance(timeout + time.Minute)
		frSync(t, h, "main")
		if state := frDBState(t, h, id); state != "landed" {
			t.Fatalf("segment state after timeout with accepted failure = %q, want landed", state)
		}
		view := frStatus(t, h, "main")
		if view.TargetHead != head || view.NextBase != head || len(view.Segments) != 0 {
			t.Fatalf("status after accepted landing = %+v, want head/next_base %s", view, head)
		}
		status, events, problem := frGetEvents(t, h, "main", "0")
		if status != http.StatusOK {
			t.Fatalf("train.events status = %d, problem=%v", status, problem)
		}
		for _, event := range events.Events {
			if event.Type == "segment_voided" && event.SegmentID != nil && *event.SegmentID == id {
				t.Fatalf("accepted segment was voided after timeout: %+v", event)
			}
		}
	})

	t.Run("pause does not extend deadline", func(t *testing.T) {
		h := frStartHarness(t, testkit.WithConfigOverride("train.failure-timeout", timeout))
		base := frPrepareTarget(t, h, "main")
		wt := h.Repo().Worktree("ft-pause-chain")
		headA := wt.Commit("train/main/ft-pause-a", map[string]string{"ft/pause-a.txt": "a\n"})
		wt.Push("train/main/ft-pause-a")
		idA := frSubmitSegment(t, h, "main", "train/main/ft-pause-a", headA, base, "ft-pause-a")
		headB := wt.Commit("train/main/ft-pause-b", map[string]string{"ft/pause-b.txt": "b\n"})
		wt.Push("train/main/ft-pause-b")
		idB := frSubmitSegment(t, h, "main", "train/main/ft-pause-b", headB, headA, "ft-pause-b")
		frSync(t, h, "main")
		view := frStatus(t, h, "main")
		segmentA := frFindSegment(t, view, idA)
		if segmentA.CheckPR == nil {
			t.Fatalf("segment A has no check_pr: %+v", segmentA)
		}
		frFailSegment(t, h, "main", idA, headA, *segmentA.CheckPR, 1301, 1302, 1303, 1304, "--- FAIL: TestPauseTimeout\n")
		failedAt := h.Clock().Now().UTC()
		h.Clock().Advance(5 * time.Minute)
		pauseAt := h.Clock().Now().UTC()
		frPause(t, h, "main", "maintenance")
		h.Clock().Advance(timeout - 5*time.Minute - time.Second)
		frSync(t, h, "main")
		view = frStatus(t, h, "main")
		if got := frFindSegment(t, view, idA).State; got != "failed" {
			t.Fatalf("segment A state at deadline-1s while paused = %q, want failed", got)
		}
		h.Clock().Advance(2 * time.Second)
		frSync(t, h, "main")
		view = frStatus(t, h, "main")
		if view.NextBase != base || len(view.Segments) != 0 {
			t.Fatalf("status after paused timeout = next_base %s segments %+v, want %s and empty", view.NextBase, view.Segments, base)
		}
		for _, id := range []int64{idA, idB} {
			if state := frDBState(t, h, id); state != "voided" {
				t.Fatalf("segment %d state = %q, want voided", id, state)
			}
		}
		status, events, problem := frGetEvents(t, h, "main", "0")
		if status != http.StatusOK {
			t.Fatalf("train.events status = %d, problem=%v", status, problem)
		}
		sawPause := false
		timeouts := 0
		for _, event := range events.Events {
			if event.Type == "target_paused" {
				sawPause = true
				if !event.At.Equal(pauseAt) {
					t.Fatalf("target_paused at = %s, want %s", event.At, pauseAt)
				}
			}
			if event.Type == "segment_voided" && event.Fields["reason"] == "timeout" {
				timeouts++
				if event.Fields["next_base"] != base {
					t.Fatalf("timeout event next_base = %#v, want %s", event.Fields["next_base"], base)
				}
				if !event.At.Equal(failedAt.Add(timeout + time.Second)) {
					t.Fatalf("timeout event at = %s, want %s", event.At, failedAt.Add(timeout+time.Second))
				}
			}
		}
		if !sawPause {
			t.Fatal("target_paused event missing")
		}
		if timeouts != 2 {
			t.Fatalf("timeout voided events = %d, want 2", timeouts)
		}
	})

	t.Run("next base preserves previous open segment head", func(t *testing.T) {
		h := frStartHarness(t, testkit.WithConfigOverride("train.failure-timeout", timeout))
		base := frPrepareTarget(t, h, "main")
		wt := h.Repo().Worktree("ft-prev")
		headP := wt.Commit("train/main/ft-p", map[string]string{"ft/p.txt": "p\n"})
		wt.Push("train/main/ft-p")
		idP := frSubmitSegment(t, h, "main", "train/main/ft-p", headP, base, "ft-p")
		headA := wt.Commit("train/main/ft-prev-a", map[string]string{"ft/prev-a.txt": "a\n"})
		wt.Push("train/main/ft-prev-a")
		idA := frSubmitSegment(t, h, "main", "train/main/ft-prev-a", headA, headP, "ft-prev-a")
		headB := wt.Commit("train/main/ft-prev-b", map[string]string{"ft/prev-b.txt": "b\n"})
		wt.Push("train/main/ft-prev-b")
		idB := frSubmitSegment(t, h, "main", "train/main/ft-prev-b", headB, headA, "ft-prev-b")
		frSync(t, h, "main")
		view := frStatus(t, h, "main")
		segP := frFindSegment(t, view, idP)
		segA := frFindSegment(t, view, idA)
		if segP.CheckPR == nil || segA.CheckPR == nil {
			t.Fatalf("segments P/A lack check_pr: %+v %+v", segP, segA)
		}
		frScriptPassedRun(t, h, headP, *segP.CheckPR, 1401, 1402, 1403)
		frScriptFailedRun(t, h, headA, *segA.CheckPR, 1411, 1412, 1413, 1414, "--- FAIL: TestPrev\n")
		frPause(t, h, "main", "freeze landing")
		frSync(t, h, "main")
		if state := frDBState(t, h, idP); state != "passed" {
			t.Fatalf("segment P state = %q, want passed", state)
		}
		if state := frDBState(t, h, idA); state != "failed" {
			t.Fatalf("segment A state = %q, want failed", state)
		}
		h.Clock().Advance(timeout + time.Second)
		frSync(t, h, "main")
		view = frStatus(t, h, "main")
		if view.NextBase != headP {
			t.Fatalf("next_base after timeout = %s, want previous open head %s", view.NextBase, headP)
		}
		if got := frFindSegment(t, view, idP).State; got != "passed" {
			t.Fatalf("segment P state after timeout = %q, want passed", got)
		}
		for _, id := range []int64{idA, idB} {
			if state := frDBState(t, h, id); state != "voided" {
				t.Fatalf("segment %d state = %q, want voided", id, state)
			}
		}
		status, events, problem := frGetEvents(t, h, "main", "0")
		if status != http.StatusOK {
			t.Fatalf("train.events status = %d, problem=%v", status, problem)
		}
		timeoutEvents := 0
		for _, event := range events.Events {
			if event.Type == "segment_voided" && event.Fields["reason"] == "timeout" {
				timeoutEvents++
				if event.Fields["next_base"] != headP {
					t.Fatalf("timeout event next_base = %#v, want %s", event.Fields["next_base"], headP)
				}
				if event.SegmentID != nil && *event.SegmentID == idP {
					t.Fatalf("segment P was voided by timeout")
				}
			}
		}
		if timeoutEvents != 2 {
			t.Fatalf("timeout voided events = %d, want 2", timeoutEvents)
		}
	})
}
