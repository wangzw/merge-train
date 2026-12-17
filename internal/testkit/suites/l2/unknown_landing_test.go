package l2

import (
	"context"
	"io"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/wangzw/merge-train/internal/testkit"
	testkitgithub "github.com/wangzw/merge-train/internal/testkit/github"
)

type unknownLandingHTTPResult struct {
	status int
	body   []byte
	err    error
}

func unknownLandingSyncHTTP(h *testkit.Harness) unknownLandingHTTPResult {
	req, err := http.NewRequestWithContext(context.Background(), http.MethodPost, h.BaseURL()+frTargetPath("main", "/sync"), nil)
	if err != nil {
		return unknownLandingHTTPResult{err: err}
	}
	resp, err := frHTTPClient.Do(req)
	if err != nil {
		return unknownLandingHTTPResult{err: err}
	}
	defer func() { _ = resp.Body.Close() }()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return unknownLandingHTTPResult{err: err}
	}
	return unknownLandingHTTPResult{status: resp.StatusCode, body: body}
}

// TestUnknownLandingEndToEnd checks a lost PATCH response leaves the landing unknown, refuses cancel, and train.sync verifies it.
func TestUnknownLandingEndToEnd(t *testing.T) {
	h := frStartHarness(t)
	base := frPrepareTarget(t, h, "main")
	branch := "train/main/unknown-landing"
	id, head, pr := frCreateCheckingSegment(t, h, "main", "unknown-landing", branch, base, "unknown-landing", nil)
	frScriptPassedRun(t, h, head, pr, 5101, 5102, 5103)

	const headRefPath = "/repos/example/project/git/ref/heads/main"
	var abortActive atomic.Bool
	abortActive.Store(true)
	var patchCalls atomic.Int32
	patchStarted := make(chan struct{})
	var patchStartedOnce sync.Once
	h.GitHub().AbortAt("PATCH /repos/{owner}/{repo}/git/refs/heads/{branch}", testkitgithub.HookAfter, func() bool {
		if !abortActive.Load() {
			return false
		}
		n := patchCalls.Add(1)
		if n == 1 {
			h.GitHub().Inject(testkit.Fault{
				Endpoint: "GET /repos/example/project/git/ref/heads/main",
				Status:   http.StatusBadGateway,
				Times:    1,
			})
			h.GitHub().Inject(testkit.Fault{
				Endpoint: "GET /repos/example/project/git/ref/heads/main",
				Status:   http.StatusForbidden,
				Body:     `{"message":"Forbidden"}`,
				Times:    1,
			})
			patchStartedOnce.Do(func() { close(patchStarted) })
		}
		return n <= 3
	})

	clockStart := h.Clock().Now()
	syncDone := make(chan unknownLandingHTTPResult, 1)
	go func() { syncDone <- unknownLandingSyncHTTP(h) }()
	select {
	case <-patchStarted:
	case <-time.After(testkit.HangTimeout):
		t.Fatal("timed out waiting for PATCH hook")
	}
	var initial unknownLandingHTTPResult
	advanceLimit := clockStart.Add(16 * time.Second)
	for {
		select {
		case initial = <-syncDone:
			goto syncReturned
		default:
		}
		requests := h.GitHub().Requests()
		inFlight := false
		for _, request := range requests {
			if request.Status == 0 {
				inFlight = true
				break
			}
		}
		if !inFlight && h.Clock().Now().Before(advanceLimit) {
			h.Clock().Advance(100 * time.Millisecond)
		}
		time.Sleep(2 * time.Millisecond)
	}
syncReturned:
	if initial.err != nil {
		t.Fatalf("initial train.sync transport error: %v", initial.err)
	}
	if initial.status != http.StatusOK && initial.status != http.StatusGatewayTimeout {
		t.Fatalf("initial train.sync status = %d, body=%s, want 200 or 504", initial.status, initial.body)
	}
	h.WaitIdle()
	abortActive.Store(false)
	h.GitHub().ClearFaults()

	requests := h.GitHub().Requests()
	getBadGateways := 0
	for _, request := range requests {
		if request.Method == http.MethodGet && request.Path == headRefPath && request.Status == http.StatusBadGateway {
			getBadGateways++
		}
	}
	if patchCalls.Load() == 0 {
		t.Errorf("interrupted PATCH requests = %d, want at least 1", patchCalls.Load())
	}
	if getBadGateways == 0 {
		t.Errorf("502 GET head requests = %d, want at least 1", getBadGateways)
	}
	if state := frDBState(t, h, id); state != "passed" {
		t.Fatalf("segment state after broken push = %q, want passed", state)
	}
	if pending := frDBInt(t, h, "SELECT COUNT(*) FROM actions WHERE target = ? AND kind = 'land' AND status = 'pending'", "main"); pending != 1 {
		t.Fatalf("pending land intents after broken push = %d, want 1", pending)
	}

	status, document, body := frDoJSON(t, h, http.MethodPost, "/api/v1/trains/segments/"+strconv.FormatInt(id, 10)+"/cancel", map[string]any{
		"reason": "stop", "requested_by": "tester",
	})
	if status != http.StatusConflict {
		t.Fatalf("POST train.cancel while unknown status = %d, body=%s, want 409", status, body)
	}
	if title, _ := document["title"].(string); title != "landing result is unknown" {
		t.Errorf("cancel problem title = %q, want landing result is unknown; body=%s", title, body)
	}
	if got := frRequireIntField(t, document, "landing_segment_id"); got != id {
		t.Errorf("cancel landing_segment_id = %d, want %d", got, id)
	}
	detail, _ := document["detail"].(string)
	if !strings.Contains(detail, "the segment was not cancelled") || !strings.Contains(detail, "Call train.sync") || !strings.Contains(detail, "call train.pause") || !strings.Contains(detail, "about 45 seconds") {
		t.Errorf("cancel detail = %q, want explanation with sync and 45 second pause instructions", detail)
	}
	if state := frDBState(t, h, id); state != "passed" {
		t.Fatalf("segment state after refused cancel = %q, want passed", state)
	}

	urgentBranch := "train/main/unknown-landing-urgent"
	urgentWT := h.Repo().Worktree("unknown-landing-urgent")
	urgentHead := urgentWT.Commit(urgentBranch, map[string]string{"src/unknown-landing-urgent.txt": "urgent\n"})
	urgentWT.Push(urgentBranch)
	status, document, body = frDoJSON(t, h, http.MethodPost, "/api/v1/trains/submit", map[string]any{
		"target":       "main",
		"branch":       urgentBranch,
		"head":         urgentHead,
		"base":         base,
		"requested_by": "tester",
		"mode":         "urgent",
		"reason":       "urgent during unknown landing",
	})
	if status != http.StatusConflict {
		t.Fatalf("POST train.submit urgent while unknown status = %d, body=%s, want 409", status, body)
	}
	if title, _ := document["title"].(string); title != "landing result is unknown" {
		t.Errorf("urgent problem title = %q, want landing result is unknown; body=%s", title, body)
	}
	if got := frRequireIntField(t, document, "landing_segment_id"); got != id {
		t.Errorf("urgent landing_segment_id = %d, want %d", got, id)
	}
	detail, _ = document["detail"].(string)
	if !strings.Contains(detail, "the submission was not accepted") || !strings.Contains(detail, "wait about 45 seconds") || !strings.Contains(detail, "cancel the segment") {
		t.Errorf("urgent detail = %q, want explanation with 45 second pause and cancel instructions", detail)
	}
	if state := frDBState(t, h, id); state != "passed" {
		t.Fatalf("segment state after refused urgent submit = %q, want passed", state)
	}

	status, document, body = frDoJSON(t, h, http.MethodPost, frTargetPath("main", "/pause"), map[string]any{
		"reason": "maintenance", "requested_by": "tester",
	})
	if status != http.StatusOK {
		t.Fatalf("POST train.pause while unknown status = %d, body=%s, want 200", status, body)
	}
	if state, _ := document["state"].(string); state != "paused" {
		t.Errorf("pause state = %q, want paused; body=%s", state, body)
	}
	if got := frRequireIntField(t, document, "landing_segment_id"); got != id {
		t.Errorf("pause landing_segment_id = %d, want %d", got, id)
	}
	status, document, body = frDoJSON(t, h, http.MethodPost, frTargetPath("main", "/resume"), map[string]any{
		"reason": "verification", "requested_by": "tester",
	})
	if status != http.StatusOK {
		t.Fatalf("POST train.resume after pause status = %d, body=%s, want 200", status, body)
	}
	if state, _ := document["state"].(string); state != "running" {
		t.Errorf("resume state = %q, want running; body=%s", state, body)
	}

	h.Clock().Advance(20 * time.Second)
	frSync(t, h, "main")
	if state := frDBState(t, h, id); state != "landed" {
		t.Fatalf("segment state after verification = %q, want landed", state)
	}
	eventStatus, events, problem := frGetEvents(t, h, "main", "0")
	if eventStatus != http.StatusOK {
		t.Fatalf("train.events status = %d, problem=%v", eventStatus, problem)
	}
	landedEvents := 0
	for _, event := range events.Events {
		switch event.Type {
		case "segment_landed":
			if event.SegmentID != nil && *event.SegmentID == id {
				landedEvents++
			}
		case "segment_voided", "target_changed_externally":
			t.Errorf("unexpected %s event: %+v", event.Type, event)
		}
	}
	if landedEvents != 1 {
		t.Errorf("segment_landed events for %d = %d, want 1", id, landedEvents)
	}

	status, document, body = frDoJSON(t, h, http.MethodPost, "/api/v1/trains/segments/"+strconv.FormatInt(id, 10)+"/cancel", map[string]any{
		"reason": "stop again", "requested_by": "tester",
	})
	if status != http.StatusConflict {
		t.Fatalf("POST train.cancel after landing status = %d, body=%s, want 409", status, body)
	}
	if title, _ := document["title"].(string); title != "segment already landed" {
		t.Errorf("second cancel title = %q, want segment already landed; body=%s", title, body)
	}
	if _, ok := document["landing_segment_id"]; ok {
		t.Errorf("second cancel response unexpectedly carries landing_segment_id: %s", body)
	}
}
