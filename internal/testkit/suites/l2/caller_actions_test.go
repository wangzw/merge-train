package l2

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/wangzw/merge-train/internal/testkit"
	testkitgithub "github.com/wangzw/merge-train/internal/testkit/github"
)

const callerActionsOperationBudget = 2 * time.Second

type callerActionsFixture struct {
	h        *testkit.Harness
	base     string
	ids      [4]int64
	heads    [4]string
	branches [4]string
	prs      [4]int
	wt       *testkit.Worktree
}

func prepareCallerActions(t *testing.T, opts ...testkit.Option) *callerActionsFixture {
	t.Helper()
	h := frStartHarness(t, opts...)
	base := frPrepareTarget(t, h, "main")
	wt := h.Repo().Worktree("caller-actions")
	f := &callerActionsFixture{h: h, base: base, wt: wt}
	previous := base
	for i := 0; i < 4; i++ {
		branch := fmt.Sprintf("train/main/caller-actions-%d", i+1)
		head := wt.Commit(branch, map[string]string{
			fmt.Sprintf("caller-actions/%d.txt", i+1): fmt.Sprintf("segment %d\n", i+1),
		})
		wt.Push(branch)
		id := frSubmitSegment(t, h, "main", branch, head, previous, fmt.Sprintf("caller-actions-%d", i+1))
		f.ids[i] = id
		f.heads[i] = head
		f.branches[i] = branch
		previous = head
	}
	frSync(t, h, "main")
	view := frStatus(t, h, "main")
	for i := 0; i < 4; i++ {
		segment := frFindSegment(t, view, f.ids[i])
		if segment.State != "checking" || segment.CheckPR == nil {
			t.Fatalf("segment %d during preparation = %+v, want checking with check_pr", f.ids[i], segment)
		}
		f.prs[i] = *segment.CheckPR
	}
	for _, i := range []int{1, 2} {
		runID := int64(6100 + i*10)
		frScriptFailedRun(t, h, f.heads[i], f.prs[i], runID, runID+1, runID+2, runID+3,
			fmt.Sprintf("--- FAIL: TestCallerActions%d\n", i+1))
	}
	frSync(t, h, "main")
	for _, i := range []int{1, 2} {
		if state := frDBState(t, h, f.ids[i]); state != "failed" {
			t.Fatalf("segment %d state after failure script = %q, want failed", f.ids[i], state)
		}
	}
	for _, i := range []int{0, 3} {
		if state := frDBState(t, h, f.ids[i]); state != "checking" {
			t.Fatalf("segment %d state after preparation = %q, want checking", f.ids[i], state)
		}
	}
	return f
}

type callerActionsResult struct {
	status   int
	document map[string]any
	body     []byte
	elapsed  time.Duration
	err      error
}

func callerActionsDecode(body []byte) map[string]any {
	trimmed := bytes.TrimSpace(body)
	if len(trimmed) == 0 {
		return nil
	}
	decoder := json.NewDecoder(bytes.NewReader(trimmed))
	decoder.UseNumber()
	var document map[string]any
	if err := decoder.Decode(&document); err != nil {
		return nil
	}
	return document
}

func callerActionsDo(ctx context.Context, h *testkit.Harness, method, path string, body []byte) callerActionsResult {
	var reader io.Reader
	if len(body) > 0 {
		reader = bytes.NewReader(body)
	}
	req, err := http.NewRequestWithContext(ctx, method, h.BaseURL()+path, reader)
	if err != nil {
		return callerActionsResult{err: err}
	}
	if len(body) > 0 {
		req.Header.Set("Content-Type", "application/json")
	}
	started := time.Now()
	resp, err := frHTTPClient.Do(req)
	if err != nil {
		return callerActionsResult{elapsed: time.Since(started), err: err}
	}
	data, readErr := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	elapsed := time.Since(started)
	if readErr != nil {
		return callerActionsResult{status: resp.StatusCode, elapsed: elapsed, err: readErr}
	}
	return callerActionsResult{
		status:   resp.StatusCode,
		document: callerActionsDecode(data),
		body:     data,
		elapsed:  elapsed,
	}
}

func callerActionsCall(t *testing.T, h *testkit.Harness, method, path string, payload any, budget time.Duration) callerActionsResult {
	t.Helper()
	var body []byte
	if payload != nil {
		encoded, err := json.Marshal(payload)
		if err != nil {
			t.Fatalf("encoding %s %s payload: %v", method, path, err)
		}
		body = encoded
	}
	ctx, cancel := context.WithTimeout(context.Background(), budget)
	defer cancel()
	return callerActionsDo(ctx, h, method, path, body)
}

type callerActionsAsync struct {
	done chan struct{}
	res  callerActionsResult
}

func startCallerActionsAsync(t *testing.T, h *testkit.Harness, method, path string, payload any, budget time.Duration) *callerActionsAsync {
	t.Helper()
	var body []byte
	if payload != nil {
		encoded, err := json.Marshal(payload)
		if err != nil {
			t.Fatalf("encoding %s %s payload: %v", method, path, err)
		}
		body = encoded
	}
	call := &callerActionsAsync{done: make(chan struct{})}
	go func() {
		defer close(call.done)
		ctx, cancel := context.WithTimeout(context.Background(), budget)
		defer cancel()
		call.res = callerActionsDo(ctx, h, method, path, body)
	}()
	return call
}

func (c *callerActionsAsync) wait(t *testing.T, what string) callerActionsResult {
	t.Helper()
	select {
	case <-c.done:
		return c.res
	case <-time.After(testkit.HangTimeout):
		t.Fatalf("%s did not finish within %s", what, testkit.HangTimeout)
		return callerActionsResult{}
	}
}

func callerActionsBlockFirst(h *testkit.Harness, endpoint string, point testkit.HookPoint) (entered <-chan struct{}, release func()) {
	enteredCh := make(chan struct{})
	releaseCh := make(chan struct{})
	var releaseOnce sync.Once
	release = func() { releaseOnce.Do(func() { close(releaseCh) }) }
	var blocked atomic.Bool
	h.GitHub().AbortAt(endpoint, point, func() bool {
		if !blocked.CompareAndSwap(false, true) {
			return false
		}
		close(enteredCh)
		select {
		case <-releaseCh:
		case <-time.After(testkit.HangTimeout):
		}
		return false
	})
	return enteredCh, release
}

func waitCallerActionsSignal(t *testing.T, ch <-chan struct{}, what string) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(testkit.HangTimeout):
		t.Fatalf("timed out waiting for %s", what)
	}
}

func callerActionsStatus(t *testing.T, f *callerActionsFixture) (frStatusView, map[string]any) {
	t.Helper()
	res := callerActionsCall(t, f.h, http.MethodGet, frTargetPath("main", "/status"), nil, callerActionsOperationBudget)
	if res.err != nil {
		t.Fatalf("GET train.status failed after %s: %v", res.elapsed, res.err)
	}
	if res.elapsed > callerActionsOperationBudget {
		t.Fatalf("GET train.status took %s, want within %s", res.elapsed, callerActionsOperationBudget)
	}
	if res.status != http.StatusOK {
		t.Fatalf("GET train.status status = %d, want 200, body=%s", res.status, res.body)
	}
	var view frStatusView
	if err := json.Unmarshal(res.body, &view); err != nil {
		t.Fatalf("decoding train.status response %s: %v", res.body, err)
	}
	raw := callerActionsDecode(res.body)
	return view, raw
}

func requireCallerActionOK(t *testing.T, name string, res callerActionsResult) map[string]any {
	t.Helper()
	if res.err != nil {
		t.Fatalf("%s failed after %s: %v", name, res.elapsed, res.err)
	}
	if res.elapsed > callerActionsOperationBudget {
		t.Fatalf("%s took %s, want within %s", name, res.elapsed, callerActionsOperationBudget)
	}
	if res.status != http.StatusOK {
		t.Fatalf("%s status = %d, want 200, body=%s", name, res.status, res.body)
	}
	return res.document
}

func callerActionsPerformFive(t *testing.T, f *callerActionsFixture) map[string]any {
	t.Helper()
	operations := []struct {
		name    string
		method  string
		path    string
		payload any
	}{
		{name: "pause", method: http.MethodPost, path: frTargetPath("main", "/pause"), payload: map[string]any{"reason": "maintenance", "requested_by": "ops"}},
		{name: "resume", method: http.MethodPost, path: frTargetPath("main", "/resume"), payload: map[string]any{"requested_by": "ops"}},
		{name: "accept", method: http.MethodPost, path: fmt.Sprintf("/api/v1/trains/segments/%d/accept", f.ids[1]), payload: map[string]any{"reason": "known failure", "requested_by": "ops"}},
		{name: "retry", method: http.MethodPost, path: fmt.Sprintf("/api/v1/trains/segments/%d/retry", f.ids[2]), payload: map[string]any{"requested_by": "ops"}},
		{name: "cancel", method: http.MethodPost, path: fmt.Sprintf("/api/v1/trains/segments/%d/cancel", f.ids[3]), payload: map[string]any{"reason": "drop", "requested_by": "ops"}},
	}
	var pauseDocument map[string]any
	for _, operation := range operations {
		res := callerActionsCall(t, f.h, operation.method, operation.path, operation.payload, callerActionsOperationBudget)
		document := requireCallerActionOK(t, operation.name, res)
		if operation.name == "pause" {
			pauseDocument = document
		}
	}
	view, raw := callerActionsStatus(t, f)
	if paused, ok := raw["paused"]; !ok || paused != false {
		t.Fatalf("train.status paused = %#v, want false", paused)
	}
	second := frFindSegment(t, view, f.ids[1])
	if second.State != "passed" {
		t.Errorf("second segment state after actions = %q, want passed", second.State)
	}
	third := frFindSegment(t, view, f.ids[2])
	if third.State != "checking" {
		t.Errorf("third segment state after actions = %q, want checking", third.State)
	}
	for _, segment := range view.Segments {
		if segment.SegmentID == f.ids[3] {
			t.Errorf("fourth segment %d still in open segments after cancel: %+v", f.ids[3], segment)
		}
	}
	return pauseDocument
}

// TestCallerActionsWhileGitHubIsSlow checks pause, resume, accept, retry and cancel return within 2s while GitHub requests are blocked or rate limited.
func TestCallerActionsWhileGitHubIsSlow(t *testing.T) {
	t.Run("tick reads target head", func(t *testing.T) {
		f := prepareCallerActions(t)
		entered, release := callerActionsBlockFirst(f.h, "GET /repos/{owner}/{repo}/git/ref/heads/main", testkitgithub.HookBefore)
		t.Cleanup(release)
		background := startCallerActionsAsync(t, f.h, http.MethodPost, frTargetPath("main", "/sync"), nil, testkit.HangTimeout)
		defer func() {
			release()
			background.wait(t, "background train.sync")
		}()
		waitCallerActionsSignal(t, entered, "tick target head read hook")
		callerActionsPerformFive(t, f)
		release()
		res := background.wait(t, "background train.sync")
		if res.err != nil || res.status != http.StatusOK {
			t.Fatalf("background train.sync status=%d err=%v body=%s", res.status, res.err, res.body)
		}
		f.h.WaitIdle()
	})

	t.Run("submit reads branch head", func(t *testing.T) {
		f := prepareCallerActions(t)
		fifthBranch := "train/main/caller-actions-5"
		fifthHead := f.wt.Commit(fifthBranch, map[string]string{"caller-actions/5.txt": "segment 5\n"})
		f.wt.Push(fifthBranch)
		endpoint := "GET /repos/example/project/git/ref/heads/" + fifthBranch
		entered, release := callerActionsBlockFirst(f.h, endpoint, testkitgithub.HookBefore)
		t.Cleanup(release)
		payload := map[string]any{
			"target":       "main",
			"branch":       fifthBranch,
			"head":         fifthHead,
			"base":         f.heads[3],
			"tag":          "caller-actions-5",
			"requested_by": "session-a",
		}
		background := startCallerActionsAsync(t, f.h, http.MethodPost, "/api/v1/trains/submit", payload, testkit.HangTimeout)
		defer func() {
			release()
			background.wait(t, "background train.submit")
		}()
		waitCallerActionsSignal(t, entered, "submit branch head read hook")
		callerActionsPerformFive(t, f)
		release()
		res := background.wait(t, "background train.submit")
		if res.err != nil {
			t.Fatalf("background train.submit failed after %s: %v", res.elapsed, res.err)
		}
		if res.status != http.StatusConflict {
			t.Fatalf("background train.submit status = %d, want 409, body=%s", res.status, res.body)
		}
		if title, _ := res.document["title"].(string); title != "base is stale" {
			t.Fatalf("background train.submit title = %q, want base is stale, body=%s", title, res.body)
		}
		f.h.WaitIdle()
	})

	t.Run("landing push", func(t *testing.T) {
		f := prepareCallerActions(t)
		frScriptPassedRun(t, f.h, f.heads[0], f.prs[0], 6301, 6302, 6303)
		entered, release := callerActionsBlockFirst(f.h, "PATCH /repos/{owner}/{repo}/git/refs/heads/main", testkitgithub.HookAfter)
		t.Cleanup(release)
		background := startCallerActionsAsync(t, f.h, http.MethodPost, frTargetPath("main", "/sync"), nil, testkit.HangTimeout)
		defer func() {
			release()
			background.wait(t, "background train.sync")
		}()
		waitCallerActionsSignal(t, entered, "landing push hook")
		pauseDocument := callerActionsPerformFive(t, f)
		if got := frRequireIntField(t, pauseDocument, "landing_segment_id"); got != f.ids[0] {
			t.Errorf("pause landing_segment_id = %d, want %d", got, f.ids[0])
		}
		cancelFirst := callerActionsCall(t, f.h, http.MethodPost,
			fmt.Sprintf("/api/v1/trains/segments/%d/cancel", f.ids[0]),
			map[string]any{"reason": "stop", "requested_by": "ops"}, callerActionsOperationBudget)
		if cancelFirst.err != nil {
			t.Fatalf("cancel landing segment failed after %s: %v", cancelFirst.elapsed, cancelFirst.err)
		}
		if cancelFirst.elapsed > callerActionsOperationBudget {
			t.Fatalf("cancel landing segment took %s, want within %s", cancelFirst.elapsed, callerActionsOperationBudget)
		}
		if cancelFirst.status != http.StatusConflict {
			t.Fatalf("cancel landing segment status = %d, want 409, body=%s", cancelFirst.status, cancelFirst.body)
		}
		if got := frRequireIntField(t, cancelFirst.document, "landing_segment_id"); got != f.ids[0] {
			t.Errorf("cancel landing_segment_id = %d, want %d", got, f.ids[0])
		}
		release()
		res := background.wait(t, "background train.sync")
		if res.err != nil || res.status != http.StatusOK {
			t.Fatalf("background train.sync status=%d err=%v body=%s", res.status, res.err, res.body)
		}
		frSync(t, f.h, "main")
		status, events, problem := frGetEvents(t, f.h, "main", "0")
		if status != http.StatusOK {
			t.Fatalf("train.events status = %d, problem=%v", status, problem)
		}
		landedFirst := 0
		voidedFirst := 0
		external := 0
		for _, event := range events.Events {
			if event.Type == "target_changed_externally" {
				external++
			}
			if event.SegmentID == nil {
				continue
			}
			if *event.SegmentID != f.ids[0] {
				continue
			}
			switch event.Type {
			case "segment_landed":
				landedFirst++
			case "segment_voided":
				voidedFirst++
			}
		}
		if landedFirst != 1 {
			t.Errorf("first segment segment_landed events = %d, want 1; events = %+v", landedFirst, events.Events)
		}
		if voidedFirst != 0 {
			t.Errorf("first segment segment_voided events = %d, want 0; events = %+v", voidedFirst, events.Events)
		}
		if external != 0 {
			t.Errorf("target_changed_externally events = %d, want 0; events = %+v", external, events.Events)
		}
	})

	t.Run("rate limit exhausted", func(t *testing.T) {
		const targetHeadPath = "/repos/example/project/git/ref/heads/main"
		f := prepareCallerActions(t, testkit.WithConfigOverride("train.cleanup-interval", "24h"))
		resetAt := time.Unix(f.h.Clock().Now().UTC().Add(time.Hour).Unix(), 0)
		f.h.GitHub().Inject(testkit.Fault{
			Endpoint: "GET /repos/example/project/git/ref/heads/main",
			Status:   http.StatusForbidden,
			Body:     `{"message":"API rate limit exceeded"}`,
			Headers: map[string]string{
				"X-RateLimit-Limit":     "5000",
				"X-RateLimit-Remaining": "0",
				"X-RateLimit-Reset":     strconv.FormatInt(resetAt.Unix(), 10),
			},
			Times: 1,
		})
		first := callerActionsCall(t, f.h, http.MethodPost, frTargetPath("main", "/sync"), nil, 10*time.Second)
		if first.err != nil {
			t.Fatalf("first train.sync failed after %s: %v", first.elapsed, first.err)
		}
		if first.status != http.StatusServiceUnavailable {
			t.Fatalf("first train.sync status = %d, want 503, body=%s", first.status, first.body)
		}
		beforeWaiters := f.h.Clock().WaitersAt(resetAt)
		if beforeWaiters != 0 {
			t.Fatalf("waiters at rate limit reset %s before background sync = %d, want 0", resetAt, beforeWaiters)
		}
		targetGetsBefore := tickReadsBranchRequests(f.h, targetHeadPath)
		background := startCallerActionsAsync(t, f.h, http.MethodPost, frTargetPath("main", "/sync"), nil, testkit.HangTimeout)
		defer func() {
			f.h.Clock().Advance(2 * time.Hour)
			background.wait(t, "rate-limited background train.sync")
		}()
		waitCtx, cancelWait := context.WithTimeout(context.Background(), testkit.HangTimeout)
		defer cancelWait()
		if err := f.h.Clock().WaitForWaiters(waitCtx, resetAt, beforeWaiters+1); err != nil {
			t.Fatalf("second train.sync did not wait for rate limit reset %s: %v", resetAt, err)
		}
		if got := f.h.Clock().WaitersAt(resetAt); got != beforeWaiters+1 {
			t.Fatalf("waiters at rate limit reset %s after background sync = %d, want %d", resetAt, got, beforeWaiters+1)
		}
		select {
		case <-background.done:
			t.Fatal("rate-limited background train.sync finished before rate limit reset advanced")
		default:
		}
		if got := tickReadsBranchRequests(f.h, targetHeadPath); got != targetGetsBefore {
			t.Fatalf("target head GET requests before rate limit reset advanced = %d, want %d", got, targetGetsBefore)
		}
		callerActionsPerformFive(t, f)
		f.h.Clock().Advance(2 * time.Hour)
		_ = background.wait(t, "rate-limited background train.sync")
		f.h.Stop()
	})
}
