package l3

import (
	"bytes"
	"database/sql"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/wangzw/merge-train/internal/testkit"
)

const (
	crashOwner       = "example"
	crashRepo        = "project"
	crashSyncPath    = "/api/v1/trains/main/sync"
	crashStatusPath  = "/api/v1/trains/main/status"
	crashEventsPath  = "/api/v1/trains/main/events"
	crashSubmitPath  = "/api/v1/trains/submit"
	crashPollTimeout = testkit.HangTimeout
	crashPollStep    = 10 * time.Millisecond
	crashDelayedWait = 15 * time.Second
)

var crashHTTPClient = &http.Client{
	Timeout:   testkit.HangTimeout,
	Transport: &http.Transport{Proxy: nil},
}

type crashRun struct {
	t          *testing.T
	h          *testkit.Harness
	before     string
	beforeKeys []crashEventKey
}

type crashEventKey struct {
	ID   int64
	Type string
}

type crashStatus struct {
	Target     string               `json:"target"`
	TargetHead string               `json:"target_head"`
	NextBase   string               `json:"next_base"`
	Cursor     int64                `json:"cursor"`
	Segments   []crashSegmentStatus `json:"segments"`
}

type crashSegmentStatus struct {
	SegmentID int64  `json:"segment_id"`
	State     string `json:"state"`
	CheckPR   *int   `json:"check_pr"`
	Base      string `json:"base"`
	Head      string `json:"head"`
}

type crashTargetSnapshot struct {
	TargetHead     string
	NextBase       string
	LastLandedHead string
	LastCursor     int64
}

type crashSegmentRow struct {
	ID      int64
	State   string
	Base    string
	Head    string
	Branch  string
	CheckPR sql.NullInt64
	Ended   sql.NullString
	Why     string
}

type crashActionRow struct {
	ID       int64
	Target   string
	Kind     string
	Status   string
	Intent   string
	Result   string
	Finished sql.NullString
}

type crashPull struct {
	Number int    `json:"number"`
	State  string `json:"state"`
	Head   struct {
		Ref string `json:"ref"`
		SHA string `json:"sha"`
	} `json:"head"`
	Base struct {
		Ref string `json:"ref"`
	} `json:"base"`
}

type crashHookSpec struct {
	method   string
	endpoint string
	point    testkit.HookPoint
}

const (
	crashHookPointBefore = testkit.HookPoint(0)
	crashHookPointAfter  = testkit.HookPoint(1)
)

var crashHookSpecs = map[testkit.Hook]crashHookSpec{
	testkit.HookAfterLandIntent:          {http.MethodPatch, crashRefsPath("main"), crashHookPointBefore},
	testkit.HookAfterRefUpdate:           {http.MethodPatch, crashRefsPath("main"), crashHookPointAfter},
	testkit.HookBeforeCheckRequestCreate: {http.MethodPost, crashPullsPath(), crashHookPointBefore},
	testkit.HookAfterCheckRequestCreate:  {http.MethodPost, crashPullsPath(), crashHookPointAfter},
	testkit.HookAfterCancelIntent:        {http.MethodPost, crashRunActionPath(700, "cancel"), crashHookPointBefore},
	testkit.HookAfterRerunIntent:         {http.MethodPost, crashRunActionPath(900, "rerun-failed-jobs"), crashHookPointBefore},
	testkit.HookAfterRerunApplied:        {http.MethodPost, crashRunActionPath(900, "rerun-failed-jobs"), crashHookPointAfter},
	testkit.HookBeforeCloseCheckRequest:  {http.MethodPatch, crashPullPath(1), crashHookPointBefore},
	testkit.HookAfterCloseCheckRequest:   {http.MethodPatch, crashPullPath(1), crashHookPointAfter},
	testkit.HookBeforeDeleteBranch:       {http.MethodDelete, crashRefsPath("train/main/seg1"), crashHookPointBefore},
	testkit.HookAfterDeleteBranch:        {http.MethodDelete, crashRefsPath("train/main/seg1"), crashHookPointAfter},
}

func crashRefPath(branch string) string {
	return "/repos/" + crashOwner + "/" + crashRepo + "/git/ref/heads/" + branch
}

func crashRefsPath(branch string) string {
	return "/repos/" + crashOwner + "/" + crashRepo + "/git/refs/heads/" + branch
}

func crashPullsPath() string {
	return "/repos/" + crashOwner + "/" + crashRepo + "/pulls"
}

func crashPullPath(number int) string {
	return crashPullsPath() + "/" + strconv.Itoa(number)
}

func crashRunActionPath(runID int64, action string) string {
	return fmt.Sprintf("/repos/%s/%s/actions/runs/%d/%s", crashOwner, crashRepo, runID, action)
}

func crashWorkflowRunPath(runID int64) string {
	return fmt.Sprintf("/repos/%s/%s/actions/runs/%d", crashOwner, crashRepo, runID)
}

func crashHTTPRequest(method, target string, payload any) (int, []byte, error) {
	var body []byte
	if payload != nil {
		encoded, err := json.Marshal(payload)
		if err != nil {
			return 0, nil, fmt.Errorf("encoding request body: %w", err)
		}
		body = encoded
	}
	var reader io.Reader
	if body != nil {
		reader = bytes.NewReader(body)
	}
	request, err := http.NewRequest(method, target, reader)
	if err != nil {
		return 0, nil, err
	}
	if body != nil {
		request.Header.Set("Content-Type", "application/json")
	}
	response, err := crashHTTPClient.Do(request)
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

func newCrashRun(t *testing.T, extra ...testkit.Option) (*crashRun, string) {
	t.Helper()
	options := []testkit.Option{
		testkit.WithTier(testkit.TierL3),
		testkit.WithRepoFixture("linear"),
		testkit.WithGitHubToken("crash-recovery-token"),
		testkit.WithTimeout(testkit.HangTimeout),
		testkit.WithConfigOverride("train.poll-interval", time.Hour),
		testkit.WithConfigOverride("train.failure-timeout", time.Hour),
	}
	options = append(options, extra...)
	h := testkit.NewHarness(t, options...)
	c := &crashRun{t: t, h: h}
	h.Start()
	base, ok := h.Repo().RemoteHead("main")
	if !ok || base == "" {
		c.fatalf("remote main head = %q (exists=%t), want commit", base, ok)
	}
	h.GitHub().SetProtection("main", testkit.RequiredCheck{Context: "unit", AppID: 1})
	h.GitHub().SetChecks(base, testkit.CheckRun{
		ID: 100, Name: "unit", AppID: 1, Status: "completed", Conclusion: "success", CheckSuiteID: 1000,
	})
	c.syncOK()
	snapshot := c.targetRow()
	if snapshot.TargetHead != base || snapshot.NextBase != base || snapshot.LastLandedHead != base {
		c.fatalf("initial target snapshot = %+v, want head/next_base/last_landed_head %s", snapshot, base)
	}
	return c, base
}

func (c *crashRun) fatalf(format string, args ...any) {
	c.t.Helper()
	reason := fmt.Sprintf(format, args...)
	after := crashTails(c.h)
	if c.before == "" {
		c.t.Fatalf("%s\n== requests and events tail ==\n%s", reason, after)
		return
	}
	c.t.Fatalf("%s\n== requests and events tail before crash ==\n%s\n== requests and events tail at failure ==\n%s",
		reason, c.before, after)
}

func (c *crashRun) require(cond bool, format string, args ...any) {
	c.t.Helper()
	if !cond {
		c.fatalf(format, args...)
	}
}

func (c *crashRun) capture() {
	c.t.Helper()
	c.before = crashTails(c.h)
	c.beforeKeys = crashStoredEventKeys(c.h)
}

func (c *crashRun) eventually(desc string, cond func() bool) {
	c.t.Helper()
	c.eventuallyFor(crashPollTimeout, desc, cond)
}

func (c *crashRun) eventuallyFor(timeout time.Duration, desc string, cond func() bool) {
	c.t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		if cond() {
			return
		}
		if !time.Now().Before(deadline) {
			c.fatalf("timed out after %s waiting for %s", timeout, desc)
		}
		time.Sleep(crashPollStep)
	}
}

func (c *crashRun) request(method, target string, payload any) (int, []byte) {
	c.t.Helper()
	status, body, err := crashHTTPRequest(method, target, payload)
	if err != nil {
		c.fatalf("%s %s: %v", method, target, err)
	}
	return status, body
}

func (c *crashRun) syncOK() {
	c.t.Helper()
	status, body := c.request(http.MethodPost, c.h.BaseURL()+crashSyncPath, nil)
	if status != http.StatusOK {
		c.fatalf("train.sync status = %d, want 200; body=%s", status, body)
	}
}

func (c *crashRun) triggerSyncAsync() <-chan error {
	c.t.Helper()
	target := c.h.BaseURL() + crashSyncPath
	done := make(chan error, 1)
	go func() {
		_, _, err := crashHTTPRequest(http.MethodPost, target, nil)
		done <- err
	}()
	return done
}

func (c *crashRun) triggerCancelAsync(segmentID int64) <-chan error {
	c.t.Helper()
	target := fmt.Sprintf("%s/api/v1/trains/segments/%d/cancel", c.h.BaseURL(), segmentID)
	done := make(chan error, 1)
	go func() {
		_, _, err := crashHTTPRequest(http.MethodPost, target, map[string]any{
			"reason":       "crash recovery cancel",
			"requested_by": "ops",
		})
		done <- err
	}()
	return done
}

func (c *crashRun) triggerRetryAsync(segmentID int64) <-chan error {
	c.t.Helper()
	target := fmt.Sprintf("%s/api/v1/trains/segments/%d/retry", c.h.BaseURL(), segmentID)
	done := make(chan error, 1)
	go func() {
		_, _, err := crashHTTPRequest(http.MethodPost, target, map[string]any{
			"requested_by": "ops",
		})
		done <- err
	}()
	return done
}

func (c *crashRun) drain(done <-chan error) {
	c.t.Helper()
	select {
	case <-done:
	case <-time.After(crashPollTimeout):
		c.fatalf("crashed request did not return within %s", crashPollTimeout)
	}
}

func (c *crashRun) waitIdle() {
	c.t.Helper()
	c.syncOK()
	c.eventually("pending actions drained", func() bool {
		count, err := c.pendingActionCount()
		return err == nil && count == 0
	})
}

func (c *crashRun) restart() {
	c.t.Helper()
	fake := c.h.GitHub()
	repo := c.h.Repo()
	projectDir := c.h.ProjectDir()
	baseURL := c.h.BaseURL()
	c.h.Restart()
	if c.h.GitHub() != fake {
		c.fatalf("Restart replaced fake GitHub")
	}
	if c.h.Repo() != repo {
		c.fatalf("Restart replaced sandbox repository")
	}
	if c.h.ProjectDir() != projectDir {
		c.fatalf("Restart changed project directory to %q, want %q", c.h.ProjectDir(), projectDir)
	}
	if got := c.h.BaseURL(); got != baseURL {
		c.fatalf("BaseURL after Restart = %q, want %q", got, baseURL)
	}
}

func (c *crashRun) requireEventPrefix() {
	c.t.Helper()
	events := c.events()
	c.require(len(events) >= len(c.beforeKeys),
		"events after restart = %d, fewer than %d before crash", len(events), len(c.beforeKeys))
	for i, key := range c.beforeKeys {
		if events[i].ID != key.ID || events[i].Type != key.Type {
			c.fatalf("event %d after restart = #%d %s, want pre-crash #%d %s", i, events[i].ID, events[i].Type, key.ID, key.Type)
		}
	}
}

func (c *crashRun) status() crashStatus {
	c.t.Helper()
	status, body := c.request(http.MethodGet, c.h.BaseURL()+crashStatusPath, nil)
	if status != http.StatusOK {
		c.fatalf("train.status status = %d, want 200; body=%s", status, body)
	}
	var out crashStatus
	if err := json.Unmarshal(body, &out); err != nil {
		c.fatalf("decoding train.status response %s: %v", body, err)
	}
	return out
}

func (c *crashRun) events() []testkit.Event {
	c.t.Helper()
	var all []testkit.Event
	since := int64(0)
	for {
		target := c.h.BaseURL() + crashEventsPath + "?since=" + strconv.FormatInt(since, 10) + "&limit=1000"
		status, body := c.request(http.MethodGet, target, nil)
		if status != http.StatusOK {
			c.fatalf("train.events status = %d, want 200; body=%s", status, body)
		}
		var page struct {
			Events     []testkit.Event `json:"events"`
			NextCursor int64           `json:"next_cursor"`
			HasMore    bool            `json:"has_more"`
		}
		if err := json.Unmarshal(body, &page); err != nil {
			c.fatalf("decoding train.events response %s: %v", body, err)
		}
		all = append(all, page.Events...)
		if !page.HasMore {
			return all
		}
		if page.NextCursor <= since {
			c.fatalf("train.events cursor did not advance: since=%d next=%d", since, page.NextCursor)
		}
		since = page.NextCursor
	}
}

func (c *crashRun) submit(base, session, branch string) (int64, string) {
	c.t.Helper()
	worktree := c.h.Repo().Worktree("crash-" + session)
	fileName := "crash/" + strings.ReplaceAll(session, "/", "-") + ".txt"
	head := worktree.Commit(branch, map[string]string{fileName: session + "\n"})
	worktree.Push(branch)
	return c.submitHead(base, branch, head, session), head
}

func (c *crashRun) submitHead(base, branch, head, tag string) int64 {
	c.t.Helper()
	status, body := c.request(http.MethodPost, c.h.BaseURL()+crashSubmitPath, map[string]any{
		"target":       "main",
		"branch":       branch,
		"head":         head,
		"base":         base,
		"tag":          tag,
		"requested_by": "crash-test",
	})
	if status != http.StatusOK {
		c.fatalf("train.submit %s status = %d, want 200; body=%s", branch, status, body)
	}
	var submitted struct {
		SegmentID int64 `json:"segment_id"`
	}
	if err := json.Unmarshal(body, &submitted); err != nil {
		c.fatalf("decoding train.submit response %s: %v", body, err)
	}
	if submitted.SegmentID <= 0 {
		c.fatalf("train.submit %s returned segment_id %d, body=%s", branch, submitted.SegmentID, body)
	}
	return submitted.SegmentID
}

func (c *crashRun) prepareChecking(base, session, branch string) (int64, string, int) {
	c.t.Helper()
	segmentID, head := c.submit(base, session, branch)
	c.syncOK()
	var pr int
	c.eventually("segment checking with a check request", func() bool {
		row, err := c.segmentRow(segmentID)
		if err != nil || row.State != "checking" || !row.CheckPR.Valid || row.CheckPR.Int64 <= 0 {
			return false
		}
		pr = int(row.CheckPR.Int64)
		return true
	})
	return segmentID, head, pr
}

func (c *crashRun) preparePassedReady(base, session, branch string) (int64, string, int) {
	c.t.Helper()
	segmentID, head, pr := c.prepareChecking(base, session, branch)
	c.h.GitHub().SetChecks(head, testkit.CheckRun{
		ID: 800, Name: "unit", AppID: 1, Status: "completed", Conclusion: "success", CheckSuiteID: 8000,
	})
	return segmentID, head, pr
}

func (c *crashRun) prepareCheckingWithRun(base, session, branch string) (int64, string, int, int64) {
	c.t.Helper()
	segmentID, head, pr := c.prepareChecking(base, session, branch)
	const runID int64 = 700
	c.h.GitHub().SetChecks(head, testkit.CheckRun{
		ID: 700, Name: "unit", AppID: 1, Status: "in_progress", CheckSuiteID: 7000,
	})
	c.h.GitHub().SetWorkflowRuns(testkit.WorkflowRun{
		ID: runID, Name: "ci", Event: "pull_request", Status: "in_progress",
		HeadSHA: head, CheckSuiteID: 7000, RunAttempt: 1,
		URL: "https://example.test/runs/700", PullRequests: []int{pr},
	})
	c.h.GitHub().SetJobs(runID, testkit.Job{
		ID: 7001, RunID: runID, Name: "unit", Status: "in_progress",
	})
	c.syncOK()
	c.eventually("in-progress workflow run recorded", func() bool {
		var count int
		err := c.h.ReadOnlyDB().QueryRow(
			"SELECT COUNT(*) FROM runs WHERE segment_id = ? AND github_run_id = ?", segmentID, runID,
		).Scan(&count)
		return err == nil && count == 1
	})
	return segmentID, head, pr, runID
}

func (c *crashRun) prepareFailed(base, session, branch string) (int64, string, int, int64) {
	c.t.Helper()
	segmentID, head, pr := c.prepareChecking(base, session, branch)
	const runID int64 = 900
	c.h.GitHub().SetChecks(head, testkit.CheckRun{
		ID: 900, Name: "unit", AppID: 1, Status: "completed", Conclusion: "failure",
		CheckSuiteID: 9000, DetailsURL: "https://example.test/checks/900",
	})
	c.h.GitHub().SetWorkflowRuns(testkit.WorkflowRun{
		ID: runID, Name: "ci", Event: "pull_request", Status: "completed", Conclusion: "failure",
		HeadSHA: head, CheckSuiteID: 9000, RunAttempt: 1,
		URL: "https://example.test/runs/900", PullRequests: []int{pr},
	})
	c.h.GitHub().SetJobs(runID, testkit.Job{
		ID: 9001, RunID: runID, Name: "unit", Status: "completed", Conclusion: "failure",
		URL: "https://example.test/jobs/9001",
	})
	c.h.GitHub().SetJobLog(9001, "    --- FAIL: TestCrashRecovery (0.00s)\n")
	c.syncOK()
	c.eventually("segment failed", func() bool {
		row, err := c.segmentRow(segmentID)
		return err == nil && row.State == "failed"
	})
	return segmentID, head, pr, runID
}

func (c *crashRun) targetRow() crashTargetSnapshot {
	c.t.Helper()
	var out crashTargetSnapshot
	err := c.h.ReadOnlyDB().QueryRow(
		"SELECT target_head, next_base, last_landed_head, last_cursor FROM targets WHERE target = ?", "main",
	).Scan(&out.TargetHead, &out.NextBase, &out.LastLandedHead, &out.LastCursor)
	if err != nil {
		c.fatalf("reading target snapshot: %v", err)
	}
	return out
}

func (c *crashRun) segmentRow(id int64) (crashSegmentRow, error) {
	var row crashSegmentRow
	err := c.h.ReadOnlyDB().QueryRow(
		"SELECT id, state, base, head, branch, check_pr, CAST(ended AS TEXT), why FROM segments WHERE id = ?", id,
	).Scan(&row.ID, &row.State, &row.Base, &row.Head, &row.Branch, &row.CheckPR, &row.Ended, &row.Why)
	return row, err
}

func (c *crashRun) mustSegmentRow(id int64) crashSegmentRow {
	c.t.Helper()
	row, err := c.segmentRow(id)
	if err != nil {
		c.fatalf("reading segment %d: %v", id, err)
	}
	return row
}

func (c *crashRun) actionRows() []crashActionRow {
	c.t.Helper()
	rows, err := c.h.ReadOnlyDB().Query(
		"SELECT id, target, kind, status, intent, result, CAST(finished AS TEXT) FROM actions ORDER BY id ASC",
	)
	if err != nil {
		c.fatalf("querying actions: %v", err)
	}
	defer func() { _ = rows.Close() }()
	var out []crashActionRow
	for rows.Next() {
		var row crashActionRow
		if err := rows.Scan(&row.ID, &row.Target, &row.Kind, &row.Status, &row.Intent, &row.Result, &row.Finished); err != nil {
			c.fatalf("scanning action: %v", err)
		}
		out = append(out, row)
	}
	if err := rows.Err(); err != nil {
		c.fatalf("iterating actions: %v", err)
	}
	return out
}

func (c *crashRun) pendingActionCount() (int, error) {
	var count int
	err := c.h.ReadOnlyDB().QueryRow("SELECT COUNT(*) FROM actions WHERE status = 'pending'").Scan(&count)
	return count, err
}

func (c *crashRun) requests(method, path string) []testkit.Request {
	out := []testkit.Request{}
	for _, request := range c.h.GitHub().Requests() {
		if request.Method == method && request.Path == path {
			out = append(out, request)
		}
	}
	return out
}

func (c *crashRun) pulls(branch, state string) []crashPull {
	c.t.Helper()
	query := url.Values{}
	query.Set("state", state)
	query.Set("head", crashOwner+":"+branch)
	target := c.h.GitHub().URL() + crashPullsPath() + "?" + query.Encode()
	status, body, err := crashHTTPRequest(http.MethodGet, target, nil)
	if err != nil {
		c.fatalf("listing pull requests for %s: %v", branch, err)
	}
	if status != http.StatusOK {
		c.fatalf("listing pull requests for %s status = %d; body=%s", branch, status, body)
	}
	var out []crashPull
	if err := json.Unmarshal(body, &out); err != nil {
		c.fatalf("decoding pull requests for %s: %v", branch, err)
	}
	return out
}

func (c *crashRun) fakeRunAttempt(runID int64) int {
	c.t.Helper()
	status, body, err := crashHTTPRequest(http.MethodGet, c.h.GitHub().URL()+crashWorkflowRunPath(runID), nil)
	if err != nil {
		c.fatalf("reading fake workflow run %d: %v", runID, err)
	}
	if status != http.StatusOK {
		c.fatalf("reading fake workflow run %d status = %d; body=%s", runID, status, body)
	}
	var run struct {
		RunAttempt int `json:"run_attempt"`
	}
	if err := json.Unmarshal(body, &run); err != nil {
		c.fatalf("decoding fake workflow run %d: %v", runID, err)
	}
	return run.RunAttempt
}

func (c *crashRun) armHook(hook testkit.Hook) <-chan struct{} {
	c.t.Helper()
	spec, ok := crashHookSpecs[hook]
	if !ok {
		c.fatalf("unknown hook %q", hook)
	}
	c.h.Kill(hook)
	fired := make(chan struct{})
	var once sync.Once
	c.h.GitHub().KillAt(spec.method+" "+spec.endpoint, spec.point, func() {
		once.Do(func() { close(fired) })
	})
	return fired
}

func (c *crashRun) awaitHook(fired <-chan struct{}, hook testkit.Hook) {
	c.t.Helper()
	select {
	case <-fired:
	case <-time.After(crashPollTimeout):
		c.fatalf("hook %s did not fire within %s", hook, crashPollTimeout)
	}
}

func (c *crashRun) waitRequestStatus(method, path string, want int) {
	c.t.Helper()
	c.eventually(fmt.Sprintf("%s %s status %d recorded", method, path, want), func() bool {
		requests := c.requests(method, path)
		return len(requests) > 0 && requests[len(requests)-1].Status == want
	})
}

func (c *crashRun) fakeRunState(runID int64) (string, string) {
	c.t.Helper()
	status, body, err := crashHTTPRequest(http.MethodGet, c.h.GitHub().URL()+crashWorkflowRunPath(runID), nil)
	if err != nil {
		c.fatalf("reading fake workflow run %d: %v", runID, err)
	}
	if status != http.StatusOK {
		c.fatalf("reading fake workflow run %d status = %d; body=%s", runID, status, body)
	}
	var run struct {
		Status     string `json:"status"`
		Conclusion string `json:"conclusion"`
	}
	if err := json.Unmarshal(body, &run); err != nil {
		c.fatalf("decoding fake workflow run %d: %v", runID, err)
	}
	return run.Status, run.Conclusion
}

func crashTails(h *testkit.Harness) string {
	var b strings.Builder
	b.WriteString("-- events tail (ascending) --\n")
	writeCrashEventsTail(&b, h)
	b.WriteString("-- fake GitHub requests tail (ascending) --\n")
	writeCrashRequestsTail(&b, h)
	b.WriteString("-- actions tail --\n")
	writeCrashActionsTail(&b, h)
	b.WriteString("-- target and segments --\n")
	writeCrashStateTail(&b, h)
	return b.String()
}

func writeCrashEventsTail(b *strings.Builder, h *testkit.Harness) {
	var lines []string
	rows, err := h.ReadOnlyDB().Query("SELECT id, type, payload FROM events ORDER BY id DESC LIMIT 20")
	if err != nil {
		fmt.Fprintf(b, "events query failed: %v\n", err)
	} else {
		for rows.Next() {
			var id int64
			var typ, payload string
			if err := rows.Scan(&id, &typ, &payload); err != nil {
				lines = append(lines, fmt.Sprintf("event scan failed: %v", err))
				break
			}
			lines = append(lines, fmt.Sprintf("event #%d %s payload=%s", id, typ, crashTruncate(payload, 400)))
		}
		if err := rows.Err(); err != nil {
			lines = append(lines, fmt.Sprintf("events iteration failed: %v", err))
		}
		_ = rows.Close()
	}
	if len(lines) == 0 {
		b.WriteString("(none)\n")
		return
	}
	for i, j := 0, len(lines)-1; i < j; i, j = i+1, j-1 {
		lines[i], lines[j] = lines[j], lines[i]
	}
	for _, line := range lines {
		b.WriteString(line)
		b.WriteByte('\n')
	}
}

func writeCrashRequestsTail(b *strings.Builder, h *testkit.Harness) {
	fake := h.GitHub()
	if fake == nil {
		b.WriteString("(fake GitHub not configured)\n")
		return
	}
	requests := fake.Requests()
	start := 0
	if len(requests) > 20 {
		start = len(requests) - 20
	}
	if start == len(requests) {
		b.WriteString("(none)\n")
		return
	}
	for _, request := range requests[start:] {
		fmt.Fprintf(b, "#%d %s %s -> %d route=%s modelled=%t",
			request.Seq, request.Method, request.Path, request.Status, request.Route, request.Modelled)
		if len(request.Body) > 0 {
			fmt.Fprintf(b, " body=%s", crashTruncate(string(request.Body), 200))
		}
		b.WriteByte('\n')
	}
}

func writeCrashActionsTail(b *strings.Builder, h *testkit.Harness) {
	var lines []string
	rows, err := h.ReadOnlyDB().Query(
		"SELECT id, kind, status, result FROM actions ORDER BY id DESC LIMIT 20",
	)
	if err != nil {
		fmt.Fprintf(b, "actions query failed: %v\n", err)
	} else {
		for rows.Next() {
			var id int64
			var kind, status, result string
			if err := rows.Scan(&id, &kind, &status, &result); err != nil {
				lines = append(lines, fmt.Sprintf("action scan failed: %v", err))
				break
			}
			lines = append(lines, fmt.Sprintf("action #%d kind=%s status=%s result=%s",
				id, kind, status, crashTruncate(result, 200)))
		}
		if err := rows.Err(); err != nil {
			lines = append(lines, fmt.Sprintf("actions iteration failed: %v", err))
		}
		_ = rows.Close()
	}
	if len(lines) == 0 {
		b.WriteString("(none)\n")
		return
	}
	for i, j := 0, len(lines)-1; i < j; i, j = i+1, j-1 {
		lines[i], lines[j] = lines[j], lines[i]
	}
	for _, line := range lines {
		b.WriteString(line)
		b.WriteByte('\n')
	}
}

func writeCrashStateTail(b *strings.Builder, h *testkit.Harness) {
	var target, head, nextBase, lastLanded string
	var cursor int64
	if err := h.ReadOnlyDB().QueryRow(
		"SELECT target, target_head, next_base, last_landed_head, last_cursor FROM targets WHERE target = ?", "main",
	).Scan(&target, &head, &nextBase, &lastLanded, &cursor); err != nil {
		fmt.Fprintf(b, "target query failed: %v\n", err)
	} else {
		fmt.Fprintf(b, "target=%s head=%s next_base=%s last_landed=%s cursor=%d\n",
			target, head, nextBase, lastLanded, cursor)
	}
	rows, err := h.ReadOnlyDB().Query(
		"SELECT id, state, check_pr, CAST(ended AS TEXT) FROM segments ORDER BY id ASC",
	)
	if err != nil {
		fmt.Fprintf(b, "segments query failed: %v\n", err)
		return
	}
	defer func() { _ = rows.Close() }()
	for rows.Next() {
		var id int64
		var state string
		var pr sql.NullInt64
		var ended sql.NullString
		if err := rows.Scan(&id, &state, &pr, &ended); err != nil {
			fmt.Fprintf(b, "segment scan failed: %v\n", err)
			return
		}
		fmt.Fprintf(b, "segment=%d state=%s check_pr=%v ended=%v\n", id, state, pr, ended)
	}
}

func crashStoredEventKeys(h *testkit.Harness) []crashEventKey {
	rows, err := h.ReadOnlyDB().Query("SELECT id, type FROM events ORDER BY id ASC")
	if err != nil {
		return nil
	}
	defer func() { _ = rows.Close() }()
	var out []crashEventKey
	for rows.Next() {
		var key crashEventKey
		if err := rows.Scan(&key.ID, &key.Type); err != nil {
			return out
		}
		out = append(out, key)
	}
	return out
}

func crashStoredEventTypes(h *testkit.Harness) []string {
	keys := crashStoredEventKeys(h)
	out := make([]string, len(keys))
	for i, key := range keys {
		out[i] = key.Type
	}
	return out
}

func crashTruncate(text string, limit int) string {
	text = strings.ReplaceAll(text, "\n", "\\n")
	if limit <= 0 || len(text) <= limit {
		return text
	}
	return text[:limit] + "..."
}

func crashActionsOfKind(rows []crashActionRow, kind string) []crashActionRow {
	var out []crashActionRow
	for _, row := range rows {
		if row.Kind == kind {
			out = append(out, row)
		}
	}
	return out
}

func crashActionStatuses(rows []crashActionRow, kind string) []string {
	selected := crashActionsOfKind(rows, kind)
	out := make([]string, len(selected))
	for i, row := range selected {
		out[i] = row.Status
	}
	return out
}

func crashEventTypes(events []testkit.Event) []string {
	out := make([]string, len(events))
	for i, event := range events {
		out[i] = event.Type
	}
	return out
}

func crashEventCount(events []testkit.Event, typ string) int {
	count := 0
	for _, event := range events {
		if event.Type == typ {
			count++
		}
	}
	return count
}

func crashEventsOfType(events []testkit.Event, typ string) []testkit.Event {
	var out []testkit.Event
	for _, event := range events {
		if event.Type == typ {
			out = append(out, event)
		}
	}
	return out
}

func crashStoredEventCount(h *testkit.Harness, typ string) int {
	count := 0
	for _, current := range crashStoredEventTypes(h) {
		if current == typ {
			count++
		}
	}
	return count
}

func crashEqualStrings(got, want []string) bool {
	if len(got) != len(want) {
		return false
	}
	for i := range got {
		if got[i] != want[i] {
			return false
		}
	}
	return true
}

func crashEqualInt64s(got, want []int64) bool {
	if len(got) != len(want) {
		return false
	}
	for i := range got {
		if got[i] != want[i] {
			return false
		}
	}
	return true
}

func (c *crashRun) decodePatchHead(request testkit.Request) (string, bool) {
	c.t.Helper()
	var payload struct {
		SHA   string `json:"sha"`
		Force bool   `json:"force"`
	}
	if err := json.Unmarshal(request.Body, &payload); err != nil {
		c.fatalf("decoding PATCH body %s: %v", request.Body, err)
	}
	return payload.SHA, payload.Force
}

func (c *crashRun) decodeActionIntent(row crashActionRow) map[string]any {
	c.t.Helper()
	var intent map[string]any
	if err := json.Unmarshal([]byte(row.Intent), &intent); err != nil {
		c.fatalf("decoding %s action %d intent %q: %v", row.Kind, row.ID, row.Intent, err)
	}
	return intent
}

func (c *crashRun) decodeActionResult(row crashActionRow) map[string]any {
	c.t.Helper()
	var result map[string]any
	if strings.TrimSpace(row.Result) == "" {
		return result
	}
	if err := json.Unmarshal([]byte(row.Result), &result); err != nil {
		c.fatalf("decoding %s action %d result %q: %v", row.Kind, row.ID, row.Result, err)
	}
	return result
}

func crashRequireRequestStatuses(c *crashRun, method, path string, want []int) {
	c.t.Helper()
	got := crashRequestStatuses(c, method, path)
	c.require(crashEqualInts(got, want),
		"%s %s statuses = %v, want %v", method, path, got, want)
}

func crashRequestStatuses(c *crashRun, method, path string) []int {
	requests := c.requests(method, path)
	got := make([]int, len(requests))
	for i, request := range requests {
		got[i] = request.Status
	}
	return got
}

func crashEqualInts(got, want []int) bool {
	if len(got) != len(want) {
		return false
	}
	for i := range got {
		if got[i] != want[i] {
			return false
		}
	}
	return true
}

// TestCrashRecoveryLandWalkthrough checks both landing crash breakpoints reconcile one idempotent landing and event.
func TestCrashRecoveryLandWalkthrough(t *testing.T) {
	cases := []struct {
		name             string
		hook             testkit.Hook
		before           bool
		crashPatchStatus int
		recoveryStatuses []int
	}{
		{name: "after land intent", hook: testkit.HookAfterLandIntent, before: true, crashPatchStatus: 0, recoveryStatuses: []int{0, http.StatusOK}},
		{name: "after ref update", hook: testkit.HookAfterRefUpdate, before: false, crashPatchStatus: http.StatusOK, recoveryStatuses: []int{http.StatusOK}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			c, base := newCrashRun(t)
			const branch = "train/main/seg1"
			segmentID, head, pr := c.preparePassedReady(base, "seg1", branch)

			fired := c.armHook(tc.hook)
			syncDone := c.triggerSyncAsync()
			c.awaitHook(fired, tc.hook)
			if !tc.before {
				c.waitRequestStatus(http.MethodPatch, crashRefsPath("main"), tc.crashPatchStatus)
			}
			c.drain(syncDone)
			c.capture()

			segment := c.mustSegmentRow(segmentID)
			c.require(segment.State == "passed", "segment %d state at crash = %q, want passed", segmentID, segment.State)
			c.require(!segment.Ended.Valid, "segment %d ended at crash = %v, want nil", segmentID, segment.Ended)
			target := c.targetRow()
			c.require(target.TargetHead == base && target.NextBase == head && target.LastLandedHead == base,
				"target snapshot at crash = %+v, want head %s next_base %s last_landed %s", target, base, head, base)
			land := crashActionsOfKind(c.actionRows(), "land")
			c.require(len(land) == 1 && land[0].Status == "pending",
				"land actions at crash = %+v, want exactly one pending", land)
			c.require(crashStoredEventCount(c.h, "segment_landed") == 0,
				"segment_landed events at crash = %d, want 0", crashStoredEventCount(c.h, "segment_landed"))
			c.require(crashEqualStrings(crashStoredEventTypes(c.h), []string{"segment_accepted", "segment_passed"}),
				"events at crash = %v, want segment_accepted, segment_passed", crashStoredEventTypes(c.h))

			patches := c.requests(http.MethodPatch, crashRefsPath("main"))
			c.require(len(patches) == 1, "landing PATCH count at crash = %d, want 1", len(patches))
			c.require(patches[0].Status == tc.crashPatchStatus,
				"landing PATCH status at crash = %d, want %d", patches[0].Status, tc.crashPatchStatus)
			sha, force := c.decodePatchHead(patches[0])
			c.require(sha == head && !force, "landing PATCH body = sha %q force %t, want sha %q force false", sha, force, head)
			wantRemote := head
			if tc.before {
				wantRemote = base
			}
			remote, ok := c.h.Repo().RemoteHead("main")
			c.require(ok && remote == wantRemote, "remote main head at crash = %q (exists=%t), want %s", remote, ok, wantRemote)

			c.restart()
			c.waitIdle()
			c.requireEventPrefix()

			events := c.events()
			wantTypes := []string{"segment_accepted", "segment_passed", "segment_landed"}
			c.require(crashEqualStrings(crashEventTypes(events), wantTypes),
				"event types after recovery = %v, want %v", crashEventTypes(events), wantTypes)
			landed := crashEventsOfType(events, "segment_landed")
			c.require(len(landed) == 1, "segment_landed count = %d, want 1", len(landed))
			c.require(landed[0].SegmentID != nil && *landed[0].SegmentID == segmentID,
				"segment_landed segment_id = %v, want %d", landed[0].SegmentID, segmentID)
			c.require(landed[0].Target == "main", "segment_landed target = %q, want main", landed[0].Target)
			c.require(landed[0].Fields["base"] == base && landed[0].Fields["head"] == head,
				"segment_landed fields = %v, want base %s head %s", landed[0].Fields, base, head)

			segment = c.mustSegmentRow(segmentID)
			c.require(segment.State == "landed" && segment.Ended.Valid,
				"segment %d after recovery = state %q ended %v, want landed", segmentID, segment.State, segment.Ended)
			target = c.targetRow()
			c.require(target.TargetHead == head && target.NextBase == head && target.LastLandedHead == head,
				"target snapshot after recovery = %+v, want head/next_base/last_landed %s", target, head)
			remote, ok = c.h.Repo().RemoteHead("main")
			c.require(ok && remote == head, "remote main after recovery = %q (exists=%t), want %s", remote, ok, head)
			status := c.status()
			c.require(status.TargetHead == head && status.NextBase == head && len(status.Segments) == 0,
				"train.status after recovery = %+v, want target_head/next_base %s and no open segments", status, head)

			crashRequireRequestStatuses(c, http.MethodPatch, crashRefsPath("main"), tc.recoveryStatuses)
			patches = c.requests(http.MethodPatch, crashRefsPath("main"))
			if tc.before {
				c.require(len(patches) == 2, "recovery reissued landing PATCH count = %d, want exactly one", len(patches)-1)
				sha, force = c.decodePatchHead(patches[1])
				c.require(sha == head && !force, "recovery PATCH body = sha %q force %t, want sha %q force false", sha, force, head)
			} else {
				c.require(len(patches) == 1, "landing PATCH count after recovery = %d, want no repeat", len(patches))
			}
			land = crashActionsOfKind(c.actionRows(), "land")
			c.require(len(land) == 1 && land[0].Status == "done",
				"land actions after recovery = %+v, want one done", land)
			result := c.decodeActionResult(land[0])
			c.require(result["head_sha"] == head, "land action result = %v, want head_sha %s", result, head)

			allPulls := c.pulls(branch, "all")
			c.require(len(allPulls) == 1 && allPulls[0].Number == pr && allPulls[0].State == "closed",
				"pull requests after recovery = %+v, want PR %d closed", allPulls, pr)
			if _, exists := c.h.Repo().RemoteHead(branch); exists {
				c.fatalf("segment branch %s still exists after recovery", branch)
			}
			actions := c.actionRows()
			closeActions := crashActionsOfKind(actions, "close_check_request")
			deleteActions := crashActionsOfKind(actions, "delete_branch")
			c.require(len(closeActions) == 1 && closeActions[0].Status == "done",
				"close_check_request actions = %+v, want one done", closeActions)
			c.require(len(deleteActions) == 1 && deleteActions[0].Status == "done",
				"delete_branch actions = %+v, want one done", deleteActions)
		})
	}
}

// TestCrashRecoveryLandNotApplied checks a pending land without the ref update re-executes once after restart.
func TestCrashRecoveryLandNotApplied(t *testing.T) {
	c, base := newCrashRun(t)
	const branch = "train/main/seg1"
	segmentID, head, _ := c.preparePassedReady(base, "seg1", branch)

	c.h.GitHub().Inject(testkit.Fault{
		Endpoint: "PATCH " + crashRefsPath("main"),
		Delay:    crashDelayedWait,
		Times:    1,
	})
	syncDone := c.triggerSyncAsync()
	c.eventually("delayed landing PATCH arrives", func() bool {
		return len(c.requests(http.MethodPatch, crashRefsPath("main"))) == 1
	})
	c.eventually("pending land intent exists", func() bool {
		land := crashActionsOfKind(c.actionRows(), "land")
		return len(land) == 1 && land[0].Status == "pending"
	})
	c.h.Kill("")
	c.drain(syncDone)
	c.capture()

	segment := c.mustSegmentRow(segmentID)
	c.require(segment.State == "passed", "segment state at crash = %q, want passed", segment.State)
	target := c.targetRow()
	c.require(target.TargetHead == base && target.NextBase == head && target.LastLandedHead == base,
		"target snapshot at crash = %+v, want head %s next_base %s last_landed %s", target, base, head, base)
	remote, ok := c.h.Repo().RemoteHead("main")
	c.require(ok && remote == base, "remote main at crash = %q (exists=%t), want unchanged %s", remote, ok, base)
	c.require(crashStoredEventCount(c.h, "segment_landed") == 0,
		"segment_landed events at crash = %d, want 0", crashStoredEventCount(c.h, "segment_landed"))
	crashRequireRequestStatuses(c, http.MethodPatch, crashRefsPath("main"), []int{0})

	c.restart()
	c.waitIdle()
	c.requireEventPrefix()

	events := c.events()
	wantTypes := []string{"segment_accepted", "segment_passed", "segment_landed"}
	c.require(crashEqualStrings(crashEventTypes(events), wantTypes),
		"event types after recovery = %v, want %v", crashEventTypes(events), wantTypes)
	c.require(crashEventCount(events, "segment_landed") == 1,
		"segment_landed count = %d, want 1", crashEventCount(events, "segment_landed"))
	crashRequireRequestStatuses(c, http.MethodPatch, crashRefsPath("main"), []int{0, http.StatusOK})
	patches := c.requests(http.MethodPatch, crashRefsPath("main"))
	sha, force := c.decodePatchHead(patches[1])
	c.require(sha == head && !force, "recovery PATCH body = sha %q force %t, want sha %q force false", sha, force, head)

	segment = c.mustSegmentRow(segmentID)
	c.require(segment.State == "landed", "segment state after recovery = %q, want landed", segment.State)
	target = c.targetRow()
	c.require(target.TargetHead == head && target.NextBase == head && target.LastLandedHead == head,
		"target snapshot after recovery = %+v, want head/next_base/last_landed %s", target, head)
	land := crashActionsOfKind(c.actionRows(), "land")
	c.require(len(land) == 1 && land[0].Status == "done",
		"land actions after recovery = %+v, want one done", land)
}

// TestCrashRecoveryCheckRequestCreate checks pending check request creation reconciles without duplicate PRs.
func TestCrashRecoveryCheckRequestCreate(t *testing.T) {
	t.Run("hook before create", func(t *testing.T) {
		crashCheckRequestCreateHook(t, testkit.HookBeforeCheckRequestCreate, true)
	})
	t.Run("hook after create", func(t *testing.T) {
		crashCheckRequestCreateHook(t, testkit.HookAfterCheckRequestCreate, false)
	})
	t.Run("not applied creates after restart", func(t *testing.T) {
		c, base := newCrashRun(t)
		const branch = "train/main/seg1"
		c.h.GitHub().Inject(testkit.Fault{
			Endpoint: "POST " + crashPullsPath(),
			Delay:    crashDelayedWait,
			Times:    1,
		})
		segmentID, head := c.submit(base, "seg1", branch)
		c.eventually("delayed pull request creation arrives", func() bool {
			return len(c.requests(http.MethodPost, crashPullsPath())) == 1
		})
		c.eventually("pending create_check_request action exists", func() bool {
			create := crashActionsOfKind(c.actionRows(), "create_check_request")
			return len(create) == 1 && create[0].Status == "pending"
		})
		c.h.Kill("")
		c.capture()

		segment := c.mustSegmentRow(segmentID)
		c.require(segment.State == "checking", "segment state at crash = %q, want checking", segment.State)
		c.require(!segment.CheckPR.Valid, "segment check_pr at crash = %v, want null", segment.CheckPR)
		c.require(len(c.pulls(branch, "all")) == 0, "pull requests at crash = %d, want 0", len(c.pulls(branch, "all")))
		crashRequireRequestStatuses(c, http.MethodPost, crashPullsPath(), []int{0})
		c.require(crashEqualStrings(crashStoredEventTypes(c.h), []string{"segment_accepted"}),
			"events at crash = %v, want segment_accepted", crashStoredEventTypes(c.h))

		c.restart()
		c.waitIdle()
		c.requireEventPrefix()

		segment = c.mustSegmentRow(segmentID)
		c.require(segment.State == "checking", "segment state after recovery = %q, want checking", segment.State)
		c.require(segment.CheckPR.Valid && segment.CheckPR.Int64 == 1,
			"segment check_pr after recovery = %v, want 1", segment.CheckPR)
		crashRequireRequestStatuses(c, http.MethodPost, crashPullsPath(), []int{0, http.StatusCreated})
		prs := c.pulls(branch, "all")
		c.require(len(prs) == 1 && prs[0].Number == 1 && prs[0].State == "open",
			"pull requests after recovery = %+v, want one open PR 1", prs)
		c.require(prs[0].Head.SHA == head && prs[0].Base.Ref == "main",
			"pull request = head %s base %s, want head %s base main", prs[0].Head.SHA, prs[0].Base.Ref, head)
		create := crashActionsOfKind(c.actionRows(), "create_check_request")
		c.require(len(create) == 1 && create[0].Status == "done",
			"create_check_request actions after recovery = %+v, want one done", create)
		c.require(len(c.requests(http.MethodGet, crashPullsPath())) >= 2,
			"GET pulls count = %d, want recovery to query open pull requests", len(c.requests(http.MethodGet, crashPullsPath())))
		events := c.events()
		c.require(crashEqualStrings(crashEventTypes(events), []string{"segment_accepted"}),
			"event types after recovery = %v, want segment_accepted", crashEventTypes(events))
	})
}

func crashCheckRequestCreateHook(t *testing.T, hook testkit.Hook, before bool) {
	t.Helper()
	c, base := newCrashRun(t)
	const branch = "train/main/seg1"
	releaseCh := make(chan struct{})
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(releaseCh) }) }
	defer release()
	c.h.GitHub().KillAt(http.MethodPost+" "+crashPullsPath(), crashHookPointBefore, func() {
		<-releaseCh
	})
	fired := c.armHook(hook)
	segmentID, head := c.submit(base, "seg1", branch)
	release()
	c.awaitHook(fired, hook)
	if !before {
		c.waitRequestStatus(http.MethodPost, crashPullsPath(), http.StatusCreated)
	}
	c.capture()

	segment := c.mustSegmentRow(segmentID)
	c.require(segment.State == "checking", "segment state at crash = %q, want checking", segment.State)
	c.require(!segment.CheckPR.Valid, "segment check_pr at crash = %v, want null", segment.CheckPR)
	create := crashActionsOfKind(c.actionRows(), "create_check_request")
	c.require(len(create) == 1 && create[0].Status == "pending",
		"create_check_request actions at crash = %+v, want one pending", create)
	crashStatus := 0
	if !before {
		crashStatus = http.StatusCreated
	}
	crashRequireRequestStatuses(c, http.MethodPost, crashPullsPath(), []int{crashStatus})
	prs := c.pulls(branch, "all")
	if before {
		c.require(len(prs) == 0, "pull requests at crash = %+v, want none before create", prs)
	} else {
		c.require(len(prs) == 1 && prs[0].State == "open" && prs[0].Head.SHA == head,
			"pull requests at crash = %+v, want one open PR for %s", prs, head)
	}
	c.require(crashEqualStrings(crashStoredEventTypes(c.h), []string{"segment_accepted"}),
		"events at crash = %v, want segment_accepted", crashStoredEventTypes(c.h))

	c.restart()
	c.waitIdle()
	c.requireEventPrefix()

	segment = c.mustSegmentRow(segmentID)
	c.require(segment.State == "checking", "segment state after recovery = %q, want checking", segment.State)
	c.require(segment.CheckPR.Valid && segment.CheckPR.Int64 == 1,
		"segment check_pr after recovery = %v, want 1", segment.CheckPR)
	recoveryStatuses := []int{http.StatusCreated}
	if before {
		recoveryStatuses = []int{0, http.StatusCreated}
	}
	crashRequireRequestStatuses(c, http.MethodPost, crashPullsPath(), recoveryStatuses)
	prs = c.pulls(branch, "all")
	c.require(len(prs) == 1 && prs[0].Number == 1 && prs[0].State == "open",
		"pull requests after recovery = %+v, want one open PR 1", prs)
	create = crashActionsOfKind(c.actionRows(), "create_check_request")
	c.require(len(create) == 1 && create[0].Status == "done",
		"create_check_request actions after recovery = %+v, want one done", create)
	c.require(len(c.requests(http.MethodGet, crashPullsPath())) >= 2,
		"GET pulls count = %d, want recovery to query open pull requests", len(c.requests(http.MethodGet, crashPullsPath())))
	events := c.events()
	c.require(crashEqualStrings(crashEventTypes(events), []string{"segment_accepted"}),
		"event types after recovery = %v, want segment_accepted", crashEventTypes(events))
}

// TestCrashRecoveryLandingCleanupActions checks pending close_check_request and delete_branch actions reconcile after landing.
func TestCrashRecoveryLandingCleanupActions(t *testing.T) {
	t.Run("hook before close", func(t *testing.T) {
		crashCleanupHook(t, testkit.HookBeforeCloseCheckRequest, "close", true)
	})
	t.Run("hook after close", func(t *testing.T) {
		crashCleanupHook(t, testkit.HookAfterCloseCheckRequest, "close", false)
	})
	t.Run("hook before delete", func(t *testing.T) {
		crashCleanupHook(t, testkit.HookBeforeDeleteBranch, "delete", true)
	})
	t.Run("hook after delete", func(t *testing.T) {
		crashCleanupHook(t, testkit.HookAfterDeleteBranch, "delete", false)
	})
	t.Run("close not applied redoes", func(t *testing.T) {
		crashCleanupDelayClose(t)
	})
	t.Run("delete not applied redoes", func(t *testing.T) {
		crashCleanupDelayDelete(t)
	})
}

func crashCleanupHook(t *testing.T, hook testkit.Hook, kind string, before bool) {
	t.Helper()
	c, base := newCrashRun(t)
	const branch = "train/main/seg1"
	segmentID, head, pr := c.preparePassedReady(base, "seg1", branch)
	closePath := crashPullPath(pr)
	deletePath := crashRefsPath(branch)
	fired := c.armHook(hook)
	syncDone := c.triggerSyncAsync()
	c.awaitHook(fired, hook)
	if !before {
		switch kind {
		case "close":
			c.waitRequestStatus(http.MethodPatch, closePath, http.StatusOK)
		case "delete":
			c.waitRequestStatus(http.MethodDelete, deletePath, http.StatusNoContent)
		default:
			c.fatalf("unknown cleanup kind %q", kind)
		}
	}
	c.drain(syncDone)
	c.capture()

	segment := c.mustSegmentRow(segmentID)
	c.require(segment.State == "landed", "segment state at crash = %q, want landed", segment.State)
	target := c.targetRow()
	c.require(target.TargetHead == head && target.NextBase == head && target.LastLandedHead == head,
		"target snapshot at crash = %+v, want head/next_base/last_landed %s", target, head)
	remote, ok := c.h.Repo().RemoteHead("main")
	c.require(ok && remote == head, "remote main at crash = %q (exists=%t), want %s", remote, ok, head)
	c.require(crashEqualStrings(crashStoredEventTypes(c.h),
		[]string{"segment_accepted", "segment_passed", "segment_landed"}),
		"events at crash = %v, want accepted/passed/landed", crashStoredEventTypes(c.h))

	actions := c.actionRows()
	closeActions := crashActionsOfKind(actions, "close_check_request")
	deleteActions := crashActionsOfKind(actions, "delete_branch")
	allPulls := c.pulls(branch, "all")
	_, branchExists := c.h.Repo().RemoteHead(branch)
	if kind == "close" {
		c.require(len(closeActions) == 1 && closeActions[0].Status == "pending",
			"close_check_request at crash = %+v, want one pending", closeActions)
		c.require(len(deleteActions) == 1 && deleteActions[0].Status == "pending",
			"delete_branch at crash = %+v, want one pending", deleteActions)
		if before {
			c.require(len(allPulls) == 1 && allPulls[0].State == "open",
				"pull requests at crash = %+v, want open before close", allPulls)
			crashRequireRequestStatuses(c, http.MethodPatch, closePath, []int{0})
		} else {
			c.require(len(allPulls) == 1 && allPulls[0].State == "closed",
				"pull requests at crash = %+v, want closed after close", allPulls)
			crashRequireRequestStatuses(c, http.MethodPatch, closePath, []int{http.StatusOK})
		}
		c.require(branchExists, "segment branch at crash exists=%t, want true", branchExists)
		c.require(len(c.requests(http.MethodDelete, deletePath)) == 0,
			"DELETE requests at crash = %d, want 0", len(c.requests(http.MethodDelete, deletePath)))
	} else {
		c.require(len(closeActions) == 1 && closeActions[0].Status == "done",
			"close_check_request at crash = %+v, want one done", closeActions)
		c.require(len(deleteActions) == 1 && deleteActions[0].Status == "pending",
			"delete_branch at crash = %+v, want one pending", deleteActions)
		c.require(len(allPulls) == 1 && allPulls[0].State == "closed",
			"pull requests at crash = %+v, want closed", allPulls)
		crashRequireRequestStatuses(c, http.MethodPatch, closePath, []int{http.StatusOK})
		if before {
			c.require(branchExists, "segment branch at crash exists=%t, want true before delete", branchExists)
			crashRequireRequestStatuses(c, http.MethodDelete, deletePath, []int{0})
		} else {
			c.require(!branchExists, "segment branch at crash exists=%t, want false after delete", branchExists)
			crashRequireRequestStatuses(c, http.MethodDelete, deletePath, []int{http.StatusNoContent})
		}
	}
	pullsQueriesBeforeRecovery := len(c.requests(http.MethodGet, crashPullsPath()))

	c.restart()
	c.waitIdle()
	c.requireEventPrefix()
	c.require(len(c.requests(http.MethodGet, crashPullsPath())) == pullsQueriesBeforeRecovery,
		"recovery queried open pull requests: GET pulls count %d -> %d",
		pullsQueriesBeforeRecovery, len(c.requests(http.MethodGet, crashPullsPath())))

	events := c.events()
	c.require(crashEqualStrings(crashEventTypes(events),
		[]string{"segment_accepted", "segment_passed", "segment_landed"}),
		"event types after recovery = %v, want accepted/passed/landed", crashEventTypes(events))
	c.require(crashEventCount(events, "segment_landed") == 1,
		"segment_landed count = %d, want 1", crashEventCount(events, "segment_landed"))
	segment = c.mustSegmentRow(segmentID)
	c.require(segment.State == "landed", "segment state after recovery = %q, want landed", segment.State)
	target = c.targetRow()
	c.require(target.TargetHead == head && target.NextBase == head && target.LastLandedHead == head,
		"target snapshot after recovery = %+v, want head/next_base/last_landed %s", target, head)
	actions = c.actionRows()
	closeActions = crashActionsOfKind(actions, "close_check_request")
	deleteActions = crashActionsOfKind(actions, "delete_branch")
	c.require(len(closeActions) == 1 && closeActions[0].Status == "done",
		"close_check_request after recovery = %+v, want one done", closeActions)
	c.require(len(deleteActions) == 1 && deleteActions[0].Status == "done",
		"delete_branch after recovery = %+v, want one done", deleteActions)
	allPulls = c.pulls(branch, "all")
	c.require(len(allPulls) == 1 && allPulls[0].State == "closed",
		"pull requests after recovery = %+v, want closed", allPulls)
	if _, exists := c.h.Repo().RemoteHead(branch); exists {
		c.fatalf("segment branch %s still exists after recovery", branch)
	}
	crashRequireRequestStatuses(c, http.MethodPatch, crashRefsPath("main"), []int{http.StatusOK})
	if kind == "close" {
		if before {
			crashRequireRequestStatuses(c, http.MethodPatch, closePath, []int{0, http.StatusOK})
		} else {
			statuses := crashRequestStatuses(c, http.MethodPatch, closePath)
			c.require(len(statuses) >= 1 && len(statuses) <= 2 && crashEqualInts(statuses, fillInts(len(statuses), http.StatusOK)),
				"close PATCH statuses after applied crash = %v, want one applied close and at most one idempotent repeat", statuses)
		}
		crashRequireRequestStatuses(c, http.MethodDelete, deletePath, []int{http.StatusNoContent})
	} else {
		crashRequireRequestStatuses(c, http.MethodPatch, closePath, []int{http.StatusOK})
		if before {
			crashRequireRequestStatuses(c, http.MethodDelete, deletePath, []int{0, http.StatusNoContent})
		} else {
			crashRequireRequestStatuses(c, http.MethodDelete, deletePath, []int{http.StatusNoContent})
		}
	}
}

func fillInts(length, value int) []int {
	out := make([]int, length)
	for i := range out {
		out[i] = value
	}
	return out
}

func crashCleanupDelayClose(t *testing.T) {
	t.Helper()
	c, base := newCrashRun(t)
	const branch = "train/main/seg1"
	segmentID, head, pr := c.preparePassedReady(base, "seg1", branch)
	closePath := crashPullPath(pr)
	deletePath := crashRefsPath(branch)
	c.h.GitHub().Inject(testkit.Fault{
		Endpoint: "PATCH " + closePath,
		Delay:    crashDelayedWait,
		Times:    1,
	})
	syncDone := c.triggerSyncAsync()
	c.eventually("delayed close check request arrives", func() bool {
		return len(c.requests(http.MethodPatch, closePath)) == 1
	})
	c.eventually("landing committed before cleanup delay", func() bool {
		segment, err := c.segmentRow(segmentID)
		return err == nil && segment.State == "landed"
	})
	c.eventually("pending cleanup actions exist", func() bool {
		actions := c.actionRows()
		closeActions := crashActionsOfKind(actions, "close_check_request")
		deleteActions := crashActionsOfKind(actions, "delete_branch")
		return len(closeActions) == 1 && closeActions[0].Status == "pending" &&
			len(deleteActions) == 1 && deleteActions[0].Status == "pending"
	})
	c.h.Kill("")
	c.drain(syncDone)
	c.capture()

	segment := c.mustSegmentRow(segmentID)
	c.require(segment.State == "landed", "segment state at crash = %q, want landed", segment.State)
	target := c.targetRow()
	c.require(target.TargetHead == head && target.NextBase == head && target.LastLandedHead == head,
		"target snapshot at crash = %+v, want head/next_base/last_landed %s", target, head)
	allPulls := c.pulls(branch, "all")
	c.require(len(allPulls) == 1 && allPulls[0].State == "open",
		"pull requests at crash = %+v, want open", allPulls)
	if _, exists := c.h.Repo().RemoteHead(branch); !exists {
		c.fatalf("segment branch %s missing at crash, want still present", branch)
	}
	crashRequireRequestStatuses(c, http.MethodPatch, closePath, []int{0})
	c.require(len(c.requests(http.MethodDelete, deletePath)) == 0,
		"DELETE requests at crash = %d, want 0", len(c.requests(http.MethodDelete, deletePath)))
	c.require(crashEqualStrings(crashStoredEventTypes(c.h),
		[]string{"segment_accepted", "segment_passed", "segment_landed"}),
		"events at crash = %v, want accepted/passed/landed", crashStoredEventTypes(c.h))

	c.restart()
	c.waitIdle()
	c.requireEventPrefix()

	events := c.events()
	c.require(crashEqualStrings(crashEventTypes(events),
		[]string{"segment_accepted", "segment_passed", "segment_landed"}),
		"event types after recovery = %v, want accepted/passed/landed", crashEventTypes(events))
	c.require(crashEventCount(events, "segment_landed") == 1,
		"segment_landed count = %d, want 1", crashEventCount(events, "segment_landed"))
	allPulls = c.pulls(branch, "all")
	c.require(len(allPulls) == 1 && allPulls[0].State == "closed",
		"pull requests after recovery = %+v, want closed", allPulls)
	if _, exists := c.h.Repo().RemoteHead(branch); exists {
		c.fatalf("segment branch %s still exists after recovery", branch)
	}
	actions := c.actionRows()
	closeActions := crashActionsOfKind(actions, "close_check_request")
	deleteActions := crashActionsOfKind(actions, "delete_branch")
	c.require(len(closeActions) == 1 && closeActions[0].Status == "done",
		"close_check_request after recovery = %+v, want one done", closeActions)
	c.require(len(deleteActions) == 1 && deleteActions[0].Status == "done",
		"delete_branch after recovery = %+v, want one done", deleteActions)
	crashRequireRequestStatuses(c, http.MethodPatch, closePath, []int{0, http.StatusOK})
	crashRequireRequestStatuses(c, http.MethodDelete, deletePath, []int{http.StatusNoContent})
}

func crashCleanupDelayDelete(t *testing.T) {
	t.Helper()
	c, base := newCrashRun(t)
	const branch = "train/main/seg1"
	segmentID, head, pr := c.preparePassedReady(base, "seg1", branch)
	closePath := crashPullPath(pr)
	deletePath := crashRefsPath(branch)
	c.h.GitHub().Inject(testkit.Fault{
		Endpoint: "DELETE " + deletePath,
		Delay:    crashDelayedWait,
		Times:    1,
	})
	syncDone := c.triggerSyncAsync()
	c.eventually("delayed delete branch arrives", func() bool {
		return len(c.requests(http.MethodDelete, deletePath)) == 1
	})
	c.eventually("cleanup actions states before crash", func() bool {
		actions := c.actionRows()
		closeActions := crashActionsOfKind(actions, "close_check_request")
		deleteActions := crashActionsOfKind(actions, "delete_branch")
		return len(closeActions) == 1 && closeActions[0].Status == "done" &&
			len(deleteActions) == 1 && deleteActions[0].Status == "pending"
	})
	c.h.Kill("")
	c.drain(syncDone)
	c.capture()

	segment := c.mustSegmentRow(segmentID)
	c.require(segment.State == "landed", "segment state at crash = %q, want landed", segment.State)
	target := c.targetRow()
	c.require(target.TargetHead == head && target.NextBase == head && target.LastLandedHead == head,
		"target snapshot at crash = %+v, want head/next_base/last_landed %s", target, head)
	allPulls := c.pulls(branch, "all")
	c.require(len(allPulls) == 1 && allPulls[0].State == "closed",
		"pull requests at crash = %+v, want closed", allPulls)
	if _, exists := c.h.Repo().RemoteHead(branch); !exists {
		c.fatalf("segment branch %s missing at crash, want still present", branch)
	}
	crashRequireRequestStatuses(c, http.MethodPatch, closePath, []int{http.StatusOK})
	crashRequireRequestStatuses(c, http.MethodDelete, deletePath, []int{0})
	c.require(crashEqualStrings(crashStoredEventTypes(c.h),
		[]string{"segment_accepted", "segment_passed", "segment_landed"}),
		"events at crash = %v, want accepted/passed/landed", crashStoredEventTypes(c.h))

	c.restart()
	c.waitIdle()
	c.requireEventPrefix()

	events := c.events()
	c.require(crashEqualStrings(crashEventTypes(events),
		[]string{"segment_accepted", "segment_passed", "segment_landed"}),
		"event types after recovery = %v, want accepted/passed/landed", crashEventTypes(events))
	if _, exists := c.h.Repo().RemoteHead(branch); exists {
		c.fatalf("segment branch %s still exists after recovery", branch)
	}
	actions := c.actionRows()
	closeActions := crashActionsOfKind(actions, "close_check_request")
	deleteActions := crashActionsOfKind(actions, "delete_branch")
	c.require(len(closeActions) == 1 && closeActions[0].Status == "done",
		"close_check_request after recovery = %+v, want one done", closeActions)
	c.require(len(deleteActions) == 1 && deleteActions[0].Status == "done",
		"delete_branch after recovery = %+v, want one done", deleteActions)
	crashRequireRequestStatuses(c, http.MethodPatch, closePath, []int{http.StatusOK})
	crashRequireRequestStatuses(c, http.MethodDelete, deletePath, []int{0, http.StatusNoContent})
}

// TestCrashRecoveryCancelRun checks pending cancel_run actions reconcile with and without the remote cancel applied.
func TestCrashRecoveryCancelRun(t *testing.T) {
	t.Run("applied cancel not resent", func(t *testing.T) {
		c, base := newCrashRun(t)
		const branch = "train/main/seg1"
		segmentID, head, pr, runID := c.prepareCheckingWithRun(base, "seg1", branch)
		cancelPath := crashRunActionPath(runID, "cancel")
		closePath := crashPullPath(pr)
		fired := make(chan struct{})
		var once sync.Once
		c.h.GitHub().KillAt(http.MethodPost+" "+cancelPath, crashHookPointAfter, func() {
			c.h.Kill("")
			once.Do(func() { close(fired) })
		})
		cancelDone := c.triggerCancelAsync(segmentID)
		select {
		case <-fired:
		case <-time.After(crashPollTimeout):
			c.fatalf("cancel applied hook did not fire within %s", crashPollTimeout)
		}
		c.waitRequestStatus(http.MethodPost, cancelPath, http.StatusAccepted)
		c.drain(cancelDone)
		c.capture()

		segment := c.mustSegmentRow(segmentID)
		c.require(segment.State == "voided" && segment.Ended.Valid,
			"segment at crash = state %q ended %v, want voided", segment.State, segment.Ended)
		target := c.targetRow()
		c.require(target.TargetHead == base && target.NextBase == base && target.LastLandedHead == base,
			"target at crash = %+v, want next_base %s", target, base)
		c.require(crashEqualStrings(crashStoredEventTypes(c.h),
			[]string{"segment_accepted", "run_started", "segment_voided"}),
			"events at crash = %v, want accepted/run_started/voided", crashStoredEventTypes(c.h))
		actions := c.actionRows()
		c.require(crashEqualStrings(crashActionStatuses(actions, "cancel_run"), []string{"pending"}),
			"cancel_run actions at crash = %+v, want one pending", crashActionsOfKind(actions, "cancel_run"))
		c.require(crashEqualStrings(crashActionStatuses(actions, "close_check_request"), []string{"done"}),
			"close_check_request actions at crash = %+v, want one done", crashActionsOfKind(actions, "close_check_request"))
		prs := c.pulls(branch, "all")
		c.require(len(prs) == 1 && prs[0].State == "closed", "pull requests at crash = %+v, want closed", prs)
		c.require(c.fakeRunAttempt(runID) == 1, "run attempt at crash = %d, want 1", c.fakeRunAttempt(runID))
		runStatus, runConclusion := c.fakeRunState(runID)
		c.require(runStatus == "completed" && runConclusion == "cancelled",
			"run state at crash = %s/%s, want completed/cancelled", runStatus, runConclusion)
		crashRequireRequestStatuses(c, http.MethodPost, cancelPath, []int{http.StatusAccepted})
		crashRequireRequestStatuses(c, http.MethodPatch, closePath, []int{http.StatusOK})

		c.restart()
		c.waitIdle()
		c.requireEventPrefix()

		events := c.events()
		c.require(crashEqualStrings(crashEventTypes(events),
			[]string{"segment_accepted", "run_started", "segment_voided"}),
			"event types after recovery = %v, want accepted/run_started/voided", crashEventTypes(events))
		voided := crashEventsOfType(events, "segment_voided")
		c.require(len(voided) == 1, "segment_voided count after recovery = %d, want 1", len(voided))
		c.require(voided[0].SegmentID != nil && *voided[0].SegmentID == segmentID,
			"segment_voided segment_id = %v, want %d", voided[0].SegmentID, segmentID)
		c.require(voided[0].Fields["reason"] == "cancelled" && voided[0].Fields["by"] == "ops" &&
			voided[0].Fields["next_base"] == base && voided[0].Fields["head"] == head,
			"segment_voided fields = %v", voided[0].Fields)
		crashRequireRequestStatuses(c, http.MethodPost, cancelPath, []int{http.StatusAccepted})
		crashRequireRequestStatuses(c, http.MethodPatch, closePath, []int{http.StatusOK})
		actions = c.actionRows()
		c.require(crashEqualStrings(crashActionStatuses(actions, "cancel_run"), []string{"done"}),
			"cancel_run actions after recovery = %+v, want one done", crashActionsOfKind(actions, "cancel_run"))
		c.require(c.fakeRunAttempt(runID) == 1, "run attempt after recovery = %d, want 1", c.fakeRunAttempt(runID))
		runReads := c.requests(http.MethodGet, crashWorkflowRunPath(runID))
		cancelRequests := c.requests(http.MethodPost, cancelPath)
		c.require(len(runReads) > 0 && len(cancelRequests) == 1 && runReads[len(runReads)-1].Seq > cancelRequests[0].Seq,
			"recovery did not read workflow run %d after the crash: run reads=%+v cancel requests=%+v", runID, runReads, cancelRequests)
	})

	t.Run("hook after cancel intent reexecuted", func(t *testing.T) {
		c, base := newCrashRun(t)
		const branch = "train/main/seg1"
		segmentID, _, pr, runID := c.prepareCheckingWithRun(base, "seg1", branch)
		cancelPath := crashRunActionPath(runID, "cancel")
		closePath := crashPullPath(pr)
		fired := c.armHook(testkit.HookAfterCancelIntent)
		cancelDone := c.triggerCancelAsync(segmentID)
		c.awaitHook(fired, testkit.HookAfterCancelIntent)
		c.drain(cancelDone)
		c.capture()

		segment := c.mustSegmentRow(segmentID)
		c.require(segment.State == "voided" && segment.Ended.Valid,
			"segment at crash = state %q ended %v, want voided", segment.State, segment.Ended)
		target := c.targetRow()
		c.require(target.TargetHead == base && target.NextBase == base && target.LastLandedHead == base,
			"target at crash = %+v, want next_base %s", target, base)
		c.require(crashEqualStrings(crashStoredEventTypes(c.h),
			[]string{"segment_accepted", "run_started", "segment_voided"}),
			"events at crash = %v, want accepted/run_started/voided", crashStoredEventTypes(c.h))
		actions := c.actionRows()
		c.require(crashEqualStrings(crashActionStatuses(actions, "cancel_run"), []string{"pending"}),
			"cancel_run actions at crash = %+v, want one pending", crashActionsOfKind(actions, "cancel_run"))
		c.require(crashEqualStrings(crashActionStatuses(actions, "close_check_request"), []string{"done"}),
			"close_check_request actions at crash = %+v, want one done", crashActionsOfKind(actions, "close_check_request"))
		prs := c.pulls(branch, "all")
		c.require(len(prs) == 1 && prs[0].State == "closed", "pull requests at crash = %+v, want closed", prs)
		c.require(c.fakeRunAttempt(runID) == 1, "run attempt at crash = %d, want 1", c.fakeRunAttempt(runID))
		runStatus, runConclusion := c.fakeRunState(runID)
		c.require(runStatus == "in_progress" && runConclusion == "",
			"run state at crash = %s/%s, want unchanged in_progress", runStatus, runConclusion)
		crashRequireRequestStatuses(c, http.MethodPost, cancelPath, []int{0})
		crashRequireRequestStatuses(c, http.MethodPatch, closePath, []int{http.StatusOK})

		c.restart()
		c.waitIdle()
		c.requireEventPrefix()
		runReads := c.requests(http.MethodGet, crashWorkflowRunPath(runID))
		cancelRequests := c.requests(http.MethodPost, cancelPath)
		c.require(len(runReads) > 0 && len(cancelRequests) == 2 &&
			cancelRequests[0].Seq < runReads[len(runReads)-1].Seq && runReads[len(runReads)-1].Seq < cancelRequests[1].Seq,
			"recovery order wrong: cancel=%+v run reads=%+v", cancelRequests, runReads)

		events := c.events()
		c.require(crashEqualStrings(crashEventTypes(events),
			[]string{"segment_accepted", "run_started", "segment_voided"}),
			"event types after recovery = %v, want accepted/run_started/voided", crashEventTypes(events))
		c.require(crashEventCount(events, "segment_voided") == 1,
			"segment_voided count after recovery = %d, want 1", crashEventCount(events, "segment_voided"))
		crashRequireRequestStatuses(c, http.MethodPost, cancelPath, []int{0, http.StatusAccepted})
		actions = c.actionRows()
		c.require(crashEqualStrings(crashActionStatuses(actions, "cancel_run"), []string{"done"}),
			"cancel_run actions after recovery = %+v, want one done", crashActionsOfKind(actions, "cancel_run"))
		runStatus, runConclusion = c.fakeRunState(runID)
		c.require(runStatus == "completed" && runConclusion == "cancelled",
			"run state after recovery = %s/%s, want completed/cancelled", runStatus, runConclusion)
	})

	t.Run("not applied cancel reexecuted", func(t *testing.T) {
		c, base := newCrashRun(t)
		const branch = "train/main/seg1"
		segmentID, _, pr, runID := c.prepareCheckingWithRun(base, "seg1", branch)
		cancelPath := crashRunActionPath(runID, "cancel")
		closePath := crashPullPath(pr)
		c.h.GitHub().Inject(testkit.Fault{
			Endpoint: "POST " + cancelPath,
			Delay:    crashDelayedWait,
			Times:    1,
		})
		cancelDone := c.triggerCancelAsync(segmentID)
		c.eventually("delayed cancel run arrives", func() bool {
			return len(c.requests(http.MethodPost, cancelPath)) == 1
		})
		c.eventually("segment voided with pending cancel_run", func() bool {
			segment, err := c.segmentRow(segmentID)
			if err != nil || segment.State != "voided" {
				return false
			}
			actions := c.actionRows()
			return crashEqualStrings(crashActionStatuses(actions, "close_check_request"), []string{"done"}) &&
				crashEqualStrings(crashActionStatuses(actions, "cancel_run"), []string{"pending"})
		})
		c.h.Kill("")
		c.drain(cancelDone)
		c.capture()

		segment := c.mustSegmentRow(segmentID)
		c.require(segment.State == "voided", "segment state at crash = %q, want voided", segment.State)
		c.require(c.fakeRunAttempt(runID) == 1, "run attempt at crash = %d, want 1", c.fakeRunAttempt(runID))
		crashRequireRequestStatuses(c, http.MethodPost, cancelPath, []int{0})
		crashRequireRequestStatuses(c, http.MethodPatch, closePath, []int{http.StatusOK})
		c.require(crashEqualStrings(crashStoredEventTypes(c.h),
			[]string{"segment_accepted", "run_started", "segment_voided"}),
			"events at crash = %v, want accepted/run_started/voided", crashStoredEventTypes(c.h))

		c.restart()
		c.waitIdle()
		c.requireEventPrefix()

		events := c.events()
		c.require(crashEqualStrings(crashEventTypes(events),
			[]string{"segment_accepted", "run_started", "segment_voided"}),
			"event types after recovery = %v, want accepted/run_started/voided", crashEventTypes(events))
		c.require(crashEventCount(events, "segment_voided") == 1,
			"segment_voided count after recovery = %d, want 1", crashEventCount(events, "segment_voided"))
		crashRequireRequestStatuses(c, http.MethodPost, cancelPath, []int{0, http.StatusAccepted})
		actions := c.actionRows()
		c.require(crashEqualStrings(crashActionStatuses(actions, "cancel_run"), []string{"done"}),
			"cancel_run actions after recovery = %+v, want one done", crashActionsOfKind(actions, "cancel_run"))
		runReads := c.requests(http.MethodGet, crashWorkflowRunPath(runID))
		cancelRequests := c.requests(http.MethodPost, cancelPath)
		c.require(len(runReads) > 0 && len(cancelRequests) == 2 &&
			cancelRequests[0].Seq < runReads[len(runReads)-1].Seq && runReads[len(runReads)-1].Seq < cancelRequests[1].Seq,
			"recovery order wrong: cancel=%+v run reads=%+v", cancelRequests, runReads)
	})
}

// TestCrashRecoveryRerunFailedJobs checks rerun_failed_jobs reconciliation across intent, applied and unknown outcomes.
func TestCrashRecoveryRerunFailedJobs(t *testing.T) {
	t.Run("hook after rerun intent", func(t *testing.T) {
		crashRerunHook(t, testkit.HookAfterRerunIntent, false)
	})
	t.Run("hook after rerun applied", func(t *testing.T) {
		crashRerunHook(t, testkit.HookAfterRerunApplied, true)
	})
	t.Run("apply then fail reconciles attempt", func(t *testing.T) {
		c, base := newCrashRun(t)
		const branch = "train/main/seg1"
		segmentID, _, _, runID := c.prepareFailed(base, "seg1", branch)
		rerunPath := crashRunActionPath(runID, "rerun-failed-jobs")
		c.h.GitHub().Inject(testkit.Fault{
			Endpoint:      "POST " + rerunPath,
			Status:        http.StatusInternalServerError,
			Body:          `{"message":"response lost"}`,
			ApplyThenFail: true,
			Times:         1,
		})
		status, body := c.request(http.MethodPost,
			fmt.Sprintf("%s/api/v1/trains/segments/%d/retry", c.h.BaseURL(), segmentID),
			map[string]any{"requested_by": "ops"})
		c.require(status == http.StatusOK, "train.retry status = %d, want 200; body=%s", status, body)
		c.eventually("rerun action done after MayHaveSucceeded", func() bool {
			rows := crashActionsOfKind(c.actionRows(), "rerun_failed_jobs")
			return len(rows) == 1 && rows[0].Status == "done"
		})
		c.waitIdle()
		c.capture()

		rerunRequests := c.requests(http.MethodPost, rerunPath)
		c.require(len(rerunRequests) == 1 && rerunRequests[0].Status == http.StatusInternalServerError,
			"rerun requests = %+v, want one 500", rerunRequests)
		runReads := c.requests(http.MethodGet, crashWorkflowRunPath(runID))
		c.require(len(runReads) > 0 && runReads[len(runReads)-1].Seq > rerunRequests[0].Seq,
			"MayHaveSucceeded reconciliation did not read workflow run after 500: run reads=%+v rerun=%+v", runReads, rerunRequests)
		rows := crashActionsOfKind(c.actionRows(), "rerun_failed_jobs")
		c.require(len(rows) == 1 && rows[0].Status == "done",
			"rerun actions = %+v, want one done", rows)
		result := c.decodeActionResult(rows[0])
		c.require(result["run_id"] == float64(runID) && result["attempt"] == float64(2),
			"rerun result = %v, want run_id 900 attempt 2", result)
		c.require(c.fakeRunAttempt(runID) == 2, "run attempt = %d, want 2", c.fakeRunAttempt(runID))
		c.require(len(c.h.GitHub().UnconsumedFaults()) == 0,
			"unconsumed faults = %+v, want none", c.h.GitHub().UnconsumedFaults())
		segment := c.mustSegmentRow(segmentID)
		c.require(segment.State == "checking", "segment state = %q, want checking", segment.State)
		c.requireCrashRerunEventCounts()

		c.restart()
		c.waitIdle()
		c.requireEventPrefix()
		c.require(len(c.requests(http.MethodPost, rerunPath)) == 1,
			"rerun POST count after restart = %d, want 1", len(c.requests(http.MethodPost, rerunPath)))
		c.requireCrashRerunEventCounts()
	})

	t.Run("not applied rerun reexecuted", func(t *testing.T) {
		c, base := newCrashRun(t)
		const branch = "train/main/seg1"
		segmentID, _, _, runID := c.prepareFailed(base, "seg1", branch)
		rerunPath := crashRunActionPath(runID, "rerun-failed-jobs")
		c.h.GitHub().Inject(testkit.Fault{
			Endpoint: "POST " + rerunPath,
			Delay:    crashDelayedWait,
			Times:    1,
		})
		retryDone := c.triggerRetryAsync(segmentID)
		c.eventually("delayed rerun request arrives", func() bool {
			return len(c.requests(http.MethodPost, rerunPath)) == 1
		})
		c.eventually("pending rerun action exists", func() bool {
			rows := crashActionsOfKind(c.actionRows(), "rerun_failed_jobs")
			return len(rows) == 1 && rows[0].Status == "pending"
		})
		c.h.Kill("")
		c.drain(retryDone)
		c.capture()

		segment := c.mustSegmentRow(segmentID)
		c.require(segment.State == "checking", "segment state at crash = %q, want checking", segment.State)
		c.require(c.fakeRunAttempt(runID) == 1, "run attempt at crash = %d, want 1", c.fakeRunAttempt(runID))
		crashRequireRequestStatuses(c, http.MethodPost, rerunPath, []int{0})
		rows := crashActionsOfKind(c.actionRows(), "rerun_failed_jobs")
		c.require(len(rows) == 1 && rows[0].Status == "pending",
			"rerun actions at crash = %+v, want one pending", rows)
		intent := c.decodeActionIntent(rows[0])
		c.require(intent["run_id"] == float64(runID) && intent["previous_attempt"] == float64(1),
			"rerun intent = %v, want run_id 900 previous_attempt 1", intent)
		c.require(crashEqualStrings(crashStoredEventTypes(c.h),
			[]string{"segment_accepted", "run_started", "run_finished", "segment_failed", "segment_retry_requested"}),
			"events at crash = %v", crashStoredEventTypes(c.h))

		c.restart()
		c.waitIdle()
		c.requireEventPrefix()

		crashRequireRequestStatuses(c, http.MethodPost, rerunPath, []int{0, http.StatusCreated})
		rerunRequests := c.requests(http.MethodPost, rerunPath)
		runReads := c.requests(http.MethodGet, crashWorkflowRunPath(runID))
		c.require(len(runReads) > 0 && rerunRequests[0].Seq < runReads[len(runReads)-1].Seq &&
			runReads[len(runReads)-1].Seq < rerunRequests[1].Seq,
			"recovery order wrong: rerun=%+v run reads=%+v", rerunRequests, runReads)
		c.require(c.fakeRunAttempt(runID) == 2, "run attempt after recovery = %d, want 2", c.fakeRunAttempt(runID))
		rows = crashActionsOfKind(c.actionRows(), "rerun_failed_jobs")
		c.require(len(rows) == 1 && rows[0].Status == "done",
			"rerun actions after recovery = %+v, want one done", rows)
		result := c.decodeActionResult(rows[0])
		c.require(result["run_id"] == float64(runID) && result["attempt"] == float64(2),
			"rerun result after recovery = %v, want run_id 900 attempt 2", result)
		segment = c.mustSegmentRow(segmentID)
		c.require(segment.State == "checking", "segment state after recovery = %q, want checking", segment.State)
		c.requireCrashRerunEventCounts()
	})
}

func crashRerunHook(t *testing.T, hook testkit.Hook, applied bool) {
	t.Helper()
	c, base := newCrashRun(t)
	const branch = "train/main/seg1"
	segmentID, _, _, runID := c.prepareFailed(base, "seg1", branch)
	rerunPath := crashRunActionPath(runID, "rerun-failed-jobs")
	fired := c.armHook(hook)
	retryDone := c.triggerRetryAsync(segmentID)
	c.awaitHook(fired, hook)
	crashStatus := 0
	if applied {
		crashStatus = http.StatusCreated
		c.waitRequestStatus(http.MethodPost, rerunPath, crashStatus)
	}
	c.drain(retryDone)
	c.capture()

	segment := c.mustSegmentRow(segmentID)
	c.require(segment.State == "checking", "segment state at crash = %q, want checking", segment.State)
	wantAttempt := 1
	recoveryStatuses := []int{0, http.StatusCreated}
	if applied {
		wantAttempt = 2
		recoveryStatuses = []int{http.StatusCreated}
	}
	c.require(c.fakeRunAttempt(runID) == wantAttempt, "run attempt at crash = %d, want %d", c.fakeRunAttempt(runID), wantAttempt)
	crashRequireRequestStatuses(c, http.MethodPost, rerunPath, []int{crashStatus})
	rows := crashActionsOfKind(c.actionRows(), "rerun_failed_jobs")
	c.require(len(rows) == 1 && rows[0].Status == "pending",
		"rerun actions at crash = %+v, want one pending", rows)
	intent := c.decodeActionIntent(rows[0])
	c.require(intent["run_id"] == float64(runID) && intent["previous_attempt"] == float64(1),
		"rerun intent = %v, want run_id 900 previous_attempt 1", intent)
	c.require(crashEqualStrings(crashStoredEventTypes(c.h),
		[]string{"segment_accepted", "run_started", "run_finished", "segment_failed", "segment_retry_requested"}),
		"events at crash = %v", crashStoredEventTypes(c.h))

	c.restart()
	c.waitIdle()
	c.requireEventPrefix()

	crashRequireRequestStatuses(c, http.MethodPost, rerunPath, recoveryStatuses)
	runReads := c.requests(http.MethodGet, crashWorkflowRunPath(runID))
	rerunRequests := c.requests(http.MethodPost, rerunPath)
	if applied {
		c.require(len(runReads) > 0 && runReads[len(runReads)-1].Seq > rerunRequests[0].Seq,
			"recovery did not compare RunAttempt after crash: rerun=%+v run reads=%+v", rerunRequests, runReads)
	} else {
		c.require(len(runReads) > 0 && len(rerunRequests) == 2 &&
			rerunRequests[0].Seq < runReads[len(runReads)-1].Seq && runReads[len(runReads)-1].Seq < rerunRequests[1].Seq,
			"recovery order wrong: rerun=%+v run reads=%+v", rerunRequests, runReads)
	}
	rows = crashActionsOfKind(c.actionRows(), "rerun_failed_jobs")
	c.require(len(rows) == 1 && rows[0].Status == "done",
		"rerun actions after recovery = %+v, want one done", rows)
	result := c.decodeActionResult(rows[0])
	c.require(result["run_id"] == float64(runID) && result["attempt"] == float64(2),
		"rerun result after recovery = %v, want run_id 900 attempt 2", result)
	c.require(c.fakeRunAttempt(runID) == 2, "run attempt after recovery = %d, want 2", c.fakeRunAttempt(runID))
	segment = c.mustSegmentRow(segmentID)
	c.require(segment.State == "checking", "segment state after recovery = %q, want checking", segment.State)
	c.requireCrashRerunEventCounts()
}

func (c *crashRun) requireCrashRerunEventCounts() {
	c.t.Helper()
	events := c.events()
	c.require(crashEventCount(events, "segment_accepted") == 1,
		"segment_accepted count = %d, want 1", crashEventCount(events, "segment_accepted"))
	c.require(crashEventCount(events, "segment_failed") == 1,
		"segment_failed count = %d, want 1", crashEventCount(events, "segment_failed"))
	c.require(crashEventCount(events, "segment_retry_requested") == 1,
		"segment_retry_requested count = %d, want 1", crashEventCount(events, "segment_retry_requested"))
	c.require(crashEventCount(events, "run_finished") == 1,
		"run_finished count = %d, want 1", crashEventCount(events, "run_finished"))
	started := crashEventsOfType(events, "run_started")
	initial, retry := 0, 0
	for _, event := range started {
		switch event.Fields["trigger"] {
		case "initial":
			initial++
		case "retry":
			retry++
		}
	}
	c.require(initial == 1 && retry == 1,
		"run_started triggers = initial %d retry %d, want initial 1 retry 1", initial, retry)
	c.require(len(started) == 2, "run_started count = %d, want 2", len(started))
}

// TestCrashRecoveryPreservesAcceptedSegments checks accepted segments survive restart and land in order without duplicates.
func TestCrashRecoveryPreservesAcceptedSegments(t *testing.T) {
	c, base := newCrashRun(t, testkit.WithConfigOverride("train.self-hosted-labels", []string{"linux"}))
	const branch1 = "train/main/seg1"
	const branch2 = "train/main/seg2"
	worktree := c.h.Repo().Worktree("crash-multi")
	head1 := worktree.Commit(branch1, map[string]string{"crash/seg1.txt": "seg1\n"})
	worktree.Push(branch1)
	segment1 := c.submitHead(base, branch1, head1, "seg1")
	head2 := worktree.Commit(branch2, map[string]string{"crash/seg2.txt": "seg2\n"})
	worktree.Push(branch2)
	segment2 := c.submitHead(head1, branch2, head2, "seg2")

	status := c.status()
	c.require(len(status.Segments) == 2, "open segments before crash = %d, want 2", len(status.Segments))
	c.require(status.Segments[0].SegmentID == segment1 && status.Segments[0].State == "accepted" &&
		status.Segments[1].SegmentID == segment2 && status.Segments[1].State == "accepted",
		"open segments before crash = %+v, want accepted %d then %d", status.Segments, segment1, segment2)
	c.require(crashEqualStrings(crashStoredEventTypes(c.h), []string{"segment_accepted", "segment_accepted"}),
		"events before crash = %v, want two segment_accepted", crashStoredEventTypes(c.h))
	c.h.Kill("")
	c.h.GitHub().SetRunners(
		testkit.Runner{ID: 1, Name: "linux-1", Status: "online", Labels: []string{"self-hosted", "linux"}},
		testkit.Runner{ID: 2, Name: "linux-2", Status: "online", Labels: []string{"self-hosted", "linux"}},
	)
	c.capture()

	c.restart()
	c.waitIdle()
	c.requireEventPrefix()
	c.eventually("both segments checking with check requests", func() bool {
		row1, err1 := c.segmentRow(segment1)
		row2, err2 := c.segmentRow(segment2)
		return err1 == nil && err2 == nil &&
			row1.State == "checking" && row1.CheckPR.Valid && row1.CheckPR.Int64 > 0 &&
			row2.State == "checking" && row2.CheckPR.Valid && row2.CheckPR.Int64 > 0
	})

	c.h.GitHub().SetChecks(head1, testkit.CheckRun{
		ID: 1100, Name: "unit", AppID: 1, Status: "completed", Conclusion: "success", CheckSuiteID: 1101,
	})
	c.h.GitHub().SetChecks(head2, testkit.CheckRun{
		ID: 1200, Name: "unit", AppID: 1, Status: "completed", Conclusion: "success", CheckSuiteID: 1201,
	})
	c.syncOK()
	c.eventually("first segment landed", func() bool {
		row, err := c.segmentRow(segment1)
		return err == nil && row.State == "landed"
	})
	c.syncOK()
	c.eventually("second segment landed", func() bool {
		row, err := c.segmentRow(segment2)
		return err == nil && row.State == "landed"
	})
	c.waitIdle()
	c.requireEventPrefix()

	events := c.events()
	wantTypes := []string{
		"segment_accepted", "segment_accepted",
		"segment_passed", "segment_passed",
		"segment_landed", "segment_landed",
	}
	c.require(crashEqualStrings(crashEventTypes(events), wantTypes),
		"event types = %v, want %v", crashEventTypes(events), wantTypes)
	accepted := crashEventsOfType(events, "segment_accepted")
	landed := crashEventsOfType(events, "segment_landed")
	var acceptedIDs, landedIDs []int64
	for _, event := range accepted {
		acceptedIDs = append(acceptedIDs, *event.SegmentID)
	}
	for _, event := range landed {
		landedIDs = append(landedIDs, *event.SegmentID)
	}
	c.require(crashEqualInt64s(acceptedIDs, []int64{segment1, segment2}),
		"segment_accepted order = %v, want [%d %d]", acceptedIDs, segment1, segment2)
	c.require(crashEqualInt64s(landedIDs, []int64{segment1, segment2}),
		"segment_landed order = %v, want [%d %d]", landedIDs, segment1, segment2)
	c.require(landed[0].Fields["base"] == base && landed[0].Fields["head"] == head1,
		"first segment_landed fields = %v, want base %s head %s", landed[0].Fields, base, head1)
	c.require(landed[1].Fields["base"] == head1 && landed[1].Fields["head"] == head2,
		"second segment_landed fields = %v, want base %s head %s", landed[1].Fields, head1, head2)

	target := c.targetRow()
	c.require(target.TargetHead == head2 && target.NextBase == head2 && target.LastLandedHead == head2,
		"target snapshot = %+v, want head/next_base/last_landed %s", target, head2)
	remote, ok := c.h.Repo().RemoteHead("main")
	c.require(ok && remote == head2, "remote main = %q (exists=%t), want %s", remote, ok, head2)
	status = c.status()
	c.require(status.TargetHead == head2 && status.NextBase == head2 && len(status.Segments) == 0,
		"train.status = %+v, want head/next_base %s and no open segments", status, head2)
	patches := c.requests(http.MethodPatch, crashRefsPath("main"))
	c.require(len(patches) == 2, "landing PATCH count = %d, want 2", len(patches))
	sha1, force1 := c.decodePatchHead(patches[0])
	sha2, force2 := c.decodePatchHead(patches[1])
	c.require(sha1 == head1 && !force1 && sha2 == head2 && !force2,
		"landing PATCHes = [(%s,%t) (%s,%t)], want [(%s,false) (%s,false)]",
		sha1, force1, sha2, force2, head1, head2)
	for _, branch := range []string{branch1, branch2} {
		if _, exists := c.h.Repo().RemoteHead(branch); exists {
			c.fatalf("segment branch %s still exists after landing", branch)
		}
	}
	if faults := c.h.GitHub().UnconsumedFaults(); len(faults) > 0 {
		c.fatalf("unconsumed faults = %+v, want none", faults)
	}
}
