package l3

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/wangzw/merge-train/internal/testkit"
	"github.com/wangzw/merge-train/internal/testkit/mcp"
)

const (
	mcpWatchProtocol      = "2026-07-28"
	mcpWatchOldProtocol   = "2025-11-25"
	mcpWatchRequestedBy   = "mcp-watch-test"
	mcpWatchOperationTime = testkit.HangTimeout
	mcpWatchDrainTimeout  = 31 * time.Second
	mcpWatchDrainMargin   = 2 * time.Second
)

// TestMain sets the process GitHub token needed to construct the L2 harness in this package.
func TestMain(m *testing.M) {
	previous, had := os.LookupEnv("MERGE_TRAIN_GITHUB_TOKEN")
	if err := os.Setenv("MERGE_TRAIN_GITHUB_TOKEN", "testkit-github-token"); err != nil {
		panic(err)
	}
	code := m.Run()
	if had {
		_ = os.Setenv("MERGE_TRAIN_GITHUB_TOKEN", previous)
	} else {
		_ = os.Unsetenv("MERGE_TRAIN_GITHUB_TOKEN")
	}
	os.Exit(code)
}

var mcpWatchHTTPClient = &http.Client{Transport: &http.Transport{Proxy: nil}}

type mcpWatchReadyFrame struct {
	Type       string    `json:"type"`
	Target     string    `json:"target"`
	Cursor     int64     `json:"cursor"`
	ObservedAt time.Time `json:"observed_at"`
}

type mcpWatchStatusResponse struct {
	Target     string    `json:"target"`
	TargetHead string    `json:"target_head"`
	NextBase   string    `json:"next_base"`
	Cursor     int64     `json:"cursor"`
	ObservedAt time.Time `json:"observed_at"`
}

type mcpWatchEventsPage struct {
	Events     []json.RawMessage `json:"events"`
	NextCursor int64             `json:"next_cursor"`
	HasMore    bool              `json:"has_more"`
}

type mcpWatchSubmitResponse struct {
	SegmentID      int64   `json:"segment_id"`
	State          string  `json:"state"`
	Position       int     `json:"position"`
	VoidedSegments []int64 `json:"voided_segments"`
	Cursor         int64   `json:"cursor"`
}

type mcpWatchProgressEvent struct {
	Progress mcp.Progress
	Event    testkit.Event
	Raw      string
}

func mcpWatchHarness(t *testing.T, opts ...testkit.Option) *testkit.Harness {
	t.Helper()
	base := []testkit.Option{
		testkit.WithTier(testkit.TierL3),
		testkit.WithRepoFixture("linear"),
		testkit.WithGitHubToken("mcp-watch-token"),
		testkit.WithTimeout(testkit.HangTimeout),
		testkit.WithConfigOverride("train.poll-interval", time.Hour),
	}
	base = append(base, opts...)
	return testkit.NewHarness(t, base...)
}

func mcpWatchTargetArg(target string) string {
	return strings.ReplaceAll(target, "/", "~")
}

func mcpWatchConnect(t *testing.T, h *testkit.Harness, opts mcp.ConnectOptions) *mcp.Session {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), mcpWatchOperationTime)
	defer cancel()
	session, err := h.MCP().Connect(ctx, opts)
	if err != nil {
		t.Fatalf("connecting MCP session: %v", err)
	}
	t.Cleanup(func() { _ = session.Close() })
	return session
}

func mcpWatchCallPush(t *testing.T, session *mcp.Session, target string, token any) *mcp.PushStream {
	t.Helper()
	stream, err := session.CallPush(context.Background(), "train.watch", map[string]any{
		"target": mcpWatchTargetArg(target),
	}, mcp.CallOptions{ProgressToken: token})
	if err != nil {
		t.Fatalf("starting train.watch push call: %v", err)
	}
	t.Cleanup(func() { _ = stream.Close() })
	return stream
}

func mcpWatchOpen(t *testing.T, session *mcp.Session, target string, token any) (*mcp.PushStream, mcpWatchReadyFrame) {
	t.Helper()
	stream := mcpWatchCallPush(t, session, target, token)
	ready := mcpWatchReadReady(t, stream, token)
	return stream, ready
}

func mcpWatchRecvProgress(t *testing.T, stream *mcp.PushStream, timeout time.Duration, ctx context.Context) mcp.Progress {
	t.Helper()
	if ctx == nil {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(context.Background(), timeout)
		defer cancel()
	}
	progress, err := stream.Recv(ctx)
	if err != nil {
		t.Fatalf("receiving progress notification: %v", err)
	}
	return progress
}

func mcpWatchReadReady(t *testing.T, stream *mcp.PushStream, token any) mcpWatchReadyFrame {
	t.Helper()
	progress := mcpWatchRecvProgress(t, stream, mcpWatchOperationTime, nil)
	if fmt.Sprint(progress.Token) != fmt.Sprint(token) {
		t.Fatalf("ready progress token = %v, want %v", progress.Token, token)
	}
	if progress.SSEEvent != "message" {
		t.Fatalf("ready SSE event = %q, want message", progress.SSEEvent)
	}
	if progress.SSEID != "" {
		t.Fatalf("ready SSE id = %q, want empty", progress.SSEID)
	}
	var raw map[string]json.RawMessage
	if err := json.Unmarshal([]byte(progress.Message), &raw); err != nil {
		t.Fatalf("decoding ready data %q: %v", progress.Message, err)
	}
	for _, key := range []string{"type", "target", "cursor", "observed_at"} {
		if _, ok := raw[key]; !ok {
			t.Fatalf("ready data %s lacks %q", progress.Message, key)
		}
	}
	var ready mcpWatchReadyFrame
	if err := json.Unmarshal([]byte(progress.Message), &ready); err != nil {
		t.Fatalf("decoding ready frame %q: %v", progress.Message, err)
	}
	if ready.Type != "ready" {
		t.Fatalf("ready type = %q, want ready", ready.Type)
	}
	if ready.Target == "" || ready.ObservedAt.IsZero() {
		t.Fatalf("ready frame = %+v, want target and observed_at", ready)
	}
	return ready
}

func mcpWatchReadEvent(t *testing.T, stream *mcp.PushStream, token any, ctx context.Context, timeout time.Duration) mcpWatchProgressEvent {
	t.Helper()
	progress := mcpWatchRecvProgress(t, stream, timeout, ctx)
	if fmt.Sprint(progress.Token) != fmt.Sprint(token) {
		t.Fatalf("event progress token = %v, want %v", progress.Token, token)
	}
	if progress.SSEEvent != "message" {
		t.Fatalf("event SSE event = %q, want message", progress.SSEEvent)
	}
	if progress.SSEID != "" {
		t.Fatalf("event SSE id = %q, want empty", progress.SSEID)
	}
	var raw map[string]json.RawMessage
	if err := json.Unmarshal([]byte(progress.Message), &raw); err != nil {
		t.Fatalf("decoding watch event data %q: %v", progress.Message, err)
	}
	for _, key := range []string{"id", "type", "at", "target", "schema_version"} {
		if _, ok := raw[key]; !ok {
			t.Fatalf("watch event data lacks %q: %s", key, progress.Message)
		}
	}
	var event testkit.Event
	if err := json.Unmarshal([]byte(progress.Message), &event); err != nil {
		t.Fatalf("decoding watch event: %v", err)
	}
	if event.ID <= 0 || event.Type == "" || event.Target == "" {
		t.Fatalf("decoded watch event = %+v, want id, type and target", event)
	}
	return mcpWatchProgressEvent{Progress: progress, Event: event, Raw: progress.Message}
}

func mcpWatchReadbackSince(readyCursor int64, pushed []mcpWatchProgressEvent) int64 {
	if len(pushed) == 0 {
		return readyCursor
	}
	minimum := pushed[0].Event.ID - 1
	if readyCursor < minimum {
		return minimum
	}
	return readyCursor
}

func mcpWatchReadUntilID(t *testing.T, stream *mcp.PushStream, token any, wantID int64, timeout time.Duration) []mcpWatchProgressEvent {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	var events []mcpWatchProgressEvent
	var previousID int64
	for {
		item := mcpWatchReadEvent(t, stream, token, ctx, timeout)
		if item.Event.ID <= previousID {
			t.Fatalf("watch event id %d is not after previous %d", item.Event.ID, previousID)
		}
		previousID = item.Event.ID
		events = append(events, item)
		if item.Event.ID == wantID {
			return events
		}
		if item.Event.ID > wantID {
			t.Fatalf("watch event id %d passed sentinel %d", item.Event.ID, wantID)
		}
	}
}

func mcpWatchReadToEOF(t *testing.T, stream *mcp.PushStream, token any, timeout time.Duration) ([]mcpWatchProgressEvent, error) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	var events []mcpWatchProgressEvent
	for {
		progress, err := stream.Recv(ctx)
		if err != nil {
			if errors.Is(err, io.EOF) {
				return events, nil
			}
			if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) {
				t.Fatalf("timed out waiting for watch stream to end: %v", err)
			}
			return events, err
		}
		if fmt.Sprint(progress.Token) != fmt.Sprint(token) {
			t.Fatalf("stream-end progress token = %v, want %v", progress.Token, token)
		}
		var event testkit.Event
		if err := json.Unmarshal([]byte(progress.Message), &event); err != nil {
			t.Fatalf("decoding watch stream event %q: %v", progress.Message, err)
		}
		if event.ID <= 0 || event.Type == "" || event.Target == "" {
			t.Fatalf("decoded watch stream event = %+v, want id, type and target", event)
		}
		events = append(events, mcpWatchProgressEvent{Progress: progress, Event: event, Raw: progress.Message})
	}
}

func mcpWatchExpectError(t *testing.T, stream *mcp.PushStream, timeout time.Duration) error {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	progress, err := stream.Recv(ctx)
	if err == nil {
		t.Fatalf("expected a stream error, got progress %+v", progress)
	}
	if errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("timed out waiting for the watch stream error")
	}
	return err
}

func mcpWatchDoHTTP(h *testkit.Harness, method, path string, body any) (int, []byte, error) {
	var reader io.Reader
	if body != nil {
		switch value := body.(type) {
		case []byte:
			reader = bytes.NewReader(value)
		case string:
			reader = strings.NewReader(value)
		default:
			encoded, err := json.Marshal(value)
			if err != nil {
				return 0, nil, fmt.Errorf("encoding request body: %w", err)
			}
			reader = bytes.NewReader(encoded)
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), mcpWatchOperationTime)
	defer cancel()
	request, err := http.NewRequestWithContext(ctx, method, h.BaseURL()+path, reader)
	if err != nil {
		return 0, nil, err
	}
	if body != nil {
		request.Header.Set("Content-Type", "application/json")
	}
	response, err := mcpWatchHTTPClient.Do(request)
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

func mcpWatchHTTP(t *testing.T, h *testkit.Harness, method, path string, body any) (int, []byte) {
	t.Helper()
	status, data, err := mcpWatchDoHTTP(h, method, path, body)
	if err != nil {
		t.Fatalf("%s %s: %v", method, path, err)
	}
	return status, data
}

func mcpWatchRequireSuccess(t *testing.T, status int, body []byte, what string) {
	t.Helper()
	if status < 200 || status >= 300 {
		t.Fatalf("%s status = %d, body=%s", what, status, body)
	}
}

func mcpWatchPause(t *testing.T, h *testkit.Harness, target, reason string) {
	t.Helper()
	if len(reason) > 1024 {
		t.Fatalf("pause reason is %d bytes, want at most 1024", len(reason))
	}
	status, body := mcpWatchHTTP(t, h, http.MethodPost,
		"/api/v1/trains/"+url.PathEscape(mcpWatchTargetArg(target))+"/pause",
		map[string]any{"reason": reason, "requested_by": mcpWatchRequestedBy})
	mcpWatchRequireSuccess(t, status, body, "train.pause "+target)
}

func mcpWatchResume(t *testing.T, h *testkit.Harness, target, reason string) {
	t.Helper()
	status, body := mcpWatchHTTP(t, h, http.MethodPost,
		"/api/v1/trains/"+url.PathEscape(mcpWatchTargetArg(target))+"/resume",
		map[string]any{"reason": reason, "requested_by": mcpWatchRequestedBy})
	mcpWatchRequireSuccess(t, status, body, "train.resume "+target)
}

func mcpWatchStatus(t *testing.T, h *testkit.Harness, target string) mcpWatchStatusResponse {
	t.Helper()
	status, body := mcpWatchHTTP(t, h, http.MethodGet,
		"/api/v1/trains/"+url.PathEscape(mcpWatchTargetArg(target))+"/status", nil)
	mcpWatchRequireSuccess(t, status, body, "train.status "+target)
	var decoded mcpWatchStatusResponse
	if err := json.Unmarshal(body, &decoded); err != nil {
		t.Fatalf("decoding train.status response %s: %v", body, err)
	}
	return decoded
}

func mcpWatchHTTPEvents(t *testing.T, h *testkit.Harness, target string, since, until int64, limit int) mcpWatchEventsPage {
	t.Helper()
	page, status, body := mcpWatchTryHTTPEvents(h, target, since, until, limit)
	if status != http.StatusOK {
		t.Fatalf("train.events status = %d, body=%s", status, body)
	}
	return page
}

func mcpWatchTryHTTPEvents(h *testkit.Harness, target string, since, until int64, limit int) (mcpWatchEventsPage, int, []byte) {
	query := url.Values{}
	query.Set("since", strconv.FormatInt(since, 10))
	if until > 0 {
		query.Set("until", strconv.FormatInt(until, 10))
	}
	if limit > 0 {
		query.Set("limit", strconv.Itoa(limit))
	}
	path := "/api/v1/trains/" + url.PathEscape(mcpWatchTargetArg(target)) + "/events?" + query.Encode()
	status, body, err := mcpWatchDoHTTP(h, http.MethodGet, path, nil)
	if err != nil {
		return mcpWatchEventsPage{}, 0, []byte(err.Error())
	}
	if status != http.StatusOK {
		return mcpWatchEventsPage{}, status, body
	}
	var page mcpWatchEventsPage
	if err := json.Unmarshal(body, &page); err != nil {
		return mcpWatchEventsPage{}, status, body
	}
	return page, status, body
}

func mcpWatchDecodeRawEvent(t *testing.T, raw json.RawMessage) testkit.Event {
	t.Helper()
	var event testkit.Event
	if err := json.Unmarshal(raw, &event); err != nil {
		t.Fatalf("decoding raw event %s: %v", raw, err)
	}
	if event.ID <= 0 || event.Type == "" || event.Target == "" {
		t.Fatalf("decoded raw event = %+v, want id, type and target", event)
	}
	return event
}

func mcpWatchSubmit(t *testing.T, h *testkit.Harness, target, branch, head, base, tag string) mcpWatchSubmitResponse {
	t.Helper()
	status, body := mcpWatchHTTP(t, h, http.MethodPost, "/api/v1/trains/submit", map[string]any{
		"target":       target,
		"branch":       branch,
		"head":         head,
		"base":         base,
		"tag":          tag,
		"requested_by": mcpWatchRequestedBy,
	})
	mcpWatchRequireSuccess(t, status, body, "train.submit "+branch)
	var decoded mcpWatchSubmitResponse
	if err := json.Unmarshal(body, &decoded); err != nil {
		t.Fatalf("decoding train.submit response %s: %v", body, err)
	}
	return decoded
}

func mcpWatchNewBranch(t *testing.T, h *testkit.Harness, worktree *testkit.Worktree, branch, file, content string) string {
	t.Helper()
	head := worktree.Commit(branch, map[string]string{file: content})
	worktree.Push(branch)
	return head
}

func mcpWatchRequireRawEventsEqual(t *testing.T, pushed []mcpWatchProgressEvent, raw []json.RawMessage, wantTypes []string) []testkit.Event {
	t.Helper()
	if len(pushed) != len(raw) {
		t.Fatalf("received %d pushed events, want %d", len(pushed), len(raw))
	}
	if len(wantTypes) > 0 && len(wantTypes) != len(raw) {
		t.Fatalf("wantTypes has %d entries, want %d", len(wantTypes), len(raw))
	}
	events := make([]testkit.Event, 0, len(raw))
	seen := make(map[int64]int, len(raw))
	for i, item := range raw {
		event := mcpWatchDecodeRawEvent(t, item)
		if pushed[i].Event.ID != event.ID {
			t.Errorf("pushed event %d id = %d, want %d", i, pushed[i].Event.ID, event.ID)
		}
		if pushed[i].Raw != string(item) {
			t.Errorf("pushed event %d message = %s, want %s", i, pushed[i].Raw, item)
		}
		if len(wantTypes) > 0 && event.Type != wantTypes[i] {
			t.Errorf("event %d type = %q, want %q", i, event.Type, wantTypes[i])
		}
		seen[event.ID]++
		if seen[event.ID] != 1 {
			t.Errorf("event %d delivered %d times, want once", event.ID, seen[event.ID])
		}
		events = append(events, event)
	}
	return events
}

func mcpWatchReadMCPCall(t *testing.T, session *mcp.Session, name string, args map[string]any) *mcp.CallResult {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), mcpWatchOperationTime)
	defer cancel()
	result, err := session.Call(ctx, name, args)
	if err != nil {
		t.Fatalf("MCP call %s: %v", name, err)
	}
	if result == nil || len(result.Content) == 0 {
		t.Fatalf("MCP call %s returned no content: %+v", name, result)
	}
	return result
}

func mcpWatchMCPStatus(t *testing.T, session *mcp.Session, target string) mcpWatchStatusResponse {
	t.Helper()
	result := mcpWatchReadMCPCall(t, session, "train.status", map[string]any{
		"target": mcpWatchTargetArg(target),
	})
	if result.IsError {
		t.Fatalf("MCP train.status error: %s", result.Content[0])
	}
	var decoded mcpWatchStatusResponse
	if err := json.Unmarshal([]byte(result.Content[0]), &decoded); err != nil {
		t.Fatalf("decoding MCP train.status %s: %v", result.Content[0], err)
	}
	return decoded
}

func mcpWatchMCPEvents(t *testing.T, session *mcp.Session, target string, since, until int64, limit int) (mcpWatchEventsPage, *mcp.CallResult) {
	t.Helper()
	args := map[string]any{
		"target": mcpWatchTargetArg(target),
		"since":  strconv.FormatInt(since, 10),
		"limit":  strconv.Itoa(limit),
	}
	if until > 0 {
		args["until"] = strconv.FormatInt(until, 10)
	}
	result := mcpWatchReadMCPCall(t, session, "train.events", args)
	if result.IsError {
		return mcpWatchEventsPage{}, result
	}
	var page mcpWatchEventsPage
	if err := json.Unmarshal([]byte(result.Content[0]), &page); err != nil {
		t.Fatalf("decoding MCP train.events %s: %v", result.Content[0], err)
	}
	return page, result
}

// TestMCPWatchReadyProgressAndEventCursor checks MCP watch delivers ready then every event in cursor order with exact event messages.
func TestMCPWatchReadyProgressAndEventCursor(t *testing.T) {
	h := mcpWatchHarness(t)
	h.Start()
	mcpWatchPause(t, h, "main", "before-watch")
	baseline := mcpWatchStatus(t, h, "main").Cursor
	if baseline <= 0 {
		t.Fatalf("baseline cursor = %d, want positive event cursor", baseline)
	}
	beforePage := mcpWatchHTTPEvents(t, h, "main", 0, baseline, 10)
	if len(beforePage.Events) != 1 {
		t.Fatalf("events before watch = %d, want 1", len(beforePage.Events))
	}
	beforeEvent := mcpWatchDecodeRawEvent(t, beforePage.Events[0])

	session := mcpWatchConnect(t, h, mcp.ConnectOptions{})
	token := "mcp-watch-ready-token"
	stream, ready := mcpWatchOpen(t, session, "main", token)
	if ready.Target != "main" {
		t.Fatalf("ready target = %q, want main", ready.Target)
	}
	if ready.Cursor != baseline || ready.Cursor != beforeEvent.ID {
		t.Fatalf("ready cursor = %d, want baseline %d", ready.Cursor, baseline)
	}
	if !ready.ObservedAt.After(time.Time{}) {
		t.Fatalf("ready observed_at = %v, want non-zero", ready.ObservedAt)
	}

	mcpWatchResume(t, h, "main", "after-ready-1")
	mcpWatchPause(t, h, "main", "after-ready-2")
	mcpWatchResume(t, h, "main", "after-ready-3")
	latest := mcpWatchStatus(t, h, "main").Cursor
	page := mcpWatchHTTPEvents(t, h, "main", baseline, latest, 100)
	if len(page.Events) != 3 || page.HasMore {
		t.Fatalf("events after ready = %d (has_more=%v), want 3", len(page.Events), page.HasMore)
	}

	pushed := make([]mcpWatchProgressEvent, 0, len(page.Events))
	for range page.Events {
		pushed = append(pushed, mcpWatchReadEvent(t, stream, token, nil, mcpWatchOperationTime))
	}
	events := mcpWatchRequireRawEventsEqual(t, pushed, page.Events, []string{"target_resumed", "target_paused", "target_resumed"})
	for i, event := range events {
		if event.ID <= baseline {
			t.Errorf("pushed event %d id = %d, want after baseline %d", i, event.ID, baseline)
		}
		if event.ID == beforeEvent.ID {
			t.Errorf("pre-ready event %d was pushed", beforeEvent.ID)
		}
		if pushed[i].Progress.Progress <= 0 {
			t.Errorf("pushed event %d progress = %d, want positive", i, pushed[i].Progress.Progress)
		}
	}
	if err := stream.Close(); err != nil {
		t.Fatalf("closing watch stream: %v", err)
	}
	_ = mcpWatchExpectError(t, stream, mcpWatchOperationTime)
}

// TestMCPWatchRejectsMissingTokenAndOldProtocol checks speed mcp refuses push calls without a token or on an old protocol.
func TestMCPWatchRejectsMissingTokenAndOldProtocol(t *testing.T) {
	h := mcpWatchHarness(t)
	h.Start()
	session := mcpWatchConnect(t, h, mcp.ConnectOptions{ProtocolVersion: mcpWatchProtocol})

	const missingTokenText = "this is a push tool call, and it requires a progress token in params._meta, as a string or a number"
	result := mcpWatchReadMCPCall(t, session, "train.watch", map[string]any{"target": "main"})
	if !result.IsError {
		t.Fatal("tokenless train.watch Call did not return an error result")
	}
	if result.Content[0] != missingTokenText {
		t.Fatalf("tokenless train.watch error = %q, want %q", result.Content[0], missingTokenText)
	}
	stream := mcpWatchCallPush(t, session, "main", nil)
	err := mcpWatchExpectError(t, stream, mcpWatchOperationTime)
	if err.Error() != missingTokenText {
		t.Fatalf("tokenless push Recv error = %q, want %q", err, missingTokenText)
	}
	_ = stream.Close()

	oldSession := mcpWatchConnect(t, h, mcp.ConnectOptions{ProtocolVersion: mcpWatchOldProtocol})
	const oldProtocolText = `this is a push tool call, and it requires protocol version 2026-07-28 or later; the request negotiated "2025-11-25"`
	oldResult := mcpWatchReadMCPCall(t, oldSession, "train.watch", map[string]any{"target": "main"})
	if !oldResult.IsError {
		t.Fatal("old-protocol train.watch Call did not return an error result")
	}
	if oldResult.Content[0] != oldProtocolText {
		t.Fatalf("old-protocol train.watch error = %q, want %q", oldResult.Content[0], oldProtocolText)
	}
	oldStream := mcpWatchCallPush(t, oldSession, "main", "old-protocol-token")
	oldErr := mcpWatchExpectError(t, oldStream, mcpWatchOperationTime)
	if oldErr.Error() != oldProtocolText {
		t.Fatalf("old-protocol push Recv error = %q, want %q", oldErr, oldProtocolText)
	}
	_ = oldStream.Close()

	validStream, ready := mcpWatchOpen(t, session, "main", "valid-after-refusals")
	if ready.Target != "main" {
		t.Fatalf("valid watch ready target = %q, want main", ready.Target)
	}
	if err := validStream.Close(); err != nil {
		t.Fatalf("closing valid watch stream: %v", err)
	}
}

type mcpWatchSSEFrame struct {
	Event string
	ID    string
	Data  string
}

func mcpWatchReadSSEFrame(reader *bufio.Reader) (mcpWatchSSEFrame, error) {
	var frame mcpWatchSSEFrame
	var data []string
	sawField := false
	for {
		line, err := reader.ReadString('\n')
		if err != nil {
			return mcpWatchSSEFrame{}, err
		}
		line = strings.TrimSuffix(line, "\n")
		line = strings.TrimSuffix(line, "\r")
		if line == "" {
			if !sawField {
				continue
			}
			frame.Data = strings.Join(data, "\n")
			return frame, nil
		}
		if strings.HasPrefix(line, ":") {
			continue
		}
		field, value, ok := strings.Cut(line, ":")
		if !ok {
			return mcpWatchSSEFrame{}, fmt.Errorf("malformed SSE line %q", line)
		}
		value = strings.TrimPrefix(value, " ")
		sawField = true
		switch field {
		case "event":
			frame.Event = value
		case "id":
			frame.ID = value
		case "data":
			data = append(data, value)
		default:
			return mcpWatchSSEFrame{}, fmt.Errorf("unexpected SSE field %q", field)
		}
	}
}

func mcpWatchRuntimePID(t *testing.T, h *testkit.Harness) int {
	t.Helper()
	path := hostLifecycleRuntimeRecordPath(h.ProjectDir())
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("reading runtime record %s: %v", path, err)
	}
	var record struct {
		PID int `json:"pid"`
	}
	if err := json.Unmarshal(data, &record); err != nil {
		t.Fatalf("decoding runtime record %s: %v", path, err)
	}
	if record.PID <= 0 {
		t.Fatalf("runtime record %s pid = %d, want positive", path, record.PID)
	}
	return record.PID
}

func mcpWatchHexPort(address string) int {
	index := strings.LastIndexByte(address, ':')
	if index < 0 {
		return -1
	}
	port, err := strconv.ParseInt(address[index+1:], 16, 32)
	if err != nil {
		return -1
	}
	return int(port)
}

func mcpWatchServerFDInodes(t *testing.T, pid int) map[string]struct{} {
	t.Helper()
	fdDir := fmt.Sprintf("/proc/%d/fd", pid)
	entries, err := os.ReadDir(fdDir)
	if err != nil {
		t.Fatalf("reading server file descriptors: %v", err)
	}
	inodes := make(map[string]struct{}, len(entries))
	for _, entry := range entries {
		target, err := os.Readlink(filepath.Join(fdDir, entry.Name()))
		if err != nil {
			continue
		}
		if strings.HasPrefix(target, "socket:[") && strings.HasSuffix(target, "]") {
			inode := strings.TrimSuffix(strings.TrimPrefix(target, "socket:["), "]")
			inodes[inode] = struct{}{}
		}
	}
	return inodes
}

func mcpWatchServerConnectionInode(t *testing.T, pid, serverPort, clientPort int) (string, bool) {
	t.Helper()
	inodes := mcpWatchServerFDInodes(t, pid)
	for _, name := range []string{"tcp", "tcp6"} {
		data, err := os.ReadFile(fmt.Sprintf("/proc/%d/net/%s", pid, name))
		if err != nil {
			if errors.Is(err, os.ErrNotExist) {
				continue
			}
			t.Fatalf("reading server %s sockets: %v", name, err)
		}
		for _, line := range strings.Split(string(data), "\n")[1:] {
			fields := strings.Fields(line)
			if len(fields) < 10 {
				continue
			}
			if mcpWatchHexPort(fields[1]) != serverPort || mcpWatchHexPort(fields[2]) != clientPort {
				continue
			}
			if _, ok := inodes[fields[9]]; ok {
				return fields[9], true
			}
		}
	}
	return "", false
}

func mcpWatchRequireServerConnectionClosed(t *testing.T, pid int, inode string, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		if _, open := mcpWatchServerFDInodes(t, pid)[inode]; !open {
			return
		}
		if !time.Now().Before(deadline) {
			t.Fatalf("merge-train serve still holds raw watch socket inode %s after write failure", inode)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func mcpWatchDialRawSSE(t *testing.T, h *testkit.Harness, target string) (net.Conn, *http.Response, *bufio.Reader, mcpWatchReadyFrame) {
	t.Helper()
	address := strings.TrimPrefix(h.BaseURL(), "http://")
	dialer := net.Dialer{
		Timeout: mcpWatchOperationTime,
		Control: func(_, _ string, raw syscall.RawConn) error {
			var optionErr error
			if err := raw.Control(func(fd uintptr) {
				optionErr = syscall.SetsockoptInt(int(fd), syscall.SOL_SOCKET, syscall.SO_RCVBUF, 4096)
			}); err != nil {
				return err
			}
			return optionErr
		},
	}
	conn, err := dialer.Dial("tcp", address)
	if err != nil {
		t.Fatalf("dialing raw watch client: %v", err)
	}
	if err := conn.SetWriteDeadline(time.Now().Add(mcpWatchOperationTime)); err != nil {
		_ = conn.Close()
		t.Fatalf("setting raw watch write deadline: %v", err)
	}
	path := "/api/v1/trains/" + url.PathEscape(mcpWatchTargetArg(target)) + "/watch"
	if _, err := fmt.Fprintf(conn, "GET %s HTTP/1.1\r\nHost: %s\r\nAccept: text/event-stream\r\nConnection: close\r\n\r\n", path, address); err != nil {
		_ = conn.Close()
		t.Fatalf("writing raw watch request: %v", err)
	}
	if err := conn.SetWriteDeadline(time.Time{}); err != nil {
		_ = conn.Close()
		t.Fatalf("clearing raw watch write deadline: %v", err)
	}
	if err := conn.SetReadDeadline(time.Now().Add(mcpWatchOperationTime)); err != nil {
		_ = conn.Close()
		t.Fatalf("setting raw watch header deadline: %v", err)
	}
	headerReader := bufio.NewReader(conn)
	request, err := http.NewRequest(http.MethodGet, "http://"+address+path, nil)
	if err != nil {
		_ = conn.Close()
		t.Fatalf("building raw watch request: %v", err)
	}
	response, err := http.ReadResponse(headerReader, request)
	if err != nil {
		_ = conn.Close()
		t.Fatalf("reading raw watch response headers: %v", err)
	}
	if response.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(response.Body)
		_ = response.Body.Close()
		_ = conn.Close()
		t.Fatalf("raw watch status = %d, body=%s", response.StatusCode, body)
	}
	if contentType := response.Header.Get("Content-Type"); !strings.HasPrefix(contentType, "text/event-stream") {
		_ = response.Body.Close()
		_ = conn.Close()
		t.Fatalf("raw watch Content-Type = %q, want text/event-stream", contentType)
	}
	if err := conn.SetReadDeadline(time.Now().Add(mcpWatchOperationTime)); err != nil {
		_ = response.Body.Close()
		_ = conn.Close()
		t.Fatalf("setting raw watch ready deadline: %v", err)
	}
	bodyReader := bufio.NewReader(response.Body)
	frame, err := mcpWatchReadSSEFrame(bodyReader)
	if err != nil {
		_ = response.Body.Close()
		_ = conn.Close()
		t.Fatalf("reading raw ready frame: %v", err)
	}
	if frame.Event != "message" || frame.ID != "" {
		_ = response.Body.Close()
		_ = conn.Close()
		t.Fatalf("raw ready frame = %+v, want message without id", frame)
	}
	var ready mcpWatchReadyFrame
	if err := json.Unmarshal([]byte(frame.Data), &ready); err != nil {
		_ = response.Body.Close()
		_ = conn.Close()
		t.Fatalf("decoding raw ready frame %q: %v", frame.Data, err)
	}
	if ready.Type != "ready" || ready.Target != target {
		_ = response.Body.Close()
		_ = conn.Close()
		t.Fatalf("raw ready = %+v, want ready for %s", ready, target)
	}
	if err := conn.SetReadDeadline(time.Time{}); err != nil {
		_ = response.Body.Close()
		_ = conn.Close()
		t.Fatalf("clearing raw watch ready deadline: %v", err)
	}
	return conn, response, bodyReader, ready
}

func mcpWatchCloseReset(t *testing.T, conn net.Conn) {
	t.Helper()
	if tcp, ok := conn.(*net.TCPConn); ok {
		if err := tcp.SetLinger(0); err != nil {
			t.Fatalf("setting linger 0 on raw watch connection: %v", err)
		}
	}
	if err := conn.Close(); err != nil {
		t.Fatalf("closing raw watch connection: %v", err)
	}
}

func mcpWatchDrainRawSSE(t *testing.T, conn net.Conn, response *http.Response, reader *bufio.Reader, timeout time.Duration) []mcpWatchSSEFrame {
	t.Helper()
	if err := conn.SetReadDeadline(time.Now().Add(timeout)); err != nil {
		t.Fatalf("setting raw watch read deadline: %v", err)
	}
	var frames []mcpWatchSSEFrame
	for {
		frame, err := mcpWatchReadSSEFrame(reader)
		if err != nil {
			if netErr, ok := err.(net.Error); ok && netErr.Timeout() {
				t.Fatalf("raw watch stream did not end within %s; received %d frames", timeout, len(frames))
			}
			break
		}
		if frame.Event != "message" {
			t.Fatalf("raw watch frame event = %q, want message", frame.Event)
		}
		if frame.ID != "" {
			t.Fatalf("raw watch frame id = %q, want empty", frame.ID)
		}
		frames = append(frames, frame)
	}
	_ = response.Body.Close()
	_ = conn.Close()
	return frames
}

// TestMCPWatchReadyRegistrationAtomic checks concurrent submit and pause races with watch registration never miss or duplicate events.
func TestMCPWatchReadyRegistrationAtomic(t *testing.T) {
	h := mcpWatchHarness(t)
	h.Start()
	base, ok := h.Repo().RemoteHead("main")
	if !ok {
		t.Fatal("remote main branch is missing")
	}
	worktree := h.Repo().Worktree("mcp-watch-atomic-submit")
	atomicBranch := "train/main/atomic-submit"
	atomicHead := mcpWatchNewBranch(t, h, worktree, atomicBranch, "atomic/submit.txt", "submit\n")

	session := mcpWatchConnect(t, h, mcp.ConnectOptions{ProtocolVersion: mcpWatchProtocol})
	const submitToken = "mcp-watch-atomic-submit-ready"
	type submitWatchStart struct {
		stream *mcp.PushStream
		err    error
	}
	type submitHTTPResult struct {
		status int
		body   []byte
		err    error
	}
	start := make(chan struct{})
	watchCh := make(chan submitWatchStart, 1)
	submitCh := make(chan submitHTTPResult, 1)
	go func() {
		<-start
		stream, err := session.CallPush(context.Background(), "train.watch", map[string]any{
			"target": "main",
		}, mcp.CallOptions{ProgressToken: submitToken})
		watchCh <- submitWatchStart{stream: stream, err: err}
	}()
	go func() {
		<-start
		status, body, err := mcpWatchDoHTTP(h, http.MethodPost, "/api/v1/trains/submit", map[string]any{
			"target":       "main",
			"branch":       atomicBranch,
			"head":         atomicHead,
			"base":         base,
			"tag":          atomicBranch,
			"requested_by": mcpWatchRequestedBy,
		})
		submitCh <- submitHTTPResult{status: status, body: body, err: err}
	}()
	close(start)
	watchStart := <-watchCh
	if watchStart.err != nil {
		t.Fatalf("starting atomic submit watch: %v", watchStart.err)
	}
	submitHTTP := <-submitCh
	if submitHTTP.err != nil {
		t.Fatalf("atomic submit race: %v", submitHTTP.err)
	}
	mcpWatchRequireSuccess(t, submitHTTP.status, submitHTTP.body, "atomic submit race")
	var submitResult mcpWatchSubmitResponse
	if err := json.Unmarshal(submitHTTP.body, &submitResult); err != nil {
		t.Fatalf("decoding atomic submit response %s: %v", submitHTTP.body, err)
	}
	submitStream := watchStart.stream
	t.Cleanup(func() { _ = submitStream.Close() })
	ready := mcpWatchReadReady(t, submitStream, submitToken)
	if ready.Cursor != 0 && ready.Cursor != submitResult.Cursor {
		t.Fatalf("atomic ready cursor = %d, want 0 or submit cursor %d", ready.Cursor, submitResult.Cursor)
	}
	mcpWatchPause(t, h, "main", "atomic-submit-sentinel")
	sentinel := mcpWatchStatus(t, h, "main").Cursor
	pushed := mcpWatchReadUntilID(t, submitStream, submitToken, sentinel, mcpWatchOperationTime)
	fullPage := mcpWatchHTTPEvents(t, h, "main", 0, sentinel, 100)
	var expected []json.RawMessage
	accepted := 0
	for _, raw := range fullPage.Events {
		event := mcpWatchDecodeRawEvent(t, raw)
		if event.Type == "segment_accepted" {
			accepted++
			if event.ID != submitResult.Cursor {
				t.Fatalf("accepted event id = %d, want submit cursor %d", event.ID, submitResult.Cursor)
			}
		}
		if event.ID > ready.Cursor {
			expected = append(expected, raw)
		}
	}
	if accepted != 1 {
		t.Fatalf("accepted events = %d, want 1", accepted)
	}
	mcpWatchRequireRawEventsEqual(t, pushed, expected, nil)
	acceptedPushed := false
	for _, item := range pushed {
		if item.Event.ID == submitResult.Cursor {
			acceptedPushed = true
		}
	}
	if submitResult.Cursor <= ready.Cursor && acceptedPushed {
		t.Fatalf("accepted event %d was in ready baseline %d and also pushed", submitResult.Cursor, ready.Cursor)
	}
	if submitResult.Cursor > ready.Cursor && !acceptedPushed {
		t.Fatalf("accepted event %d is after ready baseline %d but was not pushed", submitResult.Cursor, ready.Cursor)
	}
	if err := submitStream.Close(); err != nil {
		t.Fatalf("closing atomic submit watch stream: %v", err)
	}
	mcpWatchResume(t, h, "main", "atomic-submit-resume")

	const rounds = 4
	for round := 0; round < rounds; round++ {
		token := fmt.Sprintf("mcp-watch-atomic-%d", round)
		reason := fmt.Sprintf("atomic-%d", round)
		type watchStart struct {
			stream *mcp.PushStream
			err    error
		}
		type pauseResult struct {
			status int
			body   []byte
			err    error
		}
		start := make(chan struct{})
		watchCh := make(chan watchStart, 1)
		pauseCh := make(chan pauseResult, 1)
		go func() {
			<-start
			stream, err := session.CallPush(context.Background(), "train.watch", map[string]any{
				"target": "main",
			}, mcp.CallOptions{ProgressToken: token})
			watchCh <- watchStart{stream: stream, err: err}
		}()
		go func() {
			<-start
			status, body, err := mcpWatchDoHTTP(h, http.MethodPost, "/api/v1/trains/main/pause", map[string]any{
				"reason":       reason,
				"requested_by": mcpWatchRequestedBy,
			})
			pauseCh <- pauseResult{status: status, body: body, err: err}
		}()
		close(start)

		watchResult := <-watchCh
		if watchResult.err != nil {
			t.Fatalf("round %d starting watch: %v", round, watchResult.err)
		}
		stream := watchResult.stream
		t.Cleanup(func() { _ = stream.Close() })
		pause := <-pauseCh
		if pause.err != nil {
			t.Fatalf("round %d pause request: %v", round, pause.err)
		}
		mcpWatchRequireSuccess(t, pause.status, pause.body, fmt.Sprintf("round %d pause", round))

		ready := mcpWatchReadReady(t, stream, token)
		pauseID := mcpWatchStatus(t, h, "main").Cursor
		mcpWatchResume(t, h, "main", "atomic-resume-"+strconv.Itoa(round))
		resumeID := mcpWatchStatus(t, h, "main").Cursor
		if resumeID <= pauseID {
			t.Fatalf("round %d resume cursor %d is not after pause cursor %d", round, resumeID, pauseID)
		}
		if resumeID <= ready.Cursor {
			t.Fatalf("round %d resume event %d is not after ready baseline %d", round, resumeID, ready.Cursor)
		}
		page := mcpWatchHTTPEvents(t, h, "main", ready.Cursor, resumeID, 100)
		pushed := mcpWatchReadUntilID(t, stream, token, resumeID, mcpWatchOperationTime)
		mcpWatchRequireRawEventsEqual(t, pushed, page.Events, nil)
		pausePushed := false
		for i, item := range pushed {
			if item.Event.ID <= ready.Cursor {
				t.Errorf("round %d pushed event %d (id %d) is not after ready baseline %d", round, i, item.Event.ID, ready.Cursor)
			}
			if item.Event.ID == pauseID {
				pausePushed = true
			}
		}
		if pauseID <= ready.Cursor {
			if pausePushed {
				t.Errorf("round %d pause event %d was in the ready baseline %d but was also pushed", round, pauseID, ready.Cursor)
			}
			if ready.Cursor != pauseID {
				t.Errorf("round %d ready baseline = %d, want pause event %d", round, ready.Cursor, pauseID)
			}
		} else if !pausePushed {
			t.Errorf("round %d pause event %d is after ready baseline %d but was not pushed", round, pauseID, ready.Cursor)
		}
		if err := stream.Close(); err != nil {
			t.Fatalf("round %d closing watch stream: %v", round, err)
		}
	}
}

// TestMCPWatchConcurrentSubmitArrivesOnce checks concurrent submissions produce one accepted event delivered once in order.
func TestMCPWatchConcurrentSubmitArrivesOnce(t *testing.T) {
	h := mcpWatchHarness(t, testkit.WithConfigOverride("train.self-hosted-labels", []string{"linux"}))
	h.Start()
	base, ok := h.Repo().RemoteHead("main")
	if !ok {
		t.Fatal("remote main branch is missing")
	}
	type branchSpec struct {
		branch string
		head   string
	}
	branches := make([]branchSpec, 4)
	for i := range branches {
		worktree := h.Repo().Worktree(fmt.Sprintf("mcp-watch-race-%d", i))
		branch := fmt.Sprintf("train/main/race-%d", i)
		head := mcpWatchNewBranch(t, h, worktree, branch, fmt.Sprintf("race/%d.txt", i), fmt.Sprintf("race %d\n", i))
		branches[i] = branchSpec{branch: branch, head: head}
	}
	session := mcpWatchConnect(t, h, mcp.ConnectOptions{ProtocolVersion: mcpWatchProtocol})
	token := "mcp-watch-concurrent-submit"
	stream, ready := mcpWatchOpen(t, session, "main", token)

	type submitResult struct {
		branch string
		head   string
		status int
		body   []byte
		err    error
	}
	start := make(chan struct{})
	results := make(chan submitResult, len(branches))
	for _, spec := range branches {
		go func(spec branchSpec) {
			<-start
			status, body, err := mcpWatchDoHTTP(h, http.MethodPost, "/api/v1/trains/submit", map[string]any{
				"target":       "main",
				"branch":       spec.branch,
				"head":         spec.head,
				"base":         base,
				"tag":          spec.branch,
				"requested_by": mcpWatchRequestedBy,
			})
			results <- submitResult{branch: spec.branch, head: spec.head, status: status, body: body, err: err}
		}(spec)
	}
	close(start)

	var winner mcpWatchSubmitResponse
	var winnerBranch, winnerHead string
	winners := 0
	losers := 0
	for range branches {
		result := <-results
		if result.err != nil {
			t.Fatalf("concurrent submit %s: %v", result.branch, result.err)
		}
		if result.status >= 200 && result.status < 300 {
			winners++
			if err := json.Unmarshal(result.body, &winner); err != nil {
				t.Fatalf("decoding winning submit response %s: %v", result.body, err)
			}
			winnerBranch, winnerHead = result.branch, result.head
			continue
		}
		if result.status != http.StatusConflict {
			t.Fatalf("concurrent submit %s status = %d, want 2xx or 409; body=%s", result.branch, result.status, result.body)
		}
		var document map[string]any
		if err := json.Unmarshal(result.body, &document); err != nil {
			t.Fatalf("decoding conflict problem %s: %v", result.body, err)
		}
		if document["type"] != "urn:merge-train:conflict" {
			t.Fatalf("conflict problem type = %v, want urn:merge-train:conflict", document["type"])
		}
		losers++
	}
	if winners != 1 || losers != len(branches)-1 {
		t.Fatalf("concurrent submits: winners=%d losers=%d, want 1 and %d", winners, losers, len(branches)-1)
	}
	if winner.State != "accepted" || winner.SegmentID == 0 || winner.Position != 1 {
		t.Fatalf("winning submit response = %+v, want accepted position 1", winner)
	}

	duplicate := mcpWatchSubmit(t, h, "main", winnerBranch, winnerHead, base, winnerBranch)
	if duplicate.SegmentID != winner.SegmentID || duplicate.State != winner.State {
		t.Fatalf("idempotent duplicate submit = %+v, want segment %d state %q", duplicate, winner.SegmentID, winner.State)
	}

	mcpWatchPause(t, h, "main", "after-concurrent-submits")
	sentinel := mcpWatchStatus(t, h, "main").Cursor
	pushed := mcpWatchReadUntilID(t, stream, token, sentinel, mcpWatchOperationTime)
	page := mcpWatchHTTPEvents(t, h, "main", ready.Cursor, sentinel, 100)
	events := mcpWatchRequireRawEventsEqual(t, pushed, page.Events, []string{"segment_accepted", "target_paused"})
	accepted := events[0]
	if accepted.SegmentID == nil || *accepted.SegmentID != winner.SegmentID {
		t.Fatalf("accepted event segment id = %v, want %d", accepted.SegmentID, winner.SegmentID)
	}
	if got, _ := accepted.Fields["head"].(string); got != winnerHead {
		t.Fatalf("accepted event head = %q, want %q", got, winnerHead)
	}
	if got, _ := accepted.Fields["branch"].(string); got != winnerBranch {
		t.Fatalf("accepted event branch = %q, want %q", got, winnerBranch)
	}
	var segments int
	if err := h.ReadOnlyDB().QueryRow("SELECT COUNT(*) FROM segments WHERE target = ? AND ended IS NULL", "main").Scan(&segments); err != nil {
		t.Fatalf("counting open main segments: %v", err)
	}
	if segments != 1 {
		t.Fatalf("open main segments = %d, want 1", segments)
	}
	if err := stream.Close(); err != nil {
		t.Fatalf("closing concurrent submit watch stream: %v", err)
	}
}

// TestMCPWatchAutoRegisterDeletionAndIsolation checks watch auto-registers targets, ends on deletion and isolates watchers by target.
func TestMCPWatchAutoRegisterDeletionAndIsolation(t *testing.T) {
	h := mcpWatchHarness(t, testkit.WithConfigOverride("train.allowed-targets", []string{"main", "integ/*"}))
	h.Start()
	worktree := h.Repo().Worktree("mcp-watch-integ-setup")
	integHead := mcpWatchNewBranch(t, h, worktree, "integ/release-1", "integ.txt", "release\n")
	var existing int
	if err := h.ReadOnlyDB().QueryRow("SELECT COUNT(*) FROM targets WHERE target = ?", "integ/release-1").Scan(&existing); err != nil {
		t.Fatalf("counting integ targets before watch: %v", err)
	}
	if existing != 0 {
		t.Fatalf("integ/release-1 targets before watch = %d, want 0", existing)
	}

	session := mcpWatchConnect(t, h, mcp.ConnectOptions{ProtocolVersion: mcpWatchProtocol})
	integToken := "mcp-watch-integ"
	integStream, integReady := mcpWatchOpen(t, session, "integ/release-1", integToken)
	if integReady.Target != "integ/release-1" || integReady.Cursor != 0 {
		t.Fatalf("integ ready = %+v, want target integ/release-1 cursor 0", integReady)
	}
	var targetHead, nextBase, lastLanded string
	var invalidNull int
	if err := h.ReadOnlyDB().QueryRow(
		"SELECT target_head, next_base, last_landed_head, (invalid_at IS NULL) FROM targets WHERE target = ?",
		"integ/release-1").Scan(&targetHead, &nextBase, &lastLanded, &invalidNull); err != nil {
		t.Fatalf("reading auto-registered integ target: %v", err)
	}
	if targetHead != integHead || nextBase != integHead || lastLanded != integHead || invalidNull != 1 {
		t.Fatalf("auto-registered integ target = head %q next %q landed %q valid=%d, want %q and valid", targetHead, nextBase, lastLanded, invalidNull, integHead)
	}
	integHeadRequests := 0
	integHeadPath := "/repos/example/project/git/ref/heads/integ/release-1"
	for _, request := range h.GitHub().Requests() {
		if request.Method == http.MethodGet && request.Path == integHeadPath {
			integHeadRequests++
		}
	}
	if integHeadRequests == 0 {
		t.Fatalf("fake GitHub saw no BranchHead request for %s", integHeadPath)
	}

	mainTokenOne := "mcp-watch-main-one"
	mainTokenTwo := "mcp-watch-main-two"
	mainStreamOne, mainReadyOne := mcpWatchOpen(t, session, "main", mainTokenOne)
	mainStreamTwo, mainReadyTwo := mcpWatchOpen(t, session, "main", mainTokenTwo)
	if mainReadyOne.Target != "main" || mainReadyTwo.Target != "main" {
		t.Fatalf("main ready targets = %q/%q, want main", mainReadyOne.Target, mainReadyTwo.Target)
	}

	mcpWatchPause(t, h, "main", "main-1")
	mcpWatchPause(t, h, "integ/release-1", "integ-1")
	mcpWatchResume(t, h, "main", "main-2")
	mcpWatchResume(t, h, "integ/release-1", "integ-2")
	mainCursor := mcpWatchStatus(t, h, "main").Cursor
	integCursor := mcpWatchStatus(t, h, "integ/release-1").Cursor
	if mainCursor == 0 || integCursor == 0 {
		t.Fatalf("cursors main=%d integ=%d, want positive", mainCursor, integCursor)
	}
	mainOne := mcpWatchReadUntilID(t, mainStreamOne, mainTokenOne, mainCursor, mcpWatchOperationTime)
	mainTwo := mcpWatchReadUntilID(t, mainStreamTwo, mainTokenTwo, mainCursor, mcpWatchOperationTime)
	integEvents := mcpWatchReadUntilID(t, integStream, integToken, integCursor, mcpWatchOperationTime)
	mainPage := mcpWatchHTTPEvents(t, h, "main", mcpWatchReadbackSince(mainReadyOne.Cursor, mainOne), mainCursor, 100)
	integPage := mcpWatchHTTPEvents(t, h, "integ/release-1", mcpWatchReadbackSince(integReady.Cursor, integEvents), integCursor, 100)
	mcpWatchRequireRawEventsEqual(t, mainOne, mainPage.Events, []string{"target_paused", "target_resumed"})
	mcpWatchRequireRawEventsEqual(t, mainTwo, mainPage.Events, []string{"target_paused", "target_resumed"})
	mcpWatchRequireRawEventsEqual(t, integEvents, integPage.Events, []string{"target_paused", "target_resumed"})
	for _, item := range mainOne {
		if item.Event.Target != "main" {
			t.Errorf("main watcher received event target %q", item.Event.Target)
		}
	}
	for _, item := range integEvents {
		if item.Event.Target != "integ/release-1" {
			t.Errorf("integ watcher received event target %q", item.Event.Target)
		}
	}

	if err := mainStreamOne.Close(); err != nil {
		t.Fatalf("closing first main watcher: %v", err)
	}
	_ = mcpWatchExpectError(t, mainStreamOne, mcpWatchOperationTime)
	mcpWatchPause(t, h, "main", "main-after-close")
	mainCursor = mcpWatchStatus(t, h, "main").Cursor
	mainThree := mcpWatchReadUntilID(t, mainStreamTwo, mainTokenTwo, mainCursor, mcpWatchOperationTime)
	if len(mainThree) != 1 || mainThree[0].Event.Type != "target_paused" {
		t.Fatalf("remaining main watcher after close = %+v, want one target_paused", mainThree)
	}

	h.Repo().DeleteBranch("integ/release-1")
	syncStatus, syncBody, err := mcpWatchDoHTTP(h, http.MethodPost, "/api/v1/trains/integ~release-1/sync", nil)
	if err != nil {
		t.Fatalf("sync after deleting integ branch: %v", err)
	}
	if syncStatus != http.StatusNotFound {
		t.Fatalf("sync after deleting integ branch status = %d, body=%s, want 404", syncStatus, syncBody)
	}
	tail, tailErr := mcpWatchReadToEOF(t, integStream, integToken, mcpWatchOperationTime)
	if tailErr != nil {
		t.Fatalf("reading integ watch to end: %v", tailErr)
	}
	if len(tail) != 1 || tail[0].Event.Type != "target_missing" {
		t.Fatalf("integ watch tail = %+v, want one target_missing", tail)
	}
	if tail[0].Event.ID <= integCursor {
		t.Fatalf("target_missing event id %d is not after %d", tail[0].Event.ID, integCursor)
	}
	if got, _ := tail[0].Event.Fields["last_head"].(string); got != integHead {
		t.Fatalf("target_missing last_head = %q, want %q", got, integHead)
	}
	var retained, invalidated int
	if err := h.ReadOnlyDB().QueryRow(
		"SELECT COUNT(*), MAX(CASE WHEN invalid_at IS NOT NULL THEN 1 ELSE 0 END) FROM targets WHERE target = ?",
		"integ/release-1").Scan(&retained, &invalidated); err != nil {
		t.Fatalf("reading invalidated integ target: %v", err)
	}
	if retained != 1 || invalidated != 1 {
		t.Fatalf("invalidated integ target retained=%d invalidated=%d, want 1 and 1", retained, invalidated)
	}

	deletedStream := mcpWatchCallPush(t, session, "integ/release-1", "mcp-watch-deleted")
	deletedErr := mcpWatchExpectError(t, deletedStream, mcpWatchOperationTime)
	if !strings.Contains(deletedErr.Error(), "urn:merge-train:not-found") {
		t.Fatalf("watch on deleted target error = %q, want not-found problem", deletedErr)
	}
	_ = deletedStream.Close()

	mcpWatchResume(t, h, "main", "main-after-delete")
	mainCursor = mcpWatchStatus(t, h, "main").Cursor
	mainFour := mcpWatchReadUntilID(t, mainStreamTwo, mainTokenTwo, mainCursor, mcpWatchOperationTime)
	if len(mainFour) != 1 || mainFour[0].Event.Type != "target_resumed" || mainFour[0].Event.Target != "main" {
		t.Fatalf("main watcher after integ deletion = %+v, want target_resumed on main", mainFour)
	}
}

// TestMCPWatchCloseCancelWriteFailure checks close, cancellation and write failure end watchers without disturbing new ones.
func TestMCPWatchCloseCancelWriteFailure(t *testing.T) {
	h := mcpWatchHarness(t)
	h.Start()
	session := mcpWatchConnect(t, h, mcp.ConnectOptions{ProtocolVersion: mcpWatchProtocol})

	closeToken := "mcp-watch-close"
	closeStream, closeReady := mcpWatchOpen(t, session, "main", closeToken)
	if closeReady.Target != "main" {
		t.Fatalf("close ready target = %q, want main", closeReady.Target)
	}
	if err := closeStream.Close(); err != nil {
		t.Fatalf("closing watch stream: %v", err)
	}
	_ = mcpWatchExpectError(t, closeStream, mcpWatchOperationTime)
	mcpWatchPause(t, h, "main", "after-close")
	closePauseCursor := mcpWatchStatus(t, h, "main").Cursor

	freshToken := "mcp-watch-fresh"
	freshStream, freshReady := mcpWatchOpen(t, session, "main", freshToken)
	if freshReady.Cursor < closePauseCursor {
		t.Fatalf("fresh ready cursor = %d, want at least pause cursor %d", freshReady.Cursor, closePauseCursor)
	}
	mcpWatchResume(t, h, "main", "fresh-resume")
	resumeCursor := mcpWatchStatus(t, h, "main").Cursor
	freshEvents := mcpWatchReadUntilID(t, freshStream, freshToken, resumeCursor, mcpWatchOperationTime)
	resumePage := mcpWatchHTTPEvents(t, h, "main", freshReady.Cursor, resumeCursor, 100)
	mcpWatchRequireRawEventsEqual(t, freshEvents, resumePage.Events, []string{"target_resumed"})

	cancelCtx, cancel := context.WithCancel(context.Background())
	cancelStream, err := session.CallPush(cancelCtx, "train.watch", map[string]any{"target": "main"}, mcp.CallOptions{
		ProgressToken: "mcp-watch-context-cancel",
	})
	if err != nil {
		cancel()
		t.Fatalf("starting context-cancel watch: %v", err)
	}
	defer func() { _ = cancelStream.Close() }()
	cancelReady := mcpWatchReadReady(t, cancelStream, "mcp-watch-context-cancel")
	if cancelReady.Target != "main" {
		cancel()
		t.Fatalf("context-cancel ready target = %q, want main", cancelReady.Target)
	}
	cancel()
	cancelErr := mcpWatchExpectError(t, cancelStream, mcpWatchOperationTime)
	if !errors.Is(cancelErr, context.Canceled) && !strings.Contains(cancelErr.Error(), "context canceled") {
		t.Fatalf("context-cancel watch error = %v, want context canceled", cancelErr)
	}
	_ = cancelStream.Close()

	mcpWatchPause(t, h, "main", "after-context-cancel")
	pauseCursor := mcpWatchStatus(t, h, "main").Cursor
	cancelEvents := mcpWatchReadUntilID(t, freshStream, freshToken, pauseCursor, mcpWatchOperationTime)
	pausePage := mcpWatchHTTPEvents(t, h, "main", resumeCursor, pauseCursor, 100)
	mcpWatchRequireRawEventsEqual(t, cancelEvents, pausePage.Events, []string{"target_paused"})

	sessionTwo := mcpWatchConnect(t, h, mcp.ConnectOptions{ProtocolVersion: mcpWatchProtocol})
	sessionTwoStream, sessionTwoReady := mcpWatchOpen(t, sessionTwo, "main", "mcp-watch-session-close")
	if sessionTwoReady.Target != "main" {
		t.Fatalf("session-close ready target = %q, want main", sessionTwoReady.Target)
	}
	if err := sessionTwo.Close(); err != nil {
		t.Fatalf("closing MCP session: %v", err)
	}
	_ = mcpWatchExpectError(t, sessionTwoStream, mcpWatchOperationTime)
	mcpWatchResume(t, h, "main", "after-session-close")
	sessionCloseCursor := mcpWatchStatus(t, h, "main").Cursor
	sessionCloseEvents := mcpWatchReadUntilID(t, freshStream, freshToken, sessionCloseCursor, mcpWatchOperationTime)
	sessionClosePage := mcpWatchHTTPEvents(t, h, "main", pauseCursor, sessionCloseCursor, 100)
	mcpWatchRequireRawEventsEqual(t, sessionCloseEvents, sessionClosePage.Events, []string{"target_resumed"})

	rawConn, rawResponse, _, rawReady := mcpWatchDialRawSSE(t, h, "main")
	if rawReady.Target != "main" {
		t.Fatalf("raw ready target = %q, want main", rawReady.Target)
	}
	runtimePID := mcpWatchRuntimePID(t, h)
	rawServerPort := rawConn.RemoteAddr().(*net.TCPAddr).Port
	rawClientPort := rawConn.LocalAddr().(*net.TCPAddr).Port
	rawInode, open := mcpWatchServerConnectionInode(t, runtimePID, rawServerPort, rawClientPort)
	if !open {
		t.Fatalf("raw watch connection %d -> %d was not open on the server before reset", rawServerPort, rawClientPort)
	}
	mcpWatchCloseReset(t, rawConn)
	_ = rawResponse.Body.Close()
	mcpWatchPause(t, h, "main", "after-write-failure")
	mcpWatchResume(t, h, "main", "after-write-failure-resume")
	writeFailureCursor := mcpWatchStatus(t, h, "main").Cursor
	writeFailureEvents := mcpWatchReadUntilID(t, freshStream, freshToken, writeFailureCursor, mcpWatchOperationTime)
	writeFailurePage := mcpWatchHTTPEvents(t, h, "main", sessionCloseCursor, writeFailureCursor, 100)
	mcpWatchRequireRawEventsEqual(t, writeFailureEvents, writeFailurePage.Events, []string{"target_paused", "target_resumed"})
	mcpWatchRequireServerConnectionClosed(t, runtimePID, rawInode, mcpWatchOperationTime)
	if err := freshStream.Close(); err != nil {
		t.Fatalf("closing fresh watch stream: %v", err)
	}
}

// TestMCPWatchWriteFailureUnregistersWatcher checks a reset SSE watcher unregisters so WaitIdle completes.
func TestMCPWatchWriteFailureUnregistersWatcher(t *testing.T) {
	h := testkit.NewHarness(t,
		testkit.WithTier(testkit.TierL2),
		testkit.WithTimeout(testkit.HangTimeout),
		testkit.WithConfigOverride("train.poll-interval", time.Hour),
	)
	h.Start()
	rawConn, rawResponse, _, rawReady := mcpWatchDialRawSSE(t, h, "main")
	if rawReady.Target != "main" {
		t.Fatalf("raw ready target = %q, want main", rawReady.Target)
	}
	mcpWatchCloseReset(t, rawConn)
	_ = rawResponse.Body.Close()
	mcpWatchPause(t, h, "main", "after-write-failure")
	mcpWatchResume(t, h, "main", "after-write-failure-resume")
	h.WaitIdle()
}

// TestMCPWatchStopDrainWithinTimeout checks Stop ends active watchers and exits well inside the configured drain timeout.
func TestMCPWatchStopDrainWithinTimeout(t *testing.T) {
	h := mcpWatchHarness(t, testkit.WithConfigOverride("http.listeners.loopback.drain-timeout", mcpWatchDrainTimeout.String()))
	h.Start()
	session := mcpWatchConnect(t, h, mcp.ConnectOptions{ProtocolVersion: mcpWatchProtocol})
	token := "mcp-watch-stop-drain"
	stream, ready := mcpWatchOpen(t, session, "main", token)
	if ready.Target != "main" {
		t.Fatalf("drain ready target = %q, want main", ready.Target)
	}
	mcpWatchPause(t, h, "main", "before-stop")
	cursor := mcpWatchStatus(t, h, "main").Cursor
	events := mcpWatchReadUntilID(t, stream, token, cursor, mcpWatchOperationTime)
	if len(events) == 0 {
		t.Fatal("active watcher received no event before Stop")
	}

	started := time.Now()
	h.Stop()
	elapsed := time.Since(started)
	if elapsed >= mcpWatchDrainTimeout {
		t.Fatalf("Stop took %s, want less than drain-timeout %s", elapsed, mcpWatchDrainTimeout)
	}
	if elapsed > mcpWatchDrainTimeout+mcpWatchDrainMargin {
		t.Fatalf("Stop took %s, want at most drain-timeout %s plus margin %s", elapsed, mcpWatchDrainTimeout, mcpWatchDrainMargin)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	progress, err := stream.Recv(ctx)
	if err == nil {
		t.Fatalf("active watch stream delivered progress after Stop: %+v", progress)
	}
	if errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("active watch stream did not end after Stop: %v", err)
	}
	_ = stream.Close()
}

// TestMCPWatchMetricsExcludeWatch checks train.watch never appears in operation duration metrics.
func TestMCPWatchMetricsExcludeWatch(t *testing.T) {
	h := mcpWatchHarness(t)
	h.Start()
	session := mcpWatchConnect(t, h, mcp.ConnectOptions{ProtocolVersion: mcpWatchProtocol})
	token := "mcp-watch-metrics"
	stream, ready := mcpWatchOpen(t, session, "main", token)
	if ready.Target != "main" {
		t.Fatalf("metrics ready target = %q, want main", ready.Target)
	}
	mcpWatchPause(t, h, "main", "metrics-event")
	cursor := mcpWatchStatus(t, h, "main").Cursor
	mcpWatchReadUntilID(t, stream, token, cursor, mcpWatchOperationTime)
	if err := stream.Close(); err != nil {
		t.Fatalf("closing watch stream for metrics: %v", err)
	}

	statusCode, body := mcpWatchHTTP(t, h, http.MethodGet, "/api/v1/trains/main/status", nil)
	mcpWatchRequireSuccess(t, statusCode, body, "train.status for metrics")

	var metrics string
	h.Eventually(testkit.HangTimeout, func() bool {
		status, data, err := mcpWatchDoHTTP(h, http.MethodGet, "/api/v1/observe/metrics", nil)
		if err != nil || status != http.StatusOK {
			return false
		}
		metrics = string(data)
		return strings.Contains(metrics, `merge_train_operation_duration_seconds_bucket{operation="train.status"`)
	})
	if strings.Contains(metrics, "train.watch") {
		t.Fatalf("metrics contain a train.watch record:\n%s", metrics)
	}
	foundStatus := false
	for _, line := range strings.Split(metrics, "\n") {
		if strings.HasPrefix(line, "#") {
			continue
		}
		if strings.Contains(line, `operation="train.watch"`) {
			t.Fatalf("metrics line records train.watch: %s", line)
		}
		if strings.HasPrefix(line, "merge_train_operation_duration_seconds") &&
			strings.Contains(line, `operation="train.status"`) {
			foundStatus = true
		}
	}
	if !foundStatus {
		t.Fatalf("metrics lack train.status operation duration samples:\n%s", metrics)
	}
}
