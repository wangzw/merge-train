package l2

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"testing"
	"time"

	mcpsdk "github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/wangzw/merge-train/internal/testkit"
	"github.com/wangzw/merge-train/internal/testkit/mcp"
)

const (
	entryEquivalenceTimeout         = testkit.HangTimeout
	entryEquivalenceWatchToken      = "entry-equivalence-watch"
	entryEquivalenceProtocolVersion = "2026-07-28"
	entryEquivalenceSSEMetaKey      = "io.speed/sse"
)

var entryEquivalenceHTTPClient = &http.Client{Transport: &http.Transport{Proxy: nil}}

var entryEquivalenceClockStart = time.Date(2026, 6, 7, 8, 9, 10, 0, time.UTC)

func entryEquivalenceHarness(t *testing.T, opts ...testkit.Option) *testkit.Harness {
	t.Helper()
	all := append([]testkit.Option{
		testkit.WithTier(testkit.TierL2),
		testkit.WithClockStart(entryEquivalenceClockStart),
		testkit.WithTimeout(entryEquivalenceTimeout),
	}, opts...)
	h := testkit.NewHarness(t, all...)
	h.Start()
	return h
}

func entryEquivalenceRequest(t *testing.T, h *testkit.Harness, method, path, body, contentType string) (int, http.Header, []byte) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), entryEquivalenceTimeout)
	defer cancel()
	var reader io.Reader
	if body != "" {
		reader = strings.NewReader(body)
	}
	request, err := http.NewRequestWithContext(ctx, method, h.BaseURL()+path, reader)
	if err != nil {
		t.Fatalf("building %s %s: %v", method, path, err)
	}
	if contentType != "" {
		request.Header.Set("Content-Type", contentType)
	}
	response, err := entryEquivalenceHTTPClient.Do(request)
	if err != nil {
		t.Fatalf("%s %s: %v", method, path, err)
	}
	defer func() { _ = response.Body.Close() }()
	data, err := io.ReadAll(response.Body)
	if err != nil {
		t.Fatalf("reading %s %s response: %v", method, path, err)
	}
	return response.StatusCode, response.Header.Clone(), data
}

func entryEquivalenceConnect(t *testing.T, h *testkit.Harness) *mcp.Session {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), entryEquivalenceTimeout)
	defer cancel()
	session, err := h.MCP().Connect(ctx, mcp.ConnectOptions{})
	if err != nil {
		t.Fatalf("connecting the MCP client: %v", err)
	}
	t.Cleanup(func() { _ = session.Close() })
	return session
}

func entryEquivalenceCanonical(t *testing.T, raw []byte, label string) string {
	t.Helper()
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.UseNumber()
	var value any
	if err := decoder.Decode(&value); err != nil {
		t.Fatalf("decoding %s: %v", label, err)
	}
	encoded, err := json.Marshal(value)
	if err != nil {
		t.Fatalf("re-encoding %s: %v", label, err)
	}
	return string(encoded)
}

func entryEquivalenceDecode(t *testing.T, raw []byte, label string) map[string]any {
	t.Helper()
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.UseNumber()
	var value map[string]any
	if err := decoder.Decode(&value); err != nil {
		t.Fatalf("decoding %s: %v", label, err)
	}
	return value
}

func entryEquivalenceMetricCount(t *testing.T, h *testkit.Harness, operation, status string) float64 {
	t.Helper()
	code, _, body := entryEquivalenceRequest(t, h, http.MethodGet, "/api/v1/observe/metrics", "", "")
	if code != http.StatusOK {
		t.Fatalf("GET observe.metrics status = %d, body=%s", code, body)
	}
	for _, line := range strings.Split(string(body), "\n") {
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		sample, value, ok := strings.Cut(line, " ")
		if !ok {
			continue
		}
		open := strings.IndexByte(sample, '{')
		if open < 0 || sample[:open] != "merge_train_operation_duration_seconds_count" {
			continue
		}
		labelsText := strings.TrimSuffix(sample[open+1:], "}")
		labels := map[string]string{}
		for _, pair := range strings.Split(labelsText, ",") {
			key, rawValue, ok := strings.Cut(pair, "=")
			if !ok {
				continue
			}
			labels[key] = strings.Trim(rawValue, `"`)
		}
		if labels["operation"] != operation || labels["status"] != status {
			continue
		}
		count, err := strconv.ParseFloat(value, 64)
		if err != nil {
			t.Fatalf("parsing metric %q value %q: %v", sample, value, err)
		}
		return count
	}
	return 0
}

type entryEquivalenceSSEEvent struct {
	Event string
	ID    string
	Data  string
}

func entryEquivalenceReadSSE(reader *bufio.Reader) (entryEquivalenceSSEEvent, error) {
	var event entryEquivalenceSSEEvent
	var data []string
	for {
		line, err := reader.ReadString('\n')
		if err != nil {
			if err == io.EOF && (event.Event != "" || event.ID != "" || len(data) > 0) {
				event.Data = strings.Join(data, "\n")
				return event, nil
			}
			return entryEquivalenceSSEEvent{}, err
		}
		line = strings.TrimRight(line, "\r\n")
		if line == "" {
			if event.Event != "" || event.ID != "" || len(data) > 0 {
				event.Data = strings.Join(data, "\n")
				return event, nil
			}
			continue
		}
		if strings.HasPrefix(line, ":") {
			continue
		}
		field, value, found := strings.Cut(line, ":")
		if !found {
			field, value = line, ""
		}
		value = strings.TrimPrefix(value, " ")
		switch field {
		case "event":
			event.Event = value
		case "id":
			event.ID = value
		case "data":
			data = append(data, value)
		}
	}
}

type entryEquivalenceSSERead struct {
	event entryEquivalenceSSEEvent
	err   error
}

type entryEquivalenceSSEStream struct {
	reads chan entryEquivalenceSSERead
}

func entryEquivalenceOpenSSE(t *testing.T, h *testkit.Harness, path string) *entryEquivalenceSSEStream {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, h.BaseURL()+path, nil)
	if err != nil {
		cancel()
		t.Fatalf("building SSE GET %s: %v", path, err)
	}
	response, err := entryEquivalenceHTTPClient.Do(request)
	if err != nil {
		cancel()
		t.Fatalf("SSE GET %s: %v", path, err)
	}
	stream := &entryEquivalenceSSEStream{
		reads: make(chan entryEquivalenceSSERead, 16),
	}
	t.Cleanup(func() {
		cancel()
		_ = response.Body.Close()
	})
	if response.StatusCode != http.StatusOK {
		data, _ := io.ReadAll(response.Body)
		t.Fatalf("SSE GET %s status = %d, want 200: %s", path, response.StatusCode, data)
	}
	if contentType := response.Header.Get("Content-Type"); contentType != "text/event-stream" {
		t.Fatalf("SSE GET %s Content-Type = %q, want text/event-stream", path, contentType)
	}
	if cacheControl := response.Header.Get("Cache-Control"); cacheControl != "no-store" {
		t.Fatalf("SSE GET %s Cache-Control = %q, want no-store", path, cacheControl)
	}
	go func() {
		reader := bufio.NewReader(response.Body)
		for {
			event, err := entryEquivalenceReadSSE(reader)
			if err != nil {
				stream.reads <- entryEquivalenceSSERead{err: err}
				return
			}
			stream.reads <- entryEquivalenceSSERead{event: event}
		}
	}()
	return stream
}

func (s *entryEquivalenceSSEStream) read(t *testing.T) entryEquivalenceSSERead {
	t.Helper()
	select {
	case read := <-s.reads:
		return read
	case <-time.After(entryEquivalenceTimeout):
		t.Fatal("timed out waiting for the SSE stream")
		return entryEquivalenceSSERead{}
	}
}

func (s *entryEquivalenceSSEStream) next(t *testing.T) entryEquivalenceSSEEvent {
	t.Helper()
	read := s.read(t)
	if read.err != nil {
		t.Fatalf("reading the SSE stream: %v", read.err)
	}
	return read.event
}

func (s *entryEquivalenceSSEStream) expectEnd(t *testing.T) {
	t.Helper()
	read := s.read(t)
	if read.err == nil {
		t.Fatalf("SSE stream carried an unexpected extra event: %+v", read.event)
	}
	if !errors.Is(read.err, io.EOF) {
		t.Fatalf("SSE stream ended with %v, want io.EOF", read.err)
	}
}

func entryEquivalenceCheckFrame(t *testing.T, event entryEquivalenceSSEEvent, progress mcp.Progress, token string, sequence int64, wantType string) map[string]any {
	t.Helper()
	if progress.Token != token {
		t.Errorf("progress token = %v, want %q", progress.Token, token)
	}
	if progress.Progress != sequence {
		t.Errorf("progress sequence = %d, want %d", progress.Progress, sequence)
	}
	if progress.SSEEvent != event.Event {
		t.Errorf("progress SSE event = %q, want %q", progress.SSEEvent, event.Event)
	}
	if progress.SSEID != event.ID {
		t.Errorf("progress SSE id = %q, want %q", progress.SSEID, event.ID)
	}
	if progress.Message != event.Data {
		t.Errorf("progress message = %q, want SSE data %q", progress.Message, event.Data)
	}
	if event.Event != "message" {
		t.Errorf("SSE event name = %q, want message", event.Event)
	}
	payload := entryEquivalenceDecode(t, []byte(event.Data), "SSE event data")
	if payload["type"] != wantType {
		t.Errorf("SSE event type = %v, want %q", payload["type"], wantType)
	}
	if payload["target"] != "main" {
		t.Errorf("SSE event target = %v, want main", payload["target"])
	}
	return payload
}

func entryEquivalenceEvents(t *testing.T, raw []byte, label string) []map[string]any {
	t.Helper()
	document := entryEquivalenceDecode(t, raw, label)
	rawEvents, ok := document["events"].([]any)
	if !ok {
		t.Fatalf("%s events = %#v, want array", label, document["events"])
	}
	out := make([]map[string]any, 0, len(rawEvents))
	for _, item := range rawEvents {
		event, ok := item.(map[string]any)
		if !ok {
			t.Fatalf("%s event = %#v, want object", label, item)
		}
		out = append(out, event)
	}
	return out
}

func entryEquivalenceWritePair(t *testing.T) (*testkit.Harness, *testkit.Harness, *mcp.Session, context.Context, context.CancelFunc) {
	t.Helper()
	httpHarness := frStartHarness(t)
	mcpHarness := frStartHarness(t)
	session := entryEquivalenceConnect(t, mcpHarness)
	ctx, cancel := context.WithTimeout(context.Background(), entryEquivalenceTimeout)
	return httpHarness, mcpHarness, session, ctx, cancel
}

func entryEquivalenceStatusDocument(t *testing.T, h *testkit.Harness, target string) map[string]any {
	t.Helper()
	code, _, body := entryEquivalenceRequest(t, h, http.MethodGet, "/api/v1/trains/"+target+"/status", "", "")
	if code != http.StatusOK {
		t.Fatalf("GET train.status(%s) status = %d, body=%s", target, code, body)
	}
	return entryEquivalenceDecode(t, body, "train.status response")
}

func entryEquivalenceStatusSegmentAcceptedAt(t *testing.T, status map[string]any, segmentID int64) string {
	t.Helper()
	segments, ok := status["segments"].([]any)
	if !ok {
		t.Fatalf("train.status segments = %#v, want an array", status["segments"])
	}
	for _, raw := range segments {
		segment, ok := raw.(map[string]any)
		if !ok {
			t.Fatalf("train.status segment = %#v, want an object", raw)
		}
		number, ok := segment["segment_id"].(json.Number)
		if !ok {
			t.Fatalf("train.status segment_id = %#v, want a number", segment["segment_id"])
		}
		id, err := number.Int64()
		if err != nil {
			t.Fatalf("decoding train.status segment_id %q: %v", number, err)
		}
		if id != segmentID {
			continue
		}
		acceptedAt, ok := segment["accepted_at"].(string)
		if !ok || acceptedAt == "" {
			t.Fatalf("train.status segment %d accepted_at = %#v, want a timestamp", segmentID, segment["accepted_at"])
		}
		return acceptedAt
	}
	t.Fatalf("train.status lacks segment %d: %v", segmentID, status["segments"])
	return ""
}

func entryEquivalenceWriteHTTP(t *testing.T, h *testkit.Harness, method, path string, payload map[string]any) []byte {
	t.Helper()
	encoded, err := json.Marshal(payload)
	if err != nil {
		t.Fatalf("encoding HTTP %s %s payload: %v", method, path, err)
	}
	code, headers, body := entryEquivalenceRequest(t, h, method, path, string(encoded), "application/json")
	if code != http.StatusOK {
		t.Fatalf("HTTP %s %s status = %d, want 200, body=%s", method, path, code, body)
	}
	if contentType := headers.Get("Content-Type"); !strings.HasPrefix(contentType, "application/json") {
		t.Errorf("HTTP %s %s Content-Type = %q, want application/json", method, path, contentType)
	}
	return body
}

func entryEquivalenceRequireMCPMatchesHTTP(t *testing.T, tool string, result *mcp.CallResult, httpBody []byte) {
	t.Helper()
	if result == nil {
		t.Fatalf("MCP %s returned no result", tool)
	}
	if result.IsError {
		t.Fatalf("MCP %s returned an error result: %q", tool, result.Content)
	}
	if len(result.Content) != 1 {
		t.Fatalf("MCP %s content = %q, want one JSON text block", tool, result.Content)
	}
	if got, want := entryEquivalenceCanonical(t, []byte(result.Content[0]), "MCP "+tool), entryEquivalenceCanonical(t, httpBody, "HTTP "+tool); got != want {
		t.Errorf("MCP %s text = %s, HTTP body = %s", tool, got, want)
	}
	if result.Structured == nil {
		t.Fatalf("MCP %s returned no structured content", tool)
	}
	structured, err := json.Marshal(result.Structured)
	if err != nil {
		t.Fatalf("marshaling MCP %s structured content: %v", tool, err)
	}
	if got, want := entryEquivalenceCanonical(t, structured, "MCP "+tool+" structured"), entryEquivalenceCanonical(t, httpBody, "HTTP "+tool); got != want {
		t.Errorf("MCP %s structured content = %s, HTTP body = %s", tool, got, want)
	}
}

func entryEquivalenceRequireEvent(t *testing.T, h *testkit.Harness, target, typ string, wantFields map[string]any) testkit.Event {
	t.Helper()
	status, page, problem := frGetEvents(t, h, target, "0")
	if status != http.StatusOK {
		t.Fatalf("GET train.events status = %d, problem=%v", status, problem)
	}
	for _, event := range page.Events {
		if event.Type != typ {
			continue
		}
		if event.Target != target {
			t.Errorf("%s event target = %q, want %q", typ, event.Target, target)
		}
		for key, want := range wantFields {
			if got := event.Fields[key]; got != want {
				t.Errorf("%s event field %s = %#v, want %#v", typ, key, got, want)
			}
		}
		return event
	}
	t.Fatalf("train.events lacks %s event: %+v", typ, page.Events)
	return testkit.Event{}
}

func entryEquivalenceFailedSegment(t *testing.T, h *testkit.Harness, slug string, runID, checkID, jobID, suiteID int64) (int64, string, int) {
	t.Helper()
	base := frPrepareTarget(t, h, "main")
	id, head, pr := frCreateCheckingSegment(t, h, "main", slug, "train/main/"+slug, base, slug, nil)
	frFailSegment(t, h, "main", id, head, pr, runID, checkID, jobID, suiteID, "--- FAIL: TestEntryEquivalence\n")
	return id, head, pr
}

// TestEntryEquivalenceOperationsMatch checks ordinary train operations return identical results through HTTP and MCP.
func TestEntryEquivalenceOperationsMatch(t *testing.T) {
	h := entryEquivalenceHarness(t)
	session := entryEquivalenceConnect(t, h)
	ctx, cancel := context.WithTimeout(context.Background(), entryEquivalenceTimeout)
	defer cancel()

	if code, _, body := entryEquivalenceRequest(t, h, http.MethodGet, "/api/v1/trains/main/status", "", ""); code != http.StatusOK {
		t.Fatalf("initial GET train.status status = %d, body=%s", code, body)
	}

	readCases := []struct {
		name      string
		method    string
		path      string
		body      string
		tool      string
		arguments map[string]any
	}{
		{"train.status", http.MethodGet, "/api/v1/trains/main/status", "", "train.status", map[string]any{"target": "main"}},
		{"train.config", http.MethodGet, "/api/v1/trains/config", "", "train.config", map[string]any{}},
		{"train.report", http.MethodGet, "/api/v1/trains/main/report?limit=5", "", "train.report", map[string]any{"target": "main", "limit": 5}},
		{"train.events", http.MethodGet, "/api/v1/trains/main/events?since=0&limit=5", "", "train.events", map[string]any{"target": "main", "since": 0, "limit": 5}},
	}
	for _, testCase := range readCases {
		t.Run(testCase.name, func(t *testing.T) {
			code, headers, httpBody := entryEquivalenceRequest(t, h, testCase.method, testCase.path, testCase.body, "")
			if code != http.StatusOK {
				t.Fatalf("HTTP %s %s status = %d, body=%s", testCase.method, testCase.path, code, httpBody)
			}
			if contentType := headers.Get("Content-Type"); !strings.HasPrefix(contentType, "application/json") {
				t.Errorf("HTTP Content-Type = %q, want application/json", contentType)
			}
			result, err := session.Call(ctx, testCase.tool, testCase.arguments)
			if err != nil {
				t.Fatalf("MCP %s: %v", testCase.tool, err)
			}
			if result.IsError {
				t.Fatalf("MCP %s error result: %v", testCase.tool, result.Content)
			}
			if len(result.Content) != 1 {
				t.Fatalf("MCP %s content = %q, want one JSON text block", testCase.tool, result.Content)
			}
			if !bytes.Equal([]byte(result.Content[0]), httpBody) {
				t.Errorf("MCP %s text differs from HTTP body:\nMCP:  %s\nHTTP: %s", testCase.tool, result.Content[0], httpBody)
			}
			if result.Structured == nil {
				t.Fatalf("MCP %s returned no structured content", testCase.tool)
			}
			structured, err := json.Marshal(result.Structured)
			if err != nil {
				t.Fatalf("marshaling MCP %s structured content: %v", testCase.tool, err)
			}
			if got, want := entryEquivalenceCanonical(t, structured, "MCP structured content"), entryEquivalenceCanonical(t, httpBody, "HTTP body"); got != want {
				t.Errorf("MCP %s structured content = %s, HTTP body = %s", testCase.tool, got, want)
			}
		})
	}

	entryEquivalenceSync(t, h, session, ctx)

	const pauseBody = `{"reason":"maintenance","requested_by":"ops"}`
	code, _, httpPause := entryEquivalenceRequest(t, h, http.MethodPost, "/api/v1/trains/main/pause", pauseBody, "application/json")
	if code != http.StatusOK {
		t.Fatalf("HTTP pause status = %d, body=%s", code, httpPause)
	}
	pauseResult, err := session.Call(ctx, "train.pause", map[string]any{
		"target": "main",
		"body":   map[string]any{"reason": "maintenance", "requested_by": "ops"},
	})
	if err != nil {
		t.Fatalf("MCP train.pause: %v", err)
	}
	if pauseResult.IsError {
		t.Fatalf("MCP train.pause error result: %v", pauseResult.Content)
	}
	if len(pauseResult.Content) != 1 || !bytes.Equal([]byte(pauseResult.Content[0]), httpPause) {
		t.Errorf("MCP train.pause text = %q, HTTP body = %s", pauseResult.Content, httpPause)
	}
	paused := entryEquivalenceDecode(t, httpPause, "pause response")
	if paused["state"] != "paused" || paused["reason"] != "maintenance" {
		t.Errorf("pause response = %v, want paused maintenance", paused)
	}

	code, _, eventsHTTP := entryEquivalenceRequest(t, h, http.MethodGet, "/api/v1/trains/main/events?since=0&limit=5", "", "")
	if code != http.StatusOK {
		t.Fatalf("HTTP events status = %d, body=%s", code, eventsHTTP)
	}
	eventsResult, err := session.Call(ctx, "train.events", map[string]any{"target": "main", "since": 0, "limit": 5})
	if err != nil {
		t.Fatalf("MCP train.events: %v", err)
	}
	if eventsResult.IsError || len(eventsResult.Content) != 1 {
		t.Fatalf("MCP train.events result = isError:%v content:%q", eventsResult.IsError, eventsResult.Content)
	}
	if !bytes.Equal([]byte(eventsResult.Content[0]), eventsHTTP) {
		t.Errorf("MCP train.events text = %s, HTTP body = %s", eventsResult.Content[0], eventsHTTP)
	}
	events := entryEquivalenceEvents(t, eventsHTTP, "events after pause")
	if len(events) != 1 || events[0]["type"] != "target_paused" || events[0]["target"] != "main" {
		t.Errorf("events after pause = %v, want one target_paused", events)
	}

	resumeResult, err := session.Call(ctx, "train.resume", map[string]any{
		"target": "main",
		"body":   map[string]any{"requested_by": "ops"},
	})
	if err != nil {
		t.Fatalf("MCP train.resume: %v", err)
	}
	if resumeResult.IsError || len(resumeResult.Content) != 1 {
		t.Fatalf("MCP train.resume result = isError:%v content:%q", resumeResult.IsError, resumeResult.Content)
	}
	resumed := entryEquivalenceDecode(t, []byte(resumeResult.Content[0]), "resume response")
	if resumed["state"] != "running" {
		t.Errorf("resume state = %v, want running", resumed["state"])
	}

	configBefore := entryEquivalenceMetricCount(t, h, "train.config", "200")
	if _, err := session.Call(ctx, "train.config", map[string]any{}); err != nil {
		t.Fatalf("MCP train.config for metrics: %v", err)
	}
	configAfterMCP := entryEquivalenceMetricCount(t, h, "train.config", "200")
	if configAfterMCP != configBefore+1 {
		t.Errorf("train.config metric after MCP call = %v, want %v", configAfterMCP, configBefore+1)
	}
	if code, _, body := entryEquivalenceRequest(t, h, http.MethodGet, "/api/v1/trains/config", "", ""); code != http.StatusOK {
		t.Fatalf("HTTP train.config for metrics status = %d, body=%s", code, body)
	}
	configAfterHTTP := entryEquivalenceMetricCount(t, h, "train.config", "200")
	if configAfterHTTP != configAfterMCP+1 {
		t.Errorf("train.config metric after HTTP call = %v, want %v", configAfterHTTP, configAfterMCP+1)
	}
}

func entryEquivalenceSync(t *testing.T, h *testkit.Harness, session *mcp.Session, ctx context.Context) {
	t.Helper()
	code, _, httpBody := entryEquivalenceRequest(t, h, http.MethodPost, "/api/v1/trains/main/sync", "", "")
	if code != http.StatusOK {
		t.Fatalf("HTTP sync status = %d, body=%s", code, httpBody)
	}
	requestsBefore := len(h.GitHub().Requests())
	result, err := session.Call(ctx, "train.sync", map[string]any{"target": "main"})
	if err != nil {
		t.Fatalf("MCP train.sync: %v", err)
	}
	if len(h.GitHub().Requests()) <= requestsBefore {
		t.Errorf("MCP train.sync made no fake GitHub request, want the shared HTTP handler path")
	}
	if result.IsError || len(result.Content) != 1 {
		t.Fatalf("MCP train.sync result = isError:%v content:%q", result.IsError, result.Content)
	}
	if !bytes.Equal([]byte(result.Content[0]), httpBody) {
		t.Errorf("MCP train.sync text = %s, HTTP body = %s", result.Content[0], httpBody)
	}
	document := entryEquivalenceDecode(t, httpBody, "sync response")
	if _, ok := document["cursor"]; !ok {
		t.Errorf("sync response lacks cursor: %s", httpBody)
	}
	if _, ok := document["observed_at"]; !ok {
		t.Errorf("sync response lacks observed_at: %s", httpBody)
	}
}

// TestEntryEquivalenceWriteOperationsMatch checks successful write operations return identical normalized JSON through HTTP and MCP, including a pause that stops a running target.
func TestEntryEquivalenceWriteOperationsMatch(t *testing.T) {
	t.Run("train.submit", func(t *testing.T) {
		hHTTP, hMCP, session, ctx, cancel := entryEquivalenceWritePair(t)
		defer cancel()

		setup := func(h *testkit.Harness) (string, string) {
			entryEquivalenceStatusDocument(t, h, "main")
			base := h.Repo().Head("main")
			worktree := h.Repo().Worktree("entry-submit")
			head := worktree.Commit("train/main/entry-submit", map[string]string{"entry-submit.txt": "submit\n"})
			worktree.Push("train/main/entry-submit")
			return base, head
		}
		baseHTTP, headHTTP := setup(hHTTP)
		baseMCP, headMCP := setup(hMCP)
		if baseHTTP != baseMCP || headHTTP != headMCP {
			t.Fatalf("submit fixtures differ: HTTP %s/%s, MCP %s/%s", baseHTTP, headHTTP, baseMCP, headMCP)
		}
		bodyHTTP := map[string]any{
			"target": "main", "branch": "train/main/entry-submit", "head": headHTTP, "base": baseHTTP,
			"tag": "entry-equivalence", "requested_by": "session-a",
		}
		bodyMCP := map[string]any{
			"target": "main", "branch": "train/main/entry-submit", "head": headMCP, "base": baseMCP,
			"tag": "entry-equivalence", "requested_by": "session-a",
		}

		httpBody := entryEquivalenceWriteHTTP(t, hHTTP, http.MethodPost, "/api/v1/trains/submit", bodyHTTP)
		result, err := session.Call(ctx, "train.submit", map[string]any{"body": bodyMCP})
		if err != nil {
			t.Fatalf("MCP train.submit: %v", err)
		}
		entryEquivalenceRequireMCPMatchesHTTP(t, "train.submit", result, httpBody)
		hHTTP.WaitIdle()
		hMCP.WaitIdle()
		decoded := entryEquivalenceDecode(t, httpBody, "submit response")
		if decoded["state"] != "accepted" {
			t.Errorf("submit state = %v, want accepted", decoded["state"])
		}
		if position, _ := decoded["position"].(json.Number); position.String() != "1" {
			t.Errorf("submit position = %v, want 1", decoded["position"])
		}
		acceptedAt, ok := decoded["accepted_at"].(string)
		if !ok || acceptedAt == "" {
			t.Fatalf("submit accepted_at = %v, want a timestamp", decoded["accepted_at"])
		}
		if voided, ok := decoded["voided_segments"].([]any); !ok || len(voided) != 0 {
			t.Errorf("submit voided_segments = %v, want empty array", decoded["voided_segments"])
		}
		id := frRequireIntField(t, decoded, "segment_id")
		if frDBState(t, hMCP, id) != "checking" {
			t.Errorf("MCP submit segment %d state = %q, want checking", id, frDBState(t, hMCP, id))
		}
		if statusAccepted := entryEquivalenceStatusSegmentAcceptedAt(t, entryEquivalenceStatusDocument(t, hHTTP, "main"), id); statusAccepted != acceptedAt {
			t.Errorf("HTTP submit accepted_at = %q, train.status accepted_at = %q", acceptedAt, statusAccepted)
		}
		if statusAccepted := entryEquivalenceStatusSegmentAcceptedAt(t, entryEquivalenceStatusDocument(t, hMCP, "main"), id); statusAccepted != acceptedAt {
			t.Errorf("MCP submit accepted_at = %q, train.status accepted_at = %q", acceptedAt, statusAccepted)
		}

		hHTTP.Clock().Advance(time.Minute)
		hMCP.Clock().Advance(time.Minute)
		replayHTTPBody := entryEquivalenceWriteHTTP(t, hHTTP, http.MethodPost, "/api/v1/trains/submit", bodyHTTP)
		replayResult, err := session.Call(ctx, "train.submit", map[string]any{"body": bodyMCP})
		if err != nil {
			t.Fatalf("MCP train.submit replay: %v", err)
		}
		entryEquivalenceRequireMCPMatchesHTTP(t, "train.submit replay", replayResult, replayHTTPBody)
		replayDecoded := entryEquivalenceDecode(t, replayHTTPBody, "submit replay response")
		if replayDecoded["accepted_at"] != acceptedAt {
			t.Errorf("idempotent submit accepted_at = %v, want original %q", replayDecoded["accepted_at"], acceptedAt)
		}
	})

	t.Run("train.submit urgent", func(t *testing.T) {
		hHTTP, hMCP, session, ctx, cancel := entryEquivalenceWritePair(t)
		defer cancel()

		setup := func(h *testkit.Harness) (string, string) {
			entryEquivalenceStatusDocument(t, h, "main")
			base := h.Repo().Head("main")
			worktree := h.Repo().Worktree("entry-urgent")
			head := worktree.Commit("train/main/entry-urgent", map[string]string{"entry-urgent.txt": "urgent\n"})
			worktree.Push("train/main/entry-urgent")
			return base, head
		}
		baseHTTP, headHTTP := setup(hHTTP)
		baseMCP, headMCP := setup(hMCP)
		if baseHTTP != baseMCP || headHTTP != headMCP {
			t.Fatalf("urgent submit fixtures differ: HTTP %s/%s, MCP %s/%s", baseHTTP, headHTTP, baseMCP, headMCP)
		}
		bodyHTTP := map[string]any{
			"target": "main", "branch": "train/main/entry-urgent", "head": headHTTP, "base": baseHTTP,
			"tag": "entry-equivalence-urgent", "requested_by": "session-a", "mode": "urgent", "reason": "urgent equivalence",
		}
		bodyMCP := map[string]any{
			"target": "main", "branch": "train/main/entry-urgent", "head": headMCP, "base": baseMCP,
			"tag": "entry-equivalence-urgent", "requested_by": "session-a", "mode": "urgent", "reason": "urgent equivalence",
		}
		httpBody := entryEquivalenceWriteHTTP(t, hHTTP, http.MethodPost, "/api/v1/trains/submit", bodyHTTP)
		result, err := session.Call(ctx, "train.submit", map[string]any{"body": bodyMCP})
		if err != nil {
			t.Fatalf("MCP urgent train.submit: %v", err)
		}
		entryEquivalenceRequireMCPMatchesHTTP(t, "train.submit urgent", result, httpBody)
		hHTTP.WaitIdle()
		hMCP.WaitIdle()
		decoded := entryEquivalenceDecode(t, httpBody, "urgent submit response")
		if decoded["state"] != "accepted" {
			t.Errorf("urgent submit state = %v, want accepted", decoded["state"])
		}
		if position, _ := decoded["position"].(json.Number); position.String() != "1" {
			t.Errorf("urgent submit position = %v, want 1", decoded["position"])
		}
		if voided, ok := decoded["voided_segments"].([]any); !ok || len(voided) != 0 {
			t.Errorf("urgent submit voided_segments = %v, want empty array", decoded["voided_segments"])
		}
		acceptedAt, ok := decoded["accepted_at"].(string)
		if !ok || acceptedAt == "" {
			t.Fatalf("urgent submit accepted_at = %v, want a timestamp", decoded["accepted_at"])
		}
		id := frRequireIntField(t, decoded, "segment_id")
		if statusAccepted := entryEquivalenceStatusSegmentAcceptedAt(t, entryEquivalenceStatusDocument(t, hHTTP, "main"), id); statusAccepted != acceptedAt {
			t.Errorf("HTTP urgent submit accepted_at = %q, train.status accepted_at = %q", acceptedAt, statusAccepted)
		}
		if statusAccepted := entryEquivalenceStatusSegmentAcceptedAt(t, entryEquivalenceStatusDocument(t, hMCP, "main"), id); statusAccepted != acceptedAt {
			t.Errorf("MCP urgent submit accepted_at = %q, train.status accepted_at = %q", acceptedAt, statusAccepted)
		}

		hHTTP.Clock().Advance(time.Minute)
		hMCP.Clock().Advance(time.Minute)
		replayHTTPBody := entryEquivalenceWriteHTTP(t, hHTTP, http.MethodPost, "/api/v1/trains/submit", bodyHTTP)
		replayResult, err := session.Call(ctx, "train.submit", map[string]any{"body": bodyMCP})
		if err != nil {
			t.Fatalf("MCP urgent train.submit replay: %v", err)
		}
		entryEquivalenceRequireMCPMatchesHTTP(t, "train.submit urgent replay", replayResult, replayHTTPBody)
		replayDecoded := entryEquivalenceDecode(t, replayHTTPBody, "urgent submit replay response")
		if replayDecoded["accepted_at"] != acceptedAt {
			t.Errorf("idempotent urgent submit accepted_at = %v, want original %q", replayDecoded["accepted_at"], acceptedAt)
		}
	})

	t.Run("train.cancel", func(t *testing.T) {
		hHTTP, hMCP, session, ctx, cancel := entryEquivalenceWritePair(t)
		defer cancel()

		setup := func(h *testkit.Harness) (int64, string) {
			entryEquivalenceStatusDocument(t, h, "main")
			base := h.Repo().Head("main")
			worktree := h.Repo().Worktree("entry-cancel")
			head := worktree.Commit("train/main/entry-cancel", map[string]string{"entry-cancel.txt": "cancel\n"})
			worktree.Push("train/main/entry-cancel")
			id := frSubmitSegment(t, h, "main", "train/main/entry-cancel", head, base, "entry-cancel")
			return id, base
		}
		idHTTP, baseHTTP := setup(hHTTP)
		idMCP, baseMCP := setup(hMCP)
		if idHTTP != idMCP || baseHTTP != baseMCP {
			t.Fatalf("cancel fixtures differ: HTTP %d/%s, MCP %d/%s", idHTTP, baseHTTP, idMCP, baseMCP)
		}
		payload := map[string]any{"reason": "entry cancel", "requested_by": "ops"}
		httpBody := entryEquivalenceWriteHTTP(t, hHTTP, http.MethodPost,
			"/api/v1/trains/segments/"+strconv.FormatInt(idHTTP, 10)+"/cancel", payload)
		result, err := session.Call(ctx, "train.cancel", map[string]any{"id": idMCP, "body": payload})
		if err != nil {
			t.Fatalf("MCP train.cancel: %v", err)
		}
		entryEquivalenceRequireMCPMatchesHTTP(t, "train.cancel", result, httpBody)
		decoded := entryEquivalenceDecode(t, httpBody, "cancel response")
		if voided, ok := decoded["voided_segments"].([]any); !ok || len(voided) != 1 || voided[0] != json.Number(strconv.FormatInt(idHTTP, 10)) {
			t.Errorf("cancel voided_segments = %v, want [%d]", decoded["voided_segments"], idHTTP)
		}
		if decoded["next_base"] != baseHTTP {
			t.Errorf("cancel next_base = %v, want %s", decoded["next_base"], baseHTTP)
		}
		if state := frDBState(t, hMCP, idMCP); state != "voided" {
			t.Errorf("MCP cancel segment state = %q, want voided", state)
		}
		entryEquivalenceRequireEvent(t, hMCP, "main", "segment_voided", map[string]any{
			"reason": "cancelled", "by": "ops", "reason_detail": "entry cancel",
		})
	})

	t.Run("train.retry", func(t *testing.T) {
		hHTTP, hMCP, session, ctx, cancel := entryEquivalenceWritePair(t)
		defer cancel()

		idHTTP, _, _ := entryEquivalenceFailedSegment(t, hHTTP, "entry-retry", 3101, 3102, 3103, 3104)
		idMCP, _, _ := entryEquivalenceFailedSegment(t, hMCP, "entry-retry", 3101, 3102, 3103, 3104)
		if idHTTP != idMCP {
			t.Fatalf("retry segment ids differ: HTTP %d, MCP %d", idHTTP, idMCP)
		}
		payload := map[string]any{"requested_by": "ops"}
		httpBody := entryEquivalenceWriteHTTP(t, hHTTP, http.MethodPost,
			"/api/v1/trains/segments/"+strconv.FormatInt(idHTTP, 10)+"/retry", payload)
		result, err := session.Call(ctx, "train.retry", map[string]any{"id": idMCP, "body": payload})
		if err != nil {
			t.Fatalf("MCP train.retry: %v", err)
		}
		entryEquivalenceRequireMCPMatchesHTTP(t, "train.retry", result, httpBody)
		decoded := entryEquivalenceDecode(t, httpBody, "retry response")
		if decoded["state"] != "checking" {
			t.Errorf("retry state = %v, want checking", decoded["state"])
		}
		if state := frDBState(t, hMCP, idMCP); state != "checking" {
			t.Errorf("MCP retry segment state = %q, want checking", state)
		}
		retried := entryEquivalenceRequireEvent(t, hMCP, "main", "segment_retry_requested", map[string]any{
			"requested_by": "ops",
		})
		if retried.SegmentID == nil || *retried.SegmentID != idMCP {
			t.Errorf("segment_retry_requested segment_id = %v, want %d", retried.SegmentID, idMCP)
		}
		hHTTP.WaitIdle()
		hMCP.WaitIdle()
	})

	t.Run("train.accept", func(t *testing.T) {
		hHTTP, hMCP, session, ctx, cancel := entryEquivalenceWritePair(t)
		defer cancel()

		idHTTP, _, _ := entryEquivalenceFailedSegment(t, hHTTP, "entry-accept", 3201, 3202, 3203, 3204)
		idMCP, _, _ := entryEquivalenceFailedSegment(t, hMCP, "entry-accept", 3201, 3202, 3203, 3204)
		if idHTTP != idMCP {
			t.Fatalf("accept segment ids differ: HTTP %d, MCP %d", idHTTP, idMCP)
		}
		payload := map[string]any{"reason": "accepted failure", "requested_by": "ops"}
		httpBody := entryEquivalenceWriteHTTP(t, hHTTP, http.MethodPost,
			"/api/v1/trains/segments/"+strconv.FormatInt(idHTTP, 10)+"/accept", payload)
		result, err := session.Call(ctx, "train.accept", map[string]any{"id": idMCP, "body": payload})
		if err != nil {
			t.Fatalf("MCP train.accept: %v", err)
		}
		entryEquivalenceRequireMCPMatchesHTTP(t, "train.accept", result, httpBody)
		decoded := entryEquivalenceDecode(t, httpBody, "accept response")
		if decoded["state"] != "passed" {
			t.Errorf("accept state = %v, want passed", decoded["state"])
		}
		if state := frDBState(t, hMCP, idMCP); state != "passed" {
			t.Errorf("MCP accept segment state = %q, want passed", state)
		}
		accepted := entryEquivalenceRequireEvent(t, hMCP, "main", "segment_passed", map[string]any{
			"accepted_failure": true, "reason": "accepted failure",
		})
		if accepted.SegmentID == nil || *accepted.SegmentID != idMCP {
			t.Errorf("segment_passed segment_id = %v, want %d", accepted.SegmentID, idMCP)
		}
	})

	t.Run("train.pause", func(t *testing.T) {
		hHTTP, hMCP, session, ctx, cancel := entryEquivalenceWritePair(t)
		defer cancel()

		for _, h := range []*testkit.Harness{hHTTP, hMCP} {
			initial := entryEquivalenceStatusDocument(t, h, "main")
			if initial["paused"] != false {
				t.Fatalf("initial train.status paused = %#v, want false", initial["paused"])
			}
		}
		payload := map[string]any{"reason": "maintenance", "requested_by": "ops"}
		httpBody := entryEquivalenceWriteHTTP(t, hHTTP, http.MethodPost, "/api/v1/trains/main/pause", payload)
		result, err := session.Call(ctx, "train.pause", map[string]any{"target": "main", "body": payload})
		if err != nil {
			t.Fatalf("MCP train.pause: %v", err)
		}
		entryEquivalenceRequireMCPMatchesHTTP(t, "train.pause", result, httpBody)
		decoded := entryEquivalenceDecode(t, httpBody, "pause response")
		if decoded["state"] != "paused" || decoded["reason"] != "maintenance" {
			t.Errorf("pause response = %v, want paused maintenance", decoded)
		}
		paused := entryEquivalenceStatusDocument(t, hMCP, "main")["paused"]
		pausedObject, ok := paused.(map[string]any)
		if !ok || pausedObject["reason"] != "maintenance" {
			t.Fatalf("MCP train.status paused = %#v, want paused object with maintenance", paused)
		}
		entryEquivalenceRequireEvent(t, hMCP, "main", "target_paused", map[string]any{
			"reason": "maintenance", "requested_by": "ops",
		})
	})
}

// TestEntryEquivalenceProblemDocuments checks replayed non-2xx error responses from HTTP and MCP carry the same problem document bytes.
func TestEntryEquivalenceProblemDocuments(t *testing.T) {
	h := entryEquivalenceHarness(t)
	session := entryEquivalenceConnect(t, h)
	ctx, cancel := context.WithTimeout(context.Background(), entryEquivalenceTimeout)
	defer cancel()

	if code, _, body := entryEquivalenceRequest(t, h, http.MethodGet, "/api/v1/trains/main/status", "", ""); code != http.StatusOK {
		t.Fatalf("initial GET train.status status = %d, body=%s", code, body)
	}

	cases := []struct {
		name        string
		method      string
		path        string
		body        string
		tool        string
		arguments   map[string]any
		wantStatus  int
		wantType    string
		checkFields map[string]any
	}{
		{
			name: "disallowed target status", method: http.MethodGet, path: "/api/v1/trains/not-allowed/status",
			tool: "train.status", arguments: map[string]any{"target": "not-allowed"},
			wantStatus: http.StatusBadRequest, wantType: "urn:merge-train:invalid-request",
			checkFields: map[string]any{"target": "not-allowed"},
		},
		{
			name: "missing segment accept", method: http.MethodPost, path: "/api/v1/trains/segments/999999/accept",
			body: `{"reason":"missing","requested_by":"ops"}`,
			tool: "train.accept", arguments: map[string]any{"id": 999999, "body": map[string]any{"reason": "missing", "requested_by": "ops"}},
			wantStatus: http.StatusNotFound, wantType: "urn:merge-train:not-found",
		},
		{
			name: "events invalid limit", method: http.MethodGet, path: "/api/v1/trains/main/events?limit=abc",
			tool: "train.events", arguments: map[string]any{"target": "main", "limit": "abc"},
			wantStatus: http.StatusBadRequest, wantType: "urn:merge-train:invalid-request",
		},
		{
			name: "resume while running", method: http.MethodPost, path: "/api/v1/trains/main/resume",
			body: `{"requested_by":"ops"}`,
			tool: "train.resume", arguments: map[string]any{"target": "main", "body": map[string]any{"requested_by": "ops"}},
			wantStatus: http.StatusConflict, wantType: "urn:merge-train:invalid-state",
		},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			code, headers, httpBody := entryEquivalenceRequest(t, h, testCase.method, testCase.path, testCase.body, "application/json")
			if code != testCase.wantStatus {
				t.Fatalf("HTTP %s %s status = %d, want %d, body=%s", testCase.method, testCase.path, code, testCase.wantStatus, httpBody)
			}
			if contentType := headers.Get("Content-Type"); !strings.HasPrefix(contentType, "application/problem+json") {
				t.Errorf("HTTP Content-Type = %q, want application/problem+json", contentType)
			}
			result, err := session.Call(ctx, testCase.tool, testCase.arguments)
			if err != nil {
				t.Fatalf("MCP %s: %v", testCase.tool, err)
			}
			if !result.IsError {
				t.Fatalf("MCP %s result is not an error: %q", testCase.tool, result.Content)
			}
			if len(result.Content) != 1 {
				t.Fatalf("MCP %s error content = %q, want one problem document", testCase.tool, result.Content)
			}
			if !bytes.Equal([]byte(result.Content[0]), httpBody) {
				t.Errorf("MCP problem document differs from HTTP bytes:\nMCP:  %q\nHTTP: %q", result.Content[0], httpBody)
			}
			document := entryEquivalenceDecode(t, httpBody, "problem body")
			if document["type"] != testCase.wantType {
				t.Errorf("problem type = %v, want %q", document["type"], testCase.wantType)
			}
			if status, _ := document["status"].(json.Number); status.String() != strconv.Itoa(testCase.wantStatus) {
				t.Errorf("problem status = %v, want %d", document["status"], testCase.wantStatus)
			}
			for key, want := range testCase.checkFields {
				if got := document[key]; got != want {
					t.Errorf("problem field %q = %v, want %v", key, got, want)
				}
			}
			if testCase.name == "disallowed target status" {
				rawTargets, ok := document["allowed_targets"].([]any)
				if !ok || len(rawTargets) != 1 || rawTargets[0] != "main" {
					t.Errorf("problem allowed_targets = %v, want [main]", document["allowed_targets"])
				}
			}
		})
	}
}

// TestEntryEquivalenceWatchStream checks each HTTP SSE frame matches one MCP progress notification in order and the call ends normally.
func TestEntryEquivalenceWatchStream(t *testing.T) {
	h := entryEquivalenceHarness(t)
	session := entryEquivalenceConnect(t, h)
	ctx, cancel := context.WithTimeout(context.Background(), entryEquivalenceTimeout)
	defer cancel()

	if code, _, body := entryEquivalenceRequest(t, h, http.MethodGet, "/api/v1/trains/main/status", "", ""); code != http.StatusOK {
		t.Fatalf("initial GET train.status status = %d, body=%s", code, body)
	}
	sse := entryEquivalenceOpenSSE(t, h, "/api/v1/trains/main/watch")
	push, err := session.CallPush(ctx, "train.watch", map[string]any{"target": "main"}, mcp.CallOptions{ProgressToken: entryEquivalenceWatchToken})
	if err != nil {
		t.Fatalf("MCP train.watch: %v", err)
	}
	t.Cleanup(func() { _ = push.Close() })

	readyFrame := sse.next(t)
	readyProgress, err := push.Recv(ctx)
	if err != nil {
		t.Fatalf("receiving the ready progress notification: %v", err)
	}
	ready := entryEquivalenceCheckFrame(t, readyFrame, readyProgress, entryEquivalenceWatchToken, 1, "ready")
	if ready["cursor"] != json.Number("0") {
		t.Errorf("ready cursor = %v, want 0", ready["cursor"])
	}
	if ready["observed_at"] != entryEquivalenceClockStart.Format(time.RFC3339Nano) {
		t.Errorf("ready observed_at = %v, want %v", ready["observed_at"], entryEquivalenceClockStart.Format(time.RFC3339))
	}

	if code, _, body := entryEquivalenceRequest(t, h, http.MethodPost, "/api/v1/trains/main/pause",
		`{"reason":"maintenance","requested_by":"ops"}`, "application/json"); code != http.StatusOK {
		t.Fatalf("pause status = %d, body=%s", code, body)
	}
	if code, _, body := entryEquivalenceRequest(t, h, http.MethodPost, "/api/v1/trains/main/resume",
		`{"reason":"done","requested_by":"ops"}`, "application/json"); code != http.StatusOK {
		t.Fatalf("resume status = %d, body=%s", code, body)
	}

	wantEvents := []struct {
		sequence int64
		typ      string
	}{
		{2, "target_paused"},
		{3, "target_resumed"},
	}
	for _, want := range wantEvents {
		frame := sse.next(t)
		progress, err := push.Recv(ctx)
		if err != nil {
			t.Fatalf("receiving progress for %s: %v", want.typ, err)
		}
		payload := entryEquivalenceCheckFrame(t, frame, progress, entryEquivalenceWatchToken, want.sequence, want.typ)
		if payload["schema_version"] != json.Number("1") {
			t.Errorf("%s schema_version = %v, want 1", want.typ, payload["schema_version"])
		}
		if want.typ == "target_paused" && (payload["reason"] != "maintenance" || payload["requested_by"] != "ops") {
			t.Errorf("target_paused payload = %v", payload)
		}
		if want.typ == "target_resumed" && (payload["reason"] != "done" || payload["requested_by"] != "ops") {
			t.Errorf("target_resumed payload = %v", payload)
		}
	}

	mainHead := h.Repo().Head("main")
	h.Repo().DeleteBranch("main")
	code, _, syncBody := entryEquivalenceRequest(t, h, http.MethodPost, "/api/v1/trains/main/sync", "", "")
	if code != http.StatusNotFound {
		t.Fatalf("sync after deleting main status = %d, want 404, body=%s", code, syncBody)
	}
	if syncProblem := entryEquivalenceDecode(t, syncBody, "sync problem"); syncProblem["type"] != "urn:merge-train:not-found" {
		t.Errorf("sync problem type = %v, want urn:merge-train:not-found", syncProblem["type"])
	}

	missingFrame := sse.next(t)
	missingProgress, err := push.Recv(ctx)
	if err != nil {
		t.Fatalf("receiving progress for target_missing: %v", err)
	}
	missing := entryEquivalenceCheckFrame(t, missingFrame, missingProgress, entryEquivalenceWatchToken, 4, "target_missing")
	if missing["last_head"] != mainHead {
		t.Errorf("target_missing last_head = %v, want %s", missing["last_head"], mainHead)
	}
	if voided, ok := missing["voided_segments"].([]any); !ok || len(voided) != 0 {
		t.Errorf("target_missing voided_segments = %v, want empty array", missing["voided_segments"])
	}

	if _, err := push.Recv(ctx); !errors.Is(err, io.EOF) {
		t.Fatalf("train.watch progress end error = %v, want io.EOF", err)
	}
	sse.expectEnd(t)
	if err := push.Close(); err != nil {
		t.Fatalf("closing the push stream: %v", err)
	}
}

func entryEquivalenceSDKProgress(params *mcpsdk.ProgressNotificationParams) mcp.Progress {
	progress := mcp.Progress{
		Token:    params.ProgressToken,
		Progress: int64(params.Progress),
		Message:  params.Message,
	}
	meta, ok := params.Meta[entryEquivalenceSSEMetaKey].(map[string]any)
	if !ok {
		return progress
	}
	if event, ok := meta["event"].(string); ok {
		progress.SSEEvent = event
	}
	if id, ok := meta["id"]; ok && id != nil {
		progress.SSEID = fmt.Sprint(id)
	}
	return progress
}

func entryEquivalenceJourneyWait(t *testing.T, ctx context.Context, token string, stream <-chan mcp.Progress, unexpected <-chan mcp.Progress, sequence int64, wantType string) map[string]any {
	t.Helper()
	select {
	case progress := <-stream:
		if fmt.Sprint(progress.Token) != token {
			t.Errorf("%s progress token = %v, want %q", wantType, progress.Token, token)
		}
		if progress.Progress != sequence {
			t.Errorf("%s progress sequence = %d, want %d", wantType, progress.Progress, sequence)
		}
		if progress.SSEEvent != "message" {
			t.Errorf("%s progress SSE event = %q, want message", wantType, progress.SSEEvent)
		}
		payload := entryEquivalenceDecode(t, []byte(progress.Message), wantType+" progress")
		if payload["type"] != wantType {
			t.Errorf("%s progress type = %v, want %q", token, payload["type"], wantType)
		}
		if payload["target"] != "main" {
			t.Errorf("%s progress target = %v, want main", token, payload["target"])
		}
		return payload
	case progress := <-unexpected:
		t.Fatalf("progress notification for token %v (%d) arrived on a different watch call while waiting for %s on %s", progress.Token, progress.Progress, wantType, token)
		return nil
	case <-ctx.Done():
		t.Fatalf("timed out waiting for %s on watch %s: %v", wantType, token, ctx.Err())
		return nil
	}
}

type entryEquivalenceWatchOutcome struct {
	result *mcpsdk.CallToolResult
	err    error
}

func entryEquivalenceRequireEmptyWatchResult(t *testing.T, label string, outcome entryEquivalenceWatchOutcome) {
	t.Helper()
	if outcome.err != nil {
		t.Fatalf("%s train.watch: %v", label, outcome.err)
	}
	if outcome.result == nil {
		t.Fatalf("%s train.watch returned no result", label)
	}
	if outcome.result.IsError {
		t.Fatalf("%s train.watch returned an error result: %+v", label, outcome.result.Content)
	}
	if len(outcome.result.Content) != 0 {
		t.Errorf("%s train.watch result content = %d blocks, want empty", label, len(outcome.result.Content))
	}
	if outcome.result.StructuredContent != nil {
		t.Errorf("%s train.watch structured content = %v, want nil", label, outcome.result.StructuredContent)
	}
}

// TestEntryEquivalenceWatchEndsWithEmptyResult checks concurrent watches keep per-call progress tokens and each gets target_missing and an empty success result.
func TestEntryEquivalenceWatchEndsWithEmptyResult(t *testing.T) {
	h := entryEquivalenceHarness(t)
	ctx, cancel := context.WithTimeout(context.Background(), entryEquivalenceTimeout)
	defer cancel()

	if code, _, body := entryEquivalenceRequest(t, h, http.MethodGet, "/api/v1/trains/main/status", "", ""); code != http.StatusOK {
		t.Fatalf("initial GET train.status status = %d, body=%s", code, body)
	}
	const tokenA = "entry-equivalence-watch-a"
	const tokenB = "entry-equivalence-watch-b"
	streamA := make(chan mcp.Progress, 16)
	streamB := make(chan mcp.Progress, 16)
	unexpected := make(chan mcp.Progress, 16)
	streams := map[string]chan mcp.Progress{tokenA: streamA, tokenB: streamB}
	sdkClient := mcpsdk.NewClient(
		&mcpsdk.Implementation{Name: "merge-train-testkit", Version: "0.1.0"},
		&mcpsdk.ClientOptions{ProgressNotificationHandler: func(_ context.Context, req *mcpsdk.ProgressNotificationClientRequest) {
			if req == nil || req.Params == nil {
				return
			}
			progress := entryEquivalenceSDKProgress(req.Params)
			stream, ok := streams[fmt.Sprint(progress.Token)]
			if !ok {
				select {
				case unexpected <- progress:
				default:
				}
				return
			}
			select {
			case stream <- progress:
			default:
				select {
				case unexpected <- progress:
				default:
				}
			}
		}},
	)
	transport := &mcpsdk.StreamableClientTransport{
		Endpoint:             h.BaseURL() + "/mcp/train",
		HTTPClient:           entryEquivalenceHTTPClient,
		DisableStandaloneSSE: true,
	}
	sdkSession, err := sdkClient.Connect(ctx, transport, &mcpsdk.ClientSessionOptions{ProtocolVersion: entryEquivalenceProtocolVersion})
	if err != nil {
		t.Fatalf("connecting the SDK MCP session: %v", err)
	}
	t.Cleanup(func() { _ = sdkSession.Close() })

	start := func(token string) <-chan entryEquivalenceWatchOutcome {
		done := make(chan entryEquivalenceWatchOutcome, 1)
		go func() {
			result, err := sdkSession.CallTool(ctx, &mcpsdk.CallToolParams{
				Name:      "train.watch",
				Arguments: map[string]any{"target": "main"},
				Meta:      mcpsdk.Meta{"progressToken": token},
			})
			done <- entryEquivalenceWatchOutcome{result: result, err: err}
		}()
		return done
	}
	outcomeA := start(tokenA)
	outcomeB := start(tokenB)

	readyA := entryEquivalenceJourneyWait(t, ctx, tokenA, streamA, unexpected, 1, "ready")
	readyB := entryEquivalenceJourneyWait(t, ctx, tokenB, streamB, unexpected, 1, "ready")
	if readyA["cursor"] != json.Number("0") || readyB["cursor"] != json.Number("0") {
		t.Errorf("ready cursors = %v and %v, want 0", readyA["cursor"], readyB["cursor"])
	}

	mainHead := h.Repo().Head("main")
	h.Repo().DeleteBranch("main")
	code, _, syncBody := entryEquivalenceRequest(t, h, http.MethodPost, "/api/v1/trains/main/sync", "", "")
	if code != http.StatusNotFound {
		t.Fatalf("sync after deleting main status = %d, want 404, body=%s", code, syncBody)
	}
	if problem := entryEquivalenceDecode(t, syncBody, "sync problem"); problem["type"] != "urn:merge-train:not-found" {
		t.Errorf("sync problem type = %v, want urn:merge-train:not-found", problem["type"])
	}

	missingA := entryEquivalenceJourneyWait(t, ctx, tokenA, streamA, unexpected, 2, "target_missing")
	missingB := entryEquivalenceJourneyWait(t, ctx, tokenB, streamB, unexpected, 2, "target_missing")
	for label, missing := range map[string]map[string]any{"A": missingA, "B": missingB} {
		if missing["last_head"] != mainHead {
			t.Errorf("target_missing %s last_head = %v, want %s", label, missing["last_head"], mainHead)
		}
		if voided, ok := missing["voided_segments"].([]any); !ok || len(voided) != 0 {
			t.Errorf("target_missing %s voided_segments = %v, want empty array", label, missing["voided_segments"])
		}
	}

	waitOutcome := func(label string, done <-chan entryEquivalenceWatchOutcome) entryEquivalenceWatchOutcome {
		select {
		case outcome := <-done:
			return outcome
		case progress := <-unexpected:
			t.Fatalf("%s watch received unexpected progress %+v after target_missing", label, progress)
			return entryEquivalenceWatchOutcome{}
		case <-ctx.Done():
			t.Fatalf("timed out waiting for %s train.watch result: %v", label, ctx.Err())
			return entryEquivalenceWatchOutcome{}
		}
	}
	entryEquivalenceRequireEmptyWatchResult(t, "first", waitOutcome("first", outcomeA))
	entryEquivalenceRequireEmptyWatchResult(t, "second", waitOutcome("second", outcomeB))
}
