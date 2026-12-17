package l2

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/merge-train/internal/testkit"
	"github.com/wangzw/merge-train/internal/testkit/mcp"
)

const entryEquivalenceTimeout = testkit.HangTimeout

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

// TestEntryEquivalenceWatchStream checks HTTP SSE watch and events/stream deliver the same events in order and both end after target removal.
func TestEntryEquivalenceWatchStream(t *testing.T) {
	h := entryEquivalenceHarness(t)

	if code, _, body := entryEquivalenceRequest(t, h, http.MethodGet, "/api/v1/trains/main/status", "", ""); code != http.StatusOK {
		t.Fatalf("initial GET train.status status = %d, body=%s", code, body)
	}
	session := entryEquivalenceConnect(t, h)
	sse := entryEquivalenceOpenSSE(t, h, "/api/v1/trains/main/watch")
	stream := mcpEventsOpen(t, session, mcp.EventsStreamOptions{
		Name:      "train.event",
		Arguments: map[string]any{"target": "main"},
	})

	nextFrame := func(wantType string) (map[string]any, []byte) {
		t.Helper()
		frame := sse.next(t)
		if frame.Event != "message" {
			t.Errorf("SSE event name = %q, want message", frame.Event)
		}
		raw := []byte(frame.Data)
		payload := entryEquivalenceDecode(t, raw, "SSE event data")
		if payload["type"] != wantType {
			t.Errorf("SSE event type = %v, want %q", payload["type"], wantType)
		}
		if payload["target"] != "main" {
			t.Errorf("SSE event target = %v, want main", payload["target"])
		}
		return payload, raw
	}

	ready, _ := nextFrame("ready")
	readyCursor, ok := ready["cursor"].(json.Number)
	if !ok {
		t.Fatalf("ready cursor = %#v, want number", ready["cursor"])
	}
	if _, err := readyCursor.Int64(); err != nil {
		t.Fatalf("ready cursor %q is not an integer: %v", readyCursor, err)
	}
	mcpEventsExpectActive(t, stream, readyCursor.String(), false)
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

	for _, wantType := range []string{"target_paused", "target_resumed"} {
		payload, watchRaw := nextFrame(wantType)
		if payload["schema_version"] != json.Number("1") {
			t.Errorf("%s schema_version = %v, want 1", wantType, payload["schema_version"])
		}
		if wantType == "target_paused" && (payload["reason"] != "maintenance" || payload["requested_by"] != "ops") {
			t.Errorf("target_paused payload = %v", payload)
		}
		if wantType == "target_resumed" && (payload["reason"] != "done" || payload["requested_by"] != "ops") {
			t.Errorf("target_resumed payload = %v", payload)
		}
		eventFrame := mcpEventsRequireEventFrame(t, stream)
		if eventFrame.Event.Name != "train.event" {
			t.Errorf("%s events/stream name = %q, want train.event", wantType, eventFrame.Event.Name)
		}
		if got, want := entryEquivalenceCanonical(t, eventFrame.Event.Data, "events/stream "+wantType), entryEquivalenceCanonical(t, watchRaw, "HTTP watch "+wantType); got != want {
			t.Errorf("%s events/stream payload = %s, HTTP watch payload = %s", wantType, got, want)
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

	missing, missingRaw := nextFrame("target_missing")
	if missing["last_head"] != mainHead {
		t.Errorf("target_missing last_head = %v, want %s", missing["last_head"], mainHead)
	}
	if voided, ok := missing["voided_segments"].([]any); !ok || len(voided) != 0 {
		t.Errorf("target_missing voided_segments = %v, want empty array", missing["voided_segments"])
	}
	sse.expectEnd(t)

	missingFrame := mcpEventsRequireEventFrame(t, stream)
	missingPayload := mcpEventsDecodePayload(t, missingFrame, "events/stream target_missing")
	if missingPayload["type"] != "target_missing" {
		t.Errorf("events/stream target_missing type = %v, want target_missing", missingPayload["type"])
	}
	if got, want := entryEquivalenceCanonical(t, missingFrame.Event.Data, "events/stream target_missing"), entryEquivalenceCanonical(t, missingRaw, "HTTP watch target_missing"); got != want {
		t.Errorf("events/stream target_missing payload = %s, HTTP watch = %s", got, want)
	}
	terminated := mcpEventsNext(t, stream)
	if terminated.Kind != mcp.EventFrameTerminated || terminated.Error == nil {
		t.Fatalf("frame after target_missing event = %+v, want terminated frame", terminated)
	}
	if terminated.Error.Code != -32023 {
		t.Errorf("terminated error code = %d, want -32023", terminated.Error.Code)
	}
	result := mcpEventsNext(t, stream)
	if result.Kind != mcp.EventFrameResult || result.Result == nil {
		t.Fatalf("frame after terminated = %+v, want final result", result)
	}
	if result.Result.ResultType != "complete" {
		t.Errorf("final result type = %q, want complete", result.Result.ResultType)
	}
	mcpEventsExpectEOF(t, stream)
}

// TestEntryEquivalenceEmptyResultsAcrossSubscriptions checks two concurrent subscriptions both receive target_missing, terminated and an empty final result without mixing frames.
func TestEntryEquivalenceEmptyResultsAcrossSubscriptions(t *testing.T) {
	h := entryEquivalenceHarness(t)
	if code, _, body := entryEquivalenceRequest(t, h, http.MethodGet, "/api/v1/trains/main/status", "", ""); code != http.StatusOK {
		t.Fatalf("initial GET train.status status = %d, body=%s", code, body)
	}
	session := entryEquivalenceConnect(t, h)
	streamA := mcpEventsOpen(t, session, mcp.EventsStreamOptions{
		Name:      "train.event",
		Arguments: map[string]any{"target": "main"},
	})
	streamB := mcpEventsOpen(t, session, mcp.EventsStreamOptions{
		Name:      "train.event",
		Arguments: map[string]any{"target": "main"},
	})
	activeA := mcpEventsExpectActive(t, streamA, "0", false)
	activeB := mcpEventsExpectActive(t, streamB, "0", false)
	if activeA.SubscriptionID == activeB.SubscriptionID {
		t.Fatalf("two subscriptions share subscription id %q", activeA.SubscriptionID)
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

	readMissing := func(label string, stream *mcp.EventStream, wantSubscription string) {
		t.Helper()
		frame := mcpEventsRequireEventFrame(t, stream)
		if frame.SubscriptionID != wantSubscription {
			t.Errorf("%s target_missing subscription id = %q, want %q", label, frame.SubscriptionID, wantSubscription)
		}
		payload := mcpEventsDecodePayload(t, frame, label+" target_missing")
		if payload["type"] != "target_missing" {
			t.Errorf("%s event type = %v, want target_missing", label, payload["type"])
		}
		if payload["last_head"] != mainHead {
			t.Errorf("%s target_missing last_head = %v, want %s", label, payload["last_head"], mainHead)
		}
		if voided, ok := payload["voided_segments"].([]any); !ok || len(voided) != 0 {
			t.Errorf("%s target_missing voided_segments = %v, want empty array", label, payload["voided_segments"])
		}
	}
	readMissing("first", streamA, activeA.SubscriptionID)
	readMissing("second", streamB, activeB.SubscriptionID)

	readTerminated := func(label string, stream *mcp.EventStream, wantSubscription string) {
		t.Helper()
		frame := mcpEventsNext(t, stream)
		if frame.Kind != mcp.EventFrameTerminated || frame.Error == nil {
			t.Fatalf("%s frame after target_missing = %+v, want terminated frame", label, frame)
		}
		if frame.SubscriptionID != wantSubscription {
			t.Errorf("%s terminated subscription id = %q, want %q", label, frame.SubscriptionID, wantSubscription)
		}
		if frame.Error.Code != -32023 {
			t.Errorf("%s terminated error code = %d, want -32023", label, frame.Error.Code)
		}
	}
	readTerminated("first", streamA, activeA.SubscriptionID)
	readTerminated("second", streamB, activeB.SubscriptionID)

	readResult := func(label string, stream *mcp.EventStream, wantSubscription string) {
		t.Helper()
		frame := mcpEventsNext(t, stream)
		if frame.Kind != mcp.EventFrameResult || frame.Result == nil {
			t.Fatalf("%s frame after terminated = %+v, want final result", label, frame)
		}
		if frame.SubscriptionID != wantSubscription {
			t.Errorf("%s result subscription id = %q, want %q", label, frame.SubscriptionID, wantSubscription)
		}
		if frame.Result.ResultType != "complete" {
			t.Errorf("%s final result type = %q, want complete", label, frame.Result.ResultType)
		}
		envelope := entryEquivalenceDecode(t, frame.Raw, label+" final result frame")
		resultObject, _ := envelope["result"].(map[string]any)
		if _, present := resultObject["events"]; present {
			t.Errorf("%s final result carries events: %s", label, frame.Raw)
		}
		if len(resultObject) != 2 {
			t.Errorf("%s final result fields = %v, want only resultType and _meta", label, resultObject)
		}
		mcpEventsExpectEOF(t, stream)
	}
	readResult("first", streamA, activeA.SubscriptionID)
	readResult("second", streamB, activeB.SubscriptionID)
}
