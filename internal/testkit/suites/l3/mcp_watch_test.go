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
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/wangzw/merge-train/internal/testkit"
	"github.com/wangzw/merge-train/internal/testkit/mcp"
)

const (
	mcpWatchRequestedBy   = "mcp-watch-test"
	mcpWatchOperationTime = testkit.HangTimeout

	mcpEventSubscriptionName  = "train.event"
	mcpEventOpenedLog         = "mcp: an event subscription has opened"
	mcpEventEndedLog          = "mcp: an event subscription has ended"
	mcpEventWriteFailureBound = 5 * time.Second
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
	mcpWatchRequireServerConnectionClosedFor(t, pid, inode, "after write failure", timeout)
}

func mcpWatchRequireServerConnectionClosedFor(t *testing.T, pid int, inode, detail string, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		if _, open := mcpWatchServerFDInodes(t, pid)[inode]; !open {
			return
		}
		if !time.Now().Before(deadline) {
			t.Fatalf("merge-train serve still holds watch socket inode %s %s", inode, detail)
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

type mcpEventSubmitResponse struct {
	SegmentID      int64   `json:"segment_id"`
	State          string  `json:"state"`
	Position       int     `json:"position"`
	VoidedSegments []int64 `json:"voided_segments"`
	Cursor         int64   `json:"cursor"`
}

func mcpEventsSubmit(t *testing.T, h *testkit.Harness, target, branch, head, base, tag string) mcpEventSubmitResponse {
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
	var decoded mcpEventSubmitResponse
	if err := json.Unmarshal(body, &decoded); err != nil {
		t.Fatalf("decoding train.submit response %s: %v", body, err)
	}
	return decoded
}

func mcpEventsNewBranch(t *testing.T, worktree *testkit.Worktree, branch, file, content string) string {
	t.Helper()
	head := worktree.Commit(branch, map[string]string{file: content})
	worktree.Push(branch)
	return head
}

func mcpEventsConnect(t *testing.T, h *testkit.Harness) *mcp.Session {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), testkit.HangTimeout)
	defer cancel()
	session, err := h.MCP().Connect(ctx, mcp.ConnectOptions{})
	if err != nil {
		t.Fatalf("connecting the MCP client: %v", err)
	}
	t.Cleanup(func() { _ = session.Close() })
	return session
}

func mcpEventsOpen(t *testing.T, session *mcp.Session, opts mcp.EventsStreamOptions) *mcp.EventStream {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), testkit.HangTimeout)
	t.Cleanup(cancel)
	stream, err := session.OpenEvents(ctx, opts)
	if err != nil {
		t.Fatalf("OpenEvents(%+v): %v", opts, err)
	}
	t.Cleanup(func() { _ = stream.Close() })
	return stream
}

func mcpEventsNext(t *testing.T, stream *mcp.EventStream) mcp.EventFrame {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), testkit.HangTimeout)
	defer cancel()
	frame, err := stream.Next(ctx)
	if err != nil {
		t.Fatalf("Next: %v", err)
	}
	return frame
}

func mcpEventsNextResult(t *testing.T, stream *mcp.EventStream) (mcp.EventFrame, error) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), testkit.HangTimeout)
	defer cancel()
	return stream.Next(ctx)
}

func mcpEventsNextNonHeartbeat(t *testing.T, stream *mcp.EventStream) mcp.EventFrame {
	t.Helper()
	for {
		frame := mcpEventsNext(t, stream)
		if frame.Kind == mcp.EventFrameHeartbeat {
			continue
		}
		return frame
	}
}

func mcpEventsNextEvent(t *testing.T, stream *mcp.EventStream) mcp.EventFrame {
	t.Helper()
	frame := mcpEventsNextNonHeartbeat(t, stream)
	if frame.Kind != mcp.EventFrameEvent || frame.Event == nil {
		t.Fatalf("frame = %+v, want an event frame", frame)
	}
	return frame
}

func mcpEventsReadActive(t *testing.T, stream *mcp.EventStream) mcp.EventFrame {
	t.Helper()
	frame := mcpEventsNextNonHeartbeat(t, stream)
	if frame.Kind != mcp.EventFrameActive || frame.Active == nil {
		t.Fatalf("first frame = %+v, want active frame", frame)
	}
	if frame.SubscriptionID == "" {
		t.Fatal("active frame has an empty subscription id")
	}
	if frame.Active.HeartbeatMs <= 0 {
		t.Errorf("active heartbeatMs = %d, want positive", frame.Active.HeartbeatMs)
	}
	return frame
}

func mcpEventsExpectActive(t *testing.T, stream *mcp.EventStream, wantCursor string, wantTruncated bool) mcp.EventFrame {
	t.Helper()
	frame := mcpEventsReadActive(t, stream)
	if frame.Active.Cursor != wantCursor {
		t.Errorf("active cursor = %q, want %q", frame.Active.Cursor, wantCursor)
	}
	if frame.Active.Truncated != wantTruncated {
		t.Errorf("active truncated = %v, want %v", frame.Active.Truncated, wantTruncated)
	}
	return frame
}

func mcpEventsCanonical(t *testing.T, raw []byte, label string) string {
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

func mcpEventsRequireFrameMatchesRaw(t *testing.T, frame mcp.EventFrame, raw json.RawMessage, subscriptionID, label string) testkit.Event {
	t.Helper()
	if frame.Event == nil {
		t.Fatalf("%s frame has no Event: %+v", label, frame)
	}
	if subscriptionID != "" && frame.SubscriptionID != subscriptionID {
		t.Errorf("%s subscription id = %q, want %q", label, frame.SubscriptionID, subscriptionID)
	}
	event := mcpWatchDecodeRawEvent(t, raw)
	id := strconv.FormatInt(event.ID, 10)
	if frame.Event.Name != mcpEventSubscriptionName {
		t.Errorf("%s event name = %q, want %q", label, frame.Event.Name, mcpEventSubscriptionName)
	}
	if frame.Event.EventID != id {
		t.Errorf("%s eventId = %q, want %q", label, frame.Event.EventID, id)
	}
	if frame.Event.Cursor != id {
		t.Errorf("%s cursor = %q, want %q", label, frame.Event.Cursor, id)
	}
	parsed, err := time.Parse(time.RFC3339Nano, frame.Event.Timestamp)
	if err != nil {
		t.Fatalf("parsing %s timestamp %q: %v", label, frame.Event.Timestamp, err)
	}
	wantAt := event.At.UTC()
	if !parsed.Equal(wantAt) || parsed.Location() != time.UTC {
		t.Errorf("%s timestamp = %q, want UTC time %v", label, frame.Event.Timestamp, wantAt)
	}
	if want := wantAt.Format(time.RFC3339Nano); frame.Event.Timestamp != want {
		t.Errorf("%s timestamp = %q, want %q", label, frame.Event.Timestamp, want)
	}
	if got, want := mcpEventsCanonical(t, frame.Event.Data, label+" frame data"), mcpEventsCanonical(t, raw, label+" train.events event"); got != want {
		t.Errorf("%s event payload = %s, train.events = %s", label, got, want)
	}
	return event
}

func mcpEventsAllRaw(t *testing.T, h *testkit.Harness, target string) []json.RawMessage {
	t.Helper()
	page, status, body := mcpWatchTryHTTPEvents(h, target, 0, 0, 1000)
	if status != http.StatusOK {
		t.Fatalf("train.events status = %d, body=%s", status, body)
	}
	if page.HasMore {
		t.Fatalf("train.events returned has_more with limit 1000: %s", body)
	}
	return page.Events
}

func mcpEventsFindRaw(t *testing.T, raws []json.RawMessage, label string, match func(testkit.Event) bool) (testkit.Event, json.RawMessage) {
	t.Helper()
	for _, raw := range raws {
		event := mcpWatchDecodeRawEvent(t, raw)
		if match == nil || match(event) {
			return event, raw
		}
	}
	t.Fatalf("%s not found among %d train.events events", label, len(raws))
	return testkit.Event{}, nil
}

func mcpEventsFindRawByID(t *testing.T, raws []json.RawMessage, id int64) (testkit.Event, json.RawMessage) {
	t.Helper()
	return mcpEventsFindRaw(t, raws, fmt.Sprintf("event id %d", id), func(event testkit.Event) bool {
		return event.ID == id
	})
}

func mcpEventsReadUntilEventID(t *testing.T, stream *mcp.EventStream, wantID, subscriptionID string) []mcp.EventFrame {
	t.Helper()
	var frames []mcp.EventFrame
	for {
		frame := mcpEventsNextEvent(t, stream)
		if subscriptionID != "" && frame.SubscriptionID != subscriptionID {
			t.Errorf("event subscription id = %q, want %q", frame.SubscriptionID, subscriptionID)
		}
		frames = append(frames, frame)
		if frame.Event.EventID == wantID {
			return frames
		}
		if len(frames) > 1000 {
			t.Fatalf("subscription did not reach event %s after %d events", wantID, len(frames))
		}
	}
}

func mcpEventsRawEventTypes(t *testing.T, raws []json.RawMessage) []string {
	t.Helper()
	types := make([]string, 0, len(raws))
	for _, raw := range raws {
		types = append(types, mcpWatchDecodeRawEvent(t, raw).Type)
	}
	return types
}

func mcpEventsRequireTypeSequence(t *testing.T, types, want []string, label string) {
	t.Helper()
	if len(types) != len(want) {
		t.Fatalf("%s types = %v, want %v", label, types, want)
	}
	for i, wantType := range want {
		if types[i] != wantType {
			t.Errorf("%s type %d = %q, want %q", label, i, types[i], wantType)
		}
	}
}

func mcpEventsCountRawType(t *testing.T, raws []json.RawMessage, wantType string) int {
	t.Helper()
	count := 0
	for _, raw := range raws {
		if mcpWatchDecodeRawEvent(t, raw).Type == wantType {
			count++
		}
	}
	return count
}

type mcpEventFramePayload struct {
	Type      string `json:"type"`
	SegmentID *int64 `json:"segment_id"`
}

func mcpEventsFramePayload(t *testing.T, frame mcp.EventFrame, label string) mcpEventFramePayload {
	t.Helper()
	if frame.Kind != mcp.EventFrameEvent || frame.Event == nil {
		t.Fatalf("%s frame = %+v, want event frame", label, frame)
	}
	var payload mcpEventFramePayload
	if err := json.Unmarshal(frame.Event.Data, &payload); err != nil {
		t.Fatalf("decoding %s event payload %s: %v", label, frame.Event.Data, err)
	}
	if payload.Type == "" {
		t.Fatalf("%s event payload %s has empty type", label, frame.Event.Data)
	}
	return payload
}

func mcpEventsFrameTypes(t *testing.T, frames []mcp.EventFrame) []string {
	t.Helper()
	types := make([]string, 0, len(frames))
	for i, frame := range frames {
		types = append(types, mcpEventsFramePayload(t, frame, fmt.Sprintf("frame %d", i)).Type)
	}
	return types
}

func mcpEventsCountFrameType(t *testing.T, frames []mcp.EventFrame, wantType string) int {
	t.Helper()
	count := 0
	for i, frame := range frames {
		if mcpEventsFramePayload(t, frame, fmt.Sprintf("frame %d", i)).Type == wantType {
			count++
		}
	}
	return count
}

func mcpEventsRequireEventAtCursor(t *testing.T, raws []json.RawMessage, cursor int64, wantType string, wantSegmentID int64, label string) testkit.Event {
	t.Helper()
	event, _ := mcpEventsFindRawByID(t, raws, cursor)
	if event.Type != wantType {
		t.Fatalf("%s event at cursor %d type = %q, want %q", label, cursor, event.Type, wantType)
	}
	if wantSegmentID != 0 {
		if event.SegmentID == nil || *event.SegmentID != wantSegmentID {
			t.Fatalf("%s event at cursor %d segment_id = %v, want %d", label, cursor, event.SegmentID, wantSegmentID)
		}
	}
	return event
}

type mcpEventLogRecord struct {
	Level  string `json:"level"`
	Msg    string `json:"msg"`
	Reason string `json:"reason"`
	Event  string `json:"event"`
	Server string `json:"server"`
}

func mcpEventLogLines(t *testing.T, h *testkit.Harness) []string {
	t.Helper()
	path := filepath.Join(h.ProjectDir(), ".merge-train", "logs", "daemon.log")
	file, err := os.Open(path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		t.Fatalf("opening log file %s: %v", path, err)
	}
	defer func() { _ = file.Close() }()
	var lines []string
	scanner := bufio.NewScanner(file)
	scanner.Buffer(make([]byte, 0, 64*1024), 4*1024*1024)
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line != "" {
			lines = append(lines, line)
		}
	}
	if err := scanner.Err(); err != nil {
		t.Fatalf("reading log file %s: %v", path, err)
	}
	return lines
}

func mcpEventLogRecords(t *testing.T, h *testkit.Harness) []mcpEventLogRecord {
	t.Helper()
	var records []mcpEventLogRecord
	for _, line := range mcpEventLogLines(t, h) {
		var record mcpEventLogRecord
		if err := json.Unmarshal([]byte(line), &record); err != nil {
			continue
		}
		records = append(records, record)
	}
	return records
}

func mcpEventLogCount(t *testing.T, h *testkit.Harness, level, msg string) int {
	t.Helper()
	count := 0
	for _, record := range mcpEventLogRecords(t, h) {
		if strings.EqualFold(record.Level, level) && record.Msg == msg {
			count++
		}
	}
	return count
}

func mcpEventWaitLogAtLeast(t *testing.T, h *testkit.Harness, level, msg string, want int, timeout time.Duration) {
	t.Helper()
	h.Eventually(timeout, func() bool {
		return mcpEventLogCount(t, h, level, msg) >= want
	})
}

func mcpEventRequireNoWarnOrError(t *testing.T, h *testkit.Harness, since int) {
	t.Helper()
	lines := mcpEventLogLines(t, h)
	if since > len(lines) {
		since = len(lines)
	}
	var bad []string
	for _, line := range lines[since:] {
		var record mcpEventLogRecord
		if err := json.Unmarshal([]byte(line), &record); err != nil {
			continue
		}
		if strings.EqualFold(record.Level, "WARN") || strings.EqualFold(record.Level, "ERROR") {
			bad = append(bad, line)
		}
	}
	if len(bad) > 0 {
		t.Fatalf("daemon.log wrote %d WARN or ERROR records:\n%s", len(bad), strings.Join(bad, "\n"))
	}
}

func mcpEventsTargetRow(t *testing.T, h *testkit.Harness, target string) (targetHead, nextBase, lastLanded string, valid, found bool) {
	t.Helper()
	var count int
	if err := h.ReadOnlyDB().QueryRow("SELECT COUNT(*) FROM targets WHERE target = ?", target).Scan(&count); err != nil {
		t.Fatalf("counting targets for %q: %v", target, err)
	}
	if count == 0 {
		return "", "", "", false, false
	}
	var validInt int
	if err := h.ReadOnlyDB().QueryRow(
		"SELECT target_head, next_base, last_landed_head, (invalid_at IS NULL) FROM targets WHERE target = ?",
		target,
	).Scan(&targetHead, &nextBase, &lastLanded, &validInt); err != nil {
		t.Fatalf("reading target %q row: %v", target, err)
	}
	return targetHead, nextBase, lastLanded, validInt == 1, true
}

type mcpEventRawActive struct {
	SubscriptionID string
	Cursor         string
	Truncated      bool
	HeartbeatMs    int64
}

func mcpEventsDialRawStream(t *testing.T, h *testkit.Harness, target string, cursor *string, rcvbuf int) (net.Conn, *http.Response, *bufio.Reader, mcpEventRawActive) {
	t.Helper()
	address := strings.TrimPrefix(h.BaseURL(), "http://")
	dialer := net.Dialer{Timeout: mcpWatchOperationTime}
	if rcvbuf > 0 {
		dialer.Control = func(_, _ string, raw syscall.RawConn) error {
			var optionErr error
			if err := raw.Control(func(fd uintptr) {
				optionErr = syscall.SetsockoptInt(int(fd), syscall.SOL_SOCKET, syscall.SO_RCVBUF, rcvbuf)
			}); err != nil {
				return err
			}
			return optionErr
		}
	}
	conn, err := dialer.Dial("tcp", address)
	if err != nil {
		t.Fatalf("dialing raw event stream client: %v", err)
	}
	cluster := func() { _ = conn.Close() }
	if err := conn.SetWriteDeadline(time.Now().Add(mcpWatchOperationTime)); err != nil {
		cluster()
		t.Fatalf("setting raw event stream write deadline: %v", err)
	}
	params := map[string]any{
		"_meta": map[string]any{
			"io.modelcontextprotocol/protocolVersion": "2026-07-28",
			"io.modelcontextprotocol/clientCapabilities": map[string]any{
				"extensions": map[string]any{"io.modelcontextprotocol/events": map[string]any{}},
			},
			"io.modelcontextprotocol/clientInfo": map[string]any{
				"name":    "merge-train-testkit",
				"version": "0.1.0",
			},
		},
		"name":      mcpEventSubscriptionName,
		"arguments": map[string]any{"target": mcpWatchTargetArg(target)},
	}
	if cursor != nil {
		params["cursor"] = *cursor
	}
	payload, err := json.Marshal(map[string]any{
		"jsonrpc": "2.0",
		"id":      "events-1",
		"method":  "events/stream",
		"params":  params,
	})
	if err != nil {
		cluster()
		t.Fatalf("encoding raw event stream request: %v", err)
	}
	requestText := fmt.Sprintf(
		"POST /mcp/train HTTP/1.1\r\nHost: %s\r\nContent-Type: application/json\r\n"+
			"Accept: application/json, text/event-stream\r\nMcp-Protocol-Version: 2026-07-28\r\n"+
			"Mcp-Method: events/stream\r\nMcp-Name: train.event\r\nContent-Length: %d\r\nConnection: close\r\n\r\n",
		address, len(payload))
	if _, err := io.WriteString(conn, requestText); err != nil {
		cluster()
		t.Fatalf("writing raw event stream request headers: %v", err)
	}
	if _, err := conn.Write(payload); err != nil {
		cluster()
		t.Fatalf("writing raw event stream request body: %v", err)
	}
	if err := conn.SetWriteDeadline(time.Time{}); err != nil {
		cluster()
		t.Fatalf("clearing raw event stream write deadline: %v", err)
	}
	if err := conn.SetReadDeadline(time.Now().Add(mcpWatchOperationTime)); err != nil {
		cluster()
		t.Fatalf("setting raw event stream read deadline: %v", err)
	}
	headerReader := bufio.NewReader(conn)
	request, err := http.NewRequest(http.MethodPost, "http://"+address+"/mcp/train", nil)
	if err != nil {
		cluster()
		t.Fatalf("building raw event stream request: %v", err)
	}
	response, err := http.ReadResponse(headerReader, request)
	if err != nil {
		cluster()
		t.Fatalf("reading raw event stream response headers: %v", err)
	}
	if response.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(response.Body)
		_ = response.Body.Close()
		cluster()
		t.Fatalf("raw event stream status = %d, body=%s", response.StatusCode, body)
	}
	if contentType := response.Header.Get("Content-Type"); !strings.HasPrefix(contentType, "text/event-stream") {
		_ = response.Body.Close()
		cluster()
		t.Fatalf("raw event stream Content-Type = %q, want text/event-stream", contentType)
	}
	if cacheControl := response.Header.Get("Cache-Control"); cacheControl != "no-cache, no-transform" {
		_ = response.Body.Close()
		cluster()
		t.Fatalf("raw event stream Cache-Control = %q, want no-cache, no-transform", cacheControl)
	}
	if buffering := response.Header.Get("X-Accel-Buffering"); buffering != "no" {
		_ = response.Body.Close()
		cluster()
		t.Fatalf("raw event stream X-Accel-Buffering = %q, want no", buffering)
	}
	bodyReader := bufio.NewReader(response.Body)
	frame, err := mcpWatchReadSSEFrame(bodyReader)
	if err != nil {
		_ = response.Body.Close()
		cluster()
		t.Fatalf("reading raw event stream active frame: %v", err)
	}
	if frame.Event != "" || frame.ID != "" {
		_ = response.Body.Close()
		cluster()
		t.Fatalf("raw active frame event/id = %q/%q, want empty", frame.Event, frame.ID)
	}
	var envelope struct {
		JSONRPC string `json:"jsonrpc"`
		Method  string `json:"method"`
		Params  struct {
			Cursor      string         `json:"cursor"`
			Truncated   bool           `json:"truncated"`
			HeartbeatMs int64          `json:"heartbeatMs"`
			Meta        map[string]any `json:"_meta"`
		} `json:"params"`
	}
	if err := json.Unmarshal([]byte(frame.Data), &envelope); err != nil {
		_ = response.Body.Close()
		cluster()
		t.Fatalf("decoding raw active frame %q: %v", frame.Data, err)
	}
	if envelope.JSONRPC != "2.0" || envelope.Method != "notifications/events/active" {
		_ = response.Body.Close()
		cluster()
		t.Fatalf("raw active frame = %+v, want jsonrpc 2.0 notifications/events/active", envelope)
	}
	subscriptionID, _ := envelope.Params.Meta["io.modelcontextprotocol/subscriptionId"].(string)
	if subscriptionID != "events-1" {
		_ = response.Body.Close()
		cluster()
		t.Fatalf("raw active subscription id = %q, want events-1", subscriptionID)
	}
	if envelope.Params.HeartbeatMs <= 0 {
		t.Errorf("raw active heartbeatMs = %d, want positive", envelope.Params.HeartbeatMs)
	}
	if err := conn.SetReadDeadline(time.Time{}); err != nil {
		_ = response.Body.Close()
		cluster()
		t.Fatalf("clearing raw event stream read deadline: %v", err)
	}
	return conn, response, bodyReader, mcpEventRawActive{
		SubscriptionID: subscriptionID,
		Cursor:         envelope.Params.Cursor,
		Truncated:      envelope.Params.Truncated,
		HeartbeatMs:    envelope.Params.HeartbeatMs,
	}
}

func mcpEventsRawStreamBody(t *testing.T, metaVersion string) []byte {
	t.Helper()
	body, err := json.Marshal(map[string]any{
		"jsonrpc": "2.0",
		"id":      "events-1",
		"method":  "events/stream",
		"params": map[string]any{
			"_meta": map[string]any{
				"io.modelcontextprotocol/protocolVersion": metaVersion,
				"io.modelcontextprotocol/clientCapabilities": map[string]any{
					"extensions": map[string]any{"io.modelcontextprotocol/events": map[string]any{}},
				},
				"io.modelcontextprotocol/clientInfo": map[string]any{
					"name":    "merge-train-testkit",
					"version": "0.1.0",
				},
			},
			"name":      mcpEventSubscriptionName,
			"arguments": map[string]any{"target": "main"},
		},
	})
	if err != nil {
		t.Fatalf("encoding raw events/stream request: %v", err)
	}
	return body
}

func mcpEventsRawPost(t *testing.T, h *testkit.Harness, headers map[string]string, body []byte) (int, http.Header, []byte) {
	t.Helper()
	return mcpEventsRawPostTimeout(t, h, headers, body, mcpWatchOperationTime)
}

func mcpEventsRawPostTimeout(t *testing.T, h *testkit.Harness, headers map[string]string, body []byte, timeout time.Duration) (int, http.Header, []byte) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, h.BaseURL()+"/mcp/train", bytes.NewReader(body))
	if err != nil {
		t.Fatalf("building raw MCP POST: %v", err)
	}
	for name, value := range headers {
		request.Header.Set(name, value)
	}
	response, err := mcpWatchHTTPClient.Do(request)
	if err != nil {
		t.Fatalf("raw MCP POST: %v", err)
	}
	defer func() { _ = response.Body.Close() }()
	data, err := io.ReadAll(response.Body)
	if err != nil {
		t.Fatalf("reading raw MCP POST response: %v", err)
	}
	return response.StatusCode, response.Header.Clone(), data
}

func mcpEventsMetricsText(t *testing.T, h *testkit.Harness) string {
	t.Helper()
	status, body := mcpWatchHTTP(t, h, http.MethodGet, "/api/v1/observe/metrics", nil)
	mcpWatchRequireSuccess(t, status, body, "observe.metrics")
	return string(body)
}

func mcpEventsOperationCounts(t *testing.T, metrics string) map[string]float64 {
	t.Helper()
	counts := make(map[string]float64)
	for _, line := range strings.Split(metrics, "\n") {
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		fields := strings.Fields(line)
		if len(fields) < 2 {
			continue
		}
		sample := fields[0]
		if !strings.HasPrefix(sample, "merge_train_operation_duration_seconds_count{") {
			continue
		}
		labelsText := strings.TrimSuffix(strings.TrimPrefix(sample, "merge_train_operation_duration_seconds_count{"), "}")
		labels := map[string]string{}
		for _, pair := range strings.Split(labelsText, ",") {
			key, rawValue, ok := strings.Cut(pair, "=")
			if !ok {
				continue
			}
			labels[key] = strings.Trim(rawValue, `"`)
		}
		count, err := strconv.ParseFloat(fields[1], 64)
		if err != nil {
			t.Fatalf("parsing metric %q value %q: %v", sample, fields[1], err)
		}
		counts[labels["operation"]+"\x00"+labels["status"]] = count
	}
	return counts
}

func mcpEventsOperationLabel(counts map[string]float64) map[string]struct{} {
	labels := make(map[string]struct{}, len(counts))
	for key := range counts {
		operation, _, _ := strings.Cut(key, "\x00")
		labels[operation] = struct{}{}
	}
	return labels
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

// TestHTTPWatchCloseCancelUnregistersWatchers checks client close, context cancellation and closing two watchers leave no watcher behind so WaitIdle completes.
func TestHTTPWatchCloseCancelUnregistersWatchers(t *testing.T) {
	h := testkit.NewHarness(t,
		testkit.WithTier(testkit.TierL2),
		testkit.WithTimeout(30*time.Second),
		testkit.WithConfigOverride("train.poll-interval", time.Hour),
	)
	h.Start()

	firstWatch := mcpWatchOpenRecordedWatch(t, h, "main")
	if firstWatch.ready.Target != "main" {
		t.Fatalf("first watch ready target = %q, want main", firstWatch.ready.Target)
	}
	firstWatch.close()
	h.WaitIdle()

	cancelCtx, cancel := context.WithCancel(context.Background())
	cancelWatch := mcpWatchOpenRecordedWatchWithContext(t, h, cancelCtx, "main", cancel)
	if cancelWatch.ready.Target != "main" {
		t.Fatalf("cancel watch ready target = %q, want main", cancelWatch.ready.Target)
	}
	cancelWatch.cancel()
	h.WaitIdle()
	cancelWatch.close()

	secondWatchOne := mcpWatchOpenRecordedWatch(t, h, "main")
	if secondWatchOne.ready.Target != "main" {
		t.Fatalf("two-watch first ready target = %q, want main", secondWatchOne.ready.Target)
	}
	secondWatchTwo := mcpWatchOpenRecordedWatch(t, h, "main")
	if secondWatchTwo.ready.Target != "main" {
		t.Fatalf("two-watch second ready target = %q, want main", secondWatchTwo.ready.Target)
	}
	secondWatchOne.close()
	secondWatchTwo.close()
	h.WaitIdle()
}

// TestMCPWatchMetricsExcludeWatch checks train.watch never appears in operation duration metrics.
func TestMCPWatchMetricsExcludeWatch(t *testing.T) {
	h := mcpWatchHarness(t)
	h.Start()
	watch := l3ptOpenWatch(t, h, "main")
	ready := l3ptReadReady(t, watch, "main")
	if ready.Target != "main" {
		t.Fatalf("metrics ready target = %q, want main", ready.Target)
	}
	watch.close()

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

// TestMCPEventStreamActiveAndEventCursor checks a subscription starts at its active baseline and delivers later events in train.events order.
func TestMCPEventStreamActiveAndEventCursor(t *testing.T) {
	h := mcpWatchHarness(t)
	h.Start()
	mcpWatchPause(t, h, "main", "before-subscription")
	status := mcpWatchStatus(t, h, "main")
	if status.Cursor <= 0 {
		t.Fatalf("baseline cursor = %d, want positive", status.Cursor)
	}
	baseline := status.Cursor

	session := mcpEventsConnect(t, h)
	stream := mcpEventsOpen(t, session, mcp.EventsStreamOptions{
		Name:      mcpEventSubscriptionName,
		Arguments: map[string]any{"target": "main"},
	})
	active := mcpEventsExpectActive(t, stream, strconv.FormatInt(baseline, 10), false)

	mcpWatchResume(t, h, "main", "after-ready-1")
	mcpWatchPause(t, h, "main", "after-ready-2")
	mcpWatchResume(t, h, "main", "after-ready-3")
	latest := mcpWatchStatus(t, h, "main").Cursor
	page := mcpWatchHTTPEvents(t, h, "main", baseline, latest, 100)
	if len(page.Events) != 3 || page.HasMore {
		t.Fatalf("events after active = %d (has_more=%v), want 3", len(page.Events), page.HasMore)
	}
	wantTypes := []string{"target_resumed", "target_paused", "target_resumed"}
	var delivered []testkit.Event
	for i, raw := range page.Events {
		frame := mcpEventsNextEvent(t, stream)
		event := mcpEventsRequireFrameMatchesRaw(t, frame, raw, active.SubscriptionID, fmt.Sprintf("live event %d", i))
		if event.Type != wantTypes[i] {
			t.Errorf("live event %d type = %q, want %q", i, event.Type, wantTypes[i])
		}
		if event.ID <= baseline {
			t.Errorf("live event %d id = %d, want after baseline %d", i, event.ID, baseline)
		}
		delivered = append(delivered, event)
	}
	if len(delivered) != len(wantTypes) {
		t.Fatalf("delivered events = %d, want %d", len(delivered), len(wantTypes))
	}
	if err := stream.Close(); err != nil {
		t.Fatalf("closing event stream: %v", err)
	}
}

// TestMCPEventStreamProtocolHeadersAndRefusals checks raw stream requests with missing headers or version mismatch get JSON-RPC errors and a consistent old protocol request gets HTTP 400 without opening a subscription.
func TestMCPEventStreamProtocolHeadersAndRefusals(t *testing.T) {
	h := mcpWatchHarness(t)
	h.Start()
	openedBefore := mcpEventLogCount(t, h, "INFO", mcpEventOpenedLog)
	baseHeaders := func() map[string]string {
		return map[string]string{
			"Content-Type":         "application/json",
			"Accept":               "application/json, text/event-stream",
			"Mcp-Protocol-Version": "2026-07-28",
			"Mcp-Method":           "events/stream",
			"Mcp-Name":             "train.event",
		}
	}
	modernBody := mcpEventsRawStreamBody(t, "2026-07-28")
	oldBody := mcpEventsRawStreamBody(t, "2025-11-25")
	missingName := baseHeaders()
	delete(missingName, "Mcp-Name")
	missingMethod := baseHeaders()
	delete(missingMethod, "Mcp-Method")
	mismatchHeaders := baseHeaders()
	mismatchHeaders["Mcp-Protocol-Version"] = "2026-07-28"
	oldHeaders := baseHeaders()
	oldHeaders["Mcp-Protocol-Version"] = "2025-11-25"
	cases := []struct {
		name       string
		headers    map[string]string
		body       []byte
		wantStatus int
		wantCode   int64
	}{
		{name: "missing Mcp-Name", headers: missingName, body: modernBody, wantStatus: http.StatusBadRequest, wantCode: -32020},
		{name: "missing Mcp-Method", headers: missingMethod, body: modernBody, wantStatus: http.StatusBadRequest, wantCode: -32020},
		{name: "header and meta version mismatch", headers: mismatchHeaders, body: oldBody, wantStatus: http.StatusBadRequest, wantCode: -32020},
		{name: "old protocol header with modern meta mismatch", headers: oldHeaders, body: modernBody, wantStatus: http.StatusBadRequest, wantCode: -32020},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			status, headers, body := mcpEventsRawPost(t, h, testCase.headers, testCase.body)
			if strings.HasPrefix(headers.Get("Content-Type"), "text/event-stream") {
				t.Errorf("Content-Type = %q, want JSON error", headers.Get("Content-Type"))
			}
			if bytes.Contains(body, []byte("data:")) {
				t.Errorf("response carries SSE bytes: %s", body)
			}
			if status != testCase.wantStatus {
				t.Errorf("status = %d, want %d, body=%s", status, testCase.wantStatus, body)
			}
			var envelope struct {
				JSONRPC string `json:"jsonrpc"`
				Error   *struct {
					Code    int64  `json:"code"`
					Message string `json:"message"`
				} `json:"error"`
			}
			if err := json.Unmarshal(body, &envelope); err != nil {
				t.Fatalf("decoding refusal %s: %v", body, err)
			}
			if envelope.JSONRPC != "2.0" || envelope.Error == nil {
				t.Fatalf("response = %s, want a JSON-RPC error", body)
			}
			if envelope.Error.Code != testCase.wantCode {
				t.Errorf("JSON-RPC error code = %d, want %d (message %q)", envelope.Error.Code, testCase.wantCode, envelope.Error.Message)
			}
			if strings.TrimSpace(envelope.Error.Message) == "" {
				t.Error("JSON-RPC error message is empty")
			}
		})
	}
	t.Run("consistent old protocol", func(t *testing.T) {
		status, headers, body := mcpEventsRawPostTimeout(t, h, oldHeaders, oldBody, mcpEventWriteFailureBound)
		if status != http.StatusBadRequest {
			t.Fatalf("status = %d, want %d, body=%s", status, http.StatusBadRequest, body)
		}
		if contentType := headers.Get("Content-Type"); strings.HasPrefix(contentType, "text/event-stream") {
			t.Fatalf("Content-Type = %q, want not text/event-stream", contentType)
		}
		if bytes.Contains(body, []byte("data:")) {
			t.Fatalf("response carries SSE bytes: %s", body)
		}
		if got := mcpEventLogCount(t, h, "INFO", mcpEventOpenedLog); got != openedBefore {
			t.Fatalf("subscription opened log count = %d, want %d after old protocol refusal", got, openedBefore)
		}
	})
}

// TestMCPEventStreamRegistrationAtomic checks concurrent submit or pause with subscription opening never misses or duplicates an event.
func TestMCPEventStreamRegistrationAtomic(t *testing.T) {
	h := mcpWatchHarness(t)
	h.Start()
	base, ok := h.Repo().RemoteHead("main")
	if !ok {
		t.Fatal("remote main branch is missing")
	}
	worktree := h.Repo().Worktree("mcp-events-atomic-submit")
	atomicBranch := "train/main/events-atomic-submit"
	atomicHead := mcpEventsNewBranch(t, worktree, atomicBranch, "events-atomic/submit.txt", "submit\n")
	session := mcpEventsConnect(t, h)

	type openResult struct {
		stream *mcp.EventStream
		err    error
	}
	type httpResult struct {
		status int
		body   []byte
		err    error
	}
	start := make(chan struct{})
	openCh := make(chan openResult, 1)
	submitCh := make(chan httpResult, 1)
	submitCtx, submitCancel := context.WithTimeout(context.Background(), mcpWatchOperationTime)
	defer submitCancel()
	go func() {
		<-start
		stream, err := session.OpenEvents(submitCtx, mcp.EventsStreamOptions{
			Name:      mcpEventSubscriptionName,
			Arguments: map[string]any{"target": "main"},
		})
		openCh <- openResult{stream: stream, err: err}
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
		submitCh <- httpResult{status: status, body: body, err: err}
	}()
	close(start)
	openRes := <-openCh
	if openRes.err != nil {
		t.Fatalf("starting atomic submit subscription: %v", openRes.err)
	}
	submitHTTP := <-submitCh
	if submitHTTP.err != nil {
		t.Fatalf("atomic submit race: %v", submitHTTP.err)
	}
	mcpWatchRequireSuccess(t, submitHTTP.status, submitHTTP.body, "atomic submit race")
	var submitResult mcpEventSubmitResponse
	if err := json.Unmarshal(submitHTTP.body, &submitResult); err != nil {
		t.Fatalf("decoding atomic submit response %s: %v", submitHTTP.body, err)
	}
	stream := openRes.stream
	if stream == nil {
		t.Fatal("atomic submit subscription returned no stream")
	}
	active := mcpEventsReadActive(t, stream)
	if active.Active.Truncated {
		t.Fatalf("active truncated = true, want false")
	}
	baseline, err := strconv.ParseInt(active.Active.Cursor, 10, 64)
	if err != nil {
		t.Fatalf("parsing active cursor %q: %v", active.Active.Cursor, err)
	}
	if baseline != 0 && baseline != submitResult.Cursor {
		t.Fatalf("active baseline = %d, want 0 or submit cursor %d", baseline, submitResult.Cursor)
	}
	mcpWatchPause(t, h, "main", "atomic-submit-sentinel")
	sentinel := mcpWatchStatus(t, h, "main").Cursor
	fullPage := mcpWatchHTTPEvents(t, h, "main", 0, sentinel, 100)
	mcpEventsRequireTypeSequence(t, mcpEventsRawEventTypes(t, fullPage.Events),
		[]string{"segment_accepted", "target_paused"}, "atomic submit train.events")
	if got := mcpEventsCountRawType(t, fullPage.Events, "segment_accepted"); got != 1 {
		t.Fatalf("atomic submit train.events segment_accepted count = %d, want 1", got)
	}
	mcpEventsRequireEventAtCursor(t, fullPage.Events, submitResult.Cursor, "segment_accepted", submitResult.SegmentID, "atomic submit")
	if baseline != 0 {
		mcpEventsFindRaw(t, fullPage.Events, fmt.Sprintf("baseline event %d", baseline), func(event testkit.Event) bool {
			return event.ID == baseline
		})
	}
	page := mcpWatchHTTPEvents(t, h, "main", baseline, sentinel, 100)
	frames := mcpEventsReadUntilEventID(t, stream, strconv.FormatInt(sentinel, 10), active.SubscriptionID)
	if len(frames) != len(page.Events) {
		t.Fatalf("delivered %d events, want %d after baseline %d", len(frames), len(page.Events), baseline)
	}
	wantDeliveredAccepted := 0
	if submitResult.Cursor > baseline {
		wantDeliveredAccepted = 1
	}
	if got := mcpEventsCountRawType(t, page.Events, "segment_accepted"); got != wantDeliveredAccepted {
		t.Errorf("atomic submit page segment_accepted count = %d, want %d after baseline %d", got, wantDeliveredAccepted, baseline)
	}
	if got := mcpEventsCountFrameType(t, frames, "segment_accepted"); got != wantDeliveredAccepted {
		t.Errorf("atomic submit delivered segment_accepted count = %d, want %d after baseline %d", got, wantDeliveredAccepted, baseline)
	}
	acceptedDelivered := false
	for i, raw := range page.Events {
		event := mcpEventsRequireFrameMatchesRaw(t, frames[i], raw, active.SubscriptionID, fmt.Sprintf("atomic submit event %d", i))
		if event.ID <= baseline {
			t.Errorf("atomic submit event %d id = %d, want after baseline %d", i, event.ID, baseline)
		}
		if event.ID == submitResult.Cursor {
			acceptedDelivered = true
			if event.Type != "segment_accepted" || event.SegmentID == nil || *event.SegmentID != submitResult.SegmentID {
				t.Errorf("atomic submit accepted event = %+v, want segment_accepted for segment %d", event, submitResult.SegmentID)
			}
		}
	}
	if submitResult.Cursor <= baseline {
		if acceptedDelivered {
			t.Errorf("accepted event %d was in baseline %d and also delivered", submitResult.Cursor, baseline)
		}
	} else if !acceptedDelivered {
		t.Errorf("accepted event %d is after baseline %d but was not delivered", submitResult.Cursor, baseline)
	}
	if err := stream.Close(); err != nil {
		t.Fatalf("closing atomic submit stream: %v", err)
	}
	submitCancel()
	mcpWatchResume(t, h, "main", "atomic-submit-resume")

	const rounds = 4
	for round := 0; round < rounds; round++ {
		reason := fmt.Sprintf("atomic-%d", round)
		start := make(chan struct{})
		openCh := make(chan openResult, 1)
		pauseCh := make(chan httpResult, 1)
		ctx, cancel := context.WithTimeout(context.Background(), mcpWatchOperationTime)
		go func() {
			<-start
			openStream, openErr := session.OpenEvents(ctx, mcp.EventsStreamOptions{
				Name:      mcpEventSubscriptionName,
				Arguments: map[string]any{"target": "main"},
			})
			openCh <- openResult{stream: openStream, err: openErr}
		}()
		go func() {
			<-start
			status, body, err := mcpWatchDoHTTP(h, http.MethodPost, "/api/v1/trains/main/pause", map[string]any{
				"reason":       reason,
				"requested_by": mcpWatchRequestedBy,
			})
			pauseCh <- httpResult{status: status, body: body, err: err}
		}()
		close(start)
		openRes := <-openCh
		if openRes.err != nil {
			cancel()
			t.Fatalf("round %d starting pause subscription: %v", round, openRes.err)
		}
		pauseHTTP := <-pauseCh
		if pauseHTTP.err != nil {
			_ = openRes.stream.Close()
			cancel()
			t.Fatalf("round %d pause request: %v", round, pauseHTTP.err)
		}
		mcpWatchRequireSuccess(t, pauseHTTP.status, pauseHTTP.body, fmt.Sprintf("round %d pause", round))
		stream := openRes.stream
		if stream == nil {
			cancel()
			t.Fatalf("round %d subscription returned no stream", round)
		}
		active := mcpEventsReadActive(t, stream)
		if active.Active.Truncated {
			_ = stream.Close()
			cancel()
			t.Fatalf("round %d active truncated = true, want false", round)
		}
		baseline, err := strconv.ParseInt(active.Active.Cursor, 10, 64)
		if err != nil {
			_ = stream.Close()
			cancel()
			t.Fatalf("round %d parsing active cursor %q: %v", round, active.Active.Cursor, err)
		}
		pauseID := mcpWatchStatus(t, h, "main").Cursor
		mcpWatchResume(t, h, "main", "atomic-resume-"+strconv.Itoa(round))
		resumeID := mcpWatchStatus(t, h, "main").Cursor
		if resumeID <= pauseID {
			_ = stream.Close()
			cancel()
			t.Fatalf("round %d resume cursor %d is not after pause cursor %d", round, resumeID, pauseID)
		}
		fullPage := mcpWatchHTTPEvents(t, h, "main", 0, resumeID, 100)
		if baseline != 0 {
			mcpEventsFindRaw(t, fullPage.Events, fmt.Sprintf("round %d baseline event %d", round, baseline), func(event testkit.Event) bool {
				return event.ID == baseline
			})
		}
		page := mcpWatchHTTPEvents(t, h, "main", baseline, resumeID, 100)
		frames := mcpEventsReadUntilEventID(t, stream, strconv.FormatInt(resumeID, 10), active.SubscriptionID)
		if len(frames) != len(page.Events) {
			_ = stream.Close()
			cancel()
			t.Fatalf("round %d delivered %d events, want %d after baseline %d", round, len(frames), len(page.Events), baseline)
		}
		pauseDelivered := false
		for i, raw := range page.Events {
			event := mcpEventsRequireFrameMatchesRaw(t, frames[i], raw, active.SubscriptionID, fmt.Sprintf("round %d event %d", round, i))
			if event.ID <= baseline {
				t.Errorf("round %d event %d id = %d, want after baseline %d", round, i, event.ID, baseline)
			}
			if event.ID == pauseID {
				pauseDelivered = true
			}
		}
		if pauseID <= baseline {
			if pauseDelivered {
				t.Errorf("round %d pause event %d was in baseline %d and also delivered", round, pauseID, baseline)
			}
			if baseline != pauseID {
				t.Errorf("round %d active baseline = %d, want pause event %d", round, baseline, pauseID)
			}
		} else if !pauseDelivered {
			t.Errorf("round %d pause event %d is after baseline %d but was not delivered", round, pauseID, baseline)
		}
		if err := stream.Close(); err != nil {
			cancel()
			t.Fatalf("round %d closing stream: %v", round, err)
		}
		cancel()
	}
}

// TestMCPEventStreamConcurrentSubmitArrivesOnce checks four concurrent submissions deliver one accepted event in train.events order.
func TestMCPEventStreamConcurrentSubmitArrivesOnce(t *testing.T) {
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
		worktree := h.Repo().Worktree(fmt.Sprintf("mcp-events-race-%d", i))
		branch := fmt.Sprintf("train/main/events-race-%d", i)
		head := mcpEventsNewBranch(t, worktree, branch, fmt.Sprintf("events-race/%d.txt", i), fmt.Sprintf("race %d\n", i))
		branches[i] = branchSpec{branch: branch, head: head}
	}
	session := mcpEventsConnect(t, h)
	stream := mcpEventsOpen(t, session, mcp.EventsStreamOptions{
		Name:      mcpEventSubscriptionName,
		Arguments: map[string]any{"target": "main"},
	})
	active := mcpEventsExpectActive(t, stream, "0", false)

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

	var winner mcpEventSubmitResponse
	var winnerBranch, winnerHead string
	winners, losers := 0, 0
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

	duplicate := mcpEventsSubmit(t, h, "main", winnerBranch, winnerHead, base, winnerBranch)
	if duplicate.SegmentID != winner.SegmentID || duplicate.State != winner.State {
		t.Fatalf("idempotent duplicate submit = %+v, want segment %d state %q", duplicate, winner.SegmentID, winner.State)
	}

	mcpWatchPause(t, h, "main", "after-concurrent-submits")
	sentinel := mcpWatchStatus(t, h, "main").Cursor
	page := mcpWatchHTTPEvents(t, h, "main", 0, sentinel, 100)
	mcpEventsRequireTypeSequence(t, mcpEventsRawEventTypes(t, page.Events),
		[]string{"segment_accepted", "target_paused"}, "concurrent submit train.events")
	if got := mcpEventsCountRawType(t, page.Events, "segment_accepted"); got != 1 {
		t.Fatalf("concurrent submit train.events segment_accepted count = %d, want 1", got)
	}
	mcpEventsRequireEventAtCursor(t, page.Events, winner.Cursor, "segment_accepted", winner.SegmentID, "concurrent submit winner")
	acceptedEvent, _ := mcpEventsFindRaw(t, page.Events, "winning segment_accepted", func(event testkit.Event) bool {
		return event.Type == "segment_accepted" && event.SegmentID != nil && *event.SegmentID == winner.SegmentID
	})
	pauseEvent, _ := mcpEventsFindRaw(t, page.Events, "target_paused", func(event testkit.Event) bool {
		return event.Type == "target_paused"
	})
	if acceptedEvent.ID <= 0 || pauseEvent.ID != sentinel {
		t.Fatalf("known events accepted=%d pause=%d, want positive and target_paused id %d", acceptedEvent.ID, pauseEvent.ID, sentinel)
	}
	frames := mcpEventsReadUntilEventID(t, stream, strconv.FormatInt(sentinel, 10), active.SubscriptionID)
	if len(frames) != len(page.Events) {
		t.Fatalf("delivered %d events, want %d", len(frames), len(page.Events))
	}
	mcpEventsRequireTypeSequence(t, mcpEventsFrameTypes(t, frames),
		[]string{"segment_accepted", "target_paused"}, "concurrent submit subscription")
	if got := mcpEventsCountFrameType(t, frames, "segment_accepted"); got != 1 {
		t.Errorf("concurrent submit delivered segment_accepted count = %d, want 1", got)
	}
	var acceptedFrames int
	var previousID int64
	for i, raw := range page.Events {
		event := mcpEventsRequireFrameMatchesRaw(t, frames[i], raw, active.SubscriptionID, fmt.Sprintf("concurrent submit event %d", i))
		if i > 0 && event.ID <= previousID {
			t.Errorf("event %d id = %d is not after previous %d", i, event.ID, previousID)
		}
		previousID = event.ID
		if event.ID == acceptedEvent.ID {
			acceptedFrames++
			if event.SegmentID == nil || *event.SegmentID != winner.SegmentID {
				t.Errorf("accepted event segment id = %v, want %d", event.SegmentID, winner.SegmentID)
			}
			if got, _ := event.Fields["head"].(string); got != winnerHead {
				t.Errorf("accepted event head = %q, want %q", got, winnerHead)
			}
			if got, _ := event.Fields["branch"].(string); got != winnerBranch {
				t.Errorf("accepted event branch = %q, want %q", got, winnerBranch)
			}
		}
	}
	if acceptedFrames != 1 {
		t.Errorf("accepted event delivered %d times, want once", acceptedFrames)
	}
	if pauseEvent.ID <= acceptedEvent.ID {
		t.Errorf("target_paused id %d is not after accepted event id %d", pauseEvent.ID, acceptedEvent.ID)
	}
	var segments int
	if err := h.ReadOnlyDB().QueryRow("SELECT COUNT(*) FROM segments WHERE target = ? AND ended IS NULL", "main").Scan(&segments); err != nil {
		t.Fatalf("counting open main segments: %v", err)
	}
	if segments != 1 {
		t.Fatalf("open main segments = %d, want 1", segments)
	}
	if err := stream.Close(); err != nil {
		t.Fatalf("closing concurrent submit stream: %v", err)
	}
}

// TestMCPEventStreamAutoRegisterDeletionAndIsolation checks Guard registration, subscriber isolation and deletion termination of subscriptions.
func TestMCPEventStreamAutoRegisterDeletionAndIsolation(t *testing.T) {
	h := mcpWatchHarness(t, testkit.WithConfigOverride("train.allowed-targets", []string{"main", "integ/*"}))
	h.Start()
	worktree := h.Repo().Worktree("mcp-events-integ-setup")
	integHead := mcpEventsNewBranch(t, worktree, "integ/release-1", "integ.txt", "release\n")
	if _, _, _, _, found := mcpEventsTargetRow(t, h, "integ/release-1"); found {
		t.Fatal("integ/release-1 target already registered before subscription")
	}

	session := mcpEventsConnect(t, h)
	integStream := mcpEventsOpen(t, session, mcp.EventsStreamOptions{
		Name:      mcpEventSubscriptionName,
		Arguments: map[string]any{"target": "integ~release-1"},
	})
	integActive := mcpEventsExpectActive(t, integStream, "0", false)
	targetHead, nextBase, lastLanded, valid, found := mcpEventsTargetRow(t, h, "integ/release-1")
	if !found {
		t.Fatal("integ/release-1 target was not registered before active")
	}
	if !valid {
		t.Error("integ/release-1 target invalid_at is set, want null")
	}
	if targetHead != integHead || nextBase != integHead || lastLanded != integHead {
		t.Errorf("integ/release-1 target = head %q next %q landed %q, want all %q", targetHead, nextBase, lastLanded, integHead)
	}
	integHeadRequests := 0
	integHeadPath := "/repos/example/project/git/ref/heads/integ/release-1"
	for _, request := range h.GitHub().Requests() {
		if request.Method == http.MethodGet && request.Path == integHeadPath {
			integHeadRequests++
		}
	}
	if integHeadRequests == 0 {
		t.Fatalf("fake GitHub saw no branch head request for %s", integHeadPath)
	}

	mainStreamOne := mcpEventsOpen(t, session, mcp.EventsStreamOptions{
		Name:      mcpEventSubscriptionName,
		Arguments: map[string]any{"target": "main"},
	})
	mainActiveOne := mcpEventsExpectActive(t, mainStreamOne, "0", false)
	mainStreamTwo := mcpEventsOpen(t, session, mcp.EventsStreamOptions{
		Name:      mcpEventSubscriptionName,
		Arguments: map[string]any{"target": "main"},
	})
	mainActiveTwo := mcpEventsExpectActive(t, mainStreamTwo, "0", false)
	if mainActiveOne.SubscriptionID == mainActiveTwo.SubscriptionID {
		t.Fatalf("two subscriptions share subscription id %q", mainActiveOne.SubscriptionID)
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
	mainTail := strconv.FormatInt(mainCursor, 10)
	integTail := strconv.FormatInt(integCursor, 10)
	mainOneFrames := mcpEventsReadUntilEventID(t, mainStreamOne, mainTail, mainActiveOne.SubscriptionID)
	mainTwoFrames := mcpEventsReadUntilEventID(t, mainStreamTwo, mainTail, mainActiveTwo.SubscriptionID)
	integFrames := mcpEventsReadUntilEventID(t, integStream, integTail, integActive.SubscriptionID)

	mainPage := mcpWatchHTTPEvents(t, h, "main", 0, mainCursor, 100)
	integPage := mcpWatchHTTPEvents(t, h, "integ/release-1", 0, integCursor, 100)
	assertFramesMatchPage := func(label string, frames []mcp.EventFrame, rawEvents []json.RawMessage, subscriptionID, wantTarget string, wantTypes []string) {
		t.Helper()
		if len(frames) != len(rawEvents) {
			t.Fatalf("%s delivered %d events, want %d", label, len(frames), len(rawEvents))
		}
		for i, raw := range rawEvents {
			event := mcpEventsRequireFrameMatchesRaw(t, frames[i], raw, subscriptionID, fmt.Sprintf("%s event %d", label, i))
			if event.Target != wantTarget {
				t.Errorf("%s event %d target = %q, want %q", label, i, event.Target, wantTarget)
			}
			if len(wantTypes) > 0 && event.Type != wantTypes[i] {
				t.Errorf("%s event %d type = %q, want %q", label, i, event.Type, wantTypes[i])
			}
		}
	}
	assertFramesMatchPage("main subscriber one", mainOneFrames, mainPage.Events, mainActiveOne.SubscriptionID, "main", []string{"target_paused", "target_resumed"})
	assertFramesMatchPage("main subscriber two", mainTwoFrames, mainPage.Events, mainActiveTwo.SubscriptionID, "main", []string{"target_paused", "target_resumed"})
	assertFramesMatchPage("integ subscriber", integFrames, integPage.Events, integActive.SubscriptionID, "integ/release-1", []string{"target_paused", "target_resumed"})

	if err := mainStreamOne.Close(); err != nil {
		t.Fatalf("closing first main subscription: %v", err)
	}
	if _, err := mcpEventsNextResult(t, mainStreamOne); !errors.Is(err, mcp.ErrEventStreamClosed) {
		t.Fatalf("Next after closing first main subscription = %v, want ErrEventStreamClosed", err)
	}
	mcpWatchPause(t, h, "main", "main-after-close")
	mainCursor = mcpWatchStatus(t, h, "main").Cursor
	mainAfterClose := mcpEventsReadUntilEventID(t, mainStreamTwo, strconv.FormatInt(mainCursor, 10), mainActiveTwo.SubscriptionID)
	mainAfterClosePage := mcpWatchHTTPEvents(t, h, "main", mainCursor-1, mainCursor, 100)
	if len(mainAfterClose) != 1 || len(mainAfterClosePage.Events) != 1 {
		t.Fatalf("remaining main subscriber events = %d, train.events = %d, want 1", len(mainAfterClose), len(mainAfterClosePage.Events))
	}
	afterCloseEvent := mcpEventsRequireFrameMatchesRaw(t, mainAfterClose[0], mainAfterClosePage.Events[0], mainActiveTwo.SubscriptionID, "main after close")
	if afterCloseEvent.Type != "target_paused" || afterCloseEvent.Target != "main" {
		t.Fatalf("remaining main subscriber after close = %+v, want target_paused on main", afterCloseEvent)
	}

	h.Repo().DeleteBranch("integ/release-1")
	syncStatus, syncBody, err := mcpWatchDoHTTP(h, http.MethodPost, "/api/v1/trains/integ~release-1/sync", nil)
	if err != nil {
		t.Fatalf("sync after deleting integ branch: %v", err)
	}
	if syncStatus != http.StatusNotFound {
		t.Fatalf("sync after deleting integ branch status = %d, body=%s, want 404", syncStatus, syncBody)
	}
	missingFrame := mcpEventsNextEvent(t, integStream)
	if missingFrame.SubscriptionID != integActive.SubscriptionID {
		t.Errorf("target_missing subscription id = %q, want %q", missingFrame.SubscriptionID, integActive.SubscriptionID)
	}
	var missingPayload map[string]any
	if err := json.Unmarshal(missingFrame.Event.Data, &missingPayload); err != nil {
		t.Fatalf("decoding target_missing payload %s: %v", missingFrame.Event.Data, err)
	}
	if missingPayload["type"] != "target_missing" {
		t.Errorf("target_missing event type = %v, want target_missing", missingPayload["type"])
	}
	if missingPayload["last_head"] != integHead {
		t.Errorf("target_missing last_head = %v, want %q", missingPayload["last_head"], integHead)
	}
	terminatedFrame := mcpEventsNextNonHeartbeat(t, integStream)
	if terminatedFrame.Kind != mcp.EventFrameTerminated || terminatedFrame.Error == nil {
		t.Fatalf("frame after target_missing = %+v, want terminated frame", terminatedFrame)
	}
	if terminatedFrame.SubscriptionID != integActive.SubscriptionID {
		t.Errorf("terminated subscription id = %q, want %q", terminatedFrame.SubscriptionID, integActive.SubscriptionID)
	}
	if terminatedFrame.Error.Code != -32023 {
		t.Errorf("terminated error code = %d, want -32023", terminatedFrame.Error.Code)
	}
	resultFrame := mcpEventsNextNonHeartbeat(t, integStream)
	if resultFrame.Kind != mcp.EventFrameResult || resultFrame.Result == nil {
		t.Fatalf("frame after terminated = %+v, want final result", resultFrame)
	}
	if resultFrame.Result.ResultType != "complete" {
		t.Errorf("final result type = %q, want complete", resultFrame.Result.ResultType)
	}
	if _, err := mcpEventsNextResult(t, integStream); !errors.Is(err, io.EOF) {
		t.Fatalf("Next after final result = %v, want io.EOF", err)
	}
	var retained int
	var invalidated int
	if err := h.ReadOnlyDB().QueryRow(
		"SELECT COUNT(*), MAX(CASE WHEN invalid_at IS NOT NULL THEN 1 ELSE 0 END) FROM targets WHERE target = ?",
		"integ/release-1").Scan(&retained, &invalidated); err != nil {
		t.Fatalf("reading invalidated integ target: %v", err)
	}
	if retained != 1 || invalidated != 1 {
		t.Fatalf("invalidated integ target retained=%d invalidated=%d, want 1 and 1", retained, invalidated)
	}
	refusalCtx, refusalCancel := context.WithTimeout(context.Background(), mcpWatchOperationTime)
	defer refusalCancel()
	refusedStream, refusalErr := session.OpenEvents(refusalCtx, mcp.EventsStreamOptions{
		Name:      mcpEventSubscriptionName,
		Arguments: map[string]any{"target": "integ~release-1"},
	})
	if refusedStream != nil {
		t.Errorf("OpenEvents on deleted target returned stream %#v, want refusal", refusedStream)
		_ = refusedStream.Close()
	}
	var refusal *mcp.EventsRefusalError
	if !errors.As(refusalErr, &refusal) {
		t.Fatalf("OpenEvents on deleted target error = %T %v, want *EventsRefusalError", refusalErr, refusalErr)
	}
	if refusal.HTTPStatus != http.StatusOK || refusal.JSONRPCError.Code != -32024 {
		t.Errorf("deleted target refusal = HTTP %d code %d, want HTTP 200 code -32024", refusal.HTTPStatus, refusal.JSONRPCError.Code)
	}

	mcpWatchResume(t, h, "main", "main-after-delete")
	mainCursor = mcpWatchStatus(t, h, "main").Cursor
	mainFour := mcpEventsReadUntilEventID(t, mainStreamTwo, strconv.FormatInt(mainCursor, 10), mainActiveTwo.SubscriptionID)
	mainFourPage := mcpWatchHTTPEvents(t, h, "main", mainCursor-1, mainCursor, 100)
	if len(mainFour) != 1 || len(mainFourPage.Events) != 1 {
		t.Fatalf("main after integ deletion events = %d, train.events = %d, want 1", len(mainFour), len(mainFourPage.Events))
	}
	finalEvent := mcpEventsRequireFrameMatchesRaw(t, mainFour[0], mainFourPage.Events[0], mainActiveTwo.SubscriptionID, "main after integ deletion")
	if finalEvent.Type != "target_resumed" || finalEvent.Target != "main" {
		t.Fatalf("main subscriber after integ deletion = %+v, want target_resumed on main", finalEvent)
	}
}

// TestMCPEventStreamSegmentFilter checks a segment_id subscription receives only that segment's events and advances past filtered events.
func TestMCPEventStreamSegmentFilter(t *testing.T) {
	h := mcpWatchHarness(t)
	h.Start()
	base, ok := h.Repo().RemoteHead("main")
	if !ok {
		t.Fatal("remote main branch is missing")
	}
	wt := h.Repo().Worktree("mcp-events-segment-filter")
	branchA := "train/main/events-filter-a"
	branchB := "train/main/events-filter-b"
	headA := wt.Commit(branchA, map[string]string{"events-filter/a.txt": "a\n"})
	wt.Push(branchA)
	submitA := l3ptSubmit(t, h, l3ptSubmitBody{
		Target:      "main",
		Branch:      branchA,
		Head:        headA,
		Base:        base,
		Tag:         "events-filter-a",
		RequestedBy: mcpWatchRequestedBy,
	})
	headB := wt.Commit(branchB, map[string]string{"events-filter/b.txt": "b\n"})
	wt.Push(branchB)
	submitB := l3ptSubmit(t, h, l3ptSubmitBody{
		Target:      "main",
		Branch:      branchB,
		Head:        headB,
		Base:        headA,
		Tag:         "events-filter-b",
		RequestedBy: mcpWatchRequestedBy,
	})
	cancelStatus, cancelBody := mcpWatchHTTP(t, h, http.MethodPost,
		fmt.Sprintf("/api/v1/trains/segments/%d/cancel", submitA.SegmentID),
		map[string]any{"reason": "filter-cancel", "requested_by": mcpWatchRequestedBy})
	mcpWatchRequireSuccess(t, cancelStatus, cancelBody, "cancel segment A")
	h.WaitIdle()

	raws := mcpEventsAllRaw(t, h, "main")
	a1, a1Raw := mcpEventsFindRaw(t, raws, "A1 segment_accepted", func(event testkit.Event) bool {
		return event.Type == "segment_accepted" && event.SegmentID != nil && *event.SegmentID == submitA.SegmentID
	})
	b1, b1Raw := mcpEventsFindRaw(t, raws, "B1 segment_accepted", func(event testkit.Event) bool {
		return event.Type == "segment_accepted" && event.SegmentID != nil && *event.SegmentID == submitB.SegmentID
	})
	a2, a2Raw := mcpEventsFindRaw(t, raws, "A2 segment_voided", func(event testkit.Event) bool {
		return event.Type == "segment_voided" && event.SegmentID != nil && *event.SegmentID == submitA.SegmentID
	})
	if !(a1.ID < b1.ID && b1.ID < a2.ID) {
		t.Fatalf("event ids = A1 %d, B1 %d, A2 %d, want A1 < B1 < A2", a1.ID, b1.ID, a2.ID)
	}
	rawByID := map[int64]json.RawMessage{a1.ID: a1Raw, b1.ID: b1Raw, a2.ID: a2Raw}
	for _, raw := range raws {
		event := mcpWatchDecodeRawEvent(t, raw)
		rawByID[event.ID] = raw
	}
	a1Text := strconv.FormatInt(a1.ID, 10)
	b1Text := strconv.FormatInt(b1.ID, 10)
	a2Text := strconv.FormatInt(a2.ID, 10)

	session := mcpEventsConnect(t, h)
	cursor := "0"
	stream := mcpEventsOpen(t, session, mcp.EventsStreamOptions{
		Name:      mcpEventSubscriptionName,
		Arguments: map[string]any{"target": "main", "segment_id": submitA.SegmentID},
		Cursor:    &cursor,
	})
	active := mcpEventsExpectActive(t, stream, "0", false)

	var receivedIDs []string
	var receivedFrames []mcp.EventFrame
	for {
		frame := mcpEventsNextEvent(t, stream)
		if frame.SubscriptionID != active.SubscriptionID {
			t.Errorf("segment-filtered subscription id = %q, want %q", frame.SubscriptionID, active.SubscriptionID)
		}
		var event testkit.Event
		if err := json.Unmarshal(frame.Event.Data, &event); err != nil {
			t.Fatalf("decoding segment-filtered event %s: %v", frame.Event.Data, err)
		}
		if event.SegmentID == nil || *event.SegmentID != submitA.SegmentID {
			t.Errorf("segment-filtered event segment_id = %v, want %d (payload %s)", event.SegmentID, submitA.SegmentID, frame.Event.Data)
		}
		if event.Type == "target_paused" || event.Type == "target_resumed" || event.Type == "target_missing" {
			t.Errorf("segment-filtered stream delivered target-level event %q", event.Type)
		}
		if raw, ok := rawByID[event.ID]; !ok {
			t.Errorf("segment-filtered event id %d is absent from train.events", event.ID)
		} else if got, want := mcpEventsCanonical(t, frame.Event.Data, "segment-filtered frame data"), mcpEventsCanonical(t, raw, "segment-filtered train.events event"); got != want {
			t.Errorf("segment-filtered event %d payload = %s, train.events = %s", event.ID, got, want)
		}
		receivedIDs = append(receivedIDs, frame.Event.EventID)
		receivedFrames = append(receivedFrames, frame)
		if frame.Event.EventID == a2Text {
			if frame.Event.Cursor != a2Text {
				t.Errorf("A2 event cursor = %q, want %q", frame.Event.Cursor, a2Text)
			}
			break
		}
		if len(receivedIDs) > 10 {
			t.Fatalf("segment-filtered stream did not reach A2 %s: %v", a2Text, receivedIDs)
		}
	}
	seen := make(map[string]int, len(receivedIDs))
	for _, id := range receivedIDs {
		seen[id]++
		if seen[id] != 1 {
			t.Errorf("segment-filtered stream delivered event %s %d times, want once", id, seen[id])
		}
	}
	if seen[a1Text] != 1 {
		t.Errorf("segment-filtered stream lacked A1 %s: %v", a1Text, receivedIDs)
	}
	if seen[a2Text] != 1 {
		t.Errorf("segment-filtered stream lacked A2 %s: %v", a2Text, receivedIDs)
	}
	if seen[b1Text] != 0 {
		t.Errorf("segment-filtered stream delivered B1 %s: %v", b1Text, receivedIDs)
	}
	for i, frame := range receivedFrames {
		id, err := strconv.ParseInt(frame.Event.EventID, 10, 64)
		if err != nil {
			t.Fatalf("parsing filtered event id %q: %v", frame.Event.EventID, err)
		}
		if id == b1.ID {
			t.Errorf("segment-filtered frame %d carried B1 id %d", i, id)
		}
	}
	if a2.ID <= b1.ID {
		t.Errorf("A2 id %d does not skip B1 id %d", a2.ID, b1.ID)
	}
	if err := stream.Close(); err != nil {
		t.Fatalf("closing segment-filtered stream: %v", err)
	}
}

// TestMCPEventStreamRestartKeepsCursor checks a cursor from before a restart replays the persisted missed event once and live events continue.
func TestMCPEventStreamRestartKeepsCursor(t *testing.T) {
	h := mcpWatchHarness(t)
	h.Start()
	sessionOne := mcpEventsConnect(t, h)
	streamOne := mcpEventsOpen(t, sessionOne, mcp.EventsStreamOptions{
		Name:      mcpEventSubscriptionName,
		Arguments: map[string]any{"target": "main"},
	})
	mcpEventsExpectActive(t, streamOne, "0", false)
	mcpWatchPause(t, h, "main", "before-restart-1")
	e1ID := mcpWatchStatus(t, h, "main").Cursor
	e1Frame := mcpEventsNextEvent(t, streamOne)
	e1Event, e1Raw := mcpEventsFindRawByID(t, mcpEventsAllRaw(t, h, "main"), e1ID)
	mcpEventsRequireFrameMatchesRaw(t, e1Frame, e1Raw, "", "pre-restart E1")
	if e1Event.Type != "target_paused" {
		t.Fatalf("pre-restart E1 type = %q, want target_paused", e1Event.Type)
	}
	e1Cursor := strconv.FormatInt(e1ID, 10)
	if e1Frame.Event.Cursor != e1Cursor {
		t.Fatalf("pre-restart E1 cursor = %q, want %q", e1Frame.Event.Cursor, e1Cursor)
	}
	if err := streamOne.Close(); err != nil {
		t.Fatalf("closing first stream before restart: %v", err)
	}
	if err := sessionOne.Close(); err != nil {
		t.Fatalf("closing first session before restart: %v", err)
	}

	mcpWatchResume(t, h, "main", "before-restart-2")
	e2ID := mcpWatchStatus(t, h, "main").Cursor
	if e2ID <= e1ID {
		t.Fatalf("E2 id = %d, want after E1 id %d", e2ID, e1ID)
	}
	var committedBefore int
	if err := h.ReadOnlyDB().QueryRow("SELECT COUNT(*) FROM events WHERE id = ? AND type = 'target_resumed'", e2ID).Scan(&committedBefore); err != nil {
		t.Fatalf("checking persisted E2 before restart: %v", err)
	}
	if committedBefore != 1 {
		t.Fatalf("target_resumed E2 %d rows in SQLite before restart = %d, want 1", e2ID, committedBefore)
	}

	h.Restart()
	var persisted int
	if err := h.ReadOnlyDB().QueryRow("SELECT COUNT(*) FROM events WHERE id = ? AND type = 'target_resumed'", e2ID).Scan(&persisted); err != nil {
		t.Fatalf("checking persisted E2 after restart: %v", err)
	}
	if persisted != 1 {
		t.Fatalf("target_resumed E2 %d rows in SQLite after restart = %d, want 1", e2ID, persisted)
	}

	sessionTwo := mcpEventsConnect(t, h)
	streamTwo := mcpEventsOpen(t, sessionTwo, mcp.EventsStreamOptions{
		Name:      mcpEventSubscriptionName,
		Arguments: map[string]any{"target": "main"},
		Cursor:    &e1Cursor,
	})
	active := mcpEventsExpectActive(t, streamTwo, e1Cursor, false)

	mcpWatchPause(t, h, "main", "after-restart-3")
	e3ID := mcpWatchStatus(t, h, "main").Cursor
	if e3ID <= e2ID {
		t.Fatalf("E3 id = %d, want after E2 id %d", e3ID, e2ID)
	}
	page := mcpWatchHTTPEvents(t, h, "main", e1ID, e3ID, 100)
	if len(page.Events) != 2 || page.HasMore {
		t.Fatalf("events after E1 through E3 = %d (has_more=%v), want 2", len(page.Events), page.HasMore)
	}
	e2Frame := mcpEventsNextEvent(t, streamTwo)
	e2Event := mcpEventsRequireFrameMatchesRaw(t, e2Frame, page.Events[0], active.SubscriptionID, "post-restart E2")
	if e2Event.ID != e2ID || e2Event.Type != "target_resumed" {
		t.Fatalf("post-restart first event = %+v, want target_resumed id %d", e2Event, e2ID)
	}
	if e2Frame.Event.EventID == e1Cursor {
		t.Fatalf("post-restart stream resent E1 %s", e1Cursor)
	}
	e3Frame := mcpEventsNextEvent(t, streamTwo)
	e3Event := mcpEventsRequireFrameMatchesRaw(t, e3Frame, page.Events[1], active.SubscriptionID, "post-restart E3")
	if e3Event.ID != e3ID || e3Event.Type != "target_paused" {
		t.Fatalf("post-restart second event = %+v, want target_paused id %d", e3Event, e3ID)
	}
}

// TestMCPEventStreamCloseCancel checks client close, context cancellation and session close end subscriptions cleanly without WARN or ERROR logs.
func TestMCPEventStreamCloseCancel(t *testing.T) {
	h := mcpWatchHarness(t)
	h.Start()
	session := mcpEventsConnect(t, h)
	logBaseline := len(mcpEventLogLines(t, h))
	openedBefore := mcpEventLogCount(t, h, "INFO", mcpEventOpenedLog)
	endedBefore := mcpEventLogCount(t, h, "INFO", mcpEventEndedLog)

	closeStart := strconv.FormatInt(mcpWatchStatus(t, h, "main").Cursor, 10)
	closeStream := mcpEventsOpen(t, session, mcp.EventsStreamOptions{
		Name:      mcpEventSubscriptionName,
		Arguments: map[string]any{"target": "main"},
		Cursor:    &closeStart,
	})
	closeActive := mcpEventsExpectActive(t, closeStream, closeStart, false)
	openedBefore++
	mcpEventWaitLogAtLeast(t, h, "INFO", mcpEventOpenedLog, openedBefore, testkit.HangTimeout)
	if err := closeStream.Close(); err != nil {
		t.Fatalf("closing subscription stream: %v", err)
	}
	if _, err := mcpEventsNextResult(t, closeStream); !errors.Is(err, mcp.ErrEventStreamClosed) {
		t.Fatalf("Next after closing subscription = %v, want ErrEventStreamClosed", err)
	}
	endedBefore++
	mcpEventWaitLogAtLeast(t, h, "INFO", mcpEventEndedLog, endedBefore, testkit.HangTimeout)

	cancelStart := strconv.FormatInt(mcpWatchStatus(t, h, "main").Cursor, 10)
	cancelCtx, cancel := context.WithCancel(context.Background())
	cancelStream, err := session.OpenEvents(cancelCtx, mcp.EventsStreamOptions{
		Name:      mcpEventSubscriptionName,
		Arguments: map[string]any{"target": "main"},
		Cursor:    &cancelStart,
	})
	if err != nil {
		cancel()
		t.Fatalf("opening cancellation subscription: %v", err)
	}
	cancelActive := mcpEventsReadActive(t, cancelStream)
	if cancelActive.Active.Cursor != cancelStart || cancelActive.Active.Truncated {
		t.Errorf("cancellation subscription active = %+v, want cursor %s not truncated", cancelActive.Active, cancelStart)
	}
	if cancelActive.SubscriptionID == closeActive.SubscriptionID {
		t.Errorf("cancellation subscription reused subscription id %q", cancelActive.SubscriptionID)
	}
	openedBefore++
	mcpEventWaitLogAtLeast(t, h, "INFO", mcpEventOpenedLog, openedBefore, testkit.HangTimeout)
	cancel()
	if frame, err := mcpEventsNextResult(t, cancelStream); err == nil {
		t.Fatalf("Next after canceling OpenEvents context returned frame %+v, want error", frame)
	} else {
		if !errors.Is(err, mcp.ErrEventStreamEnded) {
			t.Fatalf("Next after canceling OpenEvents context = %v, want wrapping ErrEventStreamEnded", err)
		}
		if errors.Is(err, io.EOF) {
			t.Fatalf("Next after canceling OpenEvents context = %v, want not io.EOF", err)
		}
	}
	_ = cancelStream.Close()
	endedBefore++
	mcpEventWaitLogAtLeast(t, h, "INFO", mcpEventEndedLog, endedBefore, testkit.HangTimeout)

	sessionTwo := mcpEventsConnect(t, h)
	sessionStart := strconv.FormatInt(mcpWatchStatus(t, h, "main").Cursor, 10)
	sessionStream := mcpEventsOpen(t, sessionTwo, mcp.EventsStreamOptions{
		Name:      mcpEventSubscriptionName,
		Arguments: map[string]any{"target": "main"},
		Cursor:    &sessionStart,
	})
	sessionActive := mcpEventsExpectActive(t, sessionStream, sessionStart, false)
	if sessionActive.SubscriptionID == cancelActive.SubscriptionID {
		t.Errorf("session-close subscription reused subscription id %q", sessionActive.SubscriptionID)
	}
	openedBefore++
	mcpEventWaitLogAtLeast(t, h, "INFO", mcpEventOpenedLog, openedBefore, testkit.HangTimeout)
	if err := sessionTwo.Close(); err != nil {
		t.Fatalf("closing MCP session with an open subscription: %v", err)
	}
	if _, err := mcpEventsNextResult(t, sessionStream); !errors.Is(err, mcp.ErrEventStreamClosed) {
		t.Fatalf("Next after closing session = %v, want ErrEventStreamClosed", err)
	}
	endedBefore++
	mcpEventWaitLogAtLeast(t, h, "INFO", mcpEventEndedLog, endedBefore, testkit.HangTimeout)
	h.WaitIdle()
	mcpEventRequireNoWarnOrError(t, h, logBaseline)

	freshStart := strconv.FormatInt(mcpWatchStatus(t, h, "main").Cursor, 10)
	freshStream := mcpEventsOpen(t, session, mcp.EventsStreamOptions{
		Name:      mcpEventSubscriptionName,
		Arguments: map[string]any{"target": "main"},
		Cursor:    &freshStart,
	})
	freshActive := mcpEventsExpectActive(t, freshStream, freshStart, false)
	mcpWatchPause(t, h, "main", "after-close-cancel-cases")
	cursor := mcpWatchStatus(t, h, "main").Cursor
	frame := mcpEventsNextEvent(t, freshStream)
	raws := mcpEventsAllRaw(t, h, "main")
	_, raw := mcpEventsFindRawByID(t, raws, cursor)
	event := mcpEventsRequireFrameMatchesRaw(t, frame, raw, freshActive.SubscriptionID, "event after canceled subscriptions")
	if event.Type != "target_paused" {
		t.Fatalf("event after canceled subscriptions = %+v, want target_paused", event)
	}
	if err := freshStream.Close(); err != nil {
		t.Fatalf("closing fresh subscription: %v", err)
	}
}

// TestMCPEventStreamWriteFailureUnregisters checks resetting a raw stream connection makes the server end and unregister the subscription quickly.
func TestMCPEventStreamWriteFailureUnregisters(t *testing.T) {
	h := mcpWatchHarness(t)
	h.Start()
	logBaseline := len(mcpEventLogLines(t, h))
	endedBefore := mcpEventLogCount(t, h, "INFO", mcpEventEndedLog)
	rawConn, rawResponse, _, rawActive := mcpEventsDialRawStream(t, h, "main", nil, 4096)
	if rawActive.Cursor != "0" || rawActive.Truncated {
		t.Fatalf("raw active = %+v, want cursor 0 not truncated", rawActive)
	}
	pid := mcpWatchRuntimePID(t, h)
	serverPort := rawConn.RemoteAddr().(*net.TCPAddr).Port
	clientPort := rawConn.LocalAddr().(*net.TCPAddr).Port
	inode, open := mcpWatchServerConnectionInode(t, pid, serverPort, clientPort)
	if !open {
		t.Fatalf("raw event stream connection %d -> %d was not open on the server before reset", serverPort, clientPort)
	}
	mcpWatchCloseReset(t, rawConn)
	_ = rawResponse.Body.Close()
	mcpWatchPause(t, h, "main", "after-raw-reset")
	mcpEventWaitLogAtLeast(t, h, "INFO", mcpEventEndedLog, endedBefore+1, mcpEventWriteFailureBound)
	mcpWatchRequireServerConnectionClosed(t, pid, inode, mcpEventWriteFailureBound)
	records := mcpEventLogRecords(t, h)
	foundReason := ""
	for i := len(records) - 1; i >= 0; i-- {
		if strings.EqualFold(records[i].Level, "INFO") && records[i].Msg == mcpEventEndedLog {
			foundReason = records[i].Reason
			break
		}
	}
	if foundReason != "write_failed" && foundReason != "disconnected" {
		t.Fatalf("ended subscription reason = %q, want write_failed or disconnected", foundReason)
	}
	h.WaitIdle()
	mcpEventRequireNoWarnOrError(t, h, logBaseline)

	session := mcpEventsConnect(t, h)
	freshStream := mcpEventsOpen(t, session, mcp.EventsStreamOptions{
		Name:      mcpEventSubscriptionName,
		Arguments: map[string]any{"target": "main"},
	})
	freshActive := mcpEventsReadActive(t, freshStream)
	pausedCursor := mcpWatchStatus(t, h, "main").Cursor
	if freshActive.Active.Cursor != strconv.FormatInt(pausedCursor, 10) || freshActive.Active.Truncated {
		t.Fatalf("fresh active = %+v, want cursor %d not truncated", freshActive.Active, pausedCursor)
	}
	mcpWatchResume(t, h, "main", "after-write-failure-resume")
	resumeCursor := mcpWatchStatus(t, h, "main").Cursor
	frame := mcpEventsNextEvent(t, freshStream)
	raws := mcpEventsAllRaw(t, h, "main")
	_, raw := mcpEventsFindRawByID(t, raws, resumeCursor)
	event := mcpEventsRequireFrameMatchesRaw(t, frame, raw, freshActive.SubscriptionID, "event after write failure")
	if event.Type != "target_resumed" {
		t.Fatalf("event after write failure = %+v, want target_resumed", event)
	}
	if err := freshStream.Close(); err != nil {
		t.Fatalf("closing fresh stream after write failure: %v", err)
	}
}

// TestMCPEventStreamStopDrainWithinFiveSeconds checks stopping the service drains a subscription to the final result well inside five seconds without terminated.
func TestMCPEventStreamStopDrainWithinFiveSeconds(t *testing.T) {
	h := mcpWatchHarness(t)
	h.Start()
	session := mcpEventsConnect(t, h)
	stream := mcpEventsOpen(t, session, mcp.EventsStreamOptions{
		Name:      mcpEventSubscriptionName,
		Arguments: map[string]any{"target": "main"},
	})
	active := mcpEventsExpectActive(t, stream, "0", false)
	mcpWatchPause(t, h, "main", "before-stop")
	cursor := mcpWatchStatus(t, h, "main").Cursor
	preStop := mcpEventsNextEvent(t, stream)
	raws := mcpEventsAllRaw(t, h, "main")
	_, raw := mcpEventsFindRawByID(t, raws, cursor)
	preStopEvent := mcpEventsRequireFrameMatchesRaw(t, preStop, raw, active.SubscriptionID, "event before stop")
	if preStopEvent.Type != "target_paused" {
		t.Fatalf("event before stop = %+v, want target_paused", preStopEvent)
	}

	started := time.Now()
	h.Stop()
	elapsed := time.Since(started)
	if elapsed >= 7*time.Second {
		t.Fatalf("Stop with an active subscription took %s, want less than 5s plus 2s margin", elapsed)
	}

	sawResult := false
readDrain:
	for {
		frame, err := mcpEventsNextResult(t, stream)
		if err != nil {
			if errors.Is(err, io.EOF) && sawResult {
				break
			}
			t.Fatalf("reading subscription during drain: %v", err)
		}
		switch frame.Kind {
		case mcp.EventFrameHeartbeat:
			continue
		case mcp.EventFrameTerminated:
			t.Fatalf("drain wrote a terminated frame: %+v", frame)
		case mcp.EventFrameResult:
			if frame.Result == nil || frame.Result.ResultType != "complete" {
				t.Fatalf("drain final result = %+v, want complete", frame)
			}
			if frame.SubscriptionID != active.SubscriptionID {
				t.Errorf("drain final result subscription id = %q, want %q", frame.SubscriptionID, active.SubscriptionID)
			}
			sawResult = true
			break readDrain
		default:
			t.Fatalf("unexpected frame during drain: %+v", frame)
		}
	}
	if !sawResult {
		t.Fatal("drain did not write a final result")
	}
	if err := stream.Close(); err != nil {
		t.Fatalf("closing drained stream: %v", err)
	}
}

// TestMCPEventStreamMetricsExcludeSubscription checks a subscription's Guard replay adds one train.status sample while subscription traffic adds no operation samples.
func TestMCPEventStreamMetricsExcludeSubscription(t *testing.T) {
	h := mcpWatchHarness(t)
	h.Start()
	mcpWatchPause(t, h, "main", "metrics-event-1")
	mcpWatchResume(t, h, "main", "metrics-event-2")
	latest := mcpWatchStatus(t, h, "main").Cursor
	raws := mcpEventsAllRaw(t, h, "main")
	if len(raws) != 2 {
		t.Fatalf("pre-subscription events = %d, want 2", len(raws))
	}

	baselineText := mcpEventsMetricsText(t, h)
	baselineCounts := mcpEventsOperationCounts(t, baselineText)
	endedBefore := mcpEventLogCount(t, h, "INFO", mcpEventEndedLog)

	session := mcpEventsConnect(t, h)
	cursor := "0"
	stream := mcpEventsOpen(t, session, mcp.EventsStreamOptions{
		Name:      mcpEventSubscriptionName,
		Arguments: map[string]any{"target": "main"},
		Cursor:    &cursor,
	})
	active := mcpEventsExpectActive(t, stream, "0", false)
	frames := mcpEventsReadUntilEventID(t, stream, strconv.FormatInt(latest, 10), active.SubscriptionID)
	if len(frames) != len(raws) {
		t.Fatalf("subscription delivered %d historical events, want %d", len(frames), len(raws))
	}
	for i, raw := range raws {
		mcpEventsRequireFrameMatchesRaw(t, frames[i], raw, active.SubscriptionID, fmt.Sprintf("metrics historical event %d", i))
	}
	if err := stream.Close(); err != nil {
		t.Fatalf("closing metrics subscription: %v", err)
	}
	mcpEventWaitLogAtLeast(t, h, "INFO", mcpEventEndedLog, endedBefore+1, testkit.HangTimeout)

	afterText := mcpEventsMetricsText(t, h)
	afterCounts := mcpEventsOperationCounts(t, afterText)
	for _, line := range strings.Split(afterText, "\n") {
		if strings.Contains(line, `operation="train.watch"`) {
			t.Errorf("metrics contain train.watch operation label: %s", line)
		}
	}
	for operation := range mcpEventsOperationLabel(afterCounts) {
		lower := strings.ToLower(operation)
		if operation == "train.watch" || strings.Contains(lower, "mcp") ||
			strings.Contains(lower, "subscription") || strings.Contains(lower, "events/stream") ||
			strings.Contains(lower, "events/list") {
			t.Errorf("metrics contain subscription operation label %q", operation)
		}
	}
	keys := make(map[string]struct{}, len(baselineCounts)+len(afterCounts))
	for key := range baselineCounts {
		keys[key] = struct{}{}
	}
	for key := range afterCounts {
		keys[key] = struct{}{}
	}
	const trainStatusKey = "train.status\x00200"
	if got := afterCounts[trainStatusKey] - baselineCounts[trainStatusKey]; got != 1 {
		t.Fatalf("train.status status 200 sample delta = %v, want 1", got)
	}
	for key := range keys {
		if key == trainStatusKey {
			continue
		}
		operation, status, _ := strings.Cut(key, "\x00")
		delta := afterCounts[key] - baselineCounts[key]
		if operation == "observe.metrics" {
			// The baseline metrics request itself finishes after its body is built,
			// so its own sample may appear only in the after snapshot.
			if delta < 0 || delta > 1 {
				t.Errorf("observe.metrics status %s delta = %v, want 0 or 1 from metrics sampling", status, delta)
			}
			continue
		}
		if delta != 0 {
			t.Errorf("operation %q status %q sample delta = %v, want 0", operation, status, delta)
		}
	}
}

type mcpWatchConnRecorder struct {
	mu         sync.Mutex
	serverPort int
	clientPort int
}

func newMcpWatchRecordedClient() (*http.Client, *http.Transport, *mcpWatchConnRecorder) {
	recorder := &mcpWatchConnRecorder{}
	dialer := &net.Dialer{Timeout: mcpWatchOperationTime}
	transport := &http.Transport{
		Proxy:                 nil,
		ResponseHeaderTimeout: mcpWatchOperationTime,
		DialContext: func(ctx context.Context, network, address string) (net.Conn, error) {
			conn, err := dialer.DialContext(ctx, network, address)
			if err != nil {
				return nil, err
			}
			remote, remoteOK := conn.RemoteAddr().(*net.TCPAddr)
			local, localOK := conn.LocalAddr().(*net.TCPAddr)
			if remoteOK && localOK {
				recorder.mu.Lock()
				recorder.serverPort = remote.Port
				recorder.clientPort = local.Port
				recorder.mu.Unlock()
			}
			return conn, nil
		},
	}
	return &http.Client{Transport: transport}, transport, recorder
}

func (r *mcpWatchConnRecorder) requireServerInodeOpen(t *testing.T, pid int, what string) string {
	t.Helper()
	r.mu.Lock()
	serverPort, clientPort := r.serverPort, r.clientPort
	r.mu.Unlock()
	if serverPort == 0 || clientPort == 0 {
		t.Fatalf("%s recorded no HTTP watch connection", what)
	}
	inode, open := mcpWatchServerConnectionInode(t, pid, serverPort, clientPort)
	if !open {
		t.Fatalf("%s connection %d -> %d was not open on the server", what, serverPort, clientPort)
	}
	return inode
}

type mcpWatchRecordedWatch struct {
	response  *http.Response
	cancel    context.CancelFunc
	conns     *mcpWatchConnRecorder
	transport *http.Transport
	ready     mcpWatchReadyFrame
}

func (w *mcpWatchRecordedWatch) close() {
	if w == nil {
		return
	}
	if w.cancel != nil {
		w.cancel()
	}
	if w.response != nil && w.response.Body != nil {
		_ = w.response.Body.Close()
	}
}

func mcpWatchOpenRecordedWatch(t *testing.T, h *testkit.Harness, target string) *mcpWatchRecordedWatch {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	return mcpWatchOpenRecordedWatchWithContext(t, h, ctx, target, cancel)
}

func mcpWatchOpenRecordedWatchWithContext(t *testing.T, h *testkit.Harness, ctx context.Context, target string, cancel context.CancelFunc) *mcpWatchRecordedWatch {
	t.Helper()
	client, transport, conns := newMcpWatchRecordedClient()
	path := "/api/v1/trains/" + url.PathEscape(mcpWatchTargetArg(target)) + "/watch"
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, h.BaseURL()+path, nil)
	if err != nil {
		if cancel != nil {
			cancel()
		}
		transport.CloseIdleConnections()
		t.Fatalf("building recorded watch request %s: %v", path, err)
	}
	response, err := client.Do(request)
	if err != nil {
		if cancel != nil {
			cancel()
		}
		transport.CloseIdleConnections()
		t.Fatalf("opening recorded watch %s: %v", path, err)
	}
	watch := &mcpWatchRecordedWatch{response: response, cancel: cancel, conns: conns, transport: transport}
	t.Cleanup(func() {
		watch.close()
		transport.CloseIdleConnections()
	})
	if response.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(response.Body)
		t.Fatalf("recorded watch %s status = %d, body=%s", path, response.StatusCode, body)
	}
	if contentType := response.Header.Get("Content-Type"); contentType != "text/event-stream" {
		t.Fatalf("recorded watch %s Content-Type = %q, want text/event-stream", path, contentType)
	}
	if cacheControl := response.Header.Get("Cache-Control"); cacheControl != "no-store" {
		t.Fatalf("recorded watch %s Cache-Control = %q, want no-store", path, cacheControl)
	}
	reader := bufio.NewReader(response.Body)
	frame, err := mcpWatchReadSSEFrame(reader)
	if err != nil {
		t.Fatalf("reading recorded watch ready frame: %v", err)
	}
	var ready mcpWatchReadyFrame
	if err := json.Unmarshal([]byte(frame.Data), &ready); err != nil {
		t.Fatalf("decoding recorded watch ready frame %q: %v", frame.Data, err)
	}
	if ready.Type != "ready" || ready.Target != target {
		t.Fatalf("recorded watch ready = %+v, want ready for %s", ready, target)
	}
	watch.ready = ready
	return watch
}

// TestHTTPWatchCloseCancelWriteFailure checks HTTP watch close, cancellation, two watchers closing and a reset raw connection close their connections and unregister cleanly, and later watchers and subscriptions work.
func TestHTTPWatchCloseCancelWriteFailure(t *testing.T) {
	h := mcpWatchHarness(t)
	h.Start()
	runtimePID := mcpWatchRuntimePID(t, h)

	firstWatch := mcpWatchOpenRecordedWatch(t, h, "main")
	if firstWatch.ready.Target != "main" {
		t.Fatalf("first watch ready target = %q, want main", firstWatch.ready.Target)
	}
	firstInode := firstWatch.conns.requireServerInodeOpen(t, runtimePID, "first watch before close")
	firstWatch.close()
	mcpWatchRequireServerConnectionClosedFor(t, runtimePID, firstInode, "after client close", mcpEventWriteFailureBound)
	mcpWatchPause(t, h, "main", "after-watch-close")
	h.WaitIdle()

	cancelCtx, cancel := context.WithCancel(context.Background())
	cancelWatch := mcpWatchOpenRecordedWatchWithContext(t, h, cancelCtx, "main", cancel)
	if cancelWatch.ready.Target != "main" {
		t.Fatalf("cancel watch ready target = %q, want main", cancelWatch.ready.Target)
	}
	cancelInode := cancelWatch.conns.requireServerInodeOpen(t, runtimePID, "cancel watch before cancel")
	cancelWatch.close()
	mcpWatchRequireServerConnectionClosedFor(t, runtimePID, cancelInode, "after context cancellation", mcpEventWriteFailureBound)
	mcpWatchResume(t, h, "main", "after-watch-cancel")
	h.WaitIdle()

	secondWatchOne := mcpWatchOpenRecordedWatch(t, h, "main")
	if secondWatchOne.ready.Target != "main" {
		t.Fatalf("two-watch first ready target = %q, want main", secondWatchOne.ready.Target)
	}
	secondWatchTwo := mcpWatchOpenRecordedWatch(t, h, "main")
	if secondWatchTwo.ready.Target != "main" {
		t.Fatalf("two-watch second ready target = %q, want main", secondWatchTwo.ready.Target)
	}
	secondInodes := []string{
		secondWatchOne.conns.requireServerInodeOpen(t, runtimePID, "two-watch first before close"),
		secondWatchTwo.conns.requireServerInodeOpen(t, runtimePID, "two-watch second before close"),
	}
	secondWatchOne.close()
	secondWatchTwo.close()
	for _, inode := range secondInodes {
		mcpWatchRequireServerConnectionClosedFor(t, runtimePID, inode, "after two-watcher close", mcpEventWriteFailureBound)
	}
	mcpWatchPause(t, h, "main", "after-two-watch-close")
	h.WaitIdle()

	rawConn, rawResponse, _, rawReady := mcpWatchDialRawSSE(t, h, "main")
	if rawReady.Target != "main" {
		t.Fatalf("raw watch ready target = %q, want main", rawReady.Target)
	}
	rawServerPort := rawConn.RemoteAddr().(*net.TCPAddr).Port
	rawClientPort := rawConn.LocalAddr().(*net.TCPAddr).Port
	rawInode, open := mcpWatchServerConnectionInode(t, runtimePID, rawServerPort, rawClientPort)
	if !open {
		t.Fatalf("raw watch connection %d -> %d was not open on the server before reset", rawServerPort, rawClientPort)
	}
	mcpWatchCloseReset(t, rawConn)
	_ = rawResponse.Body.Close()
	mcpWatchResume(t, h, "main", "after-raw-watch-reset")
	mcpWatchPause(t, h, "main", "after-raw-watch-write-failure")
	mcpWatchRequireServerConnectionClosed(t, runtimePID, rawInode, mcpWatchOperationTime)
	h.WaitIdle()

	finalWatch := l3ptOpenWatch(t, h, "main")
	finalReady := l3ptReadReady(t, finalWatch, "main")
	session := mcpEventsConnect(t, h)
	stream := mcpEventsOpen(t, session, mcp.EventsStreamOptions{
		Name:      mcpEventSubscriptionName,
		Arguments: map[string]any{"target": "main"},
	})
	active := mcpEventsExpectActive(t, stream, strconv.FormatInt(finalReady.Cursor, 10), false)
	mcpWatchResume(t, h, "main", "after-failures-resume")
	cursor := mcpWatchStatus(t, h, "main").Cursor
	watchEvent := finalWatch.waitEvent(t, "target_resumed")
	frame := mcpEventsNextEvent(t, stream)
	raws := mcpEventsAllRaw(t, h, "main")
	_, raw := mcpEventsFindRawByID(t, raws, cursor)
	subscriptionEvent := mcpEventsRequireFrameMatchesRaw(t, frame, raw, active.SubscriptionID, "event after HTTP watch failures")
	if subscriptionEvent.Type != "target_resumed" {
		t.Fatalf("new subscription event = %+v, want target_resumed", subscriptionEvent)
	}
	if watchEvent.ID != subscriptionEvent.ID {
		t.Fatalf("new watcher event id = %d, subscription event id = %d, want equal", watchEvent.ID, subscriptionEvent.ID)
	}
	if err := stream.Close(); err != nil {
		t.Fatalf("closing subscription after HTTP watch failures: %v", err)
	}
}

// TestMCPEventStreamIdleWakesOnSubmitCancelLand checks filtered subscriptions wake on submit, cancel and landing without polling.
func TestMCPEventStreamIdleWakesOnSubmitCancelLand(t *testing.T) {
	h := mcpWatchHarness(t)
	base := h.Repo().Head("main")
	h.GitHub().SetProtection("main", testkit.RequiredCheck{Context: "unit", AppID: 1})
	h.GitHub().SetChecks(base, testkit.CheckRun{
		ID: 9101, Name: "unit", AppID: 1, Status: "completed", Conclusion: "success", CheckSuiteID: 9102,
	})
	h.Start()
	normalSync(t, h)
	status := mcpWatchStatus(t, h, "main")

	session := mcpEventsConnect(t, h)
	stream := mcpEventsOpen(t, session, mcp.EventsStreamOptions{
		Name: mcpEventSubscriptionName,
		Arguments: map[string]any{
			"target": "main",
			"types":  []string{"segment_accepted", "segment_voided", "segment_landed"},
		},
	})
	active := mcpEventsExpectActive(t, stream, strconv.FormatInt(status.Cursor, 10), false)

	worktreeA := h.Repo().Worktree("mcp-events-idle-flow-a")
	branchA := "train/main/events-idle-a"
	headA := mcpEventsNewBranch(t, worktreeA, branchA, "events-idle/a.txt", "a\n")
	submitA := l3ptSubmit(t, h, l3ptSubmitBody{
		Target:      "main",
		Branch:      branchA,
		Head:        headA,
		Base:        base,
		Tag:         "events-idle-a",
		RequestedBy: mcpWatchRequestedBy,
	})
	if submitA.SegmentID <= 0 || submitA.State != "accepted" {
		t.Fatalf("submit A = %+v, want accepted", submitA)
	}
	acceptedA := mcpEventsNextEvent(t, stream)
	if acceptedA.SubscriptionID != active.SubscriptionID {
		t.Errorf("accepted A subscription id = %q, want %q", acceptedA.SubscriptionID, active.SubscriptionID)
	}
	var acceptedAPayload testkit.Event
	if err := json.Unmarshal(acceptedA.Event.Data, &acceptedAPayload); err != nil {
		t.Fatalf("decoding accepted A payload %s: %v", acceptedA.Event.Data, err)
	}
	if acceptedAPayload.Type != "segment_accepted" || acceptedAPayload.SegmentID == nil || *acceptedAPayload.SegmentID != submitA.SegmentID {
		t.Fatalf("accepted A event = %+v, want segment_accepted for segment %d", acceptedAPayload, submitA.SegmentID)
	}
	normalWaitChecking(t, h, submitA.SegmentID)
	cancelStatus, cancelBody := mcpWatchHTTP(t, h, http.MethodPost,
		fmt.Sprintf("/api/v1/trains/segments/%d/cancel", submitA.SegmentID),
		map[string]any{"reason": "events-idle-cancel", "requested_by": mcpWatchRequestedBy})
	mcpWatchRequireSuccess(t, cancelStatus, cancelBody, "cancel segment A")
	h.WaitIdle()

	voidedA := mcpEventsNextEvent(t, stream)
	var voidedAPayload testkit.Event
	if err := json.Unmarshal(voidedA.Event.Data, &voidedAPayload); err != nil {
		t.Fatalf("decoding voided A payload %s: %v", voidedA.Event.Data, err)
	}
	if voidedAPayload.Type != "segment_voided" || voidedAPayload.SegmentID == nil || *voidedAPayload.SegmentID != submitA.SegmentID {
		t.Fatalf("voided A event = %+v, want segment_voided for segment %d", voidedAPayload, submitA.SegmentID)
	}

	nextBase := mcpWatchStatus(t, h, "main").NextBase
	if nextBase != base {
		t.Fatalf("next_base after cancel A = %s, want %s", nextBase, base)
	}
	worktreeB := h.Repo().Worktree("mcp-events-idle-flow-b")
	branchB := "train/main/events-idle-b"
	headB := mcpEventsNewBranch(t, worktreeB, branchB, "events-idle/b.txt", "b\n")
	submitB := l3ptSubmit(t, h, l3ptSubmitBody{
		Target:      "main",
		Branch:      branchB,
		Head:        headB,
		Base:        nextBase,
		Tag:         "events-idle-b",
		RequestedBy: mcpWatchRequestedBy,
	})
	if submitB.SegmentID <= 0 || submitB.State != "accepted" {
		t.Fatalf("submit B = %+v, want accepted", submitB)
	}
	acceptedB := mcpEventsNextEvent(t, stream)
	var acceptedBPayload testkit.Event
	if err := json.Unmarshal(acceptedB.Event.Data, &acceptedBPayload); err != nil {
		t.Fatalf("decoding accepted B payload %s: %v", acceptedB.Event.Data, err)
	}
	if acceptedBPayload.Type != "segment_accepted" || acceptedBPayload.SegmentID == nil || *acceptedBPayload.SegmentID != submitB.SegmentID {
		t.Fatalf("accepted B event = %+v, want segment_accepted for segment %d", acceptedBPayload, submitB.SegmentID)
	}
	normalWaitChecking(t, h, submitB.SegmentID)
	h.GitHub().SetChecks(headB, testkit.CheckRun{
		ID: 9103, Name: "unit", AppID: 1, Status: "completed", Conclusion: "success", CheckSuiteID: 9104, HeadSHA: headB,
	})
	normalSync(t, h)
	testkit.RequireSegmentState(t, h, int(submitB.SegmentID), "landed")
	landedB := mcpEventsNextEvent(t, stream)
	var landedBPayload testkit.Event
	if err := json.Unmarshal(landedB.Event.Data, &landedBPayload); err != nil {
		t.Fatalf("decoding landed B payload %s: %v", landedB.Event.Data, err)
	}
	if landedBPayload.Type != "segment_landed" || landedBPayload.SegmentID == nil || *landedBPayload.SegmentID != submitB.SegmentID {
		t.Fatalf("landed B event = %+v, want segment_landed for segment %d", landedBPayload, submitB.SegmentID)
	}

	raws := mcpEventsAllRaw(t, h, "main")
	rawByID := make(map[string]json.RawMessage, len(raws))
	for _, raw := range raws {
		event := mcpWatchDecodeRawEvent(t, raw)
		rawByID[strconv.FormatInt(event.ID, 10)] = raw
	}
	expected := []struct {
		frame     mcp.EventFrame
		eventType string
		segmentID int64
	}{
		{frame: acceptedA, eventType: "segment_accepted", segmentID: submitA.SegmentID},
		{frame: voidedA, eventType: "segment_voided", segmentID: submitA.SegmentID},
		{frame: acceptedB, eventType: "segment_accepted", segmentID: submitB.SegmentID},
		{frame: landedB, eventType: "segment_landed", segmentID: submitB.SegmentID},
	}
	var previousID int64
	for i, item := range expected {
		raw, ok := rawByID[item.frame.Event.EventID]
		if !ok {
			t.Fatalf("event %d id %q is absent from train.events", i, item.frame.Event.EventID)
		}
		event := mcpEventsRequireFrameMatchesRaw(t, item.frame, raw, active.SubscriptionID, fmt.Sprintf("idle flow event %d", i))
		if event.Type != item.eventType {
			t.Errorf("idle flow event %d type = %q, want %q", i, event.Type, item.eventType)
		}
		if event.SegmentID == nil || *event.SegmentID != item.segmentID {
			t.Errorf("idle flow event %d segment id = %v, want %d", i, event.SegmentID, item.segmentID)
		}
		if i > 0 && event.ID <= previousID {
			t.Errorf("idle flow event %d id = %d is not after previous %d", i, event.ID, previousID)
		}
		previousID = event.ID
	}
	if err := stream.Close(); err != nil {
		t.Fatalf("closing idle flow subscription: %v", err)
	}
}
