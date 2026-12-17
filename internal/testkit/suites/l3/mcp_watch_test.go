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
)

const (
	mcpWatchRequestedBy   = "mcp-watch-test"
	mcpWatchOperationTime = testkit.HangTimeout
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
