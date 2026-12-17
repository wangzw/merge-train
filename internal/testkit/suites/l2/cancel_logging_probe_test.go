package l2

import (
	"bufio"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/merge-train/internal/testkit"
	"github.com/wangzw/merge-train/internal/testkit/mcp"
)

const cancelLogSlowBranchPath = "/repos/example/project/git/ref/heads/integ/slow"

var cancelLogHTTPClient = &http.Client{Transport: &http.Transport{Proxy: nil}}

type cancelLogRecord struct {
	Level  string `json:"level"`
	Msg    string `json:"msg"`
	Module string `json:"module"`
	Error  string `json:"error"`
}

func cancelLogLines(t *testing.T, h *testkit.Harness) []string {
	t.Helper()
	path := filepath.Join(h.ProjectDir(), ".merge-train", "logs", "daemon.log")
	file, err := os.Open(path)
	if err != nil {
		t.Fatalf("opening log file %s: %v", path, err)
	}
	defer func() { _ = file.Close() }()
	var lines []string
	scanner := bufio.NewScanner(file)
	scanner.Buffer(make([]byte, 0, 64*1024), 1024*1024)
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

func cancelLogTrainRequests(h *testkit.Harness) []testkit.Request {
	var count []testkit.Request
	for _, request := range h.GitHub().Requests() {
		if request.Method == http.MethodGet && request.Path == cancelLogSlowBranchPath {
			count = append(count, request)
		}
	}
	return count
}

// TestCanceledWatchAndEventsRequestsLogNoWarnOrError checks canceling an open watch, a waiting events request, a watch blocked in target registration and closing an event subscription leaves no WARN or ERROR log records and records the cancellations at INFO.
func TestCanceledWatchAndEventsRequestsLogNoWarnOrError(t *testing.T) {
	h := frStartHarness(t, testkit.WithConfigOverride("train.allowed-targets", []string{"main", "integ/*"}))
	_ = frPrepareTarget(t, h, "main")
	baseline := len(cancelLogLines(t, h))

	watchCtx, watchCancel := context.WithCancel(context.Background())
	t.Cleanup(watchCancel)
	watchReq, err := http.NewRequestWithContext(watchCtx, http.MethodGet, h.BaseURL()+frTargetPath("main", "/watch"), nil)
	if err != nil {
		t.Fatalf("building watch request: %v", err)
	}
	watchResp, err := cancelLogHTTPClient.Do(watchReq)
	if err != nil {
		t.Fatalf("opening train.watch: %v", err)
	}
	reader := bufio.NewReader(watchResp.Body)
	ready, err := entryEquivalenceReadSSE(reader)
	if err != nil {
		_ = watchResp.Body.Close()
		t.Fatalf("reading train.watch ready frame: %v", err)
	}
	if !strings.Contains(ready.Data, `"type":"ready"`) {
		_ = watchResp.Body.Close()
		t.Fatalf("train.watch first frame = %+v, want ready", ready)
	}
	watchCancel()
	_ = watchResp.Body.Close()
	h.WaitIdle()

	cursor := frStatus(t, h, "main").Cursor
	query := url.Values{}
	query.Set("since", strconv.FormatInt(cursor, 10))
	query.Set("wait", "30")
	eventsCtx, eventsCancel := context.WithCancel(context.Background())
	t.Cleanup(eventsCancel)
	eventsReq, err := http.NewRequestWithContext(eventsCtx, http.MethodGet, h.BaseURL()+frTargetPath("main", "/events?"+query.Encode()), nil)
	if err != nil {
		t.Fatalf("building events request: %v", err)
	}
	eventsDone := make(chan error, 1)
	go func() {
		resp, err := cancelLogHTTPClient.Do(eventsReq)
		if err == nil {
			_, _ = io.Copy(io.Discard, resp.Body)
			_ = resp.Body.Close()
		}
		eventsDone <- err
	}()
	select {
	case err := <-eventsDone:
		eventsCancel()
		t.Fatalf("waiting train.events returned before cancellation: %v", err)
	case <-time.After(200 * time.Millisecond):
	}
	eventsCancel()
	select {
	case <-eventsDone:
	case <-time.After(2 * time.Second):
		t.Fatal("train.events did not return after client cancellation")
	}

	beforeSlow := len(cancelLogTrainRequests(h))
	h.GitHub().Inject(testkit.Fault{
		Endpoint: "GET " + cancelLogSlowBranchPath,
		Delay:    2 * time.Second,
	})
	slowCtx, slowCancel := context.WithCancel(context.Background())
	t.Cleanup(slowCancel)
	slowReq, err := http.NewRequestWithContext(slowCtx, http.MethodGet, h.BaseURL()+frTargetPath("integ/slow", "/watch"), nil)
	if err != nil {
		t.Fatalf("building slow watch request: %v", err)
	}
	slowDone := make(chan error, 1)
	go func() {
		resp, err := cancelLogHTTPClient.Do(slowReq)
		if err == nil {
			_ = resp.Body.Close()
		}
		slowDone <- err
	}()
	h.Eventually(testkit.HangTimeout, func() bool {
		return len(cancelLogTrainRequests(h)) > beforeSlow
	})
	slowCancel()
	select {
	case <-slowDone:
	case <-time.After(2 * time.Second):
		t.Fatal("train.watch blocked in registration did not return after client cancellation")
	}

	subscriptionCursor := strconv.FormatInt(frStatus(t, h, "main").Cursor, 10)
	session := mcpEventsConnect(t, h)
	stream := mcpEventsOpen(t, session, mcp.EventsStreamOptions{
		Name:      "train.event",
		Arguments: map[string]any{"target": "main"},
		Cursor:    &subscriptionCursor,
	})
	mcpEventsExpectActive(t, stream, subscriptionCursor, false)
	endedBefore := mcpEventsLogCount(t, h, mcpEventsEndedLog)
	if err := stream.Close(); err != nil {
		t.Fatalf("closing event subscription: %v", err)
	}
	h.WaitIdle()
	mcpEventsWaitLogAtLeast(t, h, mcpEventsEndedLog, endedBefore+1)

	h.Eventually(testkit.HangTimeout, func() bool {
		lines := cancelLogLines(t, h)
		if len(lines) < baseline {
			return false
		}
		for _, line := range lines[baseline:] {
			var record cancelLogRecord
			if json.Unmarshal([]byte(line), &record) != nil || record.Module != "train" {
				continue
			}
			if record.Msg == "train request canceled by caller" ||
				record.Msg == "train GitHub request failed" ||
				record.Msg == "train request context ended" {
				return true
			}
		}
		return false
	})
	time.Sleep(100 * time.Millisecond)

	lines := cancelLogLines(t, h)
	if len(lines) < baseline {
		t.Fatalf("log shrank from %d to %d lines", baseline, len(lines))
	}
	newLines := lines[baseline:]
	var warnOrError []string
	var canceledInfo []string
	var subscriptionEndedInfo []string
	for _, line := range newLines {
		var record cancelLogRecord
		if err := json.Unmarshal([]byte(line), &record); err != nil {
			t.Fatalf("decoding log line %q: %v", line, err)
		}
		if strings.EqualFold(record.Level, "WARN") || strings.EqualFold(record.Level, "ERROR") {
			warnOrError = append(warnOrError, line)
		}
		if record.Level == "INFO" && record.Module == "train" && record.Msg == "train request canceled by caller" {
			canceledInfo = append(canceledInfo, line)
		}
		if record.Level == "INFO" && record.Msg == mcpEventsEndedLog {
			subscriptionEndedInfo = append(subscriptionEndedInfo, line)
		}
	}
	if len(warnOrError) != 0 {
		t.Fatalf("canceled requests wrote %d WARN or ERROR log records:\n%s", len(warnOrError), strings.Join(warnOrError, "\n"))
	}
	if len(canceledInfo) == 0 {
		t.Fatalf("canceled request did not log train request canceled by caller at INFO; log records:\n%s", strings.Join(newLines, "\n"))
	}
	if len(subscriptionEndedInfo) == 0 {
		t.Fatalf("closed subscription did not log %q at INFO; log records:\n%s", mcpEventsEndedLog, strings.Join(newLines, "\n"))
	}
	for _, line := range canceledInfo {
		var record cancelLogRecord
		_ = json.Unmarshal([]byte(line), &record)
		if !strings.Contains(record.Error, "context canceled") {
			t.Errorf("canceled INFO record error attribute = %q, want context canceled: %s", record.Error, line)
		}
	}
}
