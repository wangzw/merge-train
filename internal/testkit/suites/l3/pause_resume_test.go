package l3

import (
	"bufio"
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/wangzw/merge-train/internal/testkit"
)

var l3ptHTTPClient = &http.Client{
	Timeout:   testkit.HangTimeout,
	Transport: &http.Transport{Proxy: nil},
}

var l3ptWatchHTTPClient = &http.Client{
	Transport: &http.Transport{
		Proxy:                 nil,
		ResponseHeaderTimeout: testkit.HangTimeout,
	},
}

type l3ptResult struct {
	Status int
	Header http.Header
	Body   []byte
}

type l3ptProblem struct {
	Type           string   `json:"type"`
	Title          string   `json:"title"`
	Status         int      `json:"status"`
	Detail         string   `json:"detail"`
	Target         string   `json:"target"`
	AllowedTargets []string `json:"allowed_targets"`
	MaxTargets     int      `json:"max_targets"`
	NextBase       string   `json:"next_base"`
}

type l3ptStatusResponse struct {
	Target     string                        `json:"target"`
	TargetHead string                        `json:"target_head"`
	NextBase   string                        `json:"next_base"`
	Segments   []l3ptSegmentStatus           `json:"segments"`
	Resources  map[string]l3ptResourceStatus `json:"resources"`
	Broken     json.RawMessage               `json:"broken"`
	Paused     json.RawMessage               `json:"paused"`
	ObservedAt time.Time                     `json:"observed_at"`
	Cursor     int64                         `json:"cursor"`
}

type l3ptSegmentStatus struct {
	SegmentID     int64   `json:"segment_id"`
	Kind          string  `json:"kind"`
	Branch        string  `json:"branch"`
	Base          string  `json:"base"`
	Head          string  `json:"head"`
	State         string  `json:"state"`
	CheckPR       *int    `json:"check_pr"`
	Tag           string  `json:"tag"`
	RequestedBy   string  `json:"requested_by"`
	BlockedBy     string  `json:"blocked_by"`
	BlockedDetail *string `json:"blocked_detail"`
}

type l3ptResourceStatus struct {
	MaxConcurrentJobs *int `json:"max_concurrent_jobs"`
	InProgress        *int `json:"in_progress"`
	Pending           int  `json:"pending"`
	Available         *int `json:"available"`
}

type l3ptBrokenStatus struct {
	Since      time.Time         `json:"since"`
	Failing    []json.RawMessage `json:"failing"`
	LastPassed string            `json:"last_passed"`
}

type l3ptPauseResponse struct {
	State  string    `json:"state"`
	Since  time.Time `json:"since"`
	Reason string    `json:"reason"`
}

type l3ptResumeResponse struct {
	State string `json:"state"`
}

type l3ptSubmitBody struct {
	Target      string `json:"target"`
	Branch      string `json:"branch"`
	Head        string `json:"head"`
	Base        string `json:"base"`
	Tag         string `json:"tag,omitempty"`
	RequestedBy string `json:"requested_by"`
	Mode        string `json:"mode,omitempty"`
	Reason      string `json:"reason,omitempty"`
}

type l3ptSubmitResult struct {
	SegmentID      int64   `json:"segment_id"`
	State          string  `json:"state"`
	Position       int     `json:"position"`
	VoidedSegments []int64 `json:"voided_segments"`
	Cursor         int64   `json:"cursor"`
}

type l3ptEventsResponse struct {
	Events     []testkit.Event `json:"events"`
	NextCursor int64           `json:"next_cursor"`
	HasMore    bool            `json:"has_more"`
}

type l3ptConfigTarget struct {
	Name   string `json:"name"`
	Source string `json:"source"`
}

type l3ptConfigResponse struct {
	DefaultTarget  string             `json:"default_target"`
	AllowedTargets []string           `json:"allowed_targets"`
	MaxTargets     int                `json:"max_targets"`
	Targets        []l3ptConfigTarget `json:"targets"`
}

type l3ptSyncResult struct {
	Cursor     int64     `json:"cursor"`
	ObservedAt time.Time `json:"observed_at"`
}

type l3ptReadyFrame struct {
	Type       string    `json:"type"`
	Target     string    `json:"target"`
	Cursor     int64     `json:"cursor"`
	ObservedAt time.Time `json:"observed_at"`
}

type l3ptStoredEvent struct {
	ID      int64
	Type    string
	Target  string
	Payload map[string]any
}

type l3ptWatch struct {
	cancel    context.CancelFunc
	response  *http.Response
	frames    chan l3ptWatchRead
	closeOnce sync.Once
}

type l3ptWatchRead struct {
	frame mcpWatchSSEFrame
	err   error
}

func l3ptStart(t *testing.T, opts ...testkit.Option) *testkit.Harness {
	t.Helper()
	base := []testkit.Option{
		testkit.WithTier(testkit.TierL3),
		testkit.WithRepoFixture("linear"),
		testkit.WithTimeout(testkit.HangTimeout),
		testkit.WithConfigOverride("train.poll-interval", time.Hour),
	}
	base = append(base, opts...)
	h := testkit.NewHarness(t, base...)
	h.Start()
	return h
}

func l3ptDo(t *testing.T, h *testkit.Harness, method, path string, body any) l3ptResult {
	t.Helper()
	var reader io.Reader
	if body != nil {
		switch value := body.(type) {
		case []byte:
			reader = bytes.NewReader(value)
		case string:
			reader = strings.NewReader(value)
		default:
			encoded, err := json.Marshal(body)
			if err != nil {
				t.Fatalf("encoding %s %s body: %v", method, path, err)
			}
			reader = bytes.NewReader(encoded)
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), testkit.HangTimeout)
	defer cancel()
	request, err := http.NewRequestWithContext(ctx, method, h.BaseURL()+path, reader)
	if err != nil {
		t.Fatalf("building %s %s: %v", method, path, err)
	}
	if body != nil {
		request.Header.Set("Content-Type", "application/json")
	}
	response, err := l3ptHTTPClient.Do(request)
	if err != nil {
		t.Fatalf("%s %s at %s: %v", method, path, h.BaseURL(), err)
	}
	defer func() { _ = response.Body.Close() }()
	data, err := io.ReadAll(response.Body)
	if err != nil {
		t.Fatalf("reading %s %s response: %v", method, path, err)
	}
	return l3ptResult{Status: response.StatusCode, Header: response.Header.Clone(), Body: data}
}

func l3ptDecodeJSON(t *testing.T, body []byte, out any) {
	t.Helper()
	if err := json.Unmarshal(body, out); err != nil {
		t.Fatalf("decoding JSON %s: %v", body, err)
	}
}

func l3ptDecodeProblem(t *testing.T, result l3ptResult) l3ptProblem {
	t.Helper()
	mediaType := result.Header.Get("Content-Type")
	if !strings.HasPrefix(mediaType, "application/problem+json") {
		t.Fatalf("problem Content-Type = %q, want application/problem+json; status=%d body=%s", mediaType, result.Status, result.Body)
	}
	var problem l3ptProblem
	if err := json.Unmarshal(result.Body, &problem); err != nil {
		t.Fatalf("decoding problem %s: %v", result.Body, err)
	}
	if problem.Status != result.Status {
		t.Fatalf("problem status = %d, HTTP status = %d; body=%s", problem.Status, result.Status, result.Body)
	}
	return problem
}

func l3ptRequireProblem(t *testing.T, result l3ptResult, status int, typeSuffix string) l3ptProblem {
	t.Helper()
	if result.Status != status {
		t.Fatalf("HTTP status = %d, want %d; body=%s", result.Status, status, result.Body)
	}
	problem := l3ptDecodeProblem(t, result)
	wantType := "urn:merge-train:" + typeSuffix
	if problem.Type != wantType {
		t.Fatalf("problem type = %q, want %q; body=%s", problem.Type, wantType, result.Body)
	}
	return problem
}

func l3ptTargetPath(target string) string {
	return strings.ReplaceAll(target, "/", "~")
}

func l3ptGetStatus(t *testing.T, h *testkit.Harness, target string) l3ptStatusResponse {
	t.Helper()
	result := l3ptDo(t, h, http.MethodGet, "/api/v1/trains/"+l3ptTargetPath(target)+"/status", nil)
	if result.Status != http.StatusOK {
		t.Fatalf("status of target %q = %d, want 200; body=%s", target, result.Status, result.Body)
	}
	var status l3ptStatusResponse
	l3ptDecodeJSON(t, result.Body, &status)
	return status
}

func l3ptPausedInfo(t *testing.T, status l3ptStatusResponse) (bool, string, time.Time) {
	t.Helper()
	trimmed := bytes.TrimSpace(status.Paused)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("false")) || bytes.Equal(trimmed, []byte("null")) {
		return false, "", time.Time{}
	}
	var value struct {
		Since  time.Time `json:"since"`
		Reason string    `json:"reason"`
	}
	if err := json.Unmarshal(trimmed, &value); err != nil {
		t.Fatalf("decoding paused state %s: %v", trimmed, err)
	}
	return true, value.Reason, value.Since
}

func l3ptBrokenInfo(t *testing.T, status l3ptStatusResponse) (bool, l3ptBrokenStatus) {
	t.Helper()
	trimmed := bytes.TrimSpace(status.Broken)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) || bytes.Equal(trimmed, []byte("false")) {
		return false, l3ptBrokenStatus{}
	}
	var value l3ptBrokenStatus
	if err := json.Unmarshal(trimmed, &value); err != nil {
		t.Fatalf("decoding broken state %s: %v", trimmed, err)
	}
	if value.Since.IsZero() {
		t.Fatalf("broken state has no since value: %s", trimmed)
	}
	return true, value
}

func l3ptFindSegment(t *testing.T, status l3ptStatusResponse, id int64) l3ptSegmentStatus {
	t.Helper()
	for _, segment := range status.Segments {
		if segment.SegmentID == id {
			return segment
		}
	}
	t.Fatalf("segment %d not found among %d open segments", id, len(status.Segments))
	return l3ptSegmentStatus{}
}

func l3ptSubmitHTTP(t *testing.T, h *testkit.Harness, body l3ptSubmitBody) l3ptResult {
	t.Helper()
	return l3ptDo(t, h, http.MethodPost, "/api/v1/trains/submit", body)
}

func l3ptSubmit(t *testing.T, h *testkit.Harness, body l3ptSubmitBody) l3ptSubmitResult {
	t.Helper()
	result := l3ptSubmitHTTP(t, h, body)
	if result.Status < 200 || result.Status >= 300 {
		t.Fatalf("submit status = %d, want 2xx; body=%s", result.Status, result.Body)
	}
	var response l3ptSubmitResult
	l3ptDecodeJSON(t, result.Body, &response)
	return response
}

func l3ptPauseHTTP(t *testing.T, h *testkit.Harness, target string, body any) l3ptResult {
	t.Helper()
	return l3ptDo(t, h, http.MethodPost, "/api/v1/trains/"+l3ptTargetPath(target)+"/pause", body)
}

func l3ptResumeHTTP(t *testing.T, h *testkit.Harness, target string, body any) l3ptResult {
	t.Helper()
	return l3ptDo(t, h, http.MethodPost, "/api/v1/trains/"+l3ptTargetPath(target)+"/resume", body)
}

func l3ptPauseOK(t *testing.T, h *testkit.Harness, target, reason, requestedBy string) l3ptPauseResponse {
	t.Helper()
	result := l3ptPauseHTTP(t, h, target, map[string]any{"reason": reason, "requested_by": requestedBy})
	if result.Status != http.StatusOK {
		t.Fatalf("pause %q = %d, want 200; body=%s", target, result.Status, result.Body)
	}
	var response l3ptPauseResponse
	l3ptDecodeJSON(t, result.Body, &response)
	if response.State != "paused" {
		t.Fatalf("pause state = %q, want paused", response.State)
	}
	return response
}

func l3ptResumeOK(t *testing.T, h *testkit.Harness, target, reason, requestedBy string) l3ptResumeResponse {
	t.Helper()
	body := map[string]any{"requested_by": requestedBy}
	if reason != "" {
		body["reason"] = reason
	}
	result := l3ptResumeHTTP(t, h, target, body)
	if result.Status != http.StatusOK {
		t.Fatalf("resume %q = %d, want 200; body=%s", target, result.Status, result.Body)
	}
	var response l3ptResumeResponse
	l3ptDecodeJSON(t, result.Body, &response)
	return response
}

func l3ptSyncHTTP(t *testing.T, h *testkit.Harness, target string) l3ptResult {
	t.Helper()
	return l3ptDo(t, h, http.MethodPost, "/api/v1/trains/"+l3ptTargetPath(target)+"/sync", nil)
}

func l3ptSyncOK(t *testing.T, h *testkit.Harness, target string) l3ptSyncResult {
	t.Helper()
	result := l3ptSyncHTTP(t, h, target)
	if result.Status != http.StatusOK {
		t.Fatalf("sync %q = %d, want 200; body=%s", target, result.Status, result.Body)
	}
	var response l3ptSyncResult
	l3ptDecodeJSON(t, result.Body, &response)
	return response
}

func l3ptEvents(t *testing.T, h *testkit.Harness, target string) []testkit.Event {
	t.Helper()
	result := l3ptDo(t, h, http.MethodGet, "/api/v1/trains/"+l3ptTargetPath(target)+"/events?since=0&limit=1000", nil)
	if result.Status != http.StatusOK {
		t.Fatalf("events of target %q = %d, want 200; body=%s", target, result.Status, result.Body)
	}
	var response l3ptEventsResponse
	l3ptDecodeJSON(t, result.Body, &response)
	return response.Events
}

func l3ptGetConfig(t *testing.T, h *testkit.Harness) l3ptConfigResponse {
	t.Helper()
	result := l3ptDo(t, h, http.MethodGet, "/api/v1/trains/config", nil)
	if result.Status != http.StatusOK {
		t.Fatalf("config status = %d, want 200; body=%s", result.Status, result.Body)
	}
	var response l3ptConfigResponse
	l3ptDecodeJSON(t, result.Body, &response)
	return response
}

func l3ptTargetSource(t *testing.T, cfg l3ptConfigResponse, name string) (string, bool) {
	t.Helper()
	for _, target := range cfg.Targets {
		if target.Name == name {
			return target.Source, true
		}
	}
	return "", false
}

func l3ptCountEvents(events []testkit.Event, typ string) int {
	count := 0
	for _, event := range events {
		if event.Type == typ {
			count++
		}
	}
	return count
}

func l3ptFindEvent(t *testing.T, events []testkit.Event, typ string, match func(testkit.Event) bool) testkit.Event {
	t.Helper()
	for _, event := range events {
		if event.Type != typ {
			continue
		}
		if match == nil || match(event) {
			return event
		}
	}
	t.Fatalf("event %q not found among %d events", typ, len(events))
	return testkit.Event{}
}

func l3ptRequestCount(h *testkit.Harness, method, path string) int {
	count := 0
	for _, request := range h.GitHub().Requests() {
		if request.Method == method && request.Path == path {
			count++
		}
	}
	return count
}

func l3ptActionCount(t *testing.T, h *testkit.Harness, kind, target string) int {
	t.Helper()
	var count int
	if err := h.ReadOnlyDB().QueryRow("SELECT COUNT(*) FROM actions WHERE kind = ? AND target = ?", kind, target).Scan(&count); err != nil {
		t.Fatalf("counting %s actions for %q: %v", kind, target, err)
	}
	return count
}

func l3ptSegmentState(t *testing.T, h *testkit.Harness, id int64) string {
	t.Helper()
	var state string
	if err := h.ReadOnlyDB().QueryRow("SELECT state FROM segments WHERE id = ?", id).Scan(&state); err != nil {
		t.Fatalf("reading state of segment %d: %v", id, err)
	}
	return state
}

func l3ptTargetRecord(t *testing.T, h *testkit.Harness, target string) (exists bool, invalid bool, targetHead string) {
	t.Helper()
	var (
		invalidText sql.NullString
		head        sql.NullString
	)
	err := h.ReadOnlyDB().QueryRow("SELECT target_head, CAST(invalid_at AS TEXT) FROM targets WHERE target = ?", target).Scan(&head, &invalidText)
	if errors.Is(err, sql.ErrNoRows) {
		return false, false, ""
	}
	if err != nil {
		t.Fatalf("reading target row %q: %v", target, err)
	}
	invalid = invalidText.Valid && !strings.EqualFold(strings.TrimSpace(invalidText.String), "null")
	return true, invalid, head.String
}

func l3ptStoredEvents(t *testing.T, h *testkit.Harness, target string) []l3ptStoredEvent {
	t.Helper()
	rows, err := h.ReadOnlyDB().Query("SELECT id, type, target, payload FROM events WHERE target = ? ORDER BY id", target)
	if err != nil {
		t.Fatalf("reading stored events for %q: %v", target, err)
	}
	defer func() { _ = rows.Close() }()
	var events []l3ptStoredEvent
	for rows.Next() {
		var (
			event   l3ptStoredEvent
			payload []byte
		)
		if err := rows.Scan(&event.ID, &event.Type, &event.Target, &payload); err != nil {
			t.Fatalf("scanning stored event for %q: %v", target, err)
		}
		payload = bytes.TrimSpace(payload)
		if len(payload) > 0 && !bytes.Equal(payload, []byte("null")) {
			decoder := json.NewDecoder(bytes.NewReader(payload))
			decoder.UseNumber()
			if err := decoder.Decode(&event.Payload); err != nil {
				t.Fatalf("decoding stored event %d payload %s: %v", event.ID, payload, err)
			}
		}
		events = append(events, event)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("reading stored events for %q: %v", target, err)
	}
	return events
}

func l3ptIntField(t *testing.T, value any) int64 {
	t.Helper()
	switch number := value.(type) {
	case json.Number:
		parsed, err := number.Int64()
		if err != nil {
			t.Fatalf("value %v is not an integer: %v", value, err)
		}
		return parsed
	case float64:
		if number != float64(int64(number)) {
			t.Fatalf("value %v is not an integer", value)
		}
		return int64(number)
	case int64:
		return number
	case int:
		return int64(number)
	default:
		t.Fatalf("value %#v is not an integer", value)
		return 0
	}
}

func l3ptContainsIntField(t *testing.T, payload map[string]any, key string, want int64) bool {
	t.Helper()
	values, ok := payload[key].([]any)
	if !ok {
		t.Fatalf("payload field %q = %#v, want array", key, payload[key])
	}
	for _, value := range values {
		if l3ptIntField(t, value) == want {
			return true
		}
	}
	return false
}

func l3ptOpenWatch(t *testing.T, h *testkit.Harness, target string) *l3ptWatch {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	path := "/api/v1/trains/" + l3ptTargetPath(target) + "/watch"
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, h.BaseURL()+path, nil)
	if err != nil {
		cancel()
		t.Fatalf("building watch GET %s: %v", path, err)
	}
	response, err := l3ptWatchHTTPClient.Do(request)
	if err != nil {
		cancel()
		t.Fatalf("watch GET %s: %v", path, err)
	}
	if response.StatusCode != http.StatusOK {
		data, _ := io.ReadAll(response.Body)
		_ = response.Body.Close()
		cancel()
		t.Fatalf("watch GET %s status = %d, want 200: %s", path, response.StatusCode, data)
	}
	if contentType := response.Header.Get("Content-Type"); contentType != "text/event-stream" {
		_ = response.Body.Close()
		cancel()
		t.Fatalf("watch GET %s Content-Type = %q, want text/event-stream", path, contentType)
	}
	if cacheControl := response.Header.Get("Cache-Control"); cacheControl != "no-store" {
		_ = response.Body.Close()
		cancel()
		t.Fatalf("watch GET %s Cache-Control = %q, want no-store", path, cacheControl)
	}
	watch := &l3ptWatch{
		cancel:   cancel,
		response: response,
		frames:   make(chan l3ptWatchRead, 16),
	}
	t.Cleanup(watch.close)
	go func() {
		reader := bufio.NewReader(response.Body)
		for {
			frame, err := mcpWatchReadSSEFrame(reader)
			select {
			case watch.frames <- l3ptWatchRead{frame: frame, err: err}:
			case <-ctx.Done():
				return
			}
			if err != nil {
				return
			}
		}
	}()
	return watch
}

func (w *l3ptWatch) close() {
	if w == nil {
		return
	}
	w.closeOnce.Do(func() {
		if w.cancel != nil {
			w.cancel()
		}
		if w.response != nil && w.response.Body != nil {
			_ = w.response.Body.Close()
		}
	})
}

func (w *l3ptWatch) read(t *testing.T, timeout time.Duration) (mcpWatchSSEFrame, error) {
	t.Helper()
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case item := <-w.frames:
		return item.frame, item.err
	case <-timer.C:
		w.close()
		t.Fatalf("timed out after %s waiting for the watch stream", timeout)
		return mcpWatchSSEFrame{}, nil
	}
}

func l3ptReadReady(t *testing.T, watch *l3ptWatch, target string) l3ptReadyFrame {
	t.Helper()
	frame, err := watch.read(t, testkit.HangTimeout)
	if err != nil {
		t.Fatalf("reading watch ready frame: %v", err)
	}
	if frame.Event != "message" {
		t.Fatalf("ready frame event = %q, want message", frame.Event)
	}
	if frame.ID != "" {
		t.Fatalf("ready frame id = %q, want empty", frame.ID)
	}
	var ready l3ptReadyFrame
	if err := json.Unmarshal([]byte(frame.Data), &ready); err != nil {
		t.Fatalf("decoding ready frame %q: %v", frame.Data, err)
	}
	if ready.Type != "ready" || ready.Target != target {
		t.Fatalf("ready frame = %+v, want ready for %q", ready, target)
	}
	if ready.Cursor < 0 {
		t.Fatalf("ready cursor = %d, want non-negative", ready.Cursor)
	}
	return ready
}

func (w *l3ptWatch) waitEvent(t *testing.T, wantType string) testkit.Event {
	t.Helper()
	for {
		frame, err := w.read(t, testkit.HangTimeout)
		if err != nil {
			t.Fatalf("waiting for watch event %q: %v", wantType, err)
		}
		if frame.Event != "message" {
			t.Fatalf("watch frame event = %q, want message", frame.Event)
		}
		if frame.ID != "" {
			t.Fatalf("watch frame id = %q, want empty", frame.ID)
		}
		var event testkit.Event
		if err := json.Unmarshal([]byte(frame.Data), &event); err != nil {
			t.Fatalf("decoding watch event %q: %v", frame.Data, err)
		}
		if event.Type == wantType {
			return event
		}
	}
}

func l3ptWatchUntilEnd(t *testing.T, watch *l3ptWatch, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		remaining := time.Until(deadline)
		if remaining <= 0 {
			watch.close()
			t.Fatalf("watch stream did not end within %s", timeout)
		}
		_, err := watch.read(t, remaining)
		if err == nil {
			continue
		}
		if errors.Is(err, io.EOF) {
			return
		}
		t.Fatalf("watch stream ended with %v, want io.EOF", err)
	}
}

func l3ptOutsideTree(t *testing.T, root string) []string {
	t.Helper()
	var entries []string
	err := filepath.WalkDir(root, func(path string, entry os.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		rel, err := filepath.Rel(root, path)
		if err != nil {
			return err
		}
		rel = filepath.ToSlash(rel)
		if rel == "." {
			return nil
		}
		first, _, _ := strings.Cut(rel, "/")
		if entry.IsDir() && (first == ".git" || first == ".merge-train") {
			return filepath.SkipDir
		}
		entries = append(entries, rel)
		return nil
	})
	if err != nil {
		t.Fatalf("walking %s: %v", root, err)
	}
	sort.Strings(entries)
	return entries
}

func l3ptDirEntries(t *testing.T, dir string) []string {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatalf("reading directory %s: %v", dir, err)
	}
	names := make([]string, 0, len(entries))
	for _, entry := range entries {
		names = append(names, entry.Name())
	}
	sort.Strings(names)
	return names
}

func l3ptReadFile(t *testing.T, path string) []byte {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("reading %s: %v", path, err)
	}
	return data
}

// TestPauseResumePauseIntakeSchedulingAndLanding checks pause intake, in-flight checks, idempotency, illegal resume codes and resume recovery.
func TestPauseResumePauseIntakeSchedulingAndLanding(t *testing.T) {
	h := l3ptStart(t,
		testkit.WithConfigOverride("train.poll-interval", time.Hour),
		testkit.WithConfigOverride("train.max-concurrent-jobs", 1),
	)
	base, ok := h.Repo().RemoteHead("main")
	if !ok {
		t.Fatal("remote main branch is missing")
	}
	h.GitHub().SetProtection("main", testkit.RequiredCheck{Context: "unit", AppID: 1})
	h.WaitIdle()

	status := l3ptGetStatus(t, h, "main")
	if status.TargetHead != base {
		t.Fatalf("initial target head = %q, want %q", status.TargetHead, base)
	}
	if paused, _, _ := l3ptPausedInfo(t, status); paused {
		t.Fatal("target is paused before any pause request")
	}

	problem := l3ptRequireProblem(t, l3ptResumeHTTP(t, h, "main", map[string]any{"requested_by": "operator-1"}), http.StatusConflict, "invalid-state")
	if !strings.Contains(strings.ToLower(problem.Title+problem.Detail), "paused") {
		t.Fatalf("resume on running target problem = %+v, want paused explanation", problem)
	}
	l3ptRequireProblem(t, l3ptResumeHTTP(t, h, "main", map[string]any{"reason": "missing caller"}), http.StatusBadRequest, "invalid-request")
	if count := l3ptCountEvents(l3ptEvents(t, h, "main"), "target_resumed"); count != 0 {
		t.Fatalf("target_resumed events after rejected resumes = %d, want 0", count)
	}

	wt := h.Repo().Worktree("pause-resume-session")
	head1 := wt.Commit("train/main/pause1", map[string]string{"pause/seg1.txt": "1\n"})
	wt.Push("train/main/pause1")
	head2 := wt.Commit("train/main/pause2", map[string]string{"pause/seg2.txt": "2\n"})
	wt.Push("train/main/pause2")
	urgentHead := wt.Commit("train/main/pause-urgent", map[string]string{"pause/urgent.txt": "urgent\n"})
	wt.Push("train/main/pause-urgent")
	rejectHead := wt.Commit("train/main/pause-rejected", map[string]string{"pause/rejected.txt": "rejected\n"})
	wt.Push("train/main/pause-rejected")
	afterHead := wt.Commit("train/main/pause-after", map[string]string{"pause/after.txt": "after\n"})
	wt.Push("train/main/pause-after")

	h.GitHub().SetChecks(head1, testkit.CheckRun{
		ID:           7101,
		Name:         "unit",
		AppID:        1,
		Status:       "in_progress",
		CheckSuiteID: 7201,
	})
	seg1 := l3ptSubmit(t, h, l3ptSubmitBody{
		Target:      "main",
		Branch:      "train/main/pause1",
		Head:        head1,
		Base:        base,
		Tag:         "pause1",
		RequestedBy: "pause-test",
	})
	if seg1.State != "accepted" {
		t.Fatalf("seg1 state = %q, want accepted", seg1.State)
	}
	h.WaitIdle()

	status = l3ptGetStatus(t, h, "main")
	segStatus1 := l3ptFindSegment(t, status, seg1.SegmentID)
	if segStatus1.State != "checking" || segStatus1.CheckPR == nil || *segStatus1.CheckPR <= 0 {
		t.Fatalf("seg1 after starting check = %+v, want checking with check_pr", segStatus1)
	}
	hosted, ok := status.Resources["hosted"]
	if !ok || hosted.Pending != 1 || hosted.Available == nil || *hosted.Available != 0 {
		t.Fatalf("hosted resources after seg1 check start = %+v, want pending=1 available=0", hosted)
	}

	seg2 := l3ptSubmit(t, h, l3ptSubmitBody{
		Target:      "main",
		Branch:      "train/main/pause2",
		Head:        head2,
		Base:        head1,
		Tag:         "pause2",
		RequestedBy: "pause-test",
	})
	if seg2.State != "accepted" {
		t.Fatalf("seg2 state = %q, want accepted", seg2.State)
	}
	h.WaitIdle()
	status = l3ptGetStatus(t, h, "main")
	segStatus2 := l3ptFindSegment(t, status, seg2.SegmentID)
	if segStatus2.State != "accepted" || segStatus2.BlockedBy != "resources" || segStatus2.CheckPR != nil {
		t.Fatalf("seg2 while waiting for capacity = %+v, want accepted blocked resources without check_pr", segStatus2)
	}

	firstPause := l3ptPauseOK(t, h, "main", "maintenance window", "operator-1")
	if firstPause.Reason != "maintenance window" || firstPause.Since.IsZero() {
		t.Fatalf("first pause = %+v, want reason and since", firstPause)
	}
	eventsAfterPause := l3ptEvents(t, h, "main")
	if count := l3ptCountEvents(eventsAfterPause, "target_paused"); count != 1 {
		t.Fatalf("target_paused events = %d, want 1", count)
	}
	l3ptFindEvent(t, eventsAfterPause, "target_paused", func(event testkit.Event) bool {
		return event.Fields["reason"] == "maintenance window" && event.Fields["requested_by"] == "operator-1"
	})
	status = l3ptGetStatus(t, h, "main")
	paused, reason, since := l3ptPausedInfo(t, status)
	if !paused || reason != "maintenance window" || !since.Equal(firstPause.Since) {
		t.Fatalf("paused status = (%t, %q, %v), want paused with reason and since %v", paused, reason, since, firstPause.Since)
	}
	cursorAfterPause := status.Cursor
	for _, segment := range []l3ptSegmentStatus{l3ptFindSegment(t, status, seg1.SegmentID), l3ptFindSegment(t, status, seg2.SegmentID)} {
		if segment.BlockedBy != "paused" {
			t.Fatalf("segment %d blocked_by = %q while paused, want paused", segment.SegmentID, segment.BlockedBy)
		}
	}

	secondPause := l3ptPauseOK(t, h, "main", "second reason", "operator-2")
	if secondPause.Reason != firstPause.Reason || !secondPause.Since.Equal(firstPause.Since) {
		t.Fatalf("repeated pause = %+v, want original since %v and reason %q", secondPause, firstPause.Since, firstPause.Reason)
	}
	eventsAfterSecondPause := l3ptEvents(t, h, "main")
	if len(eventsAfterSecondPause) != len(eventsAfterPause) {
		t.Fatalf("repeated pause changed event count from %d to %d", len(eventsAfterPause), len(eventsAfterSecondPause))
	}
	if status = l3ptGetStatus(t, h, "main"); status.Cursor != cursorAfterPause {
		t.Fatalf("cursor after repeated pause = %d, want unchanged %d", status.Cursor, cursorAfterPause)
	}

	h.GitHub().CompleteCheck(head1, 7101, "success")
	h.WaitIdle()

	status = l3ptGetStatus(t, h, "main")
	segStatus1 = l3ptFindSegment(t, status, seg1.SegmentID)
	if segStatus1.State != "passed" || segStatus1.BlockedBy != "paused" {
		t.Fatalf("in-flight seg1 while paused = %+v, want passed blocked paused", segStatus1)
	}
	segStatus2 = l3ptFindSegment(t, status, seg2.SegmentID)
	if segStatus2.State != "accepted" || segStatus2.CheckPR != nil || segStatus2.BlockedBy != "paused" {
		t.Fatalf("queued seg2 while paused = %+v, want accepted without check_pr blocked paused", segStatus2)
	}
	if status.TargetHead != base {
		t.Fatalf("target head while paused = %q, want unchanged %q", status.TargetHead, base)
	}
	if patched := l3ptRequestCount(h, http.MethodPatch, "/repos/example/project/git/refs/heads/main"); patched != 0 {
		t.Fatalf("PATCH target requests while paused = %d, want 0", patched)
	}
	if remote, ok := h.Repo().RemoteHead("main"); !ok || remote != base {
		t.Fatalf("remote main head while paused = %q (exists=%t), want %q", remote, ok, base)
	}
	if actions := l3ptActionCount(t, h, "create_check_request", "main"); actions != 1 {
		t.Fatalf("create_check_request actions while paused = %d, want only seg1 action", actions)
	}
	l3ptFindEvent(t, l3ptEvents(t, h, "main"), "segment_passed", func(event testkit.Event) bool {
		return event.SegmentID != nil && *event.SegmentID == seg1.SegmentID
	})

	cursorBeforeRejects := status.Cursor
	normalResult := l3ptSubmitHTTP(t, h, l3ptSubmitBody{
		Target:      "main",
		Branch:      "train/main/pause-rejected",
		Head:        rejectHead,
		Base:        head2,
		Tag:         "rejected",
		RequestedBy: "pause-test",
	})
	normalProblem := l3ptRequireProblem(t, normalResult, http.StatusConflict, "invalid-state")
	if !strings.Contains(strings.ToLower(normalProblem.Title+normalProblem.Detail), "paused") {
		t.Fatalf("normal submit while paused problem = %+v, want paused explanation", normalProblem)
	}
	urgentResult := l3ptSubmitHTTP(t, h, l3ptSubmitBody{
		Target:      "main",
		Branch:      "train/main/pause-urgent",
		Head:        urgentHead,
		Base:        head2,
		Tag:         "urgent",
		RequestedBy: "pause-test",
		Mode:        "urgent",
		Reason:      "hotfix",
	})
	urgentProblem := l3ptRequireProblem(t, urgentResult, http.StatusConflict, "invalid-state")
	if !strings.Contains(strings.ToLower(urgentProblem.Title+urgentProblem.Detail), "paused") {
		t.Fatalf("urgent submit while paused problem = %+v, want paused explanation", urgentProblem)
	}
	status = l3ptGetStatus(t, h, "main")
	if status.Cursor != cursorBeforeRejects || len(status.Segments) != 2 || status.NextBase != head2 {
		t.Fatalf("status after paused rejects = cursor %d (want %d), %d segments, next_base %q (want %q)",
			status.Cursor, cursorBeforeRejects, len(status.Segments), status.NextBase, head2)
	}

	resumed := l3ptResumeOK(t, h, "main", "maintenance done", "operator-1")
	if resumed.State != "running" {
		t.Fatalf("resume state = %q, want running", resumed.State)
	}
	status = l3ptGetStatus(t, h, "main")
	if paused, _, _ := l3ptPausedInfo(t, status); paused {
		t.Fatal("target still paused after resume")
	}
	l3ptFindEvent(t, l3ptEvents(t, h, "main"), "target_resumed", func(event testkit.Event) bool {
		return event.Fields["reason"] == "maintenance done" && event.Fields["requested_by"] == "operator-1"
	})

	h.WaitIdle()
	status = l3ptGetStatus(t, h, "main")
	if status.TargetHead != head1 || status.NextBase != head2 {
		t.Fatalf("status after resume tick = head %q next_base %q, want %q/%q", status.TargetHead, status.NextBase, head1, head2)
	}
	if state := l3ptSegmentState(t, h, seg1.SegmentID); state != "landed" {
		t.Fatalf("seg1 state after resume = %q, want landed", state)
	}
	if patched := l3ptRequestCount(h, http.MethodPatch, "/repos/example/project/git/refs/heads/main"); patched != 1 {
		t.Fatalf("PATCH target requests after resume = %d, want 1", patched)
	}
	if remote, ok := h.Repo().RemoteHead("main"); !ok || remote != head1 {
		t.Fatalf("remote main head after resume = %q (exists=%t), want %q", remote, ok, head1)
	}
	l3ptFindEvent(t, l3ptEvents(t, h, "main"), "segment_landed", func(event testkit.Event) bool {
		return event.SegmentID != nil && *event.SegmentID == seg1.SegmentID
	})
	if len(status.Segments) != 1 {
		t.Fatalf("open segments after seg1 landing = %d, want 1", len(status.Segments))
	}
	segStatus2 = l3ptFindSegment(t, status, seg2.SegmentID)
	if segStatus2.State != "checking" || segStatus2.CheckPR == nil || *segStatus2.CheckPR <= 0 {
		t.Fatalf("seg2 after resume = %+v, want checking with check_pr", segStatus2)
	}
	afterResumeSubmit := l3ptSubmit(t, h, l3ptSubmitBody{
		Target:      "main",
		Branch:      "train/main/pause-after",
		Head:        afterHead,
		Base:        head2,
		Tag:         "after",
		RequestedBy: "pause-test",
	})
	if afterResumeSubmit.State != "accepted" {
		t.Fatalf("normal submit after resume state = %q, want accepted", afterResumeSubmit.State)
	}
}

// TestPauseResumeKeepsBreakage checks resume reports broken while keeping breakage intact.
func TestPauseResumeKeepsBreakage(t *testing.T) {
	h := l3ptStart(t, testkit.WithConfigOverride("train.poll-interval", time.Hour))
	base, ok := h.Repo().RemoteHead("main")
	if !ok {
		t.Fatal("remote main branch is missing")
	}
	h.GitHub().SetProtection("main", testkit.RequiredCheck{Context: "unit", AppID: 1})
	h.GitHub().SetChecks(base, testkit.CheckRun{
		ID:           8201,
		Name:         "unit",
		AppID:        1,
		Status:       "completed",
		Conclusion:   "success",
		CheckSuiteID: 8202,
	})
	h.WaitIdle()
	status := l3ptGetStatus(t, h, "main")
	if broken, _ := l3ptBrokenInfo(t, status); broken {
		t.Fatal("target is broken before the target check fails")
	}

	h.GitHub().SetChecks(base, testkit.CheckRun{
		ID:           8201,
		Name:         "unit",
		AppID:        1,
		Status:       "completed",
		Conclusion:   "failure",
		CheckSuiteID: 8202,
		DetailsURL:   "https://example.test/checks/8201",
	})
	h.WaitIdle()
	status = l3ptGetStatus(t, h, "main")
	broken, brokenInfo := l3ptBrokenInfo(t, status)
	if !broken {
		t.Fatal("target breakage did not open after target check failure")
	}
	brokenSince := brokenInfo.Since
	if paused, _, _ := l3ptPausedInfo(t, status); paused {
		t.Fatal("target is paused before pause request")
	}
	l3ptFindEvent(t, l3ptEvents(t, h, "main"), "target_breakage_opened", nil)

	l3ptPauseOK(t, h, "main", "hold changes", "operator-1")
	status = l3ptGetStatus(t, h, "main")
	if paused, _, _ := l3ptPausedInfo(t, status); !paused {
		t.Fatal("target is not paused after pause request")
	}
	if broken, _ = l3ptBrokenInfo(t, status); !broken {
		t.Fatal("breakage cleared by pause")
	}

	resumed := l3ptResumeOK(t, h, "main", "resume while fixing", "operator-1")
	if resumed.State != "broken" {
		t.Fatalf("resume state while broken = %q, want broken", resumed.State)
	}
	status = l3ptGetStatus(t, h, "main")
	if paused, _, _ := l3ptPausedInfo(t, status); paused {
		t.Fatal("manual pause not cleared by resume")
	}
	broken, brokenInfo = l3ptBrokenInfo(t, status)
	if !broken {
		t.Fatal("resume cleared breakage")
	}
	if !brokenInfo.Since.Equal(brokenSince) {
		t.Fatalf("breakage since after resume = %v, want %v", brokenInfo.Since, brokenSince)
	}
	events := l3ptEvents(t, h, "main")
	if count := l3ptCountEvents(events, "target_resumed"); count != 1 {
		t.Fatalf("target_resumed events = %d, want 1", count)
	}
	if count := l3ptCountEvents(events, "target_breakage_closed"); count != 0 {
		t.Fatalf("target_breakage_closed events = %d, want 0", count)
	}

	wt := h.Repo().Worktree("pause-broken-session")
	head := wt.Commit("train/main/broken-normal", map[string]string{"pause/broken-normal.txt": "broken\n"})
	wt.Push("train/main/broken-normal")
	normalResult := l3ptSubmitHTTP(t, h, l3ptSubmitBody{
		Target:      "main",
		Branch:      "train/main/broken-normal",
		Head:        head,
		Base:        base,
		Tag:         "broken-normal",
		RequestedBy: "pause-test",
	})
	normalProblem := l3ptRequireProblem(t, normalResult, http.StatusConflict, "invalid-state")
	if !strings.Contains(strings.ToLower(normalProblem.Title+normalProblem.Detail), "broken") {
		t.Fatalf("normal submit after resume while broken problem = %+v, want broken explanation", normalProblem)
	}
}
