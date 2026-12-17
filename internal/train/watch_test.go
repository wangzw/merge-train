package train

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"reflect"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"gorm.io/gorm"

	"github.com/wangzw/merge-train/internal/github"
)

var watchTestGinMode sync.Once

func setWatchTestGinMode() {
	watchTestGinMode.Do(func() { gin.SetMode(gin.TestMode) })
}

func watchTestContext(t *testing.T) (context.Context, context.CancelFunc) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), testHangTimeout)
	t.Cleanup(cancel)
	return ctx, cancel
}

func newWatchTestEnv(t *testing.T, configure func(*Config, *fakeGitHub)) (*actorTestEnv, *targetActor) {
	t.Helper()
	env := newActorTestEnv(t, func(cfg *Config, gh *fakeGitHub) {
		gh.setBranch("main", "head-0")
		if configure != nil {
			configure(cfg, gh)
		}
	})
	env.start(t)
	actor := env.defaultActor(t)
	return env, actor
}

type watchFrame struct {
	Event string
	Data  string
}

func readWatchFrame(r *bufio.Reader) (watchFrame, error) {
	var frame watchFrame
	var dataLines []string
	sawField := false
	for {
		line, err := r.ReadString('\n')
		if err != nil {
			return watchFrame{}, err
		}
		line = strings.TrimSuffix(line, "\n")
		line = strings.TrimSuffix(line, "\r")
		if line == "" {
			if !sawField {
				return watchFrame{}, errors.New("empty SSE frame")
			}
			break
		}
		if strings.HasPrefix(line, ":") {
			return watchFrame{}, fmt.Errorf("unexpected SSE comment: %q", line)
		}
		field, value, ok := strings.Cut(line, ":")
		if !ok {
			return watchFrame{}, fmt.Errorf("malformed SSE line: %q", line)
		}
		value = strings.TrimPrefix(value, " ")
		sawField = true
		switch field {
		case "event":
			if frame.Event != "" {
				return watchFrame{}, errors.New("duplicate SSE event field")
			}
			frame.Event = value
		case "data":
			dataLines = append(dataLines, value)
		default:
			return watchFrame{}, fmt.Errorf("unexpected SSE field %q", field)
		}
	}
	frame.Data = strings.Join(dataLines, "\n")
	return frame, nil
}

func readWatchMessageFrame(t *testing.T, r *bufio.Reader) watchFrame {
	t.Helper()
	frame, err := readWatchFrame(r)
	if err != nil {
		t.Fatalf("reading watch frame: %v", err)
	}
	if frame.Event != watchEventName {
		t.Fatalf("watch frame event = %q, want %q", frame.Event, watchEventName)
	}
	return frame
}

func readWatchEnd(t *testing.T, r *bufio.Reader) []watchFrame {
	t.Helper()
	var frames []watchFrame
	for {
		frame, err := readWatchFrame(r)
		if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
			return frames
		}
		if err != nil {
			t.Fatalf("reading watch stream to end: %v", err)
		}
		if frame.Event != watchEventName {
			t.Fatalf("watch frame event = %q, want %q", frame.Event, watchEventName)
		}
		frames = append(frames, frame)
	}
}

type watchReadyData struct {
	Type       string    `json:"type"`
	Target     string    `json:"target"`
	Cursor     int64     `json:"cursor"`
	ObservedAt time.Time `json:"observed_at"`
}

func decodeWatchReady(t *testing.T, frame watchFrame) watchReadyData {
	t.Helper()
	var raw map[string]json.RawMessage
	if err := json.Unmarshal([]byte(frame.Data), &raw); err != nil {
		t.Fatalf("decoding ready data %q: %v", frame.Data, err)
	}
	for _, key := range []string{"type", "target", "cursor", "observed_at"} {
		if _, ok := raw[key]; !ok {
			t.Errorf("ready data %s lacks %q", frame.Data, key)
		}
	}
	if len(raw) != 4 {
		t.Errorf("ready data keys = %d, want 4: %s", len(raw), frame.Data)
	}
	var ready watchReadyData
	if err := json.Unmarshal([]byte(frame.Data), &ready); err != nil {
		t.Fatalf("decoding ready data %q: %v", frame.Data, err)
	}
	if ready.Type != "ready" {
		t.Fatalf("ready type = %q, want ready", ready.Type)
	}
	return ready
}

func decodeWatchEvent(t *testing.T, frame watchFrame) Event {
	t.Helper()
	var raw map[string]json.RawMessage
	if err := json.Unmarshal([]byte(frame.Data), &raw); err != nil {
		t.Fatalf("decoding event data %q: %v", frame.Data, err)
	}
	for _, key := range []string{"id", "type", "at", "target", "schema_version"} {
		if _, ok := raw[key]; !ok {
			t.Errorf("event data %s lacks %q", frame.Data, key)
		}
	}
	var event Event
	if err := json.Unmarshal([]byte(frame.Data), &event); err != nil {
		t.Fatalf("decoding event data %q: %v", frame.Data, err)
	}
	if event.SchemaVersion != storeEventSchemaVersion {
		t.Errorf("event schema_version = %d, want %d", event.SchemaVersion, storeEventSchemaVersion)
	}
	return event
}

type watchTestServer struct {
	server *httptest.Server
	done   chan struct{}
}

func newWatchTestServer(t *testing.T, handler gin.HandlerFunc) *watchTestServer {
	t.Helper()
	setWatchTestGinMode()
	router := gin.New()
	done := make(chan struct{}, 64)
	router.GET("/api/v1/trains/:target/watch", func(c *gin.Context) {
		defer func() { done <- struct{}{} }()
		handler(c)
	})
	srv := httptest.NewServer(router)
	t.Cleanup(func() {
		srv.CloseClientConnections()
		srv.Close()
	})
	return &watchTestServer{server: srv, done: done}
}

func (s *watchTestServer) openRequest(ctx context.Context, pathTarget string) (*http.Response, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, s.server.URL+"/api/v1/trains/"+pathTarget+"/watch", nil)
	if err != nil {
		return nil, err
	}
	return s.server.Client().Do(req)
}

func (s *watchTestServer) open(t *testing.T, ctx context.Context, pathTarget string) *http.Response {
	t.Helper()
	resp, err := s.openRequest(ctx, pathTarget)
	if err != nil {
		t.Fatalf("opening watch stream: %v", err)
	}
	return resp
}

func (s *watchTestServer) waitDone(t *testing.T) {
	t.Helper()
	waitForWatchDone(t, s.done)
}

func waitForWatchDone(t *testing.T, ch <-chan struct{}) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(testHangTimeout):
		t.Fatal("timed out waiting for watch handler to finish")
	}
}

func newWatchTestEngine(handler gin.HandlerFunc) *gin.Engine {
	setWatchTestGinMode()
	router := gin.New()
	router.GET("/api/v1/trains/:target/watch", handler)
	return router
}

func runWatchDirect(t *testing.T, engine *gin.Engine, ctx context.Context, targetPath string, w http.ResponseWriter) <-chan struct{} {
	t.Helper()
	req := httptest.NewRequest(http.MethodGet, "/api/v1/trains/"+targetPath+"/watch", nil).WithContext(ctx)
	done := make(chan struct{})
	go func() {
		defer close(done)
		engine.ServeHTTP(w, req)
	}()
	return done
}

func actorWatchCount(actor *targetActor) int {
	actor.mu.Lock()
	defer actor.mu.Unlock()
	return len(actor.watchers)
}

func waitForActorWatchCount(t *testing.T, actor *targetActor, want int) {
	t.Helper()
	deadline := time.Now().Add(testHangTimeout)
	for {
		actor.mu.Lock()
		got := len(actor.watchers)
		ch := actor.change
		actor.mu.Unlock()
		if got == want {
			return
		}
		remaining := time.Until(deadline)
		if remaining <= 0 {
			t.Fatalf("timed out waiting for %d watchers, got %d", want, got)
		}
		select {
		case <-ch:
		case <-time.After(remaining):
			t.Fatalf("timed out waiting for %d watchers, got %d", want, got)
		}
	}
}

func waitForGoroutineGone(t *testing.T, frame string) {
	t.Helper()
	deadline := time.Now().Add(testHangTimeout)
	for {
		if goroutineFrameCount(frame) == 0 {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("goroutine frame %q still present", frame)
		}
		runtime.Gosched()
	}
}

func commitWatchEvent(t *testing.T, actor *targetActor, draft EventDraft) Event {
	t.Helper()
	events := commitWatchBatch(t, actor, []EventDraft{draft})
	return events[0]
}

func commitWatchBatch(t *testing.T, actor *targetActor, drafts []EventDraft) []Event {
	t.Helper()
	result, err := actor.commit(context.Background(), func(_ *gorm.DB, b *eventBatch) error {
		for _, draft := range drafts {
			b.Add(draft)
		}
		return nil
	})
	if err != nil {
		t.Fatalf("committing watch events: %v", err)
	}
	if len(result.Events) != len(drafts) {
		t.Fatalf("commit returned %d events, want %d", len(result.Events), len(drafts))
	}
	return result.Events
}

func watchEventDraft(typ, target string, at time.Time, marker string) EventDraft {
	switch typ {
	case "segment_accepted":
		return EventDraft{
			Type: typ,
			At:   at,
			Payload: SegmentAcceptedPayload{
				Target:        target,
				SchemaVersion: storeEventSchemaVersion,
				SegmentID:     11,
				Kind:          "normal",
				Branch:        "merge/" + marker,
				Base:          "base-" + marker,
				Head:          "head-" + marker,
				Tag:           "tag-" + marker,
				RequestedBy:   "tester",
			},
		}
	case "segment_voided":
		return EventDraft{
			Type: typ,
			At:   at,
			Payload: SegmentVoidedPayload{
				Target:        target,
				SchemaVersion: storeEventSchemaVersion,
				SegmentID:     12,
				Branch:        "merge/" + marker,
				Head:          "head-" + marker,
				Reason:        "cancelled",
				ReasonDetail:  marker,
				By:            "tester",
				NextBase:      "base-" + marker,
			},
		}
	case "target_paused":
		return EventDraft{
			Type: typ,
			At:   at,
			Payload: TargetPausedPayload{
				Target:        target,
				SchemaVersion: storeEventSchemaVersion,
				Since:         at,
				Reason:        marker,
				RequestedBy:   "tester",
			},
		}
	case "target_resumed":
		return EventDraft{
			Type: typ,
			At:   at,
			Payload: TargetResumedPayload{
				Target:        target,
				SchemaVersion: storeEventSchemaVersion,
				Since:         at,
				Reason:        marker,
				RequestedBy:   "tester",
			},
		}
	default:
		return EventDraft{
			Type: typ,
			At:   at,
			Payload: TargetPausedPayload{
				Target:        target,
				SchemaVersion: storeEventSchemaVersion,
				Since:         at,
				Reason:        marker,
				RequestedBy:   "tester",
			},
		}
	}
}

func assertWatchProblem(t *testing.T, resp *http.Response, wantStatus int, wantType string) map[string]any {
	t.Helper()
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != wantStatus {
		t.Fatalf("status = %d, want %d", resp.StatusCode, wantStatus)
	}
	if got := resp.Header.Get("Content-Type"); got != "application/problem+json" {
		t.Errorf("Content-Type = %q, want application/problem+json", got)
	}
	if got := resp.Header.Get("Content-Type"); strings.Contains(got, "text/event-stream") {
		t.Errorf("problem Content-Type unexpectedly advertises event stream: %q", got)
	}
	if got := resp.Header.Get("Cache-Control"); got == "no-store" {
		t.Errorf("problem response carries SSE Cache-Control: no-store")
	}
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("reading problem body: %v", err)
	}
	if strings.Contains(string(body), "event:") {
		t.Errorf("problem body contains SSE framing: %q", body)
	}
	var doc map[string]any
	if err := json.Unmarshal(body, &doc); err != nil {
		t.Fatalf("decoding problem body %q: %v", body, err)
	}
	if got := doc["type"]; got != wantType {
		t.Errorf("problem type = %v, want %q", got, wantType)
	}
	if got, ok := doc["status"].(float64); !ok || int(got) != wantStatus {
		t.Errorf("problem status = %v, want %d", doc["status"], wantStatus)
	}
	if detail, _ := doc["detail"].(string); detail == "" {
		t.Errorf("problem detail is empty: %s", body)
	}
	return doc
}

type blockingResponseWriter struct {
	mu          sync.Mutex
	header      http.Header
	status      int
	wroteHeader bool
	allowWrites int
	writes      int
	buf         bytes.Buffer

	blockedCh   chan struct{}
	blockOnce   sync.Once
	unblockCh   chan struct{}
	unblockOnce sync.Once
	wroteCh     chan struct{}
}

func newBlockingResponseWriter(allowWrites int) *blockingResponseWriter {
	return &blockingResponseWriter{
		header:      make(http.Header),
		allowWrites: allowWrites,
		blockedCh:   make(chan struct{}),
		unblockCh:   make(chan struct{}),
		wroteCh:     make(chan struct{}, 128),
	}
}

func (w *blockingResponseWriter) Header() http.Header {
	return w.header
}

func (w *blockingResponseWriter) WriteHeader(code int) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if !w.wroteHeader {
		w.wroteHeader = true
		w.status = code
	}
}

func (w *blockingResponseWriter) Write(p []byte) (int, error) {
	w.mu.Lock()
	w.writes++
	if w.writes <= w.allowWrites {
		n, err := w.buf.Write(p)
		w.mu.Unlock()
		select {
		case w.wroteCh <- struct{}{}:
		default:
		}
		return n, err
	}
	w.mu.Unlock()
	w.blockOnce.Do(func() { close(w.blockedCh) })
	<-w.unblockCh
	return 0, errors.New("watch stream write interrupted")
}

func (w *blockingResponseWriter) Flush() {}

func (w *blockingResponseWriter) SetWriteDeadline(deadline time.Time) error {
	if !deadline.IsZero() {
		w.unblockOnce.Do(func() { close(w.unblockCh) })
	}
	return nil
}

func (w *blockingResponseWriter) waitBlocked(t *testing.T) {
	t.Helper()
	select {
	case <-w.blockedCh:
	case <-time.After(testHangTimeout):
		t.Fatal("timed out waiting for watch write to block")
	}
}

func (w *blockingResponseWriter) waitWrites(t *testing.T, want int) {
	t.Helper()
	for i := 0; i < want; i++ {
		select {
		case <-w.wroteCh:
		case <-time.After(testHangTimeout):
			t.Fatalf("timed out waiting for write %d", i+1)
		}
	}
}

func (w *blockingResponseWriter) body() string {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.buf.String()
}

func (w *blockingResponseWriter) statusCode() int {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.status
}

func (w *blockingResponseWriter) writeCalls() int {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.writes
}

func (w *blockingResponseWriter) wasInterrupted() bool {
	select {
	case <-w.unblockCh:
		return true
	default:
		return false
	}
}

type failingResponseWriter struct {
	mu          sync.Mutex
	header      http.Header
	status      int
	wroteHeader bool
	allowWrites int
	writes      int
	buf         bytes.Buffer
}

func newFailingResponseWriter(allowWrites int) *failingResponseWriter {
	return &failingResponseWriter{header: make(http.Header), allowWrites: allowWrites}
}

func (w *failingResponseWriter) Header() http.Header {
	return w.header
}

func (w *failingResponseWriter) WriteHeader(code int) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if !w.wroteHeader {
		w.wroteHeader = true
		w.status = code
	}
}

func (w *failingResponseWriter) Write(p []byte) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.writes++
	if w.writes > w.allowWrites {
		return 0, errors.New("watch stream write failed")
	}
	return w.buf.Write(p)
}

func (w *failingResponseWriter) Flush() {}

func (w *failingResponseWriter) SetWriteDeadline(time.Time) error { return nil }

func (w *failingResponseWriter) body() string {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.buf.String()
}

func (w *failingResponseWriter) writeCalls() int {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.writes
}

// TestWatchSSEHeadersReadyAndBaseline checks the SSE headers, status and ready frame baseline fields.
func TestWatchSSEHeadersReadyAndBaseline(t *testing.T) {
	env, actor := newWatchTestEnv(t, nil)
	before := commitWatchEvent(t, actor, watchEventDraft("target_paused", "main", env.now, "before-watch"))

	ctx, cancel := watchTestContext(t)
	srv := newWatchTestServer(t, newWatchHandler(env.svc))
	resp := srv.open(t, ctx, "main")
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, want 200", resp.StatusCode)
	}
	if got := resp.Header.Get("Content-Type"); got != "text/event-stream" {
		t.Errorf("Content-Type = %q, want text/event-stream", got)
	}
	if got := resp.Header.Get("Cache-Control"); got != "no-store" {
		t.Errorf("Cache-Control = %q, want no-store", got)
	}
	reader := bufio.NewReader(resp.Body)
	ready := decodeWatchReady(t, readWatchMessageFrame(t, reader))
	if ready.Target != "main" {
		t.Errorf("ready target = %q, want main", ready.Target)
	}
	if ready.Cursor != before.ID {
		t.Errorf("ready cursor = %d, want baseline %d", ready.Cursor, before.ID)
	}
	if !ready.ObservedAt.Equal(env.now) {
		t.Errorf("ready observed_at = %v, want %v", ready.ObservedAt, env.now)
	}

	after := commitWatchEvent(t, actor, watchEventDraft("target_resumed", "main", env.now.Add(time.Second), "after-ready"))
	frame := readWatchMessageFrame(t, reader)
	event := decodeWatchEvent(t, frame)
	if event.ID != after.ID {
		t.Fatalf("first event id = %d, want %d (pre-ready event %d must not be pushed)", event.ID, after.ID, before.ID)
	}
	if event.Type != "target_resumed" || event.Target != "main" {
		t.Errorf("event = %+v, want target_resumed on main", event)
	}
	stored, err := env.svc.store.eventsAfter(env.db, env.repo, "main", 0, 0, 0)
	if err != nil {
		t.Fatalf("loading stored events: %v", err)
	}
	if len(stored) != 2 || stored[1].ID != after.ID {
		t.Fatalf("stored events = %+v, want before and after", stored)
	}
	wantJSON, err := json.Marshal(stored[1])
	if err != nil {
		t.Fatalf("marshaling stored event: %v", err)
	}
	if frame.Data != string(wantJSON) {
		t.Errorf("event frame data = %s, want %s", frame.Data, wantJSON)
	}

	cancel()
	_ = resp.Body.Close()
	srv.waitDone(t)
	waitForActorWatchCount(t, actor, 0)
	waitForGoroutineGone(t, "writeWatchStream")
}

// TestWatchEventFramesMatchEventsAndOrder checks watch event frames match train.events objects and event order.
func TestWatchEventFramesMatchEventsAndOrder(t *testing.T) {
	env, actor := newWatchTestEnv(t, nil)
	ctx, cancel := watchTestContext(t)
	srv := newWatchTestServer(t, newWatchHandler(env.svc))
	resp := srv.open(t, ctx, "main")
	reader := bufio.NewReader(resp.Body)
	ready := decodeWatchReady(t, readWatchMessageFrame(t, reader))
	if ready.Cursor != 0 {
		t.Fatalf("ready cursor = %d, want 0", ready.Cursor)
	}

	drafts := []EventDraft{
		watchEventDraft("segment_accepted", "main", env.now.Add(time.Second), "accepted"),
		watchEventDraft("segment_voided", "main", env.now.Add(2*time.Second), "cancelled"),
		watchEventDraft("target_paused", "main", env.now.Add(3*time.Second), "maintenance"),
	}
	committed := commitWatchBatch(t, actor, drafts)
	if len(committed) != len(drafts) {
		t.Fatalf("committed %d events, want %d", len(committed), len(drafts))
	}
	stored, err := env.svc.store.eventsAfter(env.db, env.repo, "main", 0, 0, 0)
	if err != nil {
		t.Fatalf("loading stored events: %v", err)
	}
	if len(stored) != len(drafts) {
		t.Fatalf("stored events = %d, want %d", len(stored), len(drafts))
	}

	var previousID int64
	for i, want := range stored {
		frame := readWatchMessageFrame(t, reader)
		if frame.Data != mustMarshalWatch(t, want) {
			t.Errorf("frame %d data = %s, want %s", i, frame.Data, mustMarshalWatch(t, want))
		}
		event := decodeWatchEvent(t, frame)
		if event.ID != committed[i].ID || event.ID != want.ID {
			t.Errorf("frame %d id = %d, want %d", i, event.ID, want.ID)
		}
		if event.ID <= previousID {
			t.Errorf("frame %d id = %d is not after previous %d", i, event.ID, previousID)
		}
		previousID = event.ID
		if event.Type != drafts[i].Type || event.Target != "main" {
			t.Errorf("frame %d type/target = %q/%q, want %q/main", i, event.Type, event.Target, drafts[i].Type)
		}
	}
	frameAccepted := readStoredFrameData(t, stored[0], drafts[0], "segment_accepted")
	if frameAccepted.Branch != "merge/accepted" || frameAccepted.SegmentID != 11 || frameAccepted.RequestedBy != "tester" {
		t.Errorf("accepted event payload = %+v", frameAccepted)
	}
	frameVoided := readStoredFrameData(t, stored[1], drafts[1], "segment_voided")
	if frameVoided.Reason != "cancelled" || frameVoided.ReasonDetail != "cancelled" || frameVoided.NextBase != "base-cancelled" {
		t.Errorf("voided event payload = %+v", frameVoided)
	}
	framePaused := readStoredFrameData(t, stored[2], drafts[2], "target_paused")
	if framePaused.Reason != "maintenance" || framePaused.RequestedBy != "tester" || !framePaused.Since.Equal(env.now.Add(3*time.Second)) {
		t.Errorf("paused event payload = %+v", framePaused)
	}

	cancel()
	_ = resp.Body.Close()
	srv.waitDone(t)
	waitForActorWatchCount(t, actor, 0)
	waitForGoroutineGone(t, "writeWatchStream")
}

// TestWatchEventFramesIncludeZeroValuePayloadFields checks watch frames include documented empty strings, arrays, false and zero fields.
func TestWatchEventFramesIncludeZeroValuePayloadFields(t *testing.T) {
	env, actor := newWatchTestEnv(t, nil)
	ctx, cancel := watchTestContext(t)
	srv := newWatchTestServer(t, newWatchHandler(env.svc))
	resp := srv.open(t, ctx, "main")
	reader := bufio.NewReader(resp.Body)
	ready := decodeWatchReady(t, readWatchMessageFrame(t, reader))
	if ready.Cursor != 0 {
		t.Fatalf("ready cursor = %d, want 0", ready.Cursor)
	}

	at := env.now
	drafts := []EventDraft{
		{
			Type: "segment_voided", At: at,
			Payload: SegmentVoidedPayload{
				Target: "main", SchemaVersion: 1, SegmentID: 31,
				Branch: "train/main/31", Head: "head-31", Reason: "superseded",
				ReasonDetail: "", By: "system", NextBase: "head-30",
			},
		},
		{
			Type: "target_missing", At: at.Add(time.Second),
			Payload: TargetMissingPayload{
				Target: "main", SchemaVersion: 1, LastHead: "", VoidedSegments: nil,
			},
		},
		{
			Type: "target_changed_externally", At: at.Add(2 * time.Second),
			Payload: TargetChangedExternallyPayload{
				Target: "main", SchemaVersion: 1, PreviousHead: "old-head", NewHead: "new-head",
				VoidedSegments: nil,
			},
		},
		{
			Type: "segment_accepted", At: at.Add(3 * time.Second),
			Payload: SegmentAcceptedPayload{
				Target: "main", SchemaVersion: 1, SegmentID: 32, Kind: "urgent",
				Branch: "train/main/32", Base: "new-head", Head: "head-32",
				Tag: "", RequestedBy: "operator", Reason: "hotfix", VoidedSegments: nil,
			},
		},
		{
			Type: "segment_passed", At: at.Add(4 * time.Second),
			Payload: SegmentPassedPayload{
				Target: "main", SchemaVersion: 1, SegmentID: 33,
				RunIDs: nil, AcceptedFailure: false, Reason: "",
			},
		},
		{
			Type: "segment_landed", At: at.Add(5 * time.Second),
			Payload: SegmentLandedPayload{
				Target: "main", SchemaVersion: 1, SegmentID: 34,
				Base: "new-head", Head: "head-32", LandedAt: at.Add(time.Minute), DurationSeconds: 0,
			},
		},
		{
			Type: "segment_failed", At: at.Add(6 * time.Second),
			Payload: SegmentFailedPayload{
				Target: "main", SchemaVersion: 1, SegmentID: 35, RunIDs: nil,
				Failure: FailureEvidence{
					Checks: []FailureCheck{}, DiffFiles: []string{}, DiffFileCount: 0, Attempts: 0,
				},
			},
		},
	}
	committed := commitWatchBatch(t, actor, drafts)
	byType := make(map[string]map[string]any, len(drafts))
	for i := range drafts {
		frame := readWatchMessageFrame(t, reader)
		event := decodeWatchEvent(t, frame)
		if event.ID != committed[i].ID {
			t.Errorf("frame %d id = %d, want %d", i, event.ID, committed[i].ID)
		}
		var fields map[string]any
		if err := json.Unmarshal([]byte(frame.Data), &fields); err != nil {
			t.Fatalf("decoding frame %d data %s: %v", i, frame.Data, err)
		}
		typ, _ := fields["type"].(string)
		byType[typ] = fields
	}
	assertField := func(typ, key string, want any) {
		t.Helper()
		fields, ok := byType[typ]
		if !ok {
			t.Errorf("watch stream lacks %s event frame", typ)
			return
		}
		got, ok := fields[key]
		if !ok {
			t.Errorf("%s watch frame lacks %q: %v", typ, key, fields)
			return
		}
		if !reflect.DeepEqual(got, want) {
			t.Errorf("%s watch frame %s = %#v, want %#v: %v", typ, key, got, want, fields)
		}
	}
	assertField("segment_voided", "reason_detail", "")
	assertField("target_missing", "last_head", "")
	assertField("target_missing", "voided_segments", []any{})
	assertField("target_changed_externally", "voided_segments", []any{})
	assertField("segment_accepted", "voided_segments", []any{})
	assertField("segment_accepted", "reason", "hotfix")
	assertField("segment_passed", "accepted_failure", false)
	assertField("segment_passed", "run_ids", []any{})
	assertField("segment_passed", "reason", "")
	assertField("segment_landed", "duration_seconds", float64(0))
	assertField("segment_failed", "run_ids", []any{})

	cancel()
	_ = resp.Body.Close()
	srv.waitDone(t)
	waitForActorWatchCount(t, actor, 0)
	waitForGoroutineGone(t, "writeWatchStream")
}

func mustMarshalWatch(t *testing.T, event Event) string {
	t.Helper()
	encoded, err := json.Marshal(event)
	if err != nil {
		t.Fatalf("marshaling event: %v", err)
	}
	return string(encoded)
}

func readStoredFrameData(t *testing.T, stored Event, draft EventDraft, wantType string) Event {
	t.Helper()
	if stored.Type != wantType || draft.Type != wantType {
		t.Fatalf("event type = %q, draft = %q, want %q", stored.Type, draft.Type, wantType)
	}
	return stored
}

// TestWatchBaselineCommitBeforeSubscribeNotPushed checks events committed before subscription are not pushed.
func TestWatchBaselineCommitBeforeSubscribeNotPushed(t *testing.T) {
	env, actor := newWatchTestEnv(t, nil)
	ctx, cancel := watchTestContext(t)
	srv := newWatchTestServer(t, newWatchHandler(env.svc))

	started := make(chan struct{})
	release := make(chan struct{})
	blockDone := make(chan error, 1)
	go func() {
		blockDone <- actor.run(context.Background(), func() error {
			close(started)
			<-release
			return nil
		})
	}()
	select {
	case <-started:
	case <-time.After(testHangTimeout):
		t.Fatal("blocking actor task did not start")
	}

	earlyCh := make(chan Event, 1)
	earlyErr := make(chan error, 1)
	go func() {
		result, err := actor.commit(context.Background(), func(_ *gorm.DB, b *eventBatch) error {
			b.Add(watchEventDraft("target_paused", "main", env.now, "early"))
			return nil
		})
		if err != nil {
			earlyErr <- err
			return
		}
		earlyCh <- result.Events[0]
	}()
	waitForActorPending(t, actor, 2)

	respCh := make(chan *http.Response, 1)
	respErr := make(chan error, 1)
	go func() {
		resp, err := srv.openRequest(ctx, "main")
		if err != nil {
			respErr <- err
			return
		}
		respCh <- resp
	}()
	waitForActorPending(t, actor, 3)
	close(release)

	if err := <-blockDone; err != nil {
		t.Fatalf("blocking actor task: %v", err)
	}
	var early Event
	select {
	case early = <-earlyCh:
	case err := <-earlyErr:
		t.Fatalf("early commit: %v", err)
	}
	var resp *http.Response
	select {
	case resp = <-respCh:
	case err := <-respErr:
		t.Fatalf("opening watch: %v", err)
	}
	reader := bufio.NewReader(resp.Body)
	ready := decodeWatchReady(t, readWatchMessageFrame(t, reader))
	if ready.Cursor != early.ID {
		t.Fatalf("ready cursor = %d, want early event %d", ready.Cursor, early.ID)
	}

	sentinel := commitWatchEvent(t, actor, watchEventDraft("target_resumed", "main", env.now.Add(time.Second), "sentinel"))
	frame := readWatchMessageFrame(t, reader)
	event := decodeWatchEvent(t, frame)
	if event.ID != sentinel.ID {
		t.Fatalf("first pushed event = %d, want sentinel %d; early event %d was pushed", event.ID, sentinel.ID, early.ID)
	}

	cancel()
	_ = resp.Body.Close()
	srv.waitDone(t)
	waitForActorWatchCount(t, actor, 0)
	waitForGoroutineGone(t, "writeWatchStream")
}

// TestWatchSubscribeBeforeCommitDeliveredAfterReady checks a commit after subscription is delivered once after the ready frame.
func TestWatchSubscribeBeforeCommitDeliveredAfterReady(t *testing.T) {
	env, actor := newWatchTestEnv(t, nil)
	ctx, cancel := watchTestContext(t)
	srv := newWatchTestServer(t, newWatchHandler(env.svc))

	started := make(chan struct{})
	release := make(chan struct{})
	blockDone := make(chan error, 1)
	go func() {
		blockDone <- actor.run(context.Background(), func() error {
			close(started)
			<-release
			return nil
		})
	}()
	select {
	case <-started:
	case <-time.After(testHangTimeout):
		t.Fatal("blocking actor task did not start")
	}

	respCh := make(chan *http.Response, 1)
	respErr := make(chan error, 1)
	go func() {
		resp, err := srv.openRequest(ctx, "main")
		if err != nil {
			respErr <- err
			return
		}
		respCh <- resp
	}()
	waitForActorPending(t, actor, 2)

	eventCh := make(chan Event, 1)
	eventErr := make(chan error, 1)
	go func() {
		result, err := actor.commit(context.Background(), func(_ *gorm.DB, b *eventBatch) error {
			b.Add(watchEventDraft("segment_accepted", "main", env.now, "after-ready"))
			return nil
		})
		if err != nil {
			eventErr <- err
			return
		}
		eventCh <- result.Events[0]
	}()
	waitForActorPending(t, actor, 3)
	close(release)

	if err := <-blockDone; err != nil {
		t.Fatalf("blocking actor task: %v", err)
	}
	var resp *http.Response
	select {
	case resp = <-respCh:
	case err := <-respErr:
		t.Fatalf("opening watch: %v", err)
	}
	reader := bufio.NewReader(resp.Body)
	ready := decodeWatchReady(t, readWatchMessageFrame(t, reader))
	if ready.Cursor != 0 {
		t.Fatalf("ready cursor = %d, want 0", ready.Cursor)
	}
	var pushed Event
	select {
	case pushed = <-eventCh:
	case err := <-eventErr:
		t.Fatalf("commit: %v", err)
	}
	frame := readWatchMessageFrame(t, reader)
	event := decodeWatchEvent(t, frame)
	if event.ID != pushed.ID || event.Type != "segment_accepted" {
		t.Fatalf("event frame = %+v, want committed event %+v", event, pushed)
	}

	sentinel := commitWatchEvent(t, actor, watchEventDraft("target_paused", "main", env.now.Add(time.Second), "sentinel"))
	next := decodeWatchEvent(t, readWatchMessageFrame(t, reader))
	if next.ID != sentinel.ID {
		t.Fatalf("second event id = %d, want sentinel %d", next.ID, sentinel.ID)
	}

	cancel()
	_ = resp.Body.Close()
	srv.waitDone(t)
	waitForActorWatchCount(t, actor, 0)
	waitForGoroutineGone(t, "writeWatchStream")
}

// TestWatchConcurrentCommitsDeliveredOnceInOrder checks concurrent commits reach a watcher once and in order.
func TestWatchConcurrentCommitsDeliveredOnceInOrder(t *testing.T) {
	env, actor := newWatchTestEnv(t, nil)
	ctx, cancel := watchTestContext(t)
	srv := newWatchTestServer(t, newWatchHandler(env.svc))
	resp := srv.open(t, ctx, "main")
	reader := bufio.NewReader(resp.Body)
	ready := decodeWatchReady(t, readWatchMessageFrame(t, reader))
	if ready.Cursor != 0 {
		t.Fatalf("ready cursor = %d, want 0", ready.Cursor)
	}

	const writers = 12
	var wg sync.WaitGroup
	errCh := make(chan error, writers)
	for i := 0; i < writers; i++ {
		wg.Add(1)
		go func(index int) {
			defer wg.Done()
			draft := watchEventDraft("target_paused", "main", env.now.Add(time.Duration(index)*time.Millisecond), fmt.Sprintf("writer-%d", index))
			if _, err := actor.commit(context.Background(), func(_ *gorm.DB, b *eventBatch) error {
				b.Add(draft)
				return nil
			}); err != nil {
				errCh <- err
			}
		}(i)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatalf("concurrent commit: %v", err)
	}
	sentinel := commitWatchEvent(t, actor, watchEventDraft("target_resumed", "main", env.now.Add(time.Second), "sentinel"))

	stored, err := env.svc.store.eventsAfter(env.db, env.repo, "main", ready.Cursor, 0, 0)
	if err != nil {
		t.Fatalf("loading stored events: %v", err)
	}
	if len(stored) != writers+1 {
		t.Fatalf("stored events after baseline = %d, want %d", len(stored), writers+1)
	}
	seen := make(map[int64]int, len(stored))
	var previousID int64
	for i, want := range stored {
		frame := readWatchMessageFrame(t, reader)
		event := decodeWatchEvent(t, frame)
		if event.ID != want.ID {
			t.Errorf("frame %d id = %d, want %d", i, event.ID, want.ID)
		}
		if event.ID <= previousID {
			t.Errorf("frame %d id = %d not increasing after %d", i, event.ID, previousID)
		}
		previousID = event.ID
		seen[event.ID]++
	}
	for id, count := range seen {
		if count != 1 {
			t.Errorf("event %d delivered %d times, want once", id, count)
		}
	}
	if seen[sentinel.ID] != 1 {
		t.Errorf("sentinel %d delivered %d times, want once", sentinel.ID, seen[sentinel.ID])
	}

	cancel()
	_ = resp.Body.Close()
	srv.waitDone(t)
	waitForActorWatchCount(t, actor, 0)
	waitForGoroutineGone(t, "writeWatchStream")
}

// TestWatchPathDecodeAndAutoRegister checks ~ in the path decodes to / and an allowed target auto-registers.
func TestWatchPathDecodeAndAutoRegister(t *testing.T) {
	env := newActorTestEnv(t, func(_ *Config, gh *fakeGitHub) {
		gh.setBranch("integ/release-1", "head-rel")
	})
	env.start(t)
	ctx, cancel := watchTestContext(t)
	srv := newWatchTestServer(t, newWatchHandler(env.svc))

	resp := srv.open(t, ctx, "integ~release-1")
	reader := bufio.NewReader(resp.Body)
	ready := decodeWatchReady(t, readWatchMessageFrame(t, reader))
	if ready.Target != "integ/release-1" {
		t.Fatalf("ready target = %q, want integ/release-1", ready.Target)
	}
	if ready.Cursor != 0 {
		t.Errorf("ready cursor = %d, want 0", ready.Cursor)
	}
	if !ready.ObservedAt.Equal(env.now) {
		t.Errorf("ready observed_at = %v, want %v", ready.ObservedAt, env.now)
	}
	if calls := env.gh.branchHeadCallCount("integ/release-1"); calls != 1 {
		t.Errorf("BranchHead calls for decoded target = %d, want 1", calls)
	}
	if calls := env.gh.branchHeadCallCount("integ~release-1"); calls != 0 {
		t.Errorf("BranchHead called with encoded target %d times", calls)
	}
	row, found, err := env.svc.store.targetByKey(env.db, env.repo, "integ/release-1")
	if err != nil || !found {
		t.Fatalf("auto-registered target missing: found=%v err=%v", found, err)
	}
	if row.TargetHead != "head-rel" || row.NextBase != "head-rel" || row.LastLandedHead != "head-rel" {
		t.Errorf("auto-registered baseline = %q/%q/%q, want head-rel", row.TargetHead, row.NextBase, row.LastLandedHead)
	}
	actor, ok := env.svc.actorByTarget("integ/release-1")
	if !ok || actor == nil {
		t.Fatal("auto-registered target actor missing")
	}
	event := commitWatchEvent(t, actor, watchEventDraft("target_paused", "integ/release-1", env.now.Add(time.Second), "pause"))
	frame := readWatchMessageFrame(t, reader)
	decoded := decodeWatchEvent(t, frame)
	if decoded.ID != event.ID || decoded.Target != "integ/release-1" {
		t.Errorf("event frame = %+v, want id %d on integ/release-1", decoded, event.ID)
	}

	ctx2, cancel2 := watchTestContext(t)
	resp2 := srv.open(t, ctx2, "integ~release-1")
	reader2 := bufio.NewReader(resp2.Body)
	ready2 := decodeWatchReady(t, readWatchMessageFrame(t, reader2))
	if ready2.Target != "integ/release-1" || ready2.Cursor != event.ID {
		t.Errorf("second ready = %+v, want target integ/release-1 cursor %d", ready2, event.ID)
	}
	if calls := env.gh.branchHeadCallCount("integ/release-1"); calls != 1 {
		t.Errorf("BranchHead calls after valid watch = %d, want 1", calls)
	}

	cancel()
	_ = resp.Body.Close()
	cancel2()
	_ = resp2.Body.Close()
	srv.waitDone(t)
	srv.waitDone(t)
	waitForActorWatchCount(t, actor, 0)
	waitForGoroutineGone(t, "writeWatchStream")
}

// TestWatchErrorResponses checks watch error paths return problems without SSE headers.
func TestWatchErrorResponses(t *testing.T) {
	t.Run("disallowed target", func(t *testing.T) {
		env, _ := newWatchTestEnv(t, nil)
		ctx, _ := watchTestContext(t)
		srv := newWatchTestServer(t, newWatchHandler(env.svc))
		resp := srv.open(t, ctx, "feature~x")
		doc := assertWatchProblem(t, resp, http.StatusBadRequest, "urn:merge-train:invalid-request")
		if _, ok := doc["type"]; !ok {
			t.Errorf("problem lacks type: %v", doc)
		}
		srv.waitDone(t)
	})

	t.Run("missing target", func(t *testing.T) {
		env, _ := newWatchTestEnv(t, nil)
		ctx, _ := watchTestContext(t)
		srv := newWatchTestServer(t, newWatchHandler(env.svc))
		resp := srv.open(t, ctx, "integ~missing")
		assertWatchProblem(t, resp, http.StatusNotFound, "urn:merge-train:not-found")
		if calls := env.gh.branchHeadCalls(); len(calls) != 2 || calls[1] != "integ/missing" {
			t.Errorf("BranchHead calls = %v, want decoded integ/missing after initial main", calls)
		}
		if _, found, err := env.svc.store.targetByKey(env.db, env.repo, "integ/missing"); err != nil || found {
			t.Errorf("missing target record created: found=%v err=%v", found, err)
		}
		srv.waitDone(t)
	})

	t.Run("max targets", func(t *testing.T) {
		env := newActorTestEnv(t, func(cfg *Config, gh *fakeGitHub) {
			cfg.MaxTargets = 1
			gh.setBranch("main", "head-0")
			gh.setBranch("integ/release-1", "head-rel")
		})
		env.start(t)
		ctx, _ := watchTestContext(t)
		srv := newWatchTestServer(t, newWatchHandler(env.svc))
		resp := srv.open(t, ctx, "integ~release-1")
		assertWatchProblem(t, resp, http.StatusConflict, "urn:merge-train:conflict")
		if calls := env.gh.branchHeadCallCount("integ/release-1"); calls != 0 {
			t.Errorf("BranchHead calls for over-limit target = %d, want 0", calls)
		}
		if _, found, err := env.svc.store.targetByKey(env.db, env.repo, "integ/release-1"); err != nil || found {
			t.Errorf("over-limit target record created: found=%v err=%v", found, err)
		}
		srv.waitDone(t)
	})

	t.Run("github auth and rate limit errors", func(t *testing.T) {
		env, _ := newWatchTestEnv(t, func(_ *Config, gh *fakeGitHub) {
			gh.setBranchError("integ/bad", &github.Error{Kind: github.GitHub, Status: 500, Message: "boom"})
			gh.setBranchError("integ/auth", &github.Error{Kind: github.Auth, Status: 401, Message: "bad token"})
			gh.setBranchError("integ/rate", &github.Error{Kind: github.RateLimited, Status: 429, Message: "slow down", RetryAfter: 2 * time.Second})
		})
		ctx, _ := watchTestContext(t)
		srv := newWatchTestServer(t, newWatchHandler(env.svc))

		respBad := srv.open(t, ctx, "integ~bad")
		assertWatchProblem(t, respBad, http.StatusBadGateway, "urn:merge-train:github-error")
		srv.waitDone(t)

		respAuth := srv.open(t, ctx, "integ~auth")
		assertWatchProblem(t, respAuth, http.StatusBadGateway, "urn:merge-train:auth-error")
		srv.waitDone(t)

		respRate := srv.open(t, ctx, "integ~rate")
		if got := respRate.Header.Get("Retry-After"); got != "2" {
			t.Errorf("Retry-After = %q, want 2", got)
		}
		assertWatchProblem(t, respRate, http.StatusServiceUnavailable, "urn:merge-train:rate-limited")
		srv.waitDone(t)
	})

	t.Run("context deadline during registration returns github error", func(t *testing.T) {
		env := newActorTestEnv(t, func(_ *Config, gh *fakeGitHub) {
			gh.setBranchError("integ/slow", context.DeadlineExceeded)
		})
		ctx, _ := watchTestContext(t)
		srv := newWatchTestServer(t, newWatchHandler(env.svc))
		resp := srv.open(t, ctx, "integ~slow")
		doc := assertWatchProblem(t, resp, http.StatusBadGateway, "urn:merge-train:github-error")
		if doc["title"] != "GitHub request failed" || doc["detail"] != "GitHub request timed out" {
			t.Errorf("problem = %v, want GitHub request failed/timed out", doc)
		}
		srv.waitDone(t)
	})

	t.Run("internal error returns base 500 and logs cause", func(t *testing.T) {
		logs := &syncBuffer{}
		svc, err := New(Options{
			Config:   supportTestConfig(),
			RepoRoot: t.TempDir(),
			Logger:   slog.New(slog.NewTextHandler(logs, &slog.HandlerOptions{Level: slog.LevelDebug})),
			Clock:    newTestClock(supportTestTime),
			GitHub:   newFakeGitHub(),
		})
		if err != nil {
			t.Fatalf("creating service without database: %v", err)
		}
		ctx, _ := watchTestContext(t)
		srv := newWatchTestServer(t, newWatchHandler(svc))
		resp := srv.open(t, ctx, "main")
		doc := assertWatchProblem(t, resp, http.StatusInternalServerError, "about:blank")
		if doc["title"] != "Internal Server Error" || doc["detail"] != "internal server error" {
			t.Errorf("problem = %v, want base 500", doc)
		}
		encoded, err := json.Marshal(doc)
		if err != nil {
			t.Fatalf("encoding problem document: %v", err)
		}
		if strings.Contains(string(encoded), "internal-error") {
			t.Errorf("base 500 problem carries internal-error code: %s", encoded)
		}
		if !strings.Contains(logs.String(), "database is not configured") {
			t.Errorf("internal error cause was not logged: %q", logs.String())
		}
		srv.waitDone(t)
	})

	t.Run("subscribe context errors return base 500", func(t *testing.T) {
		env := newActorTestEnv(t, nil)
		for _, tc := range []struct {
			name string
			ctx  func() (context.Context, context.CancelFunc)
		}{
			{
				name: "canceled",
				ctx: func() (context.Context, context.CancelFunc) {
					ctx, cancel := context.WithCancel(context.Background())
					cancel()
					return ctx, cancel
				},
			},
			{
				name: "deadline exceeded",
				ctx: func() (context.Context, context.CancelFunc) {
					ctx, cancel := context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
					return ctx, cancel
				},
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				ctx, cancel := tc.ctx()
				defer cancel()
				perr := env.svc.watchSubscribeProblem(ctx, "main")
				if perr == nil {
					t.Fatal("watchSubscribeProblem returned nil")
				}
				if perr.Status != http.StatusInternalServerError || perr.Type != "" ||
					perr.Title != "Internal Server Error" || perr.Detail != "internal server error" {
					t.Errorf("problem = status %d type %q title %q detail %q, want base 500",
						perr.Status, perr.Type, perr.Title, perr.Detail)
				}
			})
		}
	})
}

type subscribeSignalContext struct {
	context.Context
	once   sync.Once
	called chan struct{}
}

func (c *subscribeSignalContext) Err() error {
	err := c.Context.Err()
	c.once.Do(func() { close(c.called) })
	return err
}

// TestWatchSubscribeCancelRaceDoesNotLeakWatcher checks canceling during subscription does not leak a watcher and WaitIdle succeeds.
func TestWatchSubscribeCancelRaceDoesNotLeakWatcher(t *testing.T) {
	env, actor := newWatchTestEnv(t, nil)
	base, cancel := context.WithCancel(context.Background())
	defer cancel()
	ctx := &subscribeSignalContext{Context: base, called: make(chan struct{})}

	pool, err := env.db.DB()
	if err != nil {
		t.Fatalf("reaching database pool: %v", err)
	}
	conn, err := pool.Conn(context.Background())
	if err != nil {
		t.Fatalf("taking database connection: %v", err)
	}
	defer func() { _ = conn.Close() }()
	if _, err := conn.ExecContext(context.Background(), "BEGIN EXCLUSIVE"); err != nil {
		t.Fatalf("locking database exclusively: %v", err)
	}
	released := false
	releaseLock := func() {
		if released {
			return
		}
		if _, err := conn.ExecContext(context.Background(), "ROLLBACK"); err != nil {
			t.Errorf("releasing database lock: %v", err)
		}
		released = true
	}
	defer releaseLock()

	watcher := newTestWatcher(10)
	resultCh := make(chan bool, 1)
	go func() {
		_, ok := actor.subscribeWatch(ctx, watcher)
		resultCh <- ok
	}()
	select {
	case <-ctx.called:
	case <-time.After(testHangTimeout):
		t.Fatal("subscribeWatch did not start")
	}
	cancel()
	releaseLock()
	var ok bool
	select {
	case ok = <-resultCh:
	case <-time.After(testHangTimeout):
		t.Fatal("subscribeWatch did not return after cancellation")
	}
	if ok {
		t.Fatal("subscribeWatch reported success for a canceled context")
	}

	idleCtx, cancelIdle := context.WithTimeout(context.Background(), testHangTimeout)
	defer cancelIdle()
	if err := env.svc.WaitIdle(idleCtx); err != nil {
		t.Fatalf("WaitIdle after canceled subscribe: %v", err)
	}
	if got := actorWatchCount(actor); got != 0 {
		t.Errorf("watchers after canceled subscribe = %d, want 0", got)
	}
}

// TestWatchWatcherBufferOverflow checks a full watcher buffer rejects further events.
func TestWatchWatcherBufferOverflow(t *testing.T) {
	w := newSSEWatcher()
	for i := int64(1); i <= watchBufferCapacity; i++ {
		if !w.enqueue(Event{ID: i}) {
			t.Fatalf("enqueue event %d returned false before capacity", i)
		}
	}
	if w.enqueue(Event{ID: watchBufferCapacity + 1}) {
		t.Fatal("enqueue past capacity returned true")
	}
	select {
	case <-w.closedCh:
		t.Fatal("watcher closed before its owner decided to close it")
	default:
	}
	w.close()
	w.close()
	select {
	case <-w.closedCh:
	default:
		t.Fatal("watcher close did not close closedCh")
	}
	if w.enqueue(Event{ID: watchBufferCapacity + 2}) {
		t.Fatal("enqueue after close returned true")
	}
	for i := int64(1); i <= watchBufferCapacity; i++ {
		if event := <-w.events; event.ID != i {
			t.Fatalf("buffered event = %d, want %d", event.ID, i)
		}
	}
}

// TestWatchOverflowEndsStreamAndUnregisters checks buffer overflow ends the stream and unregisters the watcher.
func TestWatchOverflowEndsStreamAndUnregisters(t *testing.T) {
	env, actor := newWatchTestEnv(t, nil)
	ctx, cancel := watchTestContext(t)
	engine := newWatchTestEngine(newWatchHandler(env.svc))
	writer := newBlockingResponseWriter(1)
	done := runWatchDirect(t, engine, ctx, "main", writer)
	waitForActorWatchCount(t, actor, 1)
	writer.waitWrites(t, 1)
	if !strings.Contains(writer.body(), `"type":"ready"`) {
		t.Fatalf("ready frame not written before blocking: %q", writer.body())
	}

	first := commitWatchEvent(t, actor, watchEventDraft("target_paused", "main", env.now, "first"))
	writer.waitBlocked(t)
	if writer.writeCalls() != 2 {
		t.Fatalf("write calls while blocked = %d, want 2", writer.writeCalls())
	}
	_ = first

	burst := make([]EventDraft, 0, watchBufferCapacity)
	for i := 0; i < watchBufferCapacity; i++ {
		burst = append(burst, watchEventDraft("target_paused", "main", env.now.Add(time.Duration(i+2)*time.Millisecond), fmt.Sprintf("buffered-%d", i)))
	}
	commitWatchBatch(t, actor, burst)
	if got := actorWatchCount(actor); got != 1 {
		t.Fatalf("watcher count after filling 64-event buffer = %d, want 1", got)
	}

	overflow := commitWatchEvent(t, actor, watchEventDraft("target_paused", "main", env.now.Add(time.Second), "overflow"))
	if got := actorWatchCount(actor); got != 0 {
		t.Fatalf("watcher count after 65th buffered event = %d, want 0", got)
	}
	waitForWatchDone(t, done)
	if !writer.wasInterrupted() {
		t.Error("blocked write was not interrupted when the watcher overflowed")
	}
	if got := writer.statusCode(); got != http.StatusOK {
		t.Errorf("response status = %d, want 200", got)
	}
	if got := writer.writeCalls(); got != 2 {
		t.Errorf("write calls after overflow = %d, want 2 (no silent extra frame)", got)
	}
	beforeCancel := writer.body()
	if strings.Contains(beforeCancel, fmt.Sprintf(`"id":%d`, overflow.ID)) {
		t.Errorf("overflow event %d was written: %q", overflow.ID, beforeCancel)
	}
	cancel()
	waitForActorWatchCount(t, actor, 0)
	waitForGoroutineGone(t, "writeWatchStream")
}

// TestWatchMultipleWatchersAndTargetsIsolation checks watchers are isolated by target and a slow watcher does not block others.
func TestWatchMultipleWatchersAndTargetsIsolation(t *testing.T) {
	env, mainActor := newWatchTestEnv(t, func(_ *Config, gh *fakeGitHub) {
		gh.setBranch("integ/release-1", "head-rel")
	})
	ctx, cancel := watchTestContext(t)
	integActor, perr := env.svc.actorFor(ctx, "integ/release-1", targetAutoRegister)
	if perr != nil {
		t.Fatalf("resolving integ target: %v", perr)
	}

	slowCtx, slowCancel := watchTestContext(t)
	engine := newWatchTestEngine(newWatchHandler(env.svc))
	slowWriter := newBlockingResponseWriter(1)
	slowDone := runWatchDirect(t, engine, slowCtx, "main", slowWriter)
	waitForActorWatchCount(t, mainActor, 1)
	slowWriter.waitWrites(t, 1)

	srv := newWatchTestServer(t, newWatchHandler(env.svc))
	fastCtx, fastCancel := watchTestContext(t)
	fastResp := srv.open(t, fastCtx, "main")
	fastReader := bufio.NewReader(fastResp.Body)
	decodeWatchReady(t, readWatchMessageFrame(t, fastReader))
	waitForActorWatchCount(t, mainActor, 2)

	integCtx, integCancel := watchTestContext(t)
	integResp := srv.open(t, integCtx, "integ~release-1")
	integReader := bufio.NewReader(integResp.Body)
	decodeWatchReady(t, readWatchMessageFrame(t, integReader))
	waitForActorWatchCount(t, integActor, 1)

	mainOne := commitWatchEvent(t, mainActor, watchEventDraft("target_paused", "main", env.now, "main-1"))
	slowWriter.waitBlocked(t)
	fastOne := decodeWatchEvent(t, readWatchMessageFrame(t, fastReader))
	if fastOne.ID != mainOne.ID {
		t.Fatalf("fast main first event = %d, want %d", fastOne.ID, mainOne.ID)
	}

	mainTwo := commitWatchEvent(t, mainActor, watchEventDraft("target_resumed", "main", env.now.Add(time.Second), "main-2"))
	fastTwo := decodeWatchEvent(t, readWatchMessageFrame(t, fastReader))
	if fastTwo.ID != mainTwo.ID {
		t.Fatalf("fast main second event = %d, want %d", fastTwo.ID, mainTwo.ID)
	}

	integOne := commitWatchEvent(t, integActor, watchEventDraft("target_paused", "integ/release-1", env.now.Add(2*time.Second), "integ-1"))
	integFirst := decodeWatchEvent(t, readWatchMessageFrame(t, integReader))
	if integFirst.ID != integOne.ID || integFirst.Target != "integ/release-1" {
		t.Fatalf("integ first event = %+v, want %+v", integFirst, integOne)
	}

	mainThree := commitWatchEvent(t, mainActor, watchEventDraft("target_paused", "main", env.now.Add(3*time.Second), "main-3"))
	fastThree := decodeWatchEvent(t, readWatchMessageFrame(t, fastReader))
	if fastThree.ID != mainThree.ID || fastThree.Target != "main" {
		t.Fatalf("fast main third event = %+v, want %+v", fastThree, mainThree)
	}

	integTwo := commitWatchEvent(t, integActor, watchEventDraft("target_resumed", "integ/release-1", env.now.Add(4*time.Second), "integ-2"))
	integSecond := decodeWatchEvent(t, readWatchMessageFrame(t, integReader))
	if integSecond.ID != integTwo.ID || integSecond.Target != "integ/release-1" {
		t.Fatalf("integ second event = %+v, want %+v", integSecond, integTwo)
	}

	slowCancel()
	waitForWatchDone(t, slowDone)
	if !slowWriter.wasInterrupted() {
		t.Error("slow watcher write was not interrupted by request cancellation")
	}
	waitForActorWatchCount(t, mainActor, 1)
	if got := actorWatchCount(integActor); got != 1 {
		t.Errorf("integ watchers = %d, want 1", got)
	}

	fastCancel()
	integCancel()
	_ = fastResp.Body.Close()
	_ = integResp.Body.Close()
	srv.waitDone(t)
	srv.waitDone(t)
	cancel()
	waitForActorWatchCount(t, mainActor, 0)
	waitForActorWatchCount(t, integActor, 0)
	waitForGoroutineGone(t, "writeWatchStream")
}

// TestWatchClientDisconnectEndsStream checks a client disconnect ends the stream and writer goroutine.
func TestWatchClientDisconnectEndsStream(t *testing.T) {
	env, actor := newWatchTestEnv(t, nil)
	srv := newWatchTestServer(t, newWatchHandler(env.svc))

	addr := strings.TrimPrefix(srv.server.URL, "http://")
	conn, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatalf("dialing watch server: %v", err)
	}
	fmt.Fprintf(conn, "GET /api/v1/trains/main/watch HTTP/1.1\r\nHost: %s\r\n\r\n", addr)
	rawReader := bufio.NewReader(conn)
	resp, err := http.ReadResponse(rawReader, &http.Request{Method: http.MethodGet})
	if err != nil {
		t.Fatalf("reading raw response: %v", err)
	}
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("raw status = %d, want 200", resp.StatusCode)
	}
	reader := bufio.NewReader(resp.Body)
	ready := decodeWatchReady(t, readWatchMessageFrame(t, reader))
	if ready.Target != "main" {
		t.Fatalf("ready target = %q, want main", ready.Target)
	}
	waitForActorWatchCount(t, actor, 1)

	_ = conn.Close()
	srv.waitDone(t)
	waitForActorWatchCount(t, actor, 0)
	_ = resp.Body.Close()
	waitForGoroutineGone(t, "writeWatchStream")
}

// TestWatchRequestContextCancelEndsStream checks request context cancellation ends the stream and unregisters the watcher.
func TestWatchRequestContextCancelEndsStream(t *testing.T) {
	env, actor := newWatchTestEnv(t, nil)
	ctx, cancel := watchTestContext(t)
	srv := newWatchTestServer(t, newWatchHandler(env.svc))
	resp := srv.open(t, ctx, "main")
	reader := bufio.NewReader(resp.Body)
	ready := decodeWatchReady(t, readWatchMessageFrame(t, reader))
	if ready.Target != "main" {
		t.Fatalf("ready target = %q, want main", ready.Target)
	}
	waitForActorWatchCount(t, actor, 1)

	cancel()
	srv.waitDone(t)
	_ = resp.Body.Close()
	waitForActorWatchCount(t, actor, 0)
	waitForGoroutineGone(t, "writeWatchStream")
}

// TestWatchWriteFailureEndsStream checks a write failure ends the stream and unregisters the watcher.
func TestWatchWriteFailureEndsStream(t *testing.T) {
	env, actor := newWatchTestEnv(t, nil)
	ctx, cancel := watchTestContext(t)
	engine := newWatchTestEngine(newWatchHandler(env.svc))
	writer := newFailingResponseWriter(1)
	done := runWatchDirect(t, engine, ctx, "main", writer)
	waitForActorWatchCount(t, actor, 1)
	commitWatchEvent(t, actor, watchEventDraft("target_paused", "main", env.now, "write-fail"))
	waitForWatchDone(t, done)
	if got := writer.writeCalls(); got != 2 {
		t.Errorf("write calls = %d, want 2 (ready and failed event)", got)
	}
	if !strings.Contains(writer.body(), `"type":"ready"`) {
		t.Errorf("ready frame missing from body: %q", writer.body())
	}
	cancel()
	waitForActorWatchCount(t, actor, 0)
	waitForGoroutineGone(t, "writeWatchStream")
}

// TestWatchDrainingSignalEndsStream checks a draining signal ends streams within the drain window.
func TestWatchDrainingSignalEndsStream(t *testing.T) {
	t.Run("idle stream closes cleanly", func(t *testing.T) {
		env, actor := newWatchTestEnv(t, nil)
		drainCh := make(chan struct{})
		handler := newWatchHandlerWithDraining(env.svc, func(context.Context) <-chan struct{} { return drainCh })
		srv := newWatchTestServer(t, handler)
		ctx, _ := watchTestContext(t)
		resp := srv.open(t, ctx, "main")
		reader := bufio.NewReader(resp.Body)
		decodeWatchReady(t, readWatchMessageFrame(t, reader))
		waitForActorWatchCount(t, actor, 1)

		close(drainCh)
		if frames := readWatchEnd(t, reader); len(frames) != 0 {
			t.Errorf("frames after drain = %d, want 0", len(frames))
		}
		srv.waitDone(t)
		_ = resp.Body.Close()
		waitForActorWatchCount(t, actor, 0)
		waitForGoroutineGone(t, "writeWatchStream")
	})

	t.Run("blocked write is interrupted", func(t *testing.T) {
		env, actor := newWatchTestEnv(t, nil)
		drainCh := make(chan struct{})
		handler := newWatchHandlerWithDraining(env.svc, func(context.Context) <-chan struct{} { return drainCh })
		engine := newWatchTestEngine(handler)
		ctx, cancel := watchTestContext(t)
		writer := newBlockingResponseWriter(1)
		done := runWatchDirect(t, engine, ctx, "main", writer)
		waitForActorWatchCount(t, actor, 1)
		writer.waitWrites(t, 1)
		commitWatchEvent(t, actor, watchEventDraft("target_paused", "main", env.now, "blocked"))
		writer.waitBlocked(t)

		close(drainCh)
		waitForWatchDone(t, done)
		if !writer.wasInterrupted() {
			t.Error("blocked write was not interrupted by the draining signal")
		}
		cancel()
		waitForActorWatchCount(t, actor, 0)
		waitForGoroutineGone(t, "writeWatchStream")
	})
}

// TestWatchTargetInvalidEndsStream checks an invalidated target ends its watch stream.
func TestWatchTargetInvalidEndsStream(t *testing.T) {
	env, actor := newWatchTestEnv(t, nil)
	ctx, cancel := watchTestContext(t)
	srv := newWatchTestServer(t, newWatchHandler(env.svc))
	resp := srv.open(t, ctx, "main")
	reader := bufio.NewReader(resp.Body)
	ready := decodeWatchReady(t, readWatchMessageFrame(t, reader))
	if ready.Target != "main" {
		t.Fatalf("ready target = %q, want main", ready.Target)
	}
	waitForActorWatchCount(t, actor, 1)

	env.gh.removeBranch("main")
	if err := env.svc.TickNow(ctx, "main"); err != nil {
		t.Fatalf("TickNow after removing target branch: %v", err)
	}
	frames := readWatchEnd(t, reader)
	if len(frames) == 0 {
		t.Fatal("watch stream ended without a target_missing frame")
	}
	missingFrames := 0
	for _, frame := range frames {
		event := decodeWatchEvent(t, frame)
		if event.Type != "target_missing" {
			t.Errorf("frame after target invalidation = %+v, want target_missing", event)
			continue
		}
		missingFrames++
	}
	if missingFrames != 1 {
		t.Errorf("target_missing frames = %d, want 1", missingFrames)
	}
	srv.waitDone(t)
	_ = resp.Body.Close()
	cancel()
	waitForActorWatchCount(t, actor, 0)
	waitForGoroutineGone(t, "writeWatchStream")

	row, found, err := env.svc.store.targetByKey(env.db, env.repo, "main")
	if err != nil || !found {
		t.Fatalf("invalid target record missing: found=%v err=%v", found, err)
	}
	if row.InvalidAt == nil {
		t.Error("target invalid_at is nil after branch removal")
	}

	ctx2, _ := watchTestContext(t)
	resp2 := srv.open(t, ctx2, "main")
	assertWatchProblem(t, resp2, http.StatusNotFound, "urn:merge-train:not-found")
	srv.waitDone(t)
}

// TestWatchServiceStopEndsStreamsWithinDrainTimeout checks Service.Stop ends streams within the given drain timeout.
func TestWatchServiceStopEndsStreamsWithinDrainTimeout(t *testing.T) {
	env, mainActor := newWatchTestEnv(t, func(_ *Config, gh *fakeGitHub) {
		gh.setBranch("integ/release-1", "head-rel")
	})
	ctx, cancel := watchTestContext(t)
	integActor, perr := env.svc.actorFor(ctx, "integ/release-1", targetAutoRegister)
	if perr != nil {
		t.Fatalf("resolving integ target: %v", perr)
	}
	cancel()

	slowCtx, slowCancel := watchTestContext(t)
	engine := newWatchTestEngine(newWatchHandler(env.svc))
	slowWriter := newBlockingResponseWriter(1)
	slowDone := runWatchDirect(t, engine, slowCtx, "main", slowWriter)
	waitForActorWatchCount(t, mainActor, 1)
	slowWriter.waitWrites(t, 1)
	commitWatchEvent(t, mainActor, watchEventDraft("target_paused", "main", env.now, "stop-block"))
	slowWriter.waitBlocked(t)

	srv := newWatchTestServer(t, newWatchHandler(env.svc))
	mainCtx, mainCancel := watchTestContext(t)
	mainResp := srv.open(t, mainCtx, "main")
	mainReader := bufio.NewReader(mainResp.Body)
	decodeWatchReady(t, readWatchMessageFrame(t, mainReader))
	waitForActorWatchCount(t, mainActor, 2)

	integCtx, integCancel := watchTestContext(t)
	integResp := srv.open(t, integCtx, "integ~release-1")
	integReader := bufio.NewReader(integResp.Body)
	decodeWatchReady(t, readWatchMessageFrame(t, integReader))
	waitForActorWatchCount(t, integActor, 1)

	stopCtx, stopCancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer stopCancel()
	if err := env.svc.Stop(stopCtx); err != nil {
		t.Fatalf("Stop: %v", err)
	}
	if err := stopCtx.Err(); err != nil {
		t.Fatalf("Stop used the whole drain timeout: %v", err)
	}

	waitForWatchDone(t, slowDone)
	if !slowWriter.wasInterrupted() {
		t.Error("blocked write was not interrupted by Stop")
	}
	if frames := readWatchEnd(t, mainReader); len(frames) != 0 {
		t.Errorf("main frames after Stop = %d, want 0", len(frames))
	}
	if frames := readWatchEnd(t, integReader); len(frames) != 0 {
		t.Errorf("integ frames after Stop = %d, want 0", len(frames))
	}
	srv.waitDone(t)
	srv.waitDone(t)
	_ = mainResp.Body.Close()
	_ = integResp.Body.Close()
	slowCancel()
	mainCancel()
	integCancel()
	waitForActorWatchCount(t, mainActor, 0)
	waitForActorWatchCount(t, integActor, 0)
	waitForGoroutineGone(t, "writeWatchStream")
	if goroutineFrameCount("targetActor).loop") != 0 {
		t.Error("actor goroutine still running after Stop")
	}
	if goroutineFrameCount("(*Service).tickerLoop") != 0 {
		t.Error("ticker goroutine still running after Stop")
	}
}
