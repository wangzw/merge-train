package mcp

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

const (
	eventsTestTimeout      = 2 * time.Minute
	eventsTestShortTimeout = 5 * time.Second
)

type eventsTestRequest struct {
	Method string
	Path   string
	Header http.Header
	Body   []byte
}

type eventsFrameCommand struct {
	data  []byte
	final bool
}

func newEventsTestServer(t *testing.T, handler http.HandlerFunc) *httptest.Server {
	t.Helper()
	server := httptest.NewServer(handler)
	t.Cleanup(server.Close)
	return server
}

func newEventsTestSession(t *testing.T, server *httptest.Server) *Session {
	t.Helper()
	client := New(server.URL, "/mcp/train")
	session := &Session{
		endpoint: client.endpoint,
		http:     client.httpClient,
		streams:  make(map[*EventStream]struct{}),
	}
	t.Cleanup(func() { _ = session.Close() })
	return session
}

func eventsTestContext(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), eventsTestTimeout)
	t.Cleanup(cancel)
	return ctx
}

func eventsTestShortContext(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), eventsTestShortTimeout)
	t.Cleanup(cancel)
	return ctx
}

func eventsTestWait[T any](t *testing.T, ch <-chan T, what string) T {
	t.Helper()
	select {
	case value := <-ch:
		return value
	case <-time.After(eventsTestTimeout):
		var zero T
		t.Fatalf("timed out waiting for %s", what)
		return zero
	}
}

func eventsTestReadRequest(r *http.Request) (eventsTestRequest, error) {
	body, err := io.ReadAll(r.Body)
	if err != nil {
		return eventsTestRequest{}, err
	}
	_ = r.Body.Close()
	return eventsTestRequest{
		Method: r.Method,
		Path:   r.URL.Path,
		Header: r.Header.Clone(),
		Body:   body,
	}, nil
}

func eventsTestRequestID(body []byte) (string, bool) {
	var envelope struct {
		ID string `json:"id"`
	}
	if err := json.Unmarshal(body, &envelope); err != nil || envelope.ID == "" {
		return "", false
	}
	return envelope.ID, true
}

func eventsTestReadAndID(r *http.Request) (eventsTestRequest, string, error) {
	req, err := eventsTestReadRequest(r)
	if err != nil {
		return eventsTestRequest{}, "", err
	}
	id, ok := eventsTestRequestID(req.Body)
	if !ok {
		return req, "", errors.New("request body has no string id")
	}
	return req, id, nil
}

func eventsTestStartSSE(w http.ResponseWriter) http.Flusher {
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache, no-transform")
	w.Header().Set("X-Accel-Buffering", "no")
	w.WriteHeader(http.StatusOK)
	flusher, _ := w.(http.Flusher)
	if flusher != nil {
		flusher.Flush()
	}
	return flusher
}

func eventsTestWriteFrame(w io.Writer, flusher http.Flusher, frame []byte) error {
	if _, err := fmt.Fprintf(w, "data: %s\n\n", frame); err != nil {
		return err
	}
	if flusher != nil {
		flusher.Flush()
	}
	return nil
}

func eventsTestDecodeBody(t *testing.T, body []byte) map[string]any {
	t.Helper()
	decoder := json.NewDecoder(bytes.NewReader(body))
	decoder.UseNumber()
	var value map[string]any
	if err := decoder.Decode(&value); err != nil {
		t.Fatalf("decoding request body %q: %v", body, err)
	}
	return value
}

func eventsTestAssertHeaders(t *testing.T, req eventsTestRequest, method, name string) {
	t.Helper()
	if req.Method != http.MethodPost {
		t.Errorf("request method = %q, want POST", req.Method)
	}
	if req.Path != "/mcp/train" {
		t.Errorf("request path = %q, want /mcp/train", req.Path)
	}
	wantHeaders := map[string]string{
		"Content-Type":         "application/json",
		"Accept":               "application/json, text/event-stream",
		"Mcp-Protocol-Version": "2026-07-28",
		"Mcp-Method":           method,
	}
	if name != "" {
		wantHeaders["Mcp-Name"] = name
	} else if got := req.Header.Get("Mcp-Name"); got != "" {
		t.Errorf("request Mcp-Name = %q, want absent", got)
	}
	for header, want := range wantHeaders {
		if got := req.Header.Get(header); got != want {
			t.Errorf("request %s = %q, want %q", header, got, want)
		}
	}
}

func eventsTestAssertMeta(t *testing.T, meta map[string]any) {
	t.Helper()
	if len(meta) != 3 {
		t.Errorf("_meta = %v, want exactly 3 fields", meta)
	}
	if got := meta["io.modelcontextprotocol/protocolVersion"]; got != "2026-07-28" {
		t.Errorf("_meta protocolVersion = %v, want 2026-07-28", got)
	}
	wantCapabilities := map[string]any{
		"extensions": map[string]any{
			"io.modelcontextprotocol/events": map[string]any{},
		},
	}
	if got := meta["io.modelcontextprotocol/clientCapabilities"]; !reflect.DeepEqual(got, wantCapabilities) {
		t.Errorf("_meta clientCapabilities = %v, want %v", got, wantCapabilities)
	}
	wantInfo := map[string]any{"name": "merge-train-testkit", "version": "0.1.0"}
	if got := meta["io.modelcontextprotocol/clientInfo"]; !reflect.DeepEqual(got, wantInfo) {
		t.Errorf("_meta clientInfo = %v, want %v", got, wantInfo)
	}
}

func eventsTestAssertEnvelope(t *testing.T, req eventsTestRequest, method, wantID string) map[string]any {
	t.Helper()
	body := eventsTestDecodeBody(t, req.Body)
	if body["jsonrpc"] != "2.0" {
		t.Errorf("request jsonrpc = %v, want 2.0", body["jsonrpc"])
	}
	if body["method"] != method {
		t.Errorf("request method = %v, want %s", body["method"], method)
	}
	if body["id"] != wantID {
		t.Errorf("request id = %v, want %s", body["id"], wantID)
	}
	params, ok := body["params"].(map[string]any)
	if !ok {
		t.Fatalf("request params = %v, want object", body["params"])
	}
	meta, ok := params["_meta"].(map[string]any)
	if !ok {
		t.Fatalf("request params._meta = %v, want object", params["_meta"])
	}
	eventsTestAssertMeta(t, meta)
	return params
}

func eventsTestMustJSON(value any) []byte {
	encoded, err := json.Marshal(value)
	if err != nil {
		panic(err)
	}
	return encoded
}

func eventsTestJSONEqual(t *testing.T, what string, got, want []byte) {
	t.Helper()
	var gotValue, wantValue any
	if err := json.Unmarshal(got, &gotValue); err != nil {
		t.Fatalf("decoding %s got JSON %q: %v", what, got, err)
	}
	if err := json.Unmarshal(want, &wantValue); err != nil {
		t.Fatalf("decoding %s want JSON %q: %v", what, want, err)
	}
	if !reflect.DeepEqual(gotValue, wantValue) {
		t.Errorf("%s = %s, want %s", what, got, want)
	}
}

func eventsTestFrameMeta(subscriptionID string) map[string]any {
	return map[string]any{"io.modelcontextprotocol/subscriptionId": subscriptionID}
}

func eventsTestActiveFrame(subscriptionID, cursor string, truncated bool, heartbeatMs int64) []byte {
	return eventsTestMustJSON(map[string]any{
		"jsonrpc": "2.0",
		"method":  "notifications/events/active",
		"params": map[string]any{
			"cursor":      cursor,
			"truncated":   truncated,
			"heartbeatMs": heartbeatMs,
			"_meta":       eventsTestFrameMeta(subscriptionID),
		},
	})
}

func eventsTestEventFrame(subscriptionID, eventID, cursor, timestamp string, data map[string]any) []byte {
	return eventsTestMustJSON(map[string]any{
		"jsonrpc": "2.0",
		"method":  "notifications/events/event",
		"params": map[string]any{
			"eventId":   eventID,
			"name":      "train.event",
			"timestamp": timestamp,
			"data":      data,
			"cursor":    cursor,
			"_meta":     eventsTestFrameMeta(subscriptionID),
		},
	})
}

func eventsTestHeartbeatFrame(subscriptionID, cursor string) []byte {
	return eventsTestMustJSON(map[string]any{
		"jsonrpc": "2.0",
		"method":  "notifications/events/heartbeat",
		"params": map[string]any{
			"cursor": cursor,
			"_meta":  eventsTestFrameMeta(subscriptionID),
		},
	})
}

func eventsTestErrorFrame(method, subscriptionID string, code int64, message string) []byte {
	return eventsTestMustJSON(map[string]any{
		"jsonrpc": "2.0",
		"method":  method,
		"params": map[string]any{
			"error": map[string]any{"code": code, "message": message},
			"_meta": eventsTestFrameMeta(subscriptionID),
		},
	})
}

func eventsTestFinalFrame(subscriptionID, resultType string) []byte {
	return eventsTestMustJSON(map[string]any{
		"jsonrpc": "2.0",
		"id":      subscriptionID,
		"result": map[string]any{
			"resultType": resultType,
			"_meta":      eventsTestFrameMeta(subscriptionID),
		},
	})
}

// eventsTestControlledBody serves fixed SSE bytes and then blocks Read until
// release closes. Close unblocks Read only when closeUnblocks is set.
type eventsTestControlledBody struct {
	data          []byte
	release       <-chan struct{}
	closed        chan struct{}
	closeUnblocks bool
	blocked       chan struct{}
	blockedOnce   sync.Once
	closeOnce     sync.Once
	mu            sync.Mutex
	offset        int
}

func newEventsTestControlledBody(data []byte, release <-chan struct{}, closeUnblocks bool) *eventsTestControlledBody {
	return &eventsTestControlledBody{
		data:          data,
		release:       release,
		closed:        make(chan struct{}),
		closeUnblocks: closeUnblocks,
		blocked:       make(chan struct{}),
	}
}

func (b *eventsTestControlledBody) Read(p []byte) (int, error) {
	b.mu.Lock()
	if b.offset < len(b.data) {
		n := copy(p, b.data[b.offset:])
		b.offset += n
		b.mu.Unlock()
		return n, nil
	}
	b.mu.Unlock()
	b.blockedOnce.Do(func() { close(b.blocked) })
	select {
	case <-b.release:
		return 0, io.EOF
	case <-b.closed:
		return 0, io.EOF
	}
}

func (b *eventsTestControlledBody) Close() error {
	b.closeOnce.Do(func() {
		if b.closeUnblocks {
			close(b.closed)
		}
	})
	return nil
}

type eventsTestRoundTripFunc func(*http.Request) (*http.Response, error)

func (f eventsTestRoundTripFunc) RoundTrip(req *http.Request) (*http.Response, error) {
	return f(req)
}

func newEventsTestControlledSession(t *testing.T, body io.ReadCloser, ctxDone chan<- <-chan struct{}) *Session {
	t.Helper()
	transport := eventsTestRoundTripFunc(func(req *http.Request) (*http.Response, error) {
		ctxDone <- req.Context().Done()
		return &http.Response{
			StatusCode: http.StatusOK,
			Status:     "200 OK",
			Header:     http.Header{"Content-Type": []string{"text/event-stream"}},
			Body:       body,
			Request:    req,
		}, nil
	})
	session := &Session{
		endpoint: "http://events.test/mcp/train",
		http:     &http.Client{Transport: transport},
		streams:  make(map[*EventStream]struct{}),
	}
	t.Cleanup(func() { _ = session.Close() })
	return session
}

// TestListEventsRequestAndDecode checks the events/list request and result decoding.
func TestListEventsRequestAndDecode(t *testing.T) {
	inputSchema := json.RawMessage(`{"type":"object","properties":{"target":{"type":"string"}},"required":["target"],"additionalProperties":false}`)
	payloadSchema := json.RawMessage(`{"type":"object","properties":{"id":{"type":"integer"},"type":{"type":"string"}},"required":["id","type"]}`)
	responseBody := eventsTestMustJSON(map[string]any{
		"jsonrpc": "2.0",
		"id":      "events-1",
		"result": map[string]any{
			"events": []any{
				map[string]any{
					"name":          "train.event",
					"title":         "Train event",
					"description":   "Events from a merge train target.",
					"delivery":      []string{"push"},
					"inputSchema":   inputSchema,
					"payloadSchema": payloadSchema,
				},
			},
			"resultType": "complete",
		},
	})
	requests := make(chan eventsTestRequest, 8)
	server := newEventsTestServer(t, func(w http.ResponseWriter, r *http.Request) {
		req, err := eventsTestReadRequest(r)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		requests <- req
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(responseBody)
	})
	session := newEventsTestSession(t, server)
	result, err := session.ListEvents(eventsTestContext(t))
	if err != nil {
		t.Fatalf("ListEvents: %v", err)
	}
	req := eventsTestWait(t, requests, "events/list request")
	eventsTestAssertHeaders(t, req, "events/list", "")
	params := eventsTestAssertEnvelope(t, req, "events/list", "events-1")
	if _, present := params["cursor"]; present {
		t.Errorf("events/list params carry cursor: %v", params)
	}
	if result.ResultType != "complete" {
		t.Errorf("resultType = %q, want complete", result.ResultType)
	}
	if result.NextCursor != "" {
		t.Errorf("nextCursor = %q, want empty", result.NextCursor)
	}
	if len(result.Events) != 1 {
		t.Fatalf("events = %d, want 1", len(result.Events))
	}
	event := result.Events[0]
	if event.Name != "train.event" {
		t.Errorf("event name = %q, want train.event", event.Name)
	}
	if event.Title != "Train event" {
		t.Errorf("event title = %q, want Train event", event.Title)
	}
	if event.Description != "Events from a merge train target." {
		t.Errorf("event description = %q", event.Description)
	}
	if !reflect.DeepEqual(event.Delivery, []string{"push"}) {
		t.Errorf("event delivery = %v, want [push]", event.Delivery)
	}
	eventsTestJSONEqual(t, "inputSchema", event.InputSchema, inputSchema)
	eventsTestJSONEqual(t, "payloadSchema", event.PayloadSchema, payloadSchema)
	var rawResult map[string]any
	if err := json.Unmarshal(result.Raw, &rawResult); err != nil {
		t.Fatalf("decoding result.Raw %q: %v", result.Raw, err)
	}
	if rawResult["resultType"] != "complete" {
		t.Errorf("result.Raw resultType = %v, want complete", rawResult["resultType"])
	}
	if _, present := rawResult["events"]; !present {
		t.Errorf("result.Raw has no events field: %s", result.Raw)
	}
}

// TestListEventsJSONRPCError checks that JSON-RPC errors become refusal errors without a retry.
func TestListEventsJSONRPCError(t *testing.T) {
	cases := []struct {
		name    string
		status  int
		code    int64
		message string
		data    string
	}{
		{
			name:    "http 400 invalid params",
			status:  http.StatusBadRequest,
			code:    -32602,
			message: "the events request is invalid",
			data:    `{"field":"params"}`,
		},
		{
			name:    "http 200 internal error",
			status:  http.StatusOK,
			code:    -32603,
			message: "the event registry could not be read",
			data:    `{"kind":"event"}`,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var count atomic.Int32
			requests := make(chan eventsTestRequest, 8)
			server := newEventsTestServer(t, func(w http.ResponseWriter, r *http.Request) {
				count.Add(1)
				req, err := eventsTestReadRequest(r)
				if err != nil {
					http.Error(w, err.Error(), http.StatusBadRequest)
					return
				}
				requests <- req
				id, ok := eventsTestRequestID(req.Body)
				if !ok {
					id = "events-1"
				}
				body := eventsTestMustJSON(map[string]any{
					"jsonrpc": "2.0",
					"id":      id,
					"error": map[string]any{
						"code":    tc.code,
						"message": tc.message,
						"data":    json.RawMessage(tc.data),
					},
				})
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(tc.status)
				_, _ = w.Write(body)
			})
			session := newEventsTestSession(t, server)
			result, err := session.ListEvents(eventsTestContext(t))
			if result != nil {
				t.Errorf("ListEvents result = %+v, want nil", result)
			}
			if err == nil {
				t.Fatal("ListEvents returned no error")
			}
			var refusal *EventsRefusalError
			if !errors.As(err, &refusal) {
				t.Fatalf("ListEvents error = %T %v, want *EventsRefusalError", err, err)
			}
			if refusal.HTTPStatus != tc.status {
				t.Errorf("refusal HTTPStatus = %d, want %d", refusal.HTTPStatus, tc.status)
			}
			if refusal.JSONRPCError.Code != tc.code {
				t.Errorf("refusal code = %d, want %d", refusal.JSONRPCError.Code, tc.code)
			}
			if refusal.JSONRPCError.Message != tc.message {
				t.Errorf("refusal message = %q, want %q", refusal.JSONRPCError.Message, tc.message)
			}
			eventsTestJSONEqual(t, "refusal data", refusal.JSONRPCError.Data, []byte(tc.data))
			if !strings.Contains(err.Error(), tc.message) {
				t.Errorf("error text %q does not contain %q", err, tc.message)
			}
			req := eventsTestWait(t, requests, "events/list error request")
			eventsTestAssertHeaders(t, req, "events/list", "")
			eventsTestAssertEnvelope(t, req, "events/list", "events-1")
			if got := count.Load(); got != 1 {
				t.Errorf("request count = %d, want 1", got)
			}
		})
	}
}

// TestListEventsRejectsMismatchedResponseID checks that events/list refuses a result for another request id.
func TestListEventsRejectsMismatchedResponseID(t *testing.T) {
	requests := make(chan eventsTestRequest, 1)
	server := newEventsTestServer(t, func(w http.ResponseWriter, r *http.Request) {
		req, err := eventsTestReadRequest(r)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		requests <- req
		body := eventsTestMustJSON(map[string]any{
			"jsonrpc": "2.0",
			"id":      "events-9",
			"result": map[string]any{
				"events":     []any{},
				"resultType": "complete",
			},
		})
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(body)
	})
	session := newEventsTestSession(t, server)
	result, err := session.ListEvents(eventsTestContext(t))
	if result != nil {
		t.Errorf("ListEvents result = %+v, want nil", result)
	}
	if err == nil {
		t.Fatal("ListEvents returned no error for a mismatched response id")
	}
	if !strings.Contains(err.Error(), `id = "events-9", want "events-1"`) {
		t.Errorf("ListEvents error = %v, want mismatched response id", err)
	}
	req := eventsTestWait(t, requests, "events/list request with mismatched id")
	eventsTestAssertEnvelope(t, req, "events/list", "events-1")
}

// TestEventStreamRequestAndFrames checks the stream request and frame decoding in order.
func TestEventStreamRequestAndFrames(t *testing.T) {
	requests := make(chan eventsTestRequest, 8)
	send := make(chan eventsFrameCommand)
	t.Cleanup(func() { close(send) })
	server := newEventsTestServer(t, func(w http.ResponseWriter, r *http.Request) {
		req, err := eventsTestReadRequest(r)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		requests <- req
		flusher := eventsTestStartSSE(w)
		for {
			select {
			case cmd, ok := <-send:
				if !ok {
					return
				}
				if err := eventsTestWriteFrame(w, flusher, cmd.data); err != nil {
					return
				}
				if cmd.final {
					return
				}
			case <-r.Context().Done():
				return
			}
		}
	})
	session := newEventsTestSession(t, server)
	ctx := eventsTestContext(t)
	stream, err := session.OpenEvents(ctx, EventsStreamOptions{
		Name:      "train.event",
		Arguments: map[string]any{"target": "main"},
	})
	if err != nil {
		t.Fatalf("OpenEvents: %v", err)
	}
	defer func() {
		if err := stream.Close(); err != nil {
			t.Errorf("stream.Close: %v", err)
		}
	}()
	req := eventsTestWait(t, requests, "events/stream request")
	eventsTestAssertHeaders(t, req, "events/stream", "train.event")
	params := eventsTestAssertEnvelope(t, req, "events/stream", "events-1")
	if params["name"] != "train.event" {
		t.Errorf("params.name = %v, want train.event", params["name"])
	}
	wantArguments := map[string]any{"target": "main"}
	if !reflect.DeepEqual(params["arguments"], wantArguments) {
		t.Errorf("params.arguments = %v, want %v", params["arguments"], wantArguments)
	}
	if _, present := params["cursor"]; present {
		t.Errorf("params carry cursor without Cursor option: %v", params)
	}
	if _, present := params["maxAgeMs"]; present {
		t.Errorf("params carry maxAgeMs without MaxAgeMs option: %v", params)
	}

	data1 := map[string]any{
		"id":             1,
		"type":           "target_paused",
		"at":             "2026-12-17T13:00:00Z",
		"target":         "main",
		"schema_version": 1,
		"reason":         "maintenance",
	}
	data2 := map[string]any{
		"id":             2,
		"type":           "target_resumed",
		"at":             "2026-12-17T13:00:05Z",
		"target":         "main",
		"schema_version": 1,
	}
	frames := []struct {
		name  string
		frame []byte
		check func(t *testing.T, got EventFrame)
	}{
		{
			name:  "active",
			frame: eventsTestActiveFrame("events-1", "0", false, 30000),
			check: func(t *testing.T, got EventFrame) {
				if got.Kind != EventFrameActive {
					t.Errorf("kind = %q, want active", got.Kind)
				}
				if got.SubscriptionID != "events-1" {
					t.Errorf("subscription id = %q, want events-1", got.SubscriptionID)
				}
				if got.Active == nil {
					t.Fatal("active frame has nil Active")
				}
				want := EventActive{Cursor: "0", Truncated: false, HeartbeatMs: 30000}
				if *got.Active != want {
					t.Errorf("active = %+v, want %+v", *got.Active, want)
				}
				if got.Event != nil || got.Heartbeat != nil || got.Error != nil || got.Result != nil {
					t.Errorf("active frame carries other payloads: %+v", got)
				}
			},
		},
		{
			name:  "event 1",
			frame: eventsTestEventFrame("events-1", "1", "1", "2026-12-17T13:00:00Z", data1),
			check: func(t *testing.T, got EventFrame) {
				if got.Kind != EventFrameEvent {
					t.Errorf("kind = %q, want event", got.Kind)
				}
				if got.SubscriptionID != "events-1" {
					t.Errorf("subscription id = %q, want events-1", got.SubscriptionID)
				}
				if got.Event == nil {
					t.Fatal("event frame has nil Event")
				}
				if got.Event.EventID != "1" {
					t.Errorf("eventId = %q, want 1", got.Event.EventID)
				}
				if got.Event.Name != "train.event" {
					t.Errorf("event name = %q, want train.event", got.Event.Name)
				}
				if got.Event.Timestamp != "2026-12-17T13:00:00Z" {
					t.Errorf("timestamp = %q", got.Event.Timestamp)
				}
				if got.Event.Cursor != "1" {
					t.Errorf("cursor = %q, want 1", got.Event.Cursor)
				}
				eventsTestJSONEqual(t, "event data", got.Event.Data, eventsTestMustJSON(data1))
			},
		},
		{
			name:  "heartbeat",
			frame: eventsTestHeartbeatFrame("events-1", "1"),
			check: func(t *testing.T, got EventFrame) {
				if got.Kind != EventFrameHeartbeat {
					t.Errorf("kind = %q, want heartbeat", got.Kind)
				}
				if got.SubscriptionID != "events-1" {
					t.Errorf("subscription id = %q, want events-1", got.SubscriptionID)
				}
				if got.Heartbeat == nil || got.Heartbeat.Cursor != "1" {
					t.Errorf("heartbeat = %+v, want cursor 1", got.Heartbeat)
				}
			},
		},
		{
			name:  "error",
			frame: eventsTestErrorFrame("notifications/events/error", "events-1", -32603, "the event source could not be read"),
			check: func(t *testing.T, got EventFrame) {
				if got.Kind != EventFrameError {
					t.Errorf("kind = %q, want error", got.Kind)
				}
				if got.SubscriptionID != "events-1" {
					t.Errorf("subscription id = %q, want events-1", got.SubscriptionID)
				}
				if got.Error == nil {
					t.Fatal("error frame has nil Error")
				}
				if got.Error.Code != -32603 || got.Error.Message != "the event source could not be read" {
					t.Errorf("error = %+v, want code -32603 and message", *got.Error)
				}
				if len(got.Error.Data) != 0 {
					t.Errorf("error data = %s, want absent", got.Error.Data)
				}
			},
		},
		{
			name:  "event 2",
			frame: eventsTestEventFrame("events-1", "2", "2", "2026-12-17T13:00:05Z", data2),
			check: func(t *testing.T, got EventFrame) {
				if got.Kind != EventFrameEvent {
					t.Errorf("kind = %q, want event", got.Kind)
				}
				if got.Event == nil {
					t.Fatal("second event frame has nil Event")
				}
				if got.Event.EventID != "2" || got.Event.Cursor != "2" {
					t.Errorf("second event = %+v, want eventId and cursor 2", *got.Event)
				}
				eventsTestJSONEqual(t, "second event data", got.Event.Data, eventsTestMustJSON(data2))
			},
		},
		{
			name:  "terminated",
			frame: eventsTestErrorFrame("notifications/events/terminated", "events-1", -32023, "the event source has ended"),
			check: func(t *testing.T, got EventFrame) {
				if got.Kind != EventFrameTerminated {
					t.Errorf("kind = %q, want terminated", got.Kind)
				}
				if got.SubscriptionID != "events-1" {
					t.Errorf("subscription id = %q, want events-1", got.SubscriptionID)
				}
				if got.Error == nil {
					t.Fatal("terminated frame has nil Error")
				}
				if got.Error.Code != -32023 || got.Error.Message != "the event source has ended" {
					t.Errorf("terminated error = %+v, want code -32023 and message", *got.Error)
				}
			},
		},
		{
			name:  "final result",
			frame: eventsTestFinalFrame("events-1", "complete"),
			check: func(t *testing.T, got EventFrame) {
				if got.Kind != EventFrameResult {
					t.Errorf("kind = %q, want result", got.Kind)
				}
				if got.SubscriptionID != "events-1" {
					t.Errorf("subscription id = %q, want events-1", got.SubscriptionID)
				}
				if got.Result == nil || got.Result.ResultType != "complete" {
					t.Errorf("result = %+v, want resultType complete", got.Result)
				}
			},
		},
	}
	for _, tc := range frames {
		select {
		case send <- eventsFrameCommand{data: tc.frame, final: tc.name == "final result"}:
		case <-ctx.Done():
			t.Fatalf("sending %s frame: %v", tc.name, ctx.Err())
		}
		got, err := stream.Next(ctx)
		if err != nil {
			t.Fatalf("Next after %s frame: %v", tc.name, err)
		}
		if !json.Valid(got.Raw) {
			t.Errorf("%s frame Raw is not valid JSON: %s", tc.name, got.Raw)
		}
		tc.check(t, got)
	}
	if _, err := stream.Next(ctx); !errors.Is(err, io.EOF) {
		t.Fatalf("Next after final result = %v, want io.EOF", err)
	}
}

// TestEventStreamOptionalCursorAndMaxAge checks cursor and maxAgeMs omission and explicit values.
func TestEventStreamOptionalCursorAndMaxAge(t *testing.T) {
	requests := make(chan eventsTestRequest, 8)
	canceled := make(chan string, 8)
	server := newEventsTestServer(t, func(w http.ResponseWriter, r *http.Request) {
		req, id, err := eventsTestReadAndID(r)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		requests <- req
		eventsTestStartSSE(w)
		<-r.Context().Done()
		canceled <- id
	})
	session := newEventsTestSession(t, server)
	ctx := eventsTestContext(t)

	stream1, err := session.OpenEvents(ctx, EventsStreamOptions{Name: "train.event"})
	if err != nil {
		t.Fatalf("OpenEvents without optional options: %v", err)
	}
	req1 := eventsTestWait(t, requests, "first events/stream request")
	eventsTestAssertHeaders(t, req1, "events/stream", "train.event")
	params1 := eventsTestAssertEnvelope(t, req1, "events/stream", "events-1")
	if params1["name"] != "train.event" {
		t.Errorf("params.name = %v, want train.event", params1["name"])
	}
	arguments1, ok := params1["arguments"].(map[string]any)
	if !ok || len(arguments1) != 0 {
		t.Errorf("params.arguments = %v, want {}", params1["arguments"])
	}
	if _, present := params1["cursor"]; present {
		t.Errorf("params carry cursor when Cursor is nil: %v", params1)
	}
	if _, present := params1["maxAgeMs"]; present {
		t.Errorf("params carry maxAgeMs when MaxAgeMs is nil: %v", params1)
	}
	if err := stream1.Close(); err != nil {
		t.Fatalf("stream1.Close: %v", err)
	}
	if id := eventsTestWait(t, canceled, "first stream cancellation"); id != "events-1" {
		t.Errorf("canceled stream = %q, want events-1", id)
	}

	emptyCursor := ""
	zeroMaxAge := int64(0)
	stream2, err := session.OpenEvents(ctx, EventsStreamOptions{
		Name:      "train.event",
		Arguments: map[string]any{"target": "main"},
		Cursor:    &emptyCursor,
		MaxAgeMs:  &zeroMaxAge,
	})
	if err != nil {
		t.Fatalf("OpenEvents with explicit empty cursor and zero maxAgeMs: %v", err)
	}
	req2 := eventsTestWait(t, requests, "second events/stream request")
	eventsTestAssertHeaders(t, req2, "events/stream", "train.event")
	params2 := eventsTestAssertEnvelope(t, req2, "events/stream", "events-2")
	if !reflect.DeepEqual(params2["arguments"], map[string]any{"target": "main"}) {
		t.Errorf("params.arguments = %v, want target main", params2["arguments"])
	}
	cursorValue, present := params2["cursor"]
	if !present {
		t.Error("params omit cursor when Cursor points to empty string")
	} else if cursorValue != "" {
		t.Errorf("params.cursor = %v, want empty string", cursorValue)
	}
	maxAgeValue, present := params2["maxAgeMs"]
	if !present {
		t.Error("params omit maxAgeMs when MaxAgeMs points to 0")
	} else if number, ok := maxAgeValue.(json.Number); !ok || number.String() != "0" {
		t.Errorf("params.maxAgeMs = %v, want 0", maxAgeValue)
	}
	if err := stream2.Close(); err != nil {
		t.Fatalf("stream2.Close: %v", err)
	}
	if id := eventsTestWait(t, canceled, "second stream cancellation"); id != "events-2" {
		t.Errorf("canceled stream = %q, want events-2", id)
	}
}

// TestEventStreamRefusals checks JSON-RPC refusal errors and plain HTTP errors.
func TestEventStreamRefusals(t *testing.T) {
	cases := []struct {
		name        string
		status      int
		contentType string
		body        string
		wantRefusal bool
		wantCode    int64
		wantMessage string
		wantData    string
	}{
		{
			name:        "http 400 invalid params",
			status:      http.StatusBadRequest,
			contentType: "application/json",
			body:        `{"jsonrpc":"2.0","id":"{{ID}}","error":{"code":-32602,"message":"the subscription arguments do not satisfy the event type's schema","data":{"kind":"arguments"}}}`,
			wantRefusal: true,
			wantCode:    -32602,
			wantMessage: "the subscription arguments do not satisfy the event type's schema",
			wantData:    `{"kind":"arguments"}`,
		},
		{
			name:        "http 200 forbidden target",
			status:      http.StatusOK,
			contentType: "application/json",
			body:        `{"jsonrpc":"2.0","id":"{{ID}}","error":{"code":-32024,"message":"the target is not allowed","data":{"kind":"target"}}}`,
			wantRefusal: true,
			wantCode:    -32024,
			wantMessage: "the target is not allowed",
			wantData:    `{"kind":"target"}`,
		},
		{
			name:        "http 200 internal error",
			status:      http.StatusOK,
			contentType: "application/json",
			body:        `{"jsonrpc":"2.0","id":"{{ID}}","error":{"code":-32603,"message":"the event type has no argument schema"}}`,
			wantRefusal: true,
			wantCode:    -32603,
			wantMessage: "the event type has no argument schema",
		},
		{
			name:        "http 400 plain text",
			status:      http.StatusBadRequest,
			contentType: "text/plain; charset=utf-8",
			body:        "Content-Type must be 'application/json'\n",
		},
		{
			name:        "http 500 plain text",
			status:      http.StatusInternalServerError,
			contentType: "text/plain; charset=utf-8",
			body:        "the events endpoint is unavailable\n",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var count atomic.Int32
			requests := make(chan eventsTestRequest, 8)
			server := newEventsTestServer(t, func(w http.ResponseWriter, r *http.Request) {
				count.Add(1)
				req, id, err := eventsTestReadAndID(r)
				if err != nil {
					http.Error(w, err.Error(), http.StatusBadRequest)
					return
				}
				requests <- req
				body := strings.ReplaceAll(tc.body, "{{ID}}", id)
				w.Header().Set("Content-Type", tc.contentType)
				w.WriteHeader(tc.status)
				_, _ = io.WriteString(w, body)
			})
			session := newEventsTestSession(t, server)
			stream, err := session.OpenEvents(eventsTestContext(t), EventsStreamOptions{
				Name:      "train.event",
				Arguments: map[string]any{"target": "main"},
			})
			if stream != nil {
				t.Errorf("OpenEvents returned stream %#v, want nil", stream)
				_ = stream.Close()
			}
			if err == nil {
				t.Fatal("OpenEvents returned no error")
			}
			req := eventsTestWait(t, requests, "events/stream refusal request")
			eventsTestAssertHeaders(t, req, "events/stream", "train.event")
			params := eventsTestAssertEnvelope(t, req, "events/stream", "events-1")
			if params["name"] != "train.event" {
				t.Errorf("params.name = %v, want train.event", params["name"])
			}
			if got := count.Load(); got != 1 {
				t.Errorf("request count = %d, want 1", got)
			}
			if tc.wantRefusal {
				var refusal *EventsRefusalError
				if !errors.As(err, &refusal) {
					t.Fatalf("OpenEvents error = %T %v, want *EventsRefusalError", err, err)
				}
				if refusal.HTTPStatus != tc.status {
					t.Errorf("refusal HTTPStatus = %d, want %d", refusal.HTTPStatus, tc.status)
				}
				if refusal.JSONRPCError.Code != tc.wantCode {
					t.Errorf("refusal code = %d, want %d", refusal.JSONRPCError.Code, tc.wantCode)
				}
				if refusal.JSONRPCError.Message != tc.wantMessage {
					t.Errorf("refusal message = %q, want %q", refusal.JSONRPCError.Message, tc.wantMessage)
				}
				if tc.wantData != "" {
					eventsTestJSONEqual(t, "refusal data", refusal.JSONRPCError.Data, []byte(tc.wantData))
				} else if len(refusal.JSONRPCError.Data) != 0 {
					t.Errorf("refusal data = %s, want absent", refusal.JSONRPCError.Data)
				}
				if !strings.Contains(err.Error(), tc.wantMessage) {
					t.Errorf("error text %q does not contain %q", err, tc.wantMessage)
				}
				return
			}
			var refusal *EventsRefusalError
			if errors.As(err, &refusal) {
				t.Errorf("plain HTTP error decoded as EventsRefusalError: %v", err)
			}
			if !strings.Contains(err.Error(), fmt.Sprintf("%d", tc.status)) {
				t.Errorf("error text %q does not contain status %d", err, tc.status)
			}
			if wantBody := strings.TrimSpace(tc.body); !strings.Contains(err.Error(), wantBody) {
				t.Errorf("error text %q does not contain body %q", err, wantBody)
			}
		})
	}
}

// TestEventStreamCloseCancelsRequest checks stream Close, Next after Close and Session.Close.
func TestEventStreamCloseCancelsRequest(t *testing.T) {
	requests := make(chan eventsTestRequest, 8)
	canceled := make(chan string, 8)
	server := newEventsTestServer(t, func(w http.ResponseWriter, r *http.Request) {
		req, id, err := eventsTestReadAndID(r)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		requests <- req
		flusher := eventsTestStartSSE(w)
		if err := eventsTestWriteFrame(w, flusher, eventsTestActiveFrame(id, "0", false, 30000)); err != nil {
			return
		}
		<-r.Context().Done()
		canceled <- id
	})
	session := newEventsTestSession(t, server)
	ctx := eventsTestContext(t)

	stream1, err := session.OpenEvents(ctx, EventsStreamOptions{Name: "train.event"})
	if err != nil {
		t.Fatalf("first OpenEvents: %v", err)
	}
	req1 := eventsTestWait(t, requests, "first events/stream request")
	eventsTestAssertHeaders(t, req1, "events/stream", "train.event")
	eventsTestAssertEnvelope(t, req1, "events/stream", "events-1")
	frame1, err := stream1.Next(ctx)
	if err != nil {
		t.Fatalf("first Next: %v", err)
	}
	if frame1.Kind != EventFrameActive || frame1.SubscriptionID != "events-1" {
		t.Fatalf("first frame = %+v, want active events-1", frame1)
	}
	if err := stream1.Close(); err != nil {
		t.Fatalf("stream1.Close: %v", err)
	}
	if id := eventsTestWait(t, canceled, "first request cancellation"); id != "events-1" {
		t.Errorf("canceled stream = %q, want events-1", id)
	}
	if _, err := stream1.Next(ctx); !errors.Is(err, ErrEventStreamClosed) {
		t.Fatalf("Next after Close = %v, want ErrEventStreamClosed", err)
	}
	if err := stream1.Close(); err != nil {
		t.Fatalf("second stream1.Close: %v", err)
	}

	stream2, err := session.OpenEvents(ctx, EventsStreamOptions{Name: "train.event"})
	if err != nil {
		t.Fatalf("second OpenEvents: %v", err)
	}
	req2 := eventsTestWait(t, requests, "second events/stream request")
	eventsTestAssertHeaders(t, req2, "events/stream", "train.event")
	eventsTestAssertEnvelope(t, req2, "events/stream", "events-2")
	stream3, err := session.OpenEvents(ctx, EventsStreamOptions{Name: "train.event"})
	if err != nil {
		t.Fatalf("third OpenEvents: %v", err)
	}
	req3 := eventsTestWait(t, requests, "third events/stream request")
	eventsTestAssertHeaders(t, req3, "events/stream", "train.event")
	eventsTestAssertEnvelope(t, req3, "events/stream", "events-3")

	frame2, err := stream2.Next(ctx)
	if err != nil {
		t.Fatalf("second Next: %v", err)
	}
	if frame2.Kind != EventFrameActive || frame2.SubscriptionID != "events-2" {
		t.Fatalf("second frame = %+v, want active events-2", frame2)
	}
	frame3, err := stream3.Next(ctx)
	if err != nil {
		t.Fatalf("third Next: %v", err)
	}
	if frame3.Kind != EventFrameActive || frame3.SubscriptionID != "events-3" {
		t.Fatalf("third frame = %+v, want active events-3", frame3)
	}
	if err := session.Close(); err != nil {
		t.Fatalf("Session.Close: %v", err)
	}
	seen := make(map[string]bool)
	for i := 0; i < 2; i++ {
		seen[eventsTestWait(t, canceled, "session stream cancellation")] = true
	}
	if len(seen) != 2 || !seen["events-2"] || !seen["events-3"] {
		t.Errorf("canceled streams = %v, want events-2 and events-3", seen)
	}
	for _, stream := range []*EventStream{stream2, stream3} {
		if _, err := stream.Next(ctx); !errors.Is(err, ErrEventStreamClosed) {
			t.Errorf("Next after Session.Close = %v, want ErrEventStreamClosed", err)
		}
	}
}

// TestEventStreamCloseUnblocksNext checks that Close wakes a concurrent Next waiting for frames.
func TestEventStreamCloseUnblocksNext(t *testing.T) {
	server := newEventsTestServer(t, func(w http.ResponseWriter, r *http.Request) {
		_, id, err := eventsTestReadAndID(r)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		flusher := eventsTestStartSSE(w)
		if err := eventsTestWriteFrame(w, flusher, eventsTestActiveFrame(id, "0", false, 30000)); err != nil {
			return
		}
		<-r.Context().Done()
	})
	session := newEventsTestSession(t, server)
	ctx := eventsTestContext(t)
	stream, err := session.OpenEvents(ctx, EventsStreamOptions{Name: "train.event"})
	if err != nil {
		t.Fatalf("OpenEvents: %v", err)
	}
	active, err := stream.Next(ctx)
	if err != nil {
		t.Fatalf("Next active: %v", err)
	}
	if active.Kind != EventFrameActive || active.SubscriptionID != "events-1" {
		t.Fatalf("active frame = %+v, want active events-1", active)
	}

	started := make(chan struct{})
	nextDone := make(chan error, 1)
	go func() {
		close(started)
		_, err := stream.Next(ctx)
		nextDone <- err
	}()
	<-started
	select {
	case err := <-nextDone:
		t.Fatalf("Next returned before Close: %v", err)
	case <-time.After(50 * time.Millisecond):
	}

	closeDone := make(chan error, 1)
	go func() { closeDone <- stream.Close() }()
	select {
	case err := <-closeDone:
		if err != nil {
			t.Fatalf("Close: %v", err)
		}
	case <-time.After(eventsTestShortTimeout):
		t.Fatal("Close did not return while Next was waiting")
	}
	select {
	case err := <-nextDone:
		if !errors.Is(err, ErrEventStreamClosed) {
			t.Fatalf("Next after Close = %v, want ErrEventStreamClosed", err)
		}
	case <-time.After(eventsTestShortTimeout):
		t.Fatal("Close did not unblock the waiting Next")
	}
	if _, err := stream.Next(eventsTestShortContext(t)); !errors.Is(err, ErrEventStreamClosed) {
		t.Fatalf("Next after Close = %v, want ErrEventStreamClosed", err)
	}
}

// TestEventStreamCloseCancelsRequestAndWaitsForReadLoop checks Close cancels the request and waits for a blocked reader goroutine.
func TestEventStreamCloseCancelsRequestAndWaitsForReadLoop(t *testing.T) {
	release := make(chan struct{})
	var releaseOnce sync.Once
	releaseBody := func() { releaseOnce.Do(func() { close(release) }) }

	body := newEventsTestControlledBody(nil, release, false)
	ctxDoneCh := make(chan (<-chan struct{}), 1)
	session := newEventsTestControlledSession(t, body, ctxDoneCh)
	t.Cleanup(releaseBody)

	ctx := eventsTestContext(t)
	stream, err := session.OpenEvents(ctx, EventsStreamOptions{Name: "train.event"})
	if err != nil {
		t.Fatalf("OpenEvents: %v", err)
	}
	requestCtxDone := eventsTestWait(t, ctxDoneCh, "captured request context")
	select {
	case <-body.blocked:
	case <-time.After(eventsTestShortTimeout):
		t.Fatal("readLoop did not block reading the response body")
	}

	closeDone := make(chan error, 1)
	go func() { closeDone <- stream.Close() }()

	select {
	case <-requestCtxDone:
	case <-time.After(eventsTestShortTimeout):
		t.Fatal("Close did not cancel the events request context before the reader exited")
	}
	select {
	case err := <-closeDone:
		t.Fatalf("Close returned before the reader goroutine exited: %v", err)
	case <-time.After(200 * time.Millisecond):
	}

	releaseBody()
	select {
	case err := <-closeDone:
		if err != nil {
			t.Fatalf("Close after releasing the reader: %v", err)
		}
	case <-time.After(eventsTestShortTimeout):
		t.Fatal("Close did not return after the reader goroutine exited")
	}
}

// TestEventStreamReadLoopCancelsRequestOnNaturalEnd checks the reader cancels its request context after the final result without Close.
func TestEventStreamReadLoopCancelsRequestOnNaturalEnd(t *testing.T) {
	release := make(chan struct{})
	var releaseOnce sync.Once
	releaseBody := func() { releaseOnce.Do(func() { close(release) }) }

	var bodyData bytes.Buffer
	for _, frame := range [][]byte{
		eventsTestActiveFrame("events-1", "0", false, 30000),
		eventsTestFinalFrame("events-1", "complete"),
	} {
		fmt.Fprintf(&bodyData, "data: %s\n\n", frame)
	}
	body := newEventsTestControlledBody(bodyData.Bytes(), release, true)
	ctxDoneCh := make(chan (<-chan struct{}), 1)
	session := newEventsTestControlledSession(t, body, ctxDoneCh)
	t.Cleanup(releaseBody)

	ctx := eventsTestContext(t)
	stream, err := session.OpenEvents(ctx, EventsStreamOptions{Name: "train.event"})
	if err != nil {
		t.Fatalf("OpenEvents: %v", err)
	}
	requestCtxDone := eventsTestWait(t, ctxDoneCh, "captured request context")

	active, err := stream.Next(ctx)
	if err != nil {
		t.Fatalf("Next active: %v", err)
	}
	if active.Kind != EventFrameActive || active.SubscriptionID != "events-1" {
		t.Fatalf("first frame = %+v, want active events-1", active)
	}
	result, err := stream.Next(ctx)
	if err != nil {
		t.Fatalf("Next result: %v", err)
	}
	if result.Kind != EventFrameResult || result.SubscriptionID != "events-1" {
		t.Fatalf("result frame = %+v, want result events-1", result)
	}
	if _, err := stream.Next(ctx); !errors.Is(err, io.EOF) {
		t.Fatalf("Next after final result = %v, want io.EOF", err)
	}
	select {
	case <-stream.done:
	case <-time.After(eventsTestShortTimeout):
		t.Fatal("readLoop did not exit after the final result")
	}
	select {
	case <-requestCtxDone:
	case <-time.After(eventsTestShortTimeout):
		t.Fatal("readLoop did not cancel the request context after ending without Close")
	}
	if err := stream.Close(); err != nil {
		t.Fatalf("stream.Close after natural end: %v", err)
	}
}

// TestEventStreamUnexpectedEnd checks the distinction between an unexpected close and a final result.
func TestEventStreamUnexpectedEnd(t *testing.T) {
	t.Run("unexpected end", func(t *testing.T) {
		server := newEventsTestServer(t, func(w http.ResponseWriter, r *http.Request) {
			_, id, err := eventsTestReadAndID(r)
			if err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			flusher := eventsTestStartSSE(w)
			_ = eventsTestWriteFrame(w, flusher, eventsTestActiveFrame(id, "0", false, 30000))
		})
		session := newEventsTestSession(t, server)
		ctx := eventsTestContext(t)
		stream, err := session.OpenEvents(ctx, EventsStreamOptions{Name: "train.event"})
		if err != nil {
			t.Fatalf("OpenEvents: %v", err)
		}
		defer func() { _ = stream.Close() }()
		active, err := stream.Next(ctx)
		if err != nil {
			t.Fatalf("Next active: %v", err)
		}
		if active.Kind != EventFrameActive || active.SubscriptionID != "events-1" {
			t.Fatalf("active frame = %+v, want active events-1", active)
		}
		_, err = stream.Next(ctx)
		if err == nil {
			t.Fatal("Next after unexpected end returned no error")
		}
		if !errors.Is(err, ErrEventStreamEnded) {
			t.Fatalf("Next error = %v, want ErrEventStreamEnded", err)
		}
		if errors.Is(err, io.EOF) {
			t.Fatalf("Next error = %v, want not io.EOF", err)
		}
	})

	t.Run("final result", func(t *testing.T) {
		server := newEventsTestServer(t, func(w http.ResponseWriter, r *http.Request) {
			_, id, err := eventsTestReadAndID(r)
			if err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			flusher := eventsTestStartSSE(w)
			if err := eventsTestWriteFrame(w, flusher, eventsTestActiveFrame(id, "0", false, 30000)); err != nil {
				return
			}
			_ = eventsTestWriteFrame(w, flusher, eventsTestFinalFrame(id, "complete"))
		})
		session := newEventsTestSession(t, server)
		ctx := eventsTestContext(t)
		stream, err := session.OpenEvents(ctx, EventsStreamOptions{Name: "train.event"})
		if err != nil {
			t.Fatalf("OpenEvents: %v", err)
		}
		defer func() { _ = stream.Close() }()
		active, err := stream.Next(ctx)
		if err != nil {
			t.Fatalf("Next active: %v", err)
		}
		if active.Kind != EventFrameActive {
			t.Fatalf("first frame kind = %q, want active", active.Kind)
		}
		result, err := stream.Next(ctx)
		if err != nil {
			t.Fatalf("Next result: %v", err)
		}
		if result.Kind != EventFrameResult || result.SubscriptionID != "events-1" {
			t.Fatalf("result frame = %+v, want result events-1", result)
		}
		if result.Result == nil || result.Result.ResultType != "complete" {
			t.Fatalf("final result = %+v, want complete", result.Result)
		}
		if _, err := stream.Next(ctx); !errors.Is(err, io.EOF) {
			t.Fatalf("Next after final result = %v, want io.EOF", err)
		}
	})
}

// TestEventStreamParentContextCancelEndsWithEventStreamEnded checks canceling the OpenEvents context ends Next with ErrEventStreamEnded rather than io.EOF.
func TestEventStreamParentContextCancelEndsWithEventStreamEnded(t *testing.T) {
	server := newEventsTestServer(t, func(w http.ResponseWriter, r *http.Request) {
		_, id, err := eventsTestReadAndID(r)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		flusher := eventsTestStartSSE(w)
		if err := eventsTestWriteFrame(w, flusher, eventsTestActiveFrame(id, "0", false, 30000)); err != nil {
			return
		}
		<-r.Context().Done()
	})
	session := newEventsTestSession(t, server)
	parent, cancel := context.WithCancel(eventsTestContext(t))
	defer cancel()
	stream, err := session.OpenEvents(parent, EventsStreamOptions{Name: "train.event"})
	if err != nil {
		t.Fatalf("OpenEvents: %v", err)
	}
	defer func() { _ = stream.Close() }()
	active, err := stream.Next(parent)
	if err != nil {
		t.Fatalf("Next active: %v", err)
	}
	if active.Kind != EventFrameActive || active.SubscriptionID != "events-1" {
		t.Fatalf("active frame = %+v, want active events-1", active)
	}
	cancel()
	_, err = stream.Next(eventsTestShortContext(t))
	if err == nil {
		t.Fatal("Next after canceling the OpenEvents context returned no error")
	}
	if !errors.Is(err, ErrEventStreamEnded) {
		t.Fatalf("Next error = %v, want ErrEventStreamEnded", err)
	}
	if errors.Is(err, io.EOF) {
		t.Fatalf("Next error = %v, want not io.EOF", err)
	}
}

// TestEventStreamNextContextTimeout checks that Next context bounds one wait without closing the stream.
func TestEventStreamNextContextTimeout(t *testing.T) {
	requests := make(chan eventsTestRequest, 8)
	release := make(chan struct{}, 1)
	t.Cleanup(func() {
		select {
		case release <- struct{}{}:
		default:
		}
	})
	data := map[string]any{
		"id":             1,
		"type":           "target_paused",
		"at":             "2026-12-17T13:00:00Z",
		"target":         "main",
		"schema_version": 1,
	}
	server := newEventsTestServer(t, func(w http.ResponseWriter, r *http.Request) {
		req, id, err := eventsTestReadAndID(r)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		requests <- req
		flusher := eventsTestStartSSE(w)
		if err := eventsTestWriteFrame(w, flusher, eventsTestActiveFrame(id, "0", false, 30000)); err != nil {
			return
		}
		select {
		case <-release:
		case <-r.Context().Done():
			return
		}
		frame := eventsTestEventFrame(id, "1", "1", "2026-12-17T13:00:01Z", data)
		if err := eventsTestWriteFrame(w, flusher, frame); err != nil {
			return
		}
		<-r.Context().Done()
	})
	session := newEventsTestSession(t, server)
	ctx := eventsTestContext(t)
	stream, err := session.OpenEvents(ctx, EventsStreamOptions{
		Name:      "train.event",
		Arguments: map[string]any{"target": "main"},
	})
	if err != nil {
		t.Fatalf("OpenEvents: %v", err)
	}
	req := eventsTestWait(t, requests, "events/stream request")
	eventsTestAssertHeaders(t, req, "events/stream", "train.event")
	eventsTestAssertEnvelope(t, req, "events/stream", "events-1")
	active, err := stream.Next(ctx)
	if err != nil {
		t.Fatalf("Next active: %v", err)
	}
	if active.Kind != EventFrameActive || active.SubscriptionID != "events-1" {
		t.Fatalf("active frame = %+v, want active events-1", active)
	}
	waitCtx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
	_, err = stream.Next(waitCtx)
	cancel()
	if err == nil {
		t.Fatal("Next with short context returned no error")
	}
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Next error = %v, want context.DeadlineExceeded", err)
	}
	release <- struct{}{}
	event, err := stream.Next(eventsTestShortContext(t))
	if err != nil {
		t.Fatalf("Next after release: %v", err)
	}
	if event.Kind != EventFrameEvent || event.SubscriptionID != "events-1" {
		t.Fatalf("event frame = %+v, want event events-1", event)
	}
	if event.Event == nil {
		t.Fatal("event frame has nil Event")
	}
	if event.Event.EventID != "1" || event.Event.Cursor != "1" {
		t.Errorf("event id and cursor = %q and %q, want 1 and 1", event.Event.EventID, event.Event.Cursor)
	}
	if event.Event.Name != "train.event" || event.Event.Timestamp != "2026-12-17T13:00:01Z" {
		t.Errorf("event name and timestamp = %q and %q", event.Event.Name, event.Event.Timestamp)
	}
	eventsTestJSONEqual(t, "event data", event.Event.Data, eventsTestMustJSON(data))
	if err := stream.Close(); err != nil {
		t.Fatalf("stream.Close: %v", err)
	}
}

// TestEventStreamJoinsMultiLineData checks that consecutive data lines form one JSON frame.
func TestEventStreamJoinsMultiLineData(t *testing.T) {
	server := newEventsTestServer(t, func(w http.ResponseWriter, r *http.Request) {
		if _, err := eventsTestReadRequest(r); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		flusher := eventsTestStartSSE(w)
		frame := "data: {\"jsonrpc\":\"2.0\",\"method\":\"notifications/events/heartbeat\",\n" +
			"data: \"params\":{\"cursor\":\"7\",\"_meta\":{\"io.modelcontextprotocol/subscriptionId\":\"events-1\"}}}\n\n"
		if _, err := io.WriteString(w, frame); err != nil {
			return
		}
		if flusher != nil {
			flusher.Flush()
		}
	})
	session := newEventsTestSession(t, server)
	ctx := eventsTestContext(t)
	stream, err := session.OpenEvents(ctx, EventsStreamOptions{Name: "train.event"})
	if err != nil {
		t.Fatalf("OpenEvents: %v", err)
	}
	defer func() { _ = stream.Close() }()
	got, err := stream.Next(ctx)
	if err != nil {
		t.Fatalf("Next: %v", err)
	}
	if got.Kind != EventFrameHeartbeat || got.SubscriptionID != "events-1" {
		t.Fatalf("frame = %+v, want heartbeat events-1", got)
	}
	if got.Heartbeat == nil || got.Heartbeat.Cursor != "7" {
		t.Fatalf("heartbeat = %+v, want cursor 7", got.Heartbeat)
	}
}

// TestEventStreamRejectsInvalidFrames checks malformed frames and subscription id mismatches.
func TestEventStreamRejectsInvalidFrames(t *testing.T) {
	cases := []struct {
		name          string
		frame         string
		wantSubstring string
	}{
		{
			name:          "mismatched subscription id",
			frame:         string(eventsTestActiveFrame("events-9", "0", false, 30000)),
			wantSubstring: "subscription id",
		},
		{
			name:          "missing active field",
			frame:         `{"jsonrpc":"2.0","method":"notifications/events/active","params":{"cursor":"0","truncated":false,"_meta":{"io.modelcontextprotocol/subscriptionId":"events-1"}}}`,
			wantSubstring: "heartbeatMs",
		},
		{
			name:          "malformed json",
			frame:         `{"jsonrpc":"2.0","method":`,
			wantSubstring: "invalid JSON",
		},
		{
			name:          "unknown notification",
			frame:         `{"jsonrpc":"2.0","method":"notifications/events/unknown","params":{"_meta":{"io.modelcontextprotocol/subscriptionId":"events-1"}}}`,
			wantSubstring: "unknown notification",
		},
		{
			name:          "wrong final id",
			frame:         `{"jsonrpc":"2.0","id":"events-9","result":{"resultType":"complete","_meta":{"io.modelcontextprotocol/subscriptionId":"events-1"}}}`,
			wantSubstring: "id =",
		},
		{
			name:          "mismatched final subscription id",
			frame:         `{"jsonrpc":"2.0","id":"events-1","result":{"resultType":"complete","_meta":{"io.modelcontextprotocol/subscriptionId":"events-9"}}}`,
			wantSubstring: "subscription id",
		},
		{
			name:          "missing event data",
			frame:         `{"jsonrpc":"2.0","method":"notifications/events/event","params":{"eventId":"1","name":"train.event","timestamp":"2026-12-17T13:00:00Z","cursor":"1","_meta":{"io.modelcontextprotocol/subscriptionId":"events-1"}}}`,
			wantSubstring: "data",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			server := newEventsTestServer(t, func(w http.ResponseWriter, r *http.Request) {
				if _, err := eventsTestReadRequest(r); err != nil {
					http.Error(w, err.Error(), http.StatusBadRequest)
					return
				}
				flusher := eventsTestStartSSE(w)
				_ = eventsTestWriteFrame(w, flusher, []byte(tc.frame))
			})
			session := newEventsTestSession(t, server)
			ctx := eventsTestContext(t)
			stream, err := session.OpenEvents(ctx, EventsStreamOptions{Name: "train.event"})
			if err != nil {
				t.Fatalf("OpenEvents: %v", err)
			}
			defer func() { _ = stream.Close() }()
			_, err = stream.Next(ctx)
			if err == nil {
				t.Fatal("Next on invalid frame returned no error")
			}
			if !strings.Contains(err.Error(), tc.wantSubstring) {
				t.Fatalf("Next error = %v, want substring %q", err, tc.wantSubstring)
			}
			if errors.Is(err, io.EOF) || errors.Is(err, ErrEventStreamClosed) {
				t.Fatalf("Next error = %v, want a frame decoding error", err)
			}
		})
	}
}
