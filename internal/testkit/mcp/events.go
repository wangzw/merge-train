package mcp

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime"
	"net/http"
	"strconv"
	"strings"
	"sync"
)

const (
	eventsListMethod        = "events/list"
	eventsStreamMethod      = "events/stream"
	eventsSubscriptionIDKey = "io.modelcontextprotocol/subscriptionId"
	eventsStreamContentType = "text/event-stream"
	eventsListAccept        = "application/json, text/event-stream"
	eventsProtocolVersion   = "2026-07-28"
	eventsClientName        = "merge-train-testkit"
	eventsClientVersion     = "0.1.0"
	eventsExtensionName     = "io.modelcontextprotocol/events"
	eventsMetaProtocolKey   = "io.modelcontextprotocol/protocolVersion"
	eventsMetaCapsKey       = "io.modelcontextprotocol/clientCapabilities"
	eventsMetaClientInfoKey = "io.modelcontextprotocol/clientInfo"
)

var (
	// ErrEventStreamEnded reports a stream that closed before its final result.
	ErrEventStreamEnded = errors.New("mcp: event stream ended before the final result")
	// ErrEventStreamClosed reports a call to Next after Close.
	ErrEventStreamClosed = errors.New("mcp: event stream is closed")
)

// JSONRPCError is a JSON-RPC error object returned by an events request.
type JSONRPCError struct {
	// Code is the JSON-RPC error code.
	Code int64 `json:"code"`
	// Message describes the error.
	Message string `json:"message"`
	// Data is optional structured error detail.
	Data json.RawMessage `json:"data,omitempty"`
}

// EventsRefusalError reports an events request refused with a JSON-RPC error.
type EventsRefusalError struct {
	// HTTPStatus is the HTTP status code of the refusal response.
	HTTPStatus int
	// JSONRPCError is the JSON-RPC error object in the refusal response.
	JSONRPCError JSONRPCError
}

// Error describes the refusal status and JSON-RPC error.
func (e *EventsRefusalError) Error() string {
	if e == nil {
		return "mcp: events request refused"
	}
	text := fmt.Sprintf("mcp: events request refused with HTTP %d: JSON-RPC error %d: %s",
		e.HTTPStatus, e.JSONRPCError.Code, e.JSONRPCError.Message)
	if len(e.JSONRPCError.Data) > 0 {
		text += ": " + string(e.JSONRPCError.Data)
	}
	return text
}

// EventType is one event type returned by events/list.
type EventType struct {
	// Name is the event type identifier.
	Name string `json:"name"`
	// Title is an optional short display name.
	Title string `json:"title,omitempty"`
	// Description explains what the event type reports.
	Description string `json:"description"`
	// Delivery lists the supported delivery modes.
	Delivery []string `json:"delivery"`
	// InputSchema is the JSON schema of subscription arguments.
	InputSchema json.RawMessage `json:"inputSchema"`
	// PayloadSchema is the JSON schema of event payloads.
	PayloadSchema json.RawMessage `json:"payloadSchema"`
}

// EventsListResult is one page of events/list.
type EventsListResult struct {
	// Events holds the event types in this page.
	Events []EventType `json:"events"`
	// ResultType is the server result type, normally "complete".
	ResultType string `json:"resultType"`
	// NextCursor is present when another page follows.
	NextCursor string `json:"nextCursor,omitempty"`
	// Raw is the raw JSON result object.
	Raw json.RawMessage `json:"-"`
}

// EventsStreamOptions configures one events/stream subscription.
type EventsStreamOptions struct {
	// Name is the event type name, for example "train.event".
	Name string
	// Arguments are the event type arguments; nil sends an empty object.
	Arguments map[string]any
	// Cursor starts after a known cursor; nil starts from the current position.
	Cursor *string
	// MaxAgeMs asks for events no older than this age; nil sends no limit.
	MaxAgeMs *int64
}

// EventFrameKind names one kind of events/stream frame.
type EventFrameKind string

const (
	// EventFrameActive is the opening subscription frame.
	EventFrameActive EventFrameKind = "active"
	// EventFrameEvent carries one event occurrence.
	EventFrameEvent EventFrameKind = "event"
	// EventFrameHeartbeat carries the current cursor.
	EventFrameHeartbeat EventFrameKind = "heartbeat"
	// EventFrameError reports a recoverable source error.
	EventFrameError EventFrameKind = "error"
	// EventFrameTerminated reports that the subscription source ended.
	EventFrameTerminated EventFrameKind = "terminated"
	// EventFrameResult is the final JSON-RPC result frame.
	EventFrameResult EventFrameKind = "result"
)

// EventActive holds the opening active frame of a subscription.
type EventActive struct {
	// Cursor is the starting cursor.
	Cursor string
	// Truncated reports that the requested cursor was not a known position.
	Truncated bool
	// HeartbeatMs is the heartbeat interval in milliseconds.
	HeartbeatMs int64
}

// EventOccurrence holds one event frame of a subscription.
type EventOccurrence struct {
	// EventID is the event identifier as a decimal string.
	EventID string
	// Name is the event type name.
	Name string
	// Timestamp is the event time in UTC RFC3339Nano format.
	Timestamp string
	// Data is the event payload JSON object.
	Data json.RawMessage
	// Cursor is the cursor after this event.
	Cursor string
}

// EventHeartbeat holds one heartbeat frame of a subscription.
type EventHeartbeat struct {
	// Cursor is the current cursor.
	Cursor string
}

// EventsFinalResult holds the final result of a subscription.
type EventsFinalResult struct {
	// ResultType is the server result type, normally "complete".
	ResultType string
}

// EventFrame is one decoded events/stream frame.
type EventFrame struct {
	// Kind identifies which frame payload is set.
	Kind EventFrameKind
	// SubscriptionID is the validated subscription identifier.
	SubscriptionID string
	// Active is set for EventFrameActive.
	Active *EventActive
	// Event is set for EventFrameEvent.
	Event *EventOccurrence
	// Heartbeat is set for EventFrameHeartbeat.
	Heartbeat *EventHeartbeat
	// Error is set for EventFrameError and EventFrameTerminated.
	Error *JSONRPCError
	// Result is set for EventFrameResult.
	Result *EventsFinalResult
	// Raw is the raw JSON of the frame.
	Raw json.RawMessage
}

// EventStream is one open events/stream subscription.
type EventStream struct {
	session *Session
	id      string
	resp    *http.Response
	cancel  context.CancelFunc

	notify chan struct{}
	done   chan struct{}

	closeOnce sync.Once
	closeErr  error

	mu             sync.Mutex
	queue          []EventFrame
	terminalErr    error
	finalDelivered bool
	closed         bool

	bodyCloseOnce sync.Once
	bodyCloseErr  error
}

type eventsEnvelope struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id"`
	Method  string          `json:"method"`
	Params  json.RawMessage `json:"params"`
	Result  json.RawMessage `json:"result"`
	Error   *JSONRPCError   `json:"error"`
}

type eventsListRequest struct {
	JSONRPC string           `json:"jsonrpc"`
	ID      string           `json:"id"`
	Method  string           `json:"method"`
	Params  eventsListParams `json:"params"`
}

type eventsListParams struct {
	Meta map[string]any `json:"_meta"`
}

type eventsStreamRequest struct {
	JSONRPC string             `json:"jsonrpc"`
	ID      string             `json:"id"`
	Method  string             `json:"method"`
	Params  eventsStreamParams `json:"params"`
}

type eventsStreamParams struct {
	Meta      map[string]any `json:"_meta"`
	Name      string         `json:"name"`
	Arguments map[string]any `json:"arguments"`
	Cursor    *string        `json:"cursor,omitempty"`
	MaxAgeMs  *int64         `json:"maxAgeMs,omitempty"`
}

func eventsRequestMeta() map[string]any {
	return map[string]any{
		eventsMetaProtocolKey: eventsProtocolVersion,
		eventsMetaCapsKey: map[string]any{
			"extensions": map[string]any{
				eventsExtensionName: map[string]any{},
			},
		},
		eventsMetaClientInfoKey: map[string]any{
			"name":    eventsClientName,
			"version": eventsClientVersion,
		},
	}
}

func (s *Session) nextEventRequestID() (string, error) {
	if s == nil {
		return "", errSessionClosed
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed || s.endpoint == "" || s.http == nil {
		return "", errSessionClosed
	}
	s.nextEvent++
	return "events-" + strconv.FormatUint(s.nextEvent, 10), nil
}

func setEventsRequestHeaders(req *http.Request, method string) {
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", eventsListAccept)
	req.Header.Set("Mcp-Protocol-Version", eventsProtocolVersion)
	req.Header.Set("Mcp-Method", method)
}

// ListEvents returns the event types offered by the MCP endpoint.
func (s *Session) ListEvents(ctx context.Context) (*EventsListResult, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	requestID, err := s.nextEventRequestID()
	if err != nil {
		return nil, err
	}
	payload := eventsListRequest{
		JSONRPC: "2.0",
		ID:      requestID,
		Method:  eventsListMethod,
		Params:  eventsListParams{Meta: eventsRequestMeta()},
	}
	encoded, err := json.Marshal(payload)
	if err != nil {
		return nil, fmt.Errorf("mcp: encoding events/list request: %w", err)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, s.endpoint, bytes.NewReader(encoded))
	if err != nil {
		return nil, err
	}
	setEventsRequestHeaders(req, eventsListMethod)
	resp, err := s.http.Do(req)
	if err != nil {
		return nil, fmt.Errorf("mcp: listing events: %w", err)
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, fmt.Errorf("mcp: reading events/list response: %w", err)
	}
	envelope, ok := decodeEventsEnvelope(body)
	if ok {
		responseID, idErr := decodeJSONString(envelope.ID)
		if idErr != nil {
			return nil, fmt.Errorf("mcp: events/list response id: %w", idErr)
		}
		if responseID != requestID {
			return nil, fmt.Errorf("mcp: events/list response id = %q, want %q", responseID, requestID)
		}
	}
	if ok && envelope.Error != nil {
		return nil, &EventsRefusalError{HTTPStatus: resp.StatusCode, JSONRPCError: *envelope.Error}
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, eventsHTTPStatusError("events/list", resp.StatusCode, body)
	}
	if !ok {
		return nil, fmt.Errorf("mcp: events/list returned an invalid JSON response with HTTP %d: %s",
			resp.StatusCode, strings.TrimSpace(string(body)))
	}
	resultRaw := bytes.TrimSpace(envelope.Result)
	if len(resultRaw) == 0 || bytes.Equal(resultRaw, []byte("null")) {
		return nil, errors.New("mcp: events/list response has no result")
	}
	var result EventsListResult
	if err := json.Unmarshal(resultRaw, &result); err != nil {
		return nil, fmt.Errorf("mcp: decoding events/list result: %w", err)
	}
	result.Raw = append(json.RawMessage(nil), resultRaw...)
	return &result, nil
}

// OpenEvents opens one events/stream subscription and returns after response
// headers arrive. The context controls the whole stream lifetime.
func (s *Session) OpenEvents(ctx context.Context, opts EventsStreamOptions) (*EventStream, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	requestID, err := s.nextEventRequestID()
	if err != nil {
		return nil, err
	}
	arguments := opts.Arguments
	if arguments == nil {
		arguments = map[string]any{}
	}
	payload := eventsStreamRequest{
		JSONRPC: "2.0",
		ID:      requestID,
		Method:  eventsStreamMethod,
		Params: eventsStreamParams{
			Meta:      eventsRequestMeta(),
			Name:      opts.Name,
			Arguments: arguments,
			Cursor:    opts.Cursor,
			MaxAgeMs:  opts.MaxAgeMs,
		},
	}
	encoded, err := json.Marshal(payload)
	if err != nil {
		return nil, fmt.Errorf("mcp: encoding events/stream request: %w", err)
	}
	requestCtx, cancel := context.WithCancel(ctx)
	req, err := http.NewRequestWithContext(requestCtx, http.MethodPost, s.endpoint, bytes.NewReader(encoded))
	if err != nil {
		cancel()
		return nil, err
	}
	setEventsRequestHeaders(req, eventsStreamMethod)
	req.Header.Set("Mcp-Name", opts.Name)
	resp, err := s.http.Do(req)
	if err != nil {
		cancel()
		return nil, fmt.Errorf("mcp: opening events/stream: %w", err)
	}
	if resp.StatusCode >= 200 && resp.StatusCode < 300 &&
		mediaTypeBase(resp.Header.Get("Content-Type")) == eventsStreamContentType {
		stream := &EventStream{
			session: s,
			id:      requestID,
			resp:    resp,
			cancel:  cancel,
			notify:  make(chan struct{}, 1),
			done:    make(chan struct{}),
		}
		s.mu.Lock()
		if s.closed {
			s.mu.Unlock()
			cancel()
			_ = resp.Body.Close()
			return nil, errSessionClosed
		}
		if s.streams == nil {
			s.streams = make(map[*EventStream]struct{})
		}
		s.streams[stream] = struct{}{}
		go stream.readLoop()
		s.mu.Unlock()
		return stream, nil
	}
	body, readErr := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	cancel()
	if readErr != nil {
		return nil, fmt.Errorf("mcp: reading events/stream response: %w", readErr)
	}
	if envelope, ok := decodeEventsEnvelope(body); ok && envelope.Error != nil {
		return nil, &EventsRefusalError{HTTPStatus: resp.StatusCode, JSONRPCError: *envelope.Error}
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, eventsHTTPStatusError("events/stream", resp.StatusCode, body)
	}
	return nil, fmt.Errorf("mcp: events/stream returned HTTP %d with content type %q, want text/event-stream: %s",
		resp.StatusCode, resp.Header.Get("Content-Type"), strings.TrimSpace(string(body)))
}

// Next returns the next event frame in arrival order. It returns io.EOF after
// the final result, a wrapped ErrEventStreamEnded when the stream ends before
// the final result, and ErrEventStreamClosed after Close.
func (e *EventStream) Next(ctx context.Context) (EventFrame, error) {
	if e == nil {
		return EventFrame{}, ErrEventStreamClosed
	}
	if ctx == nil {
		ctx = context.Background()
	}
	for {
		e.mu.Lock()
		if e.closed {
			e.mu.Unlock()
			return EventFrame{}, ErrEventStreamClosed
		}
		if len(e.queue) > 0 {
			frame := e.queue[0]
			e.queue = e.queue[1:]
			if frame.Kind == EventFrameResult {
				e.finalDelivered = true
			}
			e.mu.Unlock()
			return frame, nil
		}
		if e.finalDelivered {
			e.mu.Unlock()
			return EventFrame{}, io.EOF
		}
		if e.terminalErr != nil {
			err := e.terminalErr
			e.mu.Unlock()
			return EventFrame{}, err
		}
		notify := e.notify
		done := e.done
		e.mu.Unlock()
		select {
		case <-notify:
		case <-done:
		case <-ctx.Done():
			return EventFrame{}, ctx.Err()
		}
	}
}

// Close cancels the request, closes the response body and waits for the reader
// goroutine to exit. It is idempotent.
func (e *EventStream) Close() error {
	if e == nil {
		return nil
	}
	e.closeOnce.Do(func() {
		e.mu.Lock()
		e.closed = true
		e.mu.Unlock()
		e.signal()
		if e.cancel != nil {
			e.cancel()
		}
		e.closeErr = e.closeBody()
		if e.done != nil {
			<-e.done
		}
		if e.session != nil {
			e.session.unregisterEventStream(e)
		}
	})
	return e.closeErr
}

func (e *EventStream) readLoop() {
	defer close(e.done)
	defer e.closeBody()
	if e.cancel != nil {
		defer e.cancel()
	}
	reader := bufio.NewReader(e.resp.Body)
	for {
		raw, err := readSSEData(reader)
		if err != nil {
			e.mu.Lock()
			closed := e.closed
			e.mu.Unlock()
			if closed {
				return
			}
			e.finish(fmt.Errorf("%w: %v", ErrEventStreamEnded, err))
			return
		}
		frame, err := parseEventFrame(raw, e.id)
		if err != nil {
			e.mu.Lock()
			closed := e.closed
			e.mu.Unlock()
			if closed {
				return
			}
			e.finish(fmt.Errorf("mcp: invalid events/stream frame: %w", err))
			return
		}
		e.mu.Lock()
		if e.closed {
			e.mu.Unlock()
			return
		}
		e.queue = append(e.queue, frame)
		e.mu.Unlock()
		e.signal()
		if frame.Kind == EventFrameResult {
			return
		}
	}
}

func (e *EventStream) finish(err error) {
	e.mu.Lock()
	if !e.closed && e.terminalErr == nil {
		e.terminalErr = err
	}
	e.mu.Unlock()
	e.signal()
}

func (e *EventStream) signal() {
	select {
	case e.notify <- struct{}{}:
	default:
	}
}

func (e *EventStream) closeBody() error {
	e.bodyCloseOnce.Do(func() {
		if e.resp != nil && e.resp.Body != nil {
			e.bodyCloseErr = e.resp.Body.Close()
		}
	})
	return e.bodyCloseErr
}

func (s *Session) unregisterEventStream(stream *EventStream) {
	if s == nil {
		return
	}
	s.mu.Lock()
	delete(s.streams, stream)
	s.mu.Unlock()
}

func readSSEData(reader *bufio.Reader) (json.RawMessage, error) {
	var data []byte
	hasData := false
	for {
		line, err := reader.ReadString('\n')
		if len(line) > 0 {
			line = strings.TrimSuffix(line, "\n")
			line = strings.TrimSuffix(line, "\r")
			switch {
			case line == "":
				if hasData {
					return append(json.RawMessage(nil), data...), nil
				}
			case strings.HasPrefix(line, "data:"):
				value := strings.TrimPrefix(line, "data:")
				value = strings.TrimPrefix(value, " ")
				if hasData {
					data = append(data, '\n')
				}
				data = append(data, value...)
				hasData = true
			case line == "data":
				if hasData {
					data = append(data, '\n')
				}
				hasData = true
			}
		}
		if err != nil {
			if errors.Is(err, io.EOF) {
				return nil, io.EOF
			}
			return nil, err
		}
	}
}

func parseEventFrame(raw json.RawMessage, requestID string) (EventFrame, error) {
	copied := append(json.RawMessage(nil), raw...)
	var envelope eventsEnvelope
	if err := json.Unmarshal(copied, &envelope); err != nil {
		return EventFrame{}, fmt.Errorf("invalid JSON: %w", err)
	}
	if envelope.JSONRPC != "2.0" {
		return EventFrame{}, fmt.Errorf("jsonrpc = %q, want %q", envelope.JSONRPC, "2.0")
	}
	if envelope.Method != "" {
		return parseEventNotification(copied, envelope, requestID)
	}
	if envelope.Error != nil {
		return EventFrame{}, fmt.Errorf("JSON-RPC error %d: %s", envelope.Error.Code, envelope.Error.Message)
	}
	if len(bytes.TrimSpace(envelope.Result)) == 0 || bytes.Equal(bytes.TrimSpace(envelope.Result), []byte("null")) {
		return EventFrame{}, errors.New("frame has neither a notification method nor a result")
	}
	return parseEventFinalResult(copied, envelope, requestID)
}

func parseEventNotification(raw json.RawMessage, envelope eventsEnvelope, requestID string) (EventFrame, error) {
	params, err := decodeJSONObject(envelope.Params)
	if err != nil {
		return EventFrame{}, fmt.Errorf("params: %w", err)
	}
	subscriptionID, err := eventSubscriptionID(params, requestID)
	if err != nil {
		return EventFrame{}, fmt.Errorf("params: %w", err)
	}
	frame := EventFrame{SubscriptionID: subscriptionID, Raw: raw}
	switch envelope.Method {
	case "notifications/events/active":
		cursor, err := requiredEventString(params, "cursor")
		if err != nil {
			return EventFrame{}, fmt.Errorf("active: %w", err)
		}
		truncated, err := requiredEventBool(params, "truncated")
		if err != nil {
			return EventFrame{}, fmt.Errorf("active: %w", err)
		}
		heartbeatMs, err := requiredEventInt64(params, "heartbeatMs")
		if err != nil {
			return EventFrame{}, fmt.Errorf("active: %w", err)
		}
		frame.Kind = EventFrameActive
		frame.Active = &EventActive{Cursor: cursor, Truncated: truncated, HeartbeatMs: heartbeatMs}
	case "notifications/events/event":
		eventID, err := requiredEventString(params, "eventId")
		if err != nil {
			return EventFrame{}, fmt.Errorf("event: %w", err)
		}
		name, err := requiredEventString(params, "name")
		if err != nil {
			return EventFrame{}, fmt.Errorf("event: %w", err)
		}
		timestamp, err := requiredEventString(params, "timestamp")
		if err != nil {
			return EventFrame{}, fmt.Errorf("event: %w", err)
		}
		data, err := requiredEventObjectRaw(params, "data")
		if err != nil {
			return EventFrame{}, fmt.Errorf("event: %w", err)
		}
		cursor, err := requiredEventString(params, "cursor")
		if err != nil {
			return EventFrame{}, fmt.Errorf("event: %w", err)
		}
		frame.Kind = EventFrameEvent
		frame.Event = &EventOccurrence{
			EventID:   eventID,
			Name:      name,
			Timestamp: timestamp,
			Data:      data,
			Cursor:    cursor,
		}
	case "notifications/events/heartbeat":
		cursor, err := requiredEventString(params, "cursor")
		if err != nil {
			return EventFrame{}, fmt.Errorf("heartbeat: %w", err)
		}
		frame.Kind = EventFrameHeartbeat
		frame.Heartbeat = &EventHeartbeat{Cursor: cursor}
	case "notifications/events/error", "notifications/events/terminated":
		rpcError, err := requiredEventError(params)
		if err != nil {
			return EventFrame{}, fmt.Errorf("%s: %w", envelope.Method, err)
		}
		if envelope.Method == "notifications/events/error" {
			frame.Kind = EventFrameError
		} else {
			frame.Kind = EventFrameTerminated
		}
		frame.Error = rpcError
	default:
		return EventFrame{}, fmt.Errorf("unknown notification method %q", envelope.Method)
	}
	return frame, nil
}

func parseEventFinalResult(raw json.RawMessage, envelope eventsEnvelope, requestID string) (EventFrame, error) {
	id, err := decodeJSONString(envelope.ID)
	if err != nil {
		return EventFrame{}, fmt.Errorf("id: %w", err)
	}
	if id != requestID {
		return EventFrame{}, fmt.Errorf("id = %q, want %q", id, requestID)
	}
	resultObject, err := decodeJSONObject(envelope.Result)
	if err != nil {
		return EventFrame{}, fmt.Errorf("result: %w", err)
	}
	subscriptionID, err := eventSubscriptionID(resultObject, requestID)
	if err != nil {
		return EventFrame{}, fmt.Errorf("result: %w", err)
	}
	resultType, err := requiredEventString(resultObject, "resultType")
	if err != nil {
		return EventFrame{}, fmt.Errorf("result: %w", err)
	}
	return EventFrame{
		Kind:           EventFrameResult,
		SubscriptionID: subscriptionID,
		Result:         &EventsFinalResult{ResultType: resultType},
		Raw:            raw,
	}, nil
}

func eventSubscriptionID(object map[string]json.RawMessage, requestID string) (string, error) {
	metaRaw, ok := object["_meta"]
	if !ok {
		return "", errors.New(`missing field "_meta"`)
	}
	meta, err := decodeJSONObject(metaRaw)
	if err != nil {
		return "", fmt.Errorf("_meta: %w", err)
	}
	rawID, ok := meta[eventsSubscriptionIDKey]
	if !ok {
		return "", fmt.Errorf("missing _meta field %q", eventsSubscriptionIDKey)
	}
	subscriptionID, err := decodeJSONString(rawID)
	if err != nil {
		return "", fmt.Errorf("subscription id: %w", err)
	}
	if subscriptionID != requestID {
		return "", fmt.Errorf("subscription id = %q, want %q", subscriptionID, requestID)
	}
	return subscriptionID, nil
}

func requiredEventRaw(object map[string]json.RawMessage, field string) (json.RawMessage, error) {
	raw, ok := object[field]
	if !ok {
		return nil, fmt.Errorf("missing field %q", field)
	}
	return raw, nil
}

func requiredEventString(object map[string]json.RawMessage, field string) (string, error) {
	raw, err := requiredEventRaw(object, field)
	if err != nil {
		return "", err
	}
	value, err := decodeJSONString(raw)
	if err != nil {
		return "", fmt.Errorf("field %q: %w", field, err)
	}
	return value, nil
}

func requiredEventBool(object map[string]json.RawMessage, field string) (bool, error) {
	raw, err := requiredEventRaw(object, field)
	if err != nil {
		return false, err
	}
	value, err := decodeJSONBool(raw)
	if err != nil {
		return false, fmt.Errorf("field %q: %w", field, err)
	}
	return value, nil
}

func requiredEventInt64(object map[string]json.RawMessage, field string) (int64, error) {
	raw, err := requiredEventRaw(object, field)
	if err != nil {
		return 0, err
	}
	value, err := decodeJSONInt64(raw)
	if err != nil {
		return 0, fmt.Errorf("field %q: %w", field, err)
	}
	return value, nil
}

func requiredEventObjectRaw(object map[string]json.RawMessage, field string) (json.RawMessage, error) {
	raw, err := requiredEventRaw(object, field)
	if err != nil {
		return nil, err
	}
	if _, err := decodeJSONObject(raw); err != nil {
		return nil, fmt.Errorf("field %q: %w", field, err)
	}
	return append(json.RawMessage(nil), raw...), nil
}

func requiredEventError(params map[string]json.RawMessage) (*JSONRPCError, error) {
	rawError, err := requiredEventRaw(params, "error")
	if err != nil {
		return nil, err
	}
	object, err := decodeJSONObject(rawError)
	if err != nil {
		return nil, fmt.Errorf("field %q: %w", "error", err)
	}
	code, err := requiredEventInt64(object, "code")
	if err != nil {
		return nil, fmt.Errorf("error: %w", err)
	}
	message, err := requiredEventString(object, "message")
	if err != nil {
		return nil, fmt.Errorf("error: %w", err)
	}
	rpcError := &JSONRPCError{Code: code, Message: message}
	if data, ok := object["data"]; ok {
		rpcError.Data = append(json.RawMessage(nil), data...)
	}
	return rpcError, nil
}

func decodeEventsEnvelope(body []byte) (eventsEnvelope, bool) {
	trimmed := bytes.TrimSpace(body)
	if len(trimmed) == 0 || trimmed[0] != '{' {
		return eventsEnvelope{}, false
	}
	var envelope eventsEnvelope
	if err := json.Unmarshal(trimmed, &envelope); err != nil {
		return eventsEnvelope{}, false
	}
	if envelope.JSONRPC != "2.0" {
		return eventsEnvelope{}, false
	}
	return envelope, true
}

func eventsHTTPStatusError(operation string, status int, body []byte) error {
	detail := strings.TrimSpace(string(body))
	if detail == "" {
		return fmt.Errorf("mcp: %s returned HTTP %d with an empty body", operation, status)
	}
	return fmt.Errorf("mcp: %s returned HTTP %d: %s", operation, status, detail)
}

func mediaTypeBase(value string) string {
	if parsed, _, err := mime.ParseMediaType(value); err == nil {
		return strings.ToLower(parsed)
	}
	return strings.ToLower(strings.TrimSpace(value))
}

func decodeJSONObject(raw json.RawMessage) (map[string]json.RawMessage, error) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || trimmed[0] != '{' {
		return nil, errors.New("want a JSON object")
	}
	var object map[string]json.RawMessage
	if err := json.Unmarshal(trimmed, &object); err != nil {
		return nil, err
	}
	return object, nil
}

func decodeJSONString(raw json.RawMessage) (string, error) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || trimmed[0] != '"' {
		return "", errors.New("want a JSON string")
	}
	var value string
	if err := json.Unmarshal(trimmed, &value); err != nil {
		return "", err
	}
	return value, nil
}

func decodeJSONBool(raw json.RawMessage) (bool, error) {
	trimmed := bytes.TrimSpace(raw)
	if !bytes.Equal(trimmed, []byte("true")) && !bytes.Equal(trimmed, []byte("false")) {
		return false, errors.New("want a JSON boolean")
	}
	var value bool
	if err := json.Unmarshal(trimmed, &value); err != nil {
		return false, err
	}
	return value, nil
}

func decodeJSONInt64(raw json.RawMessage) (int64, error) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || !(trimmed[0] == '-' || (trimmed[0] >= '0' && trimmed[0] <= '9')) {
		return 0, errors.New("want a JSON integer")
	}
	var value int64
	if err := json.Unmarshal(trimmed, &value); err != nil {
		return 0, err
	}
	return value, nil
}
