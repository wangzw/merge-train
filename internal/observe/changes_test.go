package observe

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	nethttp "net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gin-gonic/gin"

	speedhttp "github.com/vislake/speed/pkg/http"
	speedlog "github.com/vislake/speed/pkg/log"

	"github.com/wangzw/merge-train/internal/metrics"
	"github.com/wangzw/merge-train/internal/problem"
)

type changesTestTrain struct {
	status       trainStatus
	statusPerr   *problem.Error
	statusErr    error
	events       trainEvents
	eventsPerr   *problem.Error
	eventsErr    error
	statusCalls  int
	eventsCalls  int
	statusTarget string
	eventsTarget string
	eventsSince  int64
	eventsWait   int
	eventsLimit  int
	eventsCtx    context.Context
	eventsHook   func()
}

func (f *changesTestTrain) Status(_ context.Context, target string) (trainStatus, *problem.Error, error) {
	f.statusCalls++
	f.statusTarget = target
	if f.statusPerr != nil || f.statusErr != nil {
		return trainStatus{}, f.statusPerr, f.statusErr
	}
	return f.status, nil, nil
}

func (f *changesTestTrain) Events(ctx context.Context, target string, since int64, wait, limit int) (trainEvents, *problem.Error, error) {
	f.eventsCalls++
	f.eventsTarget = target
	f.eventsSince = since
	f.eventsWait = wait
	f.eventsLimit = limit
	f.eventsCtx = ctx
	if f.eventsHook != nil {
		f.eventsHook()
	}
	if f.eventsPerr != nil || f.eventsErr != nil {
		return trainEvents{}, f.eventsPerr, f.eventsErr
	}
	return f.events, nil, nil
}

func (f *changesTestTrain) Report(context.Context, string, *time.Time, int) (trainReport, *problem.Error, error) {
	return trainReport{}, nil, nil
}

func (f *changesTestTrain) Config(context.Context) (trainConfig, *problem.Error, error) {
	return trainConfig{}, nil, nil
}

type changesTestIncompatible struct {
	target    string
	eventType string
}

type changesTestCounters struct {
	requests     int
	delivered    []string
	incompatible []changesTestIncompatible
}

func (c *changesTestCounters) addRequest(string, int) { c.requests++ }

func (c *changesTestCounters) addDelivered(eventType string) {
	c.delivered = append(c.delivered, eventType)
}

func (c *changesTestCounters) addIncompatible(target, eventType string) {
	c.incompatible = append(c.incompatible, changesTestIncompatible{target: target, eventType: eventType})
}

func changesTestLogger(buf *bytes.Buffer) *slog.Logger {
	return slog.New(slog.NewJSONHandler(buf, &slog.HandlerOptions{Level: slog.LevelDebug}))
}

func changesTestDiscardLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

func changesTestEvent(t *testing.T, fields map[string]any) json.RawMessage {
	t.Helper()
	raw, err := json.Marshal(fields)
	if err != nil {
		t.Fatalf("json.Marshal(event): %v", err)
	}
	return raw
}

func changesTestEngine(service *changesService) *gin.Engine {
	gin.SetMode(gin.TestMode)
	engine := gin.New()
	engine.GET("/observe/trains/:target/changes", changesOperation.Handle(service.handleChanges))
	return engine
}

func changesTestRequest(t *testing.T, engine *gin.Engine, targetPath, rawQuery string, headers map[string]string, ctx context.Context) *httptest.ResponseRecorder {
	t.Helper()
	path := "/observe/trains/" + targetPath + "/changes"
	if rawQuery != "" {
		path += "?" + rawQuery
	}
	request := httptest.NewRequest(nethttp.MethodGet, path, nil)
	if ctx != nil {
		request = request.WithContext(ctx)
	}
	for name, value := range headers {
		request.Header.Set(name, value)
	}
	recorder := httptest.NewRecorder()
	engine.ServeHTTP(recorder, request)
	return recorder
}

func changesTestDecodePage(t *testing.T, recorder *httptest.ResponseRecorder) ChangePage {
	t.Helper()
	var page ChangePage
	decoder := json.NewDecoder(bytes.NewReader(recorder.Body.Bytes()))
	decoder.UseNumber()
	if err := decoder.Decode(&page); err != nil {
		t.Fatalf("decoding ChangePage %q: %v", recorder.Body.String(), err)
	}
	return page
}

func changesTestDecodeObject(t *testing.T, data []byte) map[string]any {
	t.Helper()
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.UseNumber()
	var object map[string]any
	if err := decoder.Decode(&object); err != nil {
		t.Fatalf("decoding JSON object %q: %v", string(data), err)
	}
	return object
}

func changesTestLogEntries(t *testing.T, buf *bytes.Buffer) []map[string]any {
	t.Helper()
	text := strings.TrimSpace(buf.String())
	if text == "" {
		return nil
	}
	var entries []map[string]any
	for _, line := range strings.Split(text, "\n") {
		var entry map[string]any
		if err := json.Unmarshal([]byte(line), &entry); err != nil {
			t.Fatalf("decoding log line %q: %v", line, err)
		}
		entries = append(entries, entry)
	}
	return entries
}

func changesTestLogsNamed(t *testing.T, buf *bytes.Buffer, message string) []map[string]any {
	t.Helper()
	var matched []map[string]any
	for _, entry := range changesTestLogEntries(t, buf) {
		if entry["msg"] == message {
			matched = append(matched, entry)
		}
	}
	return matched
}

func changesTestProblem(t *testing.T, err error) *problem.Error {
	t.Helper()
	if err == nil {
		t.Fatalf("handler returned nil error, want *problem.Error")
	}
	var perr *problem.Error
	if !errors.As(err, &perr) {
		t.Fatalf("handler returned %T (%v), want *problem.Error", err, err)
	}
	return perr
}

// TestChangesOmittedCursorReturnsEmptyPageWithoutLongPoll checks omitting cursor returns an empty page without long polling for any valid wait.
func TestChangesOmittedCursorReturnsEmptyPageWithoutLongPoll(t *testing.T) {
	cases := []struct {
		name      string
		rawQuery  string
		wantCalls int
	}{
		{name: "wait omitted", rawQuery: ""},
		{name: "wait zero", rawQuery: "wait=0"},
		{name: "wait positive", rawQuery: "wait=5"},
		{name: "wait maximum", rawQuery: "wait=30"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			train := &changesTestTrain{status: trainStatus{Target: "main", Cursor: 1842}}
			counters := &changesTestCounters{}
			service := newChangesService(train, changesTestDiscardLogger(), counters, 200)
			engine := changesTestEngine(service)

			recorder := changesTestRequest(t, engine, "main", tc.rawQuery, nil, nil)
			if recorder.Code != nethttp.StatusOK {
				t.Fatalf("status = %d, want 200; body=%s", recorder.Code, recorder.Body.String())
			}
			page := changesTestDecodePage(t, recorder)
			if page.Schema != observeChangesSchema {
				t.Errorf("schema = %q, want %q", page.Schema, observeChangesSchema)
			}
			if page.Cursor != 1842 || page.NextCursor != 1842 {
				t.Errorf("cursor/next_cursor = %d/%d, want 1842/1842", page.Cursor, page.NextCursor)
			}
			if page.HasMore {
				t.Errorf("has_more = true, want false")
			}
			if page.SupportedSchema != observeEventSchema {
				t.Errorf("supported_schema = %q, want %q", page.SupportedSchema, observeEventSchema)
			}
			if page.EventSchema != nil {
				t.Errorf("event_schema = %q, want nil", *page.EventSchema)
			}
			if page.UnsupportedEventID != nil {
				t.Errorf("unsupported_event_id = %d, want nil", *page.UnsupportedEventID)
			}
			if page.Events == nil || len(page.Events) != 0 {
				t.Errorf("events = %#v, want non-nil empty slice", page.Events)
			}
			raw := changesTestDecodeObject(t, recorder.Body.Bytes())
			if events, ok := raw["events"].([]any); !ok || len(events) != 0 {
				t.Errorf("raw events = %#v, want []", raw["events"])
			}
			for _, key := range []string{"event_schema", "unsupported_event_id"} {
				value, present := raw[key]
				if !present || value != nil {
					t.Errorf("%s = %#v (present=%v), want present null", key, value, present)
				}
			}

			if train.statusCalls != 1 {
				t.Errorf("status calls = %d, want 1", train.statusCalls)
			}
			if train.statusTarget != "main" {
				t.Errorf("status target = %q, want main", train.statusTarget)
			}
			if train.eventsCalls != 0 {
				t.Errorf("events calls = %d, want 0 for omitted cursor", train.eventsCalls)
			}
			if recorder.Header().Get(observeHeaderCursor) != "1842" {
				t.Errorf("X-Observe-Cursor = %q, want 1842", recorder.Header().Get(observeHeaderCursor))
			}
		})
	}
}

// TestChangesRejectsInvalidParameters checks invalid wait and cursor values return 400 problems with field and allowed extensions.
func TestChangesRejectsInvalidParameters(t *testing.T) {
	t.Run("omitted cursor invalid wait", func(t *testing.T) {
		for _, wait := range []string{"31", "-1", "abc", "1.5", "+"} {
			t.Run(wait, func(t *testing.T) {
				train := &changesTestTrain{status: trainStatus{Cursor: 100}}
				service := newChangesService(train, changesTestDiscardLogger(), nil, 200)
				reply, err := service.handleChanges(context.Background(), ChangesRequest{Target: "main", Wait: wait}, &speedhttp.Meta{})
				if reply != nil {
					t.Errorf("reply = %v, want nil", reply)
				}
				perr := changesTestProblem(t, err)
				if perr.Status != nethttp.StatusBadRequest || perr.Type != problem.ProblemTypePrefix+observeInvalidRequestType {
					t.Errorf("problem = %+v, want 400 invalid-request", perr)
				}
				if perr.Ext["field"] != "wait" || perr.Ext["allowed"] != "0 to 30" {
					t.Errorf("extensions = %v, want field=wait allowed=0 to 30", perr.Ext)
				}
				if train.statusCalls != 1 {
					t.Errorf("status calls = %d, want 1", train.statusCalls)
				}
				if train.eventsCalls != 0 {
					t.Errorf("events calls = %d, want 0", train.eventsCalls)
				}
			})
		}
	})

	t.Run("invalid cursor", func(t *testing.T) {
		for _, cursor := range []string{"abc", "-1", "1.5", "+"} {
			t.Run(cursor, func(t *testing.T) {
				train := &changesTestTrain{status: trainStatus{Cursor: 100}}
				service := newChangesService(train, changesTestDiscardLogger(), nil, 200)
				_, err := service.handleChanges(context.Background(), ChangesRequest{Target: "main", Cursor: cursor, Wait: "0"}, &speedhttp.Meta{})
				perr := changesTestProblem(t, err)
				if perr.Status != nethttp.StatusBadRequest || perr.Type != problem.ProblemTypePrefix+observeInvalidRequestType {
					t.Errorf("problem = %+v, want 400 invalid-request", perr)
				}
				if perr.Ext["field"] != "cursor" || perr.Ext["allowed"] != "non-negative integer" {
					t.Errorf("extensions = %v, want field=cursor allowed=non-negative integer", perr.Ext)
				}
				if train.statusCalls != 1 || train.eventsCalls != 0 {
					t.Errorf("calls status=%d events=%d, want 1/0", train.statusCalls, train.eventsCalls)
				}
			})
		}
	})

	t.Run("cursor greater than latest", func(t *testing.T) {
		for _, cursor := range []string{"101", "5000"} {
			t.Run(cursor, func(t *testing.T) {
				train := &changesTestTrain{status: trainStatus{Cursor: 100}}
				service := newChangesService(train, changesTestDiscardLogger(), nil, 200)
				_, err := service.handleChanges(context.Background(), ChangesRequest{Target: "main", Cursor: cursor}, &speedhttp.Meta{})
				perr := changesTestProblem(t, err)
				if perr.Status != nethttp.StatusBadRequest || perr.Type != problem.ProblemTypePrefix+observeInvalidRequestType {
					t.Errorf("problem = %+v, want 400 invalid-request", perr)
				}
				if perr.Ext["latest_cursor"] != int64(100) {
					t.Errorf("latest_cursor = %#v, want 100", perr.Ext["latest_cursor"])
				}
				if train.statusCalls != 1 || train.eventsCalls != 0 {
					t.Errorf("calls status=%d events=%d, want 1/0", train.statusCalls, train.eventsCalls)
				}
			})
		}
	})

	t.Run("cursor validated before wait", func(t *testing.T) {
		train := &changesTestTrain{status: trainStatus{Cursor: 100}}
		service := newChangesService(train, changesTestDiscardLogger(), nil, 200)
		_, err := service.handleChanges(context.Background(), ChangesRequest{Target: "main", Cursor: "abc", Wait: "99"}, &speedhttp.Meta{})
		perr := changesTestProblem(t, err)
		if perr.Ext["field"] != "cursor" {
			t.Errorf("field = %v, want cursor", perr.Ext["field"])
		}
	})

	t.Run("valid cursor invalid wait", func(t *testing.T) {
		train := &changesTestTrain{status: trainStatus{Cursor: 100}}
		service := newChangesService(train, changesTestDiscardLogger(), nil, 200)
		_, err := service.handleChanges(context.Background(), ChangesRequest{Target: "main", Cursor: "50", Wait: "99"}, &speedhttp.Meta{})
		perr := changesTestProblem(t, err)
		if perr.Ext["field"] != "wait" || perr.Ext["allowed"] != "0 to 30" {
			t.Errorf("extensions = %v, want field=wait allowed=0 to 30", perr.Ext)
		}
		if train.statusCalls != 1 || train.eventsCalls != 0 {
			t.Errorf("calls status=%d events=%d, want 1/0", train.statusCalls, train.eventsCalls)
		}
	})
}

// TestChangesDispatchesEventsWithQueryParameters checks changes dispatches train.events with since, wait and limit and target path encoding.
func TestChangesDispatchesEventsWithQueryParameters(t *testing.T) {
	t.Run("positive wait and target encoding", func(t *testing.T) {
		var paths, queries []string
		dispatcher := dispatcherFunc(func(from context.Context, _ string, w nethttp.ResponseWriter, r *nethttp.Request) error {
			paths = append(paths, r.URL.Path)
			queries = append(queries, r.URL.RawQuery)
			switch r.URL.Path {
			case "/api/v1/trains/integ~release-1/status":
				respondJSON(w, 200, `{"target":"integ/release-1","cursor":20}`)
			case "/api/v1/trains/integ~release-1/events":
				respondJSON(w, 200, `{
					"events":[
						{"id":11,"type":"segment_passed","at":"2026-12-14T09:42:10Z","segment_id":42,"schema_version":1,"branch":"train/integ/release-1/1"}
					],
					"next_cursor":11,
					"has_more":false
				}`)
			default:
				t.Errorf("unexpected dispatch path %q", r.URL.Path)
				w.WriteHeader(404)
			}
			return nil
		})
		client := newDispatcherClient(dispatcher, "api")
		outer := metrics.NewWaitMeter()
		ctx := metrics.WithWaitMeter(context.Background(), outer)
		clk := newFakeClock(time.Date(2026, 12, 14, 10, 0, 0, 0, time.UTC))
		advancing := dispatcherFunc(func(from context.Context, endpoint string, w nethttp.ResponseWriter, r *nethttp.Request) error {
			if strings.HasSuffix(r.URL.Path, "/events") {
				clk.Advance(7 * time.Second)
			}
			return dispatcher(from, endpoint, w, r)
		})
		client = newDispatcherClient(advancing, "api")
		service := newChangesService(client, changesTestDiscardLogger(), nil, 5, clk.Now)
		engine := changesTestEngine(service)

		recorder := changesTestRequest(t, engine, "integ~release-1", "cursor=10&wait=7", nil, ctx)
		if recorder.Code != nethttp.StatusOK {
			t.Fatalf("status = %d, want 200; body=%s", recorder.Code, recorder.Body.String())
		}
		page := changesTestDecodePage(t, recorder)
		if page.Cursor != 10 || page.NextCursor != 11 || page.HasMore {
			t.Errorf("page cursor/next/has_more = %d/%d/%v, want 10/11/false", page.Cursor, page.NextCursor, page.HasMore)
		}
		if len(page.Events) != 1 || page.Events[0].Cursor != 11 || page.Events[0].Target != "integ/release-1" {
			t.Errorf("events = %+v", page.Events)
		}
		if len(paths) != 2 || paths[0] != "/api/v1/trains/integ~release-1/status" || paths[1] != "/api/v1/trains/integ~release-1/events" {
			t.Errorf("dispatch paths = %v", paths)
		}
		if queries[0] != "" {
			t.Errorf("status query = %q, want empty", queries[0])
		}
		if queries[1] != "limit=5&since=10&wait=7" {
			t.Errorf("events query = %q, want limit=5&since=10&wait=7", queries[1])
		}
		if outer.Total() != 7*time.Second {
			t.Errorf("outer WaitMeter total = %v, want 7s", outer.Total())
		}
	})

	t.Run("zero wait does not accumulate", func(t *testing.T) {
		dispatcher := dispatcherFunc(func(_ context.Context, _ string, w nethttp.ResponseWriter, r *nethttp.Request) error {
			switch r.URL.Path {
			case "/api/v1/trains/main/status":
				respondJSON(w, 200, `{"target":"main","cursor":20}`)
			default:
				respondJSON(w, 200, `{"events":[],"next_cursor":10,"has_more":false}`)
			}
			return nil
		})
		client := newDispatcherClient(dispatcher, "api")
		outer := metrics.NewWaitMeter()
		ctx := metrics.WithWaitMeter(context.Background(), outer)
		service := newChangesService(client, changesTestDiscardLogger(), nil, 5)
		engine := changesTestEngine(service)

		recorder := changesTestRequest(t, engine, "main", "cursor=10&wait=0", nil, ctx)
		if recorder.Code != nethttp.StatusOK {
			t.Fatalf("status = %d, want 200; body=%s", recorder.Code, recorder.Body.String())
		}
		if outer.Total() != 0 {
			t.Errorf("outer WaitMeter total = %v, want 0 for wait=0", outer.Total())
		}
	})
}

// TestChangesPaginationAndHasMore checks page-size truncation, train has_more merging, cursor ordering and next_cursor rules.
func TestChangesPaginationAndHasMore(t *testing.T) {
	event := func(id int64) json.RawMessage {
		return changesTestEvent(t, map[string]any{
			"id":             id,
			"type":           "segment_passed",
			"at":             "2026-12-14T09:42:10Z",
			"segment_id":     id + 100,
			"schema_version": 1,
		})
	}
	cases := []struct {
		name        string
		pageSize    int
		events      []json.RawMessage
		trainMore   bool
		wantIDs     []int64
		wantNext    int64
		wantHasMore bool
		wantRaw     string
	}{
		{
			name:        "page size truncates and sets has_more",
			pageSize:    2,
			events:      []json.RawMessage{event(10), event(11), event(12)},
			wantIDs:     []int64{10, 11},
			wantNext:    11,
			wantHasMore: true,
		},
		{
			name:        "train byte budget has_more is merged",
			pageSize:    2,
			events:      []json.RawMessage{event(10)},
			trainMore:   true,
			wantIDs:     []int64{10},
			wantNext:    10,
			wantHasMore: true,
		},
		{
			name:        "exact page with no remaining events",
			pageSize:    2,
			events:      []json.RawMessage{event(10), event(11)},
			wantIDs:     []int64{10, 11},
			wantNext:    11,
			wantHasMore: false,
		},
		{
			name:        "no events keeps request cursor",
			pageSize:    2,
			events:      []json.RawMessage{},
			wantIDs:     nil,
			wantNext:    9,
			wantHasMore: false,
			wantRaw:     `"events":[]`,
		},
		{
			name:        "events sorted by cursor",
			pageSize:    2,
			events:      []json.RawMessage{event(12), event(10), event(11)},
			wantIDs:     []int64{10, 11},
			wantNext:    11,
			wantHasMore: true,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			train := &changesTestTrain{
				status: trainStatus{Cursor: 100},
				events: trainEvents{Events: tc.events, NextCursor: 999, HasMore: tc.trainMore},
			}
			counters := &changesTestCounters{}
			service := newChangesService(train, changesTestDiscardLogger(), counters, tc.pageSize)
			engine := changesTestEngine(service)

			recorder := changesTestRequest(t, engine, "main", "cursor=9&wait=0", nil, nil)
			if recorder.Code != nethttp.StatusOK {
				t.Fatalf("status = %d, want 200; body=%s", recorder.Code, recorder.Body.String())
			}
			if tc.wantRaw != "" && !strings.Contains(recorder.Body.String(), tc.wantRaw) {
				t.Errorf("body = %s, want substring %s", recorder.Body.String(), tc.wantRaw)
			}
			page := changesTestDecodePage(t, recorder)
			if page.Cursor != 9 {
				t.Errorf("cursor = %d, want 9", page.Cursor)
			}
			if page.NextCursor != Cursor(tc.wantNext) {
				t.Errorf("next_cursor = %d, want %d", page.NextCursor, tc.wantNext)
			}
			if page.HasMore != tc.wantHasMore {
				t.Errorf("has_more = %v, want %v", page.HasMore, tc.wantHasMore)
			}
			var gotIDs []int64
			for _, change := range page.Events {
				gotIDs = append(gotIDs, int64(change.Cursor))
			}
			if fmt.Sprint(gotIDs) != fmt.Sprint(tc.wantIDs) {
				t.Errorf("event ids = %v, want %v", gotIDs, tc.wantIDs)
			}
			if len(counters.delivered) != len(tc.wantIDs) {
				t.Errorf("delivered counter = %v, want %d calls", counters.delivered, len(tc.wantIDs))
			}
			if train.eventsLimit != tc.pageSize || train.eventsSince != 9 || train.eventsWait != 0 {
				t.Errorf("events args = since %d wait %d limit %d, want 9 0 %d",
					train.eventsSince, train.eventsWait, train.eventsLimit, tc.pageSize)
			}
		})
	}
}

// TestEventEnvelopeMapping checks event envelope fields, payload extraction, unknown fields and known flags.
func TestEventEnvelopeMapping(t *testing.T) {
	largeEvent := json.RawMessage(`{
		"id": 22,
		"type": "future_event_type",
		"at": "2026-12-14T09:45:00Z",
		"schema_version": 1,
		"big": 9007199254740993,
		"extra": {"flag": true, "items": [1, "two"]}
	}`)
	train := &changesTestTrain{
		status: trainStatus{Target: "integ/release-1", Cursor: 100},
		events: trainEvents{Events: []json.RawMessage{
			changesTestEvent(t, map[string]any{
				"id":             20,
				"type":           "segment_failed",
				"at":             "2026-12-14T09:42:10Z",
				"segment_id":     42,
				"target":         "ignored/original",
				"schema_version": 1,
				"branch":         "train/integ/release-1/1",
				"head":           "f3a9b0c1",
				"run_ids":        []int64{902, 903},
				"failure":        map[string]any{"checks": []any{map[string]any{"check": "unit"}}},
				"future_field":   map[string]any{"nested": []any{1, true}},
			}),
			changesTestEvent(t, map[string]any{
				"id":           21,
				"type":         "target_paused",
				"at":           "2026-12-14T09:43:00Z",
				"target":       "ignored/original",
				"since":        "2026-12-14T09:43:00Z",
				"reason":       "maintenance",
				"requested_by": "operator",
			}),
			largeEvent,
		}},
	}
	counters := &changesTestCounters{}
	service := newChangesService(train, changesTestDiscardLogger(), counters, 200)
	engine := changesTestEngine(service)

	recorder := changesTestRequest(t, engine, "integ~release-1", "cursor=19", nil, nil)
	if recorder.Code != nethttp.StatusOK {
		t.Fatalf("status = %d, want 200; body=%s", recorder.Code, recorder.Body.String())
	}
	page := changesTestDecodePage(t, recorder)
	if len(page.Events) != 3 {
		t.Fatalf("len(events) = %d, want 3", len(page.Events))
	}
	if page.NextCursor != 22 || page.HasMore {
		t.Errorf("next_cursor/has_more = %d/%v, want 22/false", page.NextCursor, page.HasMore)
	}

	first := page.Events[0]
	if first.Cursor != 20 || first.Schema != observeEventSchema || first.Type != "segment_failed" || !first.Known {
		t.Errorf("first envelope = %+v", first)
	}
	if first.Target != "integ/release-1" {
		t.Errorf("first target = %q, want path target integ/release-1", first.Target)
	}
	if first.SegmentID == nil || *first.SegmentID != 42 {
		t.Errorf("first segment_id = %v, want 42", first.SegmentID)
	}
	if want := time.Date(2026, 12, 14, 9, 42, 10, 0, time.UTC); !first.At.Equal(want) {
		t.Errorf("first at = %v, want %v", first.At, want)
	}

	second := page.Events[1]
	if second.Type != "target_paused" || !second.Known || second.SegmentID != nil || second.Target != "integ/release-1" {
		t.Errorf("second envelope = %+v", second)
	}
	if version, ok := second.Payload["schema_version"]; !ok || version != json.Number("1") {
		t.Errorf("second payload schema_version = %#v, want 1", version)
	}

	third := page.Events[2]
	if third.Type != "future_event_type" || third.Known {
		t.Errorf("unknown event envelope = %+v, want known=false", third)
	}

	raw := changesTestDecodeObject(t, recorder.Body.Bytes())
	rawEvents := raw["events"].([]any)
	firstRaw := rawEvents[0].(map[string]any)
	firstPayload := firstRaw["payload"].(map[string]any)
	for _, key := range []string{"id", "type", "at", "segment_id", "target"} {
		if _, present := firstPayload[key]; present {
			t.Errorf("payload unexpectedly carries locator field %q", key)
		}
	}
	if firstPayload["schema_version"] != json.Number("1") || firstPayload["branch"] != "train/integ/release-1/1" {
		t.Errorf("first payload = %#v", firstPayload)
	}
	future := firstPayload["future_field"].(map[string]any)
	nested := future["nested"].([]any)
	if fmt.Sprint(nested) != "[1 true]" {
		t.Errorf("future_field.nested = %#v, want [1 true]", nested)
	}
	if firstRaw["target"] != "integ/release-1" || firstRaw["segment_id"] != json.Number("42") {
		t.Errorf("first outer target/segment_id = %#v/%#v", firstRaw["target"], firstRaw["segment_id"])
	}

	secondRaw := rawEvents[1].(map[string]any)
	if value, present := secondRaw["segment_id"]; !present || value != nil {
		t.Errorf("second segment_id = %#v (present=%v), want null", value, present)
	}
	secondPayload := secondRaw["payload"].(map[string]any)
	if _, present := secondPayload["target"]; present {
		t.Error("second payload carries original target field")
	}
	if secondPayload["reason"] != "maintenance" || secondPayload["requested_by"] != "operator" {
		t.Errorf("second payload = %#v", secondPayload)
	}

	thirdRaw := rawEvents[2].(map[string]any)
	thirdPayload := thirdRaw["payload"].(map[string]any)
	if thirdPayload["big"] != json.Number("9007199254740993") {
		t.Errorf("large integer payload = %#v, want preserved 9007199254740993", thirdPayload["big"])
	}
	extra := thirdPayload["extra"].(map[string]any)
	if extra["flag"] != true || fmt.Sprint(extra["items"]) != "[1 two]" {
		t.Errorf("extra payload = %#v", extra)
	}
	if len(counters.delivered) != 3 || counters.delivered[0] != "segment_failed" ||
		counters.delivered[1] != "target_paused" || counters.delivered[2] != "future_event_type" {
		t.Errorf("delivered counter = %v", counters.delivered)
	}
}

// TestSchemaVersionUnsupportedEvents checks unsupported schema versions stop at the compatible boundary and set page fields and counters.
func TestSchemaVersionUnsupportedEvents(t *testing.T) {
	compatible := func(id int64, eventType string) json.RawMessage {
		return changesTestEvent(t, map[string]any{
			"id":             id,
			"type":           eventType,
			"at":             "2026-12-14T09:42:10Z",
			"segment_id":     42,
			"schema_version": 1,
			"branch":         "train/main/1",
		})
	}
	unsupported := func(id int64, eventType string, version any) json.RawMessage {
		return changesTestEvent(t, map[string]any{
			"id":             id,
			"type":           eventType,
			"at":             "2026-12-14T09:42:10Z",
			"segment_id":     43,
			"schema_version": version,
			"branch":         "train/main/2",
		})
	}

	t.Run("v2 first event", func(t *testing.T) {
		var logs bytes.Buffer
		train := &changesTestTrain{
			status: trainStatus{Cursor: 100},
			events: trainEvents{Events: []json.RawMessage{
				unsupported(30, "run_future", 2),
			}},
		}
		counters := &changesTestCounters{}
		service := newChangesService(train, changesTestLogger(&logs), counters, 200)
		engine := changesTestEngine(service)

		recorder := changesTestRequest(t, engine, "main", "cursor=29", nil, nil)
		if recorder.Code != nethttp.StatusOK {
			t.Fatalf("status = %d, want 200; body=%s", recorder.Code, recorder.Body.String())
		}
		page := changesTestDecodePage(t, recorder)
		if len(page.Events) != 0 || page.Events == nil {
			t.Errorf("events = %#v, want non-nil empty slice", page.Events)
		}
		if page.Cursor != 29 || page.NextCursor != 29 {
			t.Errorf("cursor/next_cursor = %d/%d, want 29/29", page.Cursor, page.NextCursor)
		}
		if !page.HasMore {
			t.Errorf("has_more = false, want true")
		}
		if page.UnsupportedEventID == nil || *page.UnsupportedEventID != 30 {
			t.Errorf("unsupported_event_id = %v, want 30", page.UnsupportedEventID)
		}
		if page.EventSchema == nil || *page.EventSchema != "merge-train.observe.event/v2" {
			t.Errorf("event_schema = %v, want merge-train.observe.event/v2", page.EventSchema)
		}
		if page.SupportedSchema != observeEventSchema {
			t.Errorf("supported_schema = %q, want %q", page.SupportedSchema, observeEventSchema)
		}
		if got := recorder.Header().Get(observeHeaderCursor); got != "29" {
			t.Errorf("X-Observe-Cursor = %q, want 29", got)
		}
		if len(counters.delivered) != 0 {
			t.Errorf("delivered counter = %v, want none", counters.delivered)
		}
		if len(counters.incompatible) != 1 || counters.incompatible[0] != (changesTestIncompatible{target: "main", eventType: "run_future"}) {
			t.Errorf("incompatible counter = %+v", counters.incompatible)
		}
		warnings := changesTestLogsNamed(t, &logs, "observe.schema_incompatible")
		if len(warnings) != 1 {
			t.Fatalf("warnings = %v, want 1", warnings)
		}
		warning := warnings[0]
		if warning["level"] != "WARN" {
			t.Errorf("warning level = %v, want WARN", warning["level"])
		}
		if warning["target"] != "main" || warning["event_type"] != "run_future" ||
			warning["event_schema"] != "merge-train.observe.event/v2" || warning["cursor"] != float64(29) {
			t.Errorf("warning fields = %v", warning)
		}
	})

	t.Run("v2 middle event delivers compatible prefix", func(t *testing.T) {
		var logs bytes.Buffer
		train := &changesTestTrain{
			status: trainStatus{Cursor: 100},
			events: trainEvents{Events: []json.RawMessage{
				compatible(31, "segment_passed"),
				unsupported(32, "run_future", 2),
				compatible(33, "segment_landed"),
			}},
		}
		counters := &changesTestCounters{}
		service := newChangesService(train, changesTestLogger(&logs), counters, 200)
		engine := changesTestEngine(service)

		recorder := changesTestRequest(t, engine, "main", "cursor=29", nil, nil)
		if recorder.Code != nethttp.StatusOK {
			t.Fatalf("status = %d, want 200; body=%s", recorder.Code, recorder.Body.String())
		}
		page := changesTestDecodePage(t, recorder)
		if len(page.Events) != 1 || page.Events[0].Cursor != 31 || page.Events[0].Type != "segment_passed" {
			t.Errorf("events = %+v, want only cursor 31", page.Events)
		}
		if page.Cursor != 29 || page.NextCursor != 31 {
			t.Errorf("cursor/next_cursor = %d/%d, want 29/31", page.Cursor, page.NextCursor)
		}
		if !page.HasMore || page.UnsupportedEventID == nil || *page.UnsupportedEventID != 32 {
			t.Errorf("has_more = %v, unsupported_event_id = %v, want true/32", page.HasMore, page.UnsupportedEventID)
		}
		if page.EventSchema == nil || *page.EventSchema != "merge-train.observe.event/v2" {
			t.Errorf("event_schema = %v, want v2", page.EventSchema)
		}
		if got := recorder.Header().Get(observeHeaderCursor); got != "31" {
			t.Errorf("X-Observe-Cursor = %q, want 31", got)
		}
		if fmt.Sprint(counters.delivered) != "[segment_passed]" {
			t.Errorf("delivered counter = %v, want [segment_passed]", counters.delivered)
		}
		if len(counters.incompatible) != 1 || counters.incompatible[0].eventType != "run_future" {
			t.Errorf("incompatible counter = %+v", counters.incompatible)
		}
		if warnings := changesTestLogsNamed(t, &logs, "observe.schema_incompatible"); len(warnings) != 1 {
			t.Fatalf("warnings = %v, want 1", warnings)
		}
	})

	invalidVersions := []struct {
		name    string
		version any
	}{
		{name: "zero", version: 0},
		{name: "negative", version: -1},
		{name: "fraction", version: 1.5},
		{name: "string", version: "2"},
		{name: "null", version: nil},
		{name: "bool", version: true},
	}
	for _, versionCase := range invalidVersions {
		t.Run("invalid version first/"+versionCase.name, func(t *testing.T) {
			var logs bytes.Buffer
			train := &changesTestTrain{
				status: trainStatus{Cursor: 100},
				events: trainEvents{Events: []json.RawMessage{
					unsupported(40, "bad_schema_event", versionCase.version),
				}},
			}
			counters := &changesTestCounters{}
			service := newChangesService(train, changesTestLogger(&logs), counters, 200)
			engine := changesTestEngine(service)

			recorder := changesTestRequest(t, engine, "main", "cursor=39", nil, nil)
			if recorder.Code != nethttp.StatusOK {
				t.Fatalf("status = %d, want 200; body=%s", recorder.Code, recorder.Body.String())
			}
			page := changesTestDecodePage(t, recorder)
			if len(page.Events) != 0 || page.NextCursor != 39 || page.Cursor != 39 || !page.HasMore {
				t.Errorf("page = %+v, want empty at cursor 39 with has_more", page)
			}
			if page.UnsupportedEventID == nil || *page.UnsupportedEventID != 40 {
				t.Errorf("unsupported_event_id = %v, want 40", page.UnsupportedEventID)
			}
			if page.EventSchema != nil {
				t.Errorf("event_schema = %q, want nil for unparseable version", *page.EventSchema)
			}
			if page.SupportedSchema != observeEventSchema {
				t.Errorf("supported_schema = %q", page.SupportedSchema)
			}
			if got := recorder.Header().Get(observeHeaderCursor); got != "39" {
				t.Errorf("X-Observe-Cursor = %q, want 39", got)
			}
			if len(counters.incompatible) != 1 || counters.incompatible[0].eventType != "bad_schema_event" {
				t.Errorf("incompatible counter = %+v", counters.incompatible)
			}
			warnings := changesTestLogsNamed(t, &logs, "observe.schema_incompatible")
			if len(warnings) != 1 || warnings[0]["event_schema"] != "" || warnings[0]["event_type"] != "bad_schema_event" {
				t.Errorf("warnings = %v", warnings)
			}
		})
	}

	t.Run("invalid version middle event delivers compatible prefix", func(t *testing.T) {
		var logs bytes.Buffer
		train := &changesTestTrain{
			status: trainStatus{Cursor: 100},
			events: trainEvents{Events: []json.RawMessage{
				compatible(50, "segment_passed"),
				unsupported(51, "bad_schema_event", 0),
				compatible(52, "segment_landed"),
			}},
		}
		counters := &changesTestCounters{}
		service := newChangesService(train, changesTestLogger(&logs), counters, 200)
		engine := changesTestEngine(service)

		recorder := changesTestRequest(t, engine, "main", "cursor=49", nil, nil)
		if recorder.Code != nethttp.StatusOK {
			t.Fatalf("status = %d, want 200; body=%s", recorder.Code, recorder.Body.String())
		}
		page := changesTestDecodePage(t, recorder)
		if len(page.Events) != 1 || page.Events[0].Cursor != 50 || page.NextCursor != 50 {
			t.Errorf("page events/next = %+v/%d, want cursor 50 and next 50", page.Events, page.NextCursor)
		}
		if !page.HasMore || page.UnsupportedEventID == nil || *page.UnsupportedEventID != 51 || page.EventSchema != nil {
			t.Errorf("page boundary = has_more %v unsupported %v schema %v", page.HasMore, page.UnsupportedEventID, page.EventSchema)
		}
		if fmt.Sprint(counters.delivered) != "[segment_passed]" {
			t.Errorf("delivered counter = %v", counters.delivered)
		}
		if len(counters.incompatible) != 1 || counters.incompatible[0].eventType != "bad_schema_event" {
			t.Errorf("incompatible counter = %+v", counters.incompatible)
		}
	})
}

// TestChangesProblemsPassthroughAndMapping checks train problem passthrough, 503 mapping, sanitized logs and canceled caller handling.
func TestChangesProblemsPassthroughAndMapping(t *testing.T) {
	t.Run("status problem 400 and 404 pass through without logging", func(t *testing.T) {
		for _, status := range []int{nethttp.StatusBadRequest, nethttp.StatusNotFound} {
			t.Run(fmt.Sprintf("%d", status), func(t *testing.T) {
				var logs bytes.Buffer
				want := &problem.Error{
					Status:  status,
					Type:    problem.ProblemTypePrefix + "target-check",
					Title:   nethttp.StatusText(status),
					Detail:  "from train",
					Ext:     problem.Extensions{"allowed_targets": []string{"main"}},
					Headers: map[string]string{"Retry-After": "3"},
				}
				train := &changesTestTrain{statusPerr: want}
				service := newChangesService(train, changesTestLogger(&logs), nil, 200)
				reply, err := service.handleChanges(context.Background(), ChangesRequest{Target: "main", Cursor: "10"}, &speedhttp.Meta{})
				if reply != nil {
					t.Errorf("reply = %v, want nil", reply)
				}
				perr := changesTestProblem(t, err)
				if perr != want {
					t.Errorf("problem = %p, want original pointer %p", perr, want)
				}
				if train.eventsCalls != 0 {
					t.Errorf("events calls = %d, want 0", train.eventsCalls)
				}
				if entries := changesTestLogsNamed(t, &logs, "observe.train_read_failed"); len(entries) != 0 {
					t.Errorf("logs = %v, want no train_read_failed for problem passthrough", entries)
				}
			})
		}
	})

	t.Run("events 410 cursor-expired passes through", func(t *testing.T) {
		var logs bytes.Buffer
		want := &problem.Error{
			Status:  nethttp.StatusGone,
			Type:    problem.ProblemTypePrefix + observeCursorExpiredType,
			Title:   nethttp.StatusText(nethttp.StatusGone),
			Detail:  "since is before retention",
			Ext:     problem.Extensions{"oldest_supported_cursor": int64(100), "latest_cursor": int64(1842)},
			Headers: map[string]string{"Retry-After": "5"},
		}
		train := &changesTestTrain{
			status:     trainStatus{Cursor: 1842},
			eventsPerr: want,
		}
		counters := &changesTestCounters{}
		service := newChangesService(train, changesTestLogger(&logs), counters, 200)
		reply, err := service.handleChanges(context.Background(), ChangesRequest{Target: "main", Cursor: "10", Wait: "5"}, &speedhttp.Meta{})
		if reply != nil {
			t.Errorf("reply = %v, want nil", reply)
		}
		perr := changesTestProblem(t, err)
		if perr != want {
			t.Errorf("problem = %p, want original pointer %p", perr, want)
		}
		if perr.Status != nethttp.StatusGone || perr.Type != problem.ProblemTypePrefix+observeCursorExpiredType {
			t.Errorf("problem = %+v", perr)
		}
		if perr.Ext["oldest_supported_cursor"] != int64(100) || perr.Ext["latest_cursor"] != int64(1842) {
			t.Errorf("extensions = %v", perr.Ext)
		}
		if perr.Headers["Retry-After"] != "5" {
			t.Errorf("headers = %v", perr.Headers)
		}
		if train.eventsCalls != 1 || train.eventsSince != 10 || train.eventsWait != 5 {
			t.Errorf("events args = calls %d since %d wait %d", train.eventsCalls, train.eventsSince, train.eventsWait)
		}
		if entries := changesTestLogsNamed(t, &logs, "observe.train_read_failed"); len(entries) != 0 {
			t.Errorf("logs = %v, want no train_read_failed", entries)
		}
		if len(counters.delivered) != 0 || len(counters.incompatible) != 0 {
			t.Errorf("counters changed: %+v", counters)
		}
	})

	t.Run("status dispatch failure maps to 503 and logs sanitized cause", func(t *testing.T) {
		var logs bytes.Buffer
		train := &changesTestTrain{statusErr: errors.New("dispatch failed for https://user:pass@example.test/path?token=secret")}
		counters := &changesTestCounters{}
		service := newChangesService(train, changesTestLogger(&logs), counters, 200)
		reply, err := service.handleChanges(context.Background(), ChangesRequest{Target: "main"}, &speedhttp.Meta{})
		if reply != nil {
			t.Errorf("reply = %v, want nil", reply)
		}
		perr := changesTestProblem(t, err)
		if perr.Status != nethttp.StatusServiceUnavailable || perr.Type != problem.ProblemTypePrefix+observeDependencyUnavailableType {
			t.Errorf("problem = %+v, want 503 dependency-unavailable", perr)
		}
		if perr.Headers[observeHeaderRetryAfter] == "" {
			t.Errorf("Retry-After missing from %v", perr.Headers)
		}
		if train.eventsCalls != 0 {
			t.Errorf("events calls = %d, want 0", train.eventsCalls)
		}
		entries := changesTestLogsNamed(t, &logs, "observe.train_read_failed")
		if len(entries) != 1 {
			t.Fatalf("logs = %v, want 1 train_read_failed", entries)
		}
		entry := entries[0]
		if entry["level"] != "ERROR" || entry["operation"] != "observe.changes" || entry["target"] != "main" {
			t.Errorf("log fields = %v", entry)
		}
		cause, _ := entry["cause"].(string)
		if cause == "" || strings.Contains(cause, "user:pass") || strings.Contains(cause, "secret") || strings.Contains(cause, "?") {
			t.Errorf("cause = %q, want sanitized cause", cause)
		}
		if len(counters.delivered) != 0 || len(counters.incompatible) != 0 {
			t.Errorf("counters changed: %+v", counters)
		}
	})

	t.Run("events dispatch failure maps to 503 and logs", func(t *testing.T) {
		var logs bytes.Buffer
		train := &changesTestTrain{
			status:    trainStatus{Cursor: 100},
			eventsErr: errors.New("train.events returned HTTP 502"),
		}
		counters := &changesTestCounters{}
		service := newChangesService(train, changesTestLogger(&logs), counters, 200)
		reply, err := service.handleChanges(context.Background(), ChangesRequest{Target: "integ/release-1", Cursor: "10", Wait: "3"}, &speedhttp.Meta{})
		if reply != nil {
			t.Errorf("reply = %v, want nil", reply)
		}
		perr := changesTestProblem(t, err)
		if perr.Status != nethttp.StatusServiceUnavailable || perr.Type != problem.ProblemTypePrefix+observeDependencyUnavailableType {
			t.Errorf("problem = %+v, want 503 dependency-unavailable", perr)
		}
		if train.statusCalls != 1 || train.eventsCalls != 1 {
			t.Errorf("calls status=%d events=%d, want 1/1", train.statusCalls, train.eventsCalls)
		}
		entries := changesTestLogsNamed(t, &logs, "observe.train_read_failed")
		if len(entries) != 1 {
			t.Fatalf("logs = %v, want 1 train_read_failed", entries)
		}
		if entries[0]["operation"] != "observe.changes" || entries[0]["target"] != "integ/release-1" ||
			entries[0]["cause"] != "train.events returned HTTP 502" {
			t.Errorf("log fields = %v", entries[0])
		}
		if len(counters.delivered) != 0 {
			t.Errorf("delivered counter = %v", counters.delivered)
		}
	})

	t.Run("missing train endpoint maps to 500 config-error", func(t *testing.T) {
		var logs bytes.Buffer
		train := &changesTestTrain{statusErr: fmt.Errorf("%w: endpoint \"api\"", errInvalidTrainEndpoint)}
		service := newChangesService(train, changesTestLogger(&logs), nil, 200)
		reply, err := service.handleChanges(context.Background(), ChangesRequest{Target: "main"}, &speedhttp.Meta{})
		if reply != nil {
			t.Errorf("reply = %v, want nil", reply)
		}
		perr := changesTestProblem(t, err)
		if perr.Status != nethttp.StatusInternalServerError || perr.Type != problem.ProblemTypePrefix+observeConfigErrorType {
			t.Errorf("problem = %+v, want 500 config-error", perr)
		}
		if len(perr.Headers) != 0 {
			t.Errorf("headers = %v, want none", perr.Headers)
		}
		if entries := changesTestLogsNamed(t, &logs, "observe.train_read_failed"); len(entries) != 1 {
			t.Errorf("logs = %v, want 1 train_read_failed", entries)
		}
	})

	t.Run("canceled context returns empty page without log", func(t *testing.T) {
		var logs bytes.Buffer
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		train := &changesTestTrain{statusErr: context.Canceled}
		service := newChangesService(train, changesTestLogger(&logs), nil, 200)
		engine := changesTestEngine(service)
		recorder := changesTestRequest(t, engine, "main", "cursor=7&wait=5", nil, ctx)
		if recorder.Code != nethttp.StatusOK {
			t.Fatalf("status = %d, want 200; body=%s", recorder.Code, recorder.Body.String())
		}
		page := changesTestDecodePage(t, recorder)
		if page.Cursor != 7 || page.NextCursor != 7 || len(page.Events) != 0 {
			t.Errorf("page = %+v, want empty page at cursor 7", page)
		}
		if entries := changesTestLogsNamed(t, &logs, "observe.train_read_failed"); len(entries) != 0 {
			t.Errorf("logs = %v, want none for canceled request", entries)
		}
	})

	t.Run("unsupported accept returns 406 before dispatch", func(t *testing.T) {
		train := &changesTestTrain{status: trainStatus{Cursor: 100}}
		service := newChangesService(train, changesTestDiscardLogger(), nil, 200)
		reply, err := service.handleChanges(context.Background(), ChangesRequest{
			Target: "main",
			Accept: observeAcceptMediaType + "; version=2",
		}, &speedhttp.Meta{})
		if reply != nil {
			t.Errorf("reply = %v, want nil", reply)
		}
		perr := changesTestProblem(t, err)
		if perr.Status != nethttp.StatusNotAcceptable || perr.Type != problem.ProblemTypePrefix+observeInvalidRequestType {
			t.Errorf("problem = %+v, want 406 invalid-request", perr)
		}
		supported, ok := perr.Ext["supported_schemas"].([]string)
		if !ok || len(supported) != 1 || supported[0] != observeSchema {
			t.Errorf("supported_schemas = %#v, want [%s]", perr.Ext["supported_schemas"], observeSchema)
		}
		if train.statusCalls != 0 || train.eventsCalls != 0 {
			t.Errorf("calls status=%d events=%d, want 0/0", train.statusCalls, train.eventsCalls)
		}
	})
}

// TestChangesSuccessHeadersAndEventCursor checks change page success headers and X-Observe-Cursor match next_cursor.
func TestChangesSuccessHeadersAndEventCursor(t *testing.T) {
	train := &changesTestTrain{
		status: trainStatus{Target: "main", Cursor: 1842},
		events: trainEvents{Events: []json.RawMessage{
			changesTestEvent(t, map[string]any{
				"id":             1843,
				"type":           "segment_failed",
				"at":             "2026-12-14T09:42:10Z",
				"segment_id":     42,
				"schema_version": 1,
			}),
		}},
	}
	service := newChangesService(train, changesTestDiscardLogger(), nil, 200)
	engine := changesTestEngine(service)

	recorder := changesTestRequest(t, engine, "main", "cursor=1842&wait=30", map[string]string{
		"Accept": observeAcceptMediaType + "; version=1",
	}, nil)
	if recorder.Code != nethttp.StatusOK {
		t.Fatalf("status = %d, want 200; body=%s", recorder.Code, recorder.Body.String())
	}
	wantHeaders := map[string]string{
		"Content-Type":            observeJSONMediaType,
		observeHeaderSchema:       observeSchema,
		observeHeaderCacheControl: observeCacheControlValue,
		observeHeaderCursor:       "1843",
	}
	for name, want := range wantHeaders {
		if got := recorder.Header().Get(name); got != want {
			t.Errorf("header %s = %q, want %q", name, got, want)
		}
	}
	page := changesTestDecodePage(t, recorder)
	if len(page.Events) != 1 || page.NextCursor != 1843 {
		t.Errorf("page = %+v", page)
	}
}

// TestChangesWaitMeterInheritedAndAccumulatedOnce checks events inherit the caller wait meter and accumulate the injected wait once.
func TestChangesWaitMeterInheritedAndAccumulatedOnce(t *testing.T) {
	t.Run("wait zero leaves meter untouched", func(t *testing.T) {
		outer := metrics.NewWaitMeter()
		ctx := metrics.WithWaitMeter(context.Background(), outer)
		train := &changesTestTrain{status: trainStatus{Cursor: 20}, events: trainEvents{}}
		service := newChangesService(train, changesTestDiscardLogger(), nil, 200)
		_, err := service.handleChanges(ctx, ChangesRequest{Target: "main", Cursor: "10", Wait: "0"}, &speedhttp.Meta{})
		if err != nil {
			t.Fatalf("handleChanges() error = %v", err)
		}
		if metrics.WaitMeterFrom(train.eventsCtx) != outer {
			t.Errorf("events context did not inherit the caller WaitMeter")
		}
		if outer.Total() != 0 {
			t.Errorf("outer total = %v, want 0", outer.Total())
		}
	})

	t.Run("positive wait accumulates elapsed wait", func(t *testing.T) {
		outer := metrics.NewWaitMeter()
		ctx := metrics.WithWaitMeter(context.Background(), outer)
		clk := newFakeClock(time.Date(2026, 12, 14, 10, 0, 0, 0, time.UTC))
		train := &changesTestTrain{
			status: trainStatus{Cursor: 20},
			events: trainEvents{},
			eventsHook: func() {
				clk.Advance(3 * time.Second)
			},
		}
		service := newChangesService(train, changesTestDiscardLogger(), nil, 200, clk.Now)
		_, err := service.handleChanges(ctx, ChangesRequest{Target: "main", Cursor: "10", Wait: "5"}, &speedhttp.Meta{})
		if err != nil {
			t.Fatalf("handleChanges() error = %v", err)
		}
		if metrics.WaitMeterFrom(train.eventsCtx) != outer {
			t.Errorf("events context did not inherit the caller WaitMeter")
		}
		if outer.Total() != 3*time.Second {
			t.Errorf("outer total = %v, want 3s", outer.Total())
		}
	})
}

// TestChangesCursorZeroAccepted checks cursor 0 is valid and requests events from position zero.
func TestChangesCursorZeroAccepted(t *testing.T) {
	train := &changesTestTrain{
		status: trainStatus{Target: "main", Cursor: 10},
		events: trainEvents{Events: []json.RawMessage{
			changesTestEvent(t, map[string]any{
				"id":             1,
				"type":           "segment_passed",
				"at":             "2026-12-14T09:42:10Z",
				"segment_id":     42,
				"schema_version": 1,
			}),
		}},
	}
	service := newChangesService(train, changesTestDiscardLogger(), nil, 200)
	engine := changesTestEngine(service)
	recorder := changesTestRequest(t, engine, "main", "cursor=0&wait=0", nil, nil)
	if recorder.Code != nethttp.StatusOK {
		t.Fatalf("status = %d, want 200; body=%s", recorder.Code, recorder.Body.String())
	}
	page := changesTestDecodePage(t, recorder)
	if page.Cursor != 0 || page.NextCursor != 1 || len(page.Events) != 1 {
		t.Errorf("page = %+v, want cursor 0, next 1 and one event", page)
	}
	if train.eventsCalls != 1 || train.eventsSince != 0 || train.eventsWait != 0 {
		t.Errorf("events args = calls %d since %d wait %d, want 1 0 0", train.eventsCalls, train.eventsSince, train.eventsWait)
	}
}

// TestChangesMalformedEventDecodeErrors checks malformed event payloads map to
// dependency unavailable with a sanitized log instead of a 500.
func TestChangesMalformedEventDecodeErrors(t *testing.T) {
	cases := []struct {
		name string
		raw  json.RawMessage
	}{
		{name: "not json", raw: json.RawMessage(`{`)},
		{name: "missing id", raw: json.RawMessage(`{"type":"segment_passed","at":"2026-12-14T09:42:10Z"}`)},
		{name: "non integer id", raw: json.RawMessage(`{"id":"ten","type":"segment_passed"}`)},
		{name: "non string type", raw: json.RawMessage(`{"id":10,"type":5}`)},
		{name: "bad at", raw: json.RawMessage(`{"id":10,"type":"segment_passed","at":"not-a-time"}`)},
		{name: "non integer segment id", raw: json.RawMessage(`{"id":10,"type":"segment_passed","segment_id":"forty"}`)},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var logs bytes.Buffer
			train := &changesTestTrain{
				status: trainStatus{Target: "main", Cursor: 100},
				events: trainEvents{Events: []json.RawMessage{tc.raw}},
			}
			counters := &changesTestCounters{}
			service := newChangesService(train, changesTestLogger(&logs), counters, 200)
			engine := changesTestEngine(service)
			recorder := changesTestRequest(t, engine, "main", "cursor=9", nil, nil)
			if recorder.Code != nethttp.StatusServiceUnavailable {
				t.Fatalf("status = %d, want 503; body=%s", recorder.Code, recorder.Body.String())
			}
			body := changesTestDecodeObject(t, recorder.Body.Bytes())
			if body["type"] != problem.ProblemTypePrefix+observeDependencyUnavailableType {
				t.Errorf("problem type = %v, want dependency-unavailable", body["type"])
			}
			if body["detail"] == nil || body["detail"] == "" {
				t.Errorf("problem detail = %v, want non-empty", body["detail"])
			}
			entries := changesTestLogsNamed(t, &logs, "observe.train_read_failed")
			if len(entries) != 1 {
				t.Fatalf("logs = %v, want one train_read_failed", entries)
			}
			if entries[0]["operation"] != "observe.changes" || entries[0]["target"] != "main" {
				t.Errorf("log fields = %v", entries[0])
			}
			if cause, _ := entries[0]["cause"].(string); !strings.Contains(cause, "decode event") {
				t.Errorf("cause = %q, want decode event context", cause)
			}
			if len(counters.delivered) != 0 || len(counters.incompatible) != 0 {
				t.Errorf("counters changed: %+v", counters)
			}
		})
	}
}

// TestChangesWaitMeterMatchesInjectedClock checks middleware operation and events
// wait attribution use the injected clock and record the exact wait.
func TestChangesWaitMeterMatchesInjectedClock(t *testing.T) {
	clk := newFakeClock(time.Date(2026, 12, 14, 10, 0, 0, 0, time.UTC))
	recorder := &fakeHistogramRecorder{}
	train := &changesTestTrain{
		status: trainStatus{Cursor: 20},
		events: trainEvents{},
		eventsHook: func() {
			clk.Advance(3 * time.Second)
		},
	}
	service := newChangesService(train, changesTestDiscardLogger(), nil, 200, clk.Now)
	engine := newMiddlewareEngine(t, middlewareOptions{
		Operations: map[routeKey]string{
			{"GET", "/api/v1/observe/trains/:target/changes"}: "observe.changes",
		},
		Recorder: recorder,
		Clock:    clk,
	}, func(engine *gin.Engine) {
		engine.GET("/api/v1/observe/trains/:target/changes", changesOperation.Handle(service.handleChanges))
	})
	response := performRequest(engine, nethttp.MethodGet, "/api/v1/observe/trains/main/changes?cursor=10&wait=5", nil)
	if response.Code != nethttp.StatusOK {
		t.Fatalf("status = %d, want 200; body=%s", response.Code, response.Body.String())
	}
	samples := recorder.snapshot()
	if len(samples) != 2 {
		t.Fatalf("samples = %+v, want operation duration and events wait", samples)
	}
	requireSample(t, samples, 0, "merge_train_operation_duration_seconds",
		metrics.Labels{"operation": "observe.changes", "status": "200"}, 0)
	requireSample(t, samples, 1, "merge_train_events_wait_seconds",
		metrics.Labels{"operation": "observe.changes"}, 3)
}

// TestChangesCallerCancellationNoErrorStatusMetric checks a canceled caller
// gets no 500 problem, no error log and no 5xx status metric.
func TestChangesCallerCancellationNoErrorStatusMetric(t *testing.T) {
	clk := newFakeClock(time.Date(2026, 12, 14, 10, 0, 0, 0, time.UTC))
	recorder := &fakeHistogramRecorder{}
	var logs bytes.Buffer
	train := &changesTestTrain{statusErr: context.Canceled}
	service := newChangesService(train, changesTestLogger(&logs), nil, 200, clk.Now)
	engine := newMiddlewareEngine(t, middlewareOptions{
		Operations: map[routeKey]string{
			{"GET", "/api/v1/observe/trains/:target/changes"}: "observe.changes",
		},
		Recorder: recorder,
		Clock:    clk,
	}, func(engine *gin.Engine) {
		engine.GET("/api/v1/observe/trains/:target/changes", changesOperation.Handle(service.handleChanges))
	})
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	request := httptest.NewRequest(nethttp.MethodGet, "/api/v1/observe/trains/main/changes?cursor=7&wait=5", nil).WithContext(ctx)
	response := httptest.NewRecorder()
	engine.ServeHTTP(response, request)
	if response.Code != nethttp.StatusOK {
		t.Fatalf("status = %d, want 200; body=%s", response.Code, response.Body.String())
	}
	if entries := changesTestLogsNamed(t, &logs, "observe.train_read_failed"); len(entries) != 0 {
		t.Errorf("logs = %v, want no error log", entries)
	}
	for _, sample := range recorder.snapshot() {
		if sample.name == "merge_train_operation_duration_seconds" && sample.labels["status"] != "200" {
			t.Errorf("operation status metric = %v, want non-error status", sample.labels["status"])
		}
	}
}

// TestChangesRequestLogsCarryContextTraceAttrs checks changes request logs derive
// from the module logger with one module=observe and preserved trace attributes.
func TestChangesRequestLogsCarryContextTraceAttrs(t *testing.T) {
	t.Run("train_read_failed", func(t *testing.T) {
		const traceHex = "1112131415161718191a1b1c1d1e1f20"
		const spanHex = "1112131415161718"
		var buffer bytes.Buffer
		base := slog.New(slog.NewJSONHandler(&buffer, &slog.HandlerOptions{Level: slog.LevelDebug}))
		moduleLogger := base.With(speedlog.ModuleAttrKey, ModuleName)
		ctx := observeTestTraceContext(t, traceHex, spanHex)
		ctx = observeTestHTTPRequestContext(base, ctx)
		train := &changesTestTrain{statusErr: errors.New("status dispatch down")}
		service := newChangesService(train, moduleLogger, nil, 200)
		_, err := service.handleChanges(ctx, ChangesRequest{Target: "main"}, &speedhttp.Meta{})
		if err == nil {
			t.Fatal("handleChanges() error = nil, want 503 problem")
		}
		record := observeTestRequireSingleModuleRecord(t, &buffer, traceHex, spanHex)
		if record["msg"] != "observe.train_read_failed" || record["operation"] != "observe.changes" ||
			record["target"] != "main" || record["cause"] != "status dispatch down" {
			t.Errorf("log fields = %v", record)
		}
	})

	t.Run("schema_incompatible", func(t *testing.T) {
		const traceHex = "2122232425262728292a2b2c2d2e2f30"
		const spanHex = "2122232425262728"
		var buffer bytes.Buffer
		base := slog.New(slog.NewJSONHandler(&buffer, &slog.HandlerOptions{Level: slog.LevelDebug}))
		moduleLogger := base.With(speedlog.ModuleAttrKey, ModuleName)
		ctx := observeTestTraceContext(t, traceHex, spanHex)
		ctx = observeTestHTTPRequestContext(base, ctx)
		train := &changesTestTrain{
			status: trainStatus{Cursor: 100},
			events: trainEvents{Events: []json.RawMessage{
				changesTestEvent(t, map[string]any{
					"id":             30,
					"type":           "run_future",
					"at":             "2026-12-14T09:42:10Z",
					"schema_version": 2,
				}),
			}},
		}
		service := newChangesService(train, moduleLogger, nil, 200)
		_, err := service.handleChanges(ctx, ChangesRequest{Target: "main", Cursor: "29"}, &speedhttp.Meta{})
		if err != nil {
			t.Fatalf("handleChanges() error = %v, want nil", err)
		}
		record := observeTestRequireSingleModuleRecord(t, &buffer, traceHex, spanHex)
		if record["msg"] != "observe.schema_incompatible" || record["target"] != "main" ||
			record["event_type"] != "run_future" || record["event_schema"] != "merge-train.observe.event/v2" ||
			record["cursor"] != float64(29) {
			t.Errorf("log fields = %v", record)
		}
	})
}

// TestChangesRealClientProblemStatusHandling checks 400/404 change problems pass
// through unlogged while 500/502/503/504 map to 503 and log the endpoint.
func TestChangesRealClientProblemStatusHandling(t *testing.T) {
	for _, viaEvents := range []bool{false, true} {
		operation := "status"
		if viaEvents {
			operation = "events"
		}
		for _, status := range []int{nethttp.StatusBadRequest, nethttp.StatusNotFound, nethttp.StatusInternalServerError, nethttp.StatusBadGateway, nethttp.StatusServiceUnavailable, nethttp.StatusGatewayTimeout} {
			t.Run(fmt.Sprintf("%s/%d", operation, status), func(t *testing.T) {
				problemType := problem.ProblemTypePrefix + "invalid-request"
				if status == nethttp.StatusNotFound {
					problemType = problem.ProblemTypePrefix + "not-found"
				} else if status >= 500 {
					problemType = problem.ProblemTypePrefix + "github-error"
				}
				dispatcher := dispatcherFunc(func(_ context.Context, _ string, w nethttp.ResponseWriter, r *nethttp.Request) error {
					eventsCall := strings.HasSuffix(r.URL.Path, "/events")
					if eventsCall != viaEvents {
						w.WriteHeader(nethttp.StatusOK)
						if eventsCall {
							_, _ = io.WriteString(w, `{"events":[],"next_cursor":100,"has_more":false}`)
						} else {
							_, _ = io.WriteString(w, `{"target":"main","cursor":100}`)
						}
						return nil
					}
					w.Header().Set("Content-Type", "application/problem+json")
					w.WriteHeader(status)
					_, _ = fmt.Fprintf(w, `{"type":%q,"title":%q,"status":%d,"detail":"train answered %d"}`,
						problemType, nethttp.StatusText(status), status, status)
					return nil
				})
				var logs bytes.Buffer
				service := newChangesService(newDispatcherClient(dispatcher, "api"), changesTestLogger(&logs).With(speedlog.ModuleAttrKey, ModuleName), nil, 200)
				engine := changesTestEngine(service)
				recorder := changesTestRequest(t, engine, "main", "cursor=10&wait=0", nil, nil)
				if status < 500 {
					if recorder.Code != status {
						t.Fatalf("status = %d, want %d; body=%s", recorder.Code, status, recorder.Body.String())
					}
					body := changesTestDecodeObject(t, recorder.Body.Bytes())
					if body["type"] != problemType || body["detail"] != fmt.Sprintf("train answered %d", status) {
						t.Errorf("body = %v, want passthrough problem", body)
					}
					if logs.Len() != 0 {
						t.Errorf("logs = %q, want none for 4xx passthrough", logs.String())
					}
					return
				}
				if recorder.Code != nethttp.StatusServiceUnavailable {
					t.Fatalf("status = %d, want 503; body=%s", recorder.Code, recorder.Body.String())
				}
				record := observeTestRequireSingleModuleRecord(t, &logs, "", "")
				if record["msg"] != "observe.train_read_failed" || record["operation"] != "observe.changes" || record["target"] != "main" {
					t.Errorf("log = %v, want train_read_failed for main", record)
				}
				cause := fmt.Sprint(record["cause"])
				if !strings.Contains(cause, `endpoint "api"`) || !strings.Contains(cause, fmt.Sprintf("HTTP %d", status)) {
					t.Errorf("cause = %q, want endpoint and HTTP %d", cause, status)
				}
			})
		}
	}
}

// TestChangesHTTPProblemPassthroughExtensions checks HTTP problem statuses and
// extension fields pass through the real operation declaration unchanged.
func TestChangesHTTPProblemPassthroughExtensions(t *testing.T) {
	cases := []struct {
		name       string
		status     int
		problem    *problem.Error
		viaEvents  bool
		wantType   string
		wantDetail string
		wantExt    map[string]any
	}{
		{
			name:   "status 400",
			status: nethttp.StatusBadRequest,
			problem: &problem.Error{
				Status: nethttp.StatusBadRequest,
				Type:   problem.ProblemTypePrefix + "invalid-request",
				Title:  nethttp.StatusText(nethttp.StatusBadRequest),
				Detail: "target is not allowed",
				Ext:    problem.Extensions{"target": "bad", "allowed_targets": []string{"main"}},
			},
			wantType:   problem.ProblemTypePrefix + "invalid-request",
			wantDetail: "target is not allowed",
			wantExt:    map[string]any{"target": "bad"},
		},
		{
			name:   "status 404",
			status: nethttp.StatusNotFound,
			problem: &problem.Error{
				Status: nethttp.StatusNotFound,
				Type:   problem.ProblemTypePrefix + "not-found",
				Title:  nethttp.StatusText(nethttp.StatusNotFound),
				Detail: "target missing",
			},
			wantType:   problem.ProblemTypePrefix + "not-found",
			wantDetail: "target missing",
		},
		{
			name:   "status 409 conflict max_targets",
			status: nethttp.StatusConflict,
			problem: &problem.Error{
				Status: nethttp.StatusConflict,
				Type:   problem.ProblemTypePrefix + "conflict",
				Title:  nethttp.StatusText(nethttp.StatusConflict),
				Detail: "maximum targets reached",
				Ext:    problem.Extensions{"max_targets": 64},
			},
			wantType:   problem.ProblemTypePrefix + "conflict",
			wantDetail: "maximum targets reached",
			wantExt:    map[string]any{"max_targets": float64(64)},
		},
		{
			name:   "events 410 cursor expired",
			status: nethttp.StatusGone,
			problem: &problem.Error{
				Status: nethttp.StatusGone,
				Type:   problem.ProblemTypePrefix + observeCursorExpiredType,
				Title:  nethttp.StatusText(nethttp.StatusGone),
				Detail: "cursor expired",
				Ext:    problem.Extensions{"oldest_supported_cursor": 100, "latest_cursor": 1842},
			},
			viaEvents:  true,
			wantType:   problem.ProblemTypePrefix + observeCursorExpiredType,
			wantDetail: "cursor expired",
			wantExt:    map[string]any{"oldest_supported_cursor": float64(100), "latest_cursor": float64(1842)},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			train := &changesTestTrain{
				status: trainStatus{Cursor: 100},
			}
			if tc.viaEvents {
				train.eventsPerr = tc.problem
			} else {
				train.statusPerr = tc.problem
			}
			service := newChangesService(train, changesTestDiscardLogger(), nil, 200)
			engine := changesTestEngine(service)
			recorder := changesTestRequest(t, engine, "main", "cursor=10&wait=0", nil, nil)
			if recorder.Code != tc.status {
				t.Fatalf("status = %d, want %d; body=%s", recorder.Code, tc.status, recorder.Body.String())
			}
			body := changesTestDecodeObject(t, recorder.Body.Bytes())
			if body["type"] != tc.wantType || body["detail"] != tc.wantDetail {
				t.Errorf("problem = %v, want type %q detail %q", body, tc.wantType, tc.wantDetail)
			}
			_, err := service.handleChanges(context.Background(), ChangesRequest{Target: "main", Cursor: "10", Wait: "0"}, &speedhttp.Meta{})
			perr := changesTestProblem(t, err)
			if perr.Status != tc.status || perr.Type != tc.wantType || perr.Detail != tc.wantDetail {
				t.Errorf("handler problem = %+v, want status %d type %q detail %q", perr, tc.status, tc.wantType, tc.wantDetail)
			}
			responderBody := changesTestRenderedProblemBody(t, perr)
			for key, want := range tc.wantExt {
				if got := responderBody[key]; got != want {
					t.Errorf("extension %q = %#v, want %#v", key, got, want)
				}
			}
			if allowed, wanted := responderBody["allowed_targets"].([]any); tc.name == "status 400" {
				if !wanted || len(allowed) != 1 || allowed[0] != "main" {
					t.Errorf("allowed_targets = %#v, want [main]", responderBody["allowed_targets"])
				}
			}
		})
	}

	t.Run("invalid wait extension over HTTP", func(t *testing.T) {
		train := &changesTestTrain{status: trainStatus{Cursor: 100}}
		service := newChangesService(train, changesTestDiscardLogger(), nil, 200)
		engine := changesTestEngine(service)
		recorder := changesTestRequest(t, engine, "main", "cursor=10&wait=99", nil, nil)
		if recorder.Code != nethttp.StatusBadRequest {
			t.Fatalf("status = %d, want 400; body=%s", recorder.Code, recorder.Body.String())
		}
		_, err := service.handleChanges(context.Background(), ChangesRequest{Target: "main", Cursor: "10", Wait: "99"}, &speedhttp.Meta{})
		perr := changesTestProblem(t, err)
		body := changesTestRenderedProblemBody(t, perr)
		if body["field"] != "wait" || body["allowed"] != "0 to 30" ||
			body["type"] != problem.ProblemTypePrefix+observeInvalidRequestType {
			t.Errorf("problem body = %v, want field/allowed extensions", body)
		}
	})
}

func changesTestRenderedProblemBody(t *testing.T, perr *problem.Error) map[string]any {
	t.Helper()
	recorder := httptest.NewRecorder()
	problem.Responder{}.RespondError(recorder, httptest.NewRequest(nethttp.MethodGet, "/api/v1/observe/trains/main/changes", nil), perr.Problem())
	if recorder.Code != perr.Status {
		t.Errorf("rendered status = %d, want %d", recorder.Code, perr.Status)
	}
	var body map[string]any
	if err := json.Unmarshal(recorder.Body.Bytes(), &body); err != nil {
		t.Fatalf("decode rendered problem: %v", err)
	}
	return body
}
