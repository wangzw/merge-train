package train

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"gorm.io/gorm"

	"github.com/wangzw/merge-train/internal/metrics"
	"github.com/wangzw/merge-train/internal/problem"
)

type eventsTestEnv struct {
	*actorTestEnv
	actor *targetActor
}

type eventsResult struct {
	resp EventsResponse
	err  error
}

func newEventsTestEnv(t *testing.T, configure func(*Config, *fakeGitHub)) *eventsTestEnv {
	t.Helper()
	env := newActorTestEnv(t, func(cfg *Config, gh *fakeGitHub) {
		gh.setBranch("main", "head-main")
		if configure != nil {
			configure(cfg, gh)
		}
	})
	actor, perr := env.svc.actorFor(context.Background(), "main", targetAutoRegister)
	if perr != nil {
		t.Fatalf("registering main target: %v", perr)
	}
	return &eventsTestEnv{actorTestEnv: env, actor: actor}
}

func eventsDraft(at time.Time, reason string) EventDraft {
	return EventDraft{
		Type: "target_paused",
		At:   at,
		Payload: TargetPausedPayload{
			Target:        "main",
			SchemaVersion: 1,
			Since:         at,
			Reason:        reason,
			RequestedBy:   "tester",
		},
	}
}

func eventsSeed(t *testing.T, env *eventsTestEnv, count int) []Event {
	t.Helper()
	drafts := make([]EventDraft, count)
	for i := range drafts {
		at := env.now.Add(time.Duration(i) * time.Second)
		drafts[i] = eventsDraft(at, fmt.Sprintf("pause-%d", i+1))
	}
	events, _ := storeTestAppend(t, env.db, env.svc.store, env.repo, "main", drafts...)
	return events
}

func eventsCommit(t *testing.T, env *eventsTestEnv, drafts ...EventDraft) []Event {
	t.Helper()
	result, err := env.actor.commit(context.Background(), func(_ *gorm.DB, b *eventBatch) error {
		for _, draft := range drafts {
			b.Add(draft)
		}
		return nil
	})
	if err != nil {
		t.Fatalf("committing events: %v", err)
	}
	return result.Events
}

func waitEventsResult(t *testing.T, ch <-chan eventsResult) eventsResult {
	t.Helper()
	select {
	case result := <-ch:
		return result
	case <-time.After(testHangTimeout):
		t.Fatal("timed out waiting for Events result")
		return eventsResult{}
	}
}

func eventsIDs(events []Event) []int64 {
	ids := make([]int64, len(events))
	for i, event := range events {
		ids[i] = event.ID
	}
	return ids
}

func newEventsCaptureTestEnv(t *testing.T, configure func(*Config, *fakeGitHub)) (*eventsTestEnv, *captureLogHandler) {
	t.Helper()
	env := newEventsTestEnv(t, configure)
	capture := &captureLogHandler{}
	env.svc.logger = slog.New(capture)
	env.db.Config.Logger = &trainEventStatementLogger{handler: capture}
	return env, capture
}

type eventsWaitDeadlineContext struct {
	context.Context
	done chan struct{}
	err  error
}

func newEventsWaitDeadlineContext(parent context.Context) *eventsWaitDeadlineContext {
	return &eventsWaitDeadlineContext{Context: parent, done: make(chan struct{})}
}

func (c *eventsWaitDeadlineContext) Done() <-chan struct{} { return c.done }

func (c *eventsWaitDeadlineContext) Err() error {
	select {
	case <-c.done:
		return c.err
	default:
		return nil
	}
}

func (c *eventsWaitDeadlineContext) expire(err error) {
	c.err = err
	close(c.done)
}

// TestEventsEmptyPageAndOmittedSince checks that an empty page keeps the requested cursor and omitted since starts at the latest cursor.
func TestEventsEmptyPageAndOmittedSince(t *testing.T) {
	env := newEventsTestEnv(t, nil)
	seeded := eventsSeed(t, env, 3)
	latest := seeded[len(seeded)-1].ID

	resp, err := env.svc.Events(context.Background(), EventsRequest{
		Target: "main",
		Since:  strconv.FormatInt(latest, 10),
	})
	if err != nil {
		t.Fatalf("Events at latest cursor: %v", err)
	}
	if resp.Events == nil || len(resp.Events) != 0 {
		t.Errorf("events = %#v, want non-nil empty slice", resp.Events)
	}
	if resp.NextCursor != latest || resp.HasMore {
		t.Errorf("next_cursor=%d has_more=%v, want %d false", resp.NextCursor, resp.HasMore, latest)
	}
	raw, err := json.Marshal(resp)
	if err != nil {
		t.Fatalf("encoding response: %v", err)
	}
	if !strings.Contains(string(raw), `"events":[]`) {
		t.Errorf("response JSON = %s, want empty events array", raw)
	}

	resp, err = env.svc.Events(context.Background(), EventsRequest{Target: "main"})
	if err != nil {
		t.Fatalf("Events with omitted since: %v", err)
	}
	if len(resp.Events) != 0 || resp.NextCursor != latest || resp.HasMore {
		t.Errorf("omitted since = %+v, want empty at latest %d", resp, latest)
	}

	resp, err = env.svc.Events(context.Background(), EventsRequest{Target: "main", Since: "0"})
	if err != nil {
		t.Fatalf("Events from zero: %v", err)
	}
	if got, want := eventsIDs(resp.Events), eventsIDs(seeded); !slices.Equal(got, want) {
		t.Errorf("events ids = %v, want %v", got, want)
	}
	if resp.NextCursor != latest || resp.HasMore {
		t.Errorf("next_cursor=%d has_more=%v, want %d false", resp.NextCursor, resp.HasMore, latest)
	}
}

// TestEventsPaginationUntilAndHasMore checks limit, until and has_more handling across pages.
func TestEventsPaginationUntilAndHasMore(t *testing.T) {
	env := newEventsTestEnv(t, nil)
	seeded := eventsSeed(t, env, 5)
	e1, e2, e3, e4, e5 := seeded[0].ID, seeded[1].ID, seeded[2].ID, seeded[3].ID, seeded[4].ID
	ids := func(values ...int64) []int64 { return values }

	cases := []struct {
		name        string
		since       int64
		limit       int
		until       string
		wantIDs     []int64
		wantNext    int64
		wantHasMore bool
	}{
		{"limit stops page", 0, 2, "", ids(e1, e2), e2, true},
		{"until excludes later events", e2, 2, strconv.FormatInt(e4, 10), ids(e3, e4), e4, false},
		{"until reached with empty page", e4, 2, strconv.FormatInt(e4, 10), nil, e4, false},
		{"until caps single event", e2, 10, strconv.FormatInt(e3, 10), ids(e3), e3, false},
		{"continuation completes window", e2, 10, strconv.FormatInt(e5, 10), ids(e3, e4, e5), e5, false},
		{"last event", e5, 10, "", nil, e5, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			resp, err := env.svc.Events(context.Background(), EventsRequest{
				Target: "main",
				Since:  strconv.FormatInt(tc.since, 10),
				Limit:  strconv.Itoa(tc.limit),
				Until:  tc.until,
			})
			if err != nil {
				t.Fatalf("Events: %v", err)
			}
			if got := eventsIDs(resp.Events); !slices.Equal(got, tc.wantIDs) {
				t.Errorf("event ids = %v, want %v", got, tc.wantIDs)
			}
			if resp.NextCursor != tc.wantNext || resp.HasMore != tc.wantHasMore {
				t.Errorf("next_cursor=%d has_more=%v, want %d %v", resp.NextCursor, resp.HasMore, tc.wantNext, tc.wantHasMore)
			}
		})
	}
}

// TestEventsDefaultLimitPagination checks that an omitted limit paginates at the default of 200 events.
func TestEventsDefaultLimitPagination(t *testing.T) {
	env := newEventsTestEnv(t, nil)
	seeded := eventsSeed(t, env, 201)

	resp, err := env.svc.Events(context.Background(), EventsRequest{Target: "main", Since: "0"})
	if err != nil {
		t.Fatalf("Events default limit: %v", err)
	}
	if len(resp.Events) != eventsDefaultLimit {
		t.Fatalf("event count = %d, want %d", len(resp.Events), eventsDefaultLimit)
	}
	if resp.NextCursor != seeded[eventsDefaultLimit-1].ID || !resp.HasMore {
		t.Errorf("first page next_cursor=%d has_more=%v", resp.NextCursor, resp.HasMore)
	}
	if resp.Events[0].ID != seeded[0].ID || resp.Events[199].ID != seeded[199].ID {
		t.Errorf("first page endpoints = %d..%d", resp.Events[0].ID, resp.Events[199].ID)
	}

	next, err := env.svc.Events(context.Background(), EventsRequest{
		Target: "main",
		Since:  strconv.FormatInt(resp.NextCursor, 10),
	})
	if err != nil {
		t.Fatalf("Events continuation: %v", err)
	}
	if len(next.Events) != 1 || next.Events[0].ID != seeded[200].ID || next.NextCursor != seeded[200].ID || next.HasMore {
		t.Errorf("continuation = %+v, want final event %d", next, seeded[200].ID)
	}
}

// TestEventsParameterValidation checks that invalid wait, limit, until and since values are rejected with invalid-request.
func TestEventsParameterValidation(t *testing.T) {
	env := newEventsTestEnv(t, nil)
	seeded := eventsSeed(t, env, 2)
	latest := seeded[len(seeded)-1].ID

	invalidCases := []struct {
		name  string
		req   EventsRequest
		check func(t *testing.T, ext map[string]any)
	}{
		{"negative since", EventsRequest{Target: "main", Since: "-1"}, func(t *testing.T, ext map[string]any) {
			if ext["latest_cursor"] != latest {
				t.Errorf("latest_cursor ext = %v, want %d", ext["latest_cursor"], latest)
			}
		}},
		{"since above latest", EventsRequest{Target: "main", Since: strconv.FormatInt(latest+1, 10)}, func(t *testing.T, ext map[string]any) {
			if ext["latest_cursor"] != latest {
				t.Errorf("latest_cursor ext = %v, want %d", ext["latest_cursor"], latest)
			}
		}},
		{"malformed since", EventsRequest{Target: "main", Since: "abc"}, func(t *testing.T, ext map[string]any) {
			if ext["latest_cursor"] != latest {
				t.Errorf("latest_cursor ext = %v, want %d", ext["latest_cursor"], latest)
			}
		}},
		{"negative wait", EventsRequest{Target: "main", Wait: "-1"}, nil},
		{"wait above maximum", EventsRequest{Target: "main", Wait: "31"}, nil},
		{"malformed wait", EventsRequest{Target: "main", Wait: "abc"}, nil},
		{"zero limit", EventsRequest{Target: "main", Since: "0", Limit: "0"}, nil},
		{"limit above maximum", EventsRequest{Target: "main", Since: "0", Limit: "1001"}, nil},
		{"malformed limit", EventsRequest{Target: "main", Since: "0", Limit: "abc"}, nil},
		{"negative until", EventsRequest{Target: "main", Until: "-1"}, nil},
		{"malformed until", EventsRequest{Target: "main", Until: "abc"}, nil},
	}
	for _, tc := range invalidCases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := env.svc.Events(context.Background(), tc.req)
			code, status, ext := problemCode(t, err)
			if code != "urn:merge-train:invalid-request" || status != 400 {
				t.Fatalf("error = %s status %d, want invalid-request 400", code, status)
			}
			if tc.check != nil {
				tc.check(t, map[string]any(ext))
			}
		})
	}

	validCases := []EventsRequest{
		{Target: "main", Since: "0", Limit: "1"},
		{Target: "main", Since: "0", Limit: "1000"},
		{Target: "main", Since: "0", Wait: "0"},
		{Target: "main", Since: "0", Wait: "30"},
		{Target: "main", Since: "0", Until: strconv.FormatInt(latest, 10)},
	}
	for _, req := range validCases {
		resp, err := env.svc.Events(context.Background(), req)
		if err != nil {
			t.Errorf("Events(%+v) error = %v, want nil", req, err)
			continue
		}
		if req.Limit == "1" && (len(resp.Events) != 1 || !resp.HasMore) {
			t.Errorf("limit 1 = %+v, want one event and has_more", resp)
		}
	}
}

// TestEventsTargetValidation checks that events require an allowed, registered and valid target.
func TestEventsTargetValidation(t *testing.T) {
	env := newEventsTestEnv(t, nil)

	_, err := env.svc.Events(context.Background(), EventsRequest{Target: "dev"})
	code, status, ext := problemCode(t, err)
	if code != "urn:merge-train:invalid-request" || status != 400 {
		t.Fatalf("disallowed target error = %s status %d, want invalid-request 400", code, status)
	}
	if ext["target"] != "dev" {
		t.Errorf("target ext = %v, want dev", ext["target"])
	}
	allowed, ok := ext["allowed_targets"].([]string)
	if !ok || !slices.Equal(allowed, []string{"main", "integ/*"}) {
		t.Errorf("allowed_targets ext = %#v", ext["allowed_targets"])
	}

	_, err = env.svc.Events(context.Background(), EventsRequest{Target: "integ/unregistered"})
	code, status, _ = problemCode(t, err)
	if code != "urn:merge-train:not-found" || status != 404 {
		t.Errorf("unregistered target error = %s status %d, want not-found 404", code, status)
	}

	row, found, err := env.svc.store.targetByKey(env.db, env.repo, "main")
	if err != nil || !found {
		t.Fatalf("loading target row: found=%v err=%v", found, err)
	}
	invalidAt := env.now
	row.InvalidAt = &invalidAt
	row.Updated = env.now
	if err := env.svc.store.updateTarget(env.db, row); err != nil {
		t.Fatalf("marking target invalid: %v", err)
	}
	_, err = env.svc.Events(context.Background(), EventsRequest{Target: "main"})
	code, status, _ = problemCode(t, err)
	if code != "urn:merge-train:not-found" || status != 404 {
		t.Errorf("invalid target error = %s status %d, want not-found 404", code, status)
	}
}

// TestEventsJSONIncludesZeroValuePayloadFields checks that event JSON includes documented empty strings, arrays, false and zero fields.
func TestEventsJSONIncludesZeroValuePayloadFields(t *testing.T) {
	env := newEventsTestEnv(t, nil)
	at := env.now
	drafts := []EventDraft{
		{
			Type: "segment_voided", At: at,
			Payload: SegmentVoidedPayload{
				Target: "main", SchemaVersion: 1, SegmentID: 21,
				Branch: "train/main/21", Head: "head-21", Reason: "target_missing",
				ReasonDetail: "", By: "system", NextBase: "head-20",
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
				Target: "main", SchemaVersion: 1, SegmentID: 22, Kind: "urgent",
				Branch: "train/main/22", Base: "new-head", Head: "head-22",
				Tag: "", RequestedBy: "operator", Reason: "hotfix", VoidedSegments: nil,
			},
		},
		{
			Type: "segment_passed", At: at.Add(4 * time.Second),
			Payload: SegmentPassedPayload{
				Target: "main", SchemaVersion: 1, SegmentID: 23,
				RunIDs: nil, AcceptedFailure: false, Reason: "",
			},
		},
		{
			Type: "segment_landed", At: at.Add(5 * time.Second),
			Payload: SegmentLandedPayload{
				Target: "main", SchemaVersion: 1, SegmentID: 24,
				Base: "new-head", Head: "head-22", LandedAt: at.Add(time.Minute), DurationSeconds: 0,
			},
		},
		{
			Type: "segment_failed", At: at.Add(6 * time.Second),
			Payload: SegmentFailedPayload{
				Target: "main", SchemaVersion: 1, SegmentID: 25, RunIDs: nil,
				Failure: FailureEvidence{
					Checks: []FailureCheck{}, DiffFiles: []string{}, DiffFileCount: 0, Attempts: 0,
				},
			},
		},
	}
	committed := eventsCommit(t, env, drafts...)
	resp, err := env.svc.Events(context.Background(), EventsRequest{Target: "main", Since: "0"})
	if err != nil {
		t.Fatalf("Events: %v", err)
	}
	raw, err := json.Marshal(resp)
	if err != nil {
		t.Fatalf("marshalling EventsResponse: %v", err)
	}
	var decoded struct {
		Events []map[string]any `json:"events"`
	}
	if err := json.Unmarshal(raw, &decoded); err != nil {
		t.Fatalf("decoding EventsResponse %s: %v", raw, err)
	}
	if len(decoded.Events) != len(committed) {
		t.Fatalf("response events = %d, want %d: %s", len(decoded.Events), len(committed), raw)
	}
	byType := make(map[string]map[string]any, len(decoded.Events))
	for _, fields := range decoded.Events {
		typ, _ := fields["type"].(string)
		byType[typ] = fields
	}
	assertField := func(typ, key string, want any) {
		t.Helper()
		fields, ok := byType[typ]
		if !ok {
			t.Errorf("response lacks %s event: %s", typ, raw)
			return
		}
		got, ok := fields[key]
		if !ok {
			t.Errorf("%s event JSON lacks %q: %v", typ, key, fields)
			return
		}
		if !reflect.DeepEqual(got, want) {
			t.Errorf("%s event %s = %#v, want %#v: %v", typ, key, got, want, fields)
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
}

// TestEventsPageByteBudget checks that pages stop before the 512 KiB budget while returning at least one event.
func TestEventsPageByteBudget(t *testing.T) {
	env := newEventsTestEnv(t, nil)
	big := strings.Repeat("x", 230000)
	drafts := make([]EventDraft, 3)
	for i := range drafts {
		drafts[i] = EventDraft{
			Type: "segment_failed",
			At:   env.now.Add(time.Duration(i) * time.Second),
			Payload: SegmentFailedPayload{
				Target:        "main",
				SchemaVersion: 1,
				SegmentID:     int64(i + 1),
				RunIDs:        []int64{int64(900 + i)},
				Failure: FailureEvidence{
					Checks:        []FailureCheck{},
					DiffFiles:     []string{big},
					DiffFileCount: 1,
					Attempts:      1,
				},
			},
		}
	}
	seeded, _ := storeTestAppend(t, env.db, env.svc.store, env.repo, "main", drafts...)

	resp, err := env.svc.Events(context.Background(), EventsRequest{Target: "main", Since: "0"})
	if err != nil {
		t.Fatalf("Events with large events: %v", err)
	}
	if len(resp.Events) != 2 {
		t.Fatalf("returned %d events, want 2 within the page budget", len(resp.Events))
	}
	if resp.Events[0].ID != seeded[0].ID || resp.Events[1].ID != seeded[1].ID {
		t.Errorf("returned ids = %v", eventsIDs(resp.Events))
	}
	if resp.NextCursor != seeded[1].ID || !resp.HasMore {
		t.Errorf("next_cursor=%d has_more=%v, want %d true", resp.NextCursor, resp.HasMore, seeded[1].ID)
	}
	first, err := json.Marshal(resp.Events[0])
	if err != nil {
		t.Fatalf("encoding first event: %v", err)
	}
	second, err := json.Marshal(resp.Events[1])
	if err != nil {
		t.Fatalf("encoding second event: %v", err)
	}
	used := len(first) + 1 + len(second)
	if used > eventsPageBudget {
		t.Errorf("page used %d bytes, exceeds budget %d", used, eventsPageBudget)
	}
	nextEvents, err := env.svc.store.eventsAfter(env.db, env.repo, "main", resp.NextCursor, 0, 1)
	if err != nil || len(nextEvents) != 1 {
		t.Fatalf("loading next event: len=%d err=%v", len(nextEvents), err)
	}
	nextRaw, err := json.Marshal(nextEvents[0])
	if err != nil {
		t.Fatalf("encoding next event: %v", err)
	}
	if used+1+len(nextRaw) <= eventsPageBudget {
		t.Errorf("page with next event would be %d bytes, want over budget %d", used+1+len(nextRaw), eventsPageBudget)
	}

	limited, err := env.svc.Events(context.Background(), EventsRequest{
		Target: "main",
		Since:  "0",
		Limit:  "1",
	})
	if err != nil {
		t.Fatalf("Events with limit 1: %v", err)
	}
	if len(limited.Events) != 1 || limited.NextCursor != seeded[0].ID || !limited.HasMore {
		t.Errorf("limit 1 = %+v, want first event and has_more", limited)
	}
}

// TestEventsCursorExpired checks cursor-expired responses for trimmed and fully deleted event history.
func TestEventsCursorExpired(t *testing.T) {
	env := newEventsTestEnv(t, nil)
	seeded := eventsSeed(t, env, 4)
	e3, e4 := seeded[2].ID, seeded[3].ID
	latest := e4
	oldestSupported := e3 - 1
	supportDeleteEventsThrough(t, env.db, env.svc.store, env.repo, "main", seeded[1].ID)

	expiredCases := []int64{0, oldestSupported - 1}
	for _, since := range expiredCases {
		_, err := env.svc.Events(context.Background(), EventsRequest{
			Target: "main",
			Since:  strconv.FormatInt(since, 10),
		})
		code, status, ext := problemCode(t, err)
		if code != "urn:merge-train:cursor-expired" || status != 410 {
			t.Fatalf("since %d error = %s status %d, want cursor-expired 410", since, code, status)
		}
		if ext["oldest_supported_cursor"] != oldestSupported || ext["latest_cursor"] != latest {
			t.Errorf("since %d extensions = %v, want oldest %d latest %d", since, ext, oldestSupported, latest)
		}
	}

	boundary, err := env.svc.Events(context.Background(), EventsRequest{
		Target: "main",
		Since:  strconv.FormatInt(oldestSupported, 10),
	})
	if err != nil {
		t.Fatalf("Events at oldest supported cursor: %v", err)
	}
	if got, want := eventsIDs(boundary.Events), []int64{e3, e4}; !slices.Equal(got, want) {
		t.Errorf("boundary ids = %v, want %v", got, want)
	}
	if boundary.NextCursor != latest || boundary.HasMore {
		t.Errorf("boundary next_cursor=%d has_more=%v", boundary.NextCursor, boundary.HasMore)
	}

	current, err := env.svc.Events(context.Background(), EventsRequest{
		Target: "main",
		Since:  strconv.FormatInt(latest, 10),
	})
	if err != nil {
		t.Fatalf("Events at current cursor: %v", err)
	}
	if len(current.Events) != 0 || current.NextCursor != latest || current.HasMore {
		t.Errorf("current cursor response = %+v, want empty at %d", current, latest)
	}

	supportDeleteEventsForTarget(t, env.db, env.svc.store, env.repo, "main")
	_, err = env.svc.Events(context.Background(), EventsRequest{
		Target: "main",
		Since:  strconv.FormatInt(latest-1, 10),
	})
	code, status, ext := problemCode(t, err)
	if code != "urn:merge-train:cursor-expired" || status != 410 {
		t.Fatalf("no retained events error = %s status %d, want cursor-expired 410", code, status)
	}
	if ext["oldest_supported_cursor"] != latest || ext["latest_cursor"] != latest {
		t.Errorf("no retained extensions = %v, want both %d", ext, latest)
	}
	empty, err := env.svc.Events(context.Background(), EventsRequest{
		Target: "main",
		Since:  strconv.FormatInt(latest, 10),
	})
	if err != nil {
		t.Fatalf("Events after all events removed: %v", err)
	}
	if len(empty.Events) != 0 || empty.NextCursor != latest || empty.HasMore {
		t.Errorf("empty retained response = %+v, want empty at %d", empty, latest)
	}
}

// TestEventsCleanedCursorPreservedAcrossTargetInvalidation checks invalidating and restoring a target keeps its cleaned event position.
func TestEventsCleanedCursorPreservedAcrossTargetInvalidation(t *testing.T) {
	env := newEventsTestEnv(t, nil)
	storeTestSeedTarget(t, env.db, env.svc.store, env.repo, "other")

	mainOld, _ := storeTestAppend(t, env.db, env.svc.store, env.repo, "main",
		eventsDraft(env.now, "main-1"),
		eventsDraft(env.now.Add(time.Second), "main-2"),
	)
	otherDrafts := make([]EventDraft, 3)
	for i := range otherDrafts {
		otherDrafts[i] = eventsDraft(env.now.Add(time.Duration(i+2)*time.Second), fmt.Sprintf("other-%d", i+1))
	}
	otherEvents, _ := storeTestAppend(t, env.db, env.svc.store, env.repo, "other", otherDrafts...)
	mainNew, _ := storeTestAppend(t, env.db, env.svc.store, env.repo, "main",
		eventsDraft(env.now.Add(5*time.Second), "main-3"))
	if len(mainOld) != 2 || mainOld[1].ID != 2 || len(otherEvents) != 3 || otherEvents[2].ID != 5 ||
		len(mainNew) != 1 || mainNew[0].ID != 6 {
		t.Fatalf("seeded events = main old %+v, other %+v, main new %+v, want ids 1,2 / 3,4,5 / 6",
			mainOld, otherEvents, mainNew)
	}
	supportDeleteEventsThrough(t, env.db, env.svc.store, env.repo, "main", mainOld[1].ID)

	env.gh.removeBranch("main")
	if err := env.svc.TickNow(context.Background(), "main"); err != nil {
		t.Fatalf("TickNow marking target missing: %v", err)
	}
	invalidRow, found, err := env.svc.store.targetByKey(env.db, env.repo, "main")
	if err != nil || !found {
		t.Fatalf("loading invalid target: found=%v err=%v", found, err)
	}
	if invalidRow.InvalidAt == nil || invalidRow.CleanedEventID != mainOld[1].ID {
		t.Errorf("invalid target row = %+v, want invalid_at set and cleaned_event_id %d", invalidRow, mainOld[1].ID)
	}
	_, err = env.svc.Events(context.Background(), EventsRequest{Target: "main", Since: "2"})
	if code, status, _ := problemCode(t, err); code != "urn:merge-train:not-found" || status != 404 {
		t.Fatalf("Events for invalid target error = %s status %d, want not-found 404", code, status)
	}

	env.gh.setBranch("main", "restored-head")
	restored, err := env.svc.Sync(context.Background(), SyncRequest{Target: "main"})
	if err != nil {
		t.Fatalf("Sync restoring target: %v", err)
	}
	restoredRow, found, err := env.svc.store.targetByKey(env.db, env.repo, "main")
	if err != nil || !found {
		t.Fatalf("loading restored target: found=%v err=%v", found, err)
	}
	if restoredRow.InvalidAt != nil || restoredRow.CleanedEventID != mainOld[1].ID {
		t.Errorf("restored target row = %+v, want invalid_at nil and cleaned_event_id %d", restoredRow, mainOld[1].ID)
	}
	if restored.Cursor != restoredRow.LastCursor {
		t.Errorf("Sync cursor = %d, want %d", restored.Cursor, restoredRow.LastCursor)
	}

	page, err := env.svc.Events(context.Background(), EventsRequest{Target: "main", Since: "2"})
	if err != nil {
		t.Fatalf("Events at cursor 2 after restore: %v", err)
	}
	if len(page.Events) != 2 || page.Events[0].ID != mainNew[0].ID || page.Events[1].Type != "target_missing" {
		t.Errorf("events since 2 after restore = %+v, want event %d then target_missing", page.Events, mainNew[0].ID)
	}
	if page.NextCursor != restoredRow.LastCursor || page.HasMore {
		t.Errorf("after restore next_cursor=%d has_more=%v, want %d false", page.NextCursor, page.HasMore, restoredRow.LastCursor)
	}
	for _, since := range []int64{0, 1} {
		_, err = env.svc.Events(context.Background(), EventsRequest{
			Target: "main",
			Since:  strconv.FormatInt(since, 10),
		})
		code, status, ext := problemCode(t, err)
		if code != "urn:merge-train:cursor-expired" || status != 410 {
			t.Fatalf("since %d error = %s status %d, want cursor-expired 410", since, code, status)
		}
		if ext["oldest_supported_cursor"] != int64(2) || ext["latest_cursor"] != restoredRow.LastCursor {
			t.Errorf("since %d extensions = %v, want oldest 2 latest %d", since, ext, restoredRow.LastCursor)
		}
	}
}

// TestEventsWaitTimeoutAndMeter checks that long polling ends on the injected timeout and records the wait duration.
func TestEventsWaitTimeoutAndMeter(t *testing.T) {
	env := newEventsTestEnv(t, nil)
	meter := metrics.NewWaitMeter()
	ctx := metrics.WithWaitMeter(context.Background(), meter)
	ch := make(chan eventsResult, 1)
	go func() {
		resp, err := env.svc.Events(ctx, EventsRequest{Target: "main", Wait: "30"})
		ch <- eventsResult{resp: resp, err: err}
	}()

	env.clk.waitForAfter(t)
	env.clk.Advance(30 * time.Second)
	result := waitEventsResult(t, ch)
	if result.err != nil {
		t.Fatalf("Events wait timeout: %v", result.err)
	}
	if len(result.resp.Events) != 0 || result.resp.NextCursor != 0 || result.resp.HasMore {
		t.Errorf("timeout response = %+v, want empty at 0", result.resp)
	}
	if meter.Total() != 30*time.Second {
		t.Errorf("meter total = %v, want 30s", meter.Total())
	}
}

// TestEventsWaitWakesOnCommitAndAccumulates checks that a commit wakes a waiting request immediately and accumulates wait time.
func TestEventsWaitWakesOnCommitAndAccumulates(t *testing.T) {
	env := newEventsTestEnv(t, nil)
	meter := metrics.NewWaitMeter()
	ctx := metrics.WithWaitMeter(context.Background(), meter)
	ch := make(chan eventsResult, 1)
	go func() {
		resp, err := env.svc.Events(ctx, EventsRequest{Target: "main", Wait: "30"})
		ch <- eventsResult{resp: resp, err: err}
	}()

	env.clk.waitForAfter(t)
	env.clk.Advance(2 * time.Second)
	if result, err := env.actor.commit(context.Background(), func(_ *gorm.DB, _ *eventBatch) error {
		return nil
	}); err != nil || len(result.Events) != 0 {
		t.Fatalf("empty commit = %+v err=%v, want no events", result, err)
	}
	env.clk.Advance(3 * time.Second)
	committed := eventsCommit(t, env, eventsDraft(env.clk.Now(), "woke"))
	result := waitEventsResult(t, ch)
	if result.err != nil {
		t.Fatalf("Events after commit: %v", result.err)
	}
	if len(result.resp.Events) != 1 || result.resp.Events[0].ID != committed[0].ID {
		t.Fatalf("response events = %+v, want committed event %d", result.resp.Events, committed[0].ID)
	}
	if result.resp.NextCursor != committed[0].ID || result.resp.HasMore {
		t.Errorf("next_cursor=%d has_more=%v, want %d false", result.resp.NextCursor, result.resp.HasMore, committed[0].ID)
	}
	if meter.Total() != 5*time.Second {
		t.Errorf("meter total = %v, want 5s", meter.Total())
	}
}

// TestEventsWaitDoesNotLoseWakeup checks that a commit racing the wait subscription is not missed.
func TestEventsWaitDoesNotLoseWakeup(t *testing.T) {
	env := newEventsTestEnv(t, nil)
	for i := 0; i < 5; i++ {
		row, found, err := env.svc.store.targetByKey(env.db, env.repo, "main")
		if err != nil || !found {
			t.Fatalf("loading target row: found=%v err=%v", found, err)
		}
		since := strconv.FormatInt(row.LastCursor, 10)
		ctx, cancel := context.WithTimeout(context.Background(), testHangTimeout)
		ch := make(chan eventsResult, 1)
		go func() {
			resp, err := env.svc.Events(ctx, EventsRequest{Target: "main", Since: since, Wait: "30"})
			ch <- eventsResult{resp: resp, err: err}
		}()
		committed := eventsCommit(t, env, eventsDraft(env.clk.Now(), fmt.Sprintf("wake-%d", i)))
		result := waitEventsResult(t, ch)
		cancel()
		if result.err != nil {
			t.Fatalf("iteration %d Events error: %v", i, result.err)
		}
		if len(result.resp.Events) != 1 || result.resp.Events[0].ID != committed[0].ID {
			t.Fatalf("iteration %d response = %+v, want event %d", i, result.resp, committed[0].ID)
		}
	}
}

// TestEventsWaitNoLostWakeupOrdering checks deterministic wakeup ordering without lost notifications.
func TestEventsWaitNoLostWakeupOrdering(t *testing.T) {
	env := newEventsTestEnv(t, nil)
	ctx, cancel := context.WithTimeout(context.Background(), testHangTimeout)
	defer cancel()
	ch := make(chan eventsResult, 1)
	go func() {
		resp, err := env.svc.Events(ctx, EventsRequest{Target: "main", Since: "0", Wait: "30"})
		ch <- eventsResult{resp: resp, err: err}
	}()

	env.clk.waitForAfter(t)
	committed := eventsCommit(t, env, eventsDraft(env.clk.Now(), "ordered-wake"))
	result := waitEventsResult(t, ch)
	if result.err != nil {
		t.Fatalf("Events after ordering commit: %v", result.err)
	}
	if len(result.resp.Events) != 1 || result.resp.Events[0].ID != committed[0].ID {
		t.Fatalf("response events = %+v, want event %d", result.resp.Events, committed[0].ID)
	}
	if result.resp.NextCursor != committed[0].ID || result.resp.HasMore {
		t.Errorf("next_cursor=%d has_more=%v, want %d false", result.resp.NextCursor, result.resp.HasMore, committed[0].ID)
	}
}

func requireEventsServerProblem(t *testing.T, err error) {
	t.Helper()
	var perr *problem.Error
	if !errors.As(err, &perr) || perr == nil {
		t.Fatalf("Events error = %v (%T), want *problem.Error", err, err)
	}
	if perr.Status != 500 || perr.Title != "Internal Server Error" || perr.Detail != "internal server error" {
		t.Fatalf("Events problem = %+v, want status 500 internal server error", *perr)
	}
}

func requireEventsNoErrorOrStatementFailedLogs(t *testing.T, capture *captureLogHandler) {
	t.Helper()
	for _, record := range capture.snapshot() {
		if record.level >= slog.LevelError || record.msg == "statement failed" {
			t.Errorf("unexpected error log record: %+v", record)
		}
	}
}

// TestEventsWaitContextCancel checks that canceling the context during a long-poll wait returns the unified problem and logs at INFO.
func TestEventsWaitContextCancel(t *testing.T) {
	env, capture := newEventsCaptureTestEnv(t, nil)
	meter := metrics.NewWaitMeter()
	base := metrics.WithWaitMeter(context.Background(), meter)
	ctx, cancel := context.WithCancel(base)
	defer cancel()
	ch := make(chan eventsResult, 1)
	go func() {
		resp, err := env.svc.Events(ctx, EventsRequest{Target: "main", Wait: "30"})
		ch <- eventsResult{resp: resp, err: err}
	}()

	env.clk.waitForAfter(t)
	env.clk.Advance(2 * time.Second)
	cancel()
	result := waitEventsResult(t, ch)
	requireEventsServerProblem(t, result.err)
	requireReadOnlyContextLog(t, capture, slog.LevelInfo, "train request canceled by caller", "context canceled")
	requireEventsNoErrorOrStatementFailedLogs(t, capture)
	if meter.Total() != 2*time.Second {
		t.Errorf("meter total = %v, want 2s", meter.Total())
	}
}

// TestEventsWaitDeadlineExceeded checks that a context deadline during a long-poll wait keeps the context-ended ERROR mapping.
func TestEventsWaitDeadlineExceeded(t *testing.T) {
	env, capture := newEventsCaptureTestEnv(t, nil)
	meter := metrics.NewWaitMeter()
	base := metrics.WithWaitMeter(context.Background(), meter)
	ctx := newEventsWaitDeadlineContext(base)
	ch := make(chan eventsResult, 1)
	go func() {
		resp, err := env.svc.Events(ctx, EventsRequest{Target: "main", Wait: "30"})
		ch <- eventsResult{resp: resp, err: err}
	}()

	env.clk.waitForAfter(t)
	env.clk.Advance(2 * time.Second)
	ctx.expire(context.DeadlineExceeded)
	result := waitEventsResult(t, ch)
	requireEventsServerProblem(t, result.err)
	requireReadOnlyContextLog(t, capture, slog.LevelError, "train request context ended", "deadline exceeded")
	if meter.Total() != 2*time.Second {
		t.Errorf("meter total = %v, want 2s", meter.Total())
	}
}

// TestEventsPreLoopCancel checks that cancellation before the loop returns the unified problem and logs at INFO.
func TestEventsPreLoopCancel(t *testing.T) {
	env, capture := newEventsCaptureTestEnv(t, nil)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	const callbackName = "test:126-events-pre-loop-cancel"
	queries := 0
	env.db.Callback().Query().After("gorm:query").Register(callbackName, func(queryDB *gorm.DB) {
		if _, ok := queryDB.Statement.ConnPool.(*sql.Tx); ok {
			return
		}
		queries++
		if queries == 3 {
			cancel()
		}
	})
	t.Cleanup(func() { env.db.Callback().Query().Remove(callbackName) })

	resp, err := env.svc.Events(ctx, EventsRequest{Target: "main", Wait: "30"})
	if len(resp.Events) != 0 || resp.NextCursor != 0 || resp.HasMore {
		t.Errorf("Events response = %+v, want empty", resp)
	}
	requireEventsServerProblem(t, err)
	if queries != 3 {
		t.Fatalf("queries = %d, want 3 before cancellation took effect", queries)
	}
	requireReadOnlyContextLog(t, capture, slog.LevelInfo, "train request canceled by caller", "context canceled")
	requireEventsNoErrorOrStatementFailedLogs(t, capture)
}

// TestEventsWaitTargetInvalid checks that a target becoming invalid ends a wait with not-found.
func TestEventsWaitTargetInvalid(t *testing.T) {
	env := newEventsTestEnv(t, nil)
	meter := metrics.NewWaitMeter()
	ctx := metrics.WithWaitMeter(context.Background(), meter)
	ch := make(chan eventsResult, 1)
	go func() {
		resp, err := env.svc.Events(ctx, EventsRequest{Target: "main", Wait: "30"})
		ch <- eventsResult{resp: resp, err: err}
	}()

	env.clk.waitForAfter(t)
	env.clk.Advance(3 * time.Second)
	env.gh.removeBranch("main")
	if err := env.svc.TickNow(context.Background(), "main"); err != nil {
		t.Fatalf("TickNow marking target missing: %v", err)
	}
	result := waitEventsResult(t, ch)
	code, status, _ := problemCode(t, result.err)
	if code != "urn:merge-train:not-found" || status != 404 {
		t.Fatalf("Events error = %s status %d, want not-found 404", code, status)
	}
	if meter.Total() != 3*time.Second {
		t.Errorf("meter total = %v, want 3s", meter.Total())
	}
}

// TestEventsUntilReturnsImmediately checks that long polling returns at once when the latest cursor reaches until.
func TestEventsUntilReturnsImmediately(t *testing.T) {
	env := newEventsTestEnv(t, nil)
	seeded := eventsSeed(t, env, 2)
	e1, e2 := seeded[0].ID, seeded[1].ID
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()

	resp, err := env.svc.Events(ctx, EventsRequest{
		Target: "main",
		Since:  "0",
		Until:  strconv.FormatInt(e1, 10),
		Wait:   "30",
	})
	if err != nil {
		t.Fatalf("Events until first event: %v", err)
	}
	if len(resp.Events) != 1 || resp.Events[0].ID != e1 || resp.NextCursor != e1 || resp.HasMore {
		t.Errorf("until first event response = %+v", resp)
	}

	resp, err = env.svc.Events(ctx, EventsRequest{
		Target: "main",
		Since:  strconv.FormatInt(e2, 10),
		Until:  strconv.FormatInt(e2, 10),
		Wait:   "30",
	})
	if err != nil {
		t.Fatalf("Events at until latest: %v", err)
	}
	if len(resp.Events) != 0 || resp.NextCursor != e2 || resp.HasMore {
		t.Errorf("until latest response = %+v, want empty at %d", resp, e2)
	}

	resp, err = env.svc.Events(ctx, EventsRequest{
		Target: "main",
		Until:  strconv.FormatInt(e1, 10),
		Wait:   "30",
	})
	if err != nil {
		t.Fatalf("Events omitted since with older until: %v", err)
	}
	if len(resp.Events) != 0 || resp.NextCursor != e2 || resp.HasMore {
		t.Errorf("omitted since with older until = %+v, want empty at %d", resp, e2)
	}
}

// TestEventsJSONFlatObject checks that event JSON flattens payload fields with the envelope and schema_version.
func TestEventsJSONFlatObject(t *testing.T) {
	env := newEventsTestEnv(t, nil)
	committed := eventsCommit(t, env, EventDraft{
		Type: "target_paused",
		At:   env.now,
		Payload: TargetPausedPayload{
			Target:        "main",
			SchemaVersion: 1,
			Since:         env.now,
			Reason:        "maintenance",
			RequestedBy:   "operator",
		},
	})
	resp, err := env.svc.Events(context.Background(), EventsRequest{Target: "main", Since: "0"})
	if err != nil {
		t.Fatalf("Events: %v", err)
	}
	if len(resp.Events) != 1 {
		t.Fatalf("got %d events, want 1", len(resp.Events))
	}
	event := resp.Events[0]
	if event.ID != committed[0].ID || event.Type != "target_paused" || event.Target != "main" || event.SchemaVersion != 1 {
		t.Errorf("event = %+v", event)
	}
	if event.Reason != "maintenance" || event.RequestedBy != "operator" {
		t.Errorf("event payload fields = %+v", event)
	}
	raw, err := json.Marshal(event)
	if err != nil {
		t.Fatalf("encoding event: %v", err)
	}
	var fields map[string]any
	if err := json.Unmarshal(raw, &fields); err != nil {
		t.Fatalf("decoding event: %v", err)
	}
	for _, key := range []string{"id", "type", "at", "target", "schema_version", "since", "reason", "requested_by"} {
		if _, ok := fields[key]; !ok {
			t.Errorf("event JSON missing %q: %s", key, raw)
		}
	}
	if _, ok := fields["payload"]; ok {
		t.Errorf("event JSON has nested payload: %s", raw)
	}
	if fields["schema_version"] != float64(1) || fields["target"] != "main" {
		t.Errorf("event JSON schema_version=%v target=%v", fields["schema_version"], fields["target"])
	}
}
