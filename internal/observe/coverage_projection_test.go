package observe

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"math"
	"net/http"
	"net/http/httptest"
	"slices"
	"testing"
	"time"

	"github.com/gin-gonic/gin"

	"github.com/wangzw/merge-train/internal/metrics"
	"github.com/wangzw/merge-train/internal/problem"
)

func coverageProjectionRawEvent(t *testing.T, fields map[string]any) json.RawMessage {
	t.Helper()
	raw, err := json.Marshal(fields)
	if err != nil {
		t.Fatalf("json.Marshal(event): %v", err)
	}
	return raw
}

func coverageProjectionDecodePage(t *testing.T, data []byte) map[string]any {
	t.Helper()
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.UseNumber()
	var object map[string]any
	if err := decoder.Decode(&object); err != nil {
		t.Fatalf("decoding JSON object %q: %v", data, err)
	}
	return object
}

func coverageProjectionPayloadInt(t *testing.T, payload map[string]any, key string) int64 {
	t.Helper()
	value, ok := payload[key]
	if !ok {
		t.Fatalf("payload lacks %q: %v", key, payload)
	}
	switch typed := value.(type) {
	case json.Number:
		parsed, err := typed.Int64()
		if err != nil {
			t.Fatalf("payload %q = %v is not an integer", key, value)
		}
		return parsed
	case int:
		return int64(typed)
	case int64:
		return typed
	case float64:
		if typed != math.Trunc(typed) {
			t.Fatalf("payload %q = %v is not an integer", key, value)
		}
		return int64(typed)
	default:
		t.Fatalf("payload %q = %#v is not numeric", key, value)
		return 0
	}
}

// TestCoverageProjectionEventsV2AndUnknown checks projection of compatible, unknown-type and unsupported-major events.
func TestCoverageProjectionEventsV2AndUnknown(t *testing.T) {
	service := &changesService{pageSize: 200}
	at := time.Date(2026, 2, 3, 4, 5, 6, 700000000, time.UTC)
	raw := []json.RawMessage{
		coverageProjectionRawEvent(t, map[string]any{
			"id": 10, "type": "segment_accepted", "at": at.Format(time.RFC3339Nano),
			"target": "raw-target", "segment_id": 5, "kind": "segment",
			"branch": "train/main/a", "head": "abc", "extra": map[string]any{"kept": true},
		}),
		coverageProjectionRawEvent(t, map[string]any{
			"id": 11, "type": "future_event_type", "at": at.Add(time.Second).Format(time.RFC3339Nano),
			"schema_version": 1, "payload_field": "kept", "target": "raw-target",
		}),
		coverageProjectionRawEvent(t, map[string]any{
			"id": 12, "type": "segment_voided", "at": at.Add(2 * time.Second).Format(time.RFC3339Nano),
			"schema_version": 2, "segment_id": 5, "reason": "cancelled",
		}),
		coverageProjectionRawEvent(t, map[string]any{
			"id": 13, "type": "segment_landed", "at": at.Add(3 * time.Second).Format(time.RFC3339Nano),
			"schema_version": 1, "segment_id": 5,
		}),
	}
	page, delivered, incompatible, err := service.projectEvents(context.Background(), "integ/release-1", 9, trainEvents{Events: raw})
	if err != nil {
		t.Fatalf("projectEvents: %v", err)
	}
	if page.Schema != "merge-train.observe.changes/v1" || page.Cursor != 9 || page.NextCursor != 11 {
		t.Fatalf("page envelope = schema %q cursor %d next %d, want changes/v1, 9, 11", page.Schema, page.Cursor, page.NextCursor)
	}
	if !page.HasMore {
		t.Error("page has_more = false, want true at the compatibility boundary")
	}
	if page.UnsupportedEventID == nil || *page.UnsupportedEventID != 12 {
		t.Errorf("unsupported_event_id = %v, want 12", page.UnsupportedEventID)
	}
	if page.EventSchema == nil || *page.EventSchema != "merge-train.observe.event/v2" {
		t.Errorf("event_schema = %v, want merge-train.observe.event/v2", page.EventSchema)
	}
	if page.SupportedSchema != "merge-train.observe.event/v1" {
		t.Errorf("supported_schema = %q, want merge-train.observe.event/v1", page.SupportedSchema)
	}
	if len(page.Events) != 2 {
		t.Fatalf("compatible prefix events = %d, want 2", len(page.Events))
	}
	if !slices.Equal(delivered, []string{"segment_accepted", "future_event_type"}) {
		t.Errorf("delivered = %v, want segment_accepted, future_event_type", delivered)
	}
	if incompatible == nil || incompatible.eventType != "segment_voided" {
		t.Errorf("incompatible = %+v, want segment_voided", incompatible)
	}

	first := page.Events[0]
	if first.Cursor != 10 || first.Schema != "merge-train.observe.event/v1" || first.Type != "segment_accepted" {
		t.Errorf("first change envelope = %+v", first)
	}
	if first.Target != "integ/release-1" {
		t.Errorf("first change target = %q, want request target", first.Target)
	}
	if !first.At.Equal(at) {
		t.Errorf("first change at = %s, want %s", first.At, at)
	}
	if first.SegmentID == nil || *first.SegmentID != 5 {
		t.Errorf("first change segment_id = %v, want 5", first.SegmentID)
	}
	if !first.Known {
		t.Error("first change known = false, want true")
	}
	if got := coverageProjectionPayloadInt(t, first.Payload, "schema_version"); got != 1 {
		t.Errorf("missing schema_version defaulted to %d, want 1", got)
	}
	if _, present := first.Payload["target"]; present {
		t.Errorf("payload retained top-level target: %v", first.Payload)
	}
	if first.Payload["branch"] != "train/main/a" {
		t.Errorf("payload branch = %v, want train/main/a", first.Payload["branch"])
	}
	if extra, ok := first.Payload["extra"].(map[string]any); !ok || extra["kept"] != true {
		t.Errorf("payload unknown nested field = %#v", first.Payload["extra"])
	}

	second := page.Events[1]
	if second.Known {
		t.Error("unknown event type known = true, want false")
	}
	if second.SegmentID != nil {
		t.Errorf("unknown event segment_id = %v, want nil", *second.SegmentID)
	}
	if second.Payload["payload_field"] != "kept" {
		t.Errorf("unknown event payload = %v, want preserved payload_field", second.Payload)
	}
	if got := coverageProjectionPayloadInt(t, second.Payload, "schema_version"); got != 1 {
		t.Errorf("unknown event schema_version = %d, want 1", got)
	}

	firstUnsupported := []json.RawMessage{
		coverageProjectionRawEvent(t, map[string]any{
			"id": 8, "type": "segment_accepted", "at": at.Format(time.RFC3339Nano), "schema_version": 2,
		}),
	}
	empty, _, incompatible, err := service.projectEvents(context.Background(), "main", 7, trainEvents{Events: firstUnsupported})
	if err != nil {
		t.Fatalf("projectEvents(first unsupported): %v", err)
	}
	if len(empty.Events) != 0 || empty.NextCursor != 7 || empty.Cursor != 7 || !empty.HasMore {
		t.Errorf("first-event incompatible page = %+v, want empty prefix with cursor 7 and has_more", empty)
	}
	if empty.UnsupportedEventID == nil || *empty.UnsupportedEventID != 8 {
		t.Errorf("first-event unsupported_event_id = %v, want 8", empty.UnsupportedEventID)
	}
	if incompatible == nil || incompatible.eventType != "segment_accepted" {
		t.Errorf("first-event incompatible record = %+v", incompatible)
	}

	for _, tc := range []struct {
		name string
		raw  map[string]any
	}{
		{"zero-version", map[string]any{"id": 21, "type": "segment_failed", "at": at.Format(time.RFC3339Nano), "schema_version": 0}},
		{"negative-version", map[string]any{"id": 22, "type": "segment_failed", "at": at.Format(time.RFC3339Nano), "schema_version": -1}},
		{"string-version", map[string]any{"id": 23, "type": "segment_failed", "at": at.Format(time.RFC3339Nano), "schema_version": "2"}},
		{"fractional-version", map[string]any{"id": 24, "type": "segment_failed", "at": at.Format(time.RFC3339Nano), "schema_version": 1.5}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			page, delivered, incompatible, err := service.projectEvents(context.Background(), "main", 20,
				trainEvents{Events: []json.RawMessage{coverageProjectionRawEvent(t, tc.raw)}})
			if err != nil {
				t.Fatalf("projectEvents: %v", err)
			}
			if len(page.Events) != 0 || len(delivered) != 0 || page.NextCursor != 20 || !page.HasMore {
				t.Errorf("page = %+v delivered=%v, want empty prefix", page, delivered)
			}
			if page.EventSchema != nil {
				t.Errorf("event_schema = %q, want null for unparseable version", *page.EventSchema)
			}
			if page.UnsupportedEventID == nil || *page.UnsupportedEventID != coverageProjectionPayloadInt(t, tc.raw, "id") {
				t.Errorf("unsupported_event_id = %v, want event id", page.UnsupportedEventID)
			}
			if incompatible == nil {
				t.Error("incompatible record = nil, want non-nil")
			}
		})
	}
}

// TestCoverageProjectionEventPagination checks cursor ordering, page-size truncation and cursor continuity.
func TestCoverageProjectionEventPagination(t *testing.T) {
	at := time.Date(2026, 2, 3, 4, 5, 6, 0, time.UTC)
	event := func(id int64) json.RawMessage {
		return coverageProjectionRawEvent(t, map[string]any{
			"id": id, "type": "segment_accepted", "at": at.Format(time.RFC3339Nano),
			"segment_id": id, "schema_version": 1,
		})
	}
	service := &changesService{pageSize: 2}
	trainPage := trainEvents{Events: []json.RawMessage{event(22), event(20), event(21)}, HasMore: false}
	page, delivered, incompatible, err := service.projectEvents(context.Background(), "main", 19, trainPage)
	if err != nil {
		t.Fatalf("projectEvents: %v", err)
	}
	if len(page.Events) != 2 || page.Events[0].Cursor != 20 || page.Events[1].Cursor != 21 {
		t.Fatalf("page events = %+v, want cursors 20 and 21 in ascending order", page.Events)
	}
	if page.Cursor != 19 || page.NextCursor != 21 || !page.HasMore || incompatible != nil {
		t.Errorf("page = %+v, want cursor 19 next 21 has_more true", page)
	}
	if len(delivered) != 2 {
		t.Errorf("delivered = %v, want 2 events", delivered)
	}

	exact := trainEvents{Events: []json.RawMessage{event(20), event(21)}, HasMore: true}
	page, _, _, err = service.projectEvents(context.Background(), "main", 19, exact)
	if err != nil {
		t.Fatalf("projectEvents(train has_more): %v", err)
	}
	if page.NextCursor != 21 || !page.HasMore {
		t.Errorf("page = %+v, want next_cursor 21 and train has_more propagated", page)
	}

	single := trainEvents{Events: []json.RawMessage{event(20)}, HasMore: false}
	page, _, _, err = service.projectEvents(context.Background(), "main", 19, single)
	if err != nil {
		t.Fatalf("projectEvents(single): %v", err)
	}
	if page.NextCursor != 20 || page.HasMore {
		t.Errorf("page = %+v, want next_cursor 20 and has_more false", page)
	}

	empty, delivered, incompatible, err := service.projectEvents(context.Background(), "main", 19, trainEvents{Events: []json.RawMessage{}})
	if err != nil {
		t.Fatalf("projectEvents(empty): %v", err)
	}
	if len(empty.Events) != 0 || empty.Cursor != 19 || empty.NextCursor != 19 || empty.HasMore ||
		empty.UnsupportedEventID != nil || empty.EventSchema != nil || len(delivered) != 0 || incompatible != nil {
		t.Errorf("empty page = %+v delivered=%v incompatible=%+v", empty, delivered, incompatible)
	}
	if empty.Events == nil {
		t.Error("empty page events = nil, want empty array")
	}
}

// TestCoverageProjectionViews checks train view mapping, phase precedence, age clamping and resource ordering.
func TestCoverageProjectionViews(t *testing.T) {
	now := time.Date(2026, 2, 3, 4, 5, 6, 0, time.UTC)
	accepted := now.Add(-90 * time.Second)
	future := now.Add(30 * time.Second)
	failure := json.RawMessage(`{"checks":[{"check":"unit"}],"attempts":1}`)
	detail := json.RawMessage(`"waiting detail"`)
	status := trainStatus{
		Target:     "main",
		TargetHead: "head-1",
		NextBase:   "base-2",
		Cursor:     42,
		ObservedAt: now,
		Segments: []trainSegment{
			{SegmentID: 1, Kind: "segment", Branch: "train/main/a", Base: "b", Head: "h1", State: "accepted",
				Tag: "tag-a", RequestedBy: "alice", AcceptedAt: accepted, BlockedBy: "none"},
			{SegmentID: 2, Kind: "urgent", Branch: "train/main/b", Base: "h1", Head: "h2", State: "checking",
				Tag: "tag-b", RequestedBy: "bob", AcceptedAt: future, BlockedBy: "waiting_for_check",
				BlockedDetail: detail, Failure: failure},
			{SegmentID: 3, State: "failed", AcceptedAt: now, BlockedBy: "failure_pending", Failure: failure},
			{SegmentID: 4, State: "passed", AcceptedAt: now, BlockedBy: "none"},
			{SegmentID: 5, State: "passed", AcceptedAt: now, BlockedBy: "predecessor_not_landed"},
			{SegmentID: 6, State: "passed", AcceptedAt: now, BlockedBy: "paused"},
		},
		Broken: &trainBreakage{Since: now.Add(-time.Hour), Failing: failure, LastPassed: ""},
		Paused: &trainPaused{Since: now.Add(-time.Minute), Reason: "maintenance"},
		Resources: map[string]trainResource{
			"github": {Online: 2, Busy: 1, Pending: 0, Available: testIntPtr(1)},
			"hosted": {MaxConcurrentJobs: testIntPtr(4), InProgress: 1, Pending: 2, Available: testIntPtr(1)},
			"arm":    {Online: 5, Busy: 0, Pending: 1, Available: testIntPtr(4)},
		},
	}
	view := projectTrainView(status, now)
	if view.Schema != "merge-train.observe.train/v1" || view.Target != "main" || view.Cursor != 42 ||
		!view.ObservedAt.Equal(now) || view.Head != "head-1" || view.NextBase != "base-2" {
		t.Fatalf("train view envelope = %+v", view)
	}
	if view.Phase != "paused" {
		t.Errorf("phase = %q, want paused when paused and broken and failed are all set", view.Phase)
	}
	if len(view.Segments) != 6 {
		t.Fatalf("segments = %d, want 6", len(view.Segments))
	}
	wantPhases := map[int64]string{
		1: "queued", 2: "checking", 3: "failed", 4: "ready", 5: "waiting", 6: "blocked",
	}
	for i, segment := range view.Segments {
		if segment.ID != int64(i+1) {
			t.Errorf("segment %d id = %d", i, segment.ID)
		}
		if segment.Position != i+1 {
			t.Errorf("segment %d position = %d, want %d", segment.ID, segment.Position, i+1)
		}
		if segment.Phase != wantPhases[segment.ID] {
			t.Errorf("segment %d phase = %q, want %q", segment.ID, segment.Phase, wantPhases[segment.ID])
		}
	}
	if view.Segments[0].AgeSeconds != 90 {
		t.Errorf("accepted segment age = %d, want 90", view.Segments[0].AgeSeconds)
	}
	if view.Segments[1].AgeSeconds != 0 {
		t.Errorf("future accepted segment age = %d, want clamped 0", view.Segments[1].AgeSeconds)
	}
	if view.Segments[0].Kind != "segment" || view.Segments[0].Branch != "train/main/a" ||
		view.Segments[0].Base != "b" || view.Segments[0].Head != "h1" || view.Segments[0].State != "accepted" ||
		view.Segments[0].Tag != "tag-a" || view.Segments[0].RequestedBy != "alice" ||
		!view.Segments[0].AcceptedAt.Equal(accepted.UTC()) {
		t.Errorf("accepted segment fields = %+v", view.Segments[0])
	}
	if view.Segments[0].Blocker.Reason != "none" || view.Segments[0].Blocker.Detail != nil {
		t.Errorf("accepted blocker = %+v", view.Segments[0].Blocker)
	}
	if view.Segments[1].Blocker.Reason != "waiting_for_check" || !bytes.Equal(view.Segments[1].Blocker.Detail, detail) {
		t.Errorf("checking blocker = %+v, want raw detail", view.Segments[1].Blocker)
	}
	if !bytes.Equal(view.Segments[1].Failure, failure) {
		t.Errorf("segment failure = %s, want raw evidence", view.Segments[1].Failure)
	}
	if view.Segments[0].Failure != nil {
		t.Errorf("segment without failure = %s, want null", view.Segments[0].Failure)
	}
	if view.Breakage == nil || !view.Breakage.Since.Equal(now.Add(-time.Hour)) || view.Breakage.LastPassed != nil ||
		!bytes.Equal(view.Breakage.Failing, failure) {
		t.Errorf("breakage view = %+v", view.Breakage)
	}
	if view.Paused == nil || !view.Paused.Since.Equal(now.Add(-time.Minute)) || view.Paused.Reason != "maintenance" {
		t.Errorf("paused view = %+v", view.Paused)
	}
	if len(view.Resources) != 3 {
		t.Fatalf("resources = %+v, want 3", view.Resources)
	}
	wantPools := []string{"hosted", "arm", "github"}
	wantKinds := []string{"hosted", "self-hosted", "self-hosted"}
	for i, resource := range view.Resources {
		if resource.Pool != wantPools[i] || resource.Kind != wantKinds[i] {
			t.Errorf("resource %d = %+v, want pool %s kind %s", i, resource, wantPools[i], wantKinds[i])
		}
	}
	if hosted := view.Resources[0]; hosted.Online != 0 || hosted.Busy != 0 ||
		hosted.MaxConcurrentJobs == nil || *hosted.MaxConcurrentJobs != 4 ||
		hosted.InProgress != 1 || hosted.Pending != 2 || hosted.Available == nil || *hosted.Available != 1 {
		t.Errorf("hosted resource = %+v", hosted)
	}
	if arm := view.Resources[1]; arm.Online != 5 || arm.Busy != 0 || arm.Pending != 1 ||
		arm.MaxConcurrentJobs != nil || arm.InProgress != 0 || arm.Available == nil || *arm.Available != 4 {
		t.Errorf("self-hosted resource = %+v", arm)
	}

	priorityCases := []struct {
		name   string
		status trainStatus
		want   string
	}{
		{"paused-over-broken", trainStatus{Paused: &trainPaused{}, Broken: &trainBreakage{}}, "paused"},
		{"broken-over-failed", trainStatus{Broken: &trainBreakage{}, Segments: []trainSegment{{State: "failed"}}}, "broken"},
		{"failed-over-running", trainStatus{Segments: []trainSegment{{State: "failed"}, {State: "accepted"}}}, "failed"},
		{"running-with-segments", trainStatus{Segments: []trainSegment{{State: "passed"}}}, "running"},
		{"idle-without-segments", trainStatus{}, "idle"},
	}
	for _, tc := range priorityCases {
		if got := projectTrainView(tc.status, now).Phase; got != tc.want {
			t.Errorf("%s: phase = %q, want %q", tc.name, got, tc.want)
		}
	}

	plain := projectTrainView(trainStatus{Target: "main", ObservedAt: now}, now)
	if plain.Breakage != nil || plain.Paused != nil || plain.Segments == nil || len(plain.Segments) != 0 {
		t.Errorf("plain train view = %+v, want null breakage/paused and empty segments array", plain)
	}
	if plain.Resources == nil || len(plain.Resources) != 0 {
		t.Errorf("plain resources = %#v, want empty array", plain.Resources)
	}
	withLastPassed := projectTrainView(trainStatus{Target: "main", ObservedAt: now, Broken: &trainBreakage{LastPassed: "abc"}}, now)
	if withLastPassed.Breakage == nil || withLastPassed.Breakage.LastPassed == nil || *withLastPassed.Breakage.LastPassed != "abc" {
		t.Errorf("breakage last_passed = %+v, want abc", withLastPassed.Breakage)
	}
}

func testIntPtr(value int) *int {
	return &value
}

// TestCoverageProjectionReports checks report aggregation totals, weighted first-pass, median and breakage sums.
func TestCoverageProjectionReports(t *testing.T) {
	t0 := time.Date(2026, 2, 3, 4, 5, 6, 0, time.UTC)
	closedA := t0.Add(90 * time.Second)
	closedB := t0.Add(30 * time.Second)
	targetA := TargetReport{
		Target: "main",
		Landed: []reportLanded{
			{SegmentID: 1, Base: "b1", Head: "h1", LandedAt: t0, DurationSeconds: 10},
			{SegmentID: 2, Base: "b2", Head: "h2", LandedAt: t0, DurationSeconds: 20},
		},
		Voided: []reportVoided{
			{SegmentID: 3, Reason: "cancelled", ReasonDetail: "c", VoidedAt: t0},
			{SegmentID: 4, Reason: "superseded", ReasonDetail: "s", VoidedAt: t0},
		},
		Checks: reportChecks{Runs: 3, Passed: 2, Failed: 1, MedianRunSeconds: 15},
		Rates: reportRates{FirstPass: testFloatPtr(0.5), FirstPassNumerator: 1, FirstPassDenominator: 2,
			MedianTimeToLandSeconds: 15},
		Breakages: []reportBreakage{
			{Since: t0, Failing: json.RawMessage(`[]`), ClosedAt: &closedA},
			{Since: t0, Failing: json.RawMessage(`[]`)},
		},
		Retries:       1,
		UrgentInserts: 2,
	}
	targetB := TargetReport{
		Target: "release",
		Landed: []reportLanded{{SegmentID: 5, Base: "b3", Head: "h3", LandedAt: t0, DurationSeconds: 30}},
		Voided: []reportVoided{{SegmentID: 6, Reason: "cancelled", ReasonDetail: "c", VoidedAt: t0}, {SegmentID: 7, Reason: "cancelled", ReasonDetail: "c", VoidedAt: t0}},
		Checks: reportChecks{Runs: 2, Passed: 2, Failed: 0, MedianRunSeconds: 10},
		Rates:  reportRates{FirstPass: testFloatPtr(1), FirstPassNumerator: 1, FirstPassDenominator: 1, MedianTimeToLandSeconds: 30},
		Breakages: []reportBreakage{
			{Since: t0, Failing: json.RawMessage(`[]`), ClosedAt: &closedB},
		},
		Retries: 2,
	}
	totals := computeReportTotals([]TargetReport{targetA, targetB})
	if totals.Landed != 3 {
		t.Errorf("landed = %d, want 3", totals.Landed)
	}
	wantVoided := map[string]int{"cancelled": 3, "superseded": 1}
	if len(totals.VoidedByReason) != len(wantVoided) {
		t.Errorf("voided_by_reason = %v, want %v", totals.VoidedByReason, wantVoided)
	}
	for reason, count := range wantVoided {
		if totals.VoidedByReason[reason] != count {
			t.Errorf("voided_by_reason[%q] = %d, want %d", reason, totals.VoidedByReason[reason], count)
		}
	}
	if totals.CheckRuns != 5 || totals.CheckPassed != 4 || totals.CheckFailed != 1 {
		t.Errorf("checks = runs %d passed %d failed %d, want 5/4/1", totals.CheckRuns, totals.CheckPassed, totals.CheckFailed)
	}
	if totals.FirstPassNumerator != 2 || totals.FirstPassDenominator != 3 {
		t.Errorf("first-pass fraction = %d/%d, want 2/3", totals.FirstPassNumerator, totals.FirstPassDenominator)
	}
	if totals.FirstPass == nil || math.Abs(*totals.FirstPass-2.0/3.0) > 1e-12 {
		t.Errorf("first_pass = %v, want weighted 2/3 instead of unweighted 0.75", totals.FirstPass)
	}
	if totals.MedianTimeToLandSeconds != 20 {
		t.Errorf("median_time_to_land_seconds = %d, want 20", totals.MedianTimeToLandSeconds)
	}
	if totals.OpenBreakages != 1 {
		t.Errorf("open_breakages = %d, want 1", totals.OpenBreakages)
	}
	if totals.BreakageSeconds != 120 {
		t.Errorf("breakage_seconds = %d, want 120", totals.BreakageSeconds)
	}
	if totals.Retries != 3 || totals.UrgentInserts != 2 {
		t.Errorf("retries/urgent = %d/%d, want 3/2", totals.Retries, totals.UrgentInserts)
	}

	even := computeReportTotals([]TargetReport{
		{Landed: []reportLanded{{DurationSeconds: 10}, {DurationSeconds: 40}}},
		{Landed: []reportLanded{{DurationSeconds: 20}, {DurationSeconds: 30}}},
	})
	if even.MedianTimeToLandSeconds != 25 {
		t.Errorf("even median = %d, want floor average 25", even.MedianTimeToLandSeconds)
	}
	if even.FirstPass != nil {
		t.Errorf("first_pass = %v with zero denominator, want omitted", *even.FirstPass)
	}
	if even.MedianTimeToLandSeconds != reportMedianSeconds([]int64{40, 10, 30, 20}) {
		t.Error("computeReportTotals median disagrees with reportMedianSeconds")
	}
	if got := reportMedianSeconds(nil); got != 0 {
		t.Errorf("empty median = %d, want 0", got)
	}
	if got := reportMedianSeconds([]int64{50, 10, 30}); got != 30 {
		t.Errorf("odd median = %d, want 30", got)
	}
	negativeClosed := t0.Add(-30 * time.Second)
	negative := computeReportTotals([]TargetReport{{Breakages: []reportBreakage{{Since: t0, ClosedAt: &negativeClosed}}}})
	if negative.BreakageSeconds != 0 {
		t.Errorf("negative breakage seconds = %d, want clamped 0", negative.BreakageSeconds)
	}

	rawPerformance := json.RawMessage(`{"histograms":[],"jobs":[]}`)
	rawHasMore := json.RawMessage(`{"landed":false,"voided":false,"breakages":false}`)
	closed := t0.Add(time.Minute)
	projected := projectTargetReport("main", trainReport{
		Target: "main",
		Landed: []trainLanded{{SegmentID: 9, Base: "b", Head: "h", LandedAt: t0, DurationSeconds: 7}},
		Voided: []trainVoided{{SegmentID: 10, Reason: "cancelled", ReasonDetail: "detail", VoidedAt: t0}},
		Checks: trainChecks{Runs: 4, Passed: 3, Failed: 1, MedianRunSeconds: 9},
		Rates:  trainRates{FirstPass: 0.75, FirstPassNumerator: 3, FirstPassDenominator: 4, MedianTimeToLandSeconds: 11},
		Breakages: []trainBreakage{
			{Since: t0, Failing: json.RawMessage(`[{"check":"unit"}]`), ClosedAt: &closed},
			{Since: t0, Failing: json.RawMessage(`[]`)},
		},
		Retries:       2,
		UrgentInserts: 1,
		Performance:   rawPerformance,
		HasMore:       rawHasMore,
	})
	if projected.Target != "main" || len(projected.Landed) != 1 || projected.Landed[0].DurationSeconds != 7 ||
		projected.Landed[0].SegmentID != 9 || !projected.Landed[0].LandedAt.Equal(t0) {
		t.Errorf("projected landed = %+v", projected.Landed)
	}
	if len(projected.Voided) != 1 || projected.Voided[0].Reason != "cancelled" || projected.Voided[0].ReasonDetail != "detail" {
		t.Errorf("projected voided = %+v", projected.Voided)
	}
	if projected.Checks != (reportChecks{Runs: 4, Passed: 3, Failed: 1, MedianRunSeconds: 9}) {
		t.Errorf("projected checks = %+v", projected.Checks)
	}
	if projected.Rates.FirstPass == nil || *projected.Rates.FirstPass != 0.75 ||
		projected.Rates.FirstPassNumerator != 3 || projected.Rates.FirstPassDenominator != 4 ||
		projected.Rates.MedianTimeToLandSeconds != 11 {
		t.Errorf("projected rates = %+v", projected.Rates)
	}
	if len(projected.Breakages) != 2 || projected.Breakages[0].ClosedAt == nil ||
		!projected.Breakages[0].ClosedAt.Equal(closed) || projected.Breakages[1].ClosedAt != nil {
		t.Errorf("projected breakages = %+v", projected.Breakages)
	}
	if projected.Retries != 2 || projected.UrgentInserts != 1 {
		t.Errorf("projected retries/urgent = %d/%d, want 2/1", projected.Retries, projected.UrgentInserts)
	}
	rawPerformance[0] = '['
	rawHasMore = append(rawHasMore[:0], 'x')
	if string(projected.Performance) != `{"histograms":[],"jobs":[]}` || string(projected.HasMore) != `{"landed":false,"voided":false,"breakages":false}` {
		t.Errorf("projected raw fields were not copied: performance=%s has_more=%s", projected.Performance, projected.HasMore)
	}
	var tagged trainReport
	if err := json.Unmarshal([]byte(`{
		"target": "main",
		"landed": [
			{"segment_id": 9, "tag": "issue-41", "base": "b", "head": "h", "landed_at": "2026-02-03T04:05:06Z", "duration_seconds": 7},
			{"segment_id": 11, "tag": "", "base": "b2", "head": "h2", "landed_at": "2026-02-03T04:05:06Z", "duration_seconds": 8}
		],
		"voided": [
			{"segment_id": 10, "tag": "issue-42", "reason": "cancelled", "reason_detail": "detail", "voided_at": "2026-02-03T04:05:06Z"},
			{"segment_id": 12, "tag": "", "reason": "branch_changed", "reason_detail": "other", "voided_at": "2026-02-03T04:05:06Z"}
		]
	}`), &tagged); err != nil {
		t.Fatalf("decode tagged report: %v", err)
	}
	taggedProjected := projectTargetReport("main", tagged)
	if len(taggedProjected.Landed) != 2 || len(taggedProjected.Voided) != 2 {
		t.Fatalf("tagged projected landed/voided = %d/%d, want 2/2", len(taggedProjected.Landed), len(taggedProjected.Voided))
	}
	requireReportItemTag(t, "projected landed with tag", taggedProjected.Landed[0], "issue-41")
	requireReportItemTag(t, "projected landed with empty tag", taggedProjected.Landed[1], "")
	requireReportItemTag(t, "projected voided with tag", taggedProjected.Voided[0], "issue-42")
	requireReportItemTag(t, "projected voided with empty tag", taggedProjected.Voided[1], "")
	noDenominator := projectTargetReport("main", trainReport{Target: "main", Rates: trainRates{FirstPass: 0.5, FirstPassDenominator: 0}})
	if noDenominator.Rates.FirstPass != nil {
		t.Errorf("first_pass with zero denominator = %v, want nil", *noDenominator.Rates.FirstPass)
	}
	empty := projectTargetReport("main", trainReport{Target: "main"})
	if empty.Landed == nil || len(empty.Landed) != 0 || empty.Voided == nil || len(empty.Voided) != 0 ||
		empty.Breakages == nil || len(empty.Breakages) != 0 {
		t.Errorf("empty projected collections must be empty arrays: %+v", empty)
	}
}

func testFloatPtr(value float64) *float64 {
	return &value
}

type coverageProjectionTrainReader struct {
	config    trainConfig
	configErr error
	statusErr error
}

func (f *coverageProjectionTrainReader) Status(context.Context, string) (trainStatus, *problem.Error, error) {
	if f.statusErr != nil {
		return trainStatus{}, nil, f.statusErr
	}
	return trainStatus{}, nil, nil
}

func (f *coverageProjectionTrainReader) Events(context.Context, string, int64, int, int) (trainEvents, *problem.Error, error) {
	return trainEvents{}, nil, errors.New("unexpected train.events call")
}

func (f *coverageProjectionTrainReader) Report(context.Context, string, *time.Time, int) (trainReport, *problem.Error, error) {
	return trainReport{}, nil, errors.New("unexpected train.report call")
}

func (f *coverageProjectionTrainReader) Config(context.Context) (trainConfig, *problem.Error, error) {
	if f.configErr != nil {
		return trainConfig{}, nil, f.configErr
	}
	return f.config, nil, nil
}

func coverageProjectionMetricsService(reader trainReader, cfg Config) *metricsService {
	recorder, metricsReader := metrics.NewNoop()
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	return newMetricsService(cfg, reader, logger, recorder, metricsReader, newObserveCounters(), nil, projectTrainView,
		func() time.Time { return time.Date(2026, 2, 3, 4, 5, 6, 0, time.UTC) })
}

func coverageProjectionServeMetrics(t *testing.T, service *metricsService) *httptest.ResponseRecorder {
	t.Helper()
	gin.SetMode(gin.TestMode)
	engine := gin.New()
	engine.GET("/api/v1/observe/metrics", metricsOperation.Handle(service.handleMetrics))
	request := httptest.NewRequest(http.MethodGet, "/api/v1/observe/metrics", nil)
	recorder := httptest.NewRecorder()
	engine.ServeHTTP(recorder, request)
	return recorder
}

// TestCoverageProjectionMetricsBranches checks empty-target 200, all-fail 503 and disabled 404 metrics branches.
func TestCoverageProjectionMetricsBranches(t *testing.T) {
	baseCfg := Config{TrainEndpoint: "api", PageSize: 200, ReportWindow: 24 * time.Hour, Metrics: true, MetricsTimeout: time.Second}

	emptyService := coverageProjectionMetricsService(&coverageProjectionTrainReader{config: trainConfig{Targets: []trainConfigTarget{}}}, baseCfg)
	emptyResponse := coverageProjectionServeMetrics(t, emptyService)
	if emptyResponse.Code != http.StatusOK {
		t.Fatalf("empty targets status = %d, want 200, body=%s", emptyResponse.Code, emptyResponse.Body.String())
	}
	if emptyResponse.Body.Len() != 0 {
		t.Errorf("empty targets body = %q, want empty", emptyResponse.Body.String())
	}
	if got := emptyResponse.Header().Get("Content-Type"); got != observeMetricsMediaType {
		t.Errorf("empty targets Content-Type = %q, want %q", got, observeMetricsMediaType)
	}

	failingService := coverageProjectionMetricsService(&coverageProjectionTrainReader{
		config:    trainConfig{Targets: []trainConfigTarget{{Name: "main", Source: "configured"}, {Name: "release", Source: "configured"}}},
		statusErr: errors.New("train dependency unavailable"),
	}, baseCfg)
	failingResponse := coverageProjectionServeMetrics(t, failingService)
	if failingResponse.Code != http.StatusServiceUnavailable {
		t.Fatalf("all-fail status = %d, want 503, body=%s", failingResponse.Code, failingResponse.Body.String())
	}
	failingBody := coverageProjectionDecodePage(t, failingResponse.Body.Bytes())
	if failingBody["type"] != "urn:merge-train:dependency-unavailable" {
		t.Errorf("all-fail problem type = %v, want dependency-unavailable", failingBody["type"])
	}

	disabledCfg := baseCfg
	disabledCfg.Metrics = false
	disabledService := coverageProjectionMetricsService(&coverageProjectionTrainReader{config: trainConfig{}}, disabledCfg)
	disabledResponse := coverageProjectionServeMetrics(t, disabledService)
	if disabledResponse.Code != http.StatusNotFound {
		t.Fatalf("disabled status = %d, want 404, body=%s", disabledResponse.Code, disabledResponse.Body.String())
	}
	disabledBody := coverageProjectionDecodePage(t, disabledResponse.Body.Bytes())
	if disabledBody["type"] != "urn:merge-train:not-found" {
		t.Errorf("disabled problem type = %v, want not-found", disabledBody["type"])
	}

	configFailureService := coverageProjectionMetricsService(&coverageProjectionTrainReader{configErr: errors.New("train.config failed")}, baseCfg)
	configFailureResponse := coverageProjectionServeMetrics(t, configFailureService)
	if configFailureResponse.Code != http.StatusServiceUnavailable {
		t.Fatalf("config failure status = %d, want 503", configFailureResponse.Code)
	}
}
