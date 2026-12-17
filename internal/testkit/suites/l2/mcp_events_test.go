package l2

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/merge-train/internal/testkit"
	"github.com/wangzw/merge-train/internal/testkit/mcp"
)

const (
	mcpEventsRefusalTimeout = 10 * time.Second
	mcpEventsOpenedLog      = "mcp: an event subscription has opened"
	mcpEventsEndedLog       = "mcp: an event subscription has ended"
)

func mcpEventsConnect(t *testing.T, h *testkit.Harness) *mcp.Session {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), testkit.HangTimeout)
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
	ctx, cancel := context.WithTimeout(t.Context(), testkit.HangTimeout)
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
	ctx, cancel := context.WithTimeout(t.Context(), testkit.HangTimeout)
	defer cancel()
	frame, err := stream.Next(ctx)
	if err != nil {
		t.Fatalf("Next: %v", err)
	}
	return frame
}

func mcpEventsExpectEOF(t *testing.T, stream *mcp.EventStream) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	if _, err := stream.Next(ctx); !errors.Is(err, io.EOF) {
		t.Fatalf("Next after final result = %v, want io.EOF", err)
	}
}

func mcpEventsExpectActive(t *testing.T, stream *mcp.EventStream, wantCursor string, wantTruncated bool) mcp.EventFrame {
	t.Helper()
	frame := mcpEventsNext(t, stream)
	if frame.Kind != mcp.EventFrameActive || frame.Active == nil {
		t.Fatalf("first frame = %+v, want active frame", frame)
	}
	if frame.SubscriptionID == "" {
		t.Fatal("active frame has an empty subscription id")
	}
	if frame.Active.Cursor != wantCursor {
		t.Errorf("active cursor = %q, want %q", frame.Active.Cursor, wantCursor)
	}
	if frame.Active.Truncated != wantTruncated {
		t.Errorf("active truncated = %v, want %v", frame.Active.Truncated, wantTruncated)
	}
	if frame.Active.HeartbeatMs <= 0 {
		t.Errorf("active heartbeatMs = %d, want positive", frame.Active.HeartbeatMs)
	}
	return frame
}

func mcpEventsRequireEventFrame(t *testing.T, stream *mcp.EventStream) mcp.EventFrame {
	t.Helper()
	frame := mcpEventsNext(t, stream)
	if frame.Kind != mcp.EventFrameEvent || frame.Event == nil {
		t.Fatalf("frame = %+v, want an event frame", frame)
	}
	if frame.SubscriptionID == "" {
		t.Fatal("event frame has an empty subscription id")
	}
	return frame
}

func mcpEventsDecodePayload(t *testing.T, frame mcp.EventFrame, label string) map[string]any {
	t.Helper()
	if frame.Event == nil {
		t.Fatalf("%s frame has no Event", label)
	}
	return entryEquivalenceDecode(t, frame.Event.Data, label+" event data")
}

func mcpEventsOpenRefusal(t *testing.T, session *mcp.Session, opts mcp.EventsStreamOptions, wantStatus int, wantCode int64) *mcp.EventsRefusalError {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), mcpEventsRefusalTimeout)
	defer cancel()
	stream, err := session.OpenEvents(ctx, opts)
	if stream != nil {
		t.Errorf("OpenEvents returned stream %#v, want refusal", stream)
		_ = stream.Close()
	}
	if err == nil {
		t.Fatal("OpenEvents returned no error, want refusal")
	}
	var refusal *mcp.EventsRefusalError
	if !errors.As(err, &refusal) {
		t.Fatalf("OpenEvents error = %T %v, want *EventsRefusalError", err, err)
	}
	if refusal.HTTPStatus != wantStatus {
		t.Errorf("refusal HTTPStatus = %d, want %d", refusal.HTTPStatus, wantStatus)
	}
	if refusal.JSONRPCError.Code != wantCode {
		t.Errorf("refusal JSON-RPC code = %d, want %d", refusal.JSONRPCError.Code, wantCode)
	}
	if strings.TrimSpace(refusal.JSONRPCError.Message) == "" {
		t.Error("refusal message is empty")
	}
	return refusal
}

func mcpEventsTrainEvents(t *testing.T, h *testkit.Harness, target string) []map[string]any {
	t.Helper()
	status, _, body := frDo(t, h, http.MethodGet, frTargetPath(target, "/events?since=0&limit=1000"), "")
	if status != http.StatusOK {
		t.Fatalf("GET train.events(%s) status = %d, body=%s", target, status, body)
	}
	document := frDecodeMap(t, body)
	rawEvents, ok := document["events"].([]any)
	if !ok {
		t.Fatalf("train.events(%s) events = %#v, want array", target, document["events"])
	}
	events := make([]map[string]any, 0, len(rawEvents))
	for _, item := range rawEvents {
		event, ok := item.(map[string]any)
		if !ok {
			t.Fatalf("train.events(%s) event = %#v, want object", target, item)
		}
		events = append(events, event)
	}
	return events
}

func mcpEventsIntValue(value any) (int64, bool) {
	switch typed := value.(type) {
	case json.Number:
		parsed, err := typed.Int64()
		return parsed, err == nil
	case float64:
		return int64(typed), typed == float64(int64(typed))
	case int64:
		return typed, true
	case int:
		return int64(typed), true
	default:
		return 0, false
	}
}

func mcpEventsIntField(t *testing.T, object map[string]any, key string) int64 {
	t.Helper()
	value, ok := object[key]
	if !ok {
		t.Fatalf("event field %q is missing in %#v", key, object)
	}
	parsed, ok := mcpEventsIntValue(value)
	if !ok {
		t.Fatalf("event field %q = %#v, want integer", key, value)
	}
	return parsed
}

func mcpEventsStringField(t *testing.T, object map[string]any, key string) string {
	t.Helper()
	value, ok := object[key]
	if !ok {
		t.Fatalf("event field %q is missing in %#v", key, object)
	}
	text, ok := value.(string)
	if !ok {
		t.Fatalf("event field %q = %#v, want string", key, value)
	}
	return text
}

func mcpEventsEventIDString(t *testing.T, event map[string]any) string {
	t.Helper()
	return strconv.FormatInt(mcpEventsIntField(t, event, "id"), 10)
}

func mcpEventsEventAt(t *testing.T, event map[string]any) time.Time {
	t.Helper()
	text := mcpEventsStringField(t, event, "at")
	parsed, err := time.Parse(time.RFC3339Nano, text)
	if err != nil {
		t.Fatalf("parsing event at %q: %v", text, err)
	}
	return parsed.UTC()
}

func mcpEventsEventsOfType(t *testing.T, events []map[string]any, typ string) []map[string]any {
	t.Helper()
	var out []map[string]any
	for _, event := range events {
		if event["type"] == typ {
			out = append(out, event)
		}
	}
	return out
}

func mcpEventsLastEventOfType(t *testing.T, events []map[string]any, typ string) map[string]any {
	t.Helper()
	matching := mcpEventsEventsOfType(t, events, typ)
	if len(matching) == 0 {
		t.Fatalf("train.events has no %s event: %v", typ, events)
	}
	return matching[len(matching)-1]
}

func mcpEventsFindSegmentEvent(t *testing.T, events []map[string]any, typ string, segmentID int64) map[string]any {
	t.Helper()
	for _, event := range events {
		if event["type"] != typ {
			continue
		}
		id, ok := mcpEventsIntValue(event["segment_id"])
		if ok && id == segmentID {
			return event
		}
	}
	t.Fatalf("train.events has no %s event for segment %d: %v", typ, segmentID, events)
	return nil
}

func mcpEventsEventRawJSON(t *testing.T, event map[string]any) []byte {
	t.Helper()
	raw, err := json.Marshal(event)
	if err != nil {
		t.Fatalf("encoding train.events event: %v", err)
	}
	return raw
}

func mcpEventsAssertEventPayload(t *testing.T, frame mcp.EventFrame, event map[string]any, label string) {
	t.Helper()
	if frame.Event == nil {
		t.Fatalf("%s frame has no Event", label)
	}
	got := entryEquivalenceCanonical(t, frame.Event.Data, label+" frame data")
	want := entryEquivalenceCanonical(t, mcpEventsEventRawJSON(t, event), label+" train.events event")
	if got != want {
		t.Errorf("%s event payload = %s, train.events = %s", label, got, want)
	}
}

func mcpEventsCountRows(t *testing.T, h *testkit.Harness, query string, args ...any) int64 {
	t.Helper()
	var count int64
	if err := h.ReadOnlyDB().QueryRow(query, args...).Scan(&count); err != nil {
		t.Fatalf("query %q args %v: %v", query, args, err)
	}
	return count
}

func mcpEventsTargetRow(t *testing.T, h *testkit.Harness, target string) (targetHead, nextBase, lastLanded string, invalidAt sql.NullTime, found bool) {
	t.Helper()
	err := h.ReadOnlyDB().QueryRow(
		"SELECT target_head, next_base, last_landed_head, invalid_at FROM targets WHERE repo = ? AND target = ?",
		"example/project", target,
	).Scan(&targetHead, &nextBase, &lastLanded, &invalidAt)
	if errors.Is(err, sql.ErrNoRows) {
		return "", "", "", sql.NullTime{}, false
	}
	if err != nil {
		t.Fatalf("reading target %q row: %v", target, err)
	}
	return targetHead, nextBase, lastLanded, invalidAt, true
}

func mcpEventsLogCount(t *testing.T, h *testkit.Harness, msg string) int {
	t.Helper()
	count := 0
	for _, line := range cancelLogLines(t, h) {
		var record cancelLogRecord
		if err := json.Unmarshal([]byte(line), &record); err != nil {
			t.Fatalf("decoding log line %q: %v", line, err)
		}
		if record.Level == "INFO" && record.Msg == msg {
			count++
		}
	}
	return count
}

func mcpEventsWaitLogAtLeast(t *testing.T, h *testkit.Harness, msg string, want int) {
	t.Helper()
	h.Eventually(testkit.HangTimeout, func() bool {
		return mcpEventsLogCount(t, h, msg) >= want
	})
}

func mcpEventsRequireProblem(t *testing.T, status int, headers http.Header, body []byte, wantStatus int) map[string]any {
	t.Helper()
	if status != wantStatus {
		t.Fatalf("status = %d, want %d, body=%s", status, wantStatus, body)
	}
	if contentType := headers.Get("Content-Type"); !strings.HasPrefix(contentType, "application/problem+json") {
		t.Errorf("Content-Type = %q, want application/problem+json", contentType)
	}
	document := frDecodeMap(t, body)
	if typ, _ := document["type"].(string); !strings.HasPrefix(typ, "urn:merge-train:") {
		t.Errorf("problem type = %q, want a urn:merge-train type", typ)
	}
	if got, ok := mcpEventsIntValue(document["status"]); !ok || got != int64(wantStatus) {
		t.Errorf("problem status = %#v, want %d", document["status"], wantStatus)
	}
	return document
}

// TestMCPEventsOpenActiveAndLiveEvent checks an uncursored subscription starts at
// the current cursor, does not replay older events and receives a live event.
func TestMCPEventsOpenActiveAndLiveEvent(t *testing.T) {
	h := frStartHarness(t)
	frStatus(t, h, "main")
	frPause(t, h, "main", "baseline")
	baseline := mcpEventsLastEventOfType(t, mcpEventsTrainEvents(t, h, "main"), "target_paused")
	baselineID := mcpEventsIntField(t, baseline, "id")
	status := frStatus(t, h, "main")
	if status.Cursor != baselineID {
		t.Fatalf("train.status cursor = %d, want baseline event id %d", status.Cursor, baselineID)
	}

	session := mcpEventsConnect(t, h)
	stream := mcpEventsOpen(t, session, mcp.EventsStreamOptions{
		Name:      "train.event",
		Arguments: map[string]any{"target": "main"},
	})
	active := mcpEventsExpectActive(t, stream, strconv.FormatInt(status.Cursor, 10), false)

	frResume(t, h, "main")
	events := mcpEventsTrainEvents(t, h, "main")
	live := mcpEventsLastEventOfType(t, events, "target_resumed")
	if got := mcpEventsIntField(t, live, "schema_version"); got != 1 {
		t.Errorf("event schema_version = %d, want 1", got)
	}
	liveID := mcpEventsIntField(t, live, "id")
	if liveID <= baselineID {
		t.Fatalf("live event id = %d, want greater than baseline id %d", liveID, baselineID)
	}
	liveIDText := mcpEventsEventIDString(t, live)

	frame := mcpEventsRequireEventFrame(t, stream)
	if frame.SubscriptionID != active.SubscriptionID {
		t.Errorf("event subscription id = %q, want %q", frame.SubscriptionID, active.SubscriptionID)
	}
	if frame.Event.Name != "train.event" {
		t.Errorf("event name = %q, want train.event", frame.Event.Name)
	}
	if frame.Event.EventID != liveIDText {
		t.Errorf("eventId = %q, want %q", frame.Event.EventID, liveIDText)
	}
	if frame.Event.Cursor != liveIDText {
		t.Errorf("event cursor = %q, want %q", frame.Event.Cursor, liveIDText)
	}
	at := mcpEventsEventAt(t, live)
	parsedTimestamp, err := time.Parse(time.RFC3339Nano, frame.Event.Timestamp)
	if err != nil {
		t.Fatalf("parsing frame timestamp %q: %v", frame.Event.Timestamp, err)
	}
	if !parsedTimestamp.Equal(at) || parsedTimestamp.Location() != time.UTC {
		t.Errorf("event timestamp = %q, want UTC time %v", frame.Event.Timestamp, at)
	}
	if want := at.UTC().Format(time.RFC3339Nano); frame.Event.Timestamp != want {
		t.Errorf("event timestamp = %q, want %q", frame.Event.Timestamp, want)
	}
	mcpEventsAssertEventPayload(t, frame, live, "live event")
}

// TestMCPEventsArgumentFilters checks types and segment_id filtering advance the cursor past filtered events.
func TestMCPEventsArgumentFilters(t *testing.T) {
	t.Run("types filter", func(t *testing.T) {
		h := frStartHarness(t)
		frStatus(t, h, "main")
		frPause(t, h, "main", "first")
		frResume(t, h, "main")
		frPause(t, h, "main", "second")
		events := mcpEventsTrainEvents(t, h, "main")
		pauses := mcpEventsEventsOfType(t, events, "target_paused")
		if len(pauses) != 2 {
			t.Fatalf("train.events target_paused count = %d, want 2: %v", len(pauses), events)
		}
		p1, p2 := pauses[0], pauses[1]
		resumed := mcpEventsLastEventOfType(t, events, "target_resumed")
		p1ID := mcpEventsIntField(t, p1, "id")
		resumedID := mcpEventsIntField(t, resumed, "id")
		p2ID := mcpEventsIntField(t, p2, "id")
		if !(p1ID < resumedID && resumedID < p2ID) {
			t.Fatalf("event ids = P1 %d, R %d, P2 %d, want P1 < R < P2", p1ID, resumedID, p2ID)
		}
		p1Text := mcpEventsEventIDString(t, p1)
		p2Text := mcpEventsEventIDString(t, p2)
		resumedText := mcpEventsEventIDString(t, resumed)

		session := mcpEventsConnect(t, h)
		cursor := "0"
		stream := mcpEventsOpen(t, session, mcp.EventsStreamOptions{
			Name:      "train.event",
			Arguments: map[string]any{"target": "main", "types": []string{"target_paused"}},
			Cursor:    &cursor,
		})
		mcpEventsExpectActive(t, stream, "0", false)

		var got []mcp.EventFrame
		for {
			frame := mcpEventsRequireEventFrame(t, stream)
			payload := mcpEventsDecodePayload(t, frame, "type-filtered event")
			if payload["type"] != "target_paused" {
				t.Errorf("event type = %v, want target_paused", payload["type"])
			}
			got = append(got, frame)
			if frame.Event.EventID == p2Text {
				break
			}
			if len(got) > 10 {
				t.Fatalf("type-filtered stream did not reach P2 %s: %+v", p2Text, got)
			}
		}
		if len(got) != 2 {
			t.Fatalf("type-filtered events = %d, want 2", len(got))
		}
		if got[0].Event.EventID != p1Text {
			t.Errorf("first filtered eventId = %q, want %q", got[0].Event.EventID, p1Text)
		}
		if got[1].Event.EventID != p2Text {
			t.Errorf("second filtered eventId = %q, want %q", got[1].Event.EventID, p2Text)
		}
		if got[1].Event.Cursor != p2Text {
			t.Errorf("second event cursor = %q, want %q", got[1].Event.Cursor, p2Text)
		}
		for _, frame := range got {
			if frame.Event.EventID == resumedText {
				t.Errorf("type-filtered stream delivered filtered target_resumed event %s", resumedText)
			}
		}
	})

	t.Run("segment filter", func(t *testing.T) {
		h := frStartHarness(t)
		base := frPrepareTarget(t, h, "main")
		wt := h.Repo().Worktree("mcp-events-segment-filter")
		branchA := "train/main/events-filter-a"
		branchB := "train/main/events-filter-b"
		headA := wt.Commit(branchA, map[string]string{"filter/a.txt": "a\n"})
		wt.Push(branchA)
		segmentA := frSubmitSegment(t, h, "main", branchA, headA, base, "filter-a")
		headB := wt.Commit(branchB, map[string]string{"filter/b.txt": "b\n"})
		wt.Push(branchB)
		segmentB := frSubmitSegment(t, h, "main", branchB, headB, headA, "filter-b")
		frPostOK(t, h, http.MethodPost, fmt.Sprintf("/api/v1/trains/segments/%d/cancel", segmentA), map[string]any{
			"requested_by": "ops",
			"reason":       "filter-cancel",
		})

		events := mcpEventsTrainEvents(t, h, "main")
		a1 := mcpEventsFindSegmentEvent(t, events, "segment_accepted", segmentA)
		b1 := mcpEventsFindSegmentEvent(t, events, "segment_accepted", segmentB)
		a2 := mcpEventsFindSegmentEvent(t, events, "segment_voided", segmentA)
		a1ID := mcpEventsIntField(t, a1, "id")
		b1ID := mcpEventsIntField(t, b1, "id")
		a2ID := mcpEventsIntField(t, a2, "id")
		if !(a1ID < b1ID && b1ID < a2ID) {
			t.Fatalf("event ids = A1 %d, B1 %d, A2 %d, want A1 < B1 < A2", a1ID, b1ID, a2ID)
		}
		a1Text := mcpEventsEventIDString(t, a1)
		b1Text := mcpEventsEventIDString(t, b1)
		a2Text := mcpEventsEventIDString(t, a2)

		session := mcpEventsConnect(t, h)
		cursor := "0"
		stream := mcpEventsOpen(t, session, mcp.EventsStreamOptions{
			Name:      "train.event",
			Arguments: map[string]any{"target": "main", "segment_id": segmentA},
			Cursor:    &cursor,
		})
		mcpEventsExpectActive(t, stream, "0", false)

		var receivedIDs []string
		for {
			frame := mcpEventsRequireEventFrame(t, stream)
			payload := mcpEventsDecodePayload(t, frame, "segment-filtered event")
			segmentID, ok := mcpEventsIntValue(payload["segment_id"])
			if !ok || segmentID != segmentA {
				t.Errorf("segment-filtered event segment_id = %#v, want %d (payload %v)", payload["segment_id"], segmentA, payload)
			}
			receivedIDs = append(receivedIDs, frame.Event.EventID)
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
		seen := make(map[string]bool, len(receivedIDs))
		for _, id := range receivedIDs {
			if seen[id] {
				t.Errorf("segment-filtered stream repeated event %s", id)
			}
			seen[id] = true
		}
		if !seen[a1Text] {
			t.Errorf("segment-filtered stream lacked A1 %s: %v", a1Text, receivedIDs)
		}
		if !seen[a2Text] {
			t.Errorf("segment-filtered stream lacked A2 %s: %v", a2Text, receivedIDs)
		}
		if seen[b1Text] {
			t.Errorf("segment-filtered stream delivered B1 %s: %v", b1Text, receivedIDs)
		}
		if a2ID <= b1ID {
			t.Errorf("A2 id %d does not skip B1 id %d", a2ID, b1ID)
		}
	})
}

// TestMCPEventsCursorReplayAndReconnect checks replay from zero, reconnect from the last cursor and live delivery.
func TestMCPEventsCursorReplayAndReconnect(t *testing.T) {
	h := frStartHarness(t)
	frStatus(t, h, "main")
	frPause(t, h, "main", "e1")
	frResume(t, h, "main")
	events := mcpEventsTrainEvents(t, h, "main")
	e1 := mcpEventsLastEventOfType(t, events, "target_paused")
	e2 := mcpEventsLastEventOfType(t, events, "target_resumed")
	e1Text := mcpEventsEventIDString(t, e1)
	e2Text := mcpEventsEventIDString(t, e2)

	endedBefore := mcpEventsLogCount(t, h, mcpEventsEndedLog)
	session := mcpEventsConnect(t, h)
	zero := "0"
	stream := mcpEventsOpen(t, session, mcp.EventsStreamOptions{
		Name:      "train.event",
		Arguments: map[string]any{"target": "main"},
		Cursor:    &zero,
	})
	active := mcpEventsExpectActive(t, stream, "0", false)
	first := mcpEventsRequireEventFrame(t, stream)
	if first.Event.EventID != e1Text || first.Event.Cursor != e1Text {
		t.Errorf("first replayed event = id %q cursor %q, want %s", first.Event.EventID, first.Event.Cursor, e1Text)
	}
	mcpEventsAssertEventPayload(t, first, e1, "E1")
	second := mcpEventsRequireEventFrame(t, stream)
	if second.Event.EventID != e2Text || second.Event.Cursor != e2Text {
		t.Errorf("second replayed event = id %q cursor %q, want %s", second.Event.EventID, second.Event.Cursor, e2Text)
	}
	mcpEventsAssertEventPayload(t, second, e2, "E2")
	if first.SubscriptionID != active.SubscriptionID || second.SubscriptionID != active.SubscriptionID {
		t.Errorf("replayed frames subscriptions = %q/%q, want %q", first.SubscriptionID, second.SubscriptionID, active.SubscriptionID)
	}
	if err := stream.Close(); err != nil {
		t.Fatalf("stream.Close: %v", err)
	}
	mcpEventsWaitLogAtLeast(t, h, mcpEventsEndedLog, endedBefore+1)

	frPause(t, h, "main", "e3")
	events = mcpEventsTrainEvents(t, h, "main")
	e3 := mcpEventsLastEventOfType(t, events, "target_paused")
	e3ID := mcpEventsIntField(t, e3, "id")
	e2ID := mcpEventsIntField(t, e2, "id")
	if e3ID <= e2ID {
		t.Fatalf("E3 id = %d, want greater than E2 id %d", e3ID, e2ID)
	}
	e3Text := mcpEventsEventIDString(t, e3)

	reconnectCursor := e2Text
	stream2 := mcpEventsOpen(t, session, mcp.EventsStreamOptions{
		Name:      "train.event",
		Arguments: map[string]any{"target": "main"},
		Cursor:    &reconnectCursor,
	})
	mcpEventsExpectActive(t, stream2, e2Text, false)
	third := mcpEventsRequireEventFrame(t, stream2)
	if third.Event.EventID != e3Text || third.Event.Cursor != e3Text {
		t.Errorf("reconnected first event = id %q cursor %q, want %s", third.Event.EventID, third.Event.Cursor, e3Text)
	}
	mcpEventsAssertEventPayload(t, third, e3, "E3")

	frResume(t, h, "main")
	events = mcpEventsTrainEvents(t, h, "main")
	e4 := mcpEventsLastEventOfType(t, events, "target_resumed")
	e4ID := mcpEventsIntField(t, e4, "id")
	if e4ID <= e3ID {
		t.Fatalf("E4 id = %d, want greater than E3 id %d", e4ID, e3ID)
	}
	e4Text := mcpEventsEventIDString(t, e4)
	fourth := mcpEventsRequireEventFrame(t, stream2)
	if fourth.Event.EventID != e4Text || fourth.Event.Cursor != e4Text {
		t.Errorf("live reconnected event = id %q cursor %q, want %s", fourth.Event.EventID, fourth.Event.Cursor, e4Text)
	}
	mcpEventsAssertEventPayload(t, fourth, e4, "E4")
	if err := stream2.Close(); err != nil {
		t.Fatalf("stream2.Close: %v", err)
	}
	mcpEventsWaitLogAtLeast(t, h, mcpEventsEndedLog, endedBefore+2)

	frPause(t, h, "main", "e5")
	frResume(t, h, "main")
	events = mcpEventsTrainEvents(t, h, "main")
	pauses := mcpEventsEventsOfType(t, events, "target_paused")
	resumes := mcpEventsEventsOfType(t, events, "target_resumed")
	if len(pauses) != 3 || len(resumes) != 3 {
		t.Fatalf("event counts after next batch = %d pauses, %d resumes, want 3 and 3", len(pauses), len(resumes))
	}
	e5 := pauses[2]
	e6 := resumes[2]
	e4Cursor := e4Text
	stream3 := mcpEventsOpen(t, session, mcp.EventsStreamOptions{
		Name:      "train.event",
		Arguments: map[string]any{"target": "main"},
		Cursor:    &e4Cursor,
	})
	mcpEventsExpectActive(t, stream3, e4Text, false)
	for _, want := range []map[string]any{e5, e6} {
		frame := mcpEventsRequireEventFrame(t, stream3)
		if frame.Event.EventID != mcpEventsEventIDString(t, want) {
			t.Errorf("next batch eventId = %q, want %q", frame.Event.EventID, mcpEventsEventIDString(t, want))
		}
		mcpEventsAssertEventPayload(t, frame, want, "next batch event")
	}
}

// TestMCPEventsMaxAgeTruncated checks maxAgeMs truncation with the injected virtual clock anchored to real time.
func TestMCPEventsMaxAgeTruncated(t *testing.T) {
	t.Run("all events older than max age", func(t *testing.T) {
		T := time.Now().UTC().Add(-20 * time.Second)
		h := frStartHarness(t, testkit.WithClockStart(T))
		frStatus(t, h, "main")
		frPause(t, h, "main", "e1")
		h.Clock().Advance(time.Second)
		frResume(t, h, "main")
		h.Clock().Advance(19 * time.Second)

		events := mcpEventsTrainEvents(t, h, "main")
		e1 := mcpEventsLastEventOfType(t, events, "target_paused")
		e2 := mcpEventsLastEventOfType(t, events, "target_resumed")
		if e1ID := mcpEventsIntField(t, e1, "id"); e1ID != 1 {
			t.Fatalf("E1 id = %d, want 1", e1ID)
		}
		if e2ID := mcpEventsIntField(t, e2, "id"); e2ID != 2 {
			t.Fatalf("E2 id = %d, want 2", e2ID)
		}

		session := mcpEventsConnect(t, h)
		cursor := "0"
		maxAge := int64(1000)
		stream := mcpEventsOpen(t, session, mcp.EventsStreamOptions{
			Name:      "train.event",
			Arguments: map[string]any{"target": "main"},
			Cursor:    &cursor,
			MaxAgeMs:  &maxAge,
		})
		mcpEventsExpectActive(t, stream, "2", true)

		h.Clock().Advance(5 * time.Second)
		frPause(t, h, "main", "e3")
		events = mcpEventsTrainEvents(t, h, "main")
		e3 := mcpEventsLastEventOfType(t, events, "target_paused")
		e3Text := mcpEventsEventIDString(t, e3)
		if e3ID := mcpEventsIntField(t, e3, "id"); e3ID != 3 {
			t.Fatalf("E3 id = %d, want 3", e3ID)
		}
		frame := mcpEventsRequireEventFrame(t, stream)
		if frame.Event.EventID != e3Text || frame.Event.Cursor != e3Text {
			t.Errorf("event after max-age truncation = id %q cursor %q, want %s", frame.Event.EventID, frame.Event.Cursor, e3Text)
		}
		mcpEventsAssertEventPayload(t, frame, e3, "E3")
	})

	t.Run("only older events truncated", func(t *testing.T) {
		T := time.Now().UTC().Add(-20 * time.Second)
		h := frStartHarness(t, testkit.WithClockStart(T))
		frStatus(t, h, "main")
		frPause(t, h, "main", "e1")
		h.Clock().Advance(10 * time.Second)
		frResume(t, h, "main")
		h.Clock().Advance(10 * time.Second)

		events := mcpEventsTrainEvents(t, h, "main")
		e1 := mcpEventsLastEventOfType(t, events, "target_paused")
		e2 := mcpEventsLastEventOfType(t, events, "target_resumed")
		if e1ID := mcpEventsIntField(t, e1, "id"); e1ID != 1 {
			t.Fatalf("E1 id = %d, want 1", e1ID)
		}
		if e2ID := mcpEventsIntField(t, e2, "id"); e2ID != 2 {
			t.Fatalf("E2 id = %d, want 2", e2ID)
		}

		session := mcpEventsConnect(t, h)
		cursor := "0"
		maxAge := int64(15000)
		stream := mcpEventsOpen(t, session, mcp.EventsStreamOptions{
			Name:      "train.event",
			Arguments: map[string]any{"target": "main"},
			Cursor:    &cursor,
			MaxAgeMs:  &maxAge,
		})
		mcpEventsExpectActive(t, stream, "1", true)

		frame := mcpEventsRequireEventFrame(t, stream)
		e2Text := mcpEventsEventIDString(t, e2)
		if frame.Event.EventID != e2Text || frame.Event.Cursor != e2Text {
			t.Errorf("event after partial max-age truncation = id %q cursor %q, want %s", frame.Event.EventID, frame.Event.Cursor, e2Text)
		}
		mcpEventsAssertEventPayload(t, frame, e2, "E2")
	})
}

// TestMCPEventsUnknownAndAheadCursor checks unknown, malformed and ahead cursors truncate to zero and known cursors resume.
func TestMCPEventsUnknownAndAheadCursor(t *testing.T) {
	h := frStartHarness(t)
	frStatus(t, h, "main")
	frPause(t, h, "main", "e1")
	frResume(t, h, "main")
	events := mcpEventsTrainEvents(t, h, "main")
	e1 := mcpEventsLastEventOfType(t, events, "target_paused")
	e2 := mcpEventsLastEventOfType(t, events, "target_resumed")
	e1Text := mcpEventsEventIDString(t, e1)
	e2Text := mcpEventsEventIDString(t, e2)
	session := mcpEventsConnect(t, h)

	unknown := []string{"abc", "00", "-1", "", "3", "999"}
	for _, cursorValue := range unknown {
		t.Run("truncated cursor "+strconv.Quote(cursorValue), func(t *testing.T) {
			cursor := cursorValue
			stream := mcpEventsOpen(t, session, mcp.EventsStreamOptions{
				Name:      "train.event",
				Arguments: map[string]any{"target": "main"},
				Cursor:    &cursor,
			})
			mcpEventsExpectActive(t, stream, "0", true)
			for _, want := range []map[string]any{e1, e2} {
				frame := mcpEventsRequireEventFrame(t, stream)
				if frame.Event.EventID != mcpEventsEventIDString(t, want) {
					t.Errorf("replayed eventId = %q, want %q", frame.Event.EventID, mcpEventsEventIDString(t, want))
				}
				mcpEventsAssertEventPayload(t, frame, want, "replayed event")
			}
			if err := stream.Close(); err != nil {
				t.Fatalf("stream.Close: %v", err)
			}
		})
	}

	t.Run("known cursor zero", func(t *testing.T) {
		cursor := "0"
		stream := mcpEventsOpen(t, session, mcp.EventsStreamOptions{
			Name:      "train.event",
			Arguments: map[string]any{"target": "main"},
			Cursor:    &cursor,
		})
		mcpEventsExpectActive(t, stream, "0", false)
		first := mcpEventsRequireEventFrame(t, stream)
		if first.Event.EventID != e1Text {
			t.Errorf("first eventId = %q, want %q", first.Event.EventID, e1Text)
		}
		second := mcpEventsRequireEventFrame(t, stream)
		if second.Event.EventID != e2Text {
			t.Errorf("second eventId = %q, want %q", second.Event.EventID, e2Text)
		}
		if err := stream.Close(); err != nil {
			t.Fatalf("stream.Close: %v", err)
		}
	})

	t.Run("known cursor one", func(t *testing.T) {
		cursor := e1Text
		stream := mcpEventsOpen(t, session, mcp.EventsStreamOptions{
			Name:      "train.event",
			Arguments: map[string]any{"target": "main"},
			Cursor:    &cursor,
		})
		mcpEventsExpectActive(t, stream, e1Text, false)
		frame := mcpEventsRequireEventFrame(t, stream)
		if frame.Event.EventID != e2Text {
			t.Errorf("first eventId after cursor %s = %q, want %q", e1Text, frame.Event.EventID, e2Text)
		}
		mcpEventsAssertEventPayload(t, frame, e2, "event after cursor one")
		if err := stream.Close(); err != nil {
			t.Fatalf("stream.Close: %v", err)
		}
	})

	t.Run("known cursor two", func(t *testing.T) {
		stream := mcpEventsOpen(t, session, mcp.EventsStreamOptions{
			Name:      "train.event",
			Arguments: map[string]any{"target": "main"},
			Cursor:    &e2Text,
		})
		mcpEventsExpectActive(t, stream, e2Text, false)

		frPause(t, h, "main", "e3")
		events := mcpEventsTrainEvents(t, h, "main")
		e3 := mcpEventsLastEventOfType(t, events, "target_paused")
		e3Text := mcpEventsEventIDString(t, e3)
		frame := mcpEventsRequireEventFrame(t, stream)
		if frame.Event.EventID != e3Text {
			t.Errorf("first eventId after cursor %s = %q, want %q", e2Text, frame.Event.EventID, e3Text)
		}
		mcpEventsAssertEventPayload(t, frame, e3, "event after cursor two")
		if err := stream.Close(); err != nil {
			t.Fatalf("stream.Close: %v", err)
		}
	})
}

// TestMCPEventsInvalidArgumentsBeforeGuard checks schema and source-invalid arguments are refused before Guard or GitHub access.
func TestMCPEventsInvalidArgumentsBeforeGuard(t *testing.T) {
	h := frStartHarness(t, testkit.WithConfigOverride("train.allowed-targets", []string{"main", "integ/*"}))
	session := mcpEventsConnect(t, h)
	beforeRequests := len(h.GitHub().Requests())
	beforeTargets := mcpEventsCountRows(t, h, "SELECT COUNT(*) FROM targets")

	cases := []struct {
		name string
		args map[string]any
	}{
		{name: "missing target", args: map[string]any{}},
		{name: "undeclared argument", args: map[string]any{"target": "integ~unregistered", "extra": true}},
		{name: "segment id zero", args: map[string]any{"target": "main", "segment_id": 0}},
		{name: "empty types", args: map[string]any{"target": "main", "types": []any{}}},
		{name: "duplicate types", args: map[string]any{"target": "main", "types": []any{"target_paused", "target_paused"}}},
		{name: "unknown event type", args: map[string]any{"target": "main", "types": []any{"unknown_event"}}},
		{name: "empty target", args: map[string]any{"target": ""}},
		{name: "dot target", args: map[string]any{"target": "."}},
		{name: "dot dot target", args: map[string]any{"target": ".."}},
		{name: "slash target", args: map[string]any{"target": "integ/release-1"}},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			requestsBefore := len(h.GitHub().Requests())
			targetsBefore := mcpEventsCountRows(t, h, "SELECT COUNT(*) FROM targets")
			mcpEventsOpenRefusal(t, session, mcp.EventsStreamOptions{
				Name:      "train.event",
				Arguments: testCase.args,
			}, http.StatusBadRequest, -32602)
			if got := len(h.GitHub().Requests()); got != requestsBefore {
				t.Errorf("GitHub requests changed from %d to %d for invalid arguments", requestsBefore, got)
			}
			if got := mcpEventsCountRows(t, h, "SELECT COUNT(*) FROM targets"); got != targetsBefore {
				t.Errorf("targets rows changed from %d to %d for invalid arguments", targetsBefore, got)
			}
		})
	}
	if got := len(h.GitHub().Requests()); got != beforeRequests {
		t.Errorf("GitHub requests changed from %d to %d during invalid argument cases", beforeRequests, got)
	}
	if got := mcpEventsCountRows(t, h, "SELECT COUNT(*) FROM targets"); got != beforeTargets {
		t.Errorf("targets rows changed from %d to %d during invalid argument cases", beforeTargets, got)
	}
}

// TestMCPEventsDisallowedAndMissingTarget checks Guard refusal codes and that neither refusal opens a source.
func TestMCPEventsDisallowedAndMissingTarget(t *testing.T) {
	h := frStartHarness(t, testkit.WithConfigOverride("train.allowed-targets", []string{"main", "integ/*"}))
	session := mcpEventsConnect(t, h)
	openedBefore := mcpEventsLogCount(t, h, mcpEventsOpenedLog)

	requestsBefore := len(h.GitHub().Requests())
	mcpEventsOpenRefusal(t, session, mcp.EventsStreamOptions{
		Name:      "train.event",
		Arguments: map[string]any{"target": "forbidden"},
	}, http.StatusBadRequest, -32602)
	if got := len(h.GitHub().Requests()); got != requestsBefore {
		t.Errorf("disallowed target reached GitHub: requests %d -> %d", requestsBefore, got)
	}

	missingBefore := len(h.GitHub().Requests())
	mcpEventsOpenRefusal(t, session, mcp.EventsStreamOptions{
		Name:      "train.event",
		Arguments: map[string]any{"target": "integ~missing"},
	}, http.StatusOK, -32024)
	missingRequests := h.GitHub().Requests()[missingBefore:]
	if len(missingRequests) != 1 {
		t.Errorf("missing allowed target GitHub requests = %d, want 1 branch head read: %+v", len(missingRequests), missingRequests)
	} else if missingRequests[0].Method != http.MethodGet || !strings.Contains(missingRequests[0].Route, "git/ref/heads") {
		t.Errorf("missing allowed target GitHub request = %s %s (%s), want a branch head read",
			missingRequests[0].Method, missingRequests[0].Path, missingRequests[0].Route)
	}
	if got := mcpEventsLogCount(t, h, mcpEventsOpenedLog); got != openedBefore {
		t.Errorf("refused subscriptions logged %d opened records, want %d", got, openedBefore)
	}
}

// TestMCPEventsAutoRegistersTarget checks the Guard's train.status replay registers a new target before active arrives.
func TestMCPEventsAutoRegistersTarget(t *testing.T) {
	h := frStartHarness(t, testkit.WithConfigOverride("train.allowed-targets", []string{"main", "integ/*"}))
	wt := h.Repo().Worktree("mcp-events-autoregister")
	head := wt.Commit("integ/release-1", map[string]string{"release.txt": "release\n"})
	wt.Push("integ/release-1")
	if count := mcpEventsCountRows(t, h, "SELECT COUNT(*) FROM targets WHERE target = ?", "integ/release-1"); count != 0 {
		t.Fatalf("target integ/release-1 already registered: %d rows", count)
	}

	session := mcpEventsConnect(t, h)
	beforeRequests := len(h.GitHub().Requests())
	stream := mcpEventsOpen(t, session, mcp.EventsStreamOptions{
		Name:      "train.event",
		Arguments: map[string]any{"target": "integ~release-1"},
	})
	active := mcpEventsExpectActive(t, stream, "0", false)
	requestsAfterOpen := h.GitHub().Requests()
	newRequests := requestsAfterOpen[beforeRequests:]
	if len(newRequests) != 1 {
		t.Fatalf("subscription GitHub requests = %d, want 1 branch head read: %+v", len(newRequests), newRequests)
	}
	if newRequests[0].Method != http.MethodGet || !strings.Contains(newRequests[0].Route, "git/ref/heads") {
		t.Errorf("subscription GitHub request = %s %s (%s), want a branch head read",
			newRequests[0].Method, newRequests[0].Path, newRequests[0].Route)
	}

	targetHead, nextBase, lastLanded, invalidAt, found := mcpEventsTargetRow(t, h, "integ/release-1")
	if !found {
		t.Fatal("targets row for integ/release-1 was not inserted before active")
	}
	if targetHead != head || nextBase != head || lastLanded != head {
		t.Errorf("target integ/release-1 = target_head %q next_base %q last_landed_head %q, want all %q",
			targetHead, nextBase, lastLanded, head)
	}
	if invalidAt.Valid {
		t.Errorf("target integ/release-1 invalid_at = %v, want null", invalidAt.Time)
	}

	frPause(t, h, "integ/release-1", "autoreg")
	frame := mcpEventsRequireEventFrame(t, stream)
	payload := mcpEventsDecodePayload(t, frame, "auto-registered target event")
	if frame.SubscriptionID != active.SubscriptionID {
		t.Errorf("event subscription id = %q, want %q", frame.SubscriptionID, active.SubscriptionID)
	}
	if payload["type"] != "target_paused" || payload["target"] != "integ/release-1" {
		t.Errorf("auto-registered event = %v, want target_paused for integ/release-1", payload)
	}
	if got := len(h.GitHub().Requests()); got != len(requestsAfterOpen) {
		t.Errorf("event delivery added %d GitHub requests, want 0", got-len(requestsAfterOpen))
	}
}

// TestMCPEventsTargetRemoved checks a removed target ends its subscription and later opens are refused.
func TestMCPEventsTargetRemoved(t *testing.T) {
	h := frStartHarness(t)
	frStatus(t, h, "main")
	mainHead := h.Repo().Head("main")
	session := mcpEventsConnect(t, h)
	stream := mcpEventsOpen(t, session, mcp.EventsStreamOptions{
		Name:      "train.event",
		Arguments: map[string]any{"target": "main"},
	})
	active := mcpEventsExpectActive(t, stream, "0", false)

	h.Repo().DeleteBranch("main")
	code, _, syncBody := frDoJSON(t, h, http.MethodPost, "/api/v1/trains/main/sync", nil)
	if code != http.StatusNotFound {
		t.Fatalf("sync after deleting main status = %d, want 404, body=%s", code, syncBody)
	}

	missingFrame := mcpEventsRequireEventFrame(t, stream)
	if missingFrame.SubscriptionID != active.SubscriptionID {
		t.Errorf("target_missing subscription id = %q, want %q", missingFrame.SubscriptionID, active.SubscriptionID)
	}
	missing := mcpEventsDecodePayload(t, missingFrame, "target_missing")
	if missing["type"] != "target_missing" {
		t.Errorf("target_missing event type = %v, want target_missing", missing["type"])
	}
	if missing["last_head"] != mainHead {
		t.Errorf("target_missing last_head = %v, want %s", missing["last_head"], mainHead)
	}
	if voided, ok := missing["voided_segments"].([]any); !ok || len(voided) != 0 {
		t.Errorf("target_missing voided_segments = %v, want empty array", missing["voided_segments"])
	}

	terminated := mcpEventsNext(t, stream)
	if terminated.Kind != mcp.EventFrameTerminated || terminated.Error == nil {
		t.Fatalf("frame after target_missing = %+v, want terminated frame", terminated)
	}
	if terminated.Error.Code != -32023 {
		t.Errorf("terminated error code = %d, want -32023", terminated.Error.Code)
	}
	result := mcpEventsNext(t, stream)
	if result.Kind != mcp.EventFrameResult || result.Result == nil {
		t.Fatalf("frame after terminated = %+v, want final result", result)
	}
	if result.Result.ResultType != "complete" {
		t.Errorf("final result type = %q, want complete", result.Result.ResultType)
	}
	mcpEventsExpectEOF(t, stream)

	status, _, body := frDo(t, h, http.MethodGet, "/api/v1/trains/main/status", "")
	if status != http.StatusNotFound {
		t.Errorf("train.status after target removal = %d, want 404, body=%s", status, body)
	}
	mcpEventsOpenRefusal(t, session, mcp.EventsStreamOptions{
		Name:      "train.event",
		Arguments: map[string]any{"target": "main"},
	}, http.StatusOK, -32024)
}

// TestMCPEventsHTTPWatchRemains checks the HTTP watch SSE route remains alongside events/stream.
func TestMCPEventsHTTPWatchRemains(t *testing.T) {
	h := frStartHarness(t, testkit.WithConfigOverride("train.allowed-targets", []string{"main", "integ/*"}))
	sse := entryEquivalenceOpenSSE(t, h, "/api/v1/trains/main/watch")
	readyFrame := sse.next(t)
	if readyFrame.Event != "message" {
		t.Errorf("watch SSE event name = %q, want message", readyFrame.Event)
	}
	ready := entryEquivalenceDecode(t, []byte(readyFrame.Data), "HTTP watch ready")
	if ready["type"] != "ready" || ready["target"] != "main" {
		t.Fatalf("HTTP watch ready = %v, want type ready and target main", ready)
	}
	readyCursor, ok := ready["cursor"].(json.Number)
	if !ok {
		t.Fatalf("HTTP watch ready cursor = %#v, want number", ready["cursor"])
	}

	session := mcpEventsConnect(t, h)
	stream := mcpEventsOpen(t, session, mcp.EventsStreamOptions{
		Name:      "train.event",
		Arguments: map[string]any{"target": "main"},
	})
	mcpEventsExpectActive(t, stream, readyCursor.String(), false)

	frPause(t, h, "main", "watch-compare")
	watchFrame := sse.next(t)
	if watchFrame.Event != "message" {
		t.Errorf("watch event name = %q, want message", watchFrame.Event)
	}
	watchPayloadRaw := []byte(watchFrame.Data)
	watchPayload := entryEquivalenceDecode(t, watchPayloadRaw, "HTTP watch event")
	if watchPayload["type"] != "target_paused" {
		t.Errorf("HTTP watch event type = %v, want target_paused", watchPayload["type"])
	}
	eventFrame := mcpEventsRequireEventFrame(t, stream)
	mcpPayload := mcpEventsDecodePayload(t, eventFrame, "MCP watch comparison")
	if mcpPayload["type"] != "target_paused" {
		t.Errorf("MCP event type = %v, want target_paused", mcpPayload["type"])
	}
	if got, want := entryEquivalenceCanonical(t, watchPayloadRaw, "HTTP watch payload"), entryEquivalenceCanonical(t, eventFrame.Event.Data, "MCP event payload"); got != want {
		t.Errorf("HTTP watch payload = %s, MCP event payload = %s", got, want)
	}

	disallowedStatus, disallowedHeaders, disallowedBody := frDo(t, h, http.MethodGet, "/api/v1/trains/forbidden/watch", "")
	mcpEventsRequireProblem(t, disallowedStatus, disallowedHeaders, disallowedBody, http.StatusBadRequest)
	missingStatus, missingHeaders, missingBody := frDo(t, h, http.MethodGet, "/api/v1/trains/integ~missing/watch", "")
	mcpEventsRequireProblem(t, missingStatus, missingHeaders, missingBody, http.StatusNotFound)
}

// TestMCPEventsToolsListOmitsWatch checks train.watch is absent from tools/list and tools.json and is an unknown tool.
func TestMCPEventsToolsListOmitsWatch(t *testing.T) {
	root := contractManifestModuleRoot(t)
	manifestBytes, err := readFileContractManifest(root)
	if err != nil {
		t.Fatalf("reading tools.json: %v", err)
	}
	var manifest contractManifestFile
	if err := json.Unmarshal(manifestBytes, &manifest); err != nil {
		t.Fatalf("decoding tools.json: %v", err)
	}
	manifestNames := make(map[string]bool, len(manifest.Tools))
	for _, tool := range manifest.Tools {
		if tool.Name == "train.watch" {
			t.Errorf("tools.json contains train.watch")
		}
		manifestNames[tool.Name] = true
	}

	h := frStartHarness(t)
	session := mcpEventsConnect(t, h)
	ctx, cancel := context.WithTimeout(t.Context(), testkit.HangTimeout)
	defer cancel()
	listed, err := session.ListTools(ctx)
	if err != nil {
		t.Fatalf("ListTools: %v", err)
	}
	if len(listed) != len(manifest.Tools) {
		t.Errorf("tools/list returned %d tools, tools.json has %d", len(listed), len(manifest.Tools))
	}
	listedNames := make(map[string]bool, len(listed))
	for _, tool := range listed {
		if tool.Name == "train.watch" {
			t.Errorf("tools/list contains train.watch")
		}
		if listedNames[tool.Name] {
			t.Errorf("tools/list repeats tool %q", tool.Name)
		}
		listedNames[tool.Name] = true
		if !manifestNames[tool.Name] {
			t.Errorf("tools/list advertises %q absent from tools.json", tool.Name)
		}
	}
	for name := range manifestNames {
		if !listedNames[name] {
			t.Errorf("tools/list lacks manifest tool %q", name)
		}
	}

	result, err := session.Call(ctx, "train.watch", map[string]any{"target": "main"})
	if err == nil {
		t.Fatalf("calling train.watch returned a tool result %+v, want a protocol error", result)
	}
	if result != nil {
		t.Errorf("calling train.watch returned result with error: %+v, %v", result, err)
	}
	if want := `unknown tool "train.watch"`; !strings.Contains(err.Error(), want) {
		t.Errorf("train.watch error = %v, want unknown tool protocol error", err)
	}
	if strings.Contains(err.Error(), "urn:merge-train:") {
		t.Errorf("train.watch error carries a merge-train problem URN: %v", err)
	}
}

func readFileContractManifest(root string) ([]byte, error) {
	return os.ReadFile(filepath.Join(root, "internal", "train", "mcp", "tools.json"))
}
