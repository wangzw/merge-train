package l3

import (
	"context"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/wangzw/merge-train/internal/testkit"
	"github.com/wangzw/merge-train/internal/testkit/mcp"
)

type mcpReconnectRawEvent struct {
	Event testkit.Event
	Raw   json.RawMessage
}

func mcpReconnectAllEventsHTTP(t *testing.T, h *testkit.Harness, target string, since int64, limit int) ([]mcpReconnectRawEvent, int) {
	t.Helper()
	var all []mcpReconnectRawEvent
	cursor := since
	pages := 0
	for {
		page := mcpWatchHTTPEvents(t, h, target, cursor, 0, limit)
		pages++
		if len(page.Events) > limit {
			t.Fatalf("train.events page %d returned %d events, want at most %d", pages, len(page.Events), limit)
		}
		for _, raw := range page.Events {
			event := mcpWatchDecodeRawEvent(t, raw)
			if event.ID <= cursor {
				t.Fatalf("train.events page %d event id %d is not after cursor %d", pages, event.ID, cursor)
			}
			cursor = event.ID
			all = append(all, mcpReconnectRawEvent{Event: event, Raw: raw})
		}
		if page.NextCursor != cursor {
			t.Fatalf("train.events page %d next_cursor = %d, want %d", pages, page.NextCursor, cursor)
		}
		if !page.HasMore {
			return all, pages
		}
		if len(page.Events) == 0 {
			t.Fatalf("train.events page %d reports has_more without events", pages)
		}
		if pages > 100 {
			t.Fatalf("train.events paging did not finish after %d pages", pages)
		}
	}
}

// TestMCPReconnectOverflowTailLoss checks a full watcher buffer ends the stream without silent loss and reconnect reads back the tail.
func TestMCPReconnectOverflowTailLoss(t *testing.T) {
	h := mcpWatchHarness(t)
	h.Start()
	rawConn, rawResponse, rawReader, ready := mcpWatchDialRawSSE(t, h, "main")
	if ready.Cursor != 0 {
		t.Fatalf("slow watcher ready cursor = %d, want 0", ready.Cursor)
	}

	const burst = 400
	requestedBy := "burst-" + strings.Repeat("b", 9000)
	for i := 0; i < burst; i++ {
		reason := fmt.Sprintf("%04d%s", i, strings.Repeat("r", 996))
		kind := "pause"
		if i%2 != 0 {
			kind = "resume"
		}
		status, body := mcpWatchHTTP(t, h, http.MethodPost, "/api/v1/trains/main/"+kind, map[string]any{
			"reason":       reason,
			"requested_by": requestedBy,
		})
		mcpWatchRequireSuccess(t, status, body, fmt.Sprintf("burst %s %d", kind, i))
	}

	frames := mcpWatchDrainRawSSE(t, rawConn, rawResponse, rawReader, testkit.HangTimeout)
	received := make([]mcpReconnectRawEvent, 0, len(frames))
	for i, frame := range frames {
		event := mcpWatchDecodeRawEvent(t, json.RawMessage(frame.Data))
		if i > 0 && event.ID <= received[i-1].Event.ID {
			t.Fatalf("slow watcher frame %d id = %d is not after previous %d", i, event.ID, received[i-1].Event.ID)
		}
		received = append(received, mcpReconnectRawEvent{Event: event, Raw: json.RawMessage(frame.Data)})
	}
	if len(received) >= burst {
		t.Fatalf("slow watcher received all %d events, want overflow to drop tail frames", len(received))
	}
	if len(received) == 0 {
		t.Fatal("slow watcher received no frames before overflow")
	}

	all, pages := mcpReconnectAllEventsHTTP(t, h, "main", ready.Cursor, 50)
	if len(all) != burst {
		t.Fatalf("stored events after ready = %d, want %d", len(all), burst)
	}
	if pages < 2 {
		t.Fatalf("train.events paging returned %d pages for %d events at limit 50, want at least 2", pages, burst)
	}
	for i, item := range received {
		if i >= len(all) {
			t.Fatalf("slow watcher received frame %d beyond %d stored events", i, len(all))
		}
		if item.Event.ID != all[i].Event.ID {
			t.Fatalf("slow watcher frame %d id = %d, want prefix id %d", i, item.Event.ID, all[i].Event.ID)
		}
		if string(item.Raw) != string(all[i].Raw) {
			t.Errorf("slow watcher frame %d data = %s, want %s", i, item.Raw, all[i].Raw)
		}
	}
	if received[len(received)-1].Event.ID == all[len(all)-1].Event.ID {
		t.Fatalf("slow watcher received tail event %d, want tail loss", all[len(all)-1].Event.ID)
	}

	lastReceived := received[len(received)-1].Event.ID
	tail, tailPages := mcpReconnectAllEventsHTTP(t, h, "main", lastReceived, 50)
	if len(tail) != len(all)-len(received) {
		t.Fatalf("tail readback events = %d, want %d (pages=%d)", len(tail), len(all)-len(received), tailPages)
	}
	seen := make(map[int64]int, len(received)+len(tail))
	for _, item := range received {
		seen[item.Event.ID]++
	}
	for i, item := range tail {
		if item.Event.ID <= lastReceived {
			t.Errorf("tail readback event %d id = %d is not after last received %d", i, item.Event.ID, lastReceived)
		}
		if want := all[len(received)+i]; item.Event.ID != want.Event.ID {
			t.Errorf("tail readback event %d id = %d, want %d", i, item.Event.ID, want.Event.ID)
		}
		seen[item.Event.ID]++
		if seen[item.Event.ID] != 1 {
			t.Errorf("tail readback event %d delivered %d times, want once", item.Event.ID, seen[item.Event.ID])
		}
	}
	if tail[len(tail)-1].Event.ID != all[len(all)-1].Event.ID {
		t.Fatalf("tail readback ends at %d, want generated tail %d", tail[len(tail)-1].Event.ID, all[len(all)-1].Event.ID)
	}

	latest := mcpWatchStatus(t, h, "main").Cursor
	if latest != all[len(all)-1].Event.ID {
		t.Fatalf("latest cursor = %d, want last generated event %d", latest, all[len(all)-1].Event.ID)
	}
}

// TestMCPEventStreamReconnectMissedOnce checks reconnecting with the last cursor replays each missed event once in order before live events and train.events returns the same sequence.
func TestMCPEventStreamReconnectMissedOnce(t *testing.T) {
	h := mcpWatchHarness(t)
	h.Start()
	session := mcpEventsConnect(t, h)
	stream := mcpEventsOpen(t, session, mcp.EventsStreamOptions{
		Name:      mcpEventSubscriptionName,
		Arguments: map[string]any{"target": "main"},
	})
	active := mcpEventsExpectActive(t, stream, "0", false)

	mcpWatchPause(t, h, "main", "first-1")
	mcpWatchResume(t, h, "main", "first-2")
	firstCursor := mcpWatchStatus(t, h, "main").Cursor
	if firstCursor <= 0 {
		t.Fatalf("first cursor = %d, want positive", firstCursor)
	}
	firstPage := mcpWatchHTTPEvents(t, h, "main", 0, firstCursor, 100)
	if len(firstPage.Events) != 2 || firstPage.HasMore {
		t.Fatalf("first events = %d (has_more=%v), want 2", len(firstPage.Events), firstPage.HasMore)
	}
	firstFrames := mcpEventsReadUntilEventID(t, stream, strconv.FormatInt(firstCursor, 10), active.SubscriptionID)
	if len(firstFrames) != len(firstPage.Events) {
		t.Fatalf("first subscription delivered %d events, want %d", len(firstFrames), len(firstPage.Events))
	}
	for i, raw := range firstPage.Events {
		mcpEventsRequireFrameMatchesRaw(t, firstFrames[i], raw, active.SubscriptionID, fmt.Sprintf("first event %d", i))
	}
	lastSeen := firstCursor
	if err := stream.Close(); err != nil {
		t.Fatalf("closing first subscription: %v", err)
	}

	mcpWatchPause(t, h, "main", "missed-1")
	mcpWatchResume(t, h, "main", "missed-2")
	mcpWatchPause(t, h, "main", "missed-3")
	mcpWatchResume(t, h, "main", "missed-4")
	latest := mcpWatchStatus(t, h, "main").Cursor
	if latest <= lastSeen {
		t.Fatalf("latest cursor = %d, want after last seen %d", latest, lastSeen)
	}
	missedPage := mcpWatchHTTPEvents(t, h, "main", lastSeen, latest, 100)
	if len(missedPage.Events) != 4 || missedPage.HasMore {
		t.Fatalf("missed events = %d (has_more=%v), want 4", len(missedPage.Events), missedPage.HasMore)
	}

	lastSeenText := strconv.FormatInt(lastSeen, 10)
	reconnect := mcpEventsOpen(t, session, mcp.EventsStreamOptions{
		Name:      mcpEventSubscriptionName,
		Arguments: map[string]any{"target": "main"},
		Cursor:    &lastSeenText,
	})
	reconnectActive := mcpEventsExpectActive(t, reconnect, lastSeenText, false)
	missedFrames := mcpEventsReadUntilEventID(t, reconnect, strconv.FormatInt(latest, 10), reconnectActive.SubscriptionID)
	if len(missedFrames) != len(missedPage.Events) {
		t.Fatalf("reconnected subscription delivered %d missed events, want %d", len(missedFrames), len(missedPage.Events))
	}
	seen := make(map[int64]int, len(missedPage.Events)+1)
	previousID := lastSeen
	receivedIDs := make([]int64, 0, len(missedPage.Events)+1)
	for i, raw := range missedPage.Events {
		event := mcpEventsRequireFrameMatchesRaw(t, missedFrames[i], raw, reconnectActive.SubscriptionID, fmt.Sprintf("missed event %d", i))
		if event.ID <= previousID {
			t.Errorf("missed event %d id = %d is not after previous %d", i, event.ID, previousID)
		}
		if event.ID <= lastSeen {
			t.Errorf("missed event %d id = %d is not after last seen %d", i, event.ID, lastSeen)
		}
		previousID = event.ID
		seen[event.ID]++
		if seen[event.ID] != 1 {
			t.Errorf("missed event %d delivered %d times, want once", event.ID, seen[event.ID])
		}
		receivedIDs = append(receivedIDs, event.ID)
	}

	mcpWatchPause(t, h, "main", "live-after-reconnect")
	liveID := mcpWatchStatus(t, h, "main").Cursor
	if liveID <= latest {
		t.Fatalf("live cursor = %d, want after replayed cursor %d", liveID, latest)
	}
	liveFrame := mcpEventsNextEvent(t, reconnect)
	livePage := mcpWatchHTTPEvents(t, h, "main", latest, liveID, 100)
	if len(livePage.Events) != 1 || livePage.HasMore {
		t.Fatalf("live events = %d (has_more=%v), want 1", len(livePage.Events), livePage.HasMore)
	}
	liveEvent := mcpEventsRequireFrameMatchesRaw(t, liveFrame, livePage.Events[0], reconnectActive.SubscriptionID, "live event after reconnect")
	if liveEvent.ID != liveID || liveEvent.Type != "target_paused" {
		t.Fatalf("live event = %+v, want target_paused id %d", liveEvent, liveID)
	}
	seen[liveID]++
	if seen[liveID] != 1 {
		t.Errorf("live event %d delivered %d times, want once", liveID, seen[liveID])
	}
	receivedIDs = append(receivedIDs, liveID)

	tail, pages := mcpReconnectAllEventsHTTP(t, h, "main", lastSeen, 2)
	if len(tail) != len(receivedIDs) {
		t.Fatalf("train.events tail = %d events, want %d (pages=%d)", len(tail), len(receivedIDs), pages)
	}
	if pages < 2 {
		t.Fatalf("train.events tail pages = %d, want at least 2 at limit 2", pages)
	}
	wantRaw := make([]json.RawMessage, 0, len(missedPage.Events)+1)
	wantRaw = append(wantRaw, missedPage.Events...)
	wantRaw = append(wantRaw, livePage.Events...)
	for i, item := range tail {
		if item.Event.ID <= lastSeen {
			t.Errorf("train.events tail event %d id = %d is not after last seen %d", i, item.Event.ID, lastSeen)
		}
		if item.Event.ID != receivedIDs[i] {
			t.Errorf("train.events tail event %d id = %d, want delivered id %d", i, item.Event.ID, receivedIDs[i])
		}
		if got, want := mcpEventsCanonical(t, item.Raw, "train.events tail raw"), mcpEventsCanonical(t, wantRaw[i], "delivered raw"); got != want {
			t.Errorf("train.events tail event %d payload = %s, want %s", i, got, want)
		}
	}
	for id := range seen {
		if seen[id] != 1 {
			t.Errorf("event %d was delivered %d times, want once", id, seen[id])
		}
	}
	if err := reconnect.Close(); err != nil {
		t.Fatalf("closing reconnected stream: %v", err)
	}
}

// TestMCPEventStreamTrimmedEventAndEventsPages checks an oversized tag is omitted in a trimmed subscription event while train.events pages return the full tag and reconnect still works.
func TestMCPEventStreamTrimmedEventAndEventsPages(t *testing.T) {
	const maxEventBytes = 262144
	h := mcpWatchHarness(t, testkit.WithConfigOverride("mcp.max-event-bytes", maxEventBytes))
	h.Start()
	base, ok := h.Repo().RemoteHead("main")
	if !ok {
		t.Fatal("remote main branch is missing")
	}
	worktree := h.Repo().Worktree("mcp-events-large-trim")
	branch := "train/main/events-large"
	head := mcpEventsNewBranch(t, worktree, branch, "events-large/large.txt", "large\n")
	largeTag := "large-trim-" + strings.Repeat("x", 20*1024)
	submitted := mcpEventsSubmit(t, h, "main", branch, head, base, largeTag)
	if submitted.SegmentID <= 0 || submitted.State != "accepted" {
		t.Fatalf("large submit = %+v, want accepted", submitted)
	}
	mcpWatchPause(t, h, "main", "trimmed-pause")
	mcpWatchResume(t, h, "main", "trimmed-resume")
	latest := mcpWatchStatus(t, h, "main").Cursor

	raws := mcpEventsAllRaw(t, h, "main")
	if len(raws) != 3 {
		t.Fatalf("events before subscription = %d, want 3", len(raws))
	}
	largeEvent, largeRaw := mcpEventsFindRaw(t, raws, "large segment_accepted", func(event testkit.Event) bool {
		return event.Type == "segment_accepted" && event.SegmentID != nil && *event.SegmentID == submitted.SegmentID
	})
	if largeEvent.ID != submitted.Cursor {
		t.Fatalf("large event id = %d, want submit cursor %d", largeEvent.ID, submitted.Cursor)
	}
	if len(largeRaw) <= 16*1024 {
		t.Fatalf("large stored event size = %d, want more than 16 KiB", len(largeRaw))
	}
	if len(largeRaw) >= maxEventBytes {
		t.Fatalf("large stored event size = %d, want below max-event-bytes %d", len(largeRaw), maxEventBytes)
	}
	if tag, _ := largeEvent.Fields["tag"].(string); tag != largeTag {
		t.Fatalf("large stored tag length = %d, want %d", len(tag), len(largeTag))
	}
	if _, present := largeEvent.Fields["details_omitted"]; present {
		t.Fatal("large stored event carries details_omitted, want absent")
	}

	cursor := "0"
	stream := mcpEventsOpen(t, mcpEventsConnect(t, h), mcp.EventsStreamOptions{
		Name:      mcpEventSubscriptionName,
		Arguments: map[string]any{"target": "main"},
		Cursor:    &cursor,
	})
	active := mcpEventsExpectActive(t, stream, "0", false)
	frames := mcpEventsReadUntilEventID(t, stream, strconv.FormatInt(latest, 10), active.SubscriptionID)
	if len(frames) != len(raws) {
		t.Fatalf("subscription delivered %d events, want %d", len(frames), len(raws))
	}
	rawByID := make(map[string]json.RawMessage, len(raws))
	for _, raw := range raws {
		event := mcpWatchDecodeRawEvent(t, raw)
		rawByID[strconv.FormatInt(event.ID, 10)] = raw
	}
	allowedTrimmed := map[string]bool{
		"id": true, "type": true, "at": true, "target": true, "schema_version": true,
		"segment_id": true, "kind": true, "branch": true, "head": true, "reason": true,
		"next_base": true, "landed_at": true, "duration_seconds": true,
		"accepted_failure": true, "fixed_by": true, "details_omitted": true,
	}
	largeDelivered := false
	for i, frame := range frames {
		if frame.SubscriptionID != active.SubscriptionID {
			t.Errorf("trimmed event %d subscription id = %q, want %q", i, frame.SubscriptionID, active.SubscriptionID)
		}
		raw, ok := rawByID[frame.Event.EventID]
		if !ok {
			t.Fatalf("subscription event %d id %q is absent from train.events", i, frame.Event.EventID)
		}
		if frame.Event.EventID == strconv.FormatInt(largeEvent.ID, 10) {
			largeDelivered = true
			if len(frame.Event.Data) >= 16*1024 {
				t.Errorf("trimmed event size = %d, want below 16 KiB", len(frame.Event.Data))
			}
			if frame.Event.Cursor != strconv.FormatInt(largeEvent.ID, 10) {
				t.Errorf("trimmed event cursor = %q, want %d", frame.Event.Cursor, largeEvent.ID)
			}
			decoder := json.NewDecoder(strings.NewReader(string(frame.Event.Data)))
			decoder.UseNumber()
			var payload map[string]any
			if err := decoder.Decode(&payload); err != nil {
				t.Fatalf("decoding trimmed event payload %s: %v", frame.Event.Data, err)
			}
			omitted, ok := payload["details_omitted"].(bool)
			if !ok || !omitted {
				t.Errorf("trimmed event details_omitted = %#v, want true", payload["details_omitted"])
			}
			if _, present := payload["tag"]; present {
				t.Errorf("trimmed event still carries tag: %s", frame.Event.Data)
			}
			for key := range payload {
				if !allowedTrimmed[key] {
					t.Errorf("trimmed event carries disallowed field %q: %s", key, frame.Event.Data)
				}
			}
			for _, required := range []string{"id", "type", "at", "target", "schema_version"} {
				if _, present := payload[required]; !present {
					t.Errorf("trimmed event lacks required field %q: %s", required, frame.Event.Data)
				}
			}
			continue
		}
		mcpEventsRequireFrameMatchesRaw(t, frame, raw, active.SubscriptionID, fmt.Sprintf("trimmed-page event %d", i))
	}
	if !largeDelivered {
		t.Fatal("subscription did not deliver the large segment_accepted event")
	}

	var pages []mcpWatchEventsPage
	var pageRaws []json.RawMessage
	cursorID := int64(0)
	for cursorID < latest {
		page := mcpWatchHTTPEvents(t, h, "main", cursorID, latest, 1)
		if len(page.Events) != 1 {
			t.Fatalf("train.events page %d returned %d events, want 1", len(pages)+1, len(page.Events))
		}
		event := mcpWatchDecodeRawEvent(t, page.Events[0])
		if event.ID <= cursorID {
			t.Fatalf("train.events page %d event id %d is not after cursor %d", len(pages)+1, event.ID, cursorID)
		}
		if page.NextCursor != event.ID {
			t.Fatalf("train.events page %d next_cursor = %d, want %d", len(pages)+1, page.NextCursor, event.ID)
		}
		cursorID = page.NextCursor
		pages = append(pages, page)
		pageRaws = append(pageRaws, page.Events[0])
		if len(pages) > 10 {
			t.Fatalf("train.events paging did not finish after %d pages", len(pages))
		}
	}
	if len(pages) != 3 {
		t.Fatalf("train.events pages = %d, want 3 at limit 1", len(pages))
	}
	if !pages[0].HasMore || !pages[1].HasMore || pages[2].HasMore {
		t.Fatalf("train.events has_more = [%v %v %v], want [true true false]", pages[0].HasMore, pages[1].HasMore, pages[2].HasMore)
	}
	fullEvent := mcpWatchDecodeRawEvent(t, pageRaws[0])
	if fullEvent.ID != largeEvent.ID {
		t.Fatalf("first train.events page event id = %d, want large event %d", fullEvent.ID, largeEvent.ID)
	}
	if tag, _ := fullEvent.Fields["tag"].(string); tag != largeTag {
		t.Fatalf("first train.events page tag length = %d, want %d", len(tag), len(largeTag))
	}
	if _, present := fullEvent.Fields["details_omitted"]; present {
		t.Fatal("first train.events page carries details_omitted, want absent")
	}
	if err := stream.Close(); err != nil {
		t.Fatalf("closing trimmed stream: %v", err)
	}

	reconnectCursor := strconv.FormatInt(latest, 10)
	reconnect := mcpEventsOpen(t, mcpEventsConnect(t, h), mcp.EventsStreamOptions{
		Name:      mcpEventSubscriptionName,
		Arguments: map[string]any{"target": "main"},
		Cursor:    &reconnectCursor,
	})
	reconnectActive := mcpEventsExpectActive(t, reconnect, reconnectCursor, false)
	mcpWatchPause(t, h, "main", "trimmed-after-reconnect")
	liveID := mcpWatchStatus(t, h, "main").Cursor
	if liveID <= latest {
		t.Fatalf("live cursor after trimmed reconnect = %d, want after %d", liveID, latest)
	}
	liveFrame := mcpEventsNextEvent(t, reconnect)
	liveRawEvents := mcpEventsAllRaw(t, h, "main")
	_, liveRaw := mcpEventsFindRawByID(t, liveRawEvents, liveID)
	liveEvent := mcpEventsRequireFrameMatchesRaw(t, liveFrame, liveRaw, reconnectActive.SubscriptionID, "live event after trimmed reconnect")
	if liveEvent.Type != "target_paused" {
		t.Fatalf("live event after trimmed reconnect = %+v, want target_paused", liveEvent)
	}
	if err := reconnect.Close(); err != nil {
		t.Fatalf("closing trimmed reconnect stream: %v", err)
	}
}

// TestMCPEventStreamCursorExpiredAndCleanedPosition checks a cleaned cursor is reported truncated at C, resuming at C is not truncated and old train.events still returns cursor-expired.
func TestMCPEventStreamCursorExpiredAndCleanedPosition(t *testing.T) {
	retention := 30 * 24 * time.Hour
	h := testkit.NewHarness(t,
		testkit.WithTier(testkit.TierL2),
		testkit.WithRepoFixture("linear"),
		testkit.WithClockStart(time.Date(2026, 6, 7, 8, 9, 10, 0, time.UTC)),
		testkit.WithTimeout(testkit.HangTimeout),
		testkit.WithConfigOverride("train.poll-interval", time.Hour),
		testkit.WithConfigOverride("train.event-retention", retention),
		testkit.WithConfigOverride("train.history-retention", retention),
		testkit.WithConfigOverride("train.cleanup-interval", time.Hour),
	)
	h.Start()
	mcpEventsConnect(t, h)
	mcpWatchPause(t, h, "main", "cursor-before-retention")
	lastSeen := mcpWatchStatus(t, h, "main").Cursor
	if lastSeen <= 0 {
		t.Fatalf("first event cursor = %d, want positive", lastSeen)
	}
	mcpWatchResume(t, h, "main", "cursor-missed-before-cleanup")
	latestBeforeCleanup := mcpWatchStatus(t, h, "main").Cursor
	if latestBeforeCleanup <= lastSeen {
		t.Fatalf("latest cursor before cleanup = %d, want after first event %d", latestBeforeCleanup, lastSeen)
	}

	h.Clock().Advance(retention + 24*time.Hour)
	h.WaitCleanup()
	var remaining int
	if err := h.ReadOnlyDB().QueryRow("SELECT COUNT(*) FROM events").Scan(&remaining); err != nil {
		t.Fatalf("counting events after cleanup: %v", err)
	}
	if remaining != 0 {
		t.Fatalf("events after cleanup = %d, want 0", remaining)
	}
	var cleanedEventID, lastCursor int64
	if err := h.ReadOnlyDB().QueryRow("SELECT cleaned_event_id, last_cursor FROM targets WHERE target = ?", "main").Scan(&cleanedEventID, &lastCursor); err != nil {
		t.Fatalf("reading cleaned cursor state: %v", err)
	}
	if cleanedEventID != latestBeforeCleanup || lastCursor != latestBeforeCleanup {
		t.Fatalf("target cleaned_event_id=%d last_cursor=%d, want both %d", cleanedEventID, lastCursor, latestBeforeCleanup)
	}
	C := cleanedEventID

	_, expiredStatus, expiredBody := mcpWatchTryHTTPEvents(h, "main", lastSeen, 0, 10)
	if expiredStatus != http.StatusGone {
		t.Fatalf("train.events with expired since status = %d, want 410; body=%s", expiredStatus, expiredBody)
	}
	var expiredProblem struct {
		Type                  string `json:"type"`
		Status                int    `json:"status"`
		OldestSupportedCursor int64  `json:"oldest_supported_cursor"`
		LatestCursor          int64  `json:"latest_cursor"`
	}
	if err := json.Unmarshal(expiredBody, &expiredProblem); err != nil {
		t.Fatalf("decoding cursor-expired problem %s: %v", expiredBody, err)
	}
	if expiredProblem.Type != "urn:merge-train:cursor-expired" || expiredProblem.Status != http.StatusGone {
		t.Fatalf("cursor-expired problem = %+v, want urn:merge-train:cursor-expired status 410", expiredProblem)
	}
	if expiredProblem.OldestSupportedCursor != C || expiredProblem.LatestCursor != latestBeforeCleanup {
		t.Fatalf("cursor-expired oldest=%d latest=%d, want %d and %d", expiredProblem.OldestSupportedCursor, expiredProblem.LatestCursor, C, latestBeforeCleanup)
	}

	session := mcpEventsConnect(t, h)
	staleText := strconv.FormatInt(lastSeen, 10)
	stale := mcpEventsOpen(t, session, mcp.EventsStreamOptions{
		Name:      mcpEventSubscriptionName,
		Arguments: map[string]any{"target": "main"},
		Cursor:    &staleText,
	})
	staleActive := mcpEventsExpectActive(t, stale, strconv.FormatInt(C, 10), true)

	cText := strconv.FormatInt(C, 10)
	resumeCtx, resumeCancel := context.WithTimeout(context.Background(), mcpWatchOperationTime)
	defer resumeCancel()
	resumed, err := session.OpenEvents(resumeCtx, mcp.EventsStreamOptions{
		Name:      mcpEventSubscriptionName,
		Arguments: map[string]any{"target": "main"},
		Cursor:    &cText,
	})
	if err != nil {
		t.Fatalf("opening subscription at cleaned position %d: %v", C, err)
	}
	t.Cleanup(func() { _ = resumed.Close() })
	resumedActive := mcpEventsExpectActive(t, resumed, cText, false)

	mcpWatchPause(t, h, "main", "cursor-after-cleanup")
	newID := mcpWatchStatus(t, h, "main").Cursor
	if newID <= C {
		t.Fatalf("event after cleanup id = %d, want after %d", newID, C)
	}
	newPage := mcpWatchHTTPEvents(t, h, "main", C, newID, 10)
	if len(newPage.Events) != 1 || newPage.HasMore {
		t.Fatalf("train.events after cleaned position = %d (has_more=%v), want 1", len(newPage.Events), newPage.HasMore)
	}
	newIDText := strconv.FormatInt(newID, 10)
	staleFrames := mcpEventsReadUntilEventID(t, stale, newIDText, staleActive.SubscriptionID)
	if len(staleFrames) != 1 {
		t.Fatalf("stale subscription received %d events after resume, want 1", len(staleFrames))
	}
	staleEvent := mcpEventsRequireFrameMatchesRaw(t, staleFrames[0], newPage.Events[0], staleActive.SubscriptionID, "event after cleaned cursor")
	if staleEvent.ID != newID || staleEvent.Type != "target_paused" {
		t.Fatalf("event after cleaned cursor = %+v, want target_paused id %d", staleEvent, newID)
	}
	resumedFrames := mcpEventsReadUntilEventID(t, resumed, newIDText, resumedActive.SubscriptionID)
	if len(resumedFrames) != 1 {
		t.Fatalf("resumed subscription received %d events, want 1", len(resumedFrames))
	}
	mcpEventsRequireFrameMatchesRaw(t, resumedFrames[0], newPage.Events[0], resumedActive.SubscriptionID, "event after resumed cleaned cursor")
	if err := stale.Close(); err != nil {
		t.Fatalf("closing stale cursor stream: %v", err)
	}
}

// TestMCPEventStreamSlowConsumer checks a blocked raw consumer keeps the service responsive, times out around 30 seconds, logs no ERROR and does not block later subscriptions.
func TestMCPEventStreamSlowConsumer(t *testing.T) {
	h := mcpWatchHarness(t)
	h.Start()
	const burst = 400
	requestedBy := "burst-" + strings.Repeat("b", 9000)
	for i := 0; i < burst; i++ {
		reason := fmt.Sprintf("%04d%s", i, strings.Repeat("r", 996))
		kind := "pause"
		if i%2 != 0 {
			kind = "resume"
		}
		status, body := mcpWatchHTTP(t, h, http.MethodPost, "/api/v1/trains/main/"+kind, map[string]any{
			"reason":       reason,
			"requested_by": requestedBy,
		})
		mcpWatchRequireSuccess(t, status, body, fmt.Sprintf("burst %s %d", kind, i))
	}
	latest := mcpWatchStatus(t, h, "main").Cursor
	if latest < burst {
		t.Fatalf("latest cursor after burst = %d, want at least %d", latest, burst)
	}
	logBaseline := len(mcpEventLogLines(t, h))
	endedBefore := mcpEventLogCount(t, h, "INFO", mcpEventEndedLog)

	slowCursor := "0"
	rawConn, rawResponse, _, active := mcpEventsDialRawStream(t, h, "main", &slowCursor, 4096)
	if active.Cursor != "0" || active.Truncated {
		t.Fatalf("slow consumer active = %+v, want cursor 0 not truncated", active)
	}
	pid := mcpWatchRuntimePID(t, h)
	serverPort := rawConn.RemoteAddr().(*net.TCPAddr).Port
	clientPort := rawConn.LocalAddr().(*net.TCPAddr).Port
	inode, open := mcpWatchServerConnectionInode(t, pid, serverPort, clientPort)
	if !open {
		t.Fatalf("slow consumer connection %d -> %d was not open on the server", serverPort, clientPort)
	}
	t.Cleanup(func() {
		_ = rawResponse.Body.Close()
		_ = rawConn.Close()
	})

	stopStatus := make(chan struct{})
	statusDone := make(chan struct{})
	var stopOnce sync.Once
	var statusMu sync.Mutex
	statusChecks := 0
	var statusFailures []string
	go func() {
		defer close(statusDone)
		ticker := time.NewTicker(200 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-stopStatus:
				return
			case <-ticker.C:
			}
			startedCheck := time.Now()
			code, body, err := mcpWatchDoHTTP(h, http.MethodGet, "/api/v1/trains/main/status", nil)
			elapsed := time.Since(startedCheck)
			statusMu.Lock()
			statusChecks++
			switch {
			case err != nil:
				statusFailures = append(statusFailures, fmt.Sprintf("train.status error: %v", err))
			case code != http.StatusOK:
				statusFailures = append(statusFailures, fmt.Sprintf("train.status code = %d body=%s", code, body))
			case elapsed > 5*time.Second:
				statusFailures = append(statusFailures, fmt.Sprintf("train.status took %s", elapsed))
			default:
				var decoded mcpWatchStatusResponse
				if err := json.Unmarshal(body, &decoded); err != nil || decoded.Target != "main" {
					statusFailures = append(statusFailures, fmt.Sprintf("train.status body = %s (err %v)", body, err))
				}
			}
			statusMu.Unlock()
		}
	}()
	stopStatusPolling := func() {
		stopOnce.Do(func() {
			close(stopStatus)
			<-statusDone
		})
	}
	defer stopStatusPolling()

	started := time.Now()
	mcpWatchRequireServerConnectionClosed(t, pid, inode, 45*time.Second)
	elapsed := time.Since(started)
	stopStatusPolling()
	if elapsed < 20*time.Second || elapsed >= 45*time.Second {
		t.Fatalf("slow consumer subscription ended after %s, want around 30 seconds within 45 seconds", elapsed)
	}
	statusMu.Lock()
	checks := statusChecks
	failures := append([]string(nil), statusFailures...)
	statusMu.Unlock()
	if checks == 0 {
		t.Fatal("train.status was never polled while the slow consumer was blocked")
	}
	if len(failures) > 0 {
		t.Fatalf("train.status failures while slow consumer was blocked:\n%s", strings.Join(failures, "\n"))
	}

	lines := mcpEventLogLines(t, h)
	for _, line := range lines {
		var record mcpEventLogRecord
		if err := json.Unmarshal([]byte(line), &record); err != nil {
			continue
		}
		if strings.EqualFold(record.Level, "ERROR") {
			t.Errorf("daemon.log wrote ERROR during slow consumer: %s", line)
		}
	}
	if got := mcpEventLogCount(t, h, "INFO", mcpEventEndedLog); got <= endedBefore {
		t.Fatalf("slow consumer did not log subscription end: ended=%d, baseline=%d", got, endedBefore)
	}
	foundWriteFailure := false
	for _, line := range lines[min(logBaseline, len(lines)):] {
		var record mcpEventLogRecord
		if err := json.Unmarshal([]byte(line), &record); err != nil {
			continue
		}
		if strings.EqualFold(record.Level, "INFO") && record.Msg == mcpEventEndedLog && record.Reason == "write_failed" {
			foundWriteFailure = true
			break
		}
	}
	if !foundWriteFailure {
		t.Fatalf("daemon.log lacks an INFO subscription end with write_failed after slow consumer; lines:\n%s", strings.Join(lines[min(logBaseline, len(lines)):], "\n"))
	}

	session := mcpEventsConnect(t, h)
	stream := mcpEventsOpen(t, session, mcp.EventsStreamOptions{
		Name:      mcpEventSubscriptionName,
		Arguments: map[string]any{"target": "main"},
	})
	freshActive := mcpEventsReadActive(t, stream)
	if freshActive.Active.Cursor != strconv.FormatInt(latest, 10) || freshActive.Active.Truncated {
		t.Fatalf("fresh active after slow consumer = %+v, want cursor %d not truncated", freshActive.Active, latest)
	}
	mcpWatchPause(t, h, "main", "after-slow-consumer")
	newCursor := mcpWatchStatus(t, h, "main").Cursor
	if newCursor <= latest {
		t.Fatalf("new cursor after slow consumer = %d, want after %d", newCursor, latest)
	}
	frame := mcpEventsNextEvent(t, stream)
	newPage := mcpWatchHTTPEvents(t, h, "main", latest, newCursor, 10)
	if len(newPage.Events) != 1 || newPage.HasMore {
		t.Fatalf("train.events after slow consumer = %d events (has_more=%v), want 1", len(newPage.Events), newPage.HasMore)
	}
	event := mcpEventsRequireFrameMatchesRaw(t, frame, newPage.Events[0], active.SubscriptionID, "event after slow consumer")
	if event.Type != "target_paused" {
		t.Fatalf("event after slow consumer = %+v, want target_paused", event)
	}
	if err := stream.Close(); err != nil {
		t.Fatalf("closing stream after slow consumer: %v", err)
	}
}
