package l3

import (
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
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

// TestMCPReconnectReadbackHasMoreAndLastSeenDedup checks reconnect readback pages missed events and deduplicates last_seen.
func TestMCPReconnectReadbackHasMoreAndLastSeenDedup(t *testing.T) {
	h := mcpWatchHarness(t)
	h.Start()
	session := mcpWatchConnect(t, h, mcp.ConnectOptions{ProtocolVersion: mcpWatchProtocol})

	firstToken := "mcp-watch-readback-first"
	stream, ready := mcpWatchOpen(t, session, "main", firstToken)
	if ready.Cursor != 0 {
		t.Fatalf("first ready cursor = %d, want 0", ready.Cursor)
	}
	mcpWatchPause(t, h, "main", "pre-disconnect-1")
	mcpWatchResume(t, h, "main", "pre-disconnect-2")
	disconnectCursor := mcpWatchStatus(t, h, "main").Cursor
	firstEvents := mcpWatchReadUntilID(t, stream, firstToken, disconnectCursor, mcpWatchOperationTime)
	if len(firstEvents) != 2 {
		t.Fatalf("events before disconnect = %d, want 2", len(firstEvents))
	}
	lastSeen := firstEvents[len(firstEvents)-1].Event.ID
	if lastSeen != disconnectCursor {
		t.Fatalf("last_seen = %d, want cursor %d", lastSeen, disconnectCursor)
	}
	if err := stream.Close(); err != nil {
		t.Fatalf("closing first watch stream: %v", err)
	}

	mcpWatchPause(t, h, "main", "missed-1")
	mcpWatchResume(t, h, "main", "missed-2")
	mcpWatchPause(t, h, "main", "missed-3")
	mcpWatchResume(t, h, "main", "missed-4")
	latest := mcpWatchStatus(t, h, "main").Cursor
	if latest <= lastSeen {
		t.Fatalf("latest cursor = %d, want after last_seen %d", latest, lastSeen)
	}

	reconnectToken := "mcp-watch-readback-reconnect"
	reconnectStream, reconnectReady := mcpWatchOpen(t, session, "main", reconnectToken)
	if reconnectReady.Cursor != latest {
		t.Fatalf("reconnect ready cursor = %d, want latest %d", reconnectReady.Cursor, latest)
	}

	const pageLimit = 2
	var readback []json.RawMessage
	var readbackEvents []testkit.Event
	cursor := lastSeen
	pages := 0
	for {
		page, result := mcpWatchMCPEvents(t, session, "main", cursor, reconnectReady.Cursor, pageLimit)
		if result.IsError {
			t.Fatalf("train.events page %d error: %s", pages+1, result.Content[0])
		}
		pages++
		if len(page.Events) > pageLimit {
			t.Fatalf("train.events page %d returned %d events, want at most %d", pages, len(page.Events), pageLimit)
		}
		for _, raw := range page.Events {
			event := mcpWatchDecodeRawEvent(t, raw)
			if event.ID <= cursor {
				t.Fatalf("train.events page %d returned event %d at or before cursor %d", pages, event.ID, cursor)
			}
			if event.ID > reconnectReady.Cursor {
				t.Fatalf("train.events page %d returned event %d past baseline %d", pages, event.ID, reconnectReady.Cursor)
			}
			cursor = event.ID
			readback = append(readback, raw)
			readbackEvents = append(readbackEvents, event)
		}
		if page.NextCursor != cursor {
			t.Fatalf("train.events page %d next_cursor = %d, want %d", pages, page.NextCursor, cursor)
		}
		if !page.HasMore {
			break
		}
		if len(page.Events) == 0 {
			t.Fatalf("train.events page %d reports has_more without events", pages)
		}
		if pages > 10 {
			t.Fatalf("train.events readback did not finish after %d pages", pages)
		}
	}
	if pages != 2 {
		t.Fatalf("readback pages = %d, want 2 for 4 missed events at limit %d", pages, pageLimit)
	}
	if cursor != latest {
		t.Fatalf("readback final cursor = %d, want %d", cursor, latest)
	}
	expectedPage := mcpWatchHTTPEvents(t, h, "main", lastSeen, latest, 100)
	if len(readback) != len(expectedPage.Events) || len(readbackEvents) != 4 {
		t.Fatalf("readback events = %d, want %d", len(readback), len(expectedPage.Events))
	}
	seenIDs := make(map[int64]int, len(readbackEvents))
	for i, raw := range readback {
		event := readbackEvents[i]
		if event.ID != mcpWatchDecodeRawEvent(t, expectedPage.Events[i]).ID {
			t.Errorf("readback event %d id = %d, want %d", i, event.ID, mcpWatchDecodeRawEvent(t, expectedPage.Events[i]).ID)
		}
		if string(raw) != string(expectedPage.Events[i]) {
			t.Errorf("readback event %d raw = %s, want %s", i, raw, expectedPage.Events[i])
		}
		if event.ID <= lastSeen {
			t.Errorf("readback event %d id %d is not after last_seen %d", i, event.ID, lastSeen)
		}
		seenIDs[event.ID]++
		if seenIDs[event.ID] != 1 {
			t.Errorf("readback event %d delivered %d times, want once", event.ID, seenIDs[event.ID])
		}
	}

	mcpWatchPause(t, h, "main", "after-reconnect")
	newCursor := mcpWatchStatus(t, h, "main").Cursor
	if newCursor <= reconnectReady.Cursor {
		t.Fatalf("new cursor = %d, want after reconnect baseline %d", newCursor, reconnectReady.Cursor)
	}
	pushed := mcpWatchReadUntilID(t, reconnectStream, reconnectToken, newCursor, mcpWatchOperationTime)
	if len(pushed) != 1 || pushed[0].Event.ID != newCursor || pushed[0].Event.Type != "target_paused" {
		t.Fatalf("new event after reconnect = %+v, want only target_paused id %d (missed events must not be pushed)", pushed, newCursor)
	}
	if seenIDs[newCursor] != 0 {
		t.Fatalf("new event %d duplicated readback", newCursor)
	}

	nextPage, nextResult := mcpWatchMCPEvents(t, session, "main", reconnectReady.Cursor, newCursor, 10)
	if nextResult.IsError {
		t.Fatalf("train.events after reconnect error: %s", nextResult.Content[0])
	}
	if len(nextPage.Events) != 1 || nextPage.HasMore || nextPage.NextCursor != newCursor {
		t.Fatalf("readback after reconnect = %d events has_more=%v next=%d, want one event %d", len(nextPage.Events), nextPage.HasMore, nextPage.NextCursor, newCursor)
	}
	if event := mcpWatchDecodeRawEvent(t, nextPage.Events[0]); event.ID != newCursor || event.Type != "target_paused" {
		t.Fatalf("readback after reconnect event = %+v, want target_paused id %d", event, newCursor)
	}
	if err := reconnectStream.Close(); err != nil {
		t.Fatalf("closing reconnected watch stream: %v", err)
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
	session := mcpWatchConnect(t, h, mcp.ConnectOptions{ProtocolVersion: mcpWatchProtocol})
	token := "mcp-watch-overflow-reconnect"
	reconnectStream, reconnectReady := mcpWatchOpen(t, session, "main", token)
	if reconnectReady.Cursor != latest {
		t.Fatalf("overflow reconnect ready cursor = %d, want latest %d", reconnectReady.Cursor, latest)
	}
	mcpWatchPause(t, h, "main", "after-overflow-reconnect")
	newCursor := mcpWatchStatus(t, h, "main").Cursor
	if newCursor <= latest {
		t.Fatalf("new cursor after reconnect = %d, want after %d", newCursor, latest)
	}
	pushed := mcpWatchReadUntilID(t, reconnectStream, token, newCursor, mcpWatchOperationTime)
	if len(pushed) != 1 || pushed[0].Event.ID != newCursor || pushed[0].Event.Type != "target_paused" {
		t.Fatalf("reconnected watch received %+v, want only target_paused id %d", pushed, newCursor)
	}
	if err := reconnectStream.Close(); err != nil {
		t.Fatalf("closing reconnected overflow watch: %v", err)
	}
}

// TestMCPReconnectMaxEventBytesErrorAndEventsPages checks an oversized push event errors while train.events pages supply it.
func TestMCPReconnectMaxEventBytesErrorAndEventsPages(t *testing.T) {
	const (
		maxEventBytes = 262144
		targetEvent   = 262132
	)
	h := mcpWatchHarness(t, testkit.WithConfigOverride("mcp.max-event-bytes", maxEventBytes))
	h.Start()
	base, ok := h.Repo().RemoteHead("main")
	if !ok {
		t.Fatal("remote main branch is missing")
	}
	worktree := h.Repo().Worktree("mcp-watch-large-event")
	probeBranch := "train/main/probe1"
	largeBranch := "train/main/large1"
	if len(probeBranch) != len(largeBranch) {
		t.Fatalf("probe branch length %d, want large branch length %d", len(probeBranch), len(largeBranch))
	}
	probeHead := mcpWatchNewBranch(t, h, worktree, probeBranch, "large/probe.txt", "probe\n")
	probeTag := strings.Repeat("p", 32)
	probeResponse := mcpWatchSubmit(t, h, "main", probeBranch, probeHead, base, probeTag)
	if probeResponse.SegmentID == 0 {
		t.Fatalf("probe submit response = %+v, want segment id", probeResponse)
	}
	probePage := mcpWatchHTTPEvents(t, h, "main", 0, probeResponse.Cursor, 10)
	if len(probePage.Events) != 1 {
		t.Fatalf("probe events = %d, want 1", len(probePage.Events))
	}
	probeEvent := mcpWatchDecodeRawEvent(t, probePage.Events[0])
	if probeEvent.Type != "segment_accepted" {
		t.Fatalf("probe event type = %q, want segment_accepted", probeEvent.Type)
	}
	// Choose the large tag length so the event JSON sits in the window whose SSE frame exceeds max-event-bytes.
	largeTagLen := len(probeTag) + targetEvent - len(probePage.Events[0])
	if largeTagLen <= 0 || largeTagLen > targetEvent {
		t.Fatalf("computed large tag length %d from probe size %d", largeTagLen, len(probePage.Events[0]))
	}
	largeHead := mcpWatchNewBranch(t, h, worktree, largeBranch, "large/large.txt", "large\n")

	session := mcpWatchConnect(t, h, mcp.ConnectOptions{ProtocolVersion: mcpWatchProtocol})
	token := "mcp-watch-max-event"
	stream, ready := mcpWatchOpen(t, session, "main", token)
	if ready.Cursor != probeResponse.Cursor {
		t.Fatalf("watch ready cursor = %d, want probe cursor %d", ready.Cursor, probeResponse.Cursor)
	}
	largeResponse := mcpWatchSubmit(t, h, "main", largeBranch, largeHead, probeHead, strings.Repeat("x", largeTagLen))
	if largeResponse.Cursor <= probeResponse.Cursor {
		t.Fatalf("large submit cursor = %d, want after probe cursor %d", largeResponse.Cursor, probeResponse.Cursor)
	}
	wantErr := fmt.Sprintf("an SSE event in the replay response exceeds the max-event-bytes limit of %d bytes", maxEventBytes)
	pushErr := mcpWatchExpectError(t, stream, mcpWatchOperationTime)
	if pushErr.Error() != wantErr {
		t.Fatalf("oversized push error = %q, want %q", pushErr.Error(), wantErr)
	}
	if err := stream.Close(); err != nil {
		t.Fatalf("closing oversized watch stream: %v", err)
	}

	mcpWatchPause(t, h, "main", "after-large-1")
	mcpWatchResume(t, h, "main", "after-large-2")
	latest := mcpWatchStatus(t, h, "main").Cursor

	var pages []mcpWatchEventsPage
	var raws []json.RawMessage
	cursor := ready.Cursor
	for {
		page, result := mcpWatchMCPEvents(t, session, "main", cursor, latest, 1)
		if result.IsError {
			t.Fatalf("train.events readback page %d error: %s", len(pages)+1, result.Content[0])
		}
		if len(page.Events) == 0 && page.HasMore {
			t.Fatalf("train.events page %d reports has_more without events", len(pages)+1)
		}
		pages = append(pages, page)
		raws = append(raws, page.Events...)
		for _, raw := range page.Events {
			event := mcpWatchDecodeRawEvent(t, raw)
			if event.ID <= cursor {
				t.Fatalf("readback event id %d is not after cursor %d", event.ID, cursor)
			}
			cursor = event.ID
		}
		if page.NextCursor != cursor {
			t.Fatalf("readback next_cursor = %d, want %d", page.NextCursor, cursor)
		}
		if !page.HasMore {
			break
		}
		if len(pages) > 10 {
			t.Fatalf("readback did not finish after %d pages", len(pages))
		}
	}
	if len(pages) != 3 {
		t.Fatalf("readback pages = %d, want 3 events at limit 1", len(pages))
	}
	if len(pages[0].Events) != 1 || !pages[0].HasMore {
		t.Fatalf("first page = %d events has_more=%v, want one event and has_more", len(pages[0].Events), pages[0].HasMore)
	}
	if len(pages[1].Events) != 1 || !pages[1].HasMore {
		t.Fatalf("second page = %d events has_more=%v, want one event and has_more", len(pages[1].Events), pages[1].HasMore)
	}
	if len(pages[2].Events) != 1 || pages[2].HasMore {
		t.Fatalf("third page = %d events has_more=%v, want one event and no has_more", len(pages[2].Events), pages[2].HasMore)
	}
	largeEvent := mcpWatchDecodeRawEvent(t, raws[0])
	if largeEvent.Type != "segment_accepted" || largeEvent.ID != largeResponse.Cursor {
		t.Fatalf("large readback event = %+v, want segment_accepted id %d", largeEvent, largeResponse.Cursor)
	}
	if len(raws[0]) <= maxEventBytes-23 || len(raws[0]) > maxEventBytes {
		t.Fatalf("large event JSON size = %d, want in (%d, %d]", len(raws[0]), maxEventBytes-23, maxEventBytes)
	}
	if tag, _ := largeEvent.Fields["tag"].(string); len(tag) != largeTagLen {
		t.Fatalf("large event tag length = %d, want %d", len(tag), largeTagLen)
	}
	if got := mcpWatchDecodeRawEvent(t, raws[1]).Type; got != "target_paused" {
		t.Fatalf("second readback event type = %q, want target_paused", got)
	}
	if got := mcpWatchDecodeRawEvent(t, raws[2]).Type; got != "target_resumed" {
		t.Fatalf("third readback event type = %q, want target_resumed", got)
	}

	reconnectStream, reconnectReady := mcpWatchOpen(t, session, "main", "mcp-watch-max-event-reconnect")
	if reconnectReady.Cursor != latest {
		t.Fatalf("max-event reconnect ready cursor = %d, want latest %d", reconnectReady.Cursor, latest)
	}
	mcpWatchPause(t, h, "main", "after-large-reconnect")
	newCursor := mcpWatchStatus(t, h, "main").Cursor
	pushed := mcpWatchReadUntilID(t, reconnectStream, "mcp-watch-max-event-reconnect", newCursor, mcpWatchOperationTime)
	if len(pushed) != 1 || pushed[0].Event.ID != newCursor || pushed[0].Event.Type != "target_paused" {
		t.Fatalf("max-event reconnect push = %+v, want only target_paused id %d", pushed, newCursor)
	}
	if err := reconnectStream.Close(); err != nil {
		t.Fatalf("closing max-event reconnect watch: %v", err)
	}
}

// TestMCPWatchCursorExpired checks the L2 fake-clock reconnect resets last_seen to train.status.cursor after cursor-expired.
func TestMCPWatchCursorExpired(t *testing.T) {
	retention := 30 * 24 * time.Hour
	h := testkit.NewHarness(t,
		testkit.WithTier(testkit.TierL2),
		testkit.WithTimeout(testkit.HangTimeout),
		testkit.WithConfigOverride("train.poll-interval", time.Hour),
		testkit.WithConfigOverride("train.event-retention", retention),
		testkit.WithConfigOverride("train.history-retention", retention),
		testkit.WithConfigOverride("train.cleanup-interval", time.Hour),
	)
	h.Start()
	session := mcpWatchConnect(t, h, mcp.ConnectOptions{ProtocolVersion: mcpWatchProtocol})
	initial := mcpWatchMCPStatus(t, session, "main")

	firstToken := "mcp-watch-cursor-first"
	firstStream, firstReady := mcpWatchOpen(t, session, "main", firstToken)
	if firstReady.Cursor != initial.Cursor {
		t.Fatalf("initial ready cursor = %d, want status cursor %d", firstReady.Cursor, initial.Cursor)
	}
	mcpWatchPause(t, h, "main", "cursor-before-retention")
	firstEvent := mcpWatchReadEvent(t, firstStream, firstToken, nil, mcpWatchOperationTime)
	if firstEvent.Event.Type != "target_paused" {
		t.Fatalf("first pushed event = %+v, want target_paused", firstEvent.Event)
	}
	lastSeen := firstEvent.Event.ID
	if lastSeen <= firstReady.Cursor {
		t.Fatalf("first event id %d is not after ready cursor %d", lastSeen, firstReady.Cursor)
	}
	if err := firstStream.Close(); err != nil {
		t.Fatalf("closing initial cursor watch stream: %v", err)
	}
	mcpWatchResume(t, h, "main", "cursor-missed-before-cleanup")
	latestBeforeCleanup := mcpWatchMCPStatus(t, session, "main").Cursor
	if latestBeforeCleanup <= lastSeen {
		t.Fatalf("latest cursor before cleanup = %d, want after last_seen %d", latestBeforeCleanup, lastSeen)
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

	secondToken := "mcp-watch-cursor-second"
	secondStream, secondReady := mcpWatchOpen(t, session, "main", secondToken)
	if secondReady.Cursor != latestBeforeCleanup {
		t.Fatalf("reconnect ready cursor = %d, want latest %d", secondReady.Cursor, latestBeforeCleanup)
	}
	expiredPage, expiredResult := mcpWatchMCPEvents(t, session, "main", lastSeen, secondReady.Cursor, 10)
	if !expiredResult.IsError {
		t.Fatalf("cursor-expired readback succeeded with %+v, want error", expiredPage)
	}
	var problemDoc map[string]any
	if err := json.Unmarshal([]byte(expiredResult.Content[0]), &problemDoc); err != nil {
		t.Fatalf("decoding cursor-expired problem %s: %v", expiredResult.Content[0], err)
	}
	if problemDoc["type"] != "urn:merge-train:cursor-expired" || problemDoc["status"] != float64(http.StatusGone) {
		t.Fatalf("cursor-expired problem = %v, want type urn:merge-train:cursor-expired status 410", problemDoc)
	}
	if got, ok := problemDoc["oldest_supported_cursor"].(float64); !ok || int64(got) != latestBeforeCleanup {
		t.Fatalf("cursor-expired oldest_supported_cursor = %v, want %d", problemDoc["oldest_supported_cursor"], latestBeforeCleanup)
	}
	if got, ok := problemDoc["latest_cursor"].(float64); !ok || int64(got) != latestBeforeCleanup {
		t.Fatalf("cursor-expired latest_cursor = %v, want %d", problemDoc["latest_cursor"], latestBeforeCleanup)
	}
	if err := secondStream.Close(); err != nil {
		t.Fatalf("closing cursor-expired watch stream: %v", err)
	}

	status := mcpWatchMCPStatus(t, session, "main")
	if status.Cursor != latestBeforeCleanup {
		t.Fatalf("train.status cursor = %d, want %d", status.Cursor, latestBeforeCleanup)
	}
	resetLastSeen := status.Cursor
	thirdToken := "mcp-watch-cursor-third"
	thirdStream, thirdReady := mcpWatchOpen(t, session, "main", thirdToken)
	if thirdReady.Cursor != resetLastSeen {
		t.Fatalf("reconnect after reset ready cursor = %d, want %d", thirdReady.Cursor, resetLastSeen)
	}
	emptyPage, emptyResult := mcpWatchMCPEvents(t, session, "main", resetLastSeen, thirdReady.Cursor, 10)
	if emptyResult.IsError {
		t.Fatalf("readback after last_seen reset failed: %s", emptyResult.Content[0])
	}
	if len(emptyPage.Events) != 0 || emptyPage.NextCursor != resetLastSeen || emptyPage.HasMore {
		t.Fatalf("readback after reset = %d events next=%d has_more=%v, want empty at %d",
			len(emptyPage.Events), emptyPage.NextCursor, emptyPage.HasMore, resetLastSeen)
	}

	mcpWatchPause(t, h, "main", "cursor-after-reset")
	afterReset := mcpWatchReadEvent(t, thirdStream, thirdToken, nil, mcpWatchOperationTime)
	if afterReset.Event.Type != "target_paused" || afterReset.Event.ID <= thirdReady.Cursor {
		t.Fatalf("event after reset = %+v, want target_paused after %d", afterReset.Event, thirdReady.Cursor)
	}
	newLastSeen := afterReset.Event.ID
	pageAfterReset, resultAfterReset := mcpWatchMCPEvents(t, session, "main", resetLastSeen, newLastSeen, 10)
	if resultAfterReset.IsError {
		t.Fatalf("readback after new event failed: %s", resultAfterReset.Content[0])
	}
	if len(pageAfterReset.Events) != 1 || pageAfterReset.HasMore {
		t.Fatalf("readback after new event = %d events has_more=%v, want one", len(pageAfterReset.Events), pageAfterReset.HasMore)
	}
	if event := mcpWatchDecodeRawEvent(t, pageAfterReset.Events[0]); event.ID != newLastSeen {
		t.Fatalf("readback after new event id = %d, want %d", event.ID, newLastSeen)
	}
	if err := thirdStream.Close(); err != nil {
		t.Fatalf("closing third cursor watch stream: %v", err)
	}

	fourthToken := "mcp-watch-cursor-fourth"
	fourthStream, fourthReady := mcpWatchOpen(t, session, "main", fourthToken)
	if fourthReady.Cursor != newLastSeen {
		t.Fatalf("fourth ready cursor = %d, want %d", fourthReady.Cursor, newLastSeen)
	}
	finalPage, finalResult := mcpWatchMCPEvents(t, session, "main", newLastSeen, fourthReady.Cursor, 10)
	if finalResult.IsError {
		t.Fatalf("second reconnect readback expired: %s", finalResult.Content[0])
	}
	if len(finalPage.Events) != 0 || finalPage.NextCursor != newLastSeen || finalPage.HasMore {
		t.Fatalf("second reconnect readback = %d events next=%d has_more=%v, want empty",
			len(finalPage.Events), finalPage.NextCursor, finalPage.HasMore)
	}
	if err := fourthStream.Close(); err != nil {
		t.Fatalf("closing fourth cursor watch stream: %v", err)
	}
}
