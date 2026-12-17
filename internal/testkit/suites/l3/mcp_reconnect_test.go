package l3

import (
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"testing"

	"github.com/wangzw/merge-train/internal/testkit"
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
