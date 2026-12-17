package l2

import (
	"bytes"
	"encoding/json"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/merge-train/internal/testkit"
)

func submitAcceptedAtResponseRaw(t *testing.T, raw []byte, label string) (string, json.RawMessage) {
	t.Helper()
	var document map[string]json.RawMessage
	if err := json.Unmarshal(raw, &document); err != nil {
		t.Fatalf("decoding %s %s: %v", label, raw, err)
	}
	value, ok := document["accepted_at"]
	if !ok {
		t.Fatalf("%s %s lacks accepted_at", label, raw)
	}
	var text string
	if err := json.Unmarshal(value, &text); err != nil {
		t.Fatalf("decoding %s accepted_at %s: %v", label, value, err)
	}
	return text, value
}

func submitAcceptedAtStatusRaw(t *testing.T, raw []byte, segmentID int64) (string, json.RawMessage) {
	t.Helper()
	var document struct {
		Segments []struct {
			SegmentID  int64           `json:"segment_id"`
			AcceptedAt json.RawMessage `json:"accepted_at"`
		} `json:"segments"`
	}
	if err := json.Unmarshal(raw, &document); err != nil {
		t.Fatalf("decoding train.status %s: %v", raw, err)
	}
	for _, segment := range document.Segments {
		if segment.SegmentID != segmentID {
			continue
		}
		if len(segment.AcceptedAt) == 0 {
			t.Fatalf("train.status segment %d lacks accepted_at: %s", segmentID, raw)
		}
		var text string
		if err := json.Unmarshal(segment.AcceptedAt, &text); err != nil {
			t.Fatalf("decoding train.status segment %d accepted_at %s: %v", segmentID, segment.AcceptedAt, err)
		}
		return text, segment.AcceptedAt
	}
	t.Fatalf("train.status %s lacks segment %d", raw, segmentID)
	return "", nil
}

func submitAcceptedAtAssertUTC(t *testing.T, label, acceptedAt, wantUTC string) {
	t.Helper()
	if acceptedAt != wantUTC {
		t.Errorf("%s accepted_at = %q, want %q", label, acceptedAt, wantUTC)
	}
	if !strings.HasSuffix(acceptedAt, "Z") {
		t.Errorf("%s accepted_at = %q, want UTC RFC3339Nano ending in Z", label, acceptedAt)
	}
	parsed, err := time.Parse(time.RFC3339Nano, acceptedAt)
	if err != nil {
		t.Fatalf("%s accepted_at = %q: %v", label, acceptedAt, err)
	}
	want, err := time.Parse(time.RFC3339Nano, wantUTC)
	if err != nil {
		t.Fatalf("parsing expected time %q: %v", wantUTC, err)
	}
	if !parsed.Equal(want) {
		t.Errorf("%s accepted_at = %q, want UTC instant %q", label, acceptedAt, wantUTC)
	}
	if parsed.Location() != time.UTC {
		t.Errorf("%s accepted_at = %q, parsed location = %v, want UTC", label, acceptedAt, parsed.Location())
	}
}

func submitAcceptedAtFixture(t *testing.T, h *testkit.Harness, worktreeName, branch string) (string, string) {
	t.Helper()
	entryEquivalenceStatusDocument(t, h, "main")
	base := h.Repo().Head("main")
	worktree := h.Repo().Worktree(worktreeName)
	head := worktree.Commit(branch, map[string]string{worktreeName + ".txt": worktreeName + "\n"})
	worktree.Push(branch)
	return base, head
}

func submitAcceptedAtNonUTCHarness(t *testing.T) (*testkit.Harness, time.Time) {
	t.Helper()
	start := time.Date(2026, 12, 14, 17, 30, 0, 123456789, time.FixedZone("CST", 8*3600))
	if got := start.Format(time.RFC3339Nano); got != "2026-12-14T17:30:00.123456789+08:00" {
		t.Fatalf("test clock start = %q, want a +08:00 local time", got)
	}
	h := frStartHarness(t, testkit.WithClockStart(start))
	if got := h.Clock().Now(); got.Format(time.RFC3339Nano) != start.Format(time.RFC3339Nano) {
		t.Fatalf("harness clock = %q, want non-UTC start %q", got.Format(time.RFC3339Nano), start.Format(time.RFC3339Nano))
	}
	return h, start
}

// TestSubmitAcceptedAtNonUTCClock checks submit responses serialize accepted_at in UTC RFC3339Nano when the service clock is not UTC.
func TestSubmitAcceptedAtNonUTCClock(t *testing.T) {
	const wantUTC = "2026-12-14T09:30:00.123456789Z"

	t.Run("normal submit", func(t *testing.T) {
		h, _ := submitAcceptedAtNonUTCHarness(t)
		base, head := submitAcceptedAtFixture(t, h, "tz-normal", "train/main/tz-normal")
		payload := map[string]any{
			"target": "main", "branch": "train/main/tz-normal", "head": head, "base": base,
			"tag": "non-utc-normal", "requested_by": "dev",
		}
		body := entryEquivalenceWriteHTTP(t, h, http.MethodPost, "/api/v1/trains/submit", payload)
		acceptedText, acceptedRaw := submitAcceptedAtResponseRaw(t, body, "normal submit response")
		submitAcceptedAtAssertUTC(t, "normal submit", acceptedText, wantUTC)

		segmentID := frRequireIntField(t, entryEquivalenceDecode(t, body, "normal submit response"), "segment_id")
		code, _, statusBody := entryEquivalenceRequest(t, h, http.MethodGet, "/api/v1/trains/main/status", "", "")
		if code != http.StatusOK {
			t.Fatalf("GET train.status status = %d, body=%s", code, statusBody)
		}
		statusText, statusRaw := submitAcceptedAtStatusRaw(t, statusBody, segmentID)
		if statusText != acceptedText || !bytes.Equal(statusRaw, acceptedRaw) {
			t.Errorf("normal submit accepted_at = %s (%q), train.status accepted_at = %s (%q), want byte-for-byte equal", acceptedRaw, acceptedText, statusRaw, statusText)
		}

		h.Clock().Advance(5 * time.Minute)
		replayBody := entryEquivalenceWriteHTTP(t, h, http.MethodPost, "/api/v1/trains/submit", payload)
		replayText, replayRaw := submitAcceptedAtResponseRaw(t, replayBody, "normal submit replay response")
		if replayText != acceptedText || !bytes.Equal(replayRaw, acceptedRaw) {
			t.Errorf("idempotent normal submit accepted_at = %s (%q), want original %s (%q)", replayRaw, replayText, acceptedRaw, acceptedText)
		}
	})

	t.Run("urgent submit", func(t *testing.T) {
		h, _ := submitAcceptedAtNonUTCHarness(t)
		base, head := submitAcceptedAtFixture(t, h, "tz-urgent", "train/main/tz-urgent")
		payload := map[string]any{
			"target": "main", "branch": "train/main/tz-urgent", "head": head, "base": base,
			"tag": "non-utc-urgent", "requested_by": "dev", "mode": "urgent", "reason": "non-UTC clock check",
		}
		body := entryEquivalenceWriteHTTP(t, h, http.MethodPost, "/api/v1/trains/submit", payload)
		acceptedText, acceptedRaw := submitAcceptedAtResponseRaw(t, body, "urgent submit response")
		submitAcceptedAtAssertUTC(t, "urgent submit", acceptedText, wantUTC)

		segmentID := frRequireIntField(t, entryEquivalenceDecode(t, body, "urgent submit response"), "segment_id")
		code, _, statusBody := entryEquivalenceRequest(t, h, http.MethodGet, "/api/v1/trains/main/status", "", "")
		if code != http.StatusOK {
			t.Fatalf("GET train.status status = %d, body=%s", code, statusBody)
		}
		statusText, statusRaw := submitAcceptedAtStatusRaw(t, statusBody, segmentID)
		if statusText != acceptedText || !bytes.Equal(statusRaw, acceptedRaw) {
			t.Errorf("urgent submit accepted_at = %s (%q), train.status accepted_at = %s (%q), want byte-for-byte equal", acceptedRaw, acceptedText, statusRaw, statusText)
		}

		h.Clock().Advance(5 * time.Minute)
		replayBody := entryEquivalenceWriteHTTP(t, h, http.MethodPost, "/api/v1/trains/submit", payload)
		replayText, replayRaw := submitAcceptedAtResponseRaw(t, replayBody, "urgent submit replay response")
		if replayText != acceptedText || !bytes.Equal(replayRaw, acceptedRaw) {
			t.Errorf("idempotent urgent submit accepted_at = %s (%q), want original %s (%q)", replayRaw, replayText, acceptedRaw, acceptedText)
		}
	})
}
