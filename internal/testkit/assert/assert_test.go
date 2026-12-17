package assert

import (
	"net/http"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/merge-train/internal/testkit/github"
)

// assertTestHangTimeout matches testkit.HangTimeout. Package-internal assert
// tests cannot import testkit because testkit imports assert.
const assertTestHangTimeout = 2 * time.Minute

// TestEventuallyImmediateSuccess checks that Eventually returns a satisfied condition on the first call without waiting.
func TestEventuallyImmediateSuccess(t *testing.T) {
	calls := 0
	Eventually(t, assertTestHangTimeout, func() bool {
		calls++
		return true
	})
	if calls != 1 {
		t.Fatalf("condition called %d times, want 1", calls)
	}
}

// TestEventuallyWithImmediateSuccessSkipsDiagnostics checks that diagnostics are not evaluated when the condition is already satisfied.
func TestEventuallyWithImmediateSuccessSkipsDiagnostics(t *testing.T) {
	diagnostics := 0
	EventuallyWith(t, assertTestHangTimeout, func() bool { return true }, func() string {
		diagnostics++
		return "should not be evaluated"
	})
	if diagnostics != 0 {
		t.Fatalf("diagnostics called %d times, want 0", diagnostics)
	}
}

// TestEventuallySucceedsAfterMultiplePolls checks that Eventually keeps polling until the condition becomes true.
func TestEventuallySucceedsAfterMultiplePolls(t *testing.T) {
	calls := 0
	Eventually(t, assertTestHangTimeout, func() bool {
		calls++
		return calls >= 3
	})
	if calls < 3 {
		t.Fatalf("condition called %d times, want at least 3", calls)
	}
}

// TestEventuallyDeterministicPolling checks that eventually polls at a fixed interval and advances time only by the waited durations.
func TestEventuallyDeterministicPolling(t *testing.T) {
	start := time.Date(2026, 4, 5, 6, 7, 8, 0, time.UTC)
	now := start
	var waits []time.Duration
	calls := 0

	ok, message := eventually(
		100*time.Millisecond,
		10*time.Millisecond,
		func() bool {
			calls++
			return calls == 3
		},
		nil,
		func() time.Time { return now },
		func(d time.Duration) {
			waits = append(waits, d)
			now = now.Add(d)
		},
	)

	if !ok {
		t.Fatalf("eventually returned not ok: %s", message)
	}
	if message != "" {
		t.Fatalf("message = %q, want empty", message)
	}
	if calls != 3 {
		t.Fatalf("condition called %d times, want 3", calls)
	}
	if len(waits) != 2 {
		t.Fatalf("waited %d times, want 2", len(waits))
	}
	for i, d := range waits {
		if d != 10*time.Millisecond {
			t.Fatalf("wait %d = %v, want 10ms", i, d)
		}
	}
	if !now.Equal(start.Add(20 * time.Millisecond)) {
		t.Fatalf("fake time = %v, want %v", now, start.Add(20*time.Millisecond))
	}
}

// TestEventuallyTimeoutReportsDiagnosticsWithoutSleep checks that a timed-out eventually reports the timeout and diagnostics once without sleeping.
func TestEventuallyTimeoutReportsDiagnosticsWithoutSleep(t *testing.T) {
	start := time.Date(2026, 4, 5, 6, 7, 8, 0, time.UTC)
	now := start
	var waits []time.Duration
	calls := 0
	diagnosticsCalls := 0
	const diagnostic = "snapshot: idle\nrecent events: [segment_accepted]"

	ok, message := eventually(
		50*time.Millisecond,
		10*time.Millisecond,
		func() bool {
			calls++
			return false
		},
		func() string {
			diagnosticsCalls++
			return diagnostic
		},
		func() time.Time { return now },
		func(d time.Duration) {
			waits = append(waits, d)
			now = now.Add(d)
		},
	)

	if ok {
		t.Fatal("eventually returned ok, want timeout")
	}
	if diagnosticsCalls != 1 {
		t.Fatalf("diagnostics called %d times, want 1", diagnosticsCalls)
	}
	if !strings.Contains(message, "50ms") {
		t.Fatalf("message = %q, want timeout duration", message)
	}
	if !strings.Contains(message, diagnostic) {
		t.Fatalf("message = %q, want diagnostic text", message)
	}
	if calls != 6 {
		t.Fatalf("condition called %d times, want 6", calls)
	}
	if len(waits) != 5 {
		t.Fatalf("waited %d times, want 5", len(waits))
	}
	for i, d := range waits {
		if d != 10*time.Millisecond {
			t.Fatalf("wait %d = %v, want 10ms", i, d)
		}
	}
	if got, want := now.Sub(start), 50*time.Millisecond; got != want {
		t.Fatalf("fake elapsed = %v, want %v", got, want)
	}
}

// TestEventuallyTimeoutWithoutDiagnostics checks that a zero timeout fails after one poll with a plain timeout message.
func TestEventuallyTimeoutWithoutDiagnostics(t *testing.T) {
	now := time.Date(2026, 4, 5, 6, 7, 8, 0, time.UTC)
	calls := 0
	ok, message := eventually(
		0,
		10*time.Millisecond,
		func() bool {
			calls++
			return false
		},
		nil,
		func() time.Time { return now },
		func(d time.Duration) { now = now.Add(d) },
	)
	if ok {
		t.Fatal("eventually returned ok, want timeout")
	}
	if calls != 1 {
		t.Fatalf("condition called %d times, want 1", calls)
	}
	if got, want := message, "condition not satisfied within 0s"; got != want {
		t.Fatalf("message = %q, want %q", got, want)
	}
}

// TestTimeoutMessageEmptyDiagnostics checks that an empty diagnostic string is omitted from the timeout message.
func TestTimeoutMessageEmptyDiagnostics(t *testing.T) {
	got := timeoutMessage(25*time.Millisecond, func() string { return "" })
	if want := "condition not satisfied within 25ms"; got != want {
		t.Fatalf("message = %q, want %q", got, want)
	}
}

// TestRequireEventMatching checks event matching by type and predicate, including failures for absent or unmatched events.
func TestRequireEventMatching(t *testing.T) {
	at := time.Date(2026, 4, 5, 6, 7, 8, 9, time.UTC)
	segmentID := int64(7)
	events := []Event{
		{
			ID:        1,
			Type:      "segment_accepted",
			At:        at,
			Target:    "main",
			SegmentID: &segmentID,
			Fields:    map[string]any{"branch": "feature-a"},
		},
		{
			ID:        2,
			Type:      "segment_landed",
			At:        at.Add(time.Second),
			Target:    "main",
			SegmentID: &segmentID,
			Fields:    map[string]any{"head": "abc"},
		},
		{
			ID:        3,
			Type:      "segment_landed",
			At:        at.Add(2 * time.Second),
			Target:    "other",
			SegmentID: &segmentID,
			Fields:    map[string]any{"head": "def"},
		},
	}

	t.Run("nil match accepts first event of type", func(t *testing.T) {
		got, err := matchEvent(events, "segment_landed", nil)
		if err != nil {
			t.Fatalf("matchEvent returned error: %v", err)
		}
		if got.ID != 2 || got.Type != "segment_landed" {
			t.Fatalf("matched event = %+v, want ID 2 segment_landed", got)
		}
		if !got.At.Equal(at.Add(time.Second)) {
			t.Fatalf("event At = %v, want %v", got.At, at.Add(time.Second))
		}
		if got.Target != "main" {
			t.Fatalf("event Target = %q, want main", got.Target)
		}
		if got.SegmentID == nil || *got.SegmentID != segmentID {
			t.Fatalf("event SegmentID = %v, want %d", got.SegmentID, segmentID)
		}
		if got.Fields["head"] != "abc" {
			t.Fatalf("event Fields[head] = %v, want abc", got.Fields["head"])
		}
	})

	t.Run("match selects among events of type", func(t *testing.T) {
		got, err := matchEvent(events, "segment_landed", func(event Event) bool {
			return event.Target == "other"
		})
		if err != nil {
			t.Fatalf("matchEvent returned error: %v", err)
		}
		if got.ID != 3 {
			t.Fatalf("matched event ID = %d, want 3", got.ID)
		}
	})

	t.Run("type filter runs before match callback", func(t *testing.T) {
		called := 0
		_, err := matchEvent(events, "segment_voided", func(Event) bool {
			called++
			return true
		})
		if err == nil {
			t.Fatal("matchEvent returned nil error, want failure")
		}
		if called != 0 {
			t.Fatalf("match callback called %d times, want 0", called)
		}
		if !strings.Contains(err.Error(), `"segment_voided"`) {
			t.Fatalf("error = %q, want expected type", err)
		}
		if !strings.Contains(err.Error(), "segment_accepted") {
			t.Fatalf("error = %q, want observed event types", err)
		}
	})

	t.Run("predicate rejects every candidate", func(t *testing.T) {
		_, err := matchEvent(events, "segment_landed", func(Event) bool { return false })
		if err == nil {
			t.Fatal("matchEvent returned nil error, want failure")
		}
		if !strings.Contains(err.Error(), `"segment_landed"`) {
			t.Fatalf("error = %q, want expected type", err)
		}
		if !strings.Contains(err.Error(), "2 candidate") {
			t.Fatalf("error = %q, want candidate count", err)
		}
	})

	t.Run("empty event list", func(t *testing.T) {
		_, err := matchEvent(nil, "segment_landed", nil)
		if err == nil {
			t.Fatal("matchEvent returned nil error, want failure")
		}
		if !strings.Contains(err.Error(), "none") {
			t.Fatalf("error = %q, want observed types none", err)
		}
	})

	RequireEvent(t, events, "segment_landed", nil)
	RequireEvent(t, events, "segment_landed", func(event Event) bool {
		return event.ID == 3
	})
}

func fullRequest() github.Request {
	return github.Request{
		Seq:      9,
		Method:   "GET",
		Path:     "/repos/o/r/pulls",
		Query:    url.Values{"head": {"o:feature"}, "state": {"open"}},
		Headers:  http.Header{"Content-Type": {"application/json"}, "X-Custom": {"a", "b"}},
		Body:     []byte("payload"),
		Route:    "/repos/{owner}/{repo}/pulls",
		Modelled: true,
		Status:   200,
		At:       time.Date(2026, 4, 5, 6, 7, 8, 0, time.UTC),
	}
}

// TestRequireRequestsSubsetAndOrder checks that request matching compares only non-zero expected fields and rejects count or order differences.
func TestRequireRequestsSubsetAndOrder(t *testing.T) {
	actual := fullRequest()
	got := []github.Request{actual}

	t.Run("only expected nonzero fields participate", func(t *testing.T) {
		want := []github.Request{{Method: "GET", Path: "/repos/o/r/pulls"}}
		if err := matchRequests(got, want); err != nil {
			t.Fatalf("matchRequests returned error: %v", err)
		}
		RequireRequests(t, got, want)
	})

	t.Run("empty expected request ignores every field", func(t *testing.T) {
		if err := matchRequests(got, []github.Request{{}}); err != nil {
			t.Fatalf("matchRequests returned error: %v", err)
		}
	})

	t.Run("length mismatch", func(t *testing.T) {
		if err := matchRequests([]github.Request{actual, actual}, got); err == nil {
			t.Fatal("matchRequests returned nil error, want failure")
		} else if !strings.Contains(err.Error(), "count mismatch") {
			t.Fatalf("error = %q, want count mismatch", err)
		}
		if err := matchRequests(got, []github.Request{actual, actual}); err == nil {
			t.Fatal("matchRequests returned nil error, want failure")
		} else if !strings.Contains(err.Error(), "count mismatch") {
			t.Fatalf("error = %q, want count mismatch", err)
		}
	})

	t.Run("order mismatch", func(t *testing.T) {
		ordered := []github.Request{
			{Method: "GET", Path: "/first"},
			{Method: "GET", Path: "/second"},
		}
		want := []github.Request{
			{Method: "GET", Path: "/second"},
			{Method: "GET", Path: "/first"},
		}
		err := matchRequests(ordered, want)
		if err == nil {
			t.Fatal("matchRequests returned nil error, want failure")
		}
		if !strings.Contains(err.Error(), "request 0") || !strings.Contains(err.Error(), "path mismatch") {
			t.Fatalf("error = %q, want request 0 path mismatch", err)
		}
	})

	t.Run("each compared field mismatch", func(t *testing.T) {
		cases := []struct {
			name    string
			want    github.Request
			wantErr string
		}{
			{name: "method", want: github.Request{Method: "POST"}, wantErr: "method mismatch"},
			{name: "path", want: github.Request{Path: "/repos/o/r/other"}, wantErr: "path mismatch"},
			{name: "route", want: github.Request{Route: "/repos/{owner}/{repo}/other"}, wantErr: "route mismatch"},
			{name: "query value", want: github.Request{Query: url.Values{"head": {"o:feature"}, "state": {"closed"}}}, wantErr: "query mismatch"},
			{name: "header value", want: github.Request{Headers: http.Header{"Content-Type": {"text/plain"}}}, wantErr: "header \"Content-Type\" mismatch"},
			{name: "header missing", want: github.Request{Headers: http.Header{"X-Missing": {"v"}}}, wantErr: "header \"X-Missing\" missing"},
			{name: "body", want: github.Request{Body: []byte("other")}, wantErr: "body mismatch"},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				err := matchRequests([]github.Request{actual}, []github.Request{tc.want})
				if err == nil {
					t.Fatal("matchRequests returned nil error, want failure")
				}
				if !strings.Contains(err.Error(), tc.wantErr) {
					t.Fatalf("error = %q, want %q", err, tc.wantErr)
				}
			})
		}
	})
}

// TestRequireRequestsQueryComparison checks that query matching treats keys and repeated values as order-independent sets.
func TestRequireRequestsQueryComparison(t *testing.T) {
	gotQ, err := url.ParseQuery("b=2&a=1")
	if err != nil {
		t.Fatalf("ParseQuery got: %v", err)
	}
	wantQ, err := url.ParseQuery("a=1&b=2")
	if err != nil {
		t.Fatalf("ParseQuery want: %v", err)
	}
	if err := matchRequest(github.Request{Query: gotQ}, github.Request{Query: wantQ}); err != nil {
		t.Fatalf("key order changed query matching: %v", err)
	}

	gotMulti, err := url.ParseQuery("a=2&a=1")
	if err != nil {
		t.Fatalf("ParseQuery gotMulti: %v", err)
	}
	wantMulti, err := url.ParseQuery("a=1&a=2")
	if err != nil {
		t.Fatalf("ParseQuery wantMulti: %v", err)
	}
	if err := matchRequest(github.Request{Query: gotMulti}, github.Request{Query: wantMulti}); err != nil {
		t.Fatalf("repeated value set changed query matching: %v", err)
	}

	missing := url.Values{"a": {"1"}}
	if err := matchRequest(github.Request{Query: missing}, github.Request{Query: wantQ}); err == nil {
		t.Fatal("missing query key matched, want failure")
	}
	extra := url.Values{"a": {"1"}, "b": {"2"}, "c": {"3"}}
	if err := matchRequest(github.Request{Query: extra}, github.Request{Query: wantQ}); err == nil {
		t.Fatal("extra query key matched, want failure")
	}
}

// TestRequireRequestsHeadersComparison checks that header matching is case-insensitive and ignores headers absent from the expectation.
func TestRequireRequestsHeadersComparison(t *testing.T) {
	got := github.Request{
		Headers: http.Header{
			"content-type": {"application/json"},
			"x-multi":      {"one", "two"},
			"x-extra":      {"ignored"},
		},
	}

	want := github.Request{
		Headers: http.Header{
			"Content-Type": {"application/json"},
			"X-Multi":      {"one", "two"},
		},
	}
	if err := matchRequest(got, want); err != nil {
		t.Fatalf("case-insensitive header matching failed: %v", err)
	}

	badValue := github.Request{Headers: http.Header{"X-Multi": {"two", "one"}}}
	if err := matchRequest(got, badValue); err == nil {
		t.Fatal("header value order mismatch matched, want failure")
	}

	missing := github.Request{Headers: http.Header{"X-Required": {"v"}}}
	if err := matchRequest(got, missing); err == nil {
		t.Fatal("missing header matched, want failure")
	}
}

// TestRequireRequestsBodyComparison checks that body matching compares exact bytes and ignores the body when the expected body is nil.
func TestRequireRequestsBodyComparison(t *testing.T) {
	cases := []struct {
		name    string
		got     []byte
		want    []byte
		wantErr bool
	}{
		{name: "equal bytes", got: []byte("payload\x00bytes"), want: []byte("payload\x00bytes")},
		{name: "different bytes", got: []byte("payload"), want: []byte("payloader"), wantErr: true},
		{name: "expected bytes absent", got: nil, want: []byte("payload"), wantErr: true},
		{name: "nil expected ignores body", got: []byte("payload"), want: nil},
		{name: "empty non-nil expected matches empty", got: []byte{}, want: []byte{}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := matchRequest(
				github.Request{Body: tc.got},
				github.Request{Body: tc.want},
			)
			if tc.wantErr && err == nil {
				t.Fatal("matchRequest returned nil error, want failure")
			}
			if !tc.wantErr && err != nil {
				t.Fatalf("matchRequest returned error: %v", err)
			}
		})
	}
}

type mapSegmentSource map[int]string

func (s mapSegmentSource) SegmentState(id int) (string, bool) {
	state, ok := s[id]
	return state, ok
}

// TestRequireSegmentState checks that segment state assertions distinguish satisfied, mismatched and missing segments.
func TestRequireSegmentState(t *testing.T) {
	src := mapSegmentSource{41: "landed", 42: "failed"}

	t.Run("satisfied", func(t *testing.T) {
		if err := checkSegmentState(src, 41, "landed"); err != nil {
			t.Fatalf("checkSegmentState returned error: %v", err)
		}
		RequireSegmentState(t, src, 42, "failed")
	})

	t.Run("state mismatch", func(t *testing.T) {
		err := checkSegmentState(src, 41, "failed")
		if err == nil {
			t.Fatal("checkSegmentState returned nil error, want failure")
		}
		if !strings.Contains(err.Error(), "segment 41") ||
			!strings.Contains(err.Error(), `"landed"`) ||
			!strings.Contains(err.Error(), `"failed"`) {
			t.Fatalf("error = %q, want segment id, actual state and wanted state", err)
		}
	})

	t.Run("segment absent", func(t *testing.T) {
		err := checkSegmentState(src, 99, "landed")
		if err == nil {
			t.Fatal("checkSegmentState returned nil error, want failure")
		}
		if !strings.Contains(err.Error(), "segment 99") || !strings.Contains(err.Error(), "not found") {
			t.Fatalf("error = %q, want segment not found", err)
		}
	})
}
