// Package assert provides assertion helpers and event matching for tests.
package assert

import (
	"bytes"
	"fmt"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/merge-train/internal/testkit/github"
)

const pollInterval = 5 * time.Millisecond

// Event is the event view shared by assertions and test harnesses.
type Event struct {
	// ID is the event identifier.
	ID int64
	// Type is the event kind used to select events.
	Type string
	// At is the time the event occurred.
	At time.Time
	// Target is the target identifier the event applies to.
	Target string
	// SegmentID is the merge segment ID the event refers to, or nil when the
	// event is not segment-specific.
	SegmentID *int64
	// Fields holds event-specific attributes.
	Fields map[string]any
}

// SegmentStateSource supplies the current state of a merge segment.
type SegmentStateSource interface {
	SegmentState(id int) (string, bool)
}

// Eventually polls cond until it returns true or timeout expires, then fails
// the test.
func Eventually(t *testing.T, timeout time.Duration, cond func() bool) {
	t.Helper()
	EventuallyWith(t, timeout, cond, nil)
}

// EventuallyWith behaves like Eventually and appends diagnostics to the
// timeout failure message.
func EventuallyWith(t *testing.T, timeout time.Duration, cond func() bool, diagnostics func() string) {
	t.Helper()
	ok, message := eventually(timeout, pollInterval, cond, diagnostics, time.Now, time.Sleep)
	if !ok {
		t.Fatalf("%s", message)
	}
}

func eventually(timeout, interval time.Duration, cond func() bool, diagnostics func() string, now func() time.Time, wait func(time.Duration)) (bool, string) {
	deadline := now().Add(timeout)
	if cond() {
		return true, ""
	}
	for {
		remaining := deadline.Sub(now())
		if remaining <= 0 {
			return false, timeoutMessage(timeout, diagnostics)
		}
		step := interval
		if remaining < step {
			step = remaining
		}
		wait(step)
		if cond() {
			return true, ""
		}
	}
}

func timeoutMessage(timeout time.Duration, diagnostics func() string) string {
	message := fmt.Sprintf("condition not satisfied within %s", timeout)
	if diagnostics != nil {
		if detail := diagnostics(); detail != "" {
			message += "\n" + detail
		}
	}
	return message
}

// RequireEvent fails the test unless an event has type typ and satisfies match.
// A nil match accepts any event of that type.
func RequireEvent(t *testing.T, events []Event, typ string, match func(Event) bool) {
	t.Helper()
	if _, err := matchEvent(events, typ, match); err != nil {
		t.Fatalf("%v", err)
	}
}

func matchEvent(events []Event, typ string, match func(Event) bool) (Event, error) {
	candidates := 0
	for _, event := range events {
		if event.Type != typ {
			continue
		}
		candidates++
		if match == nil || match(event) {
			return event, nil
		}
	}
	if candidates == 0 {
		return Event{}, fmt.Errorf("no event with type %q; observed types: %s", typ, observedEventTypes(events))
	}
	return Event{}, fmt.Errorf("no event with type %q matched predicate; checked %d candidate(s)", typ, candidates)
}

func observedEventTypes(events []Event) string {
	if len(events) == 0 {
		return "none"
	}
	types := make([]string, 0, len(events))
	for _, event := range events {
		types = append(types, event.Type)
	}
	return strings.Join(types, ", ")
}

// RequireRequests fails the test unless got matches want in length and order
// on the non-zero fields of each expected request.
func RequireRequests(t *testing.T, got []github.Request, want []github.Request) {
	t.Helper()
	if err := matchRequests(got, want); err != nil {
		t.Fatalf("%v", err)
	}
}

func matchRequests(got, want []github.Request) error {
	if len(got) != len(want) {
		return fmt.Errorf("request count mismatch: got %d, want %d", len(got), len(want))
	}
	for i := range want {
		if err := matchRequest(got[i], want[i]); err != nil {
			return fmt.Errorf("request %d: %w", i, err)
		}
	}
	return nil
}

func matchRequest(got, want github.Request) error {
	if want.Method != "" && got.Method != want.Method {
		return fmt.Errorf("method mismatch: got %q, want %q", got.Method, want.Method)
	}
	if want.Path != "" && got.Path != want.Path {
		return fmt.Errorf("path mismatch: got %q, want %q", got.Path, want.Path)
	}
	if want.Route != "" && got.Route != want.Route {
		return fmt.Errorf("route mismatch: got %q, want %q", got.Route, want.Route)
	}
	if len(want.Query) > 0 && !queryEqual(got.Query, want.Query) {
		return fmt.Errorf("query mismatch: got %q, want %q", got.Query.Encode(), want.Query.Encode())
	}
	if want.Headers != nil {
		if err := matchHeaders(got.Headers, want.Headers); err != nil {
			return err
		}
	}
	if want.Body != nil && !bytes.Equal(got.Body, want.Body) {
		return fmt.Errorf("body mismatch: got %q, want %q", got.Body, want.Body)
	}
	return nil
}

func queryEqual(got, want url.Values) bool {
	if len(got) != len(want) {
		return false
	}
	for key, wantValues := range want {
		gotValues, ok := got[key]
		if !ok || !sameValueSet(gotValues, wantValues) {
			return false
		}
	}
	return true
}

func sameValueSet(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	ac := slices.Clone(a)
	bc := slices.Clone(b)
	slices.Sort(ac)
	slices.Sort(bc)
	return slices.Equal(ac, bc)
}

func matchHeaders(got, want http.Header) error {
	for name, wantValues := range want {
		gotValues, ok := headerValuesFold(got, name)
		if !ok {
			return fmt.Errorf("header %q missing", name)
		}
		if !slices.Equal(gotValues, wantValues) {
			return fmt.Errorf("header %q mismatch: got %q, want %q", name, gotValues, wantValues)
		}
	}
	return nil
}

func headerValuesFold(headers http.Header, name string) ([]string, bool) {
	var values []string
	found := false
	for key, keyValues := range headers {
		if strings.EqualFold(key, name) {
			found = true
			values = append(values, keyValues...)
		}
	}
	return values, found
}

// RequireSegmentState fails the test unless the merge segment exists and has
// state want.
func RequireSegmentState(t *testing.T, src SegmentStateSource, id int, want string) {
	t.Helper()
	if err := checkSegmentState(src, id, want); err != nil {
		t.Fatalf("%v", err)
	}
}

func checkSegmentState(src SegmentStateSource, id int, want string) error {
	state, ok := src.SegmentState(id)
	if !ok {
		return fmt.Errorf("segment %d not found", id)
	}
	if state != want {
		return fmt.Errorf("segment %d state = %q, want %q", id, state, want)
	}
	return nil
}
