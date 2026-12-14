package testkit

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/merge-train/internal/train"
)

// TestDiagnosticsSnapshotAndEventDecode checks snapshot content and flattened event decoding.
func TestDiagnosticsSnapshotAndEventDecode(t *testing.T) {
	h := startHarness(t, WithTier(TierL1), WithTimeout(5*time.Second))
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := h.Service().TickNow(ctx, "main"); err != nil {
		t.Fatalf("TickNow: %v", err)
	}
	if _, err := h.Service().Pause(ctx, train.PauseRequest{Target: "main", Reason: "maintenance", RequestedBy: "ops"}); err != nil {
		t.Fatalf("Pause: %v", err)
	}
	diagnostics := h.diagnostics()
	for _, want := range []string{
		"== state snapshot ==",
		"target=main",
		"== events tail ==",
		"target_paused",
		"== fake GitHub requests tail ==",
		"/repos/",
	} {
		if !strings.Contains(diagnostics, want) {
			t.Fatalf("diagnostics missing %q:\n%s", want, diagnostics)
		}
	}
	events, raw, err := h.readEventTail(ctx, 10)
	if err != nil {
		t.Fatalf("readEventTail: %v", err)
	}
	if len(events) != 1 || len(raw) != 1 {
		t.Fatalf("event tail = %d events, %d raw, want 1/1", len(events), len(raw))
	}
	if events[0].Type != "target_paused" || events[0].Target != "main" || events[0].SchemaVersion != 1 {
		t.Fatalf("tail event = %+v", events[0])
	}
	if events[0].Fields["reason"] != "maintenance" || events[0].Fields["requested_by"] != "ops" {
		t.Fatalf("tail event fields = %#v", events[0].Fields)
	}
	for _, envelope := range []string{"id", "type", "at", "target", "segment_id", "schema_version"} {
		if _, present := events[0].Fields[envelope]; present {
			t.Fatalf("tail event Fields contains envelope key %q: %#v", envelope, events[0].Fields)
		}
	}

	rawEvent := []byte(`{"id":7,"type":"segment_accepted","at":"2026-01-02T03:04:05Z","target":"main","segment_id":42,"schema_version":1,"branch":"train/main/42","voided_segments":[1,2],"accepted_failure":false}`)
	var decoded Event
	if err := json.Unmarshal(rawEvent, &decoded); err != nil {
		t.Fatalf("decoding event: %v", err)
	}
	if decoded.ID != 7 || decoded.Type != "segment_accepted" || decoded.Target != "main" || decoded.SchemaVersion != 1 {
		t.Fatalf("decoded envelope = %+v", decoded)
	}
	if decoded.SegmentID == nil || *decoded.SegmentID != 42 {
		t.Fatalf("decoded segment_id = %v, want 42", decoded.SegmentID)
	}
	if !decoded.At.Equal(time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)) {
		t.Fatalf("decoded at = %v", decoded.At)
	}
	if decoded.Fields["branch"] != "train/main/42" || decoded.Fields["accepted_failure"] != false {
		t.Fatalf("decoded fields = %#v", decoded.Fields)
	}
	if _, present := decoded.Fields["schema_version"]; present {
		t.Fatalf("decoded fields include schema_version: %#v", decoded.Fields)
	}
	var minimal Event
	if err := json.Unmarshal([]byte(`{"id":1,"type":"target_resumed","at":"2026-01-02T03:04:05Z","target":"main","schema_version":1}`), &minimal); err != nil {
		t.Fatalf("decoding minimal event: %v", err)
	}
	if minimal.SegmentID != nil || len(minimal.Fields) != 0 {
		t.Fatalf("minimal event = %+v", minimal)
	}
}

// TestDiagnosticsStopIssues checks Stop reports unmodelled requests, faults and handler errors.
func TestDiagnosticsStopIssues(t *testing.T) {
	h := startHarness(t, WithTier(TierL1), WithTimeout(5*time.Second))
	var reported []string
	h.report = func(format string, args ...any) {
		reported = append(reported, fmt.Sprintf(format, args...))
	}
	status, _ := fakeHTTPRequest(t, http.MethodGet, h.GitHub().URL()+"/not-modelled", "")
	if status != http.StatusNotImplemented {
		t.Fatalf("unmodelled request status = %d, want 501", status)
	}
	h.GitHub().Inject(Fault{Endpoint: "GET /repos/example/project/branches/main/protection", Status: http.StatusTooManyRequests})
	h.GitHub().CompleteCheck("missing-head", 999, "success")
	h.Stop()
	message := strings.Join(reported, "\n")
	for _, want := range []string{
		"unmodelled fake GitHub requests",
		"/not-modelled",
		"unconsumed fake GitHub faults",
		"GET /repos/example/project/branches/main/protection",
		"fake GitHub handler errors",
		"check-run 999 not found",
		"== state snapshot ==",
	} {
		if !strings.Contains(message, want) {
			t.Fatalf("Stop report missing %q:\n%s", want, message)
		}
	}
}

// TestEventuallyDiagnosticsAndTimeoutMessage checks harness Eventually and its timeout diagnostics.
func TestEventuallyDiagnosticsAndTimeoutMessage(t *testing.T) {
	h := startHarness(t, WithTier(TierL1), WithTimeout(5*time.Second))
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := h.Service().TickNow(ctx, "main"); err != nil {
		t.Fatalf("TickNow: %v", err)
	}
	if _, err := h.Service().Pause(ctx, train.PauseRequest{Target: "main", Reason: "wait", RequestedBy: "ops"}); err != nil {
		t.Fatalf("Pause: %v", err)
	}
	h.Eventually(2*time.Second, func() bool { return true })
	Eventually(t, time.Second, func() bool { return true })
	ok, message := h.eventually(20*time.Millisecond, func() bool { return false })
	if ok {
		t.Fatal("eventually succeeded for a false condition")
	}
	for _, want := range []string{
		"condition not satisfied within",
		"== state snapshot ==",
		"target=main",
		"== events tail ==",
		"target_paused",
		"== fake GitHub requests tail ==",
		"/repos/",
	} {
		if !strings.Contains(message, want) {
			t.Fatalf("timeout message missing %q:\n%s", want, message)
		}
	}
}
