package observe

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	nethttp "net/http"
	"net/url"
	"strings"
	"testing"
	"time"

	speedhttp "github.com/vislake/speed/pkg/http"
	speedlog "github.com/vislake/speed/pkg/log"

	"github.com/wangzw/merge-train/internal/metrics"
	"github.com/wangzw/merge-train/internal/problem"
)

type dispatcherFunc func(from context.Context, endpoint string, w nethttp.ResponseWriter, r *nethttp.Request) error

func (f dispatcherFunc) Dispatch(from context.Context, endpoint string, w nethttp.ResponseWriter, r *nethttp.Request) error {
	return f(from, endpoint, w, r)
}

func respondJSON(w nethttp.ResponseWriter, status int, body string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_, _ = io.WriteString(w, body)
}

// TestClientStatusRequestAndDecode checks status dispatch path, headers and response decoding.
func TestClientStatusRequestAndDecode(t *testing.T) {
	var (
		method     string
		path       string
		rawQuery   string
		endpoint   string
		from       context.Context
		reqCtx     context.Context
		requestNil bool
	)
	dispatcher := dispatcherFunc(func(fctx context.Context, ep string, w nethttp.ResponseWriter, r *nethttp.Request) error {
		method = r.Method
		path = r.URL.Path
		rawQuery = r.URL.RawQuery
		endpoint = ep
		from = fctx
		reqCtx = r.Context()
		requestNil = r.Body == nil
		respondJSON(w, 200, `{
			"target": "integ/release-1",
			"target_head": "head-1",
			"next_base": "base-1",
			"segments": [
				{
					"segment_id": 41,
					"kind": "segment",
					"branch": "train/integ/release-1/1",
					"base": "b",
					"head": "h",
					"state": "failed",
					"check_pr": 7,
					"tag": "issue-61",
					"requested_by": "session-a",
					"accepted_at": "2026-12-14T09:31:02Z",
					"blocked_by": "failure_pending",
					"blocked_detail": null,
					"failure": {"checks": [{"check": "unit"}]}
				}
			],
			"resources": {
				"self-hosted-linux": {"online": 8, "busy": 2, "pending": 1, "available": 5},
				"hosted": {"max_concurrent_jobs": 20, "in_progress": 6, "pending": 2, "available": null}
			},
			"broken": {"since": "2026-12-14T09:00:00Z", "failing": {"checks": []}, "last_passed": "last"},
			"paused": false,
			"observed_at": "2026-12-14T09:40:05Z",
			"cursor": 1842
		}`)
		return nil
	})
	client := newDispatcherClient(dispatcher, "api")
	caller := context.Background()

	status, perr, err := client.Status(caller, "integ/release-1")
	if err != nil || perr != nil {
		t.Fatalf("Status() = _, perr=%v, err=%v; want success", perr, err)
	}
	if method != nethttp.MethodGet {
		t.Errorf("method = %q, want GET", method)
	}
	if path != "/api/v1/trains/integ~release-1/status" {
		t.Errorf("path = %q, want /api/v1/trains/integ~release-1/status", path)
	}
	if rawQuery != "" {
		t.Errorf("raw query = %q, want empty", rawQuery)
	}
	if endpoint != "api" {
		t.Errorf("endpoint = %q, want api", endpoint)
	}
	if !requestNil {
		t.Errorf("request body is non-nil; want GET without body")
	}
	if from != caller {
		t.Errorf("from context was replaced")
	}
	if isInternalDispatch(from) {
		t.Errorf("from context carries internal dispatch marker")
	}
	if !isInternalDispatch(reqCtx) {
		t.Errorf("request context missing internal dispatch marker")
	}
	if metrics.WaitMeterFrom(reqCtx) != nil {
		t.Errorf("internal request context carries a WaitMeter")
	}

	if status.Target != "integ/release-1" || status.TargetHead != "head-1" || status.NextBase != "base-1" {
		t.Errorf("status target fields = %q %q %q", status.Target, status.TargetHead, status.NextBase)
	}
	if status.Cursor != 1842 {
		t.Errorf("cursor = %d, want 1842", status.Cursor)
	}
	if want := time.Date(2026, 12, 14, 9, 40, 5, 0, time.UTC); !status.ObservedAt.Equal(want) {
		t.Errorf("observed_at = %v, want %v", status.ObservedAt, want)
	}
	if len(status.Segments) != 1 {
		t.Fatalf("len(segments) = %d, want 1", len(status.Segments))
	}
	seg := status.Segments[0]
	if seg.SegmentID != 41 || seg.Kind != "segment" || seg.State != "failed" || seg.CheckPR != 7 || seg.BlockedBy != "failure_pending" {
		t.Errorf("segment = %+v", seg)
	}
	if string(seg.BlockedDetail) != "null" {
		t.Errorf("blocked_detail = %q, want null", string(seg.BlockedDetail))
	}
	if !bytes.Contains(seg.Failure, []byte(`"unit"`)) {
		t.Errorf("failure = %q, want raw failure evidence", string(seg.Failure))
	}
	if len(status.Resources) != 2 {
		t.Fatalf("len(resources) = %d, want 2", len(status.Resources))
	}
	selfHosted := status.Resources["self-hosted-linux"]
	if selfHosted.Online != 8 || selfHosted.Busy != 2 || selfHosted.Pending != 1 || selfHosted.Available == nil || *selfHosted.Available != 5 {
		t.Errorf("self-hosted resource = %+v", selfHosted)
	}
	hosted := status.Resources["hosted"]
	if hosted.MaxConcurrentJobs == nil || *hosted.MaxConcurrentJobs != 20 || hosted.InProgress != 6 || hosted.Pending != 2 || hosted.Available != nil {
		t.Errorf("hosted resource = %+v", hosted)
	}
	if status.Broken == nil || status.Broken.LastPassed != "last" || !bytes.Contains(status.Broken.Failing, []byte(`"checks"`)) {
		t.Errorf("broken = %+v", status.Broken)
	}
	if status.Paused != nil {
		t.Errorf("paused = %+v, want nil for false", status.Paused)
	}
}

// TestClientStatusPausedObject checks paused false becomes nil and a paused object is decoded.
func TestClientStatusPausedObject(t *testing.T) {
	dispatcher := dispatcherFunc(func(_ context.Context, _ string, w nethttp.ResponseWriter, _ *nethttp.Request) error {
		respondJSON(w, 200, `{"target":"main","paused":{"since":"2026-12-14T09:50:00Z","reason":"GitHub incident"}}`)
		return nil
	})
	client := newDispatcherClient(dispatcher, "api")
	status, perr, err := client.Status(context.Background(), "main")
	if err != nil || perr != nil {
		t.Fatalf("Status() = _, perr=%v, err=%v", perr, err)
	}
	if status.Paused == nil {
		t.Fatalf("paused = nil, want object")
	}
	if status.Paused.Reason != "GitHub incident" || !status.Paused.Since.Equal(time.Date(2026, 12, 14, 9, 50, 0, 0, time.UTC)) {
		t.Errorf("paused = %+v", status.Paused)
	}
}

// TestClientEventsRequestAndDecode checks events query parameters, raw event preservation and next cursor decoding.
func TestClientEventsRequestAndDecode(t *testing.T) {
	var path, rawQuery string
	dispatcher := dispatcherFunc(func(_ context.Context, _ string, w nethttp.ResponseWriter, r *nethttp.Request) error {
		path = r.URL.Path
		rawQuery = r.URL.RawQuery
		respondJSON(w, 200, `{
			"events": [
				{"id": 1843, "type": "segment_failed", "at": "2026-12-14T09:42:10Z", "segment_id": 42},
				{"id": 1844, "type": "target_paused"}
			],
			"next_cursor": 1844,
			"has_more": true
		}`)
		return nil
	})
	client := newDispatcherClient(dispatcher, "api")
	events, perr, err := client.Events(context.Background(), "team/x", 1842, 30, 50)
	if err != nil || perr != nil {
		t.Fatalf("Events() = _, perr=%v, err=%v", perr, err)
	}
	if path != "/api/v1/trains/team~x/events" {
		t.Errorf("path = %q, want /api/v1/trains/team~x/events", path)
	}
	query, err := url.ParseQuery(rawQuery)
	if err != nil {
		t.Fatalf("ParseQuery(%q) = %v", rawQuery, err)
	}
	if query.Get("since") != "1842" || query.Get("wait") != "30" || query.Get("limit") != "50" {
		t.Errorf("query = %v, want since=1842 wait=30 limit=50", query)
	}
	if len(query) != 3 {
		t.Errorf("query keys = %v, want only since, wait, limit", query)
	}
	if len(events.Events) != 2 || events.NextCursor != 1844 || !events.HasMore {
		t.Errorf("events = %+v", events)
	}
	if !bytes.Contains(events.Events[0], []byte(`"id": 1843`)) {
		t.Errorf("events[0] = %s", events.Events[0])
	}
}

// TestClientReportRequestAndDecode checks report query construction, raw fields and response decoding.
func TestClientReportRequestAndDecode(t *testing.T) {
	reportBody := `{
		"target": "main",
		"from": "2026-12-14T00:00:00Z",
		"to": "2026-12-14T12:00:00Z",
		"landed": [
			{"segment_id": 41, "tag": "issue-41", "base": "b1", "head": "h1", "landed_at": "2026-12-14T09:40:02Z", "duration_seconds": 540}
		],
		"voided": [
			{"segment_id": 42, "tag": "issue-42", "reason": "cancelled", "reason_detail": "cancelled by caller", "voided_at": "2026-12-14T09:45:00Z"}
		],
		"checks": {"runs": 8, "passed": 6, "failed": 2, "median_run_seconds": 420},
		"rates": {
			"first_pass": 0.75,
			"first_pass_numerator": 3,
			"first_pass_denominator": 4,
			"median_time_to_land_seconds": 900
		},
		"breakages": [
			{"since": "2026-12-14T01:00:00Z", "failing": {"checks": [{"check": "unit"}]}, "closed_at": "2026-12-14T01:30:00Z"},
			{"since": "2026-12-14T11:00:00Z", "failing": {"checks": []}}
		],
		"retries": 2,
		"urgent_inserts": 1,
		"has_more": {"landed": false, "voided": true, "breakages": false},
		"performance": {
			"histograms": [
				{"name": "merge_train_check_run_duration_seconds", "labels": {"result": "passed"}, "bounds": [5], "counts": [1, 1], "sum_seconds": 3, "count": 1}
			],
			"jobs": [{"name": "unit", "runs": 8, "passed": 6, "failed": 2, "median_seconds": 300, "p90_seconds": 420}]
		}
	}`
	t.Run("with since and limit", func(t *testing.T) {
		var path, rawQuery string
		dispatcher := dispatcherFunc(func(_ context.Context, _ string, w nethttp.ResponseWriter, r *nethttp.Request) error {
			path = r.URL.Path
			rawQuery = r.URL.RawQuery
			respondJSON(w, 200, reportBody)
			return nil
		})
		client := newDispatcherClient(dispatcher, "api")
		since := time.Date(2026, 12, 14, 0, 0, 0, 0, time.UTC)
		report, perr, err := client.Report(context.Background(), "main", &since, 1000)
		if err != nil || perr != nil {
			t.Fatalf("Report() = _, perr=%v, err=%v", perr, err)
		}
		if path != "/api/v1/trains/main/report" {
			t.Errorf("path = %q", path)
		}
		query, err := url.ParseQuery(rawQuery)
		if err != nil {
			t.Fatalf("ParseQuery(%q) = %v", rawQuery, err)
		}
		if query.Get("since") != "2026-12-14T00:00:00Z" || query.Get("limit") != "1000" {
			t.Errorf("query = %v", query)
		}
		if report.Target != "main" || report.Retries != 2 || report.UrgentInserts != 1 {
			t.Errorf("report flags = %+v", report)
		}
		if wantFrom := time.Date(2026, 12, 14, 0, 0, 0, 0, time.UTC); !report.From.Equal(wantFrom) {
			t.Errorf("from = %v, want %v", report.From, wantFrom)
		}
		if len(report.Landed) != 1 {
			t.Fatalf("len(landed) = %d, want 1", len(report.Landed))
		}
		if report.Landed[0].SegmentID != 41 || report.Landed[0].DurationSeconds != 540 {
			t.Errorf("landed = %+v", report.Landed)
		}
		if len(report.Voided) != 1 {
			t.Fatalf("len(voided) = %d, want 1", len(report.Voided))
		}
		if report.Voided[0].Reason != "cancelled" {
			t.Errorf("voided = %+v", report.Voided)
		}
		requireReportItemTag(t, "landed", report.Landed[0], "issue-41")
		requireReportItemTag(t, "voided", report.Voided[0], "issue-42")
		if report.Checks.Runs != 8 || report.Checks.Passed != 6 || report.Checks.Failed != 2 || report.Checks.MedianRunSeconds != 420 {
			t.Errorf("checks = %+v", report.Checks)
		}
		if report.Rates.FirstPass != 0.75 || report.Rates.FirstPassNumerator != 3 || report.Rates.FirstPassDenominator != 4 || report.Rates.MedianTimeToLandSeconds != 900 {
			t.Errorf("rates = %+v", report.Rates)
		}
		if len(report.Breakages) != 2 {
			t.Fatalf("len(breakages) = %d, want 2", len(report.Breakages))
		}
		if report.Breakages[0].ClosedAt == nil || !report.Breakages[0].ClosedAt.Equal(time.Date(2026, 12, 14, 1, 30, 0, 0, time.UTC)) {
			t.Errorf("breakages[0].closed_at = %v", report.Breakages[0].ClosedAt)
		}
		if report.Breakages[1].ClosedAt != nil {
			t.Errorf("breakages[1].closed_at = %v, want nil", report.Breakages[1].ClosedAt)
		}
		if !bytes.Contains(report.Performance, []byte(`"merge_train_check_run_duration_seconds"`)) {
			t.Errorf("performance = %s", report.Performance)
		}
		if !bytes.Contains(report.HasMore, []byte(`"voided": true`)) {
			t.Errorf("has_more = %s", report.HasMore)
		}
	})

	t.Run("without since or limit", func(t *testing.T) {
		var rawQuery string
		dispatcher := dispatcherFunc(func(_ context.Context, _ string, w nethttp.ResponseWriter, r *nethttp.Request) error {
			rawQuery = r.URL.RawQuery
			respondJSON(w, 200, `{"target":"main","landed":[],"voided":[],"breakages":[]}`)
			return nil
		})
		client := newDispatcherClient(dispatcher, "api")
		report, perr, err := client.Report(context.Background(), "main", nil, 0)
		if err != nil || perr != nil {
			t.Fatalf("Report() = _, perr=%v, err=%v", perr, err)
		}
		if rawQuery != "" {
			t.Errorf("raw query = %q, want empty", rawQuery)
		}
		if report.Target != "main" || len(report.Landed) != 0 || len(report.Voided) != 0 || len(report.Breakages) != 0 {
			t.Errorf("report = %+v", report)
		}
	})

	t.Run("empty tag", func(t *testing.T) {
		dispatcher := dispatcherFunc(func(_ context.Context, _ string, w nethttp.ResponseWriter, _ *nethttp.Request) error {
			respondJSON(w, 200, `{
				"target": "main",
				"landed": [
					{"segment_id": 41, "tag": "", "base": "b1", "head": "h1", "landed_at": "2026-12-14T09:40:02Z", "duration_seconds": 1}
				],
				"voided": [
					{"segment_id": 42, "tag": "", "reason": "cancelled", "reason_detail": "why", "voided_at": "2026-12-14T09:45:00Z"}
				]
			}`)
			return nil
		})
		client := newDispatcherClient(dispatcher, "api")
		report, perr, err := client.Report(context.Background(), "main", nil, 0)
		if err != nil || perr != nil {
			t.Fatalf("Report() = _, perr=%v, err=%v", perr, err)
		}
		if len(report.Landed) != 1 || len(report.Voided) != 1 {
			t.Fatalf("landed/voided = %d/%d, want 1/1", len(report.Landed), len(report.Voided))
		}
		requireReportItemTag(t, "landed", report.Landed[0], "")
		requireReportItemTag(t, "voided", report.Voided[0], "")
	})
}

func requireReportItemTag(t *testing.T, label string, value any, want string) {
	t.Helper()
	raw, err := json.Marshal(value)
	if err != nil {
		t.Fatalf("marshal %s: %v", label, err)
	}
	var fields map[string]any
	if err := json.Unmarshal(raw, &fields); err != nil {
		t.Fatalf("unmarshal %s: %v", label, err)
	}
	tag, ok := fields["tag"]
	if !ok {
		t.Errorf("%s JSON has no tag field: %s", label, raw)
		return
	}
	if tag != want {
		t.Errorf("%s tag = %v, want %q", label, tag, want)
	}
}

// TestClientConfigRequestAndDecode checks config dispatch path and target list decoding.
func TestClientConfigRequestAndDecode(t *testing.T) {
	var method, path, rawQuery string
	dispatcher := dispatcherFunc(func(_ context.Context, _ string, w nethttp.ResponseWriter, r *nethttp.Request) error {
		method = r.Method
		path = r.URL.Path
		rawQuery = r.URL.RawQuery
		respondJSON(w, 200, `{
			"default_target": "main",
			"targets": [
				{"name": "main", "source": "configured"},
				{"name": "integ/release-1", "source": "implicit"}
			],
			"train_capacity": 8
		}`)
		return nil
	})
	client := newDispatcherClient(dispatcher, "api")
	config, perr, err := client.Config(context.Background())
	if err != nil || perr != nil {
		t.Fatalf("Config() = _, perr=%v, err=%v", perr, err)
	}
	if method != nethttp.MethodGet || path != "/api/v1/trains/config" || rawQuery != "" {
		t.Errorf("request = %s %s?%s", method, path, rawQuery)
	}
	if len(config.Targets) != 2 {
		t.Fatalf("len(targets) = %d, want 2", len(config.Targets))
	}
	if config.Targets[0].Name != "main" || config.Targets[0].Source != "configured" ||
		config.Targets[1].Name != "integ/release-1" || config.Targets[1].Source != "implicit" {
		t.Errorf("targets = %+v", config.Targets)
	}
}

// TestClientContextCancellation checks caller cancellation aborts every train dispatch with context errors.
func TestClientContextCancellation(t *testing.T) {
	t.Run("cancelled during dispatch", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		var propagated bool
		dispatcher := dispatcherFunc(func(_ context.Context, _ string, _ nethttp.ResponseWriter, r *nethttp.Request) error {
			cancel()
			select {
			case <-r.Context().Done():
				propagated = true
				return r.Context().Err()
			default:
				return errors.New("dispatch context was not cancelled")
			}
		})
		client := newDispatcherClient(dispatcher, "api")
		_, _, err := client.Status(ctx, "main")
		if err == nil || !errors.Is(err, context.Canceled) {
			t.Fatalf("Status() error = %v, want context.Canceled", err)
		}
		if !propagated {
			t.Errorf("request context did not observe caller cancellation")
		}
	})

	t.Run("cancelled before call", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		called := false
		dispatcher := dispatcherFunc(func(_ context.Context, _ string, _ nethttp.ResponseWriter, _ *nethttp.Request) error {
			called = true
			return nil
		})
		client := newDispatcherClient(dispatcher, "api")
		_, _, err := client.Config(ctx)
		if err == nil || !errors.Is(err, context.Canceled) {
			t.Fatalf("Config() error = %v, want context.Canceled", err)
		}
		if called {
			t.Errorf("dispatcher was called for an already cancelled context")
		}
	})

	t.Run("cancelled after dispatch", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		dispatcher := dispatcherFunc(func(_ context.Context, _ string, w nethttp.ResponseWriter, _ *nethttp.Request) error {
			cancel()
			respondJSON(w, 200, `{"targets":[]}`)
			return nil
		})
		client := newDispatcherClient(dispatcher, "api")
		_, _, err := client.Config(ctx)
		if err == nil || !errors.Is(err, context.Canceled) {
			t.Fatalf("Config() error = %v, want context.Canceled", err)
		}
	})
}

// TestClientWaitMeterMaskingAndAccumulation checks internal dispatch contexts shadow the outer wait meter and mark dispatch state.
func TestClientWaitMeterMaskingAndAccumulation(t *testing.T) {
	outer := metrics.NewWaitMeter()
	outer.AddWait(3 * time.Second)
	ctx := metrics.WithWaitMeter(context.Background(), outer)
	var sawFromMeter, sawRequestMeter, sawMarker, forgedFromMarker bool
	dispatcher := dispatcherFunc(func(from context.Context, _ string, w nethttp.ResponseWriter, r *nethttp.Request) error {
		sawFromMeter = metrics.WaitMeterFrom(from) == outer
		sawRequestMeter = metrics.WaitMeterFrom(r.Context()) != nil
		sawMarker = isInternalDispatch(r.Context())
		forgedFromMarker = isInternalDispatch(from)
		metrics.WaitMeterFrom(r.Context()).AddWait(5 * time.Second)
		respondJSON(w, 200, `{"events":[],"next_cursor":1842,"has_more":false}`)
		return nil
	})
	client := newDispatcherClient(dispatcher, "api")
	events, perr, err := client.Events(ctx, "main", 1842, 5, 200)
	if err != nil || perr != nil {
		t.Fatalf("Events() = _, perr=%v, err=%v, events=%+v", perr, err, events)
	}
	if !sawFromMeter {
		t.Errorf("from context lost caller WaitMeter")
	}
	if sawRequestMeter {
		t.Errorf("internal request context kept WaitMeter; want shadowed nil")
	}
	if !sawMarker {
		t.Errorf("internal request context missing dispatch marker")
	}
	if forgedFromMarker {
		t.Errorf("from context carries dispatch marker")
	}
	outer.AddWait(2 * time.Second)
	if got, want := outer.Total(), 5*time.Second; got != want {
		t.Errorf("outer WaitMeter total = %v, want %v (inner additions must not accumulate)", got, want)
	}
}

// TestClientProblemPassthrough checks 4xx problem documents preserve status, type, detail, extensions and headers.
func TestClientProblemPassthrough(t *testing.T) {
	t.Run("410 with extensions and headers", func(t *testing.T) {
		dispatcher := dispatcherFunc(func(_ context.Context, _ string, w nethttp.ResponseWriter, _ *nethttp.Request) error {
			w.Header().Set("Content-Type", "application/problem+json")
			w.Header().Set("Retry-After", "17")
			w.Header().Set("X-Trace", "abc")
			w.WriteHeader(410)
			_, _ = io.WriteString(w, `{
				"type": "urn:merge-train:cursor-expired",
				"title": "Cursor expired",
				"status": 410,
				"detail": "since is before retention",
				"instance": "/api/v1/trains/main/events",
				"oldest_supported_cursor": 100,
				"latest_cursor": 1842,
				"nested": {"items": [1, true]},
				"nullable": null
			}`)
			return nil
		})
		client := newDispatcherClient(dispatcher, "api")
		events, perr, err := client.Events(context.Background(), "main", 1, 0, 200)
		if err != nil {
			t.Fatalf("Events() error = %v, want nil", err)
		}
		if perr == nil {
			t.Fatalf("Events() problem = nil, want *problem.Error")
		}
		if events.NextCursor != 0 || events.Events != nil {
			t.Errorf("Events() returned non-zero result alongside problem: %+v", events)
		}
		if perr.Status != 410 || perr.Type != "urn:merge-train:cursor-expired" || perr.Title != "Cursor expired" || perr.Detail != "since is before retention" {
			t.Errorf("problem = %+v", perr)
		}
		if perr.Ext["oldest_supported_cursor"] != float64(100) || perr.Ext["latest_cursor"] != float64(1842) {
			t.Errorf("extensions = %v", perr.Ext)
		}
		nested, ok := perr.Ext["nested"].(map[string]any)
		if !ok || len(nested["items"].([]any)) != 2 {
			t.Errorf("nested extension = %#v", perr.Ext["nested"])
		}
		if value, exists := perr.Ext["nullable"]; !exists || value != nil {
			t.Errorf("nullable extension = %v, exists=%v", value, exists)
		}
		for _, reserved := range []string{"type", "title", "status", "detail", "instance"} {
			if _, exists := perr.Ext[reserved]; exists {
				t.Errorf("extension map contains reserved field %q", reserved)
			}
		}
		if perr.Headers["Retry-After"] != "17" || perr.Headers["X-Trace"] != "abc" {
			t.Errorf("headers = %v", perr.Headers)
		}
		if _, exists := perr.Headers["Content-Type"]; exists {
			t.Errorf("headers unexpectedly carry Content-Type: %v", perr.Headers)
		}
	})

	t.Run("400 with allowed targets", func(t *testing.T) {
		dispatcher := dispatcherFunc(func(_ context.Context, _ string, w nethttp.ResponseWriter, _ *nethttp.Request) error {
			w.Header().Set("Content-Type", "application/problem+json")
			w.WriteHeader(400)
			_, _ = io.WriteString(w, `{
				"type": "urn:merge-train:invalid-request",
				"title": "Invalid request",
				"status": 400,
				"detail": "target is not allowed",
				"target": "feature/x",
				"allowed_targets": ["main", "integ/*"]
			}`)
			return nil
		})
		client := newDispatcherClient(dispatcher, "api")
		_, perr, err := client.Report(context.Background(), "feature/x", nil, 0)
		if err != nil || perr == nil {
			t.Fatalf("Report() perr=%v err=%v, want problem", perr, err)
		}
		if perr.Status != 400 || perr.Type != "urn:merge-train:invalid-request" {
			t.Errorf("problem = %+v", perr)
		}
		if perr.Ext["target"] != "feature/x" {
			t.Errorf("target ext = %v", perr.Ext["target"])
		}
		allowed, ok := perr.Ext["allowed_targets"].([]any)
		if !ok || len(allowed) != 2 || allowed[0] != "main" || allowed[1] != "integ/*" {
			t.Errorf("allowed_targets = %#v", perr.Ext["allowed_targets"])
		}
	})

	t.Run("invalid problem document", func(t *testing.T) {
		dispatcher := dispatcherFunc(func(_ context.Context, _ string, w nethttp.ResponseWriter, _ *nethttp.Request) error {
			w.WriteHeader(500)
			_, _ = io.WriteString(w, `{"type":"x"}`)
			return nil
		})
		client := newDispatcherClient(dispatcher, "api")
		_, perr, err := client.Status(context.Background(), "main")
		if err == nil || perr != nil {
			t.Errorf("5xx must be an error, got perr=%v err=%v", perr, err)
		}

		badCustomer := dispatcherFunc(func(_ context.Context, _ string, w nethttp.ResponseWriter, _ *nethttp.Request) error {
			w.WriteHeader(400)
			_, _ = io.WriteString(w, `{`)
			return nil
		})
		client = newDispatcherClient(badCustomer, "api")
		_, perr, err = client.Status(context.Background(), "main")
		if err == nil || perr != nil {
			t.Errorf("malformed 4xx must be an error, got perr=%v err=%v", perr, err)
		}
	})
}

// TestClientErrorClassification checks dispatch, transport, 5xx and redirect failures map to errors without leaking bodies.
func TestClientErrorClassification(t *testing.T) {
	transportErr := errors.New("connection reset by peer")
	tests := []struct {
		name        string
		dispatchErr error
		status      int
		body        string
		wantInvalid bool
		wantErrIs   error
		wantText    string
	}{
		{
			name:        "unknown endpoint",
			dispatchErr: speedhttp.ErrUnknownEndpoint,
			wantInvalid: true,
			wantErrIs:   speedhttp.ErrUnknownEndpoint,
		},
		{
			name:        "not accepting",
			dispatchErr: speedhttp.ErrNotAccepting,
			wantInvalid: false,
			wantErrIs:   speedhttp.ErrNotAccepting,
		},
		{
			name:        "transport failure",
			dispatchErr: transportErr,
			wantInvalid: false,
			wantErrIs:   transportErr,
		},
		{
			name:        "500",
			status:      500,
			body:        `{"detail":"internal secret token"}`,
			wantInvalid: false,
			wantText:    "HTTP 500",
		},
		{
			name:        "503",
			status:      503,
			body:        `{"type":"urn:merge-train:rate-limited"}`,
			wantInvalid: false,
			wantText:    "HTTP 503",
		},
		{
			name:        "redirect",
			status:      302,
			body:        ``,
			wantInvalid: false,
			wantText:    "HTTP 302",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			dispatcher := dispatcherFunc(func(_ context.Context, _ string, w nethttp.ResponseWriter, _ *nethttp.Request) error {
				if tt.dispatchErr != nil {
					return tt.dispatchErr
				}
				w.WriteHeader(tt.status)
				_, _ = io.WriteString(w, tt.body)
				return nil
			})
			client := newDispatcherClient(dispatcher, "api")
			_, perr, err := client.Status(context.Background(), "main")
			if err == nil {
				t.Fatalf("Status() error = nil, want error")
			}
			if perr != nil {
				t.Errorf("Status() problem = %+v, want nil", perr)
			}
			if got := errors.Is(err, errInvalidTrainEndpoint); got != tt.wantInvalid {
				t.Errorf("errors.Is(err, errInvalidTrainEndpoint) = %v, want %v (err=%v)", got, tt.wantInvalid, err)
			}
			if tt.wantErrIs != nil && !errors.Is(err, tt.wantErrIs) {
				t.Errorf("errors.Is(err, %v) = false (err=%v)", tt.wantErrIs, err)
			}
			if tt.wantText != "" && !strings.Contains(err.Error(), tt.wantText) {
				t.Errorf("error = %q, want text %q", err.Error(), tt.wantText)
			}
			if strings.Contains(err.Error(), "internal secret token") {
				t.Errorf("error leaks response body: %q", err.Error())
			}
		})
	}
}

// TestClientDecodeFailures checks malformed 2xx responses fail decoding for every train reader method.
func TestClientDecodeFailures(t *testing.T) {
	tests := []struct {
		name string
		call func(*dispatcherClient) (any, *problem.Error, error)
	}{
		{
			name: "status",
			call: func(c *dispatcherClient) (any, *problem.Error, error) {
				v, perr, err := c.Status(context.Background(), "main")
				return v, perr, err
			},
		},
		{
			name: "events",
			call: func(c *dispatcherClient) (any, *problem.Error, error) {
				v, perr, err := c.Events(context.Background(), "main", 0, 0, 10)
				return v, perr, err
			},
		},
		{
			name: "report",
			call: func(c *dispatcherClient) (any, *problem.Error, error) {
				v, perr, err := c.Report(context.Background(), "main", nil, 0)
				return v, perr, err
			},
		},
		{
			name: "config",
			call: func(c *dispatcherClient) (any, *problem.Error, error) {
				v, perr, err := c.Config(context.Background())
				return v, perr, err
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			dispatcher := dispatcherFunc(func(_ context.Context, _ string, w nethttp.ResponseWriter, _ *nethttp.Request) error {
				respondJSON(w, 200, `{"target":`)
				return nil
			})
			client := newDispatcherClient(dispatcher, "api")
			_, perr, err := tt.call(client)
			if err == nil {
				t.Fatalf("%s bad JSON error = nil, want error", tt.name)
			}
			if perr != nil {
				t.Errorf("%s bad JSON problem = %+v, want nil", tt.name, perr)
			}
			if !strings.Contains(err.Error(), "decode") {
				t.Errorf("%s error = %q, want decode classification", tt.name, err.Error())
			}
		})
	}
}

// TestClientInheritsTraceLoggerContext checks dispatched requests inherit trace logger attributes from the caller context.
func TestClientInheritsTraceLoggerContext(t *testing.T) {
	var buf bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelInfo}))
	ctx := speedlog.WithAttrs(speedlog.WithLogger(context.Background(), logger), "trace_id", "trace-123", "span_id", "span-456")
	dispatcher := dispatcherFunc(func(_ context.Context, _ string, w nethttp.ResponseWriter, r *nethttp.Request) error {
		speedlog.FromContext(r.Context()).Info("dispatch probe")
		respondJSON(w, 200, `{"targets":[]}`)
		return nil
	})
	client := newDispatcherClient(dispatcher, "api")
	_, perr, err := client.Config(ctx)
	if err != nil || perr != nil {
		t.Fatalf("Config() = _, perr=%v, err=%v", perr, err)
	}
	out := buf.String()
	if !strings.Contains(out, "trace_id=trace-123") || !strings.Contains(out, "span_id=span-456") {
		t.Errorf("dispatched request did not inherit trace logger context: %q", out)
	}
}

// TestClientTargetPathEncoding checks target slash encoding and decoding round trips.
func TestClientTargetPathEncoding(t *testing.T) {
	tests := []struct {
		target  string
		encoded string
	}{
		{target: "main", encoded: "main"},
		{target: "integ/release-1", encoded: "integ~release-1"},
		{target: "team/sub/target", encoded: "team~sub~target"},
	}
	for _, tt := range tests {
		if got := encodeTargetPath(tt.target); got != tt.encoded {
			t.Errorf("encodeTargetPath(%q) = %q, want %q", tt.target, got, tt.encoded)
		}
		if got := decodeTargetPath(tt.encoded); got != tt.target {
			t.Errorf("decodeTargetPath(%q) = %q, want %q", tt.encoded, got, tt.target)
		}
		if got := decodeTargetPath(encodeTargetPath(tt.target)); got != tt.target {
			t.Errorf("round trip(%q) = %q", tt.target, got)
		}
	}
}

// TestClientInternalDispatchMarkerCannotBeForgedByContextValues checks only the private marker function marks internal dispatch.
func TestClientInternalDispatchMarkerCannotBeForgedByContextValues(t *testing.T) {
	if isInternalDispatch(nil) {
		t.Errorf("isInternalDispatch(nil) = true, want false")
	}
	forged := context.WithValue(context.Background(), "internalDispatch", true)
	if isInternalDispatch(forged) {
		t.Errorf("isInternalDispatch accepted a forked context value")
	}
	marked := withInternalDispatch(context.Background())
	if !isInternalDispatch(marked) {
		t.Errorf("isInternalDispatch(marked) = false, want true")
	}
}

// TestClientServerProblemErrors checks 500, 502, 503 and 504 problem documents
// return errors that name the endpoint without passing the problem through.
func TestClientServerProblemErrors(t *testing.T) {
	for _, status := range []int{
		nethttp.StatusInternalServerError,
		nethttp.StatusBadGateway,
		nethttp.StatusServiceUnavailable,
		nethttp.StatusGatewayTimeout,
	} {
		t.Run(nethttp.StatusText(status), func(t *testing.T) {
			dispatcher := dispatcherFunc(func(_ context.Context, _ string, w nethttp.ResponseWriter, _ *nethttp.Request) error {
				w.Header().Set("Content-Type", "application/problem+json")
				w.Header().Set("Retry-After", "2")
				w.WriteHeader(status)
				_, _ = io.WriteString(w, fmt.Sprintf(`{
					"type": "urn:merge-train:github-error",
					"title": "Bad Gateway",
					"status": %d,
					"detail": "GitHub unavailable internal secret",
					"max_targets": 64
				}`, status))
				return nil
			})
			client := newDispatcherClient(dispatcher, "api")
			_, perr, err := client.Status(context.Background(), "main")
			if err == nil {
				t.Fatal("Status() error = nil, want server failure")
			}
			if perr != nil {
				t.Errorf("Status() problem = %+v, want nil", perr)
			}
			for _, want := range []string{`endpoint "api"`, fmt.Sprintf("HTTP %d", status)} {
				if !strings.Contains(err.Error(), want) {
					t.Errorf("error = %q, want %q", err.Error(), want)
				}
			}
			if strings.Contains(err.Error(), "internal secret") || strings.Contains(err.Error(), "max_targets") {
				t.Errorf("error leaks response body: %q", err.Error())
			}
		})
	}
}

// TestClientResponseBufferLimit checks an oversized dispatcher response fails
// with the buffer limit error instead of buffering without bound.
func TestClientResponseBufferLimit(t *testing.T) {
	chunk := bytes.Repeat([]byte("a"), 1<<20)
	dispatcher := dispatcherFunc(func(_ context.Context, _ string, w nethttp.ResponseWriter, _ *nethttp.Request) error {
		w.WriteHeader(nethttp.StatusOK)
		for index := 0; index < maxDispatchResponseBytes/len(chunk)+1; index++ {
			_, _ = w.Write(chunk)
		}
		return nil
	})
	client := newDispatcherClient(dispatcher, "api")
	_, perr, err := client.Config(context.Background())
	if err == nil {
		t.Fatal("Config() error = nil, want response buffer overflow error")
	}
	if !errors.Is(err, errResponseTooLarge) {
		t.Errorf("Config() error = %v, want errResponseTooLarge", err)
	}
	if perr != nil {
		t.Errorf("Config() problem = %+v, want nil", perr)
	}
}

// TestClientReportSincePreservesFractionalSeconds checks Report sends since with
// its fractional seconds intact.
func TestClientReportSincePreservesFractionalSeconds(t *testing.T) {
	since := time.Date(2026, 12, 14, 10, 0, 0, 123456789, time.UTC)
	var query url.Values
	dispatcher := dispatcherFunc(func(_ context.Context, _ string, w nethttp.ResponseWriter, r *nethttp.Request) error {
		query = r.URL.Query()
		respondJSON(w, nethttp.StatusOK, `{"target":"main"}`)
		return nil
	})
	client := newDispatcherClient(dispatcher, "api")
	if _, perr, err := client.Report(context.Background(), "main", &since, 0); err != nil || perr != nil {
		t.Fatalf("Report() = perr %v err %v, want success", perr, err)
	}
	if got := query.Get("since"); got != "2026-12-14T10:00:00.123456789Z" {
		t.Errorf("since query = %q, want fractional RFC3339Nano timestamp", got)
	}
	if query.Has("limit") {
		t.Errorf("query = %v, want omitted limit when zero", query)
	}
}
