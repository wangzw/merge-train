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
	"net/http/httptest"
	"reflect"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"go.opentelemetry.io/otel/trace"

	speedhttp "github.com/vislake/speed/pkg/http"
	speedlog "github.com/vislake/speed/pkg/log"
	"github.com/vislake/speed/pkg/observability"

	"github.com/wangzw/merge-train/internal/problem"
)

type viewsFakeTrain struct {
	configCalls int
	statusCalls []string
	configFn    func(context.Context) (trainConfig, *problem.Error, error)
	statusFn    func(context.Context, string) (trainStatus, *problem.Error, error)
}

func (f *viewsFakeTrain) Config(ctx context.Context) (trainConfig, *problem.Error, error) {
	f.configCalls++
	if f.configFn == nil {
		return trainConfig{}, nil, errors.New("unexpected train.config call")
	}
	return f.configFn(ctx)
}

func (f *viewsFakeTrain) Status(ctx context.Context, target string) (trainStatus, *problem.Error, error) {
	f.statusCalls = append(f.statusCalls, target)
	if f.statusFn == nil {
		return trainStatus{}, nil, errors.New("unexpected train.status call")
	}
	return f.statusFn(ctx, target)
}

func (f *viewsFakeTrain) Events(context.Context, string, int64, int, int) (trainEvents, *problem.Error, error) {
	return trainEvents{}, nil, errors.New("unexpected train.events call")
}

func (f *viewsFakeTrain) Report(context.Context, string, *time.Time, int) (trainReport, *problem.Error, error) {
	return trainReport{}, nil, errors.New("unexpected train.report call")
}

func viewsIntPtr(value int) *int {
	return &value
}

var viewsWeakETag = regexp.MustCompile(`^W/"[0-9a-f]{64}"$`)

func viewsNewEngine(t *testing.T, service *viewsService) *gin.Engine {
	t.Helper()
	gin.SetMode(gin.TestMode)
	engine := gin.New()
	engine.GET("/api/v1/observe/trains", trainsOperation.Handle(service.handleTrains))
	engine.GET("/api/v1/observe/trains/:target", trainOperation.Handle(service.handleTrain))
	return engine
}

func viewsRequest(engine *gin.Engine, method, path string, headers map[string]string) *httptest.ResponseRecorder {
	request := httptest.NewRequest(method, path, nil)
	for name, value := range headers {
		request.Header.Set(name, value)
	}
	recorder := httptest.NewRecorder()
	engine.ServeHTTP(recorder, request)
	return recorder
}

func viewsNewLogger(buf *bytes.Buffer) *slog.Logger {
	return slog.New(slog.NewJSONHandler(buf, &slog.HandlerOptions{Level: slog.LevelDebug}))
}

func viewsLogRecords(t *testing.T, buf *bytes.Buffer) []map[string]any {
	t.Helper()
	text := strings.TrimSpace(buf.String())
	if text == "" {
		return nil
	}
	var records []map[string]any
	for _, line := range strings.Split(text, "\n") {
		if strings.TrimSpace(line) == "" {
			continue
		}
		var record map[string]any
		if err := json.Unmarshal([]byte(line), &record); err != nil {
			t.Fatalf("decode log line %q: %v", line, err)
		}
		records = append(records, record)
	}
	return records
}

func viewsSingleLogRecord(t *testing.T, buf *bytes.Buffer) map[string]any {
	t.Helper()
	records := viewsLogRecords(t, buf)
	if len(records) != 1 {
		t.Fatalf("log records = %d, want 1: %v", len(records), records)
	}
	return records[0]
}

func observeTestTraceContext(t *testing.T, traceHex, spanHex string) context.Context {
	t.Helper()
	traceID, err := trace.TraceIDFromHex(traceHex)
	if err != nil {
		t.Fatalf("trace id %q: %v", traceHex, err)
	}
	spanID, err := trace.SpanIDFromHex(spanHex)
	if err != nil {
		t.Fatalf("span id %q: %v", spanHex, err)
	}
	sc := trace.NewSpanContext(trace.SpanContextConfig{
		TraceID:    traceID,
		SpanID:     spanID,
		TraceFlags: trace.FlagsSampled,
	})
	return trace.ContextWithSpanContext(context.Background(), sc)
}

func observeTestHTTPRequestContext(base *slog.Logger, ctx context.Context) context.Context {
	httpLogger := base.With(speedlog.ModuleAttrKey, "http")
	ctx = speedlog.WithLogger(ctx, httpLogger)
	sc := trace.SpanFromContext(ctx).SpanContext()
	return speedlog.WithAttrs(ctx,
		observability.TraceIDKey, sc.TraceID().String(),
		observability.SpanIDKey, sc.SpanID().String())
}

func observeTestRequireSingleModuleRecord(t *testing.T, buf *bytes.Buffer, traceHex, spanHex string) map[string]any {
	t.Helper()
	text := strings.TrimSpace(buf.String())
	if text == "" {
		t.Fatal("log buffer is empty")
	}
	lines := strings.Split(text, "\n")
	if len(lines) != 1 {
		t.Fatalf("log lines = %d, want 1: %q", len(lines), text)
	}
	line := lines[0]
	if got := strings.Count(line, `"module":`); got != 1 {
		t.Fatalf("module attributes = %d, want 1: %s", got, line)
	}
	var record map[string]any
	if err := json.Unmarshal([]byte(line), &record); err != nil {
		t.Fatalf("decode log line %q: %v", line, err)
	}
	if record["module"] != "observe" {
		t.Errorf("module = %v, want observe: %v", record["module"], record)
	}
	if traceHex != "" && (record["trace_id"] != traceHex || record["span_id"] != spanHex) {
		t.Errorf("trace attrs = %v/%v, want %s/%s", record["trace_id"], record["span_id"], traceHex, spanHex)
	}
	return record
}

func viewsRequireLogFields(t *testing.T, record map[string]any, operation, target string) string {
	t.Helper()
	if record["msg"] != "observe.train_read_failed" {
		t.Errorf("log msg = %v, want observe.train_read_failed", record["msg"])
	}
	if record["level"] != "ERROR" {
		t.Errorf("log level = %v, want ERROR", record["level"])
	}
	if record["operation"] != operation {
		t.Errorf("log operation = %v, want %q", record["operation"], operation)
	}
	if record["target"] != target {
		t.Errorf("log target = %v, want %q", record["target"], target)
	}
	cause, _ := record["cause"].(string)
	if cause == "" {
		t.Error("log cause is empty")
	}
	return cause
}

func viewsRequireProblem(t *testing.T, err error, status int, problemType string) *problem.Error {
	t.Helper()
	if err == nil {
		t.Fatalf("error = nil, want status %d type %q", status, problemType)
	}
	perr, ok := err.(*problem.Error)
	if !ok {
		t.Fatalf("error = %T, want *problem.Error", err)
	}
	if perr.Status != status {
		t.Errorf("problem status = %d, want %d", perr.Status, status)
	}
	if perr.Type != problemType {
		t.Errorf("problem type = %q, want %q", perr.Type, problemType)
	}
	if perr.Title == "" {
		t.Error("problem title is empty")
	}
	if perr.Detail == "" {
		t.Error("problem detail is empty")
	}
	return perr
}

func viewsDecodeJSON[T any](t *testing.T, body []byte) T {
	t.Helper()
	var out T
	if err := json.Unmarshal(body, &out); err != nil {
		t.Fatalf("decode response %s: %v", body, err)
	}
	return out
}

// TestProjectTrainViewMapping checks train status fields project into the train view with computed phases and ages.
func TestProjectTrainViewMapping(t *testing.T) {
	now := time.Date(2026, 12, 14, 10, 0, 0, 0, time.UTC)
	observed := time.Date(2026, 12, 14, 9, 40, 5, 0, time.UTC)
	failureRaw := json.RawMessage(`{"checks":[{"check":"unit","run_id":902,"tests":["TestCacheEviction"]}],"diff_files":["internal/cache/eviction.go"],"diff_file_count":1,"attempts":1}`)
	detailRaw := json.RawMessage(`{"pool":"self-hosted-linux","available":2}`)
	brokenSince := time.Date(2026, 12, 14, 8, 0, 0, 0, time.UTC)
	pausedSince := time.Date(2026, 12, 14, 8, 30, 0, 0, time.UTC)
	status := trainStatus{
		Target:     "main",
		TargetHead: "target-head",
		NextBase:   "next-base",
		Segments: []trainSegment{
			{
				SegmentID:     41,
				Kind:          "segment",
				Branch:        "train/main/1",
				Base:          "b1",
				Head:          "h1",
				State:         "passed",
				CheckPR:       101,
				Tag:           "issue-61",
				RequestedBy:   "session-a",
				AcceptedAt:    now.Add(-10 * time.Second),
				BlockedBy:     "none",
				BlockedDetail: json.RawMessage(`null`),
				Failure:       json.RawMessage(`null`),
			},
			{
				SegmentID:     42,
				Kind:          "urgent",
				Branch:        "train/main/2",
				Base:          "b2",
				Head:          "h2",
				State:         "failed",
				Tag:           "issue-66",
				RequestedBy:   "session-b",
				AcceptedAt:    now.Add(-5*time.Second - 900*time.Millisecond),
				BlockedBy:     "failure_pending",
				BlockedDetail: detailRaw,
				Failure:       failureRaw,
			},
			{
				SegmentID:     43,
				Kind:          "segment",
				Branch:        "train/main/3",
				Base:          "b3",
				Head:          "h3",
				State:         "checking",
				Tag:           "issue-70",
				RequestedBy:   "session-c",
				AcceptedAt:    now.Add(time.Minute),
				BlockedBy:     "waiting_for_check",
				BlockedDetail: json.RawMessage(`"2 required checks pending"`),
			},
		},
		Resources: map[string]trainResource{
			"self-hosted-windows": {Online: 2, Busy: 1, Pending: 1, Available: viewsIntPtr(1), MaxConcurrentJobs: viewsIntPtr(9), InProgress: 7},
			"hosted":              {Online: 5, Busy: 4, Pending: 2, Available: nil, MaxConcurrentJobs: viewsIntPtr(20), InProgress: 6},
			"self-hosted-linux":   {Online: 8, Busy: 2, Pending: 1, Available: viewsIntPtr(5)},
			"self-hosted-mac":     {},
		},
		Broken: &trainBreakage{
			Since:      brokenSince,
			Failing:    json.RawMessage(`{"checks":[{"check":"unit","conclusion":"failure"}]}`),
			LastPassed: "last-passed",
		},
		Paused:     &trainPaused{Since: pausedSince, Reason: "maintenance"},
		ObservedAt: observed,
		Cursor:     1842,
	}

	view := projectTrainView(status, now)

	if view.Schema != trainViewSchema {
		t.Errorf("Schema = %q, want %q", view.Schema, trainViewSchema)
	}
	if view.Target != "main" || view.Head != "target-head" || view.NextBase != "next-base" {
		t.Errorf("target fields = %q %q %q", view.Target, view.Head, view.NextBase)
	}
	if view.Cursor != 1842 || !view.ObservedAt.Equal(observed) {
		t.Errorf("cursor/observed_at = %d %v", view.Cursor, view.ObservedAt)
	}
	if view.Phase != "paused" {
		t.Errorf("Phase = %q, want paused", view.Phase)
	}
	if len(view.Segments) != 3 {
		t.Fatalf("len(Segments) = %d, want 3", len(view.Segments))
	}
	first := view.Segments[0]
	if first.ID != 41 || first.Position != 1 || first.Kind != "segment" || first.Branch != "train/main/1" ||
		first.Base != "b1" || first.Head != "h1" || first.State != "passed" || first.Phase != "ready" ||
		first.Tag != "issue-61" || first.RequestedBy != "session-a" {
		t.Errorf("segment[0] = %+v", first)
	}
	if !first.AcceptedAt.Equal(now.Add(-10*time.Second)) || first.AgeSeconds != 10 {
		t.Errorf("segment[0] accepted_at/age = %v/%d", first.AcceptedAt, first.AgeSeconds)
	}
	if first.Blocker.Reason != "none" || string(first.Blocker.Detail) != "null" || string(first.Failure) != "null" {
		t.Errorf("segment[0] blocker/failure = %+v %q", first.Blocker, string(first.Failure))
	}
	second := view.Segments[1]
	if second.ID != 42 || second.Position != 2 || second.Kind != "urgent" || second.State != "failed" || second.Phase != "failed" {
		t.Errorf("segment[1] = %+v", second)
	}
	if second.AgeSeconds != 5 {
		t.Errorf("segment[1] AgeSeconds = %d, want 5", second.AgeSeconds)
	}
	if second.Blocker.Reason != "failure_pending" || !bytes.Equal(second.Blocker.Detail, detailRaw) {
		t.Errorf("segment[1] blocker = %+v detail %q", second.Blocker, string(second.Blocker.Detail))
	}
	if !bytes.Equal(second.Failure, failureRaw) {
		t.Errorf("segment[1] failure = %q, want %q", string(second.Failure), string(failureRaw))
	}
	third := view.Segments[2]
	if third.ID != 43 || third.Position != 3 || third.State != "checking" || third.Phase != "checking" {
		t.Errorf("segment[2] = %+v", third)
	}
	if third.AgeSeconds != 0 {
		t.Errorf("segment[2] AgeSeconds = %d, want 0", third.AgeSeconds)
	}
	if third.Blocker.Reason != "waiting_for_check" || string(third.Blocker.Detail) != `"2 required checks pending"` {
		t.Errorf("segment[2] blocker = %+v detail %q", third.Blocker, string(third.Blocker.Detail))
	}
	if len(third.Failure) != 0 {
		t.Errorf("segment[2] failure = %q, want empty", string(third.Failure))
	}

	if view.Breakage == nil {
		t.Fatal("Breakage = nil, want object")
	}
	if !view.Breakage.Since.Equal(brokenSince) {
		t.Errorf("Breakage.Since = %v, want %v", view.Breakage.Since, brokenSince)
	}
	if string(view.Breakage.Failing) != `{"checks":[{"check":"unit","conclusion":"failure"}]}` {
		t.Errorf("Breakage.Failing = %s", view.Breakage.Failing)
	}
	if view.Breakage.LastPassed == nil || *view.Breakage.LastPassed != "last-passed" {
		t.Errorf("Breakage.LastPassed = %v, want last-passed", view.Breakage.LastPassed)
	}
	if view.Paused == nil || !view.Paused.Since.Equal(pausedSince) || view.Paused.Reason != "maintenance" {
		t.Errorf("Paused = %+v", view.Paused)
	}

	if len(view.Resources) != 4 {
		t.Fatalf("len(Resources) = %d, want 4: %+v", len(view.Resources), view.Resources)
	}
	hosted := view.Resources[0]
	if hosted.Pool != "hosted" || hosted.Kind != "hosted" || hosted.Online != 0 || hosted.Busy != 0 ||
		hosted.Pending != 2 || hosted.MaxConcurrentJobs == nil || *hosted.MaxConcurrentJobs != 20 ||
		hosted.InProgress != 6 || hosted.Available != nil {
		t.Errorf("hosted resource = %+v", hosted)
	}
	linux := view.Resources[1]
	if linux.Pool != "self-hosted-linux" || linux.Kind != "self-hosted" || linux.Online != 8 || linux.Busy != 2 ||
		linux.Pending != 1 || linux.MaxConcurrentJobs != nil || linux.InProgress != 0 ||
		linux.Available == nil || *linux.Available != 5 {
		t.Errorf("linux resource = %+v", linux)
	}
	mac := view.Resources[2]
	if mac.Pool != "self-hosted-mac" || mac.Kind != "self-hosted" || mac.Online != 0 || mac.Busy != 0 ||
		mac.Pending != 0 || mac.MaxConcurrentJobs != nil || mac.InProgress != 0 || mac.Available != nil {
		t.Errorf("mac resource = %+v", mac)
	}
	windows := view.Resources[3]
	if windows.Pool != "self-hosted-windows" || windows.Kind != "self-hosted" || windows.Online != 2 ||
		windows.Busy != 1 || windows.Pending != 1 || windows.MaxConcurrentJobs != nil ||
		windows.InProgress != 0 || windows.Available == nil || *windows.Available != 1 {
		t.Errorf("windows resource = %+v", windows)
	}

	encoded, err := json.Marshal(view)
	if err != nil {
		t.Fatalf("marshal view: %v", err)
	}
	var document map[string]json.RawMessage
	if err := json.Unmarshal(encoded, &document); err != nil {
		t.Fatalf("unmarshal view document: %v", err)
	}
	var segments []map[string]json.RawMessage
	if err := json.Unmarshal(document["segments"], &segments); err != nil {
		t.Fatalf("unmarshal segments: %v", err)
	}
	if string(segments[0]["failure"]) != "null" {
		t.Errorf("segment[0] JSON failure = %s, want null", segments[0]["failure"])
	}
	if string(segments[2]["failure"]) != "null" {
		t.Errorf("segment[2] JSON failure = %s, want null", segments[2]["failure"])
	}
	var expectedFailure any
	if err := json.Unmarshal(failureRaw, &expectedFailure); err != nil {
		t.Fatal(err)
	}
	var actualFailure any
	if err := json.Unmarshal(segments[1]["failure"], &actualFailure); err != nil {
		t.Fatalf("unmarshal projected failure: %v", err)
	}
	if !reflect.DeepEqual(actualFailure, expectedFailure) {
		t.Errorf("projected failure = %v, want %v", actualFailure, expectedFailure)
	}
}

// TestProjectTrainViewFromTrainJSON checks train.status JSON decodes and projects raw failure and blocker detail.
func TestProjectTrainViewFromTrainJSON(t *testing.T) {
	now := time.Date(2026, 12, 14, 10, 0, 0, 0, time.UTC)
	const payload = `{
		"target": "main",
		"target_head": "head-0",
		"next_base": "base-0",
		"segments": [
			{
				"segment_id": 1,
				"kind": "segment",
				"branch": "train/main/1",
				"base": "base-0",
				"head": "head-1",
				"state": "passed",
				"check_pr": 7,
				"tag": "tag-1",
				"requested_by": "session-a",
				"accepted_at": "2026-12-14T09:59:50Z",
				"blocked_by": "none",
				"blocked_detail": null,
				"failure": null
			}
		],
		"resources": {
			"hosted": { "max_concurrent_jobs": null, "in_progress": 0, "pending": 0, "available": null }
		},
		"broken": {
			"since": "2026-12-14T09:00:00Z",
			"failing": { "checks": [ { "check": "unit" } ] },
			"last_passed": null
		},
		"paused": false,
		"observed_at": "2026-12-14T10:00:00Z",
		"cursor": 7
	}`
	var status trainStatus
	if err := json.Unmarshal([]byte(payload), &status); err != nil {
		t.Fatalf("unmarshal train status: %v", err)
	}
	view := projectTrainView(status, now)
	if view.Paused != nil {
		t.Errorf("Paused = %+v, want nil for paused=false", view.Paused)
	}
	if view.Phase != "broken" {
		t.Errorf("Phase = %q, want broken", view.Phase)
	}
	if view.Breakage == nil {
		t.Fatal("Breakage = nil, want object")
	}
	if view.Breakage.LastPassed != nil {
		t.Errorf("Breakage.LastPassed = %v, want nil", *view.Breakage.LastPassed)
	}
	var expectedFailing any
	if err := json.Unmarshal([]byte(`{"checks":[{"check":"unit"}]}`), &expectedFailing); err != nil {
		t.Fatal(err)
	}
	var actualFailing any
	if err := json.Unmarshal(view.Breakage.Failing, &actualFailing); err != nil {
		t.Fatalf("unmarshal projected failing: %v", err)
	}
	if !reflect.DeepEqual(actualFailing, expectedFailing) {
		t.Errorf("Breakage.Failing = %v, want %v", actualFailing, expectedFailing)
	}
	if len(view.Segments) != 1 || view.Segments[0].Phase != "ready" || view.Segments[0].AgeSeconds != 10 {
		t.Fatalf("Segments = %+v", view.Segments)
	}
	if len(view.Resources) != 1 {
		t.Fatalf("Resources = %+v", view.Resources)
	}
	hosted := view.Resources[0]
	if hosted.Kind != "hosted" || hosted.Pool != "hosted" || hosted.MaxConcurrentJobs != nil || hosted.Available != nil {
		t.Errorf("hosted resource = %+v", hosted)
	}
}

// TestProjectTrainViewEmptyCollections checks empty train view arrays are empty slices and nullable fields null.
func TestProjectTrainViewEmptyCollections(t *testing.T) {
	now := time.Date(2026, 12, 14, 10, 0, 0, 0, time.UTC)
	observed := time.Date(2026, 12, 14, 9, 40, 5, 0, time.UTC)
	view := projectTrainView(trainStatus{
		Target:     "empty",
		Cursor:     3,
		ObservedAt: observed,
	}, now)
	if view.Phase != "idle" {
		t.Errorf("Phase = %q, want idle", view.Phase)
	}
	if view.Segments == nil || len(view.Segments) != 0 {
		t.Errorf("Segments = %#v, want non-nil empty slice", view.Segments)
	}
	if view.Resources == nil || len(view.Resources) != 0 {
		t.Errorf("Resources = %#v, want non-nil empty slice", view.Resources)
	}
	if view.Breakage != nil || view.Paused != nil {
		t.Errorf("Breakage/Paused = %v/%v, want nil", view.Breakage, view.Paused)
	}
	encoded, err := json.Marshal(view)
	if err != nil {
		t.Fatalf("marshal view: %v", err)
	}
	var document map[string]json.RawMessage
	if err := json.Unmarshal(encoded, &document); err != nil {
		t.Fatalf("unmarshal view document: %v", err)
	}
	for field, want := range map[string]string{
		"segments":  "[]",
		"resources": "[]",
		"breakage":  "null",
		"paused":    "null",
	} {
		if got := string(document[field]); got != want {
			t.Errorf("%s = %s, want %s", field, got, want)
		}
	}
}

// TestProjectTrainViewSegmentPhases checks every segment state and blocked reason maps to its display phase.
func TestProjectTrainViewSegmentPhases(t *testing.T) {
	now := time.Date(2026, 12, 14, 10, 0, 0, 0, time.UTC)
	cases := []struct {
		name      string
		state     string
		blockedBy string
		want      string
	}{
		{name: "accepted", state: "accepted", blockedBy: "resources", want: "queued"},
		{name: "accepted with none", state: "accepted", blockedBy: "none", want: "queued"},
		{name: "checking", state: "checking", blockedBy: "waiting_for_check", want: "checking"},
		{name: "failed", state: "failed", blockedBy: "failure_pending", want: "failed"},
		{name: "passed predecessor not landed", state: "passed", blockedBy: "predecessor_not_landed", want: "waiting"},
		{name: "passed none", state: "passed", blockedBy: "none", want: "ready"},
		{name: "passed branch protected", state: "passed", blockedBy: "branch_protected", want: "blocked"},
		{name: "passed breakage", state: "passed", blockedBy: "breakage", want: "blocked"},
		{name: "passed paused", state: "passed", blockedBy: "paused", want: "blocked"},
		{name: "passed resources", state: "passed", blockedBy: "resources", want: "blocked"},
		{name: "passed waiting for check", state: "passed", blockedBy: "waiting_for_check", want: "blocked"},
		{name: "passed failure pending", state: "passed", blockedBy: "failure_pending", want: "blocked"},
		{name: "passed missing blocked_by", state: "passed", blockedBy: "", want: "blocked"},
		{name: "missing state", state: "", blockedBy: "none", want: "blocked"},
		{name: "unknown state", state: "landed", blockedBy: "none", want: "blocked"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			status := trainStatus{
				Target: "main",
				Segments: []trainSegment{{
					SegmentID:  1,
					State:      tc.state,
					BlockedBy:  tc.blockedBy,
					AcceptedAt: now,
				}},
			}
			view := projectTrainView(status, now)
			if len(view.Segments) != 1 {
				t.Fatalf("len(Segments) = %d, want 1", len(view.Segments))
			}
			if got := view.Segments[0].Phase; got != tc.want {
				t.Errorf("phase = %q, want %q", got, tc.want)
			}
		})
	}
}

// TestProjectTrainViewTargetPhasePriority checks target phase precedence across paused, broken, failed, running and idle.
func TestProjectTrainViewTargetPhasePriority(t *testing.T) {
	now := time.Date(2026, 12, 14, 10, 0, 0, 0, time.UTC)
	paused := &trainPaused{Since: now.Add(-time.Hour), Reason: "maintenance"}
	broken := &trainBreakage{Since: now.Add(-time.Hour), Failing: json.RawMessage(`null`)}
	failedSegment := trainSegment{SegmentID: 1, State: "failed", BlockedBy: "failure_pending", AcceptedAt: now}
	passedSegment := trainSegment{SegmentID: 2, State: "passed", BlockedBy: "none", AcceptedAt: now}
	acceptedSegment := trainSegment{SegmentID: 3, State: "accepted", BlockedBy: "resources", AcceptedAt: now}
	cases := []struct {
		name   string
		status trainStatus
		want   string
	}{
		{
			name: "paused wins over broken and failed",
			status: trainStatus{
				Paused:   paused,
				Broken:   broken,
				Segments: []trainSegment{failedSegment},
			},
			want: "paused",
		},
		{
			name:   "paused only",
			status: trainStatus{Paused: paused},
			want:   "paused",
		},
		{
			name: "broken wins over failed",
			status: trainStatus{
				Broken:   broken,
				Segments: []trainSegment{passedSegment, failedSegment},
			},
			want: "broken",
		},
		{
			name: "failed segment",
			status: trainStatus{
				Segments: []trainSegment{passedSegment, failedSegment},
			},
			want: "failed",
		},
		{
			name: "running with unlanded segments",
			status: trainStatus{
				Segments: []trainSegment{acceptedSegment, passedSegment},
			},
			want: "running",
		},
		{
			name:   "idle with no segments",
			status: trainStatus{},
			want:   "idle",
		},
		{
			name:   "idle with empty segment slice",
			status: trainStatus{Segments: []trainSegment{}},
			want:   "idle",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			tc.status.Target = "main"
			view := projectTrainView(tc.status, now)
			if view.Phase != tc.want {
				t.Errorf("Phase = %q, want %q", view.Phase, tc.want)
			}
		})
	}
}

// TestProjectTrainViewResources checks self-hosted and hosted resource shapes, sorting and nullable fields.
func TestProjectTrainViewResources(t *testing.T) {
	t.Run("self hosted ignores hosted fields", func(t *testing.T) {
		available := 5
		maxConcurrent := 99
		resources := projectResources(map[string]trainResource{
			"linux": {
				Online:            8,
				Busy:              2,
				Pending:           1,
				Available:         &available,
				MaxConcurrentJobs: &maxConcurrent,
				InProgress:        4,
			},
		})
		if len(resources) != 1 {
			t.Fatalf("len(resources) = %d, want 1", len(resources))
		}
		got := resources[0]
		if got.Pool != "linux" || got.Kind != "self-hosted" || got.Online != 8 || got.Busy != 2 ||
			got.Pending != 1 || got.MaxConcurrentJobs != nil || got.InProgress != 0 ||
			got.Available == nil || *got.Available != 5 {
			t.Errorf("resource = %+v", got)
		}
		available = 100
		maxConcurrent = 100
		if *got.Available != 5 || got.MaxConcurrentJobs != nil {
			t.Errorf("projected resource aliases input pointers: %+v", got)
		}
	})

	t.Run("hosted bounded and unbounded", func(t *testing.T) {
		available := 12
		maxConcurrent := 20
		resources := projectResources(map[string]trainResource{
			"hosted": {
				Online:            3,
				Busy:              2,
				Pending:           2,
				Available:         &available,
				MaxConcurrentJobs: &maxConcurrent,
				InProgress:        6,
			},
		})
		if len(resources) != 1 {
			t.Fatalf("len(resources) = %d, want 1", len(resources))
		}
		got := resources[0]
		if got.Pool != "hosted" || got.Kind != "hosted" || got.Online != 0 || got.Busy != 0 ||
			got.Pending != 2 || got.MaxConcurrentJobs == nil || *got.MaxConcurrentJobs != 20 ||
			got.InProgress != 6 || got.Available == nil || *got.Available != 12 {
			t.Errorf("bounded hosted = %+v", got)
		}
		unbounded := projectResources(map[string]trainResource{
			"hosted": {MaxConcurrentJobs: nil, Available: nil, InProgress: 1, Pending: 3},
		})
		if len(unbounded) != 1 {
			t.Fatalf("len(unbounded) = %d, want 1", len(unbounded))
		}
		got = unbounded[0]
		if got.Kind != "hosted" || got.Pool != "hosted" || got.MaxConcurrentJobs != nil ||
			got.Available != nil || got.InProgress != 1 || got.Pending != 3 {
			t.Errorf("unbounded hosted = %+v", got)
		}
		encoded, err := json.Marshal(got)
		if err != nil {
			t.Fatalf("marshal hosted: %v", err)
		}
		if !strings.Contains(string(encoded), `"max_concurrent_jobs":null`) ||
			!strings.Contains(string(encoded), `"available":null`) {
			t.Errorf("hosted JSON = %s, want null concurrency and availability", encoded)
		}
	})

	t.Run("sorted by kind then pool", func(t *testing.T) {
		resources := projectResources(map[string]trainResource{
			"zeta":        {Online: 1},
			"hosted":      {InProgress: 1},
			"alpha":       {Online: 1},
			"self-hosted": {Online: 1},
		})
		var got []string
		for _, resource := range resources {
			got = append(got, resource.Kind+"/"+resource.Pool)
		}
		want := []string{
			"hosted/hosted",
			"self-hosted/alpha",
			"self-hosted/self-hosted",
			"self-hosted/zeta",
		}
		if !reflect.DeepEqual(got, want) {
			t.Errorf("resource order = %v, want %v", got, want)
		}
	})

	t.Run("empty resources is non nil", func(t *testing.T) {
		if resources := projectResources(nil); resources == nil || len(resources) != 0 {
			t.Errorf("projectResources(nil) = %#v, want non-nil empty slice", resources)
		}
	})
}

// TestETagMatching checks weak, wildcard and list matching for a weak ETag value.
func TestETagMatching(t *testing.T) {
	etag := `"main-1842-1000"`
	weak := "W/" + etag
	matchCases := []struct {
		name        string
		ifNoneMatch string
		want        bool
	}{
		{name: "empty", ifNoneMatch: "", want: false},
		{name: "whitespace", ifNoneMatch: "   ", want: false},
		{name: "weak exact", ifNoneMatch: weak, want: true},
		{name: "strong equivalent", ifNoneMatch: etag, want: true},
		{name: "lowercase weak candidate", ifNoneMatch: "w/" + etag, want: true},
		{name: "weak candidate with spaces", ifNoneMatch: "  W/" + etag + "  ", want: true},
		{name: "list", ifNoneMatch: `"other", W/` + etag + `, "another"`, want: true},
		{name: "wildcard", ifNoneMatch: "*", want: true},
		{name: "different cursor", ifNoneMatch: `"main-1843-1000"`, want: false},
		{name: "different target", ifNoneMatch: `"other-1842-1000"`, want: false},
		{name: "different time", ifNoneMatch: `"main-1842-1001"`, want: false},
		{name: "malformed list", ifNoneMatch: `"unterminated`, want: false},
	}
	for _, tc := range matchCases {
		t.Run(tc.name, func(t *testing.T) {
			if got := etagMatches(tc.ifNoneMatch, weak); got != tc.want {
				t.Errorf("etagMatches(%q, %s) = %v, want %v", tc.ifNoneMatch, weak, got, tc.want)
			}
		})
	}
	if !etagMatches(`W/`+etag, "W/"+etag) {
		t.Error("etagMatches did not match two weak forms")
	}
}

// TestFleetViewSummaryAndOrdering checks fleet entries sort by target and summarize cursor, segments and state.
func TestFleetViewSummaryAndOrdering(t *testing.T) {
	observedAt := func(hour int) time.Time {
		return time.Date(2026, 12, 14, 10, hour, 0, 0, time.UTC)
	}
	statuses := map[string]trainStatus{
		"zeta": {
			Target:     "zeta",
			TargetHead: "head-zeta",
			NextBase:   "base-zeta",
			Cursor:     10,
			ObservedAt: observedAt(1),
			Segments: []trainSegment{
				{State: "passed"},
				{State: "failed"},
			},
			Paused: &trainPaused{Since: observedAt(0), Reason: "maintenance"},
		},
		"alpha": {
			Target:     "alpha",
			TargetHead: "head-alpha",
			NextBase:   "base-alpha",
			Cursor:     20,
			ObservedAt: observedAt(2),
			Segments:   []trainSegment{{State: "checking"}},
		},
		"integ/release-1": {
			Target:     "integ/release-1",
			TargetHead: "head-integ",
			NextBase:   "base-integ",
			Cursor:     30,
			ObservedAt: observedAt(3),
			Segments: []trainSegment{
				{State: "passed"},
				{State: "failed"},
			},
		},
		"delta": {
			Target:     "delta",
			TargetHead: "head-delta",
			NextBase:   "base-delta",
			Cursor:     40,
			ObservedAt: observedAt(4),
			Segments:   []trainSegment{{State: "passed"}},
			Broken:     &trainBreakage{Since: observedAt(0), Failing: json.RawMessage(`null`)},
		},
		"epsilon": {
			Target:     "epsilon",
			TargetHead: "head-epsilon",
			NextBase:   "base-epsilon",
			Cursor:     50,
			ObservedAt: observedAt(5),
		},
	}
	fake := &viewsFakeTrain{
		configFn: func(context.Context) (trainConfig, *problem.Error, error) {
			return trainConfig{Targets: []trainConfigTarget{
				{Name: "zeta", Source: "implicit"},
				{Name: "epsilon", Source: "configured"},
				{Name: "alpha", Source: "implicit"},
				{Name: "integ/release-1", Source: "configured"},
				{Name: "delta", Source: "implicit"},
			}}, nil, nil
		},
		statusFn: func(_ context.Context, target string) (trainStatus, *problem.Error, error) {
			status, ok := statuses[target]
			if !ok {
				return trainStatus{}, nil, fmt.Errorf("unexpected target %q", target)
			}
			return status, nil, nil
		},
	}
	var logs bytes.Buffer
	service := newViewsService(fake, viewsNewLogger(&logs), func() time.Time { return observedAt(6) })
	engine := viewsNewEngine(t, service)

	recorder := viewsRequest(engine, nethttp.MethodGet, "/api/v1/observe/trains", nil)
	if recorder.Code != nethttp.StatusOK {
		t.Fatalf("status = %d, want 200: %s", recorder.Code, recorder.Body.String())
	}
	if got := recorder.Header().Get("Content-Type"); got != observeJSONMediaType {
		t.Errorf("Content-Type = %q, want %q", got, observeJSONMediaType)
	}
	if got := recorder.Header().Get(observeHeaderSchema); got != observeSchema {
		t.Errorf("%s = %q, want %q", observeHeaderSchema, got, observeSchema)
	}
	if got := recorder.Header().Get(observeHeaderCacheControl); got != observeCacheControlValue {
		t.Errorf("%s = %q, want %q", observeHeaderCacheControl, got, observeCacheControlValue)
	}

	view := viewsDecodeJSON[FleetView](t, recorder.Body.Bytes())
	if view.Schema != fleetViewSchema {
		t.Errorf("Schema = %q, want %q", view.Schema, fleetViewSchema)
	}
	wantOrder := []string{"alpha", "delta", "epsilon", "integ/release-1", "zeta"}
	gotOrder := make([]string, 0, len(view.Targets))
	for _, entry := range view.Targets {
		gotOrder = append(gotOrder, entry.Target)
	}
	if !reflect.DeepEqual(gotOrder, wantOrder) {
		t.Fatalf("target order = %v, want %v", gotOrder, wantOrder)
	}
	if !reflect.DeepEqual(fake.statusCalls, wantOrder) {
		t.Errorf("train.status calls = %v, want %v", fake.statusCalls, wantOrder)
	}

	expected := []FleetEntry{
		{Target: "alpha", Source: "implicit", Phase: "running", Cursor: 20, Head: "head-alpha", NextBase: "base-alpha", OpenSegments: 1, FailedSegments: 0, Broken: false, Paused: false, ObservedAt: observedAt(2)},
		{Target: "delta", Source: "implicit", Phase: "broken", Cursor: 40, Head: "head-delta", NextBase: "base-delta", OpenSegments: 1, FailedSegments: 0, Broken: true, Paused: false, ObservedAt: observedAt(4)},
		{Target: "epsilon", Source: "configured", Phase: "idle", Cursor: 50, Head: "head-epsilon", NextBase: "base-epsilon", OpenSegments: 0, FailedSegments: 0, Broken: false, Paused: false, ObservedAt: observedAt(5)},
		{Target: "integ/release-1", Source: "configured", Phase: "failed", Cursor: 30, Head: "head-integ", NextBase: "base-integ", OpenSegments: 2, FailedSegments: 1, Broken: false, Paused: false, ObservedAt: observedAt(3)},
		{Target: "zeta", Source: "implicit", Phase: "paused", Cursor: 10, Head: "head-zeta", NextBase: "base-zeta", OpenSegments: 2, FailedSegments: 1, Broken: false, Paused: true, ObservedAt: observedAt(1)},
	}
	if len(view.Targets) != len(expected) {
		t.Fatalf("len(Targets) = %d, want %d", len(view.Targets), len(expected))
	}
	for index := range expected {
		got := view.Targets[index]
		want := expected[index]
		if got.Target != want.Target || got.Source != want.Source || got.Phase != want.Phase ||
			got.Cursor != want.Cursor || got.Head != want.Head || got.NextBase != want.NextBase ||
			got.OpenSegments != want.OpenSegments || got.FailedSegments != want.FailedSegments ||
			got.Broken != want.Broken || got.Paused != want.Paused || !got.ObservedAt.Equal(want.ObservedAt) {
			t.Errorf("Targets[%d] = %+v, want %+v", index, got, want)
		}
	}
	if logs.Len() != 0 {
		t.Errorf("unexpected log output: %s", logs.String())
	}
}

// TestFleetSingleTargetFailureAndLogging checks a single failed target becomes phase unknown and logs train_read_failed.
func TestFleetSingleTargetFailureAndLogging(t *testing.T) {
	observed := time.Date(2026, 12, 14, 9, 40, 5, 0, time.UTC)
	betaProblem := &problem.Error{
		Status: nethttp.StatusNotFound,
		Type:   problem.ProblemTypePrefix + "not-found",
		Title:  nethttp.StatusText(nethttp.StatusNotFound),
		Detail: "target beta not found",
	}
	gammaError := errors.New(`dispatch https://alice:secret@example.test/api?cursor=9&token=abc Authorization: Bearer abc.def failed: train.status returned HTTP 502`)
	fake := &viewsFakeTrain{
		configFn: func(context.Context) (trainConfig, *problem.Error, error) {
			return trainConfig{Targets: []trainConfigTarget{
				{Name: "gamma", Source: "implicit"},
				{Name: "beta", Source: "implicit"},
				{Name: "alpha", Source: "configured"},
			}}, nil, nil
		},
		statusFn: func(_ context.Context, target string) (trainStatus, *problem.Error, error) {
			switch target {
			case "alpha":
				return trainStatus{Target: "alpha", TargetHead: "head-alpha", NextBase: "base-alpha", Cursor: 3, ObservedAt: observed}, nil, nil
			case "beta":
				return trainStatus{}, betaProblem, nil
			case "gamma":
				return trainStatus{}, nil, gammaError
			default:
				return trainStatus{}, nil, fmt.Errorf("unexpected target %q", target)
			}
		},
	}
	var logs bytes.Buffer
	service := newViewsService(fake, viewsNewLogger(&logs), func() time.Time { return observed })
	engine := viewsNewEngine(t, service)

	recorder := viewsRequest(engine, nethttp.MethodGet, "/api/v1/observe/trains", nil)
	if recorder.Code != nethttp.StatusOK {
		t.Fatalf("status = %d, want 200: %s", recorder.Code, recorder.Body.String())
	}
	view := viewsDecodeJSON[FleetView](t, recorder.Body.Bytes())
	if len(view.Targets) != 3 {
		t.Fatalf("len(Targets) = %d, want 3", len(view.Targets))
	}
	if !reflect.DeepEqual(fake.statusCalls, []string{"alpha", "beta", "gamma"}) {
		t.Errorf("train.status calls = %v, want sorted targets", fake.statusCalls)
	}
	if view.Targets[0].Target != "alpha" || view.Targets[0].Phase != "idle" || view.Targets[0].Source != "configured" {
		t.Errorf("alpha entry = %+v", view.Targets[0])
	}
	for index, wantTarget := range map[int]string{1: "beta", 2: "gamma"} {
		entry := view.Targets[index]
		if entry.Target != wantTarget || entry.Source != "implicit" || entry.Phase != "unknown" {
			t.Errorf("failed entry = %+v, want target %s source implicit phase unknown", entry, wantTarget)
		}
		if entry.Cursor != 0 || entry.Head != "" || entry.NextBase != "" || entry.OpenSegments != 0 ||
			entry.FailedSegments != 0 || entry.Broken || entry.Paused || !entry.ObservedAt.IsZero() {
			t.Errorf("failed entry %s has non-zero fields: %+v", wantTarget, entry)
		}
	}
	var document struct {
		Targets []map[string]json.RawMessage `json:"targets"`
	}
	if err := json.Unmarshal(recorder.Body.Bytes(), &document); err != nil {
		t.Fatalf("unmarshal target document: %v", err)
	}
	if string(document.Targets[1]["observed_at"]) != `"0001-01-01T00:00:00Z"` {
		t.Errorf("failed observed_at = %s, want zero time", document.Targets[1]["observed_at"])
	}

	record := viewsSingleLogRecord(t, &logs)
	cause := viewsRequireLogFields(t, record, "observe.trains", "gamma")
	if !strings.Contains(cause, "failed") {
		t.Errorf("log cause = %q, want failure context", cause)
	}
	for _, forbidden := range []string{"alice", "secret@", "?cursor", "cursor=9", "token=abc", "abc.def"} {
		if strings.Contains(cause, forbidden) {
			t.Errorf("log cause leaks %q: %q", forbidden, cause)
		}
	}
}

// TestFleetAllTargetsFail checks all targets failing returns 503 dependency unavailable.
func TestFleetAllTargetsFail(t *testing.T) {
	notFound := &problem.Error{
		Status: nethttp.StatusNotFound,
		Type:   problem.ProblemTypePrefix + "not-found",
		Title:  nethttp.StatusText(nethttp.StatusNotFound),
		Detail: "target alpha not found",
	}
	dispatchErr := errors.New("dispatch train.status to api: connection refused")
	newFake := func() *viewsFakeTrain {
		return &viewsFakeTrain{
			configFn: func(context.Context) (trainConfig, *problem.Error, error) {
				return trainConfig{Targets: []trainConfigTarget{
					{Name: "beta", Source: "implicit"},
					{Name: "alpha", Source: "configured"},
				}}, nil, nil
			},
			statusFn: func(_ context.Context, target string) (trainStatus, *problem.Error, error) {
				switch target {
				case "alpha":
					return trainStatus{}, notFound, nil
				case "beta":
					return trainStatus{}, nil, dispatchErr
				default:
					return trainStatus{}, nil, fmt.Errorf("unexpected target %q", target)
				}
			},
		}
	}

	var logs bytes.Buffer
	fake := newFake()
	service := newViewsService(fake, viewsNewLogger(&logs), func() time.Time { return time.Time{} })
	reply, err := service.handleTrains(context.Background(), TrainsRequest{}, &speedhttp.Meta{})
	if reply != nil {
		t.Errorf("reply = %#v, want nil", reply)
	}
	perr := viewsRequireProblem(t, err, nethttp.StatusServiceUnavailable, problem.ProblemTypePrefix+"dependency-unavailable")
	if perr.Ext != nil {
		t.Errorf("problem ext = %v, want nil", perr.Ext)
	}
	if got := perr.Headers[observeHeaderRetryAfter]; got != observeRetryAfterValue {
		t.Errorf("Retry-After = %q, want %q", got, observeRetryAfterValue)
	}
	if !reflect.DeepEqual(fake.statusCalls, []string{"alpha", "beta"}) {
		t.Errorf("train.status calls = %v, want both targets", fake.statusCalls)
	}
	record := viewsSingleLogRecord(t, &logs)
	viewsRequireLogFields(t, record, "observe.trains", "beta")

	t.Run("http status", func(t *testing.T) {
		var httpLogs bytes.Buffer
		httpFake := newFake()
		httpService := newViewsService(httpFake, viewsNewLogger(&httpLogs), func() time.Time { return time.Time{} })
		engine := viewsNewEngine(t, httpService)
		recorder := viewsRequest(engine, nethttp.MethodGet, "/api/v1/observe/trains", nil)
		if recorder.Code != nethttp.StatusServiceUnavailable {
			t.Fatalf("status = %d, want 503: %s", recorder.Code, recorder.Body.String())
		}
		if !strings.Contains(recorder.Body.String(), problem.ProblemTypePrefix+"dependency-unavailable") {
			t.Errorf("body = %s, want dependency-unavailable problem", recorder.Body.String())
		}
	})
}

// TestFleetConfigFailures checks train.config failures map to 503 or 500 with runtime config detail.
func TestFleetConfigFailures(t *testing.T) {
	t.Run("dispatch failure maps to 503", func(t *testing.T) {
		secretErr := errors.New(`dispatch https://alice:secret@example.test/api?token=abc failed`)
		fake := &viewsFakeTrain{
			configFn: func(context.Context) (trainConfig, *problem.Error, error) {
				return trainConfig{}, nil, secretErr
			},
		}
		var logs bytes.Buffer
		service := newViewsService(fake, viewsNewLogger(&logs), func() time.Time { return time.Time{} })
		reply, err := service.handleTrains(context.Background(), TrainsRequest{}, &speedhttp.Meta{})
		if reply != nil {
			t.Errorf("reply = %#v, want nil", reply)
		}
		perr := viewsRequireProblem(t, err, nethttp.StatusServiceUnavailable, problem.ProblemTypePrefix+"dependency-unavailable")
		if perr.Ext != nil {
			t.Errorf("problem ext = %v, want nil", perr.Ext)
		}
		if got := perr.Headers[observeHeaderRetryAfter]; got != observeRetryAfterValue {
			t.Errorf("Retry-After = %q, want %q", got, observeRetryAfterValue)
		}
		if len(fake.statusCalls) != 0 {
			t.Errorf("train.status calls = %v, want none", fake.statusCalls)
		}
		record := viewsSingleLogRecord(t, &logs)
		cause := viewsRequireLogFields(t, record, "observe.trains", "")
		for _, forbidden := range []string{"alice", "secret@", "token=abc"} {
			if strings.Contains(cause, forbidden) {
				t.Errorf("log cause leaks %q: %q", forbidden, cause)
			}
		}
	})

	t.Run("missing endpoint maps to 500", func(t *testing.T) {
		fake := &viewsFakeTrain{
			configFn: func(context.Context) (trainConfig, *problem.Error, error) {
				return trainConfig{}, nil, fmt.Errorf("dispatch: %w", errInvalidTrainEndpoint)
			},
		}
		var logs bytes.Buffer
		service := newViewsService(fake, viewsNewLogger(&logs), func() time.Time { return time.Time{} })
		_, err := service.handleTrains(context.Background(), TrainsRequest{}, &speedhttp.Meta{})
		perr := viewsRequireProblem(t, err, nethttp.StatusInternalServerError, problem.ProblemTypePrefix+"config-error")
		if perr.Ext != nil || perr.Headers != nil {
			t.Errorf("problem ext/headers = %v/%v, want nil", perr.Ext, perr.Headers)
		}
		if len(fake.statusCalls) != 0 {
			t.Errorf("train.status calls = %v, want none", fake.statusCalls)
		}
		record := viewsSingleLogRecord(t, &logs)
		viewsRequireLogFields(t, record, "observe.trains", "")
	})

	t.Run("problem document passes through without logging", func(t *testing.T) {
		want := &problem.Error{
			Status: nethttp.StatusBadRequest,
			Type:   problem.ProblemTypePrefix + "invalid-request",
			Title:  nethttp.StatusText(nethttp.StatusBadRequest),
			Detail: "config rejected",
			Ext:    problem.Extensions{"field": "targets", "allowed": "configured targets"},
		}
		fake := &viewsFakeTrain{
			configFn: func(context.Context) (trainConfig, *problem.Error, error) {
				return trainConfig{}, want, nil
			},
		}
		var logs bytes.Buffer
		service := newViewsService(fake, viewsNewLogger(&logs), func() time.Time { return time.Time{} })
		reply, err := service.handleTrains(context.Background(), TrainsRequest{}, &speedhttp.Meta{})
		if reply != nil {
			t.Errorf("reply = %#v, want nil", reply)
		}
		got, ok := err.(*problem.Error)
		if !ok || got != want {
			t.Fatalf("error = %#v, want the train problem document as-is", err)
		}
		if !reflect.DeepEqual(got.Ext, want.Ext) {
			t.Errorf("extensions = %v, want %v", got.Ext, want.Ext)
		}
		if len(fake.statusCalls) != 0 {
			t.Errorf("train.status calls = %v, want none", fake.statusCalls)
		}
		if logs.Len() != 0 {
			t.Errorf("unexpected log output for problem document: %s", logs.String())
		}
	})
}

// TestFleetEmptyTargets checks empty config targets return an empty fleet array.
func TestFleetEmptyTargets(t *testing.T) {
	cases := []struct {
		name    string
		targets []trainConfigTarget
	}{
		{name: "nil targets", targets: nil},
		{name: "empty targets", targets: []trainConfigTarget{}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			fake := &viewsFakeTrain{
				configFn: func(context.Context) (trainConfig, *problem.Error, error) {
					return trainConfig{Targets: tc.targets}, nil, nil
				},
			}
			var logs bytes.Buffer
			service := newViewsService(fake, viewsNewLogger(&logs), func() time.Time { return time.Time{} })
			engine := viewsNewEngine(t, service)
			recorder := viewsRequest(engine, nethttp.MethodGet, "/api/v1/observe/trains", nil)
			if recorder.Code != nethttp.StatusOK {
				t.Fatalf("status = %d, want 200: %s", recorder.Code, recorder.Body.String())
			}
			wantBody := `{"schema":"merge-train.observe.fleet/v1","targets":[]}`
			if got := recorder.Body.String(); got != wantBody {
				t.Errorf("body = %s, want %s", got, wantBody)
			}
			if len(fake.statusCalls) != 0 {
				t.Errorf("train.status calls = %v, want none", fake.statusCalls)
			}
			if logs.Len() != 0 {
				t.Errorf("unexpected log output: %s", logs.String())
			}
		})
	}
}

// TestFleetAcceptVersionNegotiation checks observe.trains rejects unsupported Accept versions before dispatch.
func TestFleetAcceptVersionNegotiation(t *testing.T) {
	fake := &viewsFakeTrain{
		configFn: func(context.Context) (trainConfig, *problem.Error, error) {
			t.Error("train.config was called despite unsupported Accept")
			return trainConfig{}, nil, nil
		},
	}
	var logs bytes.Buffer
	service := newViewsService(fake, viewsNewLogger(&logs), func() time.Time { return time.Time{} })
	accept := observeAcceptMediaType + "; version=2"

	reply, err := service.handleTrains(context.Background(), TrainsRequest{Accept: accept}, &speedhttp.Meta{})
	if reply != nil {
		t.Errorf("reply = %#v, want nil", reply)
	}
	perr := viewsRequireProblem(t, err, nethttp.StatusNotAcceptable, problem.ProblemTypePrefix+"invalid-request")
	if !reflect.DeepEqual(perr.Ext["supported_schemas"], []string{observeSchema}) {
		t.Errorf("supported_schemas = %#v, want [%s]", perr.Ext["supported_schemas"], observeSchema)
	}
	if perr.Headers != nil {
		t.Errorf("problem headers = %v, want nil", perr.Headers)
	}
	if fake.configCalls != 0 {
		t.Errorf("train.config calls = %d, want 0", fake.configCalls)
	}
	if logs.Len() != 0 {
		t.Errorf("unexpected log output: %s", logs.String())
	}

	engine := viewsNewEngine(t, service)
	recorder := viewsRequest(engine, nethttp.MethodGet, "/api/v1/observe/trains", map[string]string{"Accept": accept})
	if recorder.Code != nethttp.StatusNotAcceptable {
		t.Fatalf("http status = %d, want 406: %s", recorder.Code, recorder.Body.String())
	}
	if fake.configCalls != 0 {
		t.Errorf("train.config calls = %d, want 0", fake.configCalls)
	}
}

// TestTrainViewSuccessAndHeaders checks observe.train path decoding, success headers, ETag and project body.
func TestTrainViewSuccessAndHeaders(t *testing.T) {
	now := time.Date(2026, 12, 14, 10, 0, 0, 0, time.UTC)
	observed := time.Date(2026, 12, 14, 9, 40, 5, 0, time.UTC)
	status := trainStatus{
		Target:     "integ/release-1",
		TargetHead: "head-integ",
		NextBase:   "base-integ",
		Cursor:     1842,
		ObservedAt: observed,
		Segments: []trainSegment{{
			SegmentID:     41,
			Kind:          "segment",
			Branch:        "train/integ/1",
			Base:          "b1",
			Head:          "h1",
			State:         "accepted",
			Tag:           "tag-1",
			RequestedBy:   "session-a",
			AcceptedAt:    now.Add(-10 * time.Second),
			BlockedBy:     "resources",
			BlockedDetail: json.RawMessage(`{"pool":"linux"}`),
			Failure:       json.RawMessage(`null`),
		}},
		Resources: map[string]trainResource{},
	}
	fake := &viewsFakeTrain{
		statusFn: func(_ context.Context, target string) (trainStatus, *problem.Error, error) {
			if target != "integ/release-1" {
				return trainStatus{}, nil, fmt.Errorf("unexpected target %q", target)
			}
			return status, nil, nil
		},
	}
	var logs bytes.Buffer
	service := newViewsService(fake, viewsNewLogger(&logs), func() time.Time { return now })
	engine := viewsNewEngine(t, service)

	recorder := viewsRequest(engine, nethttp.MethodGet, "/api/v1/observe/trains/integ~release-1", nil)
	if recorder.Code != nethttp.StatusOK {
		t.Fatalf("status = %d, want 200: %s", recorder.Code, recorder.Body.String())
	}
	headers := map[string]string{
		"Content-Type":            observeJSONMediaType,
		observeHeaderSchema:       observeSchema,
		observeHeaderCacheControl: observeCacheControlValue,
		observeHeaderCursor:       "1842",
	}
	for name, want := range headers {
		if got := recorder.Header().Get(name); got != want {
			t.Errorf("%s = %q, want %q", name, got, want)
		}
	}
	if etag := recorder.Header().Get(observeHeaderETag); !viewsWeakETag.MatchString(etag) {
		t.Errorf("ETag = %q, want a weak quoted 64-hex digest", etag)
	}
	if !reflect.DeepEqual(fake.statusCalls, []string{"integ/release-1"}) {
		t.Errorf("train.status calls = %v, want decoded target", fake.statusCalls)
	}

	view := viewsDecodeJSON[TrainView](t, recorder.Body.Bytes())
	if view.Schema != trainViewSchema {
		t.Errorf("Schema = %q, want %q", view.Schema, trainViewSchema)
	}
	if view.Target != "integ/release-1" || view.Head != "head-integ" || view.NextBase != "base-integ" ||
		view.Cursor != 1842 || !view.ObservedAt.Equal(observed) || view.Phase != "running" {
		t.Errorf("view top-level = %+v", view)
	}
	if len(view.Segments) != 1 {
		t.Fatalf("len(Segments) = %d, want 1", len(view.Segments))
	}
	segment := view.Segments[0]
	if segment.ID != 41 || segment.Position != 1 || segment.Kind != "segment" || segment.State != "accepted" ||
		segment.Phase != "queued" || segment.Tag != "tag-1" || segment.RequestedBy != "session-a" ||
		segment.AgeSeconds != 10 || segment.Blocker.Reason != "resources" ||
		string(segment.Blocker.Detail) != `{"pool":"linux"}` || string(segment.Failure) != "null" {
		t.Errorf("segment = %+v", segment)
	}
	if view.Breakage != nil || view.Paused != nil {
		t.Errorf("Breakage/Paused = %v/%v, want nil", view.Breakage, view.Paused)
	}
	if view.Resources == nil || len(view.Resources) != 0 {
		t.Errorf("Resources = %#v, want non-nil empty", view.Resources)
	}
	if logs.Len() != 0 {
		t.Errorf("unexpected log output: %s", logs.String())
	}
}

// TestTrainViewNotModified checks matching If-None-Match returns 304 without a body.
func TestTrainViewNotModified(t *testing.T) {
	now := time.Date(2026, 12, 14, 10, 0, 0, 0, time.UTC)
	observed := time.Date(2026, 12, 14, 9, 40, 5, 0, time.UTC)
	status := trainStatus{
		Target:     "main",
		TargetHead: "head-main",
		NextBase:   "base-main",
		Cursor:     1842,
		ObservedAt: observed,
	}
	fake := &viewsFakeTrain{
		statusFn: func(context.Context, string) (trainStatus, *problem.Error, error) {
			return status, nil, nil
		},
	}
	service := newViewsService(fake, slog.New(slog.DiscardHandler), func() time.Time { return now })
	engine := viewsNewEngine(t, service)

	initial := viewsRequest(engine, nethttp.MethodGet, "/api/v1/observe/trains/main", nil)
	if initial.Code != nethttp.StatusOK {
		t.Fatalf("initial status = %d, want 200: %s", initial.Code, initial.Body.String())
	}
	etag := initial.Header().Get(observeHeaderETag)
	if !viewsWeakETag.MatchString(etag) {
		t.Fatalf("initial ETag = %q, want a weak quoted 64-hex digest", etag)
	}
	if initial.Body.Len() == 0 {
		t.Fatal("initial response body is empty")
	}
	strongETag := strings.TrimPrefix(etag, "W/")

	notModified := []struct {
		name        string
		ifNoneMatch string
	}{
		{name: "exact", ifNoneMatch: etag},
		{name: "strong equivalent", ifNoneMatch: strongETag},
		{name: "lowercase weak", ifNoneMatch: "w" + strings.TrimPrefix(etag, "W")},
		{name: "list with weak", ifNoneMatch: `"other", ` + etag},
		{name: "wildcard", ifNoneMatch: "*"},
	}
	for _, tc := range notModified {
		t.Run(tc.name, func(t *testing.T) {
			recorder := viewsRequest(engine, nethttp.MethodGet, "/api/v1/observe/trains/main", map[string]string{
				"If-None-Match": tc.ifNoneMatch,
			})
			if recorder.Code != nethttp.StatusNotModified {
				t.Fatalf("status = %d, want 304: %s", recorder.Code, recorder.Body.String())
			}
			if recorder.Body.Len() != 0 {
				t.Errorf("304 body = %q, want empty", recorder.Body.String())
			}
			if got := recorder.Header().Get(observeHeaderETag); got != etag {
				t.Errorf("304 ETag = %q, want %q", got, etag)
			}
			if got := recorder.Header().Get(observeHeaderCursor); got != "1842" {
				t.Errorf("304 X-Observe-Cursor = %q, want 1842", got)
			}
			if got := recorder.Header().Get(observeHeaderSchema); got != observeSchema {
				t.Errorf("304 X-Observe-Schema = %q, want %q", got, observeSchema)
			}
			if got := recorder.Header().Get(observeHeaderCacheControl); got != observeCacheControlValue {
				t.Errorf("304 Cache-Control = %q, want %q", got, observeCacheControlValue)
			}
			if got := recorder.Header().Get("Content-Type"); got != "" {
				t.Errorf("304 Content-Type = %q, want empty", got)
			}
			if got := recorder.Header().Get(observeHeaderRetryAfter); got != "" {
				t.Errorf("304 Retry-After = %q, want empty", got)
			}
		})
	}

	modified := []struct {
		name        string
		ifNoneMatch string
	}{
		{name: "other etag", ifNoneMatch: `"other"`},
		{name: "weak other", ifNoneMatch: `W/"other"`},
		{name: "different hash", ifNoneMatch: `"` + strings.Repeat("0", 64) + `"`},
		{name: "weak different hash", ifNoneMatch: `W/"` + strings.Repeat("0", 64) + `"`},
	}
	for _, tc := range modified {
		t.Run(tc.name, func(t *testing.T) {
			recorder := viewsRequest(engine, nethttp.MethodGet, "/api/v1/observe/trains/main", map[string]string{
				"If-None-Match": tc.ifNoneMatch,
			})
			if recorder.Code != nethttp.StatusOK {
				t.Fatalf("status = %d, want 200: %s", recorder.Code, recorder.Body.String())
			}
			if recorder.Body.Len() == 0 {
				t.Error("200 response body is empty")
			}
		})
	}
}

// TestTrainViewETagContentChanges checks the ETag follows response content rather than call time.
func TestTrainViewETagContentChanges(t *testing.T) {
	now := time.Date(2026, 12, 14, 10, 0, 0, 0, time.UTC)
	observed := time.Date(2026, 12, 14, 9, 40, 5, 0, time.UTC)
	newStatus := func(state string) trainStatus {
		return trainStatus{
			Target:     "main",
			TargetHead: "head-main",
			NextBase:   "base-main",
			Cursor:     1842,
			ObservedAt: observed,
			Segments: []trainSegment{{
				SegmentID:  41,
				Kind:       "segment",
				Branch:     "train/main/1",
				Base:       "b1",
				Head:       "h1",
				State:      state,
				AcceptedAt: now.Add(-10 * time.Second),
				BlockedBy:  "resources",
			}},
		}
	}

	t.Run("unchanged content returns same etag and 304", func(t *testing.T) {
		status := newStatus("accepted")
		fake := &viewsFakeTrain{
			statusFn: func(context.Context, string) (trainStatus, *problem.Error, error) {
				return status, nil, nil
			},
		}
		service := newViewsService(fake, slog.New(slog.DiscardHandler), func() time.Time { return now })
		engine := viewsNewEngine(t, service)

		first := viewsRequest(engine, nethttp.MethodGet, "/api/v1/observe/trains/main", nil)
		if first.Code != nethttp.StatusOK {
			t.Fatalf("first status = %d, want 200: %s", first.Code, first.Body.String())
		}
		etag := first.Header().Get(observeHeaderETag)
		second := viewsRequest(engine, nethttp.MethodGet, "/api/v1/observe/trains/main", map[string]string{
			"If-None-Match": etag,
		})
		if second.Code != nethttp.StatusNotModified {
			t.Fatalf("second status = %d, want 304: %s", second.Code, second.Body.String())
		}
		if got := second.Header().Get(observeHeaderETag); got != etag {
			t.Errorf("second ETag = %q, want %q", got, etag)
		}
	})

	t.Run("state change with same cursor and observed_at returns new etag and 200", func(t *testing.T) {
		status := newStatus("accepted")
		fake := &viewsFakeTrain{
			statusFn: func(context.Context, string) (trainStatus, *problem.Error, error) {
				return status, nil, nil
			},
		}
		service := newViewsService(fake, slog.New(slog.DiscardHandler), func() time.Time { return now })
		engine := viewsNewEngine(t, service)

		first := viewsRequest(engine, nethttp.MethodGet, "/api/v1/observe/trains/main", nil)
		if first.Code != nethttp.StatusOK {
			t.Fatalf("first status = %d, want 200: %s", first.Code, first.Body.String())
		}
		firstETag := first.Header().Get(observeHeaderETag)

		status.Segments[0].State = "checking"
		second := viewsRequest(engine, nethttp.MethodGet, "/api/v1/observe/trains/main", map[string]string{
			"If-None-Match": firstETag,
		})
		if second.Code != nethttp.StatusOK {
			t.Fatalf("state change status = %d, want 200: %s", second.Code, second.Body.String())
		}
		if secondETag := second.Header().Get(observeHeaderETag); secondETag == firstETag {
			t.Errorf("ETag = %q, want a different tag after segment state change", secondETag)
		}
		if reflect.DeepEqual(first.Body.Bytes(), second.Body.Bytes()) {
			t.Error("response body did not change with segment state")
		}
	})

	t.Run("age_seconds does not change etag", func(t *testing.T) {
		status := newStatus("accepted")
		clock := now
		fake := &viewsFakeTrain{
			statusFn: func(context.Context, string) (trainStatus, *problem.Error, error) {
				return status, nil, nil
			},
		}
		service := newViewsService(fake, slog.New(slog.DiscardHandler), func() time.Time { return clock })
		engine := viewsNewEngine(t, service)

		first := viewsRequest(engine, nethttp.MethodGet, "/api/v1/observe/trains/main", nil)
		if first.Code != nethttp.StatusOK {
			t.Fatalf("first status = %d, want 200: %s", first.Code, first.Body.String())
		}
		etag := first.Header().Get(observeHeaderETag)

		clock = now.Add(30 * time.Second)
		second := viewsRequest(engine, nethttp.MethodGet, "/api/v1/observe/trains/main", nil)
		if second.Code != nethttp.StatusOK {
			t.Fatalf("second status = %d, want 200: %s", second.Code, second.Body.String())
		}
		if got := second.Header().Get(observeHeaderETag); got != etag {
			t.Errorf("ETag after clock advance = %q, want %q", got, etag)
		}
		firstView := viewsDecodeJSON[TrainView](t, first.Body.Bytes())
		secondView := viewsDecodeJSON[TrainView](t, second.Body.Bytes())
		if firstView.Segments[0].AgeSeconds == secondView.Segments[0].AgeSeconds {
			t.Fatalf("age_seconds did not advance: %d then %d",
				firstView.Segments[0].AgeSeconds, secondView.Segments[0].AgeSeconds)
		}
		third := viewsRequest(engine, nethttp.MethodGet, "/api/v1/observe/trains/main", map[string]string{
			"If-None-Match": etag,
		})
		if third.Code != nethttp.StatusNotModified {
			t.Fatalf("conditional status = %d, want 304: %s", third.Code, third.Body.String())
		}
	})
}

// TestTrainViewETagFieldChanges checks that changing any projected train view field changes the ETag.
func TestTrainViewETagFieldChanges(t *testing.T) {
	now := time.Date(2026, 12, 14, 10, 0, 0, 0, time.UTC)
	observed := time.Date(2026, 12, 14, 9, 40, 5, 0, time.UTC)
	baseStatus := func() trainStatus {
		return trainStatus{
			Target:     "main",
			TargetHead: "head-main",
			NextBase:   "base-main",
			Cursor:     1842,
			ObservedAt: observed,
			Segments: []trainSegment{{
				SegmentID:     41,
				Kind:          "segment",
				Branch:        "train/main/1",
				Base:          "b1",
				Head:          "h1",
				State:         "accepted",
				Tag:           "tag-1",
				RequestedBy:   "session-a",
				AcceptedAt:    now.Add(-10 * time.Second),
				BlockedBy:     "resources",
				BlockedDetail: json.RawMessage(`"pool=hosted"`),
				Failure:       json.RawMessage(`null`),
			}},
			Resources: map[string]trainResource{
				"hosted": {MaxConcurrentJobs: viewsIntPtr(4), InProgress: 1, Pending: 0, Available: viewsIntPtr(3)},
			},
			Broken: &trainBreakage{
				Since:      now.Add(-2 * time.Hour),
				Failing:    json.RawMessage(`{"checks":[{"check":"unit"}]}`),
				LastPassed: "head-passed",
			},
			Paused: &trainPaused{Since: now.Add(-time.Hour), Reason: "maintenance"},
		}
	}
	baseETag := trainViewETag(projectTrainView(baseStatus(), now))
	if !viewsWeakETag.MatchString(baseETag) {
		t.Fatalf("base ETag = %q, want a weak quoted 64-hex digest", baseETag)
	}
	cases := []struct {
		name   string
		mutate func(*trainStatus)
	}{
		{name: "target", mutate: func(s *trainStatus) { s.Target = "other" }},
		{name: "cursor", mutate: func(s *trainStatus) { s.Cursor++ }},
		{name: "observed_at", mutate: func(s *trainStatus) { s.ObservedAt = s.ObservedAt.Add(time.Second) }},
		{name: "head", mutate: func(s *trainStatus) { s.TargetHead = "head-other" }},
		{name: "next_base", mutate: func(s *trainStatus) { s.NextBase = "base-other" }},
		{name: "resources", mutate: func(s *trainStatus) {
			s.Resources["hosted"] = trainResource{MaxConcurrentJobs: viewsIntPtr(4), InProgress: 1, Pending: 1, Available: viewsIntPtr(2)}
		}},
		{name: "paused", mutate: func(s *trainStatus) {
			s.Paused = &trainPaused{Since: s.Paused.Since, Reason: "other"}
		}},
		{name: "broken", mutate: func(s *trainStatus) {
			s.Broken = &trainBreakage{Since: s.Broken.Since, Failing: s.Broken.Failing, LastPassed: "other-passed"}
		}},
		{name: "blocked_by", mutate: func(s *trainStatus) { s.Segments[0].BlockedBy = "paused" }},
		{name: "blocked_detail", mutate: func(s *trainStatus) {
			s.Segments[0].BlockedDetail = json.RawMessage(`"pool=linux"`)
		}},
		{name: "failure", mutate: func(s *trainStatus) {
			s.Segments[0].Failure = json.RawMessage(`{"checks":[],"diff_files":[],"diff_file_count":0,"attempts":1}`)
		}},
		{name: "tag", mutate: func(s *trainStatus) { s.Segments[0].Tag = "tag-2" }},
	}
	seen := map[string]string{baseETag: "base"}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			status := baseStatus()
			tc.mutate(&status)
			etag := trainViewETag(projectTrainView(status, now))
			if !viewsWeakETag.MatchString(etag) {
				t.Errorf("ETag = %q, want a weak quoted 64-hex digest", etag)
			}
			if etag == baseETag {
				t.Errorf("ETag for changed %s = %q, want different from base", tc.name, etag)
				return
			}
			if other, ok := seen[etag]; ok {
				t.Errorf("ETag for changed %s collides with %s: %q", tc.name, other, etag)
				return
			}
			seen[etag] = tc.name
		})
	}
}

// TestTrainViewErrors checks observe.train Accept refusal, problem passthrough and error mappings.
func TestTrainViewErrors(t *testing.T) {
	now := time.Date(2026, 12, 14, 10, 0, 0, 0, time.UTC)

	t.Run("accept version 406", func(t *testing.T) {
		fake := &viewsFakeTrain{
			statusFn: func(context.Context, string) (trainStatus, *problem.Error, error) {
				t.Error("train.status was called despite unsupported Accept")
				return trainStatus{}, nil, nil
			},
		}
		var logs bytes.Buffer
		service := newViewsService(fake, viewsNewLogger(&logs), func() time.Time { return now })
		accept := observeAcceptMediaType + "; version=2"
		reply, err := service.handleTrain(context.Background(), TrainRequest{Target: "main", Accept: accept}, &speedhttp.Meta{})
		if reply != nil {
			t.Errorf("reply = %#v, want nil", reply)
		}
		perr := viewsRequireProblem(t, err, nethttp.StatusNotAcceptable, problem.ProblemTypePrefix+"invalid-request")
		if !reflect.DeepEqual(perr.Ext["supported_schemas"], []string{observeSchema}) {
			t.Errorf("supported_schemas = %#v, want [%s]", perr.Ext["supported_schemas"], observeSchema)
		}
		if perr.Headers != nil {
			t.Errorf("problem headers = %v, want nil", perr.Headers)
		}
		if len(fake.statusCalls) != 0 {
			t.Errorf("train.status calls = %v, want none", fake.statusCalls)
		}
		if logs.Len() != 0 {
			t.Errorf("unexpected log output: %s", logs.String())
		}

		engine := viewsNewEngine(t, service)
		recorder := viewsRequest(engine, nethttp.MethodGet, "/api/v1/observe/trains/main", map[string]string{"Accept": accept})
		if recorder.Code != nethttp.StatusNotAcceptable {
			t.Fatalf("http status = %d, want 406: %s", recorder.Code, recorder.Body.String())
		}
		if len(fake.statusCalls) != 0 {
			t.Errorf("train.status calls after HTTP request = %v, want none", fake.statusCalls)
		}
	})

	t.Run("train 400 problem passes through without logging", func(t *testing.T) {
		want := &problem.Error{
			Status:  nethttp.StatusBadRequest,
			Type:    problem.ProblemTypePrefix + "invalid-request",
			Title:   nethttp.StatusText(nethttp.StatusBadRequest),
			Detail:  "target is not allowed",
			Ext:     problem.Extensions{"target": "bad", "allowed_targets": []string{"main"}},
			Headers: map[string]string{"X-Test": "keep"},
		}
		fake := &viewsFakeTrain{
			statusFn: func(context.Context, string) (trainStatus, *problem.Error, error) {
				return trainStatus{}, want, nil
			},
		}
		var logs bytes.Buffer
		service := newViewsService(fake, viewsNewLogger(&logs), func() time.Time { return now })
		reply, err := service.handleTrain(context.Background(), TrainRequest{Target: "bad"}, &speedhttp.Meta{})
		if reply != nil {
			t.Errorf("reply = %#v, want nil", reply)
		}
		got, ok := err.(*problem.Error)
		if !ok || got != want {
			t.Fatalf("error = %#v, want the train problem document as-is", err)
		}
		if !reflect.DeepEqual(got.Ext, want.Ext) {
			t.Errorf("extensions = %v, want %v", got.Ext, want.Ext)
		}
		if !reflect.DeepEqual(got.Headers, want.Headers) {
			t.Errorf("headers = %v, want %v", got.Headers, want.Headers)
		}
		if !reflect.DeepEqual(fake.statusCalls, []string{"bad"}) {
			t.Errorf("train.status calls = %v, want [bad]", fake.statusCalls)
		}
		if logs.Len() != 0 {
			t.Errorf("unexpected log output for problem document: %s", logs.String())
		}

		engine := viewsNewEngine(t, service)
		recorder := viewsRequest(engine, nethttp.MethodGet, "/api/v1/observe/trains/bad", nil)
		if recorder.Code != nethttp.StatusBadRequest {
			t.Fatalf("http status = %d, want 400: %s", recorder.Code, recorder.Body.String())
		}
		if !strings.Contains(recorder.Body.String(), problem.ProblemTypePrefix+"invalid-request") ||
			!strings.Contains(recorder.Body.String(), "target is not allowed") {
			t.Errorf("body = %s, want passthrough problem", recorder.Body.String())
		}
		if logs.Len() != 0 {
			t.Errorf("unexpected log output after HTTP problem document: %s", logs.String())
		}
	})

	t.Run("train 404 problem passes through without logging", func(t *testing.T) {
		want := &problem.Error{
			Status: nethttp.StatusNotFound,
			Type:   problem.ProblemTypePrefix + "not-found",
			Title:  nethttp.StatusText(nethttp.StatusNotFound),
			Detail: "target missing",
		}
		fake := &viewsFakeTrain{
			statusFn: func(context.Context, string) (trainStatus, *problem.Error, error) {
				return trainStatus{}, want, nil
			},
		}
		var logs bytes.Buffer
		service := newViewsService(fake, viewsNewLogger(&logs), func() time.Time { return now })
		reply, err := service.handleTrain(context.Background(), TrainRequest{Target: "missing"}, &speedhttp.Meta{})
		if reply != nil {
			t.Errorf("reply = %#v, want nil", reply)
		}
		if got, ok := err.(*problem.Error); !ok || got != want {
			t.Fatalf("error = %#v, want the train problem document as-is", err)
		}
		if logs.Len() != 0 {
			t.Errorf("unexpected log output for problem document: %s", logs.String())
		}
		engine := viewsNewEngine(t, service)
		recorder := viewsRequest(engine, nethttp.MethodGet, "/api/v1/observe/trains/missing", nil)
		if recorder.Code != nethttp.StatusNotFound {
			t.Fatalf("http status = %d, want 404: %s", recorder.Code, recorder.Body.String())
		}
		if !strings.Contains(recorder.Body.String(), problem.ProblemTypePrefix+"not-found") {
			t.Errorf("body = %s, want not-found problem", recorder.Body.String())
		}
	})

	t.Run("train failures map to 503 and log sanitized cause", func(t *testing.T) {
		cases := []struct {
			name      string
			errText   string
			forbidden []string
		}{
			{
				name:    "dispatch failure",
				errText: "observe: dispatch train.status to endpoint \"api\": connection refused",
			},
			{
				name:    "train 5xx",
				errText: "observe: train.status returned HTTP 502",
			},
			{
				name:      "credentials and query redacted",
				errText:   `dispatch https://alice:secret@example.test/api?cursor=9&token=abc failed: Authorization: Bearer abc.def token=topsecret`,
				forbidden: []string{"alice", "secret@", "?cursor", "cursor=9", "token=abc", "abc.def", "topsecret"},
			},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				fake := &viewsFakeTrain{
					statusFn: func(context.Context, string) (trainStatus, *problem.Error, error) {
						return trainStatus{}, nil, errors.New(tc.errText)
					},
				}
				var logs bytes.Buffer
				service := newViewsService(fake, viewsNewLogger(&logs), func() time.Time { return now })
				reply, err := service.handleTrain(context.Background(), TrainRequest{Target: "main"}, &speedhttp.Meta{})
				if reply != nil {
					t.Errorf("reply = %#v, want nil", reply)
				}
				perr := viewsRequireProblem(t, err, nethttp.StatusServiceUnavailable, problem.ProblemTypePrefix+"dependency-unavailable")
				if perr.Ext != nil {
					t.Errorf("problem ext = %v, want nil", perr.Ext)
				}
				if got := perr.Headers[observeHeaderRetryAfter]; got != observeRetryAfterValue {
					t.Errorf("Retry-After = %q, want %q", got, observeRetryAfterValue)
				}
				for _, forbidden := range append([]string{"secret", "token="}, tc.forbidden...) {
					if strings.Contains(perr.Detail, forbidden) {
						t.Errorf("problem detail leaks %q: %q", forbidden, perr.Detail)
					}
				}
				if !reflect.DeepEqual(fake.statusCalls, []string{"main"}) {
					t.Errorf("train.status calls = %v, want [main]", fake.statusCalls)
				}
				record := viewsSingleLogRecord(t, &logs)
				cause := viewsRequireLogFields(t, record, "observe.train", "main")
				for _, forbidden := range tc.forbidden {
					if strings.Contains(cause, forbidden) {
						t.Errorf("log cause leaks %q: %q", forbidden, cause)
					}
				}
			})
		}
	})

	t.Run("train failures return 503 over HTTP", func(t *testing.T) {
		fake := &viewsFakeTrain{
			statusFn: func(context.Context, string) (trainStatus, *problem.Error, error) {
				return trainStatus{}, nil, errors.New("observe: train.status returned HTTP 502 token=topsecret")
			},
		}
		var logs bytes.Buffer
		service := newViewsService(fake, viewsNewLogger(&logs), func() time.Time { return now })
		engine := viewsNewEngine(t, service)
		recorder := viewsRequest(engine, nethttp.MethodGet, "/api/v1/observe/trains/main", nil)
		if recorder.Code != nethttp.StatusServiceUnavailable {
			t.Fatalf("http status = %d, want 503: %s", recorder.Code, recorder.Body.String())
		}
		body := recorder.Body.String()
		if !strings.Contains(body, problem.ProblemTypePrefix+"dependency-unavailable") {
			t.Errorf("body = %s, want dependency-unavailable problem", body)
		}
		if strings.Contains(body, "topsecret") || strings.Contains(body, "token=") {
			t.Errorf("body leaks internal error text: %s", body)
		}
	})

	t.Run("missing train endpoint maps to 500", func(t *testing.T) {
		fake := &viewsFakeTrain{
			statusFn: func(context.Context, string) (trainStatus, *problem.Error, error) {
				return trainStatus{}, nil, fmt.Errorf("dispatch: %w", errInvalidTrainEndpoint)
			},
		}
		var logs bytes.Buffer
		service := newViewsService(fake, viewsNewLogger(&logs), func() time.Time { return now })
		reply, err := service.handleTrain(context.Background(), TrainRequest{Target: "main"}, &speedhttp.Meta{})
		if reply != nil {
			t.Errorf("reply = %#v, want nil", reply)
		}
		perr := viewsRequireProblem(t, err, nethttp.StatusInternalServerError, problem.ProblemTypePrefix+"config-error")
		if perr.Ext != nil || perr.Headers != nil {
			t.Errorf("problem ext/headers = %v/%v, want nil", perr.Ext, perr.Headers)
		}
		record := viewsSingleLogRecord(t, &logs)
		viewCause := viewsRequireLogFields(t, record, "observe.train", "main")
		if !strings.Contains(viewCause, "endpoint") {
			t.Errorf("log cause = %q, want endpoint context", viewCause)
		}

		engine := viewsNewEngine(t, service)
		recorder := viewsRequest(engine, nethttp.MethodGet, "/api/v1/observe/trains/main", nil)
		if recorder.Code != nethttp.StatusInternalServerError {
			t.Fatalf("http status = %d, want 500: %s", recorder.Code, recorder.Body.String())
		}
		if !strings.Contains(recorder.Body.String(), problem.ProblemTypePrefix+"config-error") {
			t.Errorf("body = %s, want config-error problem", recorder.Body.String())
		}
	})
}

// TestViewsRequestLogsCarryContextTraceAttrs checks view request logs derive from
// the module logger with one module=observe and preserved trace attributes.
func TestViewsRequestLogsCarryContextTraceAttrs(t *testing.T) {
	now := time.Date(2026, 12, 14, 10, 0, 0, 0, time.UTC)
	const traceHex = "0102030405060708090a0b0c0d0e0f10"
	const spanHex = "0102030405060708"
	var buffer bytes.Buffer
	base := slog.New(slog.NewJSONHandler(&buffer, &slog.HandlerOptions{Level: slog.LevelDebug}))
	moduleLogger := base.With(speedlog.ModuleAttrKey, ModuleName)
	ctx := observeTestTraceContext(t, traceHex, spanHex)
	ctx = observeTestHTTPRequestContext(base, ctx)
	fake := &viewsFakeTrain{
		statusFn: func(context.Context, string) (trainStatus, *problem.Error, error) {
			return trainStatus{}, nil, errors.New("status dispatch down")
		},
	}
	service := newViewsService(fake, moduleLogger, func() time.Time { return now })
	engine := viewsNewEngine(t, service)
	request := httptest.NewRequest(nethttp.MethodGet, "/api/v1/observe/trains/main", nil).WithContext(ctx)
	recorder := httptest.NewRecorder()
	engine.ServeHTTP(recorder, request)
	if recorder.Code != nethttp.StatusServiceUnavailable {
		t.Fatalf("status = %d, want 503; body=%s", recorder.Code, recorder.Body.String())
	}
	record := observeTestRequireSingleModuleRecord(t, &buffer, traceHex, spanHex)
	viewsRequireLogFields(t, record, "observe.train", "main")
}

// TestRequestLoggerFallbackSingleModule checks the fallback logger carries one module=observe.
func TestRequestLoggerFallbackSingleModule(t *testing.T) {
	cases := []struct {
		name string
		make func(*bytes.Buffer) *slog.Logger
	}{
		{
			name: "named fallback",
			make: func(buf *bytes.Buffer) *slog.Logger {
				base := slog.New(slog.NewJSONHandler(buf, &slog.HandlerOptions{Level: slog.LevelDebug}))
				return base.With(speedlog.ModuleAttrKey, ModuleName)
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var buf bytes.Buffer
			logger := tc.make(&buf)
			requestLogger(context.Background(), logger).Error("observe.train_read_failed")
			record := observeTestRequireSingleModuleRecord(t, &buf, "", "")
			if record["msg"] != "observe.train_read_failed" {
				t.Errorf("msg = %v, want observe.train_read_failed", record["msg"])
			}
		})
	}
}

// TestTrainViewHTTPProblemPassthroughExtensions checks 400, 404 and 409
// problem statuses and extension fields pass through HTTP unchanged.
func TestTrainViewHTTPProblemPassthroughExtensions(t *testing.T) {
	now := time.Date(2026, 12, 14, 10, 0, 0, 0, time.UTC)
	cases := []struct {
		name       string
		problem    *problem.Error
		wantType   string
		wantDetail string
		wantExt    map[string]any
	}{
		{
			name: "400 allowed targets",
			problem: &problem.Error{
				Status: nethttp.StatusBadRequest,
				Type:   problem.ProblemTypePrefix + "invalid-request",
				Title:  nethttp.StatusText(nethttp.StatusBadRequest),
				Detail: "target is not allowed",
				Ext:    problem.Extensions{"target": "bad", "allowed_targets": []string{"main"}},
			},
			wantType:   problem.ProblemTypePrefix + "invalid-request",
			wantDetail: "target is not allowed",
			wantExt:    map[string]any{"target": "bad", "allowed_targets": []any{"main"}},
		},
		{
			name: "404 not found",
			problem: &problem.Error{
				Status: nethttp.StatusNotFound,
				Type:   problem.ProblemTypePrefix + "not-found",
				Title:  nethttp.StatusText(nethttp.StatusNotFound),
				Detail: "target missing",
			},
			wantType:   problem.ProblemTypePrefix + "not-found",
			wantDetail: "target missing",
		},
		{
			name: "409 conflict max targets",
			problem: &problem.Error{
				Status: nethttp.StatusConflict,
				Type:   problem.ProblemTypePrefix + "conflict",
				Title:  nethttp.StatusText(nethttp.StatusConflict),
				Detail: "max targets reached",
				Ext:    problem.Extensions{"max_targets": 64},
			},
			wantType:   problem.ProblemTypePrefix + "conflict",
			wantDetail: "max targets reached",
			wantExt:    map[string]any{"max_targets": float64(64)},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			fake := &viewsFakeTrain{
				statusFn: func(context.Context, string) (trainStatus, *problem.Error, error) {
					return trainStatus{}, tc.problem, nil
				},
			}
			service := newViewsService(fake, viewsNewLogger(&bytes.Buffer{}), func() time.Time { return now })
			engine := viewsNewEngine(t, service)
			recorder := viewsRequest(engine, nethttp.MethodGet, "/api/v1/observe/trains/main", nil)
			if recorder.Code != tc.problem.Status {
				t.Fatalf("status = %d, want %d; body=%s", recorder.Code, tc.problem.Status, recorder.Body.String())
			}
			var body map[string]any
			if err := json.Unmarshal(recorder.Body.Bytes(), &body); err != nil {
				t.Fatalf("decode problem %q: %v", recorder.Body.String(), err)
			}
			if body["type"] != tc.wantType || body["detail"] != tc.wantDetail {
				t.Errorf("body = %v, want type %q detail %q", body, tc.wantType, tc.wantDetail)
			}
			_, err := service.handleTrain(context.Background(), TrainRequest{Target: "main"}, &speedhttp.Meta{})
			perr := viewsRequireProblem(t, err, tc.problem.Status, tc.wantType)
			responderBody := viewsRenderedProblemBody(t, perr)
			for key, want := range tc.wantExt {
				if !reflect.DeepEqual(responderBody[key], want) {
					t.Errorf("extension %q = %#v, want %#v", key, responderBody[key], want)
				}
			}
		})
	}
}

// TestFleetHTTPConfigProblemPassthrough checks observe.trains passes through
// train.config problem statuses and extensions such as 400, 404 and 409.
func TestFleetHTTPConfigProblemPassthrough(t *testing.T) {
	now := time.Date(2026, 12, 14, 10, 0, 0, 0, time.UTC)
	cases := []struct {
		name    string
		problem *problem.Error
		wantExt map[string]any
	}{
		{
			name: "400 allowed targets",
			problem: &problem.Error{
				Status: nethttp.StatusBadRequest,
				Type:   problem.ProblemTypePrefix + "invalid-request",
				Title:  nethttp.StatusText(nethttp.StatusBadRequest),
				Detail: "config rejected",
				Ext:    problem.Extensions{"target": "x", "allowed_targets": []string{"main"}},
			},
			wantExt: map[string]any{"target": "x", "allowed_targets": []any{"main"}},
		},
		{
			name: "404 not found",
			problem: &problem.Error{
				Status: nethttp.StatusNotFound,
				Type:   problem.ProblemTypePrefix + "not-found",
				Title:  nethttp.StatusText(nethttp.StatusNotFound),
				Detail: "config missing",
			},
		},
		{
			name: "409 conflict max targets",
			problem: &problem.Error{
				Status: nethttp.StatusConflict,
				Type:   problem.ProblemTypePrefix + "conflict",
				Title:  nethttp.StatusText(nethttp.StatusConflict),
				Detail: "max targets reached",
				Ext:    problem.Extensions{"max_targets": 64},
			},
			wantExt: map[string]any{"max_targets": float64(64)},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			fake := &viewsFakeTrain{
				configFn: func(context.Context) (trainConfig, *problem.Error, error) {
					return trainConfig{}, tc.problem, nil
				},
			}
			service := newViewsService(fake, viewsNewLogger(&bytes.Buffer{}), func() time.Time { return now })
			engine := viewsNewEngine(t, service)
			recorder := viewsRequest(engine, nethttp.MethodGet, "/api/v1/observe/trains", nil)
			if recorder.Code != tc.problem.Status {
				t.Fatalf("status = %d, want %d; body=%s", recorder.Code, tc.problem.Status, recorder.Body.String())
			}
			var body map[string]any
			if err := json.Unmarshal(recorder.Body.Bytes(), &body); err != nil {
				t.Fatalf("decode problem %q: %v", recorder.Body.String(), err)
			}
			if body["type"] != tc.problem.Type || body["detail"] != tc.problem.Detail {
				t.Errorf("body = %v, want type %q detail %q", body, tc.problem.Type, tc.problem.Detail)
			}
			_, err := service.handleTrains(context.Background(), TrainsRequest{}, &speedhttp.Meta{})
			perr := viewsRequireProblem(t, err, tc.problem.Status, tc.problem.Type)
			responderBody := viewsRenderedProblemBody(t, perr)
			for key, want := range tc.wantExt {
				if !reflect.DeepEqual(responderBody[key], want) {
					t.Errorf("extension %q = %#v, want %#v", key, responderBody[key], want)
				}
			}
		})
	}
}

// TestViewsRealClientProblemStatusHandling checks 400/404 train problems pass
// through unlogged while 500/502/503/504 map to 503 and log the endpoint.
func TestViewsRealClientProblemStatusHandling(t *testing.T) {
	now := time.Date(2026, 12, 14, 10, 0, 0, 0, time.UTC)
	for _, endpoint := range []struct {
		name string
		path string
		uri  string
		op   string
	}{
		{name: "observe.train", path: "/api/v1/observe/trains/main", uri: "/api/v1/trains/main/status", op: "observe.train"},
		{name: "observe.trains", path: "/api/v1/observe/trains", uri: "/api/v1/trains/config", op: "observe.trains"},
	} {
		for _, status := range []int{nethttp.StatusBadRequest, nethttp.StatusNotFound, nethttp.StatusInternalServerError, nethttp.StatusBadGateway, nethttp.StatusServiceUnavailable, nethttp.StatusGatewayTimeout} {
			t.Run(fmt.Sprintf("%s/%d", endpoint.name, status), func(t *testing.T) {
				problemType := problem.ProblemTypePrefix + "invalid-request"
				if status == nethttp.StatusNotFound {
					problemType = problem.ProblemTypePrefix + "not-found"
				} else if status >= 500 {
					problemType = problem.ProblemTypePrefix + "github-error"
				}
				dispatcher := dispatcherFunc(func(_ context.Context, _ string, w nethttp.ResponseWriter, _ *nethttp.Request) error {
					w.Header().Set("Content-Type", "application/problem+json")
					w.WriteHeader(status)
					_, _ = fmt.Fprintf(w, `{"type":%q,"title":%q,"status":%d,"detail":"train answered %d"}`,
						problemType, nethttp.StatusText(status), status, status)
					return nil
				})
				var logs bytes.Buffer
				service := newViewsService(newDispatcherClient(dispatcher, "api"), viewsNewLogger(&logs), func() time.Time { return now })
				engine := viewsNewEngine(t, service)
				recorder := viewsRequest(engine, nethttp.MethodGet, endpoint.path, nil)
				if status < 500 {
					if recorder.Code != status {
						t.Fatalf("status = %d, want %d; body=%s", recorder.Code, status, recorder.Body.String())
					}
					body := viewsDecodeJSON[map[string]any](t, recorder.Body.Bytes())
					if body["type"] != problemType || body["detail"] != fmt.Sprintf("train answered %d", status) {
						t.Errorf("body = %v, want passthrough problem", body)
					}
					if logs.Len() != 0 {
						t.Errorf("logs = %q, want none for 4xx passthrough", logs.String())
					}
					return
				}
				if recorder.Code != nethttp.StatusServiceUnavailable {
					t.Fatalf("status = %d, want 503; body=%s", recorder.Code, recorder.Body.String())
				}
				body := viewsDecodeJSON[map[string]any](t, recorder.Body.Bytes())
				if body["type"] != problem.ProblemTypePrefix+"dependency-unavailable" {
					t.Errorf("body type = %v, want dependency-unavailable", body["type"])
				}
				record := viewsSingleLogRecord(t, &logs)
				if record["msg"] != "observe.train_read_failed" || record["operation"] != endpoint.op {
					t.Errorf("log = %v, want train_read_failed for %s", record, endpoint.op)
				}
				cause := fmt.Sprint(record["cause"])
				if !strings.Contains(cause, `endpoint "api"`) || !strings.Contains(cause, fmt.Sprintf("HTTP %d", status)) {
					t.Errorf("cause = %q, want endpoint and HTTP %d", cause, status)
				}
			})
		}
	}
}

// TestViewsRealClientFleetServerProblems checks per-target 5xx problem documents
// become unknown entries with a log, and all targets failing returns 503.
func TestViewsRealClientFleetServerProblems(t *testing.T) {
	now := time.Date(2026, 12, 14, 10, 0, 0, 0, time.UTC)
	for _, status := range []int{nethttp.StatusInternalServerError, nethttp.StatusBadGateway, nethttp.StatusServiceUnavailable, nethttp.StatusGatewayTimeout} {
		t.Run(fmt.Sprintf("partial/%d", status), func(t *testing.T) {
			dispatcher := dispatcherFunc(func(_ context.Context, _ string, w nethttp.ResponseWriter, r *nethttp.Request) error {
				switch r.URL.Path {
				case "/api/v1/trains/config":
					w.WriteHeader(nethttp.StatusOK)
					_, _ = io.WriteString(w, `{"targets":[{"name":"good","source":"configured"},{"name":"bad","source":"implicit"}]}`)
				case "/api/v1/trains/good/status":
					w.WriteHeader(nethttp.StatusOK)
					_, _ = io.WriteString(w, `{"target":"good","cursor":1,"observed_at":"2026-12-14T10:00:00Z"}`)
				case "/api/v1/trains/bad/status":
					w.WriteHeader(status)
					_, _ = fmt.Fprintf(w, `{"type":"urn:merge-train:github-error","title":"Bad Gateway","status":%d,"detail":"bad target"}`, status)
				default:
					return fmt.Errorf("unexpected path %s", r.URL.Path)
				}
				return nil
			})
			var logs bytes.Buffer
			service := newViewsService(newDispatcherClient(dispatcher, "api"), viewsNewLogger(&logs), func() time.Time { return now })
			engine := viewsNewEngine(t, service)
			recorder := viewsRequest(engine, nethttp.MethodGet, "/api/v1/observe/trains", nil)
			if recorder.Code != nethttp.StatusOK {
				t.Fatalf("status = %d, want 200; body=%s", recorder.Code, recorder.Body.String())
			}
			view := viewsDecodeJSON[FleetView](t, recorder.Body.Bytes())
			if len(view.Targets) != 2 || view.Targets[0].Target != "bad" || view.Targets[0].Phase != fleetPhaseUnknown ||
				view.Targets[1].Target != "good" || view.Targets[1].Phase != "idle" {
				t.Errorf("targets = %+v, want bad unknown then good idle", view.Targets)
			}
			record := viewsSingleLogRecord(t, &logs)
			if record["msg"] != "observe.train_read_failed" || record["operation"] != "observe.trains" || record["target"] != "bad" {
				t.Errorf("log = %v, want train_read_failed for observe.trains bad", record)
			}
			cause := fmt.Sprint(record["cause"])
			if !strings.Contains(cause, `endpoint "api"`) || !strings.Contains(cause, fmt.Sprintf("HTTP %d", status)) {
				t.Errorf("cause = %q, want endpoint and HTTP %d", cause, status)
			}
		})
		t.Run(fmt.Sprintf("all-failed/%d", status), func(t *testing.T) {
			dispatcher := dispatcherFunc(func(_ context.Context, _ string, w nethttp.ResponseWriter, r *nethttp.Request) error {
				if r.URL.Path == "/api/v1/trains/config" {
					w.WriteHeader(nethttp.StatusOK)
					_, _ = io.WriteString(w, `{"targets":[{"name":"main","source":"configured"}]}`)
					return nil
				}
				w.WriteHeader(status)
				_, _ = fmt.Fprintf(w, `{"type":"urn:merge-train:github-error","title":"Bad Gateway","status":%d,"detail":"bad target"}`, status)
				return nil
			})
			var logs bytes.Buffer
			service := newViewsService(newDispatcherClient(dispatcher, "api"), viewsNewLogger(&logs), func() time.Time { return now })
			engine := viewsNewEngine(t, service)
			recorder := viewsRequest(engine, nethttp.MethodGet, "/api/v1/observe/trains", nil)
			if recorder.Code != nethttp.StatusServiceUnavailable {
				t.Fatalf("status = %d, want 503; body=%s", recorder.Code, recorder.Body.String())
			}
			record := viewsSingleLogRecord(t, &logs)
			if record["msg"] != "observe.train_read_failed" || record["operation"] != "observe.trains" || record["target"] != "main" {
				t.Errorf("log = %v, want train_read_failed for main", record)
			}
			if cause := fmt.Sprint(record["cause"]); !strings.Contains(cause, `endpoint "api"`) {
				t.Errorf("cause = %q, want endpoint", cause)
			}
		})
	}
}

func viewsRenderedProblemBody(t *testing.T, perr *problem.Error) map[string]any {
	t.Helper()
	recorder := httptest.NewRecorder()
	problem.Responder{}.RespondError(recorder, httptest.NewRequest(nethttp.MethodGet, "/api/v1/observe/trains", nil), perr.Problem())
	if recorder.Code != perr.Status {
		t.Errorf("rendered status = %d, want %d", recorder.Code, perr.Status)
	}
	var body map[string]any
	if err := json.Unmarshal(recorder.Body.Bytes(), &body); err != nil {
		t.Fatalf("decode rendered problem: %v", err)
	}
	return body
}

// TestTrainViewMultipleAcceptHeaderLinesAndZeroQuality checks multiple Accept
// lines are combined and q=0 entries are ignored during negotiation.
func TestTrainViewMultipleAcceptHeaderLinesAndZeroQuality(t *testing.T) {
	now := time.Date(2026, 12, 14, 10, 0, 0, 0, time.UTC)
	fake := &viewsFakeTrain{
		configFn: func(context.Context) (trainConfig, *problem.Error, error) {
			return trainConfig{Targets: []trainConfigTarget{}}, nil, nil
		},
		statusFn: func(_ context.Context, target string) (trainStatus, *problem.Error, error) {
			return trainStatus{Target: target, Cursor: 1, ObservedAt: now}, nil, nil
		},
	}
	service := newViewsService(fake, viewsNewLogger(&bytes.Buffer{}), func() time.Time { return now })
	engine := viewsNewEngine(t, service)

	unsupported := httptest.NewRequest(nethttp.MethodGet, "/api/v1/observe/trains/main", nil)
	unsupported.Header.Add("Accept", "application/json")
	unsupported.Header.Add("Accept", observeAcceptMediaType+"; version=2")
	recorder := httptest.NewRecorder()
	engine.ServeHTTP(recorder, unsupported)
	if recorder.Code != nethttp.StatusNotAcceptable {
		t.Fatalf("multiple Accept lines status = %d, want 406; body=%s", recorder.Code, recorder.Body.String())
	}

	qZero := httptest.NewRequest(nethttp.MethodGet, "/api/v1/observe/trains", nil)
	qZero.Header.Add("Accept", observeAcceptMediaType+"; version=2; q=0")
	qZero.Header.Add("Accept", "application/json")
	recorder = httptest.NewRecorder()
	engine.ServeHTTP(recorder, qZero)
	if recorder.Code != nethttp.StatusOK {
		t.Fatalf("q=0 Accept status = %d, want 200; body=%s", recorder.Code, recorder.Body.String())
	}
}
