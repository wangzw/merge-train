package observe

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"net/http"
	nethttp "net/http"
	"net/http/httptest"
	"net/url"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gin-gonic/gin"

	speedhttp "github.com/vislake/speed/pkg/http"
	speedlog "github.com/vislake/speed/pkg/log"

	"github.com/wangzw/merge-train/internal/problem"
)

type reportReaderCall struct {
	target string
	since  *time.Time
	limit  int
}

type reportFakeTrain struct {
	mu          sync.Mutex
	reportFn    func(ctx context.Context, target string, since *time.Time, limit int) (trainReport, *problem.Error, error)
	configFn    func(ctx context.Context) (trainConfig, *problem.Error, error)
	reportCalls []reportReaderCall
	configCalls int
	otherCalls  []string
}

func (f *reportFakeTrain) recordOther(name string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.otherCalls = append(f.otherCalls, name)
}

func (f *reportFakeTrain) Status(context.Context, string) (trainStatus, *problem.Error, error) {
	f.recordOther("status")
	return trainStatus{}, nil, errors.New("report test: unexpected train.status call")
}

func (f *reportFakeTrain) Events(context.Context, string, int64, int, int) (trainEvents, *problem.Error, error) {
	f.recordOther("events")
	return trainEvents{}, nil, errors.New("report test: unexpected train.events call")
}

func (f *reportFakeTrain) Report(ctx context.Context, target string, since *time.Time, limit int) (trainReport, *problem.Error, error) {
	var sinceCopy *time.Time
	if since != nil {
		value := *since
		sinceCopy = &value
	}
	f.mu.Lock()
	f.reportCalls = append(f.reportCalls, reportReaderCall{target: target, since: sinceCopy, limit: limit})
	fn := f.reportFn
	f.mu.Unlock()
	if fn == nil {
		return trainReport{}, nil, errors.New("report test: unexpected train.report call")
	}
	return fn(ctx, target, since, limit)
}

func (f *reportFakeTrain) Config(ctx context.Context) (trainConfig, *problem.Error, error) {
	f.mu.Lock()
	f.configCalls++
	fn := f.configFn
	f.mu.Unlock()
	if fn == nil {
		return trainConfig{}, nil, errors.New("report test: unexpected train.config call")
	}
	return fn(ctx)
}

func (f *reportFakeTrain) snapshotReportCalls() []reportReaderCall {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]reportReaderCall, len(f.reportCalls))
	copy(out, f.reportCalls)
	return out
}

func (f *reportFakeTrain) configCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.configCalls
}

func newReportTestLogger() (*slog.Logger, *bytes.Buffer) {
	var buffer bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&buffer, &slog.HandlerOptions{Level: slog.LevelDebug}))
	return logger, &buffer
}

func newReportTestService(train trainReader, now time.Time, window time.Duration, logger *slog.Logger) *reportService {
	return newReportService(train, logger, func() time.Time { return now }, window)
}

func serveReportHTTP(t *testing.T, svc *reportService, query url.Values, accept string) *httptest.ResponseRecorder {
	t.Helper()
	gin.SetMode(gin.TestMode)
	engine := gin.New()
	engine.GET("/observe/report", reportOperation.Handle(svc.handleReport))
	target := "/observe/report"
	if len(query) > 0 {
		target += "?" + query.Encode()
	}
	request := httptest.NewRequest(http.MethodGet, target, nil)
	if accept != "" {
		request.Header.Set("Accept", accept)
	}
	recorder := httptest.NewRecorder()
	engine.ServeHTTP(recorder, request)
	return recorder
}

func requireReportSuccessHeaders(t *testing.T, recorder *httptest.ResponseRecorder) {
	t.Helper()
	if got := recorder.Header().Get("Content-Type"); got != "application/json; charset=utf-8" {
		t.Errorf("Content-Type = %q, want %q", got, "application/json; charset=utf-8")
	}
	if got := recorder.Header().Get("X-Observe-Schema"); got != observeSchema {
		t.Errorf("X-Observe-Schema = %q, want %q", got, observeSchema)
	}
	if got := recorder.Header().Get("Cache-Control"); got != "no-store" {
		t.Errorf("Cache-Control = %q, want %q", got, "no-store")
	}
}

func decodeReportView(t *testing.T, recorder *httptest.ResponseRecorder) ReportView {
	t.Helper()
	if recorder.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200; body = %s", recorder.Code, recorder.Body.String())
	}
	var view ReportView
	if err := json.Unmarshal(recorder.Body.Bytes(), &view); err != nil {
		t.Fatalf("decode report response: %v; body = %s", err, recorder.Body.String())
	}
	return view
}

func decodeReportObject(t *testing.T, data []byte) map[string]json.RawMessage {
	t.Helper()
	var object map[string]json.RawMessage
	if err := json.Unmarshal(data, &object); err != nil {
		t.Fatalf("decode JSON object: %v; body = %s", err, data)
	}
	return object
}

func requireReportProblem(t *testing.T, err error) *problem.Error {
	t.Helper()
	var perr *problem.Error
	if !errors.As(err, &perr) || perr == nil {
		t.Fatalf("error = %v (%T), want *problem.Error", err, err)
	}
	return perr
}

func decodeReportLogs(t *testing.T, buffer *bytes.Buffer) []map[string]any {
	t.Helper()
	var records []map[string]any
	for _, line := range strings.Split(strings.TrimSpace(buffer.String()), "\n") {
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

// TestReportExplicitTargetResponseAndHeaders checks an explicit target report response fields, headers and train query.
func TestReportExplicitTargetResponseAndHeaders(t *testing.T) {
	now := time.Date(2026, 12, 14, 12, 0, 0, 0, time.UTC)
	window := 6 * time.Hour
	reportFrom := time.Date(2026, 12, 14, 1, 0, 0, 0, time.UTC)
	reportTo := time.Date(2026, 12, 14, 10, 30, 0, 0, time.UTC)
	landedAt := time.Date(2026, 12, 14, 9, 40, 2, 0, time.UTC)
	voidedAt := time.Date(2026, 12, 14, 9, 45, 0, 0, time.UTC)
	performance := `{"histograms":[{"name":"merge_train_check_run_duration_seconds","labels":{"result":"passed"},"bounds":[5,15],"counts":[0,1,1],"sum_seconds":12,"count":1}],"jobs":[{"name":"unit","runs":1,"passed":1,"failed":0,"median_seconds":12,"p90_seconds":12}]}`
	hasMore := `{"landed":false,"voided":true,"breakages":false}`
	failing := `{"checks":[{"check":"unit"}]}`

	train := &reportFakeTrain{
		reportFn: func(_ context.Context, target string, since *time.Time, limit int) (trainReport, *problem.Error, error) {
			if target != "integ/release-1" {
				t.Errorf("train.report target = %q, want integ/release-1", target)
			}
			return trainReport{
				Target: "integ/release-1",
				From:   reportFrom,
				To:     reportTo,
				Landed: []trainLanded{{
					SegmentID:       41,
					Tag:             "issue-41",
					Base:            "8da2e612",
					Head:            "4b1d0e9c",
					LandedAt:        landedAt,
					DurationSeconds: 540,
				}},
				Voided: []trainVoided{{
					SegmentID:    42,
					Tag:          "issue-42",
					Reason:       "cancelled",
					ReasonDetail: "cancelled by caller",
					VoidedAt:     voidedAt,
				}},
				Checks: trainChecks{Runs: 8, Passed: 6, Failed: 2, MedianRunSeconds: 420},
				Rates: trainRates{
					FirstPass:               0.75,
					FirstPassNumerator:      3,
					FirstPassDenominator:    4,
					MedianTimeToLandSeconds: 900,
				},
				Breakages: []trainBreakage{{
					Since:   time.Date(2026, 12, 14, 1, 0, 0, 0, time.UTC),
					Failing: json.RawMessage(failing),
				}},
				Retries:       2,
				UrgentInserts: 1,
				Performance:   json.RawMessage(performance),
				HasMore:       json.RawMessage(hasMore),
			}, nil, nil
		},
	}
	logger, _ := newReportTestLogger()
	svc := newReportTestService(train, now, window, logger)

	query := url.Values{}
	query.Set("target", "integ/release-1")
	recorder := serveReportHTTP(t, svc, query, "")
	requireReportSuccessHeaders(t, recorder)

	calls := train.snapshotReportCalls()
	if len(calls) != 1 {
		t.Fatalf("train.report calls = %d, want 1", len(calls))
	}
	if calls[0].target != "integ/release-1" {
		t.Errorf("train.report target = %q, want integ/release-1", calls[0].target)
	}
	if calls[0].since == nil || !calls[0].since.Equal(now.Add(-window)) {
		t.Errorf("train.report since = %v, want %v", calls[0].since, now.Add(-window))
	}
	if calls[0].limit != 0 {
		t.Errorf("train.report limit = %d, want 0 (default limit omitted)", calls[0].limit)
	}
	if got := train.configCount(); got != 0 {
		t.Errorf("train.config calls = %d, want 0 for explicit target", got)
	}
	if len(train.otherCalls) != 0 {
		t.Errorf("unexpected train calls: %v", train.otherCalls)
	}

	view := decodeReportView(t, recorder)
	if view.Schema != observeReportSchema {
		t.Errorf("schema = %q, want %q", view.Schema, observeReportSchema)
	}
	if !view.From.Equal(reportFrom) || !view.To.Equal(reportTo) {
		t.Errorf("from/to = %v/%v, want %v/%v", view.From, view.To, reportFrom, reportTo)
	}
	if len(view.Targets) != 1 {
		t.Fatalf("len(targets) = %d, want 1", len(view.Targets))
	}
	target := view.Targets[0]
	if target.Target != "integ/release-1" {
		t.Errorf("target = %q, want integ/release-1", target.Target)
	}
	if len(target.Landed) != 1 {
		t.Fatalf("len(landed) = %d, want 1", len(target.Landed))
	}
	landed := target.Landed[0]
	if landed.SegmentID != 41 || landed.Tag != "issue-41" || landed.Base != "8da2e612" || landed.Head != "4b1d0e9c" ||
		!landed.LandedAt.Equal(landedAt) || landed.DurationSeconds != 540 {
		t.Errorf("landed[0] = %+v", landed)
	}
	if len(target.Voided) != 1 {
		t.Fatalf("len(voided) = %d, want 1", len(target.Voided))
	}
	voided := target.Voided[0]
	if voided.SegmentID != 42 || voided.Tag != "issue-42" || voided.Reason != "cancelled" ||
		voided.ReasonDetail != "cancelled by caller" || !voided.VoidedAt.Equal(voidedAt) {
		t.Errorf("voided[0] = %+v", voided)
	}
	if target.Checks != (reportChecks{Runs: 8, Passed: 6, Failed: 2, MedianRunSeconds: 420}) {
		t.Errorf("checks = %+v", target.Checks)
	}
	if target.Rates.FirstPass == nil || *target.Rates.FirstPass != 0.75 ||
		target.Rates.FirstPassNumerator != 3 || target.Rates.FirstPassDenominator != 4 ||
		target.Rates.MedianTimeToLandSeconds != 900 {
		t.Errorf("rates = %+v", target.Rates)
	}
	if len(target.Breakages) != 1 {
		t.Fatalf("len(breakages) = %d, want 1", len(target.Breakages))
	}
	if string(target.Breakages[0].Failing) != failing {
		t.Errorf("breakage failing = %s, want %s", string(target.Breakages[0].Failing), failing)
	}
	if target.Breakages[0].ClosedAt != nil {
		t.Errorf("open breakage closed_at = %v, want nil", target.Breakages[0].ClosedAt)
	}
	if target.Retries != 2 || target.UrgentInserts != 1 {
		t.Errorf("retries/urgent = %d/%d, want 2/1", target.Retries, target.UrgentInserts)
	}
	if string(target.Performance) != performance {
		t.Errorf("performance = %s, want %s", string(target.Performance), performance)
	}
	if string(target.HasMore) != hasMore {
		t.Errorf("has_more = %s, want %s", string(target.HasMore), hasMore)
	}
	if view.Errors == nil || len(view.Errors) != 0 {
		t.Errorf("errors = %v, want empty non-nil slice", view.Errors)
	}
	if view.Total.FirstPass == nil || *view.Total.FirstPass != 0.75 {
		t.Errorf("total.first_pass = %v, want 0.75", view.Total.FirstPass)
	}

	object := decodeReportObject(t, recorder.Body.Bytes())
	var targets []map[string]json.RawMessage
	if err := json.Unmarshal(object["targets"], &targets); err != nil {
		t.Fatalf("decode targets: %v", err)
	}
	if len(targets) != 1 {
		t.Fatalf("raw targets len = %d, want 1", len(targets))
	}
	if _, exists := targets[0]["from"]; exists {
		t.Error("target report contains from; want it omitted")
	}
	if _, exists := targets[0]["to"]; exists {
		t.Error("target report contains to; want it omitted")
	}
	if string(targets[0]["performance"]) != performance {
		t.Errorf("raw performance = %s, want %s", string(targets[0]["performance"]), performance)
	}
	if string(targets[0]["has_more"]) != hasMore {
		t.Errorf("raw has_more = %s, want %s", string(targets[0]["has_more"]), hasMore)
	}
}

// TestReportTagPassThrough checks landed and voided entries preserve the train report tag, including empty strings.
func TestReportTagPassThrough(t *testing.T) {
	now := time.Date(2026, 12, 14, 12, 0, 0, 0, time.UTC)
	window := 6 * time.Hour
	train := &reportFakeTrain{
		reportFn: func(_ context.Context, target string, _ *time.Time, _ int) (trainReport, *problem.Error, error) {
			var report trainReport
			if err := json.Unmarshal([]byte(`{
				"target": "main",
				"from": "2026-12-14T09:00:00Z",
				"to": "2026-12-14T11:00:00Z",
				"landed": [
					{"segment_id": 41, "tag": "issue-41", "base": "b1", "head": "h1", "landed_at": "2026-12-14T09:40:02Z", "duration_seconds": 540},
					{"segment_id": 43, "tag": "", "base": "b3", "head": "h3", "landed_at": "2026-12-14T09:50:00Z", "duration_seconds": 60}
				],
				"voided": [
					{"segment_id": 42, "tag": "issue-42", "reason": "cancelled", "reason_detail": "cancelled by caller", "voided_at": "2026-12-14T09:45:00Z"},
					{"segment_id": 44, "tag": "", "reason": "branch_changed", "reason_detail": "branch moved", "voided_at": "2026-12-14T09:55:00Z"}
				]
			}`), &report); err != nil {
				return trainReport{}, nil, err
			}
			report.Target = target
			return report, nil, nil
		},
	}
	logger, _ := newReportTestLogger()
	svc := newReportTestService(train, now, window, logger)
	query := url.Values{}
	query.Set("target", "main")
	recorder := serveReportHTTP(t, svc, query, "")
	requireReportSuccessHeaders(t, recorder)

	object := decodeReportObject(t, recorder.Body.Bytes())
	var targets []map[string]json.RawMessage
	if err := json.Unmarshal(object["targets"], &targets); err != nil {
		t.Fatalf("decode targets: %v", err)
	}
	if len(targets) != 1 {
		t.Fatalf("targets len = %d, want 1", len(targets))
	}
	var landed []map[string]json.RawMessage
	if err := json.Unmarshal(targets[0]["landed"], &landed); err != nil {
		t.Fatalf("decode landed: %v", err)
	}
	var voided []map[string]json.RawMessage
	if err := json.Unmarshal(targets[0]["voided"], &voided); err != nil {
		t.Fatalf("decode voided: %v", err)
	}
	if len(landed) != 2 || len(voided) != 2 {
		t.Fatalf("landed/voided = %d/%d, want 2/2", len(landed), len(voided))
	}
	requireReportItemTag(t, "report landed[0]", landed[0], "issue-41")
	requireReportItemTag(t, "report landed[1]", landed[1], "")
	requireReportItemTag(t, "report voided[0]", voided[0], "issue-42")
	requireReportItemTag(t, "report voided[1]", voided[1], "")
}

// TestReportProvidedSincePassedToTrain checks a provided since is parsed and passed to train.report.
func TestReportProvidedSincePassedToTrain(t *testing.T) {
	now := time.Date(2026, 12, 14, 12, 0, 0, 0, time.UTC)
	window := 24 * time.Hour
	train := &reportFakeTrain{
		reportFn: func(_ context.Context, target string, since *time.Time, limit int) (trainReport, *problem.Error, error) {
			return trainReport{Target: target, From: now.Add(-time.Hour), To: now}, nil, nil
		},
	}
	logger, _ := newReportTestLogger()
	svc := newReportTestService(train, now, window, logger)

	query := url.Values{}
	query.Set("target", "main")
	query.Set("since", "2026-12-14T05:30:00+02:00")
	recorder := serveReportHTTP(t, svc, query, "")
	requireReportSuccessHeaders(t, recorder)
	_ = decodeReportView(t, recorder)

	calls := train.snapshotReportCalls()
	if len(calls) != 1 {
		t.Fatalf("train.report calls = %d, want 1", len(calls))
	}
	want := time.Date(2026, 12, 14, 3, 30, 0, 0, time.UTC)
	if calls[0].since == nil || !calls[0].since.Equal(want) {
		t.Errorf("train.report since = %v, want %v", calls[0].since, want)
	}
	if calls[0].limit != 0 {
		t.Errorf("train.report limit = %d, want 0", calls[0].limit)
	}
}

// TestReportSinceValidation checks since parsing, fractional seconds and window boundaries.
func TestReportSinceValidation(t *testing.T) {
	now := time.Date(2026, 12, 14, 12, 0, 0, 0, time.UTC)
	window := 24 * time.Hour
	earliest := now.Add(-reportMaxSinceAge)

	cases := []struct {
		name   string
		since  string
		wantOK bool
		want   time.Time
	}{
		{name: "default window", since: "", wantOK: true, want: now.Add(-window)},
		{name: "earliest allowed boundary", since: earliest.Format(time.RFC3339), wantOK: true, want: earliest},
		{name: "latest allowed boundary", since: now.Format(time.RFC3339), wantOK: true, want: now},
		{name: "offset accepted", since: "2026-12-14T11:00:00+02:00", wantOK: true, want: time.Date(2026, 12, 14, 9, 0, 0, 0, time.UTC)},
		{name: "fractional seconds preserved", since: "2026-12-14T05:30:00.123456789+02:00", wantOK: true, want: time.Date(2026, 12, 14, 3, 30, 0, 123456789, time.UTC)},
		{name: "older than thirty days", since: earliest.Add(-time.Second).Format(time.RFC3339), wantOK: false},
		{name: "in the future", since: now.Add(time.Second).Format(time.RFC3339), wantOK: false},
		{name: "missing zone", since: "2026-12-14T12:00:00", wantOK: false},
		{name: "date only", since: "2026-12-14", wantOK: false},
		{name: "garbage", since: "not-a-time", wantOK: false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			train := &reportFakeTrain{
				reportFn: func(_ context.Context, target string, _ *time.Time, _ int) (trainReport, *problem.Error, error) {
					return trainReport{Target: target, From: now.Add(-time.Hour), To: now}, nil, nil
				},
			}
			logger, _ := newReportTestLogger()
			svc := newReportTestService(train, now, window, logger)
			reply, err := svc.handleReport(context.Background(), ReportRequest{Target: "main", Since: tc.since}, &speedhttp.Meta{})
			if tc.wantOK {
				if err != nil {
					t.Fatalf("handleReport() error = %v, want success", err)
				}
				if reply == nil {
					t.Fatal("handleReport() reply = nil, want success reply")
				}
				calls := train.snapshotReportCalls()
				if len(calls) != 1 {
					t.Fatalf("train.report calls = %d, want 1", len(calls))
				}
				if calls[0].since == nil || !calls[0].since.Equal(tc.want) {
					t.Errorf("train.report since = %v, want %v", calls[0].since, tc.want)
				}
				if calls[0].limit != 0 {
					t.Errorf("train.report limit = %d, want 0", calls[0].limit)
				}
				return
			}
			if reply != nil {
				t.Errorf("handleReport() reply = %v, want nil", reply)
			}
			perr := requireReportProblem(t, err)
			if perr.Status != http.StatusBadRequest {
				t.Errorf("status = %d, want 400", perr.Status)
			}
			if perr.Type != problem.ProblemTypePrefix+"invalid-request" {
				t.Errorf("type = %q, want invalid-request", perr.Type)
			}
			if perr.Title != http.StatusText(http.StatusBadRequest) {
				t.Errorf("title = %q, want %q", perr.Title, http.StatusText(http.StatusBadRequest))
			}
			if perr.Detail == "" {
				t.Error("detail is empty")
			}
			if got, _ := perr.Ext["field"].(string); got != "since" {
				t.Errorf("ext.field = %v, want since", perr.Ext["field"])
			}
			allowed, _ := perr.Ext["allowed"].(string)
			if allowed == "" {
				t.Error("ext.allowed is empty")
			}
			if !strings.Contains(allowed, "RFC3339") || !strings.Contains(allowed, "30 days") {
				t.Errorf("ext.allowed = %q, want RFC3339 and 30 days bounds", allowed)
			}
			if len(perr.Headers) != 0 {
				t.Errorf("headers = %v, want none", perr.Headers)
			}
			if calls := train.snapshotReportCalls(); len(calls) != 0 {
				t.Errorf("train.report calls = %d, want 0 on invalid since", len(calls))
			}
		})
	}

	t.Run("problem document carries field and allowed", func(t *testing.T) {
		train := &reportFakeTrain{}
		logger, _ := newReportTestLogger()
		svc := newReportTestService(train, now, window, logger)
		_, err := svc.handleReport(context.Background(), ReportRequest{Target: "main", Since: "bad"}, &speedhttp.Meta{})
		perr := requireReportProblem(t, err)
		recorder := httptest.NewRecorder()
		request := httptest.NewRequest(http.MethodGet, "/api/v1/observe/report", nil)
		problem.Responder{}.RespondError(recorder, request, perr.Problem())
		if recorder.Code != http.StatusBadRequest {
			t.Errorf("HTTP status = %d, want 400", recorder.Code)
		}
		var body map[string]any
		if err := json.Unmarshal(recorder.Body.Bytes(), &body); err != nil {
			t.Fatalf("decode problem document: %v", err)
		}
		if body["type"] != problem.ProblemTypePrefix+"invalid-request" {
			t.Errorf("body.type = %v", body["type"])
		}
		if body["field"] != "since" {
			t.Errorf("body.field = %v, want since", body["field"])
		}
		if allowed, _ := body["allowed"].(string); allowed == "" {
			t.Errorf("body.allowed = %v, want non-empty", body["allowed"])
		}
	})
}

// TestReportOmittedTargetUsesConfigSorted checks omitted target aggregates config targets in sorted order.
func TestReportOmittedTargetUsesConfigSorted(t *testing.T) {
	now := time.Date(2026, 12, 14, 12, 0, 0, 0, time.UTC)
	window := 24 * time.Hour
	reports := map[string]trainReport{
		"alpha": {
			Target: "alpha",
			From:   time.Date(2026, 12, 13, 12, 0, 0, 0, time.UTC),
			To:     time.Date(2026, 12, 14, 8, 0, 0, 0, time.UTC),
		},
		"integ/release-1": {
			Target: "integ/release-1",
			From:   time.Date(2026, 12, 13, 10, 0, 0, 0, time.UTC),
			To:     time.Date(2026, 12, 14, 9, 0, 0, 0, time.UTC),
		},
		"main": {
			Target: "main",
			From:   time.Date(2026, 12, 13, 11, 0, 0, 0, time.UTC),
			To:     time.Date(2026, 12, 14, 12, 0, 0, 0, time.UTC),
		},
	}
	train := &reportFakeTrain{
		configFn: func(context.Context) (trainConfig, *problem.Error, error) {
			return trainConfig{Targets: []trainConfigTarget{
				{Name: "integ/release-1", Source: "implicit"},
				{Name: "main", Source: "configured"},
				{Name: "alpha", Source: "configured"},
			}}, nil, nil
		},
		reportFn: func(_ context.Context, target string, _ *time.Time, _ int) (trainReport, *problem.Error, error) {
			report, ok := reports[target]
			if !ok {
				return trainReport{}, nil, fmt.Errorf("unexpected target %q", target)
			}
			return report, nil, nil
		},
	}
	logger, _ := newReportTestLogger()
	svc := newReportTestService(train, now, window, logger)

	recorder := serveReportHTTP(t, svc, nil, "")
	requireReportSuccessHeaders(t, recorder)
	view := decodeReportView(t, recorder)

	wantOrder := []string{"alpha", "integ/release-1", "main"}
	if len(view.Targets) != len(wantOrder) {
		t.Fatalf("len(targets) = %d, want %d", len(view.Targets), len(wantOrder))
	}
	for index, want := range wantOrder {
		if view.Targets[index].Target != want {
			t.Errorf("targets[%d].target = %q, want %q", index, view.Targets[index].Target, want)
		}
	}
	calls := train.snapshotReportCalls()
	if len(calls) != len(wantOrder) {
		t.Fatalf("train.report calls = %d, want %d", len(calls), len(wantOrder))
	}
	for index, want := range wantOrder {
		if calls[index].target != want {
			t.Errorf("calls[%d].target = %q, want %q", index, calls[index].target, want)
		}
		if calls[index].since == nil || !calls[index].since.Equal(now.Add(-window)) {
			t.Errorf("calls[%d].since = %v, want %v", index, calls[index].since, now.Add(-window))
		}
		if calls[index].limit != 0 {
			t.Errorf("calls[%d].limit = %d, want 0", index, calls[index].limit)
		}
	}
	if got := train.configCount(); got != 1 {
		t.Errorf("train.config calls = %d, want 1", got)
	}
	wantFrom := time.Date(2026, 12, 13, 10, 0, 0, 0, time.UTC)
	wantTo := time.Date(2026, 12, 14, 12, 0, 0, 0, time.UTC)
	if !view.From.Equal(wantFrom) || !view.To.Equal(wantTo) {
		t.Errorf("from/to = %v/%v, want %v/%v", view.From, view.To, wantFrom, wantTo)
	}
}

// TestReportConfigReadErrors checks config problem passthrough, logs and endpoint detail mapping.
func TestReportConfigReadErrors(t *testing.T) {
	now := time.Date(2026, 12, 14, 12, 0, 0, 0, time.UTC)
	window := 24 * time.Hour

	t.Run("problem document passes through", func(t *testing.T) {
		document := &problem.Error{
			Status:  http.StatusNotFound,
			Type:    problem.ProblemTypePrefix + "not-found",
			Title:   http.StatusText(http.StatusNotFound),
			Detail:  "train config is not recorded",
			Ext:     problem.Extensions{"marker": "keep"},
			Headers: map[string]string{"X-Marker": "keep"},
		}
		train := &reportFakeTrain{
			configFn: func(context.Context) (trainConfig, *problem.Error, error) {
				return trainConfig{}, document, nil
			},
		}
		logger, buffer := newReportTestLogger()
		svc := newReportTestService(train, now, window, logger)
		reply, err := svc.handleReport(context.Background(), ReportRequest{}, &speedhttp.Meta{})
		if reply != nil {
			t.Errorf("reply = %v, want nil", reply)
		}
		if got := requireReportProblem(t, err); got != document {
			t.Errorf("error = %p, want passthrough of %p", got, document)
		}
		if got := train.configCount(); got != 1 {
			t.Errorf("train.config calls = %d, want 1", got)
		}
		if calls := train.snapshotReportCalls(); len(calls) != 0 {
			t.Errorf("train.report calls = %d, want 0", len(calls))
		}
		if records := decodeReportLogs(t, buffer); len(records) != 0 {
			t.Errorf("problem document logged records: %v", records)
		}
	})

	t.Run("invalid train endpoint", func(t *testing.T) {
		train := &reportFakeTrain{
			configFn: func(context.Context) (trainConfig, *problem.Error, error) {
				return trainConfig{}, nil, fmt.Errorf("%w: endpoint %q", errInvalidTrainEndpoint, "api")
			},
		}
		logger, buffer := newReportTestLogger()
		svc := newReportTestService(train, now, window, logger)
		reply, err := svc.handleReport(context.Background(), ReportRequest{}, &speedhttp.Meta{})
		if reply != nil {
			t.Errorf("reply = %v, want nil", reply)
		}
		perr := requireReportProblem(t, err)
		if perr.Status != http.StatusInternalServerError {
			t.Errorf("status = %d, want 500", perr.Status)
		}
		if perr.Type != problem.ProblemTypePrefix+"config-error" {
			t.Errorf("type = %q, want config-error", perr.Type)
		}
		if !strings.Contains(perr.Detail, `"api"`) {
			t.Errorf("detail = %q, want endpoint name api", perr.Detail)
		}
		if len(perr.Ext) != 0 || len(perr.Headers) != 0 {
			t.Errorf("ext/headers = %v/%v, want none", perr.Ext, perr.Headers)
		}
		records := decodeReportLogs(t, buffer)
		if len(records) != 1 || records[0]["msg"] != "observe.train_read_failed" ||
			records[0]["operation"] != "observe.report" || records[0]["target"] != "" {
			t.Errorf("logs = %v, want one observe.train_read_failed for observe.report", records)
		}
	})

	t.Run("dependency unavailable", func(t *testing.T) {
		train := &reportFakeTrain{
			configFn: func(context.Context) (trainConfig, *problem.Error, error) {
				return trainConfig{}, nil, errors.New("observe: train.config failed?token=secret")
			},
		}
		logger, buffer := newReportTestLogger()
		svc := newReportTestService(train, now, window, logger)
		reply, err := svc.handleReport(context.Background(), ReportRequest{}, &speedhttp.Meta{})
		if reply != nil {
			t.Errorf("reply = %v, want nil", reply)
		}
		perr := requireReportProblem(t, err)
		if perr.Status != http.StatusServiceUnavailable {
			t.Errorf("status = %d, want 503", perr.Status)
		}
		if perr.Type != problem.ProblemTypePrefix+"dependency-unavailable" {
			t.Errorf("type = %q, want dependency-unavailable", perr.Type)
		}
		if got := perr.Headers["Retry-After"]; got != "1" {
			t.Errorf("Retry-After = %q, want 1", got)
		}
		if len(perr.Ext) != 0 {
			t.Errorf("ext = %v, want none", perr.Ext)
		}
		if strings.Contains(perr.Detail, "secret") || strings.Contains(perr.Detail, "train.config failed") {
			t.Errorf("detail = %q, leaks internal error", perr.Detail)
		}
		records := decodeReportLogs(t, buffer)
		if len(records) != 1 || records[0]["msg"] != "observe.train_read_failed" {
			t.Fatalf("logs = %v, want one observe.train_read_failed", records)
		}
		if cause, _ := records[0]["cause"].(string); strings.Contains(cause, "secret") || strings.Contains(cause, "?") {
			t.Errorf("log cause = %q, want sanitized", cause)
		}
	})
}

// TestReportRequestLogsCarryContextTraceAttrs checks report request logs derive
// from the context logger with module=observe and preserved trace attributes.
func TestReportRequestLogsCarryContextTraceAttrs(t *testing.T) {
	now := time.Date(2026, 12, 14, 12, 0, 0, 0, time.UTC)
	const traceHex = "3132333435363738393a3b3c3d3e3f40"
	const spanHex = "3132333435363738"
	var buffer bytes.Buffer
	base := slog.New(slog.NewJSONHandler(&buffer, &slog.HandlerOptions{Level: slog.LevelDebug}))
	moduleLogger := base.With(speedlog.ModuleAttrKey, ModuleName)
	ctx := observeTestTraceContext(t, traceHex, spanHex)
	ctx = observeTestHTTPRequestContext(base, ctx)
	train := &reportFakeTrain{
		configFn: func(context.Context) (trainConfig, *problem.Error, error) {
			return trainConfig{Targets: []trainConfigTarget{{Name: "main", Source: "configured"}}}, nil, nil
		},
		reportFn: func(context.Context, string, *time.Time, int) (trainReport, *problem.Error, error) {
			return trainReport{}, nil, errors.New("report dispatch down")
		},
	}
	svc := newReportTestService(train, now, time.Hour, moduleLogger)
	recorder := serveReportHTTPWithContext(t, ctx, svc)
	if recorder.Code != http.StatusServiceUnavailable {
		t.Fatalf("status = %d, want 503; body=%s", recorder.Code, recorder.Body.String())
	}
	record := observeTestRequireSingleModuleRecord(t, &buffer, traceHex, spanHex)
	if record["msg"] != "observe.report_target_failed" || record["level"] != "WARN" {
		t.Errorf("record = %v, want report_target_failed", record)
	}
	if record["target"] != "main" || record["cause"] != "report dispatch down" {
		t.Errorf("record fields = %v", record)
	}
}

func serveReportHTTPWithContext(t *testing.T, ctx context.Context, svc *reportService) *httptest.ResponseRecorder {
	t.Helper()
	gin.SetMode(gin.TestMode)
	engine := gin.New()
	engine.GET("/observe/report", reportOperation.Handle(svc.handleReport))
	request := httptest.NewRequest(http.MethodGet, "/observe/report", nil).WithContext(ctx)
	recorder := httptest.NewRecorder()
	engine.ServeHTTP(recorder, request)
	return recorder
}

// TestReportHTTPProblemPassthroughExtensions checks explicit target problem
// statuses and extension fields pass through HTTP with exact values.
func TestReportHTTPProblemPassthroughExtensions(t *testing.T) {
	now := time.Date(2026, 12, 14, 12, 0, 0, 0, time.UTC)
	cases := []struct {
		name       string
		status     int
		problem    *problem.Error
		wantType   string
		wantDetail string
		wantExt    map[string]any
	}{
		{
			name:   "400 allowed targets",
			status: http.StatusBadRequest,
			problem: &problem.Error{
				Status: http.StatusBadRequest,
				Type:   problem.ProblemTypePrefix + "invalid-request",
				Title:  http.StatusText(http.StatusBadRequest),
				Detail: "target is not allowed",
				Ext:    problem.Extensions{"target": "bad", "allowed_targets": []string{"main"}},
			},
			wantType:   problem.ProblemTypePrefix + "invalid-request",
			wantDetail: "target is not allowed",
			wantExt:    map[string]any{"target": "bad", "allowed_targets": []any{"main"}},
		},
		{
			name:   "404 not found",
			status: http.StatusNotFound,
			problem: &problem.Error{
				Status: http.StatusNotFound,
				Type:   problem.ProblemTypePrefix + "not-found",
				Title:  http.StatusText(http.StatusNotFound),
				Detail: "target not recorded",
			},
			wantType:   problem.ProblemTypePrefix + "not-found",
			wantDetail: "target not recorded",
		},
		{
			name:   "409 conflict max targets",
			status: http.StatusConflict,
			problem: &problem.Error{
				Status: http.StatusConflict,
				Type:   problem.ProblemTypePrefix + "conflict",
				Title:  http.StatusText(http.StatusConflict),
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
			train := &reportFakeTrain{
				reportFn: func(context.Context, string, *time.Time, int) (trainReport, *problem.Error, error) {
					return trainReport{}, tc.problem, nil
				},
			}
			logger, buffer := newReportTestLogger()
			svc := newReportTestService(train, now, time.Hour, logger)
			recorder := serveReportHTTP(t, svc, url.Values{"target": []string{"main"}}, "")
			if recorder.Code != tc.status {
				t.Fatalf("status = %d, want %d; body=%s", recorder.Code, tc.status, recorder.Body.String())
			}
			var body map[string]any
			if err := json.Unmarshal(recorder.Body.Bytes(), &body); err != nil {
				t.Fatalf("decode problem %q: %v", recorder.Body.String(), err)
			}
			if body["type"] != tc.wantType || body["detail"] != tc.wantDetail {
				t.Errorf("body = %v, want type %q detail %q", body, tc.wantType, tc.wantDetail)
			}
			_, err := svc.handleReport(context.Background(), ReportRequest{Target: "main"}, &speedhttp.Meta{})
			perr := requireReportProblem(t, err)
			responderBody := reportRenderedProblemBody(t, perr)
			for key, want := range tc.wantExt {
				if !reflect.DeepEqual(responderBody[key], want) {
					t.Errorf("extension %q = %#v, want %#v", key, responderBody[key], want)
				}
			}
			if records := decodeReportLogs(t, buffer); len(records) != 0 {
				t.Errorf("problem document logged records: %v", records)
			}
		})
	}
}

// TestReportRealClientProblemStatusHandling checks explicit target 400/404
// problems pass through unlogged while 500/502/503/504 become a 503 with errors.
func TestReportRealClientProblemStatusHandling(t *testing.T) {
	now := time.Date(2026, 12, 14, 12, 0, 0, 0, time.UTC)
	for _, status := range []int{http.StatusBadRequest, http.StatusNotFound, http.StatusInternalServerError, http.StatusBadGateway, http.StatusServiceUnavailable, http.StatusGatewayTimeout} {
		t.Run(fmt.Sprintf("explicit/%d", status), func(t *testing.T) {
			problemType := problem.ProblemTypePrefix + "invalid-request"
			if status == http.StatusNotFound {
				problemType = problem.ProblemTypePrefix + "not-found"
			} else if status >= 500 {
				problemType = problem.ProblemTypePrefix + "github-error"
			}
			dispatcher := dispatcherFunc(func(_ context.Context, _ string, w nethttp.ResponseWriter, _ *nethttp.Request) error {
				w.Header().Set("Content-Type", "application/problem+json")
				w.WriteHeader(status)
				_, _ = fmt.Fprintf(w, `{"type":%q,"title":%q,"status":%d,"detail":"report answered %d"}`,
					problemType, nethttp.StatusText(status), status, status)
				return nil
			})
			var buffer bytes.Buffer
			svc := newReportTestService(newDispatcherClient(dispatcher, "api"), now, time.Hour, newReportLoggerAt(&buffer))
			if status < 500 {
				recorder := serveReportHTTP(t, svc, url.Values{"target": []string{"main"}}, "")
				if recorder.Code != status {
					t.Fatalf("status = %d, want %d; body=%s", recorder.Code, status, recorder.Body.String())
				}
				body := viewsDecodeJSON[map[string]any](t, recorder.Body.Bytes())
				if body["type"] != problemType || body["detail"] != fmt.Sprintf("report answered %d", status) {
					t.Errorf("body = %v, want passthrough problem", body)
				}
				if buffer.Len() != 0 {
					t.Errorf("logs = %q, want none for 4xx passthrough", buffer.String())
				}
				return
			}
			recorder := serveReportHTTP(t, svc, url.Values{"target": []string{"main"}}, "")
			if recorder.Code != http.StatusServiceUnavailable {
				t.Fatalf("status = %d, want 503; body=%s", recorder.Code, recorder.Body.String())
			}
			body := viewsDecodeJSON[map[string]any](t, recorder.Body.Bytes())
			if body["type"] != problem.ProblemTypePrefix+"dependency-unavailable" {
				t.Errorf("body type = %v, want dependency-unavailable", body["type"])
			}
			directSvc := newReportTestService(newDispatcherClient(dispatcher, "api"), now, time.Hour, slog.New(slog.DiscardHandler))
			_, directErr := directSvc.handleReport(context.Background(), ReportRequest{Target: "main"}, &speedhttp.Meta{})
			rendered := reportRenderedProblemBody(t, requireReportProblem(t, directErr))
			rawErrors, ok := rendered["errors"].([]any)
			if !ok || len(rawErrors) != 1 {
				t.Fatalf("body errors = %v, want one target failure", rendered["errors"])
			}
			entry, _ := rawErrors[0].(map[string]any)
			cause, _ := entry["cause"].(string)
			if entry["target"] != "main" || !strings.Contains(cause, `endpoint "api"`) || !strings.Contains(cause, fmt.Sprintf("HTTP %d", status)) {
				t.Errorf("error entry = %v, want endpoint and HTTP %d", entry, status)
			}
			record := observeTestRequireSingleModuleRecord(t, &buffer, "", "")
			if record["msg"] != "observe.report_target_failed" || record["target"] != "main" {
				t.Errorf("log = %v, want report_target_failed for main", record)
			}
			if logCause := fmt.Sprint(record["cause"]); !strings.Contains(logCause, `endpoint "api"`) || !strings.Contains(logCause, fmt.Sprintf("HTTP %d", status)) {
				t.Errorf("log cause = %q, want endpoint and HTTP %d", logCause, status)
			}
		})
	}
}

// TestReportAggregateServerProblems checks aggregate 5xx target failures log
// with the endpoint and all failing returns 503 with errors.
func TestReportAggregateServerProblems(t *testing.T) {
	now := time.Date(2026, 12, 14, 12, 0, 0, 0, time.UTC)
	for _, status := range []int{http.StatusInternalServerError, http.StatusBadGateway, http.StatusServiceUnavailable, http.StatusGatewayTimeout} {
		t.Run(fmt.Sprintf("%d", status), func(t *testing.T) {
			dispatcher := dispatcherFunc(func(_ context.Context, _ string, w nethttp.ResponseWriter, r *nethttp.Request) error {
				if strings.HasSuffix(r.URL.Path, "/config") {
					w.WriteHeader(nethttp.StatusOK)
					_, _ = io.WriteString(w, `{"targets":[{"name":"a","source":"configured"},{"name":"b","source":"configured"}]}`)
					return nil
				}
				w.WriteHeader(status)
				_, _ = fmt.Fprintf(w, `{"type":"urn:merge-train:github-error","title":"Bad Gateway","status":%d,"detail":"target failed"}`, status)
				return nil
			})
			var buffer bytes.Buffer
			svc := newReportTestService(newDispatcherClient(dispatcher, "api"), now, time.Hour, newReportLoggerAt(&buffer))
			recorder := serveReportHTTP(t, svc, nil, "")
			if recorder.Code != http.StatusServiceUnavailable {
				t.Fatalf("status = %d, want 503; body=%s", recorder.Code, recorder.Body.String())
			}
			directSvc := newReportTestService(newDispatcherClient(dispatcher, "api"), now, time.Hour, slog.New(slog.DiscardHandler))
			_, directErr := directSvc.handleReport(context.Background(), ReportRequest{}, &speedhttp.Meta{})
			rendered := reportRenderedProblemBody(t, requireReportProblem(t, directErr))
			rawErrors, ok := rendered["errors"].([]any)
			if !ok || len(rawErrors) != 2 {
				t.Fatalf("body errors = %v, want two entries", rendered["errors"])
			}
			records := decodeReportLogs(t, &buffer)
			if len(records) != 2 {
				t.Fatalf("logs = %v, want two warnings", records)
			}
			for _, record := range records {
				if record["msg"] != "observe.report_target_failed" {
					t.Errorf("record = %v, want report_target_failed", record)
				}
				cause := fmt.Sprint(record["cause"])
				if !strings.Contains(cause, `endpoint "api"`) || !strings.Contains(cause, fmt.Sprintf("HTTP %d", status)) {
					t.Errorf("cause = %q, want endpoint and HTTP %d", cause, status)
				}
			}
		})
	}
}

func newReportLoggerAt(buffer *bytes.Buffer) *slog.Logger {
	return slog.New(slog.NewJSONHandler(buffer, &slog.HandlerOptions{Level: slog.LevelDebug})).With(speedlog.ModuleAttrKey, ModuleName)
}

func reportRenderedProblemBody(t *testing.T, perr *problem.Error) map[string]any {
	t.Helper()
	recorder := httptest.NewRecorder()
	problem.Responder{}.RespondError(recorder, httptest.NewRequest(http.MethodGet, "/api/v1/observe/report", nil), perr.Problem())
	if recorder.Code != perr.Status {
		t.Errorf("rendered status = %d, want %d", recorder.Code, perr.Status)
	}
	var body map[string]any
	if err := json.Unmarshal(recorder.Body.Bytes(), &body); err != nil {
		t.Fatalf("decode rendered problem: %v", err)
	}
	return body
}

// TestReportConfiguredEndpointDetail checks report config failure 500 detail
// names the configured endpoint.
func TestReportConfiguredEndpointDetail(t *testing.T) {
	now := time.Date(2026, 12, 14, 12, 0, 0, 0, time.UTC)
	train := &reportFakeTrain{
		configFn: func(context.Context) (trainConfig, *problem.Error, error) {
			return trainConfig{}, nil, errInvalidTrainEndpoint
		},
	}
	logger, _ := newReportTestLogger()
	svc := newReportService(train, logger, func() time.Time { return now }, time.Hour, "custom-endpoint")
	_, err := svc.handleReport(context.Background(), ReportRequest{}, &speedhttp.Meta{})
	perr := requireReportProblem(t, err)
	if perr.Status != http.StatusInternalServerError || !strings.Contains(perr.Detail, `"custom-endpoint"`) {
		t.Errorf("problem = %+v, want 500 detail naming custom-endpoint", perr)
	}
}

// TestReportExplicitTargetProblemPassthrough checks explicit target problem documents pass through with extensions.
func TestReportExplicitTargetProblemPassthrough(t *testing.T) {
	now := time.Date(2026, 12, 14, 12, 0, 0, 0, time.UTC)
	window := 24 * time.Hour
	cases := []struct {
		name    string
		problem *problem.Error
	}{
		{
			name: "invalid request",
			problem: &problem.Error{
				Status: http.StatusBadRequest,
				Type:   problem.ProblemTypePrefix + "invalid-request",
				Title:  http.StatusText(http.StatusBadRequest),
				Detail: "target is not allowed",
				Ext: problem.Extensions{
					"target":          "other",
					"allowed_targets": []string{"main", "integ/*"},
				},
			},
		},
		{
			name: "not found",
			problem: &problem.Error{
				Status: http.StatusNotFound,
				Type:   problem.ProblemTypePrefix + "not-found",
				Title:  http.StatusText(http.StatusNotFound),
				Detail: "target is not recorded",
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			train := &reportFakeTrain{
				reportFn: func(context.Context, string, *time.Time, int) (trainReport, *problem.Error, error) {
					return trainReport{}, tc.problem, nil
				},
			}
			logger, buffer := newReportTestLogger()
			svc := newReportTestService(train, now, window, logger)
			reply, err := svc.handleReport(context.Background(), ReportRequest{Target: "other"}, &speedhttp.Meta{})
			if reply != nil {
				t.Errorf("reply = %v, want nil", reply)
			}
			if got := requireReportProblem(t, err); got != tc.problem {
				t.Errorf("error = %p, want passthrough of %p", got, tc.problem)
			}
			if got := train.configCount(); got != 0 {
				t.Errorf("train.config calls = %d, want 0", got)
			}
			calls := train.snapshotReportCalls()
			if len(calls) != 1 {
				t.Fatalf("train.report calls = %d, want 1", len(calls))
			}
			if calls[0].target != "other" {
				t.Errorf("target = %q, want other", calls[0].target)
			}
			if calls[0].since == nil || !calls[0].since.Equal(now.Add(-window)) {
				t.Errorf("since = %v, want %v", calls[0].since, now.Add(-window))
			}
			if calls[0].limit != 0 {
				t.Errorf("limit = %d, want 0", calls[0].limit)
			}
			if buffer.Len() != 0 {
				t.Errorf("unexpected log records: %s", buffer.String())
			}
		})
	}

	t.Run("problem document preserves extensions", func(t *testing.T) {
		document := &problem.Error{
			Status: http.StatusBadRequest,
			Type:   problem.ProblemTypePrefix + "invalid-request",
			Title:  http.StatusText(http.StatusBadRequest),
			Detail: "target is not allowed",
			Ext: problem.Extensions{
				"target":          "other",
				"allowed_targets": []string{"main", "integ/*"},
			},
		}
		train := &reportFakeTrain{
			reportFn: func(context.Context, string, *time.Time, int) (trainReport, *problem.Error, error) {
				return trainReport{}, document, nil
			},
		}
		logger, _ := newReportTestLogger()
		svc := newReportTestService(train, now, window, logger)
		_, err := svc.handleReport(context.Background(), ReportRequest{Target: "other"}, &speedhttp.Meta{})
		perr := requireReportProblem(t, err)
		recorder := httptest.NewRecorder()
		problem.Responder{}.RespondError(recorder, httptest.NewRequest(http.MethodGet, "/api/v1/observe/report", nil), perr.Problem())
		var body map[string]any
		if err := json.Unmarshal(recorder.Body.Bytes(), &body); err != nil {
			t.Fatalf("decode problem document: %v", err)
		}
		if body["target"] != "other" {
			t.Errorf("body.target = %v, want other", body["target"])
		}
		allowed, ok := body["allowed_targets"].([]any)
		if !ok || len(allowed) != 2 || allowed[0] != "main" || allowed[1] != "integ/*" {
			t.Errorf("body.allowed_targets = %v", body["allowed_targets"])
		}
	})
}

// TestReportAggregatePartialFailure checks partial target failures enter errors and log sanitized causes.
func TestReportAggregatePartialFailure(t *testing.T) {
	now := time.Date(2026, 12, 14, 12, 0, 0, 0, time.UTC)
	window := 24 * time.Hour
	betaProblem := &problem.Error{
		Status: http.StatusNotFound,
		Type:   problem.ProblemTypePrefix + "not-found",
		Title:  http.StatusText(http.StatusNotFound),
		Detail: "target beta is not recorded",
	}
	gammaError := errors.New("dispatch https://example.test/api/v1/trains/gamma/report?since=2026-12-13T12:00:00Z&token=supersecret failed")
	train := &reportFakeTrain{
		configFn: func(context.Context) (trainConfig, *problem.Error, error) {
			return trainConfig{Targets: []trainConfigTarget{
				{Name: "gamma", Source: "implicit"},
				{Name: "beta", Source: "configured"},
				{Name: "alpha", Source: "configured"},
			}}, nil, nil
		},
		reportFn: func(_ context.Context, target string, _ *time.Time, _ int) (trainReport, *problem.Error, error) {
			switch target {
			case "alpha":
				return trainReport{
					Target:        "alpha",
					From:          time.Date(2026, 12, 13, 12, 0, 0, 0, time.UTC),
					To:            time.Date(2026, 12, 14, 8, 0, 0, 0, time.UTC),
					Landed:        []trainLanded{{SegmentID: 1, DurationSeconds: 10}},
					Retries:       1,
					UrgentInserts: 2,
					Performance:   json.RawMessage(`{}`),
					HasMore:       json.RawMessage(`{}`),
				}, nil, nil
			case "beta":
				return trainReport{}, betaProblem, nil
			case "gamma":
				return trainReport{}, nil, gammaError
			default:
				return trainReport{}, nil, fmt.Errorf("unexpected target %q", target)
			}
		},
	}
	logger, buffer := newReportTestLogger()
	svc := newReportTestService(train, now, window, logger)

	recorder := serveReportHTTP(t, svc, nil, "")
	requireReportSuccessHeaders(t, recorder)
	view := decodeReportView(t, recorder)

	if len(view.Targets) != 1 || view.Targets[0].Target != "alpha" {
		t.Fatalf("targets = %+v, want only alpha", view.Targets)
	}
	if len(view.Errors) != 2 {
		t.Fatalf("errors = %+v, want 2 entries", view.Errors)
	}
	if view.Errors[0].Target != "beta" || view.Errors[0].Cause != betaProblem.Detail {
		t.Errorf("errors[0] = %+v, want beta with detail cause", view.Errors[0])
	}
	if view.Errors[1].Target != "gamma" {
		t.Errorf("errors[1].target = %q, want gamma", view.Errors[1].Target)
	}
	gammaCause := view.Errors[1].Cause
	if gammaCause == "" || strings.Contains(gammaCause, "supersecret") ||
		strings.Contains(gammaCause, "token=") || strings.Contains(gammaCause, "?") {
		t.Errorf("errors[1].cause = %q, want sanitized cause", gammaCause)
	}
	if !strings.Contains(gammaCause, "gamma/report") {
		t.Errorf("errors[1].cause = %q, want dispatch context", gammaCause)
	}
	if view.Total.Landed != 1 || view.Total.Retries != 1 || view.Total.UrgentInserts != 2 {
		t.Errorf("total = %+v, want only alpha contributions", view.Total)
	}

	records := decodeReportLogs(t, buffer)
	if len(records) != 2 {
		t.Fatalf("log records = %d, want 2: %s", len(records), buffer.String())
	}
	for index, target := range []string{"beta", "gamma"} {
		record := records[index]
		if record["msg"] != "observe.report_target_failed" {
			t.Errorf("record[%d].msg = %v, want observe.report_target_failed", index, record["msg"])
		}
		if record["level"] != "WARN" {
			t.Errorf("record[%d].level = %v, want WARN", index, record["level"])
		}
		if record["target"] != target {
			t.Errorf("record[%d].target = %v, want %s", index, record["target"], target)
		}
		if record["cause"] != view.Errors[index].Cause {
			t.Errorf("record[%d].cause = %v, want %q", index, record["cause"], view.Errors[index].Cause)
		}
	}
	for _, secret := range []string{"supersecret", "token=", "?"} {
		if strings.Contains(fmt.Sprint(records[1]["cause"]), secret) {
			t.Errorf("gamma log cause contains %q: %v", secret, records[1]["cause"])
		}
	}
}

// TestReportAllTargetsFailed checks all target failures return 503 with errors and explicit failures map correctly.
func TestReportAllTargetsFailed(t *testing.T) {
	now := time.Date(2026, 12, 14, 12, 0, 0, 0, time.UTC)
	window := 24 * time.Hour

	t.Run("all transport failures aggregate", func(t *testing.T) {
		train := &reportFakeTrain{
			configFn: func(context.Context) (trainConfig, *problem.Error, error) {
				return trainConfig{Targets: []trainConfigTarget{
					{Name: "b", Source: "configured"},
					{Name: "a", Source: "configured"},
				}}, nil, nil
			},
			reportFn: func(_ context.Context, target string, _ *time.Time, _ int) (trainReport, *problem.Error, error) {
				return trainReport{}, nil, errors.New("dial tcp: refused for " + target + "?token=secret")
			},
		}
		logger, buffer := newReportTestLogger()
		svc := newReportTestService(train, now, window, logger)
		reply, err := svc.handleReport(context.Background(), ReportRequest{}, &speedhttp.Meta{})
		if reply != nil {
			t.Errorf("reply = %v, want nil", reply)
		}
		perr := requireReportProblem(t, err)
		if perr.Status != http.StatusServiceUnavailable {
			t.Errorf("status = %d, want 503", perr.Status)
		}
		if perr.Type != problem.ProblemTypePrefix+"dependency-unavailable" {
			t.Errorf("type = %q, want dependency-unavailable", perr.Type)
		}
		if perr.Headers["Retry-After"] != "1" {
			t.Errorf("Retry-After = %q, want 1", perr.Headers["Retry-After"])
		}
		errs, ok := perr.Ext["errors"].([]ReportError)
		if !ok || len(errs) != 2 {
			t.Fatalf("ext.errors = %#v, want []ReportError len 2", perr.Ext["errors"])
		}
		if errs[0].Target != "a" || errs[1].Target != "b" {
			t.Errorf("errors order = %+v, want sorted a, b", errs)
		}
		for _, entry := range errs {
			if strings.Contains(entry.Cause, "token=") || strings.Contains(entry.Cause, "?") {
				t.Errorf("cause %q was not sanitized", entry.Cause)
			}
			if strings.Contains(entry.Cause, "secret") {
				t.Errorf("cause %q contains secret", entry.Cause)
			}
		}
		records := decodeReportLogs(t, buffer)
		if len(records) != 2 {
			t.Fatalf("log records = %d, want 2", len(records))
		}
		for index, target := range []string{"a", "b"} {
			if records[index]["msg"] != "observe.report_target_failed" || records[index]["target"] != target {
				t.Errorf("record[%d] = %v, want %s warning", index, records[index], target)
			}
		}

		recorder := httptest.NewRecorder()
		problem.Responder{}.RespondError(
			recorder,
			httptest.NewRequest(http.MethodGet, "/api/v1/observe/report", nil),
			perr.Problem(),
		)
		if recorder.Code != http.StatusServiceUnavailable {
			t.Errorf("HTTP status = %d, want 503", recorder.Code)
		}
		if recorder.Header().Get("Retry-After") != "1" {
			t.Errorf("HTTP Retry-After = %q, want 1", recorder.Header().Get("Retry-After"))
		}
		var body map[string]any
		if err := json.Unmarshal(recorder.Body.Bytes(), &body); err != nil {
			t.Fatalf("decode problem document: %v", err)
		}
		if body["status"] != float64(http.StatusServiceUnavailable) {
			t.Errorf("body.status = %v, want 503", body["status"])
		}
		rawErrors, ok := body["errors"].([]any)
		if !ok || len(rawErrors) != 2 {
			t.Fatalf("body.errors = %v, want 2 entries", body["errors"])
		}
		for index, want := range []string{"a", "b"} {
			entry, ok := rawErrors[index].(map[string]any)
			if !ok {
				t.Fatalf("body.errors[%d] = %T, want object", index, rawErrors[index])
			}
			if entry["target"] != want {
				t.Errorf("body.errors[%d].target = %v, want %s", index, entry["target"], want)
			}
			if cause, _ := entry["cause"].(string); cause == "" {
				t.Errorf("body.errors[%d].cause is empty", index)
			}
		}
	})

	t.Run("all problem documents aggregate", func(t *testing.T) {
		train := &reportFakeTrain{
			configFn: func(context.Context) (trainConfig, *problem.Error, error) {
				return trainConfig{Targets: []trainConfigTarget{
					{Name: "a", Source: "configured"},
					{Name: "b", Source: "configured"},
				}}, nil, nil
			},
			reportFn: func(_ context.Context, target string, _ *time.Time, _ int) (trainReport, *problem.Error, error) {
				return trainReport{}, &problem.Error{
					Status: http.StatusNotFound,
					Type:   problem.ProblemTypePrefix + "not-found",
					Title:  http.StatusText(http.StatusNotFound),
					Detail: "missing " + target,
				}, nil
			},
		}
		logger, buffer := newReportTestLogger()
		svc := newReportTestService(train, now, window, logger)
		reply, err := svc.handleReport(context.Background(), ReportRequest{}, &speedhttp.Meta{})
		if reply != nil {
			t.Errorf("reply = %v, want nil", reply)
		}
		perr := requireReportProblem(t, err)
		if perr.Status != http.StatusServiceUnavailable {
			t.Errorf("status = %d, want 503", perr.Status)
		}
		errs, ok := perr.Ext["errors"].([]ReportError)
		if !ok || len(errs) != 2 || errs[0].Cause != "missing a" || errs[1].Cause != "missing b" {
			t.Errorf("ext.errors = %#v", perr.Ext["errors"])
		}
		if records := decodeReportLogs(t, buffer); len(records) != 2 {
			t.Errorf("log records = %d, want 2", len(records))
		}
	})

	t.Run("explicit target transport failure", func(t *testing.T) {
		train := &reportFakeTrain{
			reportFn: func(context.Context, string, *time.Time, int) (trainReport, *problem.Error, error) {
				return trainReport{}, nil, errors.New("observe: decode train.report response: unexpected EOF?token=secret")
			},
		}
		logger, buffer := newReportTestLogger()
		svc := newReportTestService(train, now, window, logger)
		reply, err := svc.handleReport(context.Background(), ReportRequest{Target: "main"}, &speedhttp.Meta{})
		if reply != nil {
			t.Errorf("reply = %v, want nil", reply)
		}
		perr := requireReportProblem(t, err)
		if perr.Status != http.StatusServiceUnavailable {
			t.Errorf("status = %d, want 503", perr.Status)
		}
		errs, ok := perr.Ext["errors"].([]ReportError)
		if !ok || len(errs) != 1 {
			t.Fatalf("ext.errors = %#v, want one entry", perr.Ext["errors"])
		}
		if errs[0].Target != "main" || strings.Contains(errs[0].Cause, "secret") || strings.Contains(errs[0].Cause, "?") {
			t.Errorf("errors[0] = %+v, want sanitized main cause", errs[0])
		}
		if got := train.configCount(); got != 0 {
			t.Errorf("train.config calls = %d, want 0", got)
		}
		records := decodeReportLogs(t, buffer)
		if len(records) != 1 || records[0]["msg"] != "observe.report_target_failed" || records[0]["target"] != "main" {
			t.Errorf("log records = %v, want one main warning", records)
		}
	})

	t.Run("explicit target invalid endpoint", func(t *testing.T) {
		train := &reportFakeTrain{
			reportFn: func(context.Context, string, *time.Time, int) (trainReport, *problem.Error, error) {
				return trainReport{}, nil, fmt.Errorf("%w: endpoint %q", errInvalidTrainEndpoint, "api")
			},
		}
		logger, buffer := newReportTestLogger()
		svc := newReportTestService(train, now, window, logger)
		reply, err := svc.handleReport(context.Background(), ReportRequest{Target: "main"}, &speedhttp.Meta{})
		if reply != nil {
			t.Errorf("reply = %v, want nil", reply)
		}
		perr := requireReportProblem(t, err)
		if perr.Status != http.StatusInternalServerError {
			t.Errorf("status = %d, want 500", perr.Status)
		}
		if perr.Type != problem.ProblemTypePrefix+"config-error" {
			t.Errorf("type = %q, want config-error", perr.Type)
		}
		if len(perr.Ext) != 0 || len(perr.Headers) != 0 {
			t.Errorf("ext/headers = %v/%v, want none", perr.Ext, perr.Headers)
		}
		records := decodeReportLogs(t, buffer)
		if len(records) != 1 || records[0]["msg"] != "observe.report_target_failed" || records[0]["target"] != "main" {
			t.Errorf("log records = %v, want one main warning", records)
		}
	})

	t.Run("aggregate invalid endpoint", func(t *testing.T) {
		train := &reportFakeTrain{
			configFn: func(context.Context) (trainConfig, *problem.Error, error) {
				return trainConfig{Targets: []trainConfigTarget{{Name: "main", Source: "configured"}}}, nil, nil
			},
			reportFn: func(context.Context, string, *time.Time, int) (trainReport, *problem.Error, error) {
				return trainReport{}, nil, fmt.Errorf("%w: endpoint %q", errInvalidTrainEndpoint, "api")
			},
		}
		logger, _ := newReportTestLogger()
		svc := newReportTestService(train, now, window, logger)
		_, err := svc.handleReport(context.Background(), ReportRequest{}, &speedhttp.Meta{})
		perr := requireReportProblem(t, err)
		if perr.Status != http.StatusInternalServerError || perr.Type != problem.ProblemTypePrefix+"config-error" {
			t.Errorf("problem = %+v, want 500 config-error", perr)
		}
	})
}

// TestReportEmptyTargets checks an empty target list returns an empty report with request bounds.
func TestReportEmptyTargets(t *testing.T) {
	now := time.Date(2026, 12, 14, 12, 0, 0, 0, time.UTC)
	window := 24 * time.Hour

	t.Run("default window with no targets", func(t *testing.T) {
		train := &reportFakeTrain{
			configFn: func(context.Context) (trainConfig, *problem.Error, error) {
				return trainConfig{Targets: nil}, nil, nil
			},
		}
		logger, _ := newReportTestLogger()
		svc := newReportTestService(train, now, window, logger)
		recorder := serveReportHTTP(t, svc, nil, "")
		requireReportSuccessHeaders(t, recorder)
		view := decodeReportView(t, recorder)
		if view.Schema != observeReportSchema {
			t.Errorf("schema = %q, want %q", view.Schema, observeReportSchema)
		}
		if !view.From.Equal(now.Add(-window)) || !view.To.Equal(now) {
			t.Errorf("from/to = %v/%v, want %v/%v", view.From, view.To, now.Add(-window), now)
		}
		if len(view.Targets) != 0 || len(view.Errors) != 0 {
			t.Errorf("targets/errors = %d/%d, want empty", len(view.Targets), len(view.Errors))
		}
		if view.Total.VoidedByReason == nil || len(view.Total.VoidedByReason) != 0 {
			t.Errorf("voided_by_reason = %v, want empty map", view.Total.VoidedByReason)
		}
		if view.Total.FirstPass != nil {
			t.Errorf("first_pass = %v, want nil", *view.Total.FirstPass)
		}
		if view.Total.MedianTimeToLandSeconds != 0 || view.Total.Landed != 0 {
			t.Errorf("total = %+v, want zero", view.Total)
		}
		object := decodeReportObject(t, recorder.Body.Bytes())
		if string(object["targets"]) != "[]" {
			t.Errorf("targets JSON = %s, want []", object["targets"])
		}
		if string(object["errors"]) != "[]" {
			t.Errorf("errors JSON = %s, want []", object["errors"])
		}
		var total map[string]json.RawMessage
		if err := json.Unmarshal(object["total"], &total); err != nil {
			t.Fatalf("decode total: %v", err)
		}
		if string(total["voided_by_reason"]) != "{}" {
			t.Errorf("voided_by_reason JSON = %s, want {}", total["voided_by_reason"])
		}
		if _, exists := total["first_pass"]; exists {
			t.Error("total contains first_pass with zero denominator; want omitted")
		}
		if got := train.configCount(); got != 1 {
			t.Errorf("train.config calls = %d, want 1", got)
		}
		if calls := train.snapshotReportCalls(); len(calls) != 0 {
			t.Errorf("train.report calls = %d, want 0", len(calls))
		}
	})

	t.Run("explicit since with empty target list", func(t *testing.T) {
		train := &reportFakeTrain{
			configFn: func(context.Context) (trainConfig, *problem.Error, error) {
				return trainConfig{Targets: []trainConfigTarget{}}, nil, nil
			},
		}
		logger, _ := newReportTestLogger()
		svc := newReportTestService(train, now, window, logger)
		query := url.Values{}
		since := "2026-12-14T02:00:00Z"
		query.Set("since", since)
		recorder := serveReportHTTP(t, svc, query, "")
		requireReportSuccessHeaders(t, recorder)
		view := decodeReportView(t, recorder)
		wantSince, _ := time.Parse(time.RFC3339, since)
		if !view.From.Equal(wantSince) || !view.To.Equal(now) {
			t.Errorf("from/to = %v/%v, want %v/%v", view.From, view.To, wantSince, now)
		}
		if len(view.Targets) != 0 || len(view.Errors) != 0 {
			t.Errorf("targets/errors = %d/%d, want empty", len(view.Targets), len(view.Errors))
		}
		if got := train.configCount(); got != 1 {
			t.Errorf("train.config calls = %d, want 1", got)
		}
		if calls := train.snapshotReportCalls(); len(calls) != 0 {
			t.Errorf("train.report calls = %d, want 0", len(calls))
		}
	})
}

// TestReportTotalsAggregation checks report totals, voided reasons, check sums and per-target sum fields.
func TestReportTotalsAggregation(t *testing.T) {
	now := time.Date(2026, 12, 14, 12, 0, 0, 0, time.UTC)
	window := 24 * time.Hour
	closedAlpha := time.Date(2026, 12, 14, 2, 30, 0, 0, time.UTC)
	closedNegative := time.Date(2026, 12, 14, 6, 0, 0, 0, time.UTC)
	closedBeta := time.Date(2026, 12, 14, 0, 1, 0, 0, time.UTC)
	reports := map[string]trainReport{
		"alpha": {
			Target: "alpha",
			From:   time.Date(2026, 12, 13, 12, 0, 0, 0, time.UTC),
			To:     time.Date(2026, 12, 14, 8, 0, 0, 0, time.UTC),
			Landed: []trainLanded{
				{SegmentID: 1, Base: "b1", Head: "h1", LandedAt: now.Add(-2 * time.Hour), DurationSeconds: 10},
				{SegmentID: 2, Base: "b2", Head: "h2", LandedAt: now.Add(-time.Hour), DurationSeconds: 100},
			},
			Voided: []trainVoided{
				{SegmentID: 3, Reason: "cancelled", ReasonDetail: "one", VoidedAt: now.Add(-3 * time.Hour)},
				{SegmentID: 4, Reason: "branch_changed", ReasonDetail: "two", VoidedAt: now.Add(-3 * time.Hour)},
				{SegmentID: 5, Reason: "cancelled", ReasonDetail: "three", VoidedAt: now.Add(-3 * time.Hour)},
			},
			Checks: trainChecks{Runs: 10, Passed: 7, Failed: 3, MedianRunSeconds: 42},
			Rates: trainRates{
				FirstPass:               0.75,
				FirstPassNumerator:      3,
				FirstPassDenominator:    4,
				MedianTimeToLandSeconds: 55,
			},
			Breakages: []trainBreakage{
				{
					Since:    time.Date(2026, 12, 14, 1, 0, 0, 0, time.UTC),
					Failing:  json.RawMessage(`{"checks":["unit"]}`),
					ClosedAt: &closedAlpha,
				},
				{
					Since:   time.Date(2026, 12, 14, 5, 0, 0, 0, time.UTC),
					Failing: json.RawMessage(`[]`),
				},
				{
					Since:    time.Date(2026, 12, 14, 7, 0, 0, 0, time.UTC),
					Failing:  json.RawMessage(`null`),
					ClosedAt: &closedNegative,
				},
			},
			Retries:       3,
			UrgentInserts: 2,
			Performance:   json.RawMessage(`{"histograms":[],"jobs":[]}`),
			HasMore:       json.RawMessage(`{"landed":false,"voided":true,"breakages":false}`),
		},
		"beta": {
			Target: "beta",
			From:   time.Date(2026, 12, 13, 8, 0, 0, 0, time.UTC),
			To:     time.Date(2026, 12, 14, 10, 0, 0, 0, time.UTC),
			Landed: []trainLanded{{SegmentID: 6, Base: "b6", Head: "h6", LandedAt: now.Add(-time.Hour), DurationSeconds: 30}},
			Voided: []trainVoided{
				{SegmentID: 7, Reason: "cancelled", ReasonDetail: "four", VoidedAt: now.Add(-2 * time.Hour)},
				{SegmentID: 8, Reason: "target_missing", ReasonDetail: "five", VoidedAt: now.Add(-2 * time.Hour)},
			},
			Checks: trainChecks{Runs: 11, Passed: 8, Failed: 3, MedianRunSeconds: 99},
			Rates: trainRates{
				FirstPass:               2.0 / 3.0,
				FirstPassNumerator:      2,
				FirstPassDenominator:    3,
				MedianTimeToLandSeconds: 77,
			},
			Breakages: []trainBreakage{
				{
					Since:    time.Date(2026, 12, 14, 0, 0, 0, 0, time.UTC),
					Failing:  json.RawMessage(`{"checks":["unit"]}`),
					ClosedAt: &closedBeta,
				},
				{
					Since:   time.Date(2026, 12, 14, 6, 0, 0, 0, time.UTC),
					Failing: json.RawMessage(`[]`),
				},
			},
			Retries:       4,
			UrgentInserts: 5,
			Performance:   json.RawMessage(`{"histograms":[],"jobs":[{"name":"unit"}]}`),
			HasMore:       json.RawMessage(`{"landed":true,"voided":false,"breakages":false}`),
		},
	}
	train := &reportFakeTrain{
		configFn: func(context.Context) (trainConfig, *problem.Error, error) {
			return trainConfig{Targets: []trainConfigTarget{
				{Name: "beta", Source: "configured"},
				{Name: "alpha", Source: "configured"},
			}}, nil, nil
		},
		reportFn: func(_ context.Context, target string, _ *time.Time, _ int) (trainReport, *problem.Error, error) {
			report, ok := reports[target]
			if !ok {
				return trainReport{}, nil, fmt.Errorf("unexpected target %q", target)
			}
			return report, nil, nil
		},
	}
	logger, _ := newReportTestLogger()
	svc := newReportTestService(train, now, window, logger)

	recorder := serveReportHTTP(t, svc, nil, "")
	requireReportSuccessHeaders(t, recorder)
	view := decodeReportView(t, recorder)

	if len(view.Targets) != 2 || view.Targets[0].Target != "alpha" || view.Targets[1].Target != "beta" {
		t.Fatalf("targets = %+v, want sorted alpha, beta", view.Targets)
	}
	calls := train.snapshotReportCalls()
	if len(calls) != 2 || calls[0].target != "alpha" || calls[1].target != "beta" {
		t.Fatalf("report calls = %+v, want alpha then beta", calls)
	}
	for index, call := range calls {
		if call.since == nil || !call.since.Equal(now.Add(-window)) {
			t.Errorf("calls[%d].since = %v, want %v", index, call.since, now.Add(-window))
		}
		if call.limit != 0 {
			t.Errorf("calls[%d].limit = %d, want 0", index, call.limit)
		}
	}
	wantFrom := time.Date(2026, 12, 13, 8, 0, 0, 0, time.UTC)
	wantTo := time.Date(2026, 12, 14, 10, 0, 0, 0, time.UTC)
	if !view.From.Equal(wantFrom) || !view.To.Equal(wantTo) {
		t.Errorf("from/to = %v/%v, want %v/%v", view.From, view.To, wantFrom, wantTo)
	}

	alpha := view.Targets[0]
	if len(alpha.Landed) != 2 || alpha.Landed[0].DurationSeconds != 10 || alpha.Landed[1].DurationSeconds != 100 {
		t.Errorf("alpha landed = %+v", alpha.Landed)
	}
	if len(alpha.Voided) != 3 {
		t.Errorf("alpha voided len = %d, want 3", len(alpha.Voided))
	}
	if len(alpha.Breakages) != 3 {
		t.Fatalf("alpha breakages len = %d, want 3", len(alpha.Breakages))
	}
	if alpha.Breakages[0].ClosedAt == nil || alpha.Breakages[1].ClosedAt != nil || alpha.Breakages[2].ClosedAt == nil {
		t.Errorf("alpha breakage closed_at = %v/%v/%v", alpha.Breakages[0].ClosedAt, alpha.Breakages[1].ClosedAt, alpha.Breakages[2].ClosedAt)
	}
	if string(alpha.Performance) != string(reports["alpha"].Performance) {
		t.Errorf("alpha performance = %s", alpha.Performance)
	}
	if string(alpha.HasMore) != string(reports["alpha"].HasMore) {
		t.Errorf("alpha has_more = %s", alpha.HasMore)
	}

	totals := view.Total
	if totals.Landed != 3 {
		t.Errorf("total.landed = %d, want 3", totals.Landed)
	}
	wantVoided := map[string]int{"cancelled": 3, "branch_changed": 1, "target_missing": 1}
	if len(totals.VoidedByReason) != len(wantVoided) {
		t.Fatalf("voided_by_reason = %v, want %v", totals.VoidedByReason, wantVoided)
	}
	for reason, count := range wantVoided {
		if totals.VoidedByReason[reason] != count {
			t.Errorf("voided_by_reason[%q] = %d, want %d", reason, totals.VoidedByReason[reason], count)
		}
	}
	if totals.CheckRuns != 21 || totals.CheckPassed != 15 || totals.CheckFailed != 6 {
		t.Errorf("check totals = %d/%d/%d, want 21/15/6", totals.CheckRuns, totals.CheckPassed, totals.CheckFailed)
	}
	if totals.FirstPassNumerator != 5 || totals.FirstPassDenominator != 7 {
		t.Errorf("first pass num/den = %d/%d, want 5/7", totals.FirstPassNumerator, totals.FirstPassDenominator)
	}
	if totals.FirstPass == nil || math.Abs(*totals.FirstPass-5.0/7.0) > 1e-12 {
		t.Errorf("total.first_pass = %v, want 5/7", totals.FirstPass)
	}
	if totals.MedianTimeToLandSeconds != 30 {
		t.Errorf("median_time_to_land_seconds = %d, want 30", totals.MedianTimeToLandSeconds)
	}
	if totals.OpenBreakages != 2 {
		t.Errorf("open_breakages = %d, want 2", totals.OpenBreakages)
	}
	if totals.BreakageSeconds != 5460 {
		t.Errorf("breakage_seconds = %d, want 5460", totals.BreakageSeconds)
	}
	if totals.Retries != 7 || totals.UrgentInserts != 7 {
		t.Errorf("retries/urgent = %d/%d, want 7/7", totals.Retries, totals.UrgentInserts)
	}
}

// TestReportMedianTimeToLand checks the median time to land across odd, even and cross-target durations.
func TestReportMedianTimeToLand(t *testing.T) {
	now := time.Date(2026, 12, 14, 12, 0, 0, 0, time.UTC)
	window := 24 * time.Hour
	cases := []struct {
		name      string
		targets   []string
		durations map[string][]int64
		want      int64
	}{
		{name: "empty", targets: []string{"main"}, durations: map[string][]int64{"main": nil}, want: 0},
		{name: "single value", targets: []string{"main"}, durations: map[string][]int64{"main": {5}}, want: 5},
		{name: "odd unsorted", targets: []string{"main"}, durations: map[string][]int64{"main": {100, 1, 50}}, want: 50},
		{name: "even average", targets: []string{"main"}, durations: map[string][]int64{"main": {10, 100}}, want: 55},
		{name: "even floor", targets: []string{"main"}, durations: map[string][]int64{"main": {5, 10}}, want: 7},
		{name: "even unsorted", targets: []string{"main"}, durations: map[string][]int64{"main": {100, 1, 50, 2}}, want: 26},
		{name: "duplicates", targets: []string{"main"}, durations: map[string][]int64{"main": {7, 7, 7, 7}}, want: 7},
		{
			name:    "across targets not per-target medians",
			targets: []string{"b", "a"},
			durations: map[string][]int64{
				"a": {0, 100},
				"b": {10},
			},
			want: 10,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			train := &reportFakeTrain{
				configFn: func(context.Context) (trainConfig, *problem.Error, error) {
					targets := make([]trainConfigTarget, 0, len(tc.targets))
					for _, target := range tc.targets {
						targets = append(targets, trainConfigTarget{Name: target, Source: "configured"})
					}
					return trainConfig{Targets: targets}, nil, nil
				},
				reportFn: func(_ context.Context, target string, _ *time.Time, _ int) (trainReport, *problem.Error, error) {
					durations := tc.durations[target]
					landed := make([]trainLanded, 0, len(durations))
					for index, duration := range durations {
						landed = append(landed, trainLanded{
							SegmentID:       int64(index + 1),
							Base:            "base",
							Head:            "head",
							LandedAt:        now.Add(-time.Hour),
							DurationSeconds: int(duration),
						})
					}
					return trainReport{
						Target:      target,
						From:        now.Add(-window),
						To:          now,
						Landed:      landed,
						Performance: json.RawMessage(`{}`),
						HasMore:     json.RawMessage(`{}`),
					}, nil, nil
				},
			}
			logger, _ := newReportTestLogger()
			svc := newReportTestService(train, now, window, logger)
			recorder := serveReportHTTP(t, svc, nil, "")
			view := decodeReportView(t, recorder)
			if got := view.Total.MedianTimeToLandSeconds; got != tc.want {
				t.Errorf("median_time_to_land_seconds = %d, want %d", got, tc.want)
			}
		})
	}
}

// TestReportFirstPassOmission checks first_pass is omitted at zero denominator and weighted when positive.
func TestReportFirstPassOmission(t *testing.T) {
	now := time.Date(2026, 12, 14, 12, 0, 0, 0, time.UTC)
	window := 24 * time.Hour

	t.Run("zero denominator omits ratio", func(t *testing.T) {
		train := &reportFakeTrain{
			configFn: func(context.Context) (trainConfig, *problem.Error, error) {
				return trainConfig{Targets: []trainConfigTarget{{Name: "main", Source: "configured"}}}, nil, nil
			},
			reportFn: func(_ context.Context, target string, _ *time.Time, _ int) (trainReport, *problem.Error, error) {
				return trainReport{
					Target:      target,
					From:        now.Add(-window),
					To:          now,
					Rates:       trainRates{FirstPassNumerator: 0, FirstPassDenominator: 0},
					HasMore:     json.RawMessage(`{}`),
					Performance: json.RawMessage(`{}`),
				}, nil, nil
			},
		}
		logger, _ := newReportTestLogger()
		svc := newReportTestService(train, now, window, logger)
		recorder := serveReportHTTP(t, svc, nil, "")
		view := decodeReportView(t, recorder)
		if view.Total.FirstPass != nil {
			t.Errorf("total.first_pass = %v, want nil", *view.Total.FirstPass)
		}
		if view.Targets[0].Rates.FirstPass != nil {
			t.Errorf("target rates.first_pass = %v, want nil", *view.Targets[0].Rates.FirstPass)
		}
		object := decodeReportObject(t, recorder.Body.Bytes())
		var total map[string]json.RawMessage
		if err := json.Unmarshal(object["total"], &total); err != nil {
			t.Fatalf("decode total: %v", err)
		}
		if _, exists := total["first_pass"]; exists {
			t.Error("total JSON contains first_pass with zero denominator")
		}
		if string(total["first_pass_numerator"]) != "0" || string(total["first_pass_denominator"]) != "0" {
			t.Errorf("total numerator/denominator = %s/%s, want 0/0", total["first_pass_numerator"], total["first_pass_denominator"])
		}
		var rawTargets []map[string]json.RawMessage
		if err := json.Unmarshal(object["targets"], &rawTargets); err != nil {
			t.Fatalf("decode targets: %v", err)
		}
		var rates map[string]json.RawMessage
		if err := json.Unmarshal(rawTargets[0]["rates"], &rates); err != nil {
			t.Fatalf("decode rates: %v", err)
		}
		if _, exists := rates["first_pass"]; exists {
			t.Error("target rates JSON contains first_pass with zero denominator")
		}
		if string(rates["first_pass_numerator"]) != "0" || string(rates["first_pass_denominator"]) != "0" {
			t.Errorf("rates numerator/denominator = %s/%s, want 0/0", rates["first_pass_numerator"], rates["first_pass_denominator"])
		}
	})

	t.Run("weighted ratio and mixed denominator", func(t *testing.T) {
		train := &reportFakeTrain{
			configFn: func(context.Context) (trainConfig, *problem.Error, error) {
				return trainConfig{Targets: []trainConfigTarget{
					{Name: "c", Source: "configured"},
					{Name: "a", Source: "configured"},
					{Name: "b", Source: "configured"},
				}}, nil, nil
			},
			reportFn: func(_ context.Context, target string, _ *time.Time, _ int) (trainReport, *problem.Error, error) {
				rates := map[string]trainRates{
					"a": {FirstPass: 0.75, FirstPassNumerator: 3, FirstPassDenominator: 4},
					"b": {FirstPass: 2.0 / 3.0, FirstPassNumerator: 2, FirstPassDenominator: 3},
					"c": {FirstPassNumerator: 0, FirstPassDenominator: 0},
				}[target]
				return trainReport{
					Target:      target,
					From:        now.Add(-window),
					To:          now,
					Rates:       rates,
					Performance: json.RawMessage(`{}`),
					HasMore:     json.RawMessage(`{}`),
				}, nil, nil
			},
		}
		logger, _ := newReportTestLogger()
		svc := newReportTestService(train, now, window, logger)
		recorder := serveReportHTTP(t, svc, nil, "")
		view := decodeReportView(t, recorder)
		if view.Total.FirstPassNumerator != 5 || view.Total.FirstPassDenominator != 7 {
			t.Errorf("total num/den = %d/%d, want 5/7", view.Total.FirstPassNumerator, view.Total.FirstPassDenominator)
		}
		if view.Total.FirstPass == nil || math.Abs(*view.Total.FirstPass-5.0/7.0) > 1e-12 {
			t.Errorf("total.first_pass = %v, want 5/7", view.Total.FirstPass)
		}
		if view.Targets[0].Target != "a" || view.Targets[0].Rates.FirstPass == nil || *view.Targets[0].Rates.FirstPass != 0.75 {
			t.Errorf("target a rates = %+v", view.Targets[0])
		}
		if view.Targets[1].Target != "b" || view.Targets[1].Rates.FirstPass == nil || math.Abs(*view.Targets[1].Rates.FirstPass-2.0/3.0) > 1e-12 {
			t.Errorf("target b rates = %+v", view.Targets[1])
		}
		if view.Targets[2].Target != "c" || view.Targets[2].Rates.FirstPass != nil {
			t.Errorf("target c rates = %+v, want first_pass nil", view.Targets[2])
		}
	})

	t.Run("zero numerator with positive denominator includes zero", func(t *testing.T) {
		train := &reportFakeTrain{
			configFn: func(context.Context) (trainConfig, *problem.Error, error) {
				return trainConfig{Targets: []trainConfigTarget{{Name: "main", Source: "configured"}}}, nil, nil
			},
			reportFn: func(_ context.Context, target string, _ *time.Time, _ int) (trainReport, *problem.Error, error) {
				return trainReport{
					Target:      target,
					From:        now.Add(-window),
					To:          now,
					Rates:       trainRates{FirstPass: 0, FirstPassNumerator: 0, FirstPassDenominator: 5},
					Performance: json.RawMessage(`{}`),
					HasMore:     json.RawMessage(`{}`),
				}, nil, nil
			},
		}
		logger, _ := newReportTestLogger()
		svc := newReportTestService(train, now, window, logger)
		recorder := serveReportHTTP(t, svc, nil, "")
		view := decodeReportView(t, recorder)
		if view.Total.FirstPass == nil || *view.Total.FirstPass != 0 {
			t.Errorf("total.first_pass = %v, want pointer to 0", view.Total.FirstPass)
		}
		if view.Targets[0].Rates.FirstPass == nil || *view.Targets[0].Rates.FirstPass != 0 {
			t.Errorf("target rates.first_pass = %v, want pointer to 0", view.Targets[0].Rates.FirstPass)
		}
	})
}

// TestReportBreakageTotals checks open breakage counts and closed breakage durations clamp negative values.
func TestReportBreakageTotals(t *testing.T) {
	now := time.Date(2026, 12, 14, 12, 0, 0, 0, time.UTC)
	window := 24 * time.Hour
	base := time.Date(2026, 12, 14, 10, 0, 0, 0, time.UTC)
	cases := []struct {
		name        string
		breakages   []trainBreakage
		wantOpen    int
		wantSeconds int64
	}{
		{
			name: "closed and open",
			breakages: []trainBreakage{
				{Since: base, Failing: json.RawMessage(`[]`), ClosedAt: reportTestTimePtr(base.Add(2*time.Minute + 30*time.Second))},
				{Since: base.Add(10 * time.Minute), Failing: json.RawMessage(`[]`)},
			},
			wantOpen:    1,
			wantSeconds: 150,
		},
		{
			name: "negative duration clamps to zero",
			breakages: []trainBreakage{
				{Since: base, Failing: json.RawMessage(`[]`), ClosedAt: reportTestTimePtr(base.Add(-time.Minute))},
			},
			wantOpen:    0,
			wantSeconds: 0,
		},
		{
			name: "zero duration",
			breakages: []trainBreakage{
				{Since: base, Failing: json.RawMessage(`[]`), ClosedAt: reportTestTimePtr(base)},
			},
			wantOpen:    0,
			wantSeconds: 0,
		},
		{
			name: "multiple closed",
			breakages: []trainBreakage{
				{Since: base, Failing: json.RawMessage(`[]`), ClosedAt: reportTestTimePtr(base.Add(time.Minute))},
				{Since: base, Failing: json.RawMessage(`[]`), ClosedAt: reportTestTimePtr(base.Add(90 * time.Second))},
				{Since: base, Failing: json.RawMessage(`[]`), ClosedAt: reportTestTimePtr(base.Add(-time.Second))},
			},
			wantOpen:    0,
			wantSeconds: 150,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			breakages := tc.breakages
			train := &reportFakeTrain{
				reportFn: func(_ context.Context, target string, _ *time.Time, _ int) (trainReport, *problem.Error, error) {
					return trainReport{
						Target:      target,
						From:        now.Add(-window),
						To:          now,
						Breakages:   breakages,
						Performance: json.RawMessage(`{}`),
						HasMore:     json.RawMessage(`{}`),
					}, nil, nil
				},
			}
			logger, _ := newReportTestLogger()
			svc := newReportTestService(train, now, window, logger)
			recorder := serveReportHTTP(t, svc, url.Values{"target": []string{"main"}}, "")
			view := decodeReportView(t, recorder)
			if view.Total.OpenBreakages != tc.wantOpen {
				t.Errorf("open_breakages = %d, want %d", view.Total.OpenBreakages, tc.wantOpen)
			}
			if view.Total.BreakageSeconds != tc.wantSeconds {
				t.Errorf("breakage_seconds = %d, want %d", view.Total.BreakageSeconds, tc.wantSeconds)
			}
			if len(view.Targets) != 1 || len(view.Targets[0].Breakages) != len(tc.breakages) {
				t.Fatalf("breakages = %+v, want %d entries", view.Targets, len(tc.breakages))
			}
			for index, input := range tc.breakages {
				got := view.Targets[0].Breakages[index]
				if input.ClosedAt == nil {
					if got.ClosedAt != nil {
						t.Errorf("breakages[%d].closed_at = %v, want nil", index, got.ClosedAt)
					}
					continue
				}
				if got.ClosedAt == nil || !got.ClosedAt.Equal(*input.ClosedAt) {
					t.Errorf("breakages[%d].closed_at = %v, want %v", index, got.ClosedAt, *input.ClosedAt)
				}
			}
		})
	}
}

func reportTestTimePtr(value time.Time) *time.Time {
	return &value
}

// TestReportPerformanceAndHasMorePreserved checks performance and has_more pass through raw and are not aggregated.
func TestReportPerformanceAndHasMorePreserved(t *testing.T) {
	now := time.Date(2026, 12, 14, 12, 0, 0, 0, time.UTC)
	window := 24 * time.Hour
	performance := `{"histograms":[{"name":"merge_train_check_run_duration_seconds","labels":{"result":"passed"},"bounds":[5,15],"counts":[0,1,1],"sum_seconds":12,"count":1,"p50_seconds":10,"p90_seconds":12,"p99_seconds":12}],"jobs":[{"name":"unit","runs":1,"passed":1,"failed":0,"median_seconds":12,"p90_seconds":12}]}`
	hasMore := `{"landed":false,"voided":true,"breakages":true}`
	train := &reportFakeTrain{
		reportFn: func(_ context.Context, target string, _ *time.Time, _ int) (trainReport, *problem.Error, error) {
			return trainReport{
				Target:      target,
				From:        now.Add(-window),
				To:          now,
				Performance: json.RawMessage(performance),
				HasMore:     json.RawMessage(hasMore),
			}, nil, nil
		},
	}
	logger, _ := newReportTestLogger()
	svc := newReportTestService(train, now, window, logger)

	query := url.Values{"target": []string{"main"}}
	recorder := serveReportHTTP(t, svc, query, "")
	requireReportSuccessHeaders(t, recorder)
	view := decodeReportView(t, recorder)
	if len(view.Targets) != 1 {
		t.Fatalf("len(targets) = %d, want 1", len(view.Targets))
	}
	if string(view.Targets[0].Performance) != performance {
		t.Errorf("performance = %s, want %s", view.Targets[0].Performance, performance)
	}
	if string(view.Targets[0].HasMore) != hasMore {
		t.Errorf("has_more = %s, want %s", view.Targets[0].HasMore, hasMore)
	}

	object := decodeReportObject(t, recorder.Body.Bytes())
	if _, exists := object["from"]; !exists {
		t.Error("report missing from")
	}
	if _, exists := object["to"]; !exists {
		t.Error("report missing to")
	}
	var rawTargets []map[string]json.RawMessage
	if err := json.Unmarshal(object["targets"], &rawTargets); err != nil {
		t.Fatalf("decode targets: %v", err)
	}
	if string(rawTargets[0]["performance"]) != performance {
		t.Errorf("raw performance = %s, want %s", rawTargets[0]["performance"], performance)
	}
	if string(rawTargets[0]["has_more"]) != hasMore {
		t.Errorf("raw has_more = %s, want %s", rawTargets[0]["has_more"], hasMore)
	}
	for _, key := range []string{"from", "to"} {
		if _, exists := rawTargets[0][key]; exists {
			t.Errorf("target report carries %q; want omitted", key)
		}
	}
	var total map[string]json.RawMessage
	if err := json.Unmarshal(object["total"], &total); err != nil {
		t.Fatalf("decode total: %v", err)
	}
	for _, key := range []string{"performance", "has_more"} {
		if _, exists := total[key]; exists {
			t.Errorf("total carries %q; want not aggregated", key)
		}
	}
}

// TestReportEmptyCollections checks empty report collections serialize as arrays and objects with first_pass omitted.
func TestReportEmptyCollections(t *testing.T) {
	now := time.Date(2026, 12, 14, 12, 0, 0, 0, time.UTC)
	window := 24 * time.Hour
	train := &reportFakeTrain{
		configFn: func(context.Context) (trainConfig, *problem.Error, error) {
			return trainConfig{Targets: []trainConfigTarget{{Name: "main", Source: "configured"}}}, nil, nil
		},
		reportFn: func(_ context.Context, target string, _ *time.Time, _ int) (trainReport, *problem.Error, error) {
			return trainReport{
				Target:      target,
				From:        now.Add(-window),
				To:          now,
				Performance: json.RawMessage(`null`),
				HasMore:     json.RawMessage(`{"landed":false,"voided":false,"breakages":false}`),
			}, nil, nil
		},
	}
	logger, _ := newReportTestLogger()
	svc := newReportTestService(train, now, window, logger)
	recorder := serveReportHTTP(t, svc, nil, "")
	requireReportSuccessHeaders(t, recorder)
	view := decodeReportView(t, recorder)
	if len(view.Targets) != 1 {
		t.Fatalf("len(targets) = %d, want 1", len(view.Targets))
	}
	target := view.Targets[0]
	if target.Landed == nil || len(target.Landed) != 0 {
		t.Errorf("landed = %#v, want empty non-nil slice", target.Landed)
	}
	if target.Voided == nil || len(target.Voided) != 0 {
		t.Errorf("voided = %#v, want empty non-nil slice", target.Voided)
	}
	if target.Breakages == nil || len(target.Breakages) != 0 {
		t.Errorf("breakages = %#v, want empty non-nil slice", target.Breakages)
	}
	if view.Errors == nil || len(view.Errors) != 0 {
		t.Errorf("errors = %#v, want empty non-nil slice", view.Errors)
	}
	if view.Total.VoidedByReason == nil || len(view.Total.VoidedByReason) != 0 {
		t.Errorf("voided_by_reason = %#v, want empty non-nil map", view.Total.VoidedByReason)
	}
	if view.Targets[0].Rates.FirstPass != nil {
		t.Errorf("target first_pass = %v, want nil", *view.Targets[0].Rates.FirstPass)
	}

	object := decodeReportObject(t, recorder.Body.Bytes())
	if string(object["errors"]) != "[]" {
		t.Errorf("errors JSON = %s, want []", object["errors"])
	}
	var rawTargets []map[string]json.RawMessage
	if err := json.Unmarshal(object["targets"], &rawTargets); err != nil {
		t.Fatalf("decode targets: %v", err)
	}
	for _, key := range []string{"landed", "voided", "breakages"} {
		if string(rawTargets[0][key]) != "[]" {
			t.Errorf("%s JSON = %s, want []", key, rawTargets[0][key])
		}
	}
	if string(rawTargets[0]["performance"]) != "null" {
		t.Errorf("performance JSON = %s, want null", rawTargets[0]["performance"])
	}
	var rates map[string]json.RawMessage
	if err := json.Unmarshal(rawTargets[0]["rates"], &rates); err != nil {
		t.Fatalf("decode rates: %v", err)
	}
	if _, exists := rates["first_pass"]; exists {
		t.Error("rates JSON contains first_pass with zero denominator")
	}
	var total map[string]json.RawMessage
	if err := json.Unmarshal(object["total"], &total); err != nil {
		t.Fatalf("decode total: %v", err)
	}
	if string(total["voided_by_reason"]) != "{}" {
		t.Errorf("voided_by_reason JSON = %s, want {}", total["voided_by_reason"])
	}
}

// TestReportAcceptNegotiation checks report Accept version negotiation returns 406 for unsupported versions.
func TestReportAcceptNegotiation(t *testing.T) {
	now := time.Date(2026, 12, 14, 12, 0, 0, 0, time.UTC)
	window := 24 * time.Hour
	cases := []struct {
		name   string
		accept string
		wantOK bool
	}{
		{name: "empty", accept: "", wantOK: true},
		{name: "unrelated media type", accept: "application/json", wantOK: true},
		{name: "missing version", accept: "application/vnd.merge-train.observe+json", wantOK: true},
		{name: "version one", accept: "application/vnd.merge-train.observe+json; version=1", wantOK: true},
		{name: "version two", accept: "application/vnd.merge-train.observe+json; version=2", wantOK: false},
		{name: "non numeric version", accept: "application/vnd.merge-train.observe+json; version=abc", wantOK: false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			train := &reportFakeTrain{
				reportFn: func(_ context.Context, target string, _ *time.Time, _ int) (trainReport, *problem.Error, error) {
					return trainReport{Target: target, From: now.Add(-window), To: now}, nil, nil
				},
			}
			logger, _ := newReportTestLogger()
			svc := newReportTestService(train, now, window, logger)
			reply, err := svc.handleReport(context.Background(), ReportRequest{Target: "main", Accept: tc.accept}, &speedhttp.Meta{})
			if tc.wantOK {
				if err != nil || reply == nil {
					t.Fatalf("handleReport() = %v, %v; want success", reply, err)
				}
				if calls := train.snapshotReportCalls(); len(calls) != 1 {
					t.Errorf("train.report calls = %d, want 1", len(calls))
				}
				return
			}
			if reply != nil {
				t.Errorf("reply = %v, want nil", reply)
			}
			perr := requireReportProblem(t, err)
			if perr.Status != http.StatusNotAcceptable {
				t.Errorf("status = %d, want 406", perr.Status)
			}
			if perr.Type != problem.ProblemTypePrefix+"invalid-request" {
				t.Errorf("type = %q, want invalid-request", perr.Type)
			}
			supported, ok := perr.Ext["supported_schemas"].([]string)
			if !ok || len(supported) != 1 || supported[0] != observeSchema {
				t.Errorf("ext.supported_schemas = %v, want [%s]", perr.Ext["supported_schemas"], observeSchema)
			}
			if calls := train.snapshotReportCalls(); len(calls) != 0 {
				t.Errorf("train.report calls = %d, want 0", len(calls))
			}
			if got := train.configCount(); got != 0 {
				t.Errorf("train.config calls = %d, want 0", got)
			}
		})
	}

	t.Run("HTTP version two returns 406", func(t *testing.T) {
		train := &reportFakeTrain{}
		logger, _ := newReportTestLogger()
		svc := newReportTestService(train, now, window, logger)
		recorder := serveReportHTTP(t, svc, url.Values{"target": []string{"main"}}, "application/vnd.merge-train.observe+json; version=2")
		if recorder.Code != http.StatusNotAcceptable {
			t.Fatalf("status = %d, want 406; body = %s", recorder.Code, recorder.Body.String())
		}
		if calls := train.snapshotReportCalls(); len(calls) != 0 {
			t.Errorf("train.report calls = %d, want 0", len(calls))
		}
	})

	t.Run("HTTP version one succeeds", func(t *testing.T) {
		train := &reportFakeTrain{
			reportFn: func(_ context.Context, target string, _ *time.Time, _ int) (trainReport, *problem.Error, error) {
				return trainReport{Target: target, From: now.Add(-window), To: now}, nil, nil
			},
		}
		logger, _ := newReportTestLogger()
		svc := newReportTestService(train, now, window, logger)
		recorder := serveReportHTTP(t, svc, url.Values{"target": []string{"main"}}, "application/vnd.merge-train.observe+json; version=1")
		requireReportSuccessHeaders(t, recorder)
		_ = decodeReportView(t, recorder)
	})
}

// TestReportTargetWithSlashPreservesQueryTarget checks a report target branch
// containing a slash reaches train.report unchanged through the query parameter.
func TestReportTargetWithSlashPreservesQueryTarget(t *testing.T) {
	now := time.Date(2026, 12, 14, 12, 0, 0, 0, time.UTC)
	train := &reportFakeTrain{
		reportFn: func(_ context.Context, target string, _ *time.Time, _ int) (trainReport, *problem.Error, error) {
			if target != "integ/release-1" {
				t.Errorf("train.report target = %q, want integ/release-1", target)
			}
			return trainReport{Target: target, From: now.Add(-time.Hour), To: now, Performance: json.RawMessage(`{}`), HasMore: json.RawMessage(`{}`)}, nil, nil
		},
	}
	logger, _ := newReportTestLogger()
	svc := newReportTestService(train, now, time.Hour, logger)
	query := url.Values{}
	query.Set("target", "integ/release-1")
	recorder := serveReportHTTP(t, svc, query, "")
	requireReportSuccessHeaders(t, recorder)
	view := decodeReportView(t, recorder)
	if len(view.Targets) != 1 || view.Targets[0].Target != "integ/release-1" {
		t.Errorf("targets = %+v, want integ/release-1", view.Targets)
	}
	calls := train.snapshotReportCalls()
	if len(calls) != 1 || calls[0].target != "integ/release-1" {
		t.Errorf("train.report calls = %+v, want one for integ/release-1", calls)
	}
}
