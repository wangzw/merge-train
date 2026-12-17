package l2

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/merge-train/internal/testkit"
	"github.com/wangzw/merge-train/internal/testkit/mcp"
)

const (
	obsTokenValue = "testkit-github-token"
	obsPageBudget = 512 * 1024
	obsNearMax    = 215 * 1024
	obsEventMax   = 256 * 1024
)

var obsHTTPClient = &http.Client{Transport: &http.Transport{Proxy: nil}}

var (
	obsStatusKeys  = []string{"target", "target_head", "next_base", "segments", "resources", "broken", "paused", "observed_at", "cursor"}
	obsSegmentKeys = []string{"segment_id", "kind", "branch", "base", "head", "state", "check_pr", "tag", "requested_by", "accepted_at", "blocked_by", "blocked_detail", "failure"}
	obsFailureKeys = []string{"checks", "diff_files", "diff_file_count", "attempts"}
	obsEventsKeys  = []string{"events", "next_cursor", "has_more"}
	obsReportKeys  = []string{"target", "from", "to", "landed", "voided", "checks", "rates", "breakages", "retries", "urgent_inserts", "performance", "has_more"}
	obsLandedKeys  = []string{"segment_id", "tag", "base", "head", "landed_at", "duration_seconds"}
	obsVoidedKeys  = []string{"segment_id", "tag", "reason", "reason_detail", "voided_at"}
	obsConfigKeys  = []string{"default_target", "allowed_targets", "max_targets", "targets", "train_capacity", "poll_interval", "failure_timeout", "max_concurrent_jobs", "self_hosted_labels", "history_retention", "event_retention", "cleanup_interval"}
)

type obsStatusDoc struct {
	Target     string                    `json:"target"`
	TargetHead string                    `json:"target_head"`
	NextBase   string                    `json:"next_base"`
	Segments   []obsSegmentDoc           `json:"segments"`
	Resources  map[string]obsResourceDoc `json:"resources"`
	Broken     *obsBreakageDoc           `json:"broken"`
	Paused     json.RawMessage           `json:"paused"`
	ObservedAt time.Time                 `json:"observed_at"`
	Cursor     int64                     `json:"cursor"`
}

type obsSegmentDoc struct {
	SegmentID     int64          `json:"segment_id"`
	Kind          string         `json:"kind"`
	Branch        string         `json:"branch"`
	Base          string         `json:"base"`
	Head          string         `json:"head"`
	State         string         `json:"state"`
	CheckPR       *int           `json:"check_pr"`
	Tag           string         `json:"tag"`
	RequestedBy   string         `json:"requested_by"`
	AcceptedAt    time.Time      `json:"accepted_at"`
	BlockedBy     string         `json:"blocked_by"`
	BlockedDetail *string        `json:"blocked_detail"`
	Failure       *obsFailureDoc `json:"failure"`
}

type obsResourceDoc struct {
	Online            *int `json:"online"`
	Busy              *int `json:"busy"`
	MaxConcurrentJobs *int `json:"max_concurrent_jobs"`
	InProgress        *int `json:"in_progress"`
	Pending           int  `json:"pending"`
	Available         *int `json:"available"`
}

type obsBreakageDoc struct {
	Since      time.Time            `json:"since"`
	Failing    []obsFailureCheckDoc `json:"failing"`
	LastPassed string               `json:"last_passed"`
}

type obsFailureDoc struct {
	Checks        []obsFailureCheckDoc `json:"checks"`
	DiffFiles     []string             `json:"diff_files"`
	DiffFileCount int                  `json:"diff_file_count"`
	Attempts      int                  `json:"attempts"`
}

type obsFailureCheckDoc struct {
	Check      string   `json:"check"`
	AppID      int64    `json:"app_id"`
	Source     string   `json:"source"`
	RunID      *int64   `json:"run_id"`
	Job        *string  `json:"job"`
	Tests      []string `json:"tests"`
	Conclusion *string  `json:"conclusion"`
	State      *string  `json:"state"`
	LogURL     *string  `json:"log_url"`
	TargetURL  *string  `json:"target_url"`
}

type obsEventsWire struct {
	Events     []json.RawMessage `json:"events"`
	NextCursor int64             `json:"next_cursor"`
	HasMore    bool              `json:"has_more"`
}

type obsEventPage struct {
	Events     []testkit.Event
	Raw        []json.RawMessage
	NextCursor int64
	HasMore    bool
}

type obsSubmitDoc struct {
	SegmentID      int64   `json:"segment_id"`
	State          string  `json:"state"`
	Position       int     `json:"position"`
	VoidedSegments []int64 `json:"voided_segments"`
	Cursor         int64   `json:"cursor"`
}

type obsPauseDoc struct {
	State  string    `json:"state"`
	Since  time.Time `json:"since"`
	Reason string    `json:"reason"`
}

type obsCancelDoc struct {
	VoidedSegments []int64 `json:"voided_segments"`
	NextBase       string  `json:"next_base"`
	Cursor         int64   `json:"cursor"`
}

type obsAcceptDoc struct {
	State  string `json:"state"`
	Cursor int64  `json:"cursor"`
}

type obsSyncDoc struct {
	Cursor     int64     `json:"cursor"`
	ObservedAt time.Time `json:"observed_at"`
}

type obsConfigTarget struct {
	Name   string `json:"name"`
	Source string `json:"source"`
}

type obsConfigDoc struct {
	DefaultTarget     string            `json:"default_target"`
	AllowedTargets    []string          `json:"allowed_targets"`
	MaxTargets        int               `json:"max_targets"`
	Targets           []obsConfigTarget `json:"targets"`
	TrainCapacity     int               `json:"train_capacity"`
	PollInterval      string            `json:"poll_interval"`
	FailureTimeout    string            `json:"failure_timeout"`
	MaxConcurrentJobs *int              `json:"max_concurrent_jobs"`
	SelfHostedLabels  []string          `json:"self_hosted_labels"`
	HistoryRetention  string            `json:"history_retention"`
	EventRetention    string            `json:"event_retention"`
	CleanupInterval   string            `json:"cleanup_interval"`
}

type obsReportDoc struct {
	Target        string              `json:"target"`
	From          time.Time           `json:"from"`
	To            time.Time           `json:"to"`
	Landed        []obsReportLanded   `json:"landed"`
	Voided        []obsReportVoided   `json:"voided"`
	Checks        obsReportChecks     `json:"checks"`
	Rates         obsReportRates      `json:"rates"`
	Breakages     []obsReportBreakage `json:"breakages"`
	Retries       int                 `json:"retries"`
	UrgentInserts int                 `json:"urgent_inserts"`
	Performance   json.RawMessage     `json:"performance"`
	HasMore       obsReportHasMore    `json:"has_more"`
}

type obsReportLanded struct {
	SegmentID       int64     `json:"segment_id"`
	Tag             string    `json:"tag"`
	Base            string    `json:"base"`
	Head            string    `json:"head"`
	LandedAt        time.Time `json:"landed_at"`
	DurationSeconds int64     `json:"duration_seconds"`
}

type obsReportVoided struct {
	SegmentID    int64     `json:"segment_id"`
	Tag          string    `json:"tag"`
	Reason       string    `json:"reason"`
	ReasonDetail string    `json:"reason_detail"`
	VoidedAt     time.Time `json:"voided_at"`
}

type obsReportChecks struct {
	Runs             int   `json:"runs"`
	Passed           int   `json:"passed"`
	Failed           int   `json:"failed"`
	MedianRunSeconds int64 `json:"median_run_seconds"`
}

type obsReportRates struct {
	FirstPass               *float64 `json:"first_pass"`
	FirstPassNumerator      int64    `json:"first_pass_numerator"`
	FirstPassDenominator    int64    `json:"first_pass_denominator"`
	MedianTimeToLandSeconds int64    `json:"median_time_to_land_seconds"`
}

type obsReportBreakage struct {
	Since    time.Time            `json:"since"`
	Failing  []obsFailureCheckDoc `json:"failing"`
	ClosedAt *time.Time           `json:"closed_at"`
}

type obsReportHasMore struct {
	Landed    bool `json:"landed"`
	Voided    bool `json:"voided"`
	Breakages bool `json:"breakages"`
}

type obsHTTPResult struct {
	status int
	header http.Header
	body   []byte
	err    error
}

func obsRequireNoToken(t *testing.T, body []byte, label string) {
	t.Helper()
	tokens := []string{obsTokenValue}
	if fromEnv := os.Getenv("MERGE_TRAIN_GITHUB_TOKEN"); fromEnv != "" && fromEnv != obsTokenValue {
		tokens = append(tokens, fromEnv)
	}
	for _, token := range tokens {
		if bytes.Contains(body, []byte(token)) {
			t.Fatalf("%s contains the GitHub token", label)
		}
	}
}

func obsHeadersContainToken(headers http.Header) bool {
	tokens := []string{obsTokenValue}
	if fromEnv := os.Getenv("MERGE_TRAIN_GITHUB_TOKEN"); fromEnv != "" && fromEnv != obsTokenValue {
		tokens = append(tokens, fromEnv)
	}
	for _, values := range headers {
		for _, value := range values {
			for _, token := range tokens {
				if strings.Contains(value, token) {
					return true
				}
			}
		}
	}
	return false
}

func obsDoBaseCtx(baseURL string, ctx context.Context, method, path, body string) (int, http.Header, []byte, error) {
	var reader io.Reader
	if body != "" {
		reader = strings.NewReader(body)
	}
	request, err := http.NewRequestWithContext(ctx, method, baseURL+path, reader)
	if err != nil {
		return 0, nil, nil, err
	}
	if body != "" {
		request.Header.Set("Content-Type", "application/json")
	}
	response, err := obsHTTPClient.Do(request)
	if err != nil {
		return 0, nil, nil, err
	}
	defer func() { _ = response.Body.Close() }()
	data, err := io.ReadAll(response.Body)
	if err != nil {
		return 0, nil, nil, err
	}
	return response.StatusCode, response.Header.Clone(), data, nil
}

func obsDoCtx(t *testing.T, h *testkit.Harness, ctx context.Context, method, path, body string) (int, http.Header, []byte) {
	t.Helper()
	status, header, data, err := obsDoBaseCtx(h.BaseURL(), ctx, method, path, body)
	if err != nil {
		t.Fatalf("%s %s: %v", method, path, err)
	}
	obsRequireNoToken(t, data, fmt.Sprintf("%s %s response", method, path))
	if obsHeadersContainToken(header) {
		t.Fatalf("%s %s response headers contain the GitHub token", method, path)
	}
	return status, header, data
}

func obsDo(t *testing.T, h *testkit.Harness, method, path, body string) (int, http.Header, []byte) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), testkit.HangTimeout)
	defer cancel()
	return obsDoCtx(t, h, ctx, method, path, body)
}

func obsAsyncDo(h *testkit.Harness, method, path, body string, timeout time.Duration) <-chan obsHTTPResult {
	baseURL := h.BaseURL()
	result := make(chan obsHTTPResult, 1)
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), timeout)
		defer cancel()
		status, header, data, err := obsDoBaseCtx(baseURL, ctx, method, path, body)
		result <- obsHTTPResult{status: status, header: header, body: data, err: err}
	}()
	return result
}

func obsMarshalBody(t *testing.T, payload any) string {
	t.Helper()
	if payload == nil {
		return ""
	}
	raw, err := json.Marshal(payload)
	if err != nil {
		t.Fatalf("encoding request body: %v", err)
	}
	return string(raw)
}

func obsDecode[T any](t *testing.T, data []byte, label string) T {
	t.Helper()
	var out T
	if err := json.Unmarshal(data, &out); err != nil {
		t.Fatalf("decoding %s %s: %v", label, data, err)
	}
	return out
}

func obsRawObject(t *testing.T, data []byte, label string) map[string]json.RawMessage {
	t.Helper()
	var raw map[string]json.RawMessage
	if err := json.Unmarshal(data, &raw); err != nil {
		t.Fatalf("decoding %s object %s: %v", label, data, err)
	}
	if raw == nil {
		t.Fatalf("decoding %s object: got null", label)
	}
	return raw
}

func obsRequireExactKeys(t *testing.T, raw map[string]json.RawMessage, want []string, label string) {
	t.Helper()
	wantSet := make(map[string]bool, len(want))
	for _, key := range want {
		wantSet[key] = true
		if _, ok := raw[key]; !ok {
			t.Errorf("%s is missing field %q", label, key)
		}
	}
	for key := range raw {
		if !wantSet[key] {
			t.Errorf("%s has unexpected field %q", label, key)
		}
	}
	if t.Failed() {
		t.FailNow()
	}
}

func obsTargetPath(target string) string {
	return strings.ReplaceAll(target, "/", "~")
}

func obsHarnessOptions() []testkit.Option {
	return []testkit.Option{
		testkit.WithTier(testkit.TierL2),
		testkit.WithTimeout(testkit.HangTimeout),
		testkit.WithConfigOverride("train.poll-interval", "24h"),
		testkit.WithConfigOverride("train.cleanup-interval", "24h"),
	}
}

func obsNewHarness(t *testing.T, opts ...testkit.Option) *testkit.Harness {
	t.Helper()
	all := append(obsHarnessOptions(), opts...)
	return testkit.NewHarness(t, all...)
}

func obsStartHarness(t *testing.T, opts ...testkit.Option) *testkit.Harness {
	t.Helper()
	h := obsNewHarness(t, opts...)
	h.Start()
	return h
}

func obsGetStatus(t *testing.T, h *testkit.Harness, target string) (obsStatusDoc, map[string]json.RawMessage, []byte) {
	t.Helper()
	status, _, body := obsDo(t, h, http.MethodGet, "/api/v1/trains/"+obsTargetPath(target)+"/status", "")
	if status != http.StatusOK {
		t.Fatalf("GET train.status(%s) status = %d, body=%s", target, status, body)
	}
	raw := obsRawObject(t, body, "train.status")
	doc := obsDecode[obsStatusDoc](t, body, "train.status")
	return doc, raw, body
}

func obsRequireStatusFrame(t *testing.T, raw map[string]json.RawMessage, doc obsStatusDoc, target string) {
	t.Helper()
	obsRequireExactKeys(t, raw, obsStatusKeys, "train.status")
	if doc.Target != target {
		t.Fatalf("train.status target = %q, want %q", doc.Target, target)
	}
	if doc.TargetHead == "" || doc.NextBase == "" {
		t.Fatalf("train.status target_head=%q next_base=%q, want non-empty", doc.TargetHead, doc.NextBase)
	}
	if strings.TrimSpace(string(raw["segments"])) == "null" {
		t.Fatal("train.status segments = null, want array")
	}
	if string(raw["broken"]) != "null" && doc.Broken == nil {
		t.Fatalf("train.status broken = %s, want null or object", raw["broken"])
	}
	if strings.TrimSpace(string(raw["paused"])) == "null" || strings.TrimSpace(string(raw["paused"])) == "" {
		t.Fatalf("train.status paused = %s, want false or object", raw["paused"])
	}
	if doc.ObservedAt.IsZero() {
		t.Fatal("train.status observed_at is zero")
	}
}

func obsRequireKeys(t *testing.T, raw map[string]json.RawMessage, keys []string, label string) {
	t.Helper()
	for _, key := range keys {
		if _, ok := raw[key]; !ok {
			t.Fatalf("%s is missing field %q", label, key)
		}
	}
}

func obsInitMain(t *testing.T, h *testkit.Harness) string {
	t.Helper()
	status, _, _ := obsGetStatus(t, h, "main")
	if status.TargetHead == "" {
		t.Fatal("train.status returned an empty target_head for main")
	}
	return status.TargetHead
}

func obsStatusSegment(t *testing.T, status obsStatusDoc, id int64) obsSegmentDoc {
	t.Helper()
	for _, segment := range status.Segments {
		if segment.SegmentID == id {
			return segment
		}
	}
	t.Fatalf("segment %d not found in status: %+v", id, status.Segments)
	return obsSegmentDoc{}
}

func obsSegmentRaw(t *testing.T, statusBytes []byte, id int64) map[string]json.RawMessage {
	t.Helper()
	raw := obsRawObject(t, statusBytes, "train.status")
	var segments []json.RawMessage
	if err := json.Unmarshal(raw["segments"], &segments); err != nil {
		t.Fatalf("decoding status segments: %v", err)
	}
	for _, segmentRaw := range segments {
		segment := obsRawObject(t, segmentRaw, "train.status segment")
		var segmentID int64
		if err := json.Unmarshal(segment["segment_id"], &segmentID); err != nil {
			t.Fatalf("decoding segment_id: %v", err)
		}
		if segmentID == id {
			obsRequireExactKeys(t, segment, obsSegmentKeys, "train.status segment")
			return segment
		}
	}
	t.Fatalf("segment %d not found in status raw segments", id)
	return nil
}

func obsRequirePausedFalse(t *testing.T, raw json.RawMessage) {
	t.Helper()
	if strings.TrimSpace(string(raw)) != "false" {
		t.Fatalf("paused = %s, want false", raw)
	}
}

func obsRequirePausedObject(t *testing.T, raw json.RawMessage, reason string) (time.Time, string) {
	t.Helper()
	obj := obsRawObject(t, raw, "paused")
	obsRequireExactKeys(t, obj, []string{"since", "reason"}, "paused")
	var since time.Time
	if err := json.Unmarshal(obj["since"], &since); err != nil {
		t.Fatalf("decoding paused.since: %v", err)
	}
	var gotReason string
	if err := json.Unmarshal(obj["reason"], &gotReason); err != nil {
		t.Fatalf("decoding paused.reason: %v", err)
	}
	if gotReason != reason {
		t.Fatalf("paused.reason = %q, want %q", gotReason, reason)
	}
	return since, gotReason
}

func obsRequireFailureShape(t *testing.T, raw map[string]json.RawMessage) {
	t.Helper()
	obsRequireExactKeys(t, raw, obsFailureKeys, "segment.failure")
	if strings.TrimSpace(string(raw["failure"])) == "null" {
		t.Fatal("segment failure is null, want object for a failed segment")
	}
}

func obsRequireNoFailure(t *testing.T, raw map[string]json.RawMessage) {
	t.Helper()
	if strings.TrimSpace(string(raw["failure"])) != "null" {
		t.Fatalf("segment failure = %s, want null", raw["failure"])
	}
}

func obsGetEvents(t *testing.T, h *testkit.Harness, target string, query url.Values) (obsEventPage, []byte) {
	t.Helper()
	path := "/api/v1/trains/" + obsTargetPath(target) + "/events"
	if len(query) > 0 {
		path += "?" + query.Encode()
	}
	status, _, body := obsDo(t, h, http.MethodGet, path, "")
	if status != http.StatusOK {
		t.Fatalf("GET train.events status = %d, body=%s", status, body)
	}
	return obsParseEvents(t, body), body
}

func obsGetEventsCtx(t *testing.T, h *testkit.Harness, target string, query url.Values, timeout time.Duration) (obsEventPage, []byte) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	path := "/api/v1/trains/" + obsTargetPath(target) + "/events"
	if len(query) > 0 {
		path += "?" + query.Encode()
	}
	status, _, body := obsDoCtx(t, h, ctx, http.MethodGet, path, "")
	if status != http.StatusOK {
		t.Fatalf("GET train.events status = %d, body=%s", status, body)
	}
	return obsParseEvents(t, body), body
}

func obsParseEvents(t *testing.T, body []byte) obsEventPage {
	t.Helper()
	rawObj := obsRawObject(t, body, "train.events")
	obsRequireExactKeys(t, rawObj, obsEventsKeys, "train.events")
	if strings.TrimSpace(string(rawObj["events"])) == "null" {
		t.Fatal("train.events events = null, want array")
	}
	wire := obsDecode[obsEventsWire](t, body, "train.events")
	page := obsEventPage{
		Raw:        wire.Events,
		NextCursor: wire.NextCursor,
		HasMore:    wire.HasMore,
		Events:     make([]testkit.Event, 0, len(wire.Events)),
	}
	for i, rawEvent := range wire.Events {
		var event testkit.Event
		if err := json.Unmarshal(rawEvent, &event); err != nil {
			t.Fatalf("decoding event %d: %v", i, err)
		}
		page.Events = append(page.Events, event)
	}
	return page
}

func obsEventIDs(page obsEventPage) []int64 {
	ids := make([]int64, len(page.Events))
	for i, event := range page.Events {
		ids[i] = event.ID
	}
	return ids
}

func obsSubmitSegment(t *testing.T, h *testkit.Harness, target, branch, head, base, tag, requestedBy, mode, reason string) obsSubmitDoc {
	t.Helper()
	payload := map[string]any{
		"target":       target,
		"branch":       branch,
		"head":         head,
		"base":         base,
		"tag":          tag,
		"requested_by": requestedBy,
	}
	if mode != "" {
		payload["mode"] = mode
	}
	if reason != "" {
		payload["reason"] = reason
	}
	status, _, body := obsDo(t, h, http.MethodPost, "/api/v1/trains/submit", obsMarshalBody(t, payload))
	if status != http.StatusOK {
		t.Fatalf("POST train.submit status = %d, body=%s", status, body)
	}
	return obsDecode[obsSubmitDoc](t, body, "train.submit")
}

func obsPauseTarget(t *testing.T, h *testkit.Harness, target, reason string) obsPauseDoc {
	t.Helper()
	payload := map[string]any{"reason": reason, "requested_by": "operator"}
	status, _, body := obsDo(t, h, http.MethodPost, "/api/v1/trains/"+obsTargetPath(target)+"/pause", obsMarshalBody(t, payload))
	if status != http.StatusOK {
		t.Fatalf("POST train.pause status = %d, body=%s", status, body)
	}
	return obsDecode[obsPauseDoc](t, body, "train.pause")
}

func obsResumeTarget(t *testing.T, h *testkit.Harness, target, reason string) {
	t.Helper()
	payload := map[string]any{"requested_by": "operator"}
	if reason != "" {
		payload["reason"] = reason
	}
	status, _, body := obsDo(t, h, http.MethodPost, "/api/v1/trains/"+obsTargetPath(target)+"/resume", obsMarshalBody(t, payload))
	if status != http.StatusOK {
		t.Fatalf("POST train.resume status = %d, body=%s", status, body)
	}
}

func obsCancelSegment(t *testing.T, h *testkit.Harness, id int64, reason, requestedBy string) obsCancelDoc {
	t.Helper()
	payload := map[string]any{"reason": reason, "requested_by": requestedBy}
	status, _, body := obsDo(t, h, http.MethodPost, "/api/v1/trains/segments/"+strconv.FormatInt(id, 10)+"/cancel", obsMarshalBody(t, payload))
	if status != http.StatusOK {
		t.Fatalf("POST train.cancel status = %d, body=%s", status, body)
	}
	return obsDecode[obsCancelDoc](t, body, "train.cancel")
}

func obsAcceptSegment(t *testing.T, h *testkit.Harness, id int64, reason, requestedBy string) obsAcceptDoc {
	t.Helper()
	payload := map[string]any{"reason": reason, "requested_by": requestedBy}
	status, _, body := obsDo(t, h, http.MethodPost, "/api/v1/trains/segments/"+strconv.FormatInt(id, 10)+"/accept", obsMarshalBody(t, payload))
	if status != http.StatusOK {
		t.Fatalf("POST train.accept status = %d, body=%s", status, body)
	}
	return obsDecode[obsAcceptDoc](t, body, "train.accept")
}

func obsSyncOK(t *testing.T, h *testkit.Harness, target string) obsSyncDoc {
	t.Helper()
	status, _, body := obsDo(t, h, http.MethodPost, "/api/v1/trains/"+obsTargetPath(target)+"/sync", "")
	if status != http.StatusOK {
		t.Fatalf("POST train.sync status = %d, body=%s", status, body)
	}
	return obsDecode[obsSyncDoc](t, body, "train.sync")
}

func obsSyncIdle(t *testing.T, h *testkit.Harness, target string) obsSyncDoc {
	t.Helper()
	doc := obsSyncOK(t, h, target)
	h.WaitIdle()
	return doc
}

func obsSyncProtected(t *testing.T, h *testkit.Harness, target string) {
	t.Helper()
	status, _, body := obsDo(t, h, http.MethodPost, "/api/v1/trains/"+obsTargetPath(target)+"/sync", "")
	if status != http.StatusConflict {
		t.Fatalf("POST train.sync under push restriction status = %d, want 409, body=%s", status, body)
	}
	document := obsRawObject(t, body, "train.sync problem")
	var problemType string
	if err := json.Unmarshal(document["type"], &problemType); err != nil {
		t.Fatalf("decoding problem type: %v", err)
	}
	if problemType != "urn:merge-train:branch-protected" {
		t.Fatalf("train.sync problem type = %q, want urn:merge-train:branch-protected", problemType)
	}
	h.WaitIdle()
}

func obsGetConfig(t *testing.T, h *testkit.Harness) (obsConfigDoc, []byte) {
	t.Helper()
	status, _, body := obsDo(t, h, http.MethodGet, "/api/v1/trains/config", "")
	if status != http.StatusOK {
		t.Fatalf("GET train.config status = %d, body=%s", status, body)
	}
	return obsDecode[obsConfigDoc](t, body, "train.config"), body
}

func obsGetReport(t *testing.T, h *testkit.Harness, target string, query url.Values) (obsReportDoc, []byte) {
	t.Helper()
	path := "/api/v1/trains/" + obsTargetPath(target) + "/report"
	if len(query) > 0 {
		path += "?" + query.Encode()
	}
	status, _, body := obsDo(t, h, http.MethodGet, path, "")
	if status != http.StatusOK {
		t.Fatalf("GET train.report status = %d, body=%s", status, body)
	}
	return obsDecode[obsReportDoc](t, body, "train.report"), body
}

func obsCommitAndPush(t *testing.T, wt *testkit.Worktree, branch string, files map[string]string) string {
	t.Helper()
	head := wt.Commit(branch, files)
	wt.Push(branch)
	return head
}

func obsProtectMain(h *testkit.Harness) {
	h.GitHub().SetProtection("main", testkit.RequiredCheck{Context: "unit", AppID: 1})
}

func obsSeedRunOutcome(t *testing.T, h *testkit.Harness, head string, pr int, checkID, suiteID, runID int64, conclusion string, started, ended time.Time) {
	t.Helper()
	h.GitHub().SetChecks(head, testkit.CheckRun{
		ID:           checkID,
		Name:         "unit",
		AppID:        1,
		Status:       "completed",
		Conclusion:   conclusion,
		CheckSuiteID: suiteID,
		HeadSHA:      head,
		StartedAt:    started,
		CompletedAt:  ended,
		DetailsURL:   fmt.Sprintf("https://example.test/checks/%d", checkID),
	})
	h.GitHub().SetWorkflowRuns(testkit.WorkflowRun{
		ID:           runID,
		Name:         "ci",
		Event:        "pull_request",
		Status:       "completed",
		Conclusion:   conclusion,
		HeadSHA:      head,
		CheckSuiteID: suiteID,
		RunAttempt:   1,
		StartedAt:    started,
		UpdatedAt:    ended,
		URL:          fmt.Sprintf("https://example.test/runs/%d", runID),
		PullRequests: []int{pr},
	})
}

func obsSeedFailedJob(t *testing.T, h *testkit.Harness, runID, jobID int64, logText string) {
	t.Helper()
	h.GitHub().SetJobs(runID, testkit.Job{
		ID:         jobID,
		RunID:      runID,
		Name:       "unit",
		Status:     "completed",
		Conclusion: "failure",
		URL:        fmt.Sprintf("https://example.test/jobs/%d", jobID),
	})
	h.GitHub().SetJobLog(jobID, logText)
}

func obsStartChecking(t *testing.T, h *testkit.Harness, wt *testkit.Worktree, base, branch, tag, requestedBy string, files map[string]string) (int64, string, int) {
	t.Helper()
	if files == nil {
		files = map[string]string{"obs/" + strings.ReplaceAll(strings.TrimPrefix(branch, "train/main/"), "/", "-") + ".txt": branch + "\n"}
	}
	head := obsCommitAndPush(t, wt, branch, files)
	submitted := obsSubmitSegment(t, h, "main", branch, head, base, tag, requestedBy, "", "")
	obsSyncIdle(t, h, "main")
	status, _, _ := obsGetStatus(t, h, "main")
	segment := obsStatusSegment(t, status, submitted.SegmentID)
	if segment.CheckPR == nil {
		t.Fatalf("segment %d has no check_pr after starting checks", submitted.SegmentID)
	}
	return submitted.SegmentID, head, *segment.CheckPR
}

func obsCompleteSegmentPass(t *testing.T, h *testkit.Harness, head string, pr int, checkID, suiteID, runID int64, started, ended time.Time) {
	t.Helper()
	obsSeedRunOutcome(t, h, head, pr, checkID, suiteID, runID, "success", started, ended)
}

func obsRequireStatusCursor(t *testing.T, h *testkit.Harness, target string, want int64) {
	t.Helper()
	status, _, _ := obsGetStatus(t, h, target)
	if status.Cursor != want {
		t.Fatalf("train.status cursor = %d, want %d", status.Cursor, want)
	}
}

type obsDBEvent struct {
	ID   int64
	Type string
}

func obsDBEvents(t *testing.T, h *testkit.Harness, target string) []obsDBEvent {
	t.Helper()
	rows, err := h.ReadOnlyDB().Query("SELECT id, type FROM events WHERE target = ? ORDER BY id ASC", target)
	if err != nil {
		t.Fatalf("querying events table: %v", err)
	}
	defer func() { _ = rows.Close() }()
	var events []obsDBEvent
	for rows.Next() {
		var event obsDBEvent
		if err := rows.Scan(&event.ID, &event.Type); err != nil {
			t.Fatalf("scanning event row: %v", err)
		}
		events = append(events, event)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("iterating event rows: %v", err)
	}
	return events
}

func obsCompareEventIDsAndTypes(t *testing.T, events []testkit.Event, dbEvents []obsDBEvent) {
	t.Helper()
	if len(events) != len(dbEvents) {
		t.Fatalf("events response count = %d, want %d from state database", len(events), len(dbEvents))
	}
	for i := range dbEvents {
		if events[i].ID != dbEvents[i].ID || events[i].Type != dbEvents[i].Type {
			t.Fatalf("event %d = (%d,%q), want (%d,%q) from state database", i, events[i].ID, events[i].Type, dbEvents[i].ID, dbEvents[i].Type)
		}
	}
}

func obsFieldsString(t *testing.T, event testkit.Event, key string) string {
	t.Helper()
	value, ok := event.Fields[key]
	if !ok {
		t.Fatalf("event %s id %d missing field %q: %+v", event.Type, event.ID, key, event.Fields)
	}
	text, ok := value.(string)
	if !ok {
		t.Fatalf("event %s id %d field %q = %#v, want string", event.Type, event.ID, key, value)
	}
	return text
}

func obsFieldsBool(t *testing.T, event testkit.Event, key string) bool {
	t.Helper()
	value, ok := event.Fields[key]
	if !ok {
		t.Fatalf("event %s id %d missing field %q: %+v", event.Type, event.ID, key, event.Fields)
	}
	flag, ok := value.(bool)
	if !ok {
		t.Fatalf("event %s id %d field %q = %#v, want bool", event.Type, event.ID, key, value)
	}
	return flag
}

func obsFieldsNumber(t *testing.T, event testkit.Event, key string) int64 {
	t.Helper()
	value, ok := event.Fields[key]
	if !ok {
		t.Fatalf("event %s id %d missing field %q: %+v", event.Type, event.ID, key, event.Fields)
	}
	number, ok := value.(float64)
	if !ok {
		t.Fatalf("event %s id %d field %q = %#v, want number", event.Type, event.ID, key, value)
	}
	return int64(number)
}

func obsFieldsStrings(t *testing.T, event testkit.Event, key string) []string {
	t.Helper()
	value, ok := event.Fields[key]
	if !ok {
		t.Fatalf("event %s id %d missing field %q: %+v", event.Type, event.ID, key, event.Fields)
	}
	items, ok := value.([]any)
	if !ok {
		t.Fatalf("event %s id %d field %q = %#v, want string array", event.Type, event.ID, key, value)
	}
	out := make([]string, len(items))
	for i, item := range items {
		text, ok := item.(string)
		if !ok {
			t.Fatalf("event %s id %d field %q item %d = %#v, want string", event.Type, event.ID, key, i, item)
		}
		out[i] = text
	}
	return out
}

func obsCompactLen(t *testing.T, raw json.RawMessage) int {
	t.Helper()
	var buffer bytes.Buffer
	if err := json.Compact(&buffer, raw); err != nil {
		t.Fatalf("compacting event JSON: %v", err)
	}
	return buffer.Len()
}

func obsProblemType(t *testing.T, body []byte) string {
	t.Helper()
	raw := obsRawObject(t, body, "problem")
	var problemType string
	if err := json.Unmarshal(raw["type"], &problemType); err != nil {
		t.Fatalf("decoding problem type: %v", err)
	}
	return problemType
}

// TestObservabilityStatusSnapshotFields checks train.status exposes every snapshot and segment field with complete resource shapes.
func TestObservabilityStatusSnapshotFields(t *testing.T) {
	h := obsNewHarness(t,
		testkit.WithConfigOverride("train.self-hosted-labels", []string{"linux"}),
		testkit.WithConfigOverride("train.max-concurrent-jobs", 4),
	)
	h.GitHub().SetRunners(testkit.Runner{
		ID:     1,
		Name:   "linux-1",
		Status: "online",
		Busy:   false,
		Labels: []string{"self-hosted", "linux"},
	})
	h.GitHub().SetInProgressJobs(2)
	h.Start()

	start := h.Clock().Now()
	base := h.Repo().Head("main")
	status, raw, body := obsGetStatus(t, h, "main")
	obsRequireStatusFrame(t, raw, status, "main")
	if status.TargetHead != base || status.NextBase != base {
		t.Fatalf("initial target_head=%q next_base=%q, want %q", status.TargetHead, status.NextBase, base)
	}
	if len(status.Segments) != 0 {
		t.Fatalf("initial segments = %+v, want empty", status.Segments)
	}
	if status.Cursor != 0 {
		t.Fatalf("initial cursor = %d, want 0", status.Cursor)
	}
	if !status.ObservedAt.Equal(start) {
		t.Fatalf("initial observed_at = %v, want %v", status.ObservedAt, start)
	}
	obsRequirePausedFalse(t, status.Paused)
	if status.Broken != nil {
		t.Fatalf("initial broken = %+v, want nil", status.Broken)
	}

	resourcesRaw := obsRawObject(t, raw["resources"], "train.status resources")
	obsRequireExactKeys(t, resourcesRaw, []string{"hosted", "linux"}, "train.status resources")
	hostedRaw := obsRawObject(t, resourcesRaw["hosted"], "hosted resources")
	obsRequireExactKeys(t, hostedRaw, []string{"max_concurrent_jobs", "in_progress", "pending", "available"}, "hosted resources")
	linuxRaw := obsRawObject(t, resourcesRaw["linux"], "linux resources")
	obsRequireExactKeys(t, linuxRaw, []string{"online", "busy", "pending", "available"}, "linux resources")
	hosted := status.Resources["hosted"]
	if hosted.MaxConcurrentJobs == nil || *hosted.MaxConcurrentJobs != 4 ||
		hosted.InProgress == nil || *hosted.InProgress != 2 ||
		hosted.Pending != 0 || hosted.Available == nil || *hosted.Available != 2 {
		t.Fatalf("hosted resources = %+v, want max 4 in_progress 2 pending 0 available 2", hosted)
	}
	linux := status.Resources["linux"]
	if linux.Online == nil || *linux.Online != 1 ||
		linux.Busy == nil || *linux.Busy != 0 ||
		linux.Pending != 0 || linux.Available == nil || *linux.Available != 1 {
		t.Fatalf("linux resources = %+v, want online 1 busy 0 pending 0 available 1", linux)
	}
	if string(raw["broken"]) != "null" {
		t.Fatalf("initial broken JSON = %s, want null", raw["broken"])
	}

	h.Clock().Advance(15 * time.Second)
	t1 := h.Clock().Now()
	wt := h.Repo().Worktree("obs-status")
	head1 := obsCommitAndPush(t, wt, "train/main/status-a", map[string]string{"status/a.txt": "a\n"})
	h.GitHub().Inject(testkit.Fault{
		Endpoint: "POST /repos/example/project/pulls",
		Status:   http.StatusUnauthorized,
		Body:     `{"message":"Bad credentials"}`,
		Times:    2,
	})
	sub1 := obsSubmitSegment(t, h, "main", "train/main/status-a", head1, base, "tag-a", "session-a", "", "")
	if sub1.SegmentID <= 0 || sub1.State != "accepted" || sub1.Position != 1 || len(sub1.VoidedSegments) != 0 {
		t.Fatalf("first submit = %+v, want accepted segment at position 1", sub1)
	}
	h.WaitIdle()

	h.Clock().Advance(20 * time.Second)
	t2 := h.Clock().Now()
	head2 := obsCommitAndPush(t, wt, "train/main/status-b", map[string]string{"status/b.txt": "b\n"})
	sub2 := obsSubmitSegment(t, h, "main", "train/main/status-b", head2, head1, "tag-b", "session-b", "", "")
	if sub2.SegmentID <= sub1.SegmentID || sub2.State != "accepted" || sub2.Position != 2 {
		t.Fatalf("second submit = %+v, want accepted segment after %d", sub2, sub1.SegmentID)
	}
	h.WaitIdle()
	if sub2.Cursor <= sub1.Cursor {
		t.Fatalf("second submit cursor = %d, want greater than %d", sub2.Cursor, sub1.Cursor)
	}

	status, raw, body = obsGetStatus(t, h, "main")
	obsRequireStatusFrame(t, raw, status, "main")
	if status.TargetHead != base {
		t.Fatalf("target_head = %q, want unchanged %q", status.TargetHead, base)
	}
	if status.NextBase != head2 {
		t.Fatalf("next_base = %q, want last segment head %q", status.NextBase, head2)
	}
	if status.Cursor != sub2.Cursor {
		t.Fatalf("status cursor = %d, want submit cursor %d", status.Cursor, sub2.Cursor)
	}
	if len(status.Segments) != 2 || status.Segments[0].SegmentID != sub1.SegmentID || status.Segments[1].SegmentID != sub2.SegmentID {
		t.Fatalf("segments = %+v, want acceptance order [%d, %d]", status.Segments, sub1.SegmentID, sub2.SegmentID)
	}
	if !status.ObservedAt.Equal(start) {
		t.Fatalf("observed_at after submits = %v, want last observed %v", status.ObservedAt, start)
	}
	obsRequirePausedFalse(t, status.Paused)
	if status.Broken != nil || string(raw["broken"]) != "null" {
		t.Fatalf("broken = %+v (%s), want null", status.Broken, raw["broken"])
	}

	for i, want := range []struct {
		id       int64
		head     string
		base     string
		tag      string
		by       string
		accepted time.Time
	}{
		{sub1.SegmentID, head1, base, "tag-a", "session-a", t1},
		{sub2.SegmentID, head2, head1, "tag-b", "session-b", t2},
	} {
		segment := status.Segments[i]
		if segment.Kind != "segment" || segment.Branch != "train/main/status-"+string(rune('a'+i)) ||
			segment.Base != want.base || segment.Head != want.head || segment.State != "accepted" ||
			segment.CheckPR != nil || segment.Tag != want.tag || segment.RequestedBy != want.by ||
			!segment.AcceptedAt.Equal(want.accepted) || segment.BlockedBy != "none" ||
			segment.BlockedDetail != nil || segment.Failure != nil {
			t.Fatalf("segment %d = %+v, want accepted with all fields and blocked_by none", i, segment)
		}
		segmentRaw := obsSegmentRaw(t, body, want.id)
		obsRequireNoFailure(t, segmentRaw)
		if strings.TrimSpace(string(segmentRaw["check_pr"])) != "null" {
			t.Fatalf("segment %d check_pr = %s, want null", want.id, segmentRaw["check_pr"])
		}
		if strings.TrimSpace(string(segmentRaw["blocked_detail"])) != "null" {
			t.Fatalf("segment %d blocked_detail = %s, want null", want.id, segmentRaw["blocked_detail"])
		}
	}
}

// TestObservabilityBlockedByPriority constructs each blocked_by value and checks the documented precedence.
func TestObservabilityBlockedByPriority(t *testing.T) {
	t.Run("none", func(t *testing.T) {
		h := obsStartHarness(t)
		base := obsInitMain(t, h)
		wt := h.Repo().Worktree("obs-block-none")
		head := obsCommitAndPush(t, wt, "train/main/block-none", map[string]string{"block/none.txt": "none\n"})
		h.GitHub().Inject(testkit.Fault{
			Endpoint: "POST /repos/example/project/pulls",
			Status:   http.StatusUnauthorized,
			Body:     `{"message":"Bad credentials"}`,
			Times:    1,
		})
		submitted := obsSubmitSegment(t, h, "main", "train/main/block-none", head, base, "none", "session", "", "")
		h.WaitIdle()
		status, _, body := obsGetStatus(t, h, "main")
		segment := obsStatusSegment(t, status, submitted.SegmentID)
		if segment.State != "accepted" || segment.BlockedBy != "none" || segment.BlockedDetail != nil || segment.Failure != nil {
			t.Fatalf("segment = %+v, want accepted blocked_by none with null detail and failure", segment)
		}
		segmentRaw := obsSegmentRaw(t, body, submitted.SegmentID)
		obsRequireNoFailure(t, segmentRaw)
		if segmentRaw["blocked_detail"] == nil || strings.TrimSpace(string(segmentRaw["blocked_detail"])) != "null" {
			t.Fatalf("blocked_detail = %s, want null", segmentRaw["blocked_detail"])
		}
	})

	t.Run("failure_pending", func(t *testing.T) {
		h := obsStartHarness(t)
		base := obsInitMain(t, h)
		obsProtectMain(h)
		wt := h.Repo().Worktree("obs-block-failure")
		id, head, pr := obsStartChecking(t, h, wt, base, "train/main/block-failure", "failure", "session-failure", map[string]string{"block/fail.txt": "fail\n"})
		now := h.Clock().Now()
		obsSeedRunOutcome(t, h, head, pr, 4101, 4201, 4301, "failure", now.Add(-2*time.Minute), now.Add(-time.Minute))
		obsSeedFailedJob(t, h, 4301, 4401, "--- FAIL: TestBlockedFailure (0.01s)\n")
		obsSyncIdle(t, h, "main")
		testkit.RequireSegmentState(t, h, int(id), "failed")

		status, _, body := obsGetStatus(t, h, "main")
		segment := obsStatusSegment(t, status, id)
		if segment.State != "failed" || segment.BlockedBy != "failure_pending" || segment.BlockedDetail != nil || segment.Failure == nil {
			t.Fatalf("failed segment = %+v, want failure_pending with failure evidence", segment)
		}
		segmentRaw := obsSegmentRaw(t, body, id)
		obsRequireFailureShape(t, obsRawObject(t, segmentRaw["failure"], "segment.failure"))
		failure := segment.Failure
		if failure.DiffFileCount != 1 || len(failure.DiffFiles) != 1 || failure.DiffFiles[0] != "block/fail.txt" || failure.Attempts != 1 {
			t.Fatalf("failure evidence = %+v, want diff block/fail.txt and one attempt", failure)
		}
		if len(failure.Checks) != 1 {
			t.Fatalf("failure checks = %+v, want one", failure.Checks)
		}
		check := failure.Checks[0]
		if check.Check != "unit" || check.AppID != 1 || check.Source != "check_run" ||
			check.RunID == nil || *check.RunID != 4301 ||
			check.Job == nil || *check.Job != "unit" ||
			len(check.Tests) != 1 || check.Tests[0] != "TestBlockedFailure" ||
			check.Conclusion == nil || *check.Conclusion != "failure" ||
			check.State != nil || check.TargetURL != nil ||
			check.LogURL == nil || *check.LogURL != "https://example.test/jobs/4401" {
			t.Fatalf("failure check = %+v, want unit/TestBlockedFailure evidence", check)
		}

		obsPauseTarget(t, h, "main", "maintenance")
		status, raw, _ := obsGetStatus(t, h, "main")
		obsRequirePausedObject(t, status.Paused, "maintenance")
		segment = obsStatusSegment(t, status, id)
		if segment.BlockedBy != "failure_pending" {
			t.Fatalf("failed segment under pause blocked_by = %q, want failure_pending", segment.BlockedBy)
		}
		if status.Broken != nil || string(raw["broken"]) != "null" {
			t.Fatalf("broken = %s, want null", raw["broken"])
		}
	})

	t.Run("breakage", func(t *testing.T) {
		h := obsNewHarness(t, testkit.WithConfigOverride("train.max-concurrent-jobs", 1))
		h.GitHub().SetInProgressJobs(1)
		h.Start()
		base := obsInitMain(t, h)
		obsProtectMain(h)
		wt := h.Repo().Worktree("obs-block-breakage")
		head := obsCommitAndPush(t, wt, "train/main/block-breakage", map[string]string{"block/break.txt": "break\n"})
		submitted := obsSubmitSegment(t, h, "main", "train/main/block-breakage", head, base, "breakage", "session", "", "")
		status, _, _ := obsGetStatus(t, h, "main")
		segment := obsStatusSegment(t, status, submitted.SegmentID)
		if segment.BlockedBy != "resources" {
			t.Fatalf("segment before breakage blocked_by = %q, want resources", segment.BlockedBy)
		}
		now := h.Clock().Now()
		h.GitHub().SetChecks(base, testkit.CheckRun{
			ID:           5101,
			Name:         "unit",
			AppID:        1,
			Status:       "completed",
			Conclusion:   "failure",
			CheckSuiteID: 5201,
			HeadSHA:      base,
			StartedAt:    now.Add(-2 * time.Minute),
			CompletedAt:  now.Add(-time.Minute),
		})
		obsSyncIdle(t, h, "main")

		status, raw, body := obsGetStatus(t, h, "main")
		obsRequireStatusFrame(t, raw, status, "main")
		if status.Broken == nil {
			t.Fatalf("status broken = null, want breakage object; body=%s", body)
		}
		brokenRaw := obsRawObject(t, raw["broken"], "broken")
		obsRequireExactKeys(t, brokenRaw, []string{"since", "failing", "last_passed"}, "broken")
		if !status.Broken.Since.Equal(now) {
			t.Fatalf("broken since = %v, want %v", status.Broken.Since, now)
		}
		if len(status.Broken.Failing) != 1 || status.Broken.Failing[0].Check != "unit" ||
			status.Broken.Failing[0].Conclusion == nil || *status.Broken.Failing[0].Conclusion != "failure" {
			t.Fatalf("broken failing = %+v, want unit failure", status.Broken.Failing)
		}
		segment = obsStatusSegment(t, status, submitted.SegmentID)
		if segment.State != "accepted" || segment.BlockedBy != "breakage" || segment.BlockedDetail == nil {
			t.Fatalf("segment under breakage = %+v, want accepted blocked_by breakage with detail", segment)
		}
		if !strings.Contains(*segment.BlockedDetail, "broken") && !strings.Contains(*segment.BlockedDetail, "unit") {
			t.Fatalf("breakage blocked_detail = %q, want breakage detail", *segment.BlockedDetail)
		}
		if status.TargetHead != base || status.NextBase != head {
			t.Fatalf("status target_head=%q next_base=%q, want %q/%q", status.TargetHead, status.NextBase, base, head)
		}

		obsPauseTarget(t, h, "main", "maintenance")
		status, _, _ = obsGetStatus(t, h, "main")
		obsRequirePausedObject(t, status.Paused, "maintenance")
		segment = obsStatusSegment(t, status, submitted.SegmentID)
		if segment.BlockedBy != "breakage" {
			t.Fatalf("segment under breakage and pause blocked_by = %q, want breakage", segment.BlockedBy)
		}
		if status.Broken == nil {
			t.Fatal("pause cleared breakage state")
		}
	})

	t.Run("paused", func(t *testing.T) {
		h := obsStartHarness(t)
		base := obsInitMain(t, h)
		obsProtectMain(h)
		wt := h.Repo().Worktree("obs-block-paused")
		id, _, _ := obsStartChecking(t, h, wt, base, "train/main/block-paused", "paused", "session-paused", nil)
		status, _, _ := obsGetStatus(t, h, "main")
		segment := obsStatusSegment(t, status, id)
		if segment.State != "checking" || segment.BlockedBy != "waiting_for_check" {
			t.Fatalf("checking segment = %+v, want blocked_by waiting_for_check before pause", segment)
		}

		h.Clock().Advance(5 * time.Second)
		pausedAt := h.Clock().Now()
		pause := obsPauseTarget(t, h, "main", "GitHub incident")
		if pause.State != "paused" || !pause.Since.Equal(pausedAt) || pause.Reason != "GitHub incident" {
			t.Fatalf("pause response = %+v, want paused since %v", pause, pausedAt)
		}
		status, raw, _ := obsGetStatus(t, h, "main")
		since, reason := obsRequirePausedObject(t, status.Paused, "GitHub incident")
		if !since.Equal(pausedAt) || reason != "GitHub incident" {
			t.Fatalf("paused = since %v reason %q, want %v and GitHub incident", since, reason, pausedAt)
		}
		if status.Broken != nil || string(raw["broken"]) != "null" {
			t.Fatalf("broken = %s, want null", raw["broken"])
		}
		segment = obsStatusSegment(t, status, id)
		if segment.State != "checking" || segment.BlockedBy != "paused" || segment.BlockedDetail == nil {
			t.Fatalf("checking segment under pause = %+v, want paused with detail", segment)
		}
		if !strings.Contains(*segment.BlockedDetail, "paused since") || !strings.Contains(*segment.BlockedDetail, "GitHub incident") {
			t.Fatalf("paused blocked_detail = %q, want pause time and reason", *segment.BlockedDetail)
		}
	})

	t.Run("resources", func(t *testing.T) {
		h := obsNewHarness(t, testkit.WithConfigOverride("train.max-concurrent-jobs", 1))
		h.GitHub().SetInProgressJobs(1)
		h.Start()
		base := obsInitMain(t, h)
		status, _, _ := obsGetStatus(t, h, "main")
		hosted := status.Resources["hosted"]
		if hosted.MaxConcurrentJobs == nil || *hosted.MaxConcurrentJobs != 1 ||
			hosted.InProgress == nil || *hosted.InProgress != 1 ||
			hosted.Pending != 0 || hosted.Available == nil || *hosted.Available != 0 {
			t.Fatalf("hosted resources = %+v, want max 1 in_progress 1 available 0", hosted)
		}

		wt := h.Repo().Worktree("obs-block-resources")
		head := obsCommitAndPush(t, wt, "train/main/block-resources", map[string]string{"block/res.txt": "res\n"})
		submitted := obsSubmitSegment(t, h, "main", "train/main/block-resources", head, base, "resources", "session", "", "")
		status, _, _ = obsGetStatus(t, h, "main")
		segment := obsStatusSegment(t, status, submitted.SegmentID)
		if segment.State != "accepted" || segment.BlockedBy != "resources" || segment.BlockedDetail == nil {
			t.Fatalf("segment without capacity = %+v, want accepted blocked_by resources", segment)
		}
		if *segment.BlockedDetail != "pool=hosted demand=1 available=0" {
			t.Fatalf("resource blocked_detail = %q, want pool=hosted demand=1 available=0", *segment.BlockedDetail)
		}

		obsPauseTarget(t, h, "main", "maintenance")
		status, _, _ = obsGetStatus(t, h, "main")
		obsRequirePausedObject(t, status.Paused, "maintenance")
		segment = obsStatusSegment(t, status, submitted.SegmentID)
		if segment.BlockedBy != "paused" {
			t.Fatalf("resource-blocked segment under pause blocked_by = %q, want paused", segment.BlockedBy)
		}
	})

	t.Run("predecessor_not_landed", func(t *testing.T) {
		h := obsStartHarness(t)
		base := obsInitMain(t, h)
		obsProtectMain(h)
		wt := h.Repo().Worktree("obs-block-predecessor")
		id1, head1, _ := obsStartChecking(t, h, wt, base, "train/main/block-pred-1", "pred1", "session-pred", map[string]string{"block/pred1.txt": "1\n"})
		head2 := obsCommitAndPush(t, wt, "train/main/block-pred-2", map[string]string{"block/pred2.txt": "2\n"})
		sub2 := obsSubmitSegment(t, h, "main", "train/main/block-pred-2", head2, head1, "pred2", "session-pred", "", "")
		obsSyncIdle(t, h, "main")
		status, _, _ := obsGetStatus(t, h, "main")
		segment2 := obsStatusSegment(t, status, sub2.SegmentID)
		if segment2.CheckPR == nil {
			t.Fatalf("second segment has no check_pr after starting checks: %+v", segment2)
		}
		now := h.Clock().Now()
		obsCompleteSegmentPass(t, h, head2, *segment2.CheckPR, 6102, 6202, 6302, now.Add(-time.Minute), now)
		obsSyncIdle(t, h, "main")

		status, _, _ = obsGetStatus(t, h, "main")
		first := obsStatusSegment(t, status, id1)
		if first.State != "checking" || first.BlockedBy != "waiting_for_check" || first.BlockedDetail == nil {
			t.Fatalf("predecessor segment = %+v, want checking waiting_for_check", first)
		}
		second := obsStatusSegment(t, status, sub2.SegmentID)
		if second.State != "passed" || second.BlockedBy != "predecessor_not_landed" || second.BlockedDetail == nil || second.Failure != nil {
			t.Fatalf("later passed segment = %+v, want predecessor_not_landed with detail", second)
		}
		if *second.BlockedDetail != strconv.FormatInt(id1, 10) {
			t.Fatalf("predecessor blocked_detail = %q, want predecessor id %d", *second.BlockedDetail, id1)
		}
	})

	t.Run("waiting_for_check", func(t *testing.T) {
		h := obsStartHarness(t)
		base := obsInitMain(t, h)
		obsProtectMain(h)
		wt := h.Repo().Worktree("obs-block-waiting")
		id, _, _ := obsStartChecking(t, h, wt, base, "train/main/block-waiting", "waiting", "session-waiting", nil)
		status, _, _ := obsGetStatus(t, h, "main")
		segment := obsStatusSegment(t, status, id)
		if segment.State != "checking" || segment.BlockedBy != "waiting_for_check" || segment.BlockedDetail == nil || segment.Failure != nil {
			t.Fatalf("checking segment = %+v, want waiting_for_check with detail", segment)
		}
		if !strings.Contains(*segment.BlockedDetail, "required checks pending") {
			t.Fatalf("waiting blocked_detail = %q, want required checks pending detail", *segment.BlockedDetail)
		}
	})

	t.Run("branch_protected", func(t *testing.T) {
		h := obsStartHarness(t)
		base := obsInitMain(t, h)
		obsProtectMain(h)
		wt := h.Repo().Worktree("obs-block-protected")
		head1 := obsCommitAndPush(t, wt, "train/main/block-prot-1", map[string]string{"block/prot1.txt": "1\n"})
		sub1 := obsSubmitSegment(t, h, "main", "train/main/block-prot-1", head1, base, "prot1", "session-prot", "", "")
		obsSyncIdle(t, h, "main")
		status, _, _ := obsGetStatus(t, h, "main")
		segment1 := obsStatusSegment(t, status, sub1.SegmentID)
		if segment1.CheckPR == nil {
			t.Fatalf("first segment has no check_pr: %+v", segment1)
		}
		now := h.Clock().Now()
		obsCompleteSegmentPass(t, h, head1, *segment1.CheckPR, 7101, 7201, 7301, now.Add(-time.Minute), now)
		h.GitHub().SetPushRestriction("main", "policy")
		obsSyncProtected(t, h, "main")

		status, _, _ = obsGetStatus(t, h, "main")
		segment1 = obsStatusSegment(t, status, sub1.SegmentID)
		if segment1.State != "passed" || segment1.BlockedBy != "branch_protected" || segment1.BlockedDetail == nil {
			t.Fatalf("protected segment = %+v, want passed blocked_by branch_protected", segment1)
		}
		if !strings.Contains(strings.ToLower(*segment1.BlockedDetail), "protect") {
			t.Fatalf("branch_protected blocked_detail = %q, want protection detail", *segment1.BlockedDetail)
		}
		if status.TargetHead != base || status.NextBase != head1 {
			t.Fatalf("protected status target_head=%q next_base=%q, want %q/%q", status.TargetHead, status.NextBase, base, head1)
		}

		head2 := obsCommitAndPush(t, wt, "train/main/block-prot-2", map[string]string{"block/prot2.txt": "2\n"})
		sub2 := obsSubmitSegment(t, h, "main", "train/main/block-prot-2", head2, head1, "prot2", "session-prot", "", "")
		obsSyncProtected(t, h, "main")
		status, _, _ = obsGetStatus(t, h, "main")
		segment2 := obsStatusSegment(t, status, sub2.SegmentID)
		if segment2.CheckPR == nil {
			t.Fatalf("second segment has no check_pr after schedule: %+v", segment2)
		}
		now = h.Clock().Now()
		obsCompleteSegmentPass(t, h, head2, *segment2.CheckPR, 7102, 7202, 7302, now.Add(-time.Minute), now)
		obsSyncProtected(t, h, "main")

		status, _, _ = obsGetStatus(t, h, "main")
		segment1 = obsStatusSegment(t, status, sub1.SegmentID)
		segment2 = obsStatusSegment(t, status, sub2.SegmentID)
		if segment1.BlockedBy != "branch_protected" {
			t.Fatalf("first segment blocked_by = %q, want branch_protected", segment1.BlockedBy)
		}
		if segment2.State != "passed" || segment2.BlockedBy != "predecessor_not_landed" ||
			segment2.BlockedDetail == nil || *segment2.BlockedDetail != strconv.FormatInt(sub1.SegmentID, 10) {
			t.Fatalf("second passed segment = %+v, want predecessor_not_landed detail %d", segment2, sub1.SegmentID)
		}

		obsPauseTarget(t, h, "main", "maintenance")
		status, _, _ = obsGetStatus(t, h, "main")
		obsRequirePausedObject(t, status.Paused, "maintenance")
		segment1 = obsStatusSegment(t, status, sub1.SegmentID)
		segment2 = obsStatusSegment(t, status, sub2.SegmentID)
		if segment1.BlockedBy != "branch_protected" {
			t.Fatalf("protected segment under pause blocked_by = %q, want branch_protected", segment1.BlockedBy)
		}
		if segment2.BlockedBy != "paused" || segment2.BlockedDetail == nil || !strings.Contains(*segment2.BlockedDetail, "maintenance") {
			t.Fatalf("passed segment under pause = %+v, want paused with reason", segment2)
		}
	})
}

// TestObservabilityEventsIncrementalPaginationAndBounds checks event increments, cursor chains, limit, until and cursor bounds.
func TestObservabilityEventsIncrementalPaginationAndBounds(t *testing.T) {
	h := obsStartHarness(t)
	base := obsInitMain(t, h)

	h.Clock().Advance(time.Second)
	pause1 := obsPauseTarget(t, h, "main", "first")
	if pause1.Reason != "first" {
		t.Fatalf("first pause reason = %q, want first", pause1.Reason)
	}
	h.Clock().Advance(time.Second)
	obsResumeTarget(t, h, "main", "r1")

	h.Clock().Advance(time.Second)
	wt := h.Repo().Worktree("obs-events")
	head := obsCommitAndPush(t, wt, "train/main/events", map[string]string{"events.txt": "events\n"})
	submitted := obsSubmitSegment(t, h, "main", "train/main/events", head, base, "events-tag", "session-events", "", "")
	h.Clock().Advance(time.Second)
	obsPauseTarget(t, h, "main", "second")
	h.Clock().Advance(time.Second)
	obsResumeTarget(t, h, "main", "r2")

	full, fullBody := obsGetEvents(t, h, "main", url.Values{"since": {"0"}, "limit": {"1000"}})
	wantTypes := []string{"target_paused", "target_resumed", "segment_accepted", "target_paused", "target_resumed"}
	if len(full.Events) != len(wantTypes) {
		t.Fatalf("full events = %d, want %d: %s", len(full.Events), len(wantTypes), fullBody)
	}
	for i, event := range full.Events {
		if event.ID != int64(i+1) {
			t.Fatalf("event %d id = %d, want %d", i, event.ID, i+1)
		}
		if event.Type != wantTypes[i] {
			t.Fatalf("event %d type = %q, want %q", i, event.Type, wantTypes[i])
		}
		if event.Target != "main" || event.SchemaVersion != 1 || event.At.IsZero() {
			t.Fatalf("event %d envelope = %+v, want target main schema 1 and timestamp", i, event)
		}
	}
	if full.NextCursor != 5 || full.HasMore {
		t.Fatalf("full page next_cursor=%d has_more=%v, want 5 false", full.NextCursor, full.HasMore)
	}
	testkit.RequireEvent(t, full.Events, "target_paused", func(event testkit.Event) bool {
		return event.Fields["reason"] == "first" && event.Fields["requested_by"] == "operator"
	})
	testkit.RequireEvent(t, full.Events, "segment_accepted", func(event testkit.Event) bool {
		return event.SegmentID != nil && *event.SegmentID == submitted.SegmentID &&
			event.Fields["kind"] == "segment" &&
			event.Fields["branch"] == "train/main/events" &&
			event.Fields["base"] == base &&
			event.Fields["head"] == head &&
			event.Fields["tag"] == "events-tag" &&
			event.Fields["requested_by"] == "session-events"
	})
	testkit.RequireEvent(t, full.Events, "target_resumed", func(event testkit.Event) bool {
		return event.Fields["reason"] == "r2"
	})

	obsRequireStatusCursor(t, h, "main", full.NextCursor)
	dbEvents := obsDBEvents(t, h, "main")
	obsCompareEventIDsAndTypes(t, full.Events, dbEvents)

	collected := make([]testkit.Event, 0, len(full.Events))
	since := int64(0)
	for {
		page, body := obsGetEvents(t, h, "main", url.Values{
			"since": {strconv.FormatInt(since, 10)},
			"limit": {"1"},
		})
		if len(page.Events) != 1 {
			t.Fatalf("limit 1 page from %d returned %d events: %s", since, len(page.Events), body)
		}
		event := page.Events[0]
		if event.ID <= since {
			t.Fatalf("limit 1 page from %d returned non-advancing id %d", since, event.ID)
		}
		if event.ID != since+1 {
			t.Fatalf("limit 1 page cursor skipped: from %d got %d", since, event.ID)
		}
		if page.NextCursor != event.ID {
			t.Fatalf("limit 1 next_cursor = %d, want %d", page.NextCursor, event.ID)
		}
		collected = append(collected, event)
		since = page.NextCursor
		if !page.HasMore {
			break
		}
		if len(collected) > len(full.Events) {
			t.Fatal("limit 1 pagination did not terminate")
		}
	}
	if len(collected) != len(full.Events) {
		t.Fatalf("limit 1 pagination collected %d events, want %d", len(collected), len(full.Events))
	}
	for i := range collected {
		if collected[i].ID != full.Events[i].ID || collected[i].Type != full.Events[i].Type {
			t.Fatalf("limit 1 event %d = (%d,%q), want (%d,%q)", i, collected[i].ID, collected[i].Type, full.Events[i].ID, full.Events[i].Type)
		}
	}
	if collected[len(collected)-1].ID != 5 {
		t.Fatalf("limit 1 final cursor = %d, want 5", collected[len(collected)-1].ID)
	}

	page2, _ := obsGetEvents(t, h, "main", url.Values{"since": {"0"}, "limit": {"2"}})
	if got := obsEventIDs(page2); len(got) != 2 || got[0] != 1 || got[1] != 2 || page2.NextCursor != 2 || !page2.HasMore {
		t.Fatalf("limit 2 first page ids=%v next=%d has_more=%v, want [1 2] 2 true", got, page2.NextCursor, page2.HasMore)
	}
	page3, _ := obsGetEvents(t, h, "main", url.Values{"since": {"2"}, "limit": {"2"}})
	if got := obsEventIDs(page3); len(got) != 2 || got[0] != 3 || got[1] != 4 || page3.NextCursor != 4 || !page3.HasMore {
		t.Fatalf("limit 2 second page ids=%v next=%d has_more=%v, want [3 4] 4 true", got, page3.NextCursor, page3.HasMore)
	}
	page4, _ := obsGetEvents(t, h, "main", url.Values{"since": {"4"}, "limit": {"2"}})
	if got := obsEventIDs(page4); len(got) != 1 || got[0] != 5 || page4.NextCursor != 5 || page4.HasMore {
		t.Fatalf("limit 2 final page ids=%v next=%d has_more=%v, want [5] 5 false", got, page4.NextCursor, page4.HasMore)
	}

	empty, _ := obsGetEvents(t, h, "main", url.Values{"since": {"5"}})
	if len(empty.Events) != 0 || empty.NextCursor != 5 || empty.HasMore {
		t.Fatalf("empty page = %+v, want empty next_cursor 5 has_more false", empty)
	}
	omitted, _ := obsGetEvents(t, h, "main", nil)
	if len(omitted.Events) != 0 || omitted.NextCursor != 5 || omitted.HasMore {
		t.Fatalf("omitted since page = %+v, want empty at latest 5", omitted)
	}

	frozen := h.Clock().Now()
	untilPage, _ := obsGetEventsCtx(t, h, "main", url.Values{"since": {"0"}, "until": {"1"}, "wait": {"30"}, "limit": {"10"}}, 2*time.Second)
	if got := obsEventIDs(untilPage); len(got) != 1 || got[0] != 1 || untilPage.NextCursor != 1 || untilPage.HasMore {
		t.Fatalf("until=1 page ids=%v next=%d has_more=%v, want [1] 1 false", got, untilPage.NextCursor, untilPage.HasMore)
	}
	untilThree, _ := obsGetEventsCtx(t, h, "main", url.Values{"since": {"0"}, "until": {"3"}, "wait": {"30"}, "limit": {"10"}}, 2*time.Second)
	if got := obsEventIDs(untilThree); len(got) != 3 || got[0] != 1 || got[1] != 2 || got[2] != 3 || untilThree.NextCursor != 3 || untilThree.HasMore {
		t.Fatalf("until=3 page ids=%v next=%d has_more=%v, want [1 2 3] 3 false", got, untilThree.NextCursor, untilThree.HasMore)
	}
	untilAtCursor, _ := obsGetEventsCtx(t, h, "main", url.Values{"since": {"3"}, "until": {"3"}, "wait": {"30"}}, 2*time.Second)
	if len(untilAtCursor.Events) != 0 || untilAtCursor.NextCursor != 3 || untilAtCursor.HasMore {
		t.Fatalf("until=since=3 page = %+v, want empty next_cursor 3", untilAtCursor)
	}
	untilAll, _ := obsGetEventsCtx(t, h, "main", url.Values{"since": {"0"}, "until": {"999"}, "wait": {"30"}}, 2*time.Second)
	if len(untilAll.Events) != 5 || untilAll.NextCursor != 5 || untilAll.HasMore {
		t.Fatalf("until beyond latest page = %+v, want all 5 immediately", untilAll)
	}
	if !h.Clock().Now().Equal(frozen) {
		t.Fatalf("until reads advanced the clock to %v, want %v", h.Clock().Now(), frozen)
	}

	for _, limit := range []string{"0", "1001"} {
		status, _, body := obsDo(t, h, http.MethodGet, "/api/v1/trains/main/events?since=0&limit="+limit, "")
		if status != http.StatusBadRequest {
			t.Fatalf("GET train.events limit=%s status = %d, want 400, body=%s", limit, status, body)
		}
		if problemType := obsProblemType(t, body); problemType != "urn:merge-train:invalid-request" {
			t.Fatalf("limit=%s problem type = %q, want invalid-request", limit, problemType)
		}
	}
}

// TestObservabilityEventsLongPoll checks a no-event long poll waits for the virtual clock and returns an empty page on timeout.
func TestObservabilityEventsLongPoll(t *testing.T) {
	h := obsStartHarness(t)
	base := obsInitMain(t, h)
	_ = base
	h.Clock().Advance(time.Second)
	obsPauseTarget(t, h, "main", "first")
	h.Clock().Advance(time.Second)
	obsResumeTarget(t, h, "main", "r1")
	obsRequireStatusCursor(t, h, "main", 2)

	immediate, _ := obsGetEventsCtx(t, h, "main", url.Values{"since": {"2"}, "wait": {"0"}}, 2*time.Second)
	if len(immediate.Events) != 0 || immediate.NextCursor != 2 || immediate.HasMore {
		t.Fatalf("wait=0 empty page = %+v, want empty next_cursor 2", immediate)
	}

	result, _ := perfStartRequest(t, h, http.MethodGet, "/api/v1/trains/main/events?since=2&wait=30", "")
	for i := 0; i < 3; i++ {
		if status, _, body := obsDo(t, h, http.MethodGet, "/ready", ""); status != http.StatusOK {
			t.Fatalf("GET /ready during long poll status = %d, body=%s", status, body)
		}
	}
	perfWaitForLongPollWait(t, result)
	perfAssertNotReturned(t, result, "before advancing the virtual clock")

	before := h.Clock().Now()
	h.Clock().Advance(30 * time.Second)
	got := perfAwaitResult(t, result)
	if got.err != nil {
		t.Fatalf("long poll request error: %v", got.err)
	}
	obsRequireNoToken(t, got.resp.body, "long poll response")
	if got.resp.status != http.StatusOK {
		t.Fatalf("long poll status = %d, body=%s", got.resp.status, got.resp.body)
	}
	page := obsParseEvents(t, got.resp.body)
	if len(page.Events) != 0 || page.NextCursor != 2 || page.HasMore {
		t.Fatalf("long poll timeout page = %+v, want empty next_cursor 2 has_more false", page)
	}
	if advanced := h.Clock().Now().Sub(before); advanced != 30*time.Second {
		t.Fatalf("long poll completed after advancing %s, want exactly 30s", advanced)
	}
}

// TestObservabilityEventsPageBudget checks the 512 KiB page budget, near-256 KiB single event return and cursor continuation.
func TestObservabilityEventsPageBudget(t *testing.T) {
	h := obsNewHarness(t, testkit.WithTimeout(testkit.HangTimeout))
	h.Start()
	base := obsInitMain(t, h)
	obsProtectMain(h)
	wt := h.Repo().Worktree("obs-budget")

	files := make(map[string]string, 100)
	for i := 0; i < 100; i++ {
		files[fmt.Sprintf("big/f%03d.txt", i)] = fmt.Sprintf("file %d\n", i)
	}
	var logBuilder strings.Builder
	for i := 0; i < 50; i++ {
		fmt.Fprintf(&logBuilder, "FAIL: Test%02d-%s\n", i, strings.Repeat("x", 4500))
	}
	largeLog := logBuilder.String()

	id1, head1, pr1 := obsStartChecking(t, h, wt, base, "train/main/budget-1", "big1", "session-big", files)
	now := h.Clock().Now()
	obsSeedRunOutcome(t, h, head1, pr1, 8101, 8201, 8301, "failure", now.Add(-3*time.Minute), now.Add(-2*time.Minute))
	obsSeedFailedJob(t, h, 8301, 8401, largeLog)
	obsSyncIdle(t, h, "main")
	testkit.RequireSegmentState(t, h, int(id1), "failed")

	head2 := obsCommitAndPush(t, wt, "train/main/budget-2", map[string]string{"small.txt": "2\n"})
	sub2 := obsSubmitSegment(t, h, "main", "train/main/budget-2", head2, head1, "big2", "session-big", "", "")
	obsSyncIdle(t, h, "main")
	status, _, _ := obsGetStatus(t, h, "main")
	segment2 := obsStatusSegment(t, status, sub2.SegmentID)
	if segment2.CheckPR == nil {
		t.Fatalf("second segment has no check_pr: %+v", segment2)
	}
	now = h.Clock().Now()
	obsSeedRunOutcome(t, h, head2, *segment2.CheckPR, 8102, 8202, 8302, "failure", now.Add(-3*time.Minute), now.Add(-2*time.Minute))
	obsSeedFailedJob(t, h, 8302, 8402, largeLog)
	obsSyncIdle(t, h, "main")
	testkit.RequireSegmentState(t, h, int(sub2.SegmentID), "failed")

	type obsPageMeta struct {
		page      obsEventPage
		eventIDs  []int64
		usedBytes int
	}
	var pages []obsPageMeta
	var allEvents []testkit.Event
	var allRaw []json.RawMessage
	var allIDs []int64
	since := int64(0)
	for {
		page, body := obsGetEvents(t, h, "main", url.Values{
			"since": {strconv.FormatInt(since, 10)},
			"limit": {"1000"},
		})
		if len(page.Events) == 0 {
			t.Fatalf("page from %d is empty while more events are expected: %s", since, body)
		}
		used := 0
		for i, raw := range page.Raw {
			length := obsCompactLen(t, raw)
			if i > 0 {
				used++
			}
			used += length
		}
		if used > obsPageBudget {
			t.Fatalf("page from %d uses %d event bytes, want at most %d", since, used, obsPageBudget)
		}
		pageIDs := obsEventIDs(page)
		for i, id := range pageIDs {
			if i > 0 && id <= pageIDs[i-1] {
				t.Fatalf("page from %d ids are not strictly ascending: %v", since, pageIDs)
			}
			if id <= since {
				t.Fatalf("page from %d returned cursor %d without advancing", since, id)
			}
		}
		if page.NextCursor != pageIDs[len(pageIDs)-1] {
			t.Fatalf("page next_cursor = %d, want last event id %d", page.NextCursor, pageIDs[len(pageIDs)-1])
		}
		pages = append(pages, obsPageMeta{
			page:      page,
			eventIDs:  pageIDs,
			usedBytes: used,
		})
		allEvents = append(allEvents, page.Events...)
		allRaw = append(allRaw, page.Raw...)
		allIDs = append(allIDs, pageIDs...)
		since = page.NextCursor
		if !page.HasMore {
			break
		}
		if len(pages) > 20 {
			t.Fatal("budget pagination did not terminate")
		}
	}
	if len(pages) < 2 {
		t.Fatalf("budget pagination returned %d page(s), want at least 2 pages for a 512 KiB budget", len(pages))
	}
	dbEvents := obsDBEvents(t, h, "main")
	obsCompareEventIDsAndTypes(t, allEvents, dbEvents)

	sizes := make(map[int64]int, len(allIDs))
	bigCount := 0
	for i, raw := range allRaw {
		length := obsCompactLen(t, raw)
		sizes[allIDs[i]] = length
		if length > obsEventMax {
			t.Fatalf("event %d size = %d bytes, want at most %d", allIDs[i], length, obsEventMax)
		}
		if length >= obsNearMax {
			bigCount++
		}
	}
	if bigCount < 2 {
		t.Fatalf("large events = %d, want at least 2 events near 256 KiB", bigCount)
	}

	for pageIndex, meta := range pages {
		if !meta.page.HasMore || len(meta.eventIDs) == 1000 {
			continue
		}
		lastID := meta.eventIDs[len(meta.eventIDs)-1]
		nextIndex := -1
		for i, id := range allIDs {
			if id == lastID {
				nextIndex = i + 1
				break
			}
		}
		if nextIndex < 0 || nextIndex >= len(allIDs) {
			t.Fatalf("page %d last id %d has no following event in the full sequence", pageIndex, lastID)
		}
		nextSize := sizes[allIDs[nextIndex]]
		if meta.usedBytes+1+nextSize <= obsPageBudget {
			t.Fatalf("page %d used %d bytes with has_more=true, yet adding next event %d (%d bytes) stays within %d",
				pageIndex, meta.usedBytes, allIDs[nextIndex], nextSize, obsPageBudget)
		}
	}
	if pages[0].page.HasMore != true || len(pages[0].eventIDs) >= 1000 {
		t.Fatalf("first budget page = %d events has_more=%v, want limit not reached and has_more true", len(pages[0].eventIDs), pages[0].page.HasMore)
	}

	largestID := allIDs[0]
	for _, id := range allIDs {
		if sizes[id] >= sizes[largestID] {
			largestID = id
		}
	}
	if sizes[largestID] < obsNearMax {
		t.Fatalf("largest event id %d size = %d, want at least %d bytes", largestID, sizes[largestID], obsNearMax)
	}
	singlePage, _ := obsGetEvents(t, h, "main", url.Values{
		"since": {strconv.FormatInt(largestID-1, 10)},
		"limit": {"1"},
	})
	if len(singlePage.Events) != 1 || singlePage.Events[0].ID != largestID {
		t.Fatalf("limit=1 page at large event = ids %v, want [%d]", obsEventIDs(singlePage), largestID)
	}
	if singlePage.NextCursor != largestID {
		t.Fatalf("large event page next_cursor = %d, want %d", singlePage.NextCursor, largestID)
	}
	if got := obsCompactLen(t, singlePage.Raw[0]); got != sizes[largestID] {
		t.Fatalf("large event compact size = %d, want %d", got, sizes[largestID])
	}
	uncapped, _ := obsGetEvents(t, h, "main", url.Values{
		"since": {strconv.FormatInt(largestID-1, 10)},
		"limit": {"1000"},
	})
	if len(uncapped.Events) == 0 || uncapped.Events[0].ID != largestID {
		t.Fatalf("uncapped page at large event = ids %v, want first id %d", obsEventIDs(uncapped), largestID)
	}
}

// TestObservabilityEventsWithoutPush checks all retained events can be paginated through train.events without establishing a watch stream.
func TestObservabilityEventsWithoutPush(t *testing.T) {
	h := obsStartHarness(t,
		testkit.WithConfigOverride("train.poll-interval", "1000h"),
		testkit.WithConfigOverride("train.cleanup-interval", "1000h"),
	)
	base := obsInitMain(t, h)
	h.Clock().Advance(time.Second)
	obsPauseTarget(t, h, "main", "first")
	h.Clock().Advance(time.Second)
	obsResumeTarget(t, h, "main", "r1")
	wt := h.Repo().Worktree("obs-nopush")
	head := obsCommitAndPush(t, wt, "train/main/nopush", map[string]string{"nopush.txt": "nopush\n"})
	submitted := obsSubmitSegment(t, h, "main", "train/main/nopush", head, base, "nopush", "session-nopush", "", "")
	h.Clock().Advance(time.Second)
	obsCancelSegment(t, h, submitted.SegmentID, "audit", "session-nopush")

	h.Clock().Advance(30 * 24 * time.Hour)
	obsRequireStatusCursor(t, h, "main", 4)

	var collected []testkit.Event
	since := int64(0)
	for {
		page, body := obsGetEvents(t, h, "main", url.Values{
			"since": {strconv.FormatInt(since, 10)},
			"limit": {"2"},
		})
		collected = append(collected, page.Events...)
		since = page.NextCursor
		if !page.HasMore {
			break
		}
		if len(collected) > 20 {
			t.Fatalf("train.events pagination did not terminate: %s", body)
		}
	}
	dbEvents := obsDBEvents(t, h, "main")
	if len(dbEvents) != 4 {
		t.Fatalf("retained events in database = %d, want 4", len(dbEvents))
	}
	obsCompareEventIDsAndTypes(t, collected, dbEvents)
	if since != 4 {
		t.Fatalf("final retention cursor = %d, want 4", since)
	}
	wantTypes := []string{"target_paused", "target_resumed", "segment_accepted", "segment_voided"}
	for i, event := range collected {
		if event.Type != wantTypes[i] {
			t.Fatalf("retained event %d type = %q, want %q", i, event.Type, wantTypes[i])
		}
	}
	testkit.RequireEvent(t, collected, "segment_voided", func(event testkit.Event) bool {
		return event.SegmentID != nil && *event.SegmentID == submitted.SegmentID &&
			event.Fields["reason"] == "cancelled" &&
			event.Fields["reason_detail"] == "audit" &&
			event.Fields["by"] == "session-nopush"
	})
}

// TestObservabilityReportHistory checks train.report history, checks, breakage, first-pass rates and limit truncation.
func TestObservabilityReportHistory(t *testing.T) {
	h := obsStartHarness(t)
	var t8 time.Time
	status, _, _ := obsGetStatus(t, h, "main")
	base := status.TargetHead
	obsProtectMain(h)
	wt := h.Repo().Worktree("obs-report")

	h.Clock().Advance(10 * time.Second)
	t1 := h.Clock().Now()
	head1 := obsCommitAndPush(t, wt, "train/main/report-1", map[string]string{"report/one.txt": "1\n"})
	sub1 := obsSubmitSegment(t, h, "main", "train/main/report-1", head1, base, "report", "session-report", "", "")
	obsSyncIdle(t, h, "main")
	status, _, _ = obsGetStatus(t, h, "main")
	segment1 := obsStatusSegment(t, status, sub1.SegmentID)
	if segment1.CheckPR == nil {
		t.Fatalf("first report segment has no check_pr: %+v", segment1)
	}
	obsCompleteSegmentPass(t, h, head1, *segment1.CheckPR, 8101, 8201, 8301, t1.Add(5*time.Second), t1.Add(65*time.Second))
	h.Clock().Advance(80 * time.Second)
	t2 := h.Clock().Now()
	obsSyncIdle(t, h, "main")
	testkit.RequireSegmentState(t, h, int(sub1.SegmentID), "landed")

	h.Clock().Advance(5 * time.Second)
	t3 := h.Clock().Now()
	head2 := obsCommitAndPush(t, wt, "train/main/report-2", map[string]string{"report/two.txt": "2\n"})
	sub2 := obsSubmitSegment(t, h, "main", "train/main/report-2", head2, head1, "report", "session-report", "", "")
	obsSyncIdle(t, h, "main")
	status, _, _ = obsGetStatus(t, h, "main")
	segment2 := obsStatusSegment(t, status, sub2.SegmentID)
	if segment2.CheckPR == nil {
		t.Fatalf("second report segment has no check_pr: %+v", segment2)
	}
	obsSeedRunOutcome(t, h, head2, *segment2.CheckPR, 8102, 8202, 8302, "failure", t3.Add(5*time.Second), t3.Add(125*time.Second))
	obsSeedFailedJob(t, h, 8302, 8402, "--- FAIL: TestReportFailure (0.01s)\n")
	h.Clock().Advance(135 * time.Second)
	obsSyncIdle(t, h, "main")
	testkit.RequireSegmentState(t, h, int(sub2.SegmentID), "failed")
	accepted := obsAcceptSegment(t, h, sub2.SegmentID, "known flaky", "lead")
	if accepted.State != "passed" {
		t.Fatalf("accept state = %q, want passed", accepted.State)
	}

	healNow := h.Clock().Now()
	h.GitHub().SetChecks(head2, testkit.CheckRun{
		ID:           8103,
		Name:         "unit",
		AppID:        1,
		Status:       "completed",
		Conclusion:   "success",
		CheckSuiteID: 8203,
		HeadSHA:      head2,
		StartedAt:    healNow,
		CompletedAt:  healNow,
	})
	h.Clock().Advance(10 * time.Second)
	t5 := h.Clock().Now()
	obsSyncIdle(t, h, "main")
	testkit.RequireSegmentState(t, h, int(sub2.SegmentID), "landed")

	h.Clock().Advance(10 * time.Second)
	head3 := obsCommitAndPush(t, wt, "train/main/report-3", map[string]string{"report/three.txt": "3\n"})
	sub3 := obsSubmitSegment(t, h, "main", "train/main/report-3", head3, head2, "report", "session-report", "", "")
	h.Clock().Advance(5 * time.Second)
	t7 := h.Clock().Now()
	cancelled := obsCancelSegment(t, h, sub3.SegmentID, "not needed", "operator")
	if len(cancelled.VoidedSegments) != 1 || cancelled.VoidedSegments[0] != sub3.SegmentID || cancelled.NextBase != head2 {
		t.Fatalf("cancel response = %+v, want voided [%d] next_base %s", cancelled, sub3.SegmentID, head2)
	}
	testkit.RequireSegmentState(t, h, int(sub3.SegmentID), "voided")

	h.GitHub().SetChecks(head2, testkit.CheckRun{
		ID:           8104,
		Name:         "unit",
		AppID:        1,
		Status:       "completed",
		Conclusion:   "failure",
		CheckSuiteID: 8204,
		HeadSHA:      head2,
		StartedAt:    t7,
		CompletedAt:  t7,
	})
	h.Clock().Advance(45 * time.Second)
	t8 = h.Clock().Now()
	obsSyncIdle(t, h, "main")

	report, reportBody := obsGetReport(t, h, "main", nil)
	obsRequireExactKeys(t, obsRawObject(t, reportBody, "train.report"), obsReportKeys, "train.report")
	if report.Target != "main" {
		t.Fatalf("report target = %q, want main", report.Target)
	}
	if !report.From.Equal(t8.Add(-30*24*time.Hour)) || !report.To.Equal(t8) {
		t.Fatalf("report window = [%v, %v], want [%v, %v]", report.From, report.To, t8.Add(-30*24*time.Hour), t8)
	}
	if len(report.Landed) != 2 {
		t.Fatalf("report landed = %+v, want 2 entries", report.Landed)
	}
	if report.Landed[0].SegmentID != sub2.SegmentID || report.Landed[0].Tag != "report" || report.Landed[0].Base != head1 || report.Landed[0].Head != head2 ||
		!report.Landed[0].LandedAt.Equal(t5) || report.Landed[0].DurationSeconds != 145 {
		t.Fatalf("most recent landed = %+v, want segment %d tag report landed at %v duration 145", report.Landed[0], sub2.SegmentID, t5)
	}
	if report.Landed[1].SegmentID != sub1.SegmentID || report.Landed[1].Tag != "report" || report.Landed[1].Base != base || report.Landed[1].Head != head1 ||
		!report.Landed[1].LandedAt.Equal(t2) || report.Landed[1].DurationSeconds != 80 {
		t.Fatalf("earlier landed = %+v, want segment %d tag report landed at %v duration 80", report.Landed[1], sub1.SegmentID, t2)
	}
	if len(report.Voided) != 1 {
		t.Fatalf("report voided = %+v, want 1 entry", report.Voided)
	}
	voided := report.Voided[0]
	if voided.SegmentID != sub3.SegmentID || voided.Tag != "report" || voided.Reason != "cancelled" || voided.ReasonDetail != "not needed" || !voided.VoidedAt.Equal(t7) {
		t.Fatalf("voided entry = %+v, want cancelled segment %d tag report detail not needed at %v", voided, sub3.SegmentID, t7)
	}
	reportRaw := obsRawObject(t, reportBody, "train.report")
	var landedRaw, voidedRaw []json.RawMessage
	if err := json.Unmarshal(reportRaw["landed"], &landedRaw); err != nil {
		t.Fatalf("decoding report landed: %v", err)
	}
	for i, item := range landedRaw {
		obsRequireExactKeys(t, obsRawObject(t, item, fmt.Sprintf("report landed[%d]", i)), obsLandedKeys, fmt.Sprintf("report landed[%d]", i))
	}
	if err := json.Unmarshal(reportRaw["voided"], &voidedRaw); err != nil {
		t.Fatalf("decoding report voided: %v", err)
	}
	for i, item := range voidedRaw {
		obsRequireExactKeys(t, obsRawObject(t, item, fmt.Sprintf("report voided[%d]", i)), obsVoidedKeys, fmt.Sprintf("report voided[%d]", i))
	}
	if report.Checks.Runs != 2 || report.Checks.Passed != 1 || report.Checks.Failed != 1 || report.Checks.MedianRunSeconds != 90 {
		t.Fatalf("report checks = %+v, want runs 2 passed 1 failed 1 median 90", report.Checks)
	}
	if report.Rates.FirstPass == nil || *report.Rates.FirstPass != 0.5 ||
		report.Rates.FirstPassNumerator != 1 || report.Rates.FirstPassDenominator != 2 ||
		report.Rates.MedianTimeToLandSeconds != 112 {
		t.Fatalf("report rates = %+v, want 1/2 median 112", report.Rates)
	}
	if len(report.Breakages) != 1 {
		t.Fatalf("report breakages = %+v, want 1 open breakage", report.Breakages)
	}
	breakage := report.Breakages[0]
	if !breakage.Since.Equal(t8) || breakage.ClosedAt != nil || len(breakage.Failing) != 1 {
		t.Fatalf("report breakage = %+v, want open since %v with one failing check", breakage, t8)
	}
	failing := breakage.Failing[0]
	if failing.Check != "unit" || failing.AppID != 1 || failing.Source != "check_run" ||
		failing.Conclusion == nil || *failing.Conclusion != "failure" {
		t.Fatalf("breakage failing check = %+v, want unit failure", failing)
	}
	if report.Retries != 0 || report.UrgentInserts != 0 {
		t.Fatalf("report retries=%d urgent_inserts=%d, want 0/0", report.Retries, report.UrgentInserts)
	}
	if report.HasMore.Landed || report.HasMore.Voided || report.HasMore.Breakages {
		t.Fatalf("report has_more = %+v, want all false", report.HasMore)
	}
	performance := obsRawObject(t, report.Performance, "report performance")
	obsRequireKeys(t, performance, []string{"histograms", "jobs"}, "report performance")

	limited, limitedBody := obsGetReport(t, h, "main", url.Values{"limit": {"1"}})
	obsRequireExactKeys(t, obsRawObject(t, limitedBody, "train.report"), obsReportKeys, "train.report")
	if len(limited.Landed) != 1 || limited.Landed[0].SegmentID != sub2.SegmentID || !limited.HasMore.Landed {
		t.Fatalf("limited landed = %+v has_more=%+v, want recent segment %d truncated", limited.Landed, limited.HasMore, sub2.SegmentID)
	}
	if limited.HasMore.Voided || len(limited.Voided) != 1 || limited.HasMore.Breakages || len(limited.Breakages) != 1 {
		t.Fatalf("limited voided/breakages = %+v/%+v has_more=%+v, want one each untruncated", limited.Voided, limited.Breakages, limited.HasMore)
	}
	if limited.Checks != report.Checks || limited.Rates.FirstPassNumerator != report.Rates.FirstPassNumerator ||
		limited.Rates.FirstPassDenominator != report.Rates.FirstPassDenominator || limited.Rates.MedianTimeToLandSeconds != report.Rates.MedianTimeToLandSeconds {
		t.Fatalf("limited aggregates = checks %+v rates %+v, want full window %+v/%+v", limited.Checks, limited.Rates, report.Checks, report.Rates)
	}

	ctx, cancel := context.WithTimeout(context.Background(), testkit.HangTimeout)
	defer cancel()
	session, err := h.MCP().Connect(ctx, mcp.ConnectOptions{})
	if err != nil {
		t.Fatalf("MCP Connect: %v", err)
	}
	defer func() { _ = session.Close() }()
	result, err := session.Call(ctx, "train.report", map[string]any{"target": "main"})
	if err != nil {
		t.Fatalf("MCP train.report: %v", err)
	}
	if result.IsError {
		t.Fatalf("MCP train.report returned error result: %v", result.Content)
	}
	if len(result.Content) != 1 {
		t.Fatalf("MCP train.report content = %q, want one JSON block", result.Content)
	}
	if !bytes.Equal([]byte(result.Content[0]), reportBody) {
		t.Fatalf("MCP train.report body differs from HTTP:\nMCP:  %s\nHTTP: %s", result.Content[0], reportBody)
	}

	eventsPage, _ := obsGetEvents(t, h, "main", url.Values{"since": {"0"}, "limit": {"1000"}})
	events := eventsPage.Events
	testkit.RequireEvent(t, events, "segment_accepted", func(event testkit.Event) bool {
		return event.SegmentID != nil && *event.SegmentID == sub1.SegmentID &&
			event.Fields["kind"] == "segment" && event.Fields["branch"] == "train/main/report-1" &&
			event.Fields["base"] == base && event.Fields["head"] == head1 &&
			event.Fields["tag"] == "report" && event.Fields["requested_by"] == "session-report"
	})
	testkit.RequireEvent(t, events, "run_finished", func(event testkit.Event) bool {
		if event.SegmentID == nil || *event.SegmentID != sub2.SegmentID {
			return false
		}
		failedTests := obsFieldsStrings(t, event, "failed_tests")
		return event.Fields["verdict"] == "failed" && event.Fields["conclusion"] == "failure" &&
			len(failedTests) == 1 && failedTests[0] == "TestReportFailure"
	})
	testkit.RequireEvent(t, events, "segment_failed", func(event testkit.Event) bool {
		return event.SegmentID != nil && *event.SegmentID == sub2.SegmentID && event.Fields["failure"] != nil
	})
	testkit.RequireEvent(t, events, "segment_passed", func(event testkit.Event) bool {
		return event.SegmentID != nil && *event.SegmentID == sub2.SegmentID &&
			obsFieldsBool(t, event, "accepted_failure") && obsFieldsString(t, event, "reason") == "known flaky"
	})
	testkit.RequireEvent(t, events, "segment_landed", func(event testkit.Event) bool {
		return event.SegmentID != nil && *event.SegmentID == sub1.SegmentID &&
			obsFieldsString(t, event, "base") == base && obsFieldsString(t, event, "head") == head1 &&
			obsFieldsNumber(t, event, "duration_seconds") == 80
	})
	testkit.RequireEvent(t, events, "segment_voided", func(event testkit.Event) bool {
		return event.SegmentID != nil && *event.SegmentID == sub3.SegmentID &&
			event.Fields["reason"] == "cancelled" && event.Fields["reason_detail"] == "not needed" &&
			event.Fields["by"] == "operator" && event.Fields["next_base"] == head2
	})
	testkit.RequireEvent(t, events, "target_breakage_opened", func(event testkit.Event) bool {
		return event.Target == "main" && event.SegmentID == nil && event.Fields["since"] != nil && event.Fields["failing"] != nil
	})
}

// TestObservabilityReportTagPassThrough checks train.report returns the exact submitted tag bytes for landed and voided segments.
func TestObservabilityReportTagPassThrough(t *testing.T) {
	h := obsStartHarness(t)
	base := obsInitMain(t, h)
	obsProtectMain(h)
	wt := h.Repo().Worktree("obs-report-tag-pass-through")
	long := strings.Repeat("标签", 400)
	landedTag := " \tissue-63 中文标签 " + long + " \n"
	voidedTag := "\t issue-63 作废标签 " + long + "  \n"

	seg1, head1, pr1 := obsStartChecking(t, h, wt, base, "train/main/tag-1", landedTag, "session-tag", nil)
	start := h.Clock().Now()
	obsCompleteSegmentPass(t, h, head1, pr1, 8301, 8401, 8501, start.Add(5*time.Second), start.Add(65*time.Second))
	h.Clock().Advance(80 * time.Second)
	obsSyncIdle(t, h, "main")
	testkit.RequireSegmentState(t, h, int(seg1), "landed")

	head2 := obsCommitAndPush(t, wt, "train/main/tag-2", map[string]string{"tag/two.txt": "2\n"})
	sub2 := obsSubmitSegment(t, h, "main", "train/main/tag-2", head2, head1, voidedTag, "session-tag", "", "")
	h.Clock().Advance(5 * time.Second)
	obsCancelSegment(t, h, sub2.SegmentID, "done", "session-tag")

	report, _ := obsGetReport(t, h, "main", nil)
	if len(report.Landed) != 1 || report.Landed[0].SegmentID != seg1 {
		t.Fatalf("report landed = %+v, want segment %d", report.Landed, seg1)
	}
	if !bytes.Equal([]byte(report.Landed[0].Tag), []byte(landedTag)) {
		t.Fatalf("landed tag = %q (%d bytes), want %q (%d bytes)", report.Landed[0].Tag, len(report.Landed[0].Tag), landedTag, len(landedTag))
	}
	if len(report.Voided) != 1 || report.Voided[0].SegmentID != sub2.SegmentID {
		t.Fatalf("report voided = %+v, want segment %d", report.Voided, sub2.SegmentID)
	}
	if !bytes.Equal([]byte(report.Voided[0].Tag), []byte(voidedTag)) {
		t.Fatalf("voided tag = %q (%d bytes), want %q (%d bytes)", report.Voided[0].Tag, len(report.Voided[0].Tag), voidedTag, len(voidedTag))
	}
}

// TestObservabilityConfigSourcesAndCredentials checks train.config separates configured and implicit targets and omits credentials.
func TestObservabilityConfigSourcesAndCredentials(t *testing.T) {
	h := obsNewHarness(t,
		testkit.WithConfigOverride("train.allowed-targets", []string{"main", "integ/*"}),
		testkit.WithConfigOverride("train.max-targets", 7),
		testkit.WithConfigOverride("train.train-capacity", 3),
		testkit.WithConfigOverride("train.poll-interval", "45s"),
		testkit.WithConfigOverride("train.failure-timeout", "15m"),
		testkit.WithConfigOverride("train.max-concurrent-jobs", 5),
		testkit.WithConfigOverride("train.self-hosted-labels", []string{"linux"}),
		testkit.WithConfigOverride("train.history-retention", "60d"),
		testkit.WithConfigOverride("train.event-retention", "45d"),
		testkit.WithConfigOverride("train.cleanup-interval", "5m"),
	)
	wt := h.Repo().Worktree("obs-config")
	integHead := obsCommitAndPush(t, wt, "integ/release-1", map[string]string{"integ.txt": "integ\n"})
	h.Start()

	config, body := obsGetConfig(t, h)
	obsRequireExactKeys(t, obsRawObject(t, body, "train.config"), obsConfigKeys, "train.config")
	if config.DefaultTarget != "main" {
		t.Fatalf("config default_target = %q, want main", config.DefaultTarget)
	}
	if len(config.AllowedTargets) != 2 || config.AllowedTargets[0] != "main" || config.AllowedTargets[1] != "integ/*" {
		t.Fatalf("config allowed_targets = %v, want [main integ/*]", config.AllowedTargets)
	}
	if config.MaxTargets != 7 || config.TrainCapacity != 3 || config.PollInterval != "45s" ||
		config.FailureTimeout != "15m" || config.MaxConcurrentJobs == nil || *config.MaxConcurrentJobs != 5 ||
		len(config.SelfHostedLabels) != 1 || config.SelfHostedLabels[0] != "linux" ||
		config.HistoryRetention != "60d" || config.EventRetention != "45d" || config.CleanupInterval != "5m" {
		t.Fatalf("effective config = %+v, want overridden values", config)
	}
	if len(config.Targets) != 1 || config.Targets[0].Name != "main" || config.Targets[0].Source != "configured" {
		t.Fatalf("initial targets = %+v, want only configured main", config.Targets)
	}

	prefix := h.GitHub().Requests()
	status, _, statusBody := obsDo(t, h, http.MethodGet, "/api/v1/trains/integ~release-1/status", "")
	if status != http.StatusOK {
		t.Fatalf("GET train.status(integ/release-1) status = %d, body=%s", status, statusBody)
	}
	remoteHead, ok := h.Repo().RemoteHead("integ/release-1")
	if !ok || remoteHead != integHead {
		t.Fatalf("remote integ/release-1 head = %q (exists=%t), want %s", remoteHead, ok, integHead)
	}
	var statusDoc obsStatusDoc
	if err := json.Unmarshal(statusBody, &statusDoc); err != nil {
		t.Fatalf("decoding implicit target status: %v", err)
	}
	if statusDoc.Target != "integ/release-1" || statusDoc.TargetHead != integHead {
		t.Fatalf("implicit target status = target %q head %q, want integ/release-1 and %s", statusDoc.Target, statusDoc.TargetHead, integHead)
	}
	expected := append(prefix, testkit.Request{
		Method: http.MethodGet,
		Path:   "/repos/example/project/git/ref/heads/integ/release-1",
	})
	testkit.RequireRequests(t, h.GitHub(), expected)

	config, body = obsGetConfig(t, h)
	obsRequireExactKeys(t, obsRawObject(t, body, "train.config"), obsConfigKeys, "train.config")
	if len(config.Targets) != 2 ||
		config.Targets[0].Name != "main" || config.Targets[0].Source != "configured" ||
		config.Targets[1].Name != "integ/release-1" || config.Targets[1].Source != "implicit" {
		t.Fatalf("targets after auto-registration = %+v, want configured main and implicit integ/release-1", config.Targets)
	}

	configPath := filepath.Join(h.ProjectDir(), ".merge-train", "config.yaml")
	configFile, err := os.ReadFile(configPath)
	if err != nil {
		t.Fatalf("reading project config %s: %v", configPath, err)
	}
	obsRequireNoToken(t, configFile, "project config.yaml")
	obsRequireNoToken(t, body, "train.config response")
}

// TestObservabilitySyncReturnsCursor checks train.sync returns the current cursor and observed_at without adding audit events.
func TestObservabilitySyncReturnsCursor(t *testing.T) {
	h := obsStartHarness(t)
	obsInitMain(t, h)
	obsRequireStatusCursor(t, h, "main", 0)

	h.Clock().Advance(5 * time.Second)
	obsPauseTarget(t, h, "main", "maintenance")
	obsRequireStatusCursor(t, h, "main", 1)

	h.Clock().Advance(10 * time.Second)
	now := h.Clock().Now()
	sync := obsSyncIdle(t, h, "main")
	if sync.Cursor != 1 {
		t.Fatalf("first sync cursor = %d, want 1", sync.Cursor)
	}
	if !sync.ObservedAt.Equal(now) {
		t.Fatalf("first sync observed_at = %v, want %v", sync.ObservedAt, now)
	}
	status, _, _ := obsGetStatus(t, h, "main")
	obsRequirePausedObject(t, status.Paused, "maintenance")
	if status.Cursor != 1 || !status.ObservedAt.Equal(now) {
		t.Fatalf("status after sync cursor=%d observed_at=%v, want 1/%v", status.Cursor, status.ObservedAt, now)
	}
	page, _ := obsGetEvents(t, h, "main", url.Values{"since": {"0"}, "limit": {"1000"}})
	if len(page.Events) != 1 || page.Events[0].Type != "target_paused" || page.NextCursor != 1 {
		t.Fatalf("events after first sync = %+v, want single target_paused at cursor 1", page)
	}

	h.Clock().Advance(5 * time.Second)
	obsResumeTarget(t, h, "main", "done")
	obsRequireStatusCursor(t, h, "main", 2)
	h.Clock().Advance(10 * time.Second)
	now = h.Clock().Now()
	sync = obsSyncIdle(t, h, "main")
	if sync.Cursor != 2 || !sync.ObservedAt.Equal(now) {
		t.Fatalf("second sync = %+v, want cursor 2 observed_at %v", sync, now)
	}
	page, _ = obsGetEvents(t, h, "main", url.Values{"since": {"0"}, "limit": {"1000"}})
	if len(page.Events) != 2 || page.Events[1].Type != "target_resumed" || page.NextCursor != 2 {
		t.Fatalf("events after second sync = %+v, want two events ending at cursor 2", page)
	}
	obsRequireStatusCursor(t, h, "main", 2)
	if dbEvents := obsDBEvents(t, h, "main"); len(dbEvents) != 2 {
		t.Fatalf("database events after sync = %d, want 2 (sync writes no event)", len(dbEvents))
	}
}

// TestObservabilityResponsesExcludeToken checks the configured GitHub token never appears in responses, events or configuration.
func TestObservabilityResponsesExcludeToken(t *testing.T) {
	envToken := os.Getenv("MERGE_TRAIN_GITHUB_TOKEN")
	if envToken == "" {
		t.Fatal("MERGE_TRAIN_GITHUB_TOKEN is not set by TestMain")
	}
	h := obsStartHarness(t)
	base := obsInitMain(t, h)
	wt := h.Repo().Worktree("obs-token")
	head := obsCommitAndPush(t, wt, "train/main/token", map[string]string{"token.txt": "token\n"})
	submitted := obsSubmitSegment(t, h, "main", "train/main/token", head, base, "token", "session-token", "", "")
	obsCancelSegment(t, h, submitted.SegmentID, "cleanup", "session-token")
	obsPauseTarget(t, h, "main", "check token")
	obsResumeTarget(t, h, "main", "done")
	obsSyncIdle(t, h, "main")

	requests := h.GitHub().Requests()
	usedToken := false
	for _, request := range requests {
		for _, values := range request.Headers {
			for _, value := range values {
				if strings.Contains(value, envToken) {
					usedToken = true
				}
			}
		}
	}
	if !usedToken {
		t.Fatal("no fake GitHub request carried the configured token; token scan is not meaningful")
	}

	_, _, _ = obsGetStatus(t, h, "main")
	config, configBody := obsGetConfig(t, h)
	obsRequireExactKeys(t, obsRawObject(t, configBody, "train.config"), obsConfigKeys, "train.config")
	if len(config.Targets) == 0 {
		t.Fatal("train.config targets is empty")
	}
	eventsPage, eventsBody := obsGetEvents(t, h, "main", url.Values{"since": {"0"}, "limit": {"1000"}})
	obsRequireNoToken(t, eventsBody, "train.events response")
	if len(eventsPage.Events) == 0 {
		t.Fatal("expanded token scan found no events")
	}
	_, reportBody := obsGetReport(t, h, "main", nil)
	obsRequireNoToken(t, reportBody, "train.report response")
	obsSyncOK(t, h, "main")

	status, _, invalidBody := obsDo(t, h, http.MethodGet, "/api/v1/trains/main/events?since=not-a-cursor", "")
	if status != http.StatusBadRequest {
		t.Fatalf("invalid since status = %d, want 400, body=%s", status, invalidBody)
	}
	obsRequireNoToken(t, invalidBody, "train.events problem response")

	configPath := filepath.Join(h.ProjectDir(), ".merge-train", "config.yaml")
	configFile, err := os.ReadFile(configPath)
	if err != nil {
		t.Fatalf("reading project config %s: %v", configPath, err)
	}
	obsRequireNoToken(t, configFile, "project config.yaml")

	rows, err := h.ReadOnlyDB().Query("SELECT payload FROM events WHERE target = ? ORDER BY id", "main")
	if err != nil {
		t.Fatalf("querying stored events: %v", err)
	}
	defer func() { _ = rows.Close() }()
	scanned := 0
	for rows.Next() {
		var payload string
		if err := rows.Scan(&payload); err != nil {
			t.Fatalf("scanning stored event payload: %v", err)
		}
		obsRequireNoToken(t, []byte(payload), "stored event payload")
		scanned++
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("iterating stored events: %v", err)
	}
	if scanned == 0 {
		t.Fatal("no stored events scanned for token")
	}
}
