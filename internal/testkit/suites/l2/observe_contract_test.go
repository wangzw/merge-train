package l2

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/merge-train/internal/testkit"
)

const (
	observeTestAcceptV1 = "application/vnd.merge-train.observe+json; version=1"
	observeTestSchema   = "merge-train.observe/v1"
)

var (
	observeTestClockStart = time.Date(2026, 3, 1, 10, 0, 0, 0, time.UTC)
	observeTestClient     = &http.Client{Transport: &http.Transport{Proxy: nil}}
)

type observeTestResponse struct {
	status int
	header http.Header
	body   []byte
}

func observeTestStart(t *testing.T, opts ...testkit.Option) *testkit.Harness {
	t.Helper()
	all := []testkit.Option{
		testkit.WithTier(testkit.TierL2),
		testkit.WithClockStart(observeTestClockStart),
		testkit.WithTimeout(testkit.HangTimeout),
	}
	all = append(all, opts...)
	h := testkit.NewHarness(t, all...)
	h.Start()
	return h
}

func observeTestDo(t *testing.T, h *testkit.Harness, method, path string, body []byte, headers map[string]string) observeTestResponse {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), testkit.HangTimeout)
	defer cancel()
	var reader *bytes.Reader
	if body != nil {
		reader = bytes.NewReader(body)
	} else {
		reader = bytes.NewReader(nil)
	}
	request, err := http.NewRequestWithContext(ctx, method, h.BaseURL()+path, reader)
	if err != nil {
		t.Fatalf("building request %s %s: %v", method, path, err)
	}
	if body != nil {
		request.Header.Set("Content-Type", "application/json")
	}
	for key, value := range headers {
		request.Header.Set(key, value)
	}
	response, err := observeTestClient.Do(request)
	if err != nil {
		t.Fatalf("%s %s: %v", method, path, err)
	}
	defer func() { _ = response.Body.Close() }()
	var buffer bytes.Buffer
	if _, err := buffer.ReadFrom(response.Body); err != nil {
		t.Fatalf("reading response %s %s: %v", method, path, err)
	}
	return observeTestResponse{status: response.StatusCode, header: response.Header.Clone(), body: buffer.Bytes()}
}

func observeTestJSON(t *testing.T, h *testkit.Harness, method, path string, payload any, headers map[string]string) observeTestResponse {
	t.Helper()
	var body []byte
	if payload != nil {
		encoded, err := json.Marshal(payload)
		if err != nil {
			t.Fatalf("encoding request %s %s: %v", method, path, err)
		}
		body = encoded
	}
	return observeTestDo(t, h, method, path, body, headers)
}

func observeTestObserveTarget(target string) string {
	encoded := strings.ReplaceAll(target, "/", "~")
	return url.PathEscape(encoded)
}

func observeTestObserveGet(t *testing.T, h *testkit.Harness, path string, headers map[string]string) observeTestResponse {
	t.Helper()
	if headers == nil {
		headers = map[string]string{"Accept": observeTestAcceptV1}
	}
	return observeTestDo(t, h, http.MethodGet, path, nil, headers)
}

func observeTestDecode(t *testing.T, body []byte) map[string]any {
	t.Helper()
	decoder := json.NewDecoder(bytes.NewReader(body))
	decoder.UseNumber()
	var object map[string]any
	if err := decoder.Decode(&object); err != nil {
		t.Fatalf("decoding JSON %q: %v", body, err)
	}
	return object
}

func observeTestIntValue(t *testing.T, value any) int64 {
	t.Helper()
	switch typed := value.(type) {
	case json.Number:
		parsed, err := typed.Int64()
		if err != nil {
			t.Fatalf("numeric value %v is not an int64", value)
		}
		return parsed
	case float64:
		if typed != float64(int64(typed)) {
			t.Fatalf("numeric value %v is not an integer", value)
		}
		return int64(typed)
	case int:
		return int64(typed)
	case int64:
		return typed
	default:
		t.Fatalf("value %#v is not numeric", value)
		return 0
	}
}

func observeTestFloatValue(t *testing.T, value any) float64 {
	t.Helper()
	switch typed := value.(type) {
	case json.Number:
		parsed, err := typed.Float64()
		if err != nil {
			t.Fatalf("numeric value %v is not a float64", value)
		}
		return parsed
	case float64:
		return typed
	case int:
		return float64(typed)
	case int64:
		return float64(typed)
	default:
		t.Fatalf("value %#v is not numeric", value)
		return 0
	}
}

func observeTestField(t *testing.T, object map[string]any, key string) any {
	t.Helper()
	value, ok := object[key]
	if !ok {
		t.Fatalf("object lacks field %q: %v", key, object)
	}
	return value
}

func observeTestInt(t *testing.T, object map[string]any, key string) int64 {
	t.Helper()
	return observeTestIntValue(t, observeTestField(t, object, key))
}

func observeTestFloat(t *testing.T, object map[string]any, key string) float64 {
	t.Helper()
	return observeTestFloatValue(t, observeTestField(t, object, key))
}

func observeTestString(t *testing.T, object map[string]any, key string) string {
	t.Helper()
	value := observeTestField(t, object, key)
	text, ok := value.(string)
	if !ok {
		t.Fatalf("field %q = %#v, want string", key, value)
	}
	return text
}

func observeTestObject(t *testing.T, object map[string]any, key string) map[string]any {
	t.Helper()
	value := observeTestField(t, object, key)
	child, ok := value.(map[string]any)
	if !ok {
		t.Fatalf("field %q = %#v, want object", key, value)
	}
	return child
}

func observeTestArray(t *testing.T, object map[string]any, key string) []any {
	t.Helper()
	value := observeTestField(t, object, key)
	child, ok := value.([]any)
	if !ok {
		t.Fatalf("field %q = %#v, want array", key, value)
	}
	return child
}

func observeTestArrayObject(t *testing.T, array []any, index int) map[string]any {
	t.Helper()
	if index >= len(array) {
		t.Fatalf("array has %d elements, want index %d", len(array), index)
	}
	child, ok := array[index].(map[string]any)
	if !ok {
		t.Fatalf("array element %d = %#v, want object", index, array[index])
	}
	return child
}

func observeTestRequireStatus(t *testing.T, response observeTestResponse, want int) {
	t.Helper()
	if response.status != want {
		t.Fatalf("status = %d, want %d, body=%s", response.status, want, response.body)
	}
}

func observeTestRequireJSONHeaders(t *testing.T, response observeTestResponse, wantContentType string) {
	t.Helper()
	if got := response.header.Get("Content-Type"); got != wantContentType {
		t.Errorf("Content-Type = %q, want %q", got, wantContentType)
	}
	if got := response.header.Get("X-Observe-Schema"); got != observeTestSchema {
		t.Errorf("X-Observe-Schema = %q, want %q", got, observeTestSchema)
	}
	if got := response.header.Get("Cache-Control"); got != "no-store" {
		t.Errorf("Cache-Control = %q, want no-store", got)
	}
}

func observeTestRequireProblem(t *testing.T, response observeTestResponse, status int, problemType string) map[string]any {
	t.Helper()
	observeTestRequireStatus(t, response, status)
	if got := response.header.Get("Content-Type"); !strings.HasPrefix(got, "application/problem+json") {
		t.Errorf("problem Content-Type = %q, want application/problem+json", got)
	}
	body := observeTestDecode(t, response.body)
	if got, _ := body["title"].(string); strings.TrimSpace(got) == "" {
		t.Errorf("problem title = %v, want non-empty string", body["title"])
	}
	if got, _ := body["detail"].(string); strings.TrimSpace(got) == "" {
		t.Errorf("problem detail = %v, want non-empty string", body["detail"])
	}
	if got := body["type"]; problemType != "" && got != problemType {
		t.Errorf("problem type = %v, want %s", got, problemType)
	}
	if got := body["status"]; observeTestIntValue(t, got) != int64(status) {
		t.Errorf("problem status = %v, want %d", got, status)
	}
	return body
}

func observeTestCheckRetryAfterIfPresent(t *testing.T, response observeTestResponse) {
	t.Helper()
	value := strings.TrimSpace(response.header.Get("Retry-After"))
	if value == "" {
		return
	}
	seconds, err := strconv.Atoi(value)
	if err != nil || seconds <= 0 {
		t.Errorf("Retry-After = %q, want a positive integer when present", value)
	}
}

func observeTestTrainTargetPath(target string) string {
	return url.PathEscape(target)
}

func observeTestRequireUnsupportedAccept(t *testing.T, h *testkit.Harness, path string) {
	t.Helper()
	response := observeTestObserveGet(t, h, path, map[string]string{
		"Accept": "application/vnd.merge-train.observe+json; version=2",
	})
	problem := observeTestRequireProblem(t, response, http.StatusNotAcceptable, "urn:merge-train:invalid-request")
	supported, ok := problem["supported_schemas"].([]any)
	if !ok || len(supported) != 1 || supported[0] != observeTestSchema {
		t.Errorf("supported_schemas = %#v, want [%s]", problem["supported_schemas"], observeTestSchema)
	}
}

func observeTestRegisterTarget(t *testing.T, h *testkit.Harness, target string) map[string]any {
	t.Helper()
	response := observeTestDo(t, h, http.MethodGet, "/api/v1/trains/"+observeTestTrainTargetPath(target)+"/status", nil, nil)
	observeTestRequireStatus(t, response, http.StatusOK)
	h.WaitIdle()
	return observeTestDecode(t, response.body)
}

func observeTestSyncTarget(t *testing.T, h *testkit.Harness, target string) {
	t.Helper()
	response := observeTestDo(t, h, http.MethodPost, "/api/v1/trains/"+observeTestTrainTargetPath(target)+"/sync", nil, nil)
	observeTestRequireStatus(t, response, http.StatusOK)
	h.WaitIdle()
}

func observeTestPauseTarget(t *testing.T, h *testkit.Harness, target, reason string) map[string]any {
	t.Helper()
	response := observeTestJSON(t, h, http.MethodPost, "/api/v1/trains/"+observeTestTrainTargetPath(target)+"/pause",
		map[string]any{"reason": reason, "requested_by": "ops"}, nil)
	observeTestRequireStatus(t, response, http.StatusOK)
	h.WaitIdle()
	return observeTestDecode(t, response.body)
}

func observeTestResumeTarget(t *testing.T, h *testkit.Harness, target, reason string) map[string]any {
	t.Helper()
	payload := map[string]any{"requested_by": "ops"}
	if reason != "" {
		payload["reason"] = reason
	}
	response := observeTestJSON(t, h, http.MethodPost, "/api/v1/trains/"+observeTestTrainTargetPath(target)+"/resume", payload, nil)
	observeTestRequireStatus(t, response, http.StatusOK)
	h.WaitIdle()
	return observeTestDecode(t, response.body)
}

func observeTestPushSegment(t *testing.T, h *testkit.Harness, worktree, target, branchName string, files map[string]string) (string, string) {
	t.Helper()
	branch := "train/" + target + "/" + branchName
	wt := h.Repo().Worktree(worktree)
	head := wt.Commit(branch, files)
	wt.Push(branch)
	return branch, head
}

func observeTestSubmit(t *testing.T, h *testkit.Harness, target, branch, head, base, mode, reason string) map[string]any {
	t.Helper()
	return observeTestSubmitWithTag(t, h, target, branch, head, base, mode, reason, "observe-contract")
}

func observeTestSubmitWithTag(t *testing.T, h *testkit.Harness, target, branch, head, base, mode, reason, tag string) map[string]any {
	t.Helper()
	payload := map[string]any{
		"target":       target,
		"branch":       branch,
		"head":         head,
		"base":         base,
		"tag":          tag,
		"requested_by": "session-observe",
	}
	if mode != "" {
		payload["mode"] = mode
	}
	if reason != "" {
		payload["reason"] = reason
	}
	response := observeTestJSON(t, h, http.MethodPost, "/api/v1/trains/submit", payload, nil)
	observeTestRequireStatus(t, response, http.StatusOK)
	h.WaitIdle()
	return observeTestDecode(t, response.body)
}

func observeTestCancel(t *testing.T, h *testkit.Harness, segmentID int64, reason string) map[string]any {
	t.Helper()
	path := fmt.Sprintf("/api/v1/trains/segments/%d/cancel", segmentID)
	response := observeTestJSON(t, h, http.MethodPost, path,
		map[string]any{"reason": reason, "requested_by": "ops"}, nil)
	observeTestRequireStatus(t, response, http.StatusOK)
	h.WaitIdle()
	return observeTestDecode(t, response.body)
}

func observeTestRetry(t *testing.T, h *testkit.Harness, segmentID int64) map[string]any {
	t.Helper()
	path := fmt.Sprintf("/api/v1/trains/segments/%d/retry", segmentID)
	response := observeTestJSON(t, h, http.MethodPost, path, map[string]any{"requested_by": "ops"}, nil)
	observeTestRequireStatus(t, response, http.StatusOK)
	h.WaitIdle()
	return observeTestDecode(t, response.body)
}

func observeTestSegmentInStatus(t *testing.T, status map[string]any, id int64) map[string]any {
	t.Helper()
	for _, item := range observeTestArray(t, status, "segments") {
		segment := item.(map[string]any)
		if observeTestInt(t, segment, "segment_id") == id {
			return segment
		}
	}
	t.Fatalf("segment %d not found in status %v", id, status)
	return nil
}

func observeTestCheckPR(t *testing.T, h *testkit.Harness, target string, id int64) int {
	t.Helper()
	status := observeTestRegisterTarget(t, h, target)
	segment := observeTestSegmentInStatus(t, status, id)
	value := observeTestField(t, segment, "check_pr")
	if value == nil {
		t.Fatalf("segment %d check_pr = null, want pull request number", id)
	}
	return int(observeTestIntValue(t, value))
}

func observeTestSetWorkflowRun(t *testing.T, h *testkit.Harness, runID, suiteID int64, pr int, head, conclusion string, attempt int, started, updated time.Time) {
	t.Helper()
	h.GitHub().SetWorkflowRuns(testkit.WorkflowRun{
		ID:           runID,
		Name:         "ci",
		Event:        "pull_request",
		Status:       "completed",
		Conclusion:   conclusion,
		HeadSHA:      head,
		CheckSuiteID: suiteID,
		RunAttempt:   attempt,
		StartedAt:    started,
		UpdatedAt:    updated,
		URL:          fmt.Sprintf("https://github.example/runs/%d", runID),
		PullRequests: []int{pr},
	})
}

func observeTestSetCheckRun(t *testing.T, h *testkit.Harness, checkID, suiteID int64, head, conclusion string, started, completed time.Time) {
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
		CompletedAt:  completed,
		DetailsURL:   fmt.Sprintf("https://github.example/checks/%d", checkID),
	})
}

// TestObserveTrainsAndTrainContract checks fleet and train views, phase precedence, ETag and version negotiation over L2 HTTP.
func TestObserveTrainsAndTrainContract(t *testing.T) {
	t.Run("fleet and train views", func(t *testing.T) {
		h := observeTestStart(t,
			testkit.WithConfigOverride("train.poll-interval", "24h"),
			testkit.WithConfigOverride("train.failure-timeout", "24h"),
			testkit.WithConfigOverride("train.max-concurrent-jobs", 2),
		)
		h.GitHub().SetProtection("main", testkit.RequiredCheck{Context: "unit", AppID: 1})
		base := h.Repo().Head("main")

		fleetResponse := observeTestObserveGet(t, h, "/api/v1/observe/trains", nil)
		observeTestRequireStatus(t, fleetResponse, http.StatusOK)
		observeTestRequireJSONHeaders(t, fleetResponse, "application/json; charset=utf-8")
		fleet := observeTestDecode(t, fleetResponse.body)
		if got := observeTestString(t, fleet, "schema"); got != "merge-train.observe.fleet/v1" {
			t.Errorf("fleet schema = %q", got)
		}
		entries := observeTestArray(t, fleet, "targets")
		if len(entries) != 1 {
			t.Fatalf("fleet targets = %d, want 1", len(entries))
		}
		entry := observeTestArrayObject(t, entries, 0)
		if got := observeTestString(t, entry, "target"); got != "main" {
			t.Errorf("fleet target = %q, want main", got)
		}
		if got := observeTestString(t, entry, "source"); got != "configured" {
			t.Errorf("fleet source = %q, want configured", got)
		}
		if got := observeTestString(t, entry, "phase"); got != "idle" {
			t.Errorf("fleet phase = %q, want idle", got)
		}
		for _, key := range []string{"cursor", "open_segments", "failed_segments"} {
			if got := observeTestInt(t, entry, key); got != 0 {
				t.Errorf("fleet %s = %d, want 0", key, got)
			}
		}
		if got := observeTestString(t, entry, "head"); got != base {
			t.Errorf("fleet head = %q, want %s", got, base)
		}
		if got := observeTestString(t, entry, "next_base"); got != base {
			t.Errorf("fleet next_base = %q, want %s", got, base)
		}
		if observeTestField(t, entry, "broken") != false || observeTestField(t, entry, "paused") != false {
			t.Errorf("fleet broken/paused = %v/%v, want false/false", entry["broken"], entry["paused"])
		}
		if got := observeTestString(t, entry, "observed_at"); got != observeTestClockStart.Format(time.RFC3339Nano) {
			t.Errorf("fleet observed_at = %q, want %s", got, observeTestClockStart.Format(time.RFC3339Nano))
		}

		observeTestRequireUnsupportedAccept(t, h, "/api/v1/observe/trains")

		trainResponse := observeTestObserveGet(t, h, "/api/v1/observe/trains/main", nil)
		observeTestRequireStatus(t, trainResponse, http.StatusOK)
		observeTestRequireJSONHeaders(t, trainResponse, "application/json; charset=utf-8")
		etag := trainResponse.header.Get("ETag")
		if len(etag) != 68 || !strings.HasPrefix(etag, `W/"`) || etag[67] != '"' {
			t.Fatalf("ETag = %q, want a weak quoted 64-hex digest", etag)
		}
		if _, err := hex.DecodeString(etag[3:67]); err != nil {
			t.Fatalf("ETag = %q, want a hex digest: %v", etag, err)
		}
		if got := trainResponse.header.Get("X-Observe-Cursor"); got != "0" {
			t.Errorf("X-Observe-Cursor = %q, want 0", got)
		}
		view := observeTestDecode(t, trainResponse.body)
		if observeTestString(t, view, "schema") != "merge-train.observe.train/v1" {
			t.Errorf("train schema = %v", view["schema"])
		}
		if observeTestString(t, view, "target") != "main" || observeTestInt(t, view, "cursor") != 0 ||
			observeTestString(t, view, "observed_at") != observeTestClockStart.Format(time.RFC3339Nano) ||
			observeTestString(t, view, "head") != base || observeTestString(t, view, "next_base") != base {
			t.Errorf("train envelope = %v", view)
		}
		if observeTestString(t, view, "phase") != "idle" {
			t.Errorf("train phase = %v, want idle", view["phase"])
		}
		if segments := observeTestArray(t, view, "segments"); len(segments) != 0 {
			t.Errorf("train segments = %v, want empty array", segments)
		}
		if view["breakage"] != nil || view["paused"] != nil {
			t.Errorf("train breakage/paused = %v/%v, want null/null", view["breakage"], view["paused"])
		}
		resources := observeTestArray(t, view, "resources")
		if len(resources) != 1 {
			t.Fatalf("train resources = %d, want 1", len(resources))
		}
		hosted := observeTestArrayObject(t, resources, 0)
		if observeTestString(t, hosted, "pool") != "hosted" || observeTestString(t, hosted, "kind") != "hosted" ||
			observeTestInt(t, hosted, "online") != 0 || observeTestInt(t, hosted, "busy") != 0 ||
			observeTestInt(t, hosted, "pending") != 0 || observeTestInt(t, hosted, "max_concurrent_jobs") != 2 ||
			observeTestInt(t, hosted, "in_progress") != 0 || observeTestInt(t, hosted, "available") != 2 {
			t.Errorf("hosted resource = %v", hosted)
		}

		notModified := observeTestObserveGet(t, h, "/api/v1/observe/trains/main", map[string]string{
			"Accept":        observeTestAcceptV1,
			"If-None-Match": etag,
		})
		observeTestRequireStatus(t, notModified, http.StatusNotModified)
		if len(notModified.body) != 0 {
			t.Errorf("304 body = %q, want empty", notModified.body)
		}
		if got := notModified.header.Get("ETag"); got != etag {
			t.Errorf("304 ETag = %q, want %q", got, etag)
		}
		if got := notModified.header.Get("X-Observe-Cursor"); got != "0" {
			t.Errorf("304 X-Observe-Cursor = %q, want 0", got)
		}
		stale := observeTestObserveGet(t, h, "/api/v1/observe/trains/main", map[string]string{
			"Accept":        observeTestAcceptV1,
			"If-None-Match": `"main-0-1"`,
		})
		observeTestRequireStatus(t, stale, http.StatusOK)

		noVersion := observeTestObserveGet(t, h, "/api/v1/observe/trains/main", map[string]string{
			"Accept": "application/vnd.merge-train.observe+json",
		})
		observeTestRequireStatus(t, noVersion, http.StatusOK)

		unsupported := observeTestObserveGet(t, h, "/api/v1/observe/trains/main", map[string]string{
			"Accept": "application/vnd.merge-train.observe+json; version=2",
		})
		problem := observeTestRequireProblem(t, unsupported, http.StatusNotAcceptable, "urn:merge-train:invalid-request")
		supported, ok := problem["supported_schemas"].([]any)
		if !ok || len(supported) != 1 || supported[0] != observeTestSchema {
			t.Errorf("supported_schemas = %#v, want [%s]", problem["supported_schemas"], observeTestSchema)
		}

		branch, head := observeTestPushSegment(t, h, "observe-contract", "main", "contract", map[string]string{"contract.txt": "v1\n"})
		h.GitHub().Inject(testkit.Fault{
			Endpoint: "POST /repos/example/project/pulls",
			Status:   http.StatusUnauthorized,
			Body:     `{"message":"Bad credentials"}`,
			Times:    1,
		})
		submitted := observeTestSubmit(t, h, "main", branch, head, base, "", "")
		h.WaitIdle()
		segmentID := observeTestInt(t, submitted, "segment_id")
		if observeTestString(t, submitted, "state") != "accepted" || observeTestInt(t, submitted, "position") != 1 {
			t.Errorf("submit response = %v", submitted)
		}
		view = observeTestDecode(t, observeTestObserveGet(t, h, "/api/v1/observe/trains/main", nil).body)
		if got := observeTestString(t, view, "phase"); got != "running" {
			t.Errorf("phase after submit = %q, want running", got)
		}
		segments := observeTestArray(t, view, "segments")
		if len(segments) != 1 {
			t.Fatalf("segments after submit = %d, want 1", len(segments))
		}
		segment := observeTestArrayObject(t, segments, 0)
		if observeTestInt(t, segment, "id") != segmentID || observeTestInt(t, segment, "position") != 1 ||
			observeTestString(t, segment, "kind") != "segment" || observeTestString(t, segment, "branch") != branch ||
			observeTestString(t, segment, "base") != base || observeTestString(t, segment, "head") != head ||
			observeTestString(t, segment, "state") != "accepted" || observeTestString(t, segment, "phase") != "queued" ||
			observeTestString(t, segment, "tag") != "observe-contract" ||
			observeTestString(t, segment, "requested_by") != "session-observe" ||
			observeTestString(t, segment, "accepted_at") != observeTestClockStart.Format(time.RFC3339Nano) ||
			observeTestInt(t, segment, "age_seconds") != 0 {
			t.Errorf("accepted segment view = %v", segment)
		}
		blocker := observeTestObject(t, segment, "blocker")
		if observeTestString(t, blocker, "reason") != "none" || blocker["detail"] != nil {
			t.Errorf("accepted blocker = %v", blocker)
		}
		if segment["failure"] != nil {
			t.Errorf("accepted failure = %v, want null", segment["failure"])
		}
		if got := observeTestInt(t, view, "cursor"); got <= 0 {
			t.Errorf("cursor after submit = %d, want positive", got)
		}

		h.Clock().Advance(7 * time.Second)
		view = observeTestDecode(t, observeTestObserveGet(t, h, "/api/v1/observe/trains/main", nil).body)
		segment = observeTestArrayObject(t, observeTestArray(t, view, "segments"), 0)
		if got := observeTestInt(t, segment, "age_seconds"); got != 7 {
			t.Errorf("age_seconds after 7s = %d, want 7", got)
		}

		h.Clock().Advance(3 * time.Second)
		observeTestSyncTarget(t, h, "main")
		view = observeTestDecode(t, observeTestObserveGet(t, h, "/api/v1/observe/trains/main", nil).body)
		segment = observeTestArrayObject(t, observeTestArray(t, view, "segments"), 0)
		if observeTestString(t, segment, "state") != "checking" || observeTestString(t, segment, "phase") != "checking" ||
			observeTestInt(t, segment, "age_seconds") != 10 {
			t.Errorf("checking segment view = %v", segment)
		}
		blocker = observeTestObject(t, segment, "blocker")
		if observeTestString(t, blocker, "reason") != "waiting_for_check" {
			t.Errorf("checking blocker reason = %v, want waiting_for_check", blocker["reason"])
		}
		if detail, ok := blocker["detail"].(string); !ok || detail == "" {
			t.Errorf("checking blocker detail = %v, want non-empty string", blocker["detail"])
		}
		if got := segment["failure"]; got != nil {
			t.Errorf("checking failure = %v, want null", got)
		}

		checkFailureAt := observeTestClockStart.Add(11 * time.Second)
		observeTestSetCheckRun(t, h, 9001, 9101, head, "failure", observeTestClockStart.Add(10*time.Second), checkFailureAt)
		h.Clock().Advance(10 * time.Second)
		observeTestSyncTarget(t, h, "main")
		view = observeTestDecode(t, observeTestObserveGet(t, h, "/api/v1/observe/trains/main", nil).body)
		if got := observeTestString(t, view, "phase"); got != "failed" {
			t.Errorf("phase after failed segment = %q, want failed", got)
		}
		segment = observeTestArrayObject(t, observeTestArray(t, view, "segments"), 0)
		if observeTestString(t, segment, "state") != "failed" || observeTestString(t, segment, "phase") != "failed" {
			t.Errorf("failed segment = %v", segment)
		}
		blocker = observeTestObject(t, segment, "blocker")
		if observeTestString(t, blocker, "reason") != "failure_pending" || blocker["detail"] != nil {
			t.Errorf("failed blocker = %v", blocker)
		}
		failure := observeTestObject(t, segment, "failure")
		checks := observeTestArray(t, failure, "checks")
		if len(checks) == 0 {
			t.Errorf("failure checks = %v, want non-empty", checks)
		}
		failedCheck := observeTestArrayObject(t, checks, 0)
		if observeTestString(t, failedCheck, "check") != "unit" {
			t.Errorf("failed check name = %v, want unit", failedCheck["check"])
		}
		if observeTestInt(t, failure, "attempts") < 1 {
			t.Errorf("failure attempts = %v, want at least 1", failure["attempts"])
		}
		if _, ok := failure["diff_files"].([]any); !ok {
			t.Errorf("failure diff_files = %#v, want array", failure["diff_files"])
		}
		if _, ok := failure["diff_file_count"]; !ok {
			t.Errorf("failure lacks diff_file_count: %v", failure)
		}

		observeTestPauseTarget(t, h, "main", "maintenance")
		view = observeTestDecode(t, observeTestObserveGet(t, h, "/api/v1/observe/trains/main", nil).body)
		if observeTestString(t, view, "phase") != "paused" {
			t.Errorf("paused phase = %v, want paused over failed", view["phase"])
		}
		paused := observeTestObject(t, view, "paused")
		if observeTestString(t, paused, "reason") != "maintenance" ||
			observeTestString(t, paused, "since") != observeTestClockStart.Add(20*time.Second).Format(time.RFC3339Nano) {
			t.Errorf("paused view = %v", paused)
		}
		segment = observeTestArrayObject(t, observeTestArray(t, view, "segments"), 0)
		if observeTestString(t, segment, "state") != "failed" {
			t.Errorf("segment state while paused = %v, want failed", segment["state"])
		}

		observeTestResumeTarget(t, h, "main", "done")
		view = observeTestDecode(t, observeTestObserveGet(t, h, "/api/v1/observe/trains/main", nil).body)
		if observeTestString(t, view, "phase") != "failed" || view["paused"] != nil {
			t.Errorf("resumed view phase=%v paused=%v, want failed/null", view["phase"], view["paused"])
		}

		observeTestSetCheckRun(t, h, 9002, 9102, base, "failure", h.Clock().Now(), h.Clock().Now())
		h.Clock().Advance(10 * time.Second)
		observeTestSyncTarget(t, h, "main")
		view = observeTestDecode(t, observeTestObserveGet(t, h, "/api/v1/observe/trains/main", nil).body)
		if observeTestString(t, view, "phase") != "broken" {
			t.Errorf("broken phase = %v, want broken over failed", view["phase"])
		}
		breakage := observeTestObject(t, view, "breakage")
		if observeTestString(t, breakage, "since") != observeTestClockStart.Add(30*time.Second).Format(time.RFC3339Nano) {
			t.Errorf("breakage since = %v, want T+30s", breakage["since"])
		}
		if breakage["last_passed"] != nil {
			t.Errorf("breakage last_passed = %v, want null", breakage["last_passed"])
		}
		if failing := observeTestArray(t, breakage, "failing"); len(failing) == 0 {
			t.Errorf("breakage failing = %v, want non-empty", failing)
		}

		observeTestPauseTarget(t, h, "main", "pause during breakage")
		view = observeTestDecode(t, observeTestObserveGet(t, h, "/api/v1/observe/trains/main", nil).body)
		if observeTestString(t, view, "phase") != "paused" || view["breakage"] == nil {
			t.Errorf("paused-over-broken phase=%v breakage=%v, want paused with breakage", view["phase"], view["breakage"])
		}
		observeTestResumeTarget(t, h, "main", "still broken")
		view = observeTestDecode(t, observeTestObserveGet(t, h, "/api/v1/observe/trains/main", nil).body)
		if observeTestString(t, view, "phase") != "broken" || view["paused"] != nil {
			t.Errorf("resumed-broken phase=%v paused=%v, want broken/null", view["phase"], view["paused"])
		}
	})

	t.Run("read failure mapping", func(t *testing.T) {
		h := observeTestStart(t,
			testkit.WithConfigOverride("train.allowed-targets", []any{"main", "ghost"}),
			testkit.WithConfigOverride("train.poll-interval", "24h"),
		)
		response := observeTestObserveGet(t, h, "/api/v1/observe/trains", nil)
		observeTestRequireStatus(t, response, http.StatusOK)
		fleet := observeTestDecode(t, response.body)
		entries := observeTestArray(t, fleet, "targets")
		if len(entries) != 2 {
			t.Fatalf("fleet targets = %d, want 2", len(entries))
		}
		ghost := observeTestArrayObject(t, entries, 0)
		if observeTestString(t, ghost, "target") != "ghost" || observeTestString(t, ghost, "source") != "configured" ||
			observeTestString(t, ghost, "phase") != "unknown" {
			t.Errorf("failed fleet entry = %v", ghost)
		}
		if observeTestString(t, ghost, "head") != "" || observeTestString(t, ghost, "next_base") != "" ||
			observeTestInt(t, ghost, "cursor") != 0 || observeTestInt(t, ghost, "open_segments") != 0 ||
			observeTestInt(t, ghost, "failed_segments") != 0 || ghost["broken"] != false || ghost["paused"] != false {
			t.Errorf("failed fleet entry zero fields = %v", ghost)
		}
		if got := observeTestString(t, ghost, "observed_at"); got != "0001-01-01T00:00:00Z" {
			t.Errorf("failed fleet observed_at = %q, want zero time", got)
		}
		mainEntry := observeTestArrayObject(t, entries, 1)
		if observeTestString(t, mainEntry, "target") != "main" || observeTestString(t, mainEntry, "phase") != "idle" {
			t.Errorf("successful fleet entry = %v", mainEntry)
		}

		missing := observeTestObserveGet(t, h, "/api/v1/observe/trains/ghost", nil)
		observeTestRequireProblem(t, missing, http.StatusNotFound, "urn:merge-train:not-found")
		disallowed := observeTestObserveGet(t, h, "/api/v1/observe/trains/other", nil)
		body := observeTestRequireProblem(t, disallowed, http.StatusBadRequest, "urn:merge-train:invalid-request")
		if body["target"] != "other" {
			t.Errorf("disallowed target extension = %v, want other", body["target"])
		}
		allowed, ok := body["allowed_targets"].([]any)
		if !ok || len(allowed) != 2 || allowed[0] != "main" || allowed[1] != "ghost" {
			t.Errorf("allowed_targets = %#v, want [main ghost]", body["allowed_targets"])
		}
	})

	t.Run("all targets fail", func(t *testing.T) {
		h := observeTestStart(t,
			testkit.WithConfigOverride("train.default-target", "ghost"),
			testkit.WithConfigOverride("train.allowed-targets", []any{"ghost"}),
			testkit.WithConfigOverride("train.poll-interval", "24h"),
		)
		response := observeTestObserveGet(t, h, "/api/v1/observe/trains", nil)
		observeTestRequireProblem(t, response, http.StatusServiceUnavailable, "urn:merge-train:dependency-unavailable")
		observeTestCheckRetryAfterIfPresent(t, response)
	})

	t.Run("slash target path encoding", func(t *testing.T) {
		h := observeTestStart(t,
			testkit.WithConfigOverride("train.allowed-targets", []any{"main", "integ/*"}),
			testkit.WithConfigOverride("train.poll-interval", "24h"),
		)
		wt := h.Repo().Worktree("observe-integ")
		head := wt.Commit("integ/release-1", map[string]string{"integ/release.txt": "1\n"})
		wt.Push("integ/release-1")
		response := observeTestObserveGet(t, h, "/api/v1/observe/trains/integ~release-1", nil)
		observeTestRequireStatus(t, response, http.StatusOK)
		view := observeTestDecode(t, response.body)
		if observeTestString(t, view, "target") != "integ/release-1" ||
			observeTestString(t, view, "head") != head || observeTestString(t, view, "next_base") != head {
			t.Errorf("encoded target view = %v", view)
		}
		fleetResponse := observeTestObserveGet(t, h, "/api/v1/observe/trains", nil)
		observeTestRequireStatus(t, fleetResponse, http.StatusOK)
		entries := observeTestArray(t, observeTestDecode(t, fleetResponse.body), "targets")
		if len(entries) != 2 {
			t.Fatalf("fleet targets = %d, want 2", len(entries))
		}
		first := observeTestArrayObject(t, entries, 0)
		if observeTestString(t, first, "target") != "integ/release-1" || observeTestString(t, first, "source") != "implicit" {
			t.Errorf("implicit target fleet entry = %v", first)
		}
	})
}

// TestObserveChangesContract checks change pagination, long polling, cursor expiry passthrough and error mapping over L2 HTTP.
func TestObserveChangesContract(t *testing.T) {
	t.Run("pagination and event projection", func(t *testing.T) {
		h := observeTestStart(t,
			testkit.WithConfigOverride("observe.page-size", 2),
			testkit.WithConfigOverride("train.allowed-targets", []any{"main", "ghost"}),
			testkit.WithConfigOverride("train.poll-interval", "24h"),
		)
		observeTestRegisterTarget(t, h, "main")
		observeTestRequireUnsupportedAccept(t, h, "/api/v1/observe/trains/main/changes")
		initial := observeTestObserveGet(t, h, "/api/v1/observe/trains/main/changes", nil)
		observeTestRequireStatus(t, initial, http.StatusOK)
		observeTestRequireJSONHeaders(t, initial, "application/json; charset=utf-8")
		initialPage := observeTestDecode(t, initial.body)
		if observeTestInt(t, initialPage, "cursor") != 0 || observeTestInt(t, initialPage, "next_cursor") != 0 ||
			observeTestField(t, initialPage, "has_more") != false {
			t.Errorf("initial empty page = %v", initialPage)
		}
		if events := observeTestArray(t, initialPage, "events"); len(events) != 0 {
			t.Errorf("initial events = %v, want empty array", events)
		}
		if initialPage["unsupported_event_id"] != nil || initialPage["event_schema"] != nil {
			t.Errorf("initial unsupported fields = %v/%v, want null/null", initialPage["unsupported_event_id"], initialPage["event_schema"])
		}
		if observeTestString(t, initialPage, "supported_schema") != "merge-train.observe.event/v1" {
			t.Errorf("supported_schema = %v", initialPage["supported_schema"])
		}

		base := h.Repo().Head("main")
		branch, head := observeTestPushSegment(t, h, "changes-seg", "main", "changes", map[string]string{"changes.txt": "1\n"})
		submitted := observeTestSubmit(t, h, "main", branch, head, base, "", "")
		if observeTestInt(t, submitted, "cursor") <= 0 {
			t.Fatalf("submit cursor = %v", submitted["cursor"])
		}
		h.Clock().Advance(time.Second)
		observeTestPauseTarget(t, h, "main", "pause for changes")
		h.Clock().Advance(time.Second)
		observeTestResumeTarget(t, h, "main", "resume for changes")
		latestCursor := observeTestRegisterTarget(t, h, "main")
		latest := observeTestInt(t, latestCursor, "cursor")
		if latest < 3 {
			t.Fatalf("latest cursor = %d, want at least 3", latest)
		}

		noCursor := observeTestObserveGet(t, h, "/api/v1/observe/trains/main/changes", nil)
		observeTestRequireStatus(t, noCursor, http.StatusOK)
		page := observeTestDecode(t, noCursor.body)
		if observeTestInt(t, page, "cursor") != latest || observeTestInt(t, page, "next_cursor") != latest ||
			len(observeTestArray(t, page, "events")) != 0 {
			t.Errorf("omitted cursor page = %v, want empty page at latest %d", page, latest)
		}

		first := observeTestObserveGet(t, h, "/api/v1/observe/trains/main/changes?cursor=0", nil)
		observeTestRequireStatus(t, first, http.StatusOK)
		observeTestRequireJSONHeaders(t, first, "application/json; charset=utf-8")
		firstPage := observeTestDecode(t, first.body)
		events := observeTestArray(t, firstPage, "events")
		if len(events) != 2 {
			t.Fatalf("first page events = %d, want page-size 2", len(events))
		}
		if observeTestField(t, firstPage, "has_more") != true {
			t.Errorf("first page has_more = %v, want true", firstPage["has_more"])
		}
		firstEvent := observeTestArrayObject(t, events, 0)
		secondEvent := observeTestArrayObject(t, events, 1)
		firstID := observeTestInt(t, firstEvent, "cursor")
		secondID := observeTestInt(t, secondEvent, "cursor")
		if firstID != 1 || secondID != 2 || observeTestInt(t, firstPage, "cursor") != 0 ||
			observeTestInt(t, firstPage, "next_cursor") != secondID {
			t.Errorf("first page cursors = %v, want 1,2 next 2", firstPage)
		}
		if got := first.header.Get("X-Observe-Cursor"); got != fmt.Sprintf("%d", secondID) {
			t.Errorf("X-Observe-Cursor = %q, want %d", got, secondID)
		}
		if observeTestString(t, firstEvent, "schema") != "merge-train.observe.event/v1" ||
			observeTestString(t, firstEvent, "type") != "segment_accepted" ||
			observeTestString(t, firstEvent, "target") != "main" ||
			observeTestInt(t, firstEvent, "segment_id") != observeTestInt(t, submitted, "segment_id") ||
			observeTestField(t, firstEvent, "known") != true {
			t.Errorf("segment_accepted change = %v", firstEvent)
		}
		payload := observeTestObject(t, firstEvent, "payload")
		if observeTestInt(t, payload, "schema_version") != 1 || observeTestString(t, payload, "branch") != branch ||
			observeTestString(t, payload, "head") != head || observeTestString(t, payload, "base") != base {
			t.Errorf("segment_accepted payload = %v", payload)
		}
		if observeTestString(t, secondEvent, "type") != "target_paused" || secondEvent["segment_id"] != nil ||
			observeTestField(t, secondEvent, "known") != true {
			t.Errorf("target_paused change = %v", secondEvent)
		}
		pausedPayload := observeTestObject(t, secondEvent, "payload")
		if observeTestString(t, pausedPayload, "reason") != "pause for changes" ||
			observeTestString(t, pausedPayload, "requested_by") != "ops" ||
			observeTestInt(t, pausedPayload, "schema_version") != 1 {
			t.Errorf("target_paused payload = %v", pausedPayload)
		}

		second := observeTestObserveGet(t, h, fmt.Sprintf("/api/v1/observe/trains/main/changes?cursor=%d", secondID), nil)
		observeTestRequireStatus(t, second, http.StatusOK)
		secondPage := observeTestDecode(t, second.body)
		secondEvents := observeTestArray(t, secondPage, "events")
		if len(secondEvents) != 1 || observeTestInt(t, observeTestArrayObject(t, secondEvents, 0), "cursor") != 3 ||
			observeTestString(t, observeTestArrayObject(t, secondEvents, 0), "type") != "target_resumed" {
			t.Errorf("second page = %v, want single target_resumed event", secondPage)
		}
		if observeTestField(t, secondPage, "has_more") != false || observeTestInt(t, secondPage, "next_cursor") != 3 {
			t.Errorf("second page has_more/next = %v/%v", secondPage["has_more"], secondPage["next_cursor"])
		}
		if got := second.header.Get("X-Observe-Cursor"); got != "3" {
			t.Errorf("second X-Observe-Cursor = %q, want 3", got)
		}

		invalidCursor := observeTestObserveGet(t, h, fmt.Sprintf("/api/v1/observe/trains/main/changes?cursor=%d", latest+1), nil)
		body := observeTestRequireProblem(t, invalidCursor, http.StatusBadRequest, "urn:merge-train:invalid-request")
		if observeTestInt(t, body, "latest_cursor") != latest {
			t.Errorf("out-of-range cursor latest_cursor = %v, want %d", body["latest_cursor"], latest)
		}
		badCursor := observeTestObserveGet(t, h, "/api/v1/observe/trains/main/changes?cursor=-1", nil)
		body = observeTestRequireProblem(t, badCursor, http.StatusBadRequest, "urn:merge-train:invalid-request")
		if body["field"] != "cursor" {
			t.Errorf("bad cursor field = %v, want cursor", body["field"])
		}
		badWait := observeTestObserveGet(t, h, "/api/v1/observe/trains/main/changes?cursor=0&wait=31", nil)
		body = observeTestRequireProblem(t, badWait, http.StatusBadRequest, "urn:merge-train:invalid-request")
		if body["field"] != "wait" {
			t.Errorf("bad wait field = %v, want wait", body["field"])
		}
		nonNumericWait := observeTestObserveGet(t, h, "/api/v1/observe/trains/main/changes?cursor=0&wait=soon", nil)
		observeTestRequireProblem(t, nonNumericWait, http.StatusBadRequest, "urn:merge-train:invalid-request")
		missing := observeTestObserveGet(t, h, "/api/v1/observe/trains/ghost/changes?cursor=0", nil)
		observeTestRequireProblem(t, missing, http.StatusNotFound, "urn:merge-train:not-found")
	})

	t.Run("long poll wakes on event and times out with clock", func(t *testing.T) {
		h := observeTestStart(t,
			testkit.WithConfigOverride("observe.page-size", 200),
			testkit.WithConfigOverride("train.poll-interval", "24h"),
		)
		observeTestRegisterTarget(t, h, "main")

		eventResult, _ := perfStartRequest(t, h, http.MethodGet,
			"/api/v1/observe/trains/main/changes?cursor=0&wait=30", "")
		perfWaitForLongPollWait(t, eventResult)
		perfAssertNotReturned(t, eventResult, "before the wake event is committed")
		observeTestPauseTarget(t, h, "main", "wake long poll")
		gotEvent := perfAwaitResult(t, eventResult)
		eventResponse := observeTestResponse{status: gotEvent.resp.status, header: gotEvent.resp.header, body: gotEvent.resp.body}
		observeTestRequireStatus(t, eventResponse, http.StatusOK)
		page := observeTestDecode(t, eventResponse.body)
		events := observeTestArray(t, page, "events")
		if len(events) != 1 || observeTestString(t, observeTestArrayObject(t, events, 0), "type") != "target_paused" {
			t.Errorf("woken long poll events = %v, want target_paused", events)
		}
		if observeTestInt(t, page, "next_cursor") != 1 || observeTestInt(t, page, "cursor") != 0 {
			t.Errorf("woken page cursors = %v", page)
		}

		timeoutResult, _ := perfStartRequest(t, h, http.MethodGet,
			"/api/v1/observe/trains/main/changes?cursor=1&wait=5", "")
		perfWaitForLongPollWait(t, timeoutResult)
		perfAssertNotReturned(t, timeoutResult, "after entering the 5 second wait")
		h.Clock().Advance(4 * time.Second)
		perfAssertNotReturned(t, timeoutResult, "before the 5 second wait boundary")
		h.Clock().Advance(time.Second)
		gotTimeout := perfAwaitResult(t, timeoutResult)
		timed := observeTestResponse{status: gotTimeout.resp.status, header: gotTimeout.resp.header, body: gotTimeout.resp.body}
		observeTestRequireStatus(t, timed, http.StatusOK)
		page = observeTestDecode(t, timed.body)
		if observeTestInt(t, page, "cursor") != 1 || observeTestInt(t, page, "next_cursor") != 1 ||
			len(observeTestArray(t, page, "events")) != 0 || observeTestField(t, page, "has_more") != false {
			t.Errorf("timed-out page = %v, want empty page at cursor 1", page)
		}
		if got := timed.header.Get("X-Observe-Cursor"); got != "1" {
			t.Errorf("timed-out X-Observe-Cursor = %q, want 1", got)
		}
		var (
			metricsBody string
			waitCount   float64
			waitSum     float64
			waitSumSeen bool
		)
		h.Eventually(testkit.HangTimeout, func() bool {
			metricsResponse := observeTestObserveGet(t, h, "/api/v1/observe/metrics", map[string]string{"Accept": observeTestAcceptV1})
			observeTestRequireStatus(t, metricsResponse, http.StatusOK)
			metricsBody = string(metricsResponse.body)
			waitCount = 0
			waitSum = 0
			waitSumSeen = false
			for _, line := range strings.Split(metricsBody, "\n") {
				switch {
				case strings.HasPrefix(line, "merge_train_events_wait_seconds_count{operation=\"observe.changes\"} "):
					waitCount = observeTestFloatValue(t, json.Number(strings.TrimSpace(strings.TrimPrefix(line, "merge_train_events_wait_seconds_count{operation=\"observe.changes\"} "))))
				case strings.HasPrefix(line, "merge_train_events_wait_seconds_sum{operation=\"observe.changes\"} "):
					waitSum = observeTestFloatValue(t, json.Number(strings.TrimSpace(strings.TrimPrefix(line, "merge_train_events_wait_seconds_sum{operation=\"observe.changes\"} "))))
					waitSumSeen = true
				}
			}
			return waitCount >= 2 && waitSumSeen
		})
		if waitSum != 5 {
			t.Errorf("observe.changes wait sum = %v, want 5\n%s", waitSum, metricsBody)
		}
	})

	t.Run("cursor expired passthrough", func(t *testing.T) {
		retention := 30 * 24 * time.Hour
		h := observeTestStart(t,
			testkit.WithConfigOverride("train.poll-interval", "10000h"),
			testkit.WithConfigOverride("train.cleanup-interval", time.Minute),
			testkit.WithConfigOverride("train.history-retention", retention),
			testkit.WithConfigOverride("train.event-retention", retention),
		)
		observeTestRegisterTarget(t, h, "main")
		observeTestPauseTarget(t, h, "main", "old pause")
		observeTestResumeTarget(t, h, "main", "old resume")

		h.Clock().Advance(retention + 24*time.Hour)
		observeTestPauseTarget(t, h, "main", "new pause")
		observeTestResumeTarget(t, h, "main", "new resume")
		h.WaitCleanup()

		view := observeTestDecode(t, observeTestObserveGet(t, h, "/api/v1/observe/trains/main", nil).body)
		latest := observeTestInt(t, view, "cursor")
		if latest != 4 {
			t.Fatalf("latest cursor after cleanup = %d, want 4", latest)
		}
		expired := observeTestObserveGet(t, h, "/api/v1/observe/trains/main/changes?cursor=0", nil)
		body := observeTestRequireProblem(t, expired, http.StatusGone, "urn:merge-train:cursor-expired")
		if got := observeTestInt(t, body, "oldest_supported_cursor"); got != 2 {
			t.Errorf("oldest_supported_cursor = %d, want 2", got)
		}
		if got := observeTestInt(t, body, "latest_cursor"); got != latest {
			t.Errorf("latest_cursor = %d, want %d", got, latest)
		}
		boundary := observeTestObserveGet(t, h, "/api/v1/observe/trains/main/changes?cursor=2", nil)
		observeTestRequireStatus(t, boundary, http.StatusOK)
		page := observeTestDecode(t, boundary.body)
		events := observeTestArray(t, page, "events")
		if len(events) != 2 || observeTestInt(t, observeTestArrayObject(t, events, 0), "cursor") != 3 ||
			observeTestInt(t, observeTestArrayObject(t, events, 1), "cursor") != 4 {
			t.Errorf("boundary page events = %v, want cursors 3 and 4", events)
		}
	})

	t.Run("second target first event is not cursor-expired", func(t *testing.T) {
		h := observeTestStart(t,
			testkit.WithConfigOverride("train.allowed-targets", []any{"main", "integ/*"}),
			testkit.WithConfigOverride("train.poll-interval", "24h"),
		)
		observeTestRegisterTarget(t, h, "main")
		observeTestPauseTarget(t, h, "main", "old pause")
		observeTestResumeTarget(t, h, "main", "old resume")

		wt := h.Repo().Worktree("observe-second-target")
		base := wt.Commit("integ/release-1", map[string]string{"integ.txt": "1\n"})
		wt.Push("integ/release-1")
		secondStatus := observeTestRegisterTarget(t, h, "integ~release-1")
		if got := observeTestInt(t, secondStatus, "cursor"); got != 0 {
			t.Fatalf("second target status cursor = %d, want 0", got)
		}

		branch := "train/integ/release-1/seg"
		head := wt.Commit(branch, map[string]string{"seg.txt": "1\n"})
		wt.Push(branch)
		submitted := observeTestSubmit(t, h, "integ/release-1", branch, head, base, "", "")
		latest := observeTestInt(t, submitted, "cursor")
		if latest != 3 {
			t.Fatalf("second target submit cursor = %d, want 3", latest)
		}

		response := observeTestObserveGet(t, h, "/api/v1/observe/trains/"+observeTestObserveTarget("integ/release-1")+"/changes?cursor=0", nil)
		observeTestRequireStatus(t, response, http.StatusOK)
		page := observeTestDecode(t, response.body)
		events := observeTestArray(t, page, "events")
		if len(events) != 1 || observeTestInt(t, observeTestArrayObject(t, events, 0), "cursor") != latest {
			t.Errorf("second target changes events = %v, want one event at cursor %d", events, latest)
		}
		if observeTestInt(t, page, "cursor") != 0 || observeTestInt(t, page, "next_cursor") != latest || observeTestField(t, page, "has_more") != false {
			t.Errorf("second target changes page = %v, want next cursor %d", page, latest)
		}
	})

	t.Run("cleanup gap before next event is not cursor-expired", func(t *testing.T) {
		retention := 30 * 24 * time.Hour
		h := observeTestStart(t,
			testkit.WithConfigOverride("train.allowed-targets", []any{"main", "integ/*"}),
			testkit.WithConfigOverride("train.poll-interval", "24h"),
			testkit.WithConfigOverride("train.cleanup-interval", time.Minute),
			testkit.WithConfigOverride("train.history-retention", retention),
			testkit.WithConfigOverride("train.event-retention", retention),
		)
		observeTestRegisterTarget(t, h, "main")
		wt := h.Repo().Worktree("observe-cleanup-gap")
		wt.Commit("integ/release-1", map[string]string{"integ.txt": "1\n"})
		wt.Push("integ/release-1")
		observeTestRegisterTarget(t, h, "integ~release-1")

		observeTestPauseTarget(t, h, "main", "old main pause")
		observeTestResumeTarget(t, h, "main", "old main resume")
		observeTestPauseTarget(t, h, "integ~release-1", "old integ pause")
		observeTestResumeTarget(t, h, "integ~release-1", "old integ resume")

		h.Clock().Advance(retention + 24*time.Hour)
		observeTestPauseTarget(t, h, "main", "new main pause")
		h.WaitCleanup()

		response := observeTestObserveGet(t, h, "/api/v1/observe/trains/main/changes?cursor=2", nil)
		observeTestRequireStatus(t, response, http.StatusOK)
		page := observeTestDecode(t, response.body)
		events := observeTestArray(t, page, "events")
		if len(events) != 1 || observeTestInt(t, observeTestArrayObject(t, events, 0), "cursor") != 5 {
			t.Errorf("post-cleanup changes events = %v, want one event at cursor 5", events)
		}
		if observeTestInt(t, page, "next_cursor") != 5 || observeTestField(t, page, "has_more") != false {
			t.Errorf("post-cleanup changes page = %v, want next cursor 5", page)
		}

		expired := observeTestObserveGet(t, h, "/api/v1/observe/trains/main/changes?cursor=1", nil)
		body := observeTestRequireProblem(t, expired, http.StatusGone, "urn:merge-train:cursor-expired")
		if got := observeTestInt(t, body, "oldest_supported_cursor"); got != 2 {
			t.Errorf("oldest_supported_cursor = %d, want 2", got)
		}
		if got := observeTestInt(t, body, "latest_cursor"); got != 5 {
			t.Errorf("latest_cursor = %d, want 5", got)
		}
	})
}

func observeTestParseTime(t *testing.T, value any) time.Time {
	t.Helper()
	text, ok := value.(string)
	if !ok {
		t.Fatalf("time value %#v is not a string", value)
	}
	parsed, err := time.Parse(time.RFC3339Nano, text)
	if err != nil {
		t.Fatalf("parsing time %q: %v", text, err)
	}
	return parsed
}

func observeTestFindTargetReport(t *testing.T, view map[string]any, target string) map[string]any {
	t.Helper()
	for _, item := range observeTestArray(t, view, "targets") {
		report := item.(map[string]any)
		if observeTestString(t, report, "target") == target {
			return report
		}
	}
	t.Fatalf("target report %q not found in %v", target, view)
	return nil
}

func observeTestHistogramLabels(t *testing.T, object map[string]any) map[string]string {
	t.Helper()
	raw := observeTestObject(t, object, "labels")
	out := make(map[string]string, len(raw))
	for key, value := range raw {
		text, ok := value.(string)
		if !ok {
			t.Fatalf("histogram label %s = %#v, want string", key, value)
		}
		out[key] = text
	}
	return out
}

func observeTestReportHistogram(t *testing.T, targetReport map[string]any, name string, labels map[string]string) map[string]any {
	t.Helper()
	performance := observeTestObject(t, targetReport, "performance")
	for _, item := range observeTestArray(t, performance, "histograms") {
		histogram := item.(map[string]any)
		if observeTestString(t, histogram, "name") != name {
			continue
		}
		got := observeTestHistogramLabels(t, histogram)
		if len(got) != len(labels) {
			continue
		}
		matches := true
		for key, value := range labels {
			if got[key] != value {
				matches = false
				break
			}
		}
		if matches {
			return histogram
		}
	}
	t.Fatalf("histogram %s %v not found in target report %v", name, labels, targetReport)
	return nil
}

func observeTestHistogramCounts(t *testing.T, histogram map[string]any) []uint64 {
	t.Helper()
	raw := observeTestArray(t, histogram, "counts")
	out := make([]uint64, len(raw))
	for i, item := range raw {
		value := observeTestIntValue(t, item)
		if value < 0 {
			t.Fatalf("histogram count %d is negative: %d", i, value)
		}
		out[i] = uint64(value)
	}
	return out
}

func observeTestHistogramBounds(t *testing.T, histogram map[string]any) []float64 {
	t.Helper()
	raw := observeTestArray(t, histogram, "bounds")
	out := make([]float64, len(raw))
	for i, item := range raw {
		out[i] = observeTestFloatValue(t, item)
	}
	return out
}

func observeTestRequireUint64s(t *testing.T, got, want []uint64, context string) {
	t.Helper()
	if len(got) != len(want) {
		t.Errorf("%s counts length = %d, want %d (%v vs %v)", context, len(got), len(want), got, want)
		return
	}
	for i := range want {
		if got[i] != want[i] {
			t.Errorf("%s counts = %v, want %v", context, got, want)
			return
		}
	}
}

// TestObserveReportContract checks single and fleet report aggregation, weighted rates, medians, breakages and since bounds.
func TestObserveReportContract(t *testing.T) {
	start := observeTestClockStart
	h := observeTestStart(t,
		testkit.WithConfigOverride("train.allowed-targets", []any{"main", "release"}),
		testkit.WithConfigOverride("train.poll-interval", "24h"),
		testkit.WithConfigOverride("train.failure-timeout", "24h"),
	)
	h.GitHub().SetProtection("main", testkit.RequiredCheck{Context: "unit", AppID: 1})
	mainBase := h.Repo().Head("main")
	observeTestRegisterTarget(t, h, "main")

	branch1, head1 := observeTestPushSegment(t, h, "report-seg1", "main", "one", map[string]string{"one.txt": "1\n"})
	submit1 := observeTestSubmitWithTag(t, h, "main", branch1, head1, mainBase, "", "", "observe-report-seg1")
	id1 := observeTestInt(t, submit1, "segment_id")
	h.Clock().Advance(10 * time.Second)
	observeTestSyncTarget(t, h, "main")
	pr1 := observeTestCheckPR(t, h, "main", id1)
	observeTestSetWorkflowRun(t, h, 101, 501, pr1, head1, "success", 1,
		start.Add(15*time.Second), start.Add(45*time.Second))
	observeTestSetCheckRun(t, h, 201, 501, head1, "success",
		start.Add(17*time.Second), start.Add(45*time.Second))
	h.Clock().Advance(50 * time.Second)

	observeTestSyncTarget(t, h, "main")
	landed := observeTestDecode(t, observeTestObserveGet(t, h, "/api/v1/observe/trains/main", nil).body)
	if segments := observeTestArray(t, landed, "segments"); len(segments) != 0 {
		t.Fatalf("segments after first landing = %d, want 0", len(segments))
	}
	if observeTestString(t, landed, "head") != head1 || observeTestString(t, landed, "next_base") != head1 {
		t.Fatalf("view after first landing head=%v next_base=%v, want %s", landed["head"], landed["next_base"], head1)
	}

	h.Clock().Advance(60 * time.Second)
	branch2, head2 := observeTestPushSegment(t, h, "report-seg2", "main", "two", map[string]string{"two.txt": "2\n"})
	submit2 := observeTestSubmitWithTag(t, h, "main", branch2, head2, head1, "", "", "observe-report-seg2")
	id2 := observeTestInt(t, submit2, "segment_id")
	h.Clock().Advance(10 * time.Second)
	observeTestSyncTarget(t, h, "main")
	pr2 := observeTestCheckPR(t, h, "main", id2)
	observeTestSetWorkflowRun(t, h, 102, 502, pr2, head2, "failure", 1,
		start.Add(135*time.Second), start.Add(145*time.Second))
	observeTestSetCheckRun(t, h, 202, 502, head2, "failure",
		start.Add(136*time.Second), start.Add(145*time.Second))
	h.Clock().Advance(20 * time.Second)
	observeTestSyncTarget(t, h, "main")
	failedView := observeTestDecode(t, observeTestObserveGet(t, h, "/api/v1/observe/trains/main", nil).body)
	if observeTestString(t, failedView, "phase") != "failed" {
		t.Fatalf("phase after first failed check = %v, want failed", failedView["phase"])
	}

	observeTestRetry(t, h, id2)
	observeTestSetWorkflowRun(t, h, 102, 502, pr2, head2, "success", 2,
		start.Add(160*time.Second), start.Add(190*time.Second))
	observeTestSetCheckRun(t, h, 203, 502, head2, "success",
		start.Add(161*time.Second), start.Add(190*time.Second))
	h.Clock().Advance(50 * time.Second)
	observeTestSyncTarget(t, h, "main")
	landed = observeTestDecode(t, observeTestObserveGet(t, h, "/api/v1/observe/trains/main", nil).body)
	if observeTestString(t, landed, "head") != head2 || len(observeTestArray(t, landed, "segments")) != 0 {
		t.Fatalf("view after retry landing = %v, want head %s and empty segments", landed, head2)
	}

	h.Clock().Advance(10 * time.Second)
	branch3, head3 := observeTestPushSegment(t, h, "report-seg3", "main", "three", map[string]string{"three.txt": "3\n"})
	submit3 := observeTestSubmitWithTag(t, h, "main", branch3, head3, head2, "", "", "observe-report-seg3")
	id3 := observeTestInt(t, submit3, "segment_id")
	h.Clock().Advance(10 * time.Second)
	canceled := observeTestCancel(t, h, id3, "superseded by test")
	voided := observeTestArray(t, canceled, "voided_segments")
	if len(voided) != 1 || observeTestIntValue(t, voided[0]) != id3 {
		t.Errorf("cancel voided segments = %v, want [%d]", voided, id3)
	}

	h.Clock().Advance(10 * time.Second)
	observeTestSetCheckRun(t, h, 204, 502, head2, "failure",
		start.Add(230*time.Second), start.Add(230*time.Second))
	observeTestSyncTarget(t, h, "main")
	brokenView := observeTestDecode(t, observeTestObserveGet(t, h, "/api/v1/observe/trains/main", nil).body)
	if observeTestString(t, brokenView, "phase") != "broken" {
		t.Fatalf("phase after opening target breakage = %v, want broken", brokenView["phase"])
	}

	h.Clock().Advance(10 * time.Second)
	branchFix, headFix := observeTestPushSegment(t, h, "report-fix", "main", "fix", map[string]string{"fix.txt": "fixed\n"})
	submitFix := observeTestSubmitWithTag(t, h, "main", branchFix, headFix, head2, "urgent", "fix breakage", "observe-report-fix")
	idFix := observeTestInt(t, submitFix, "segment_id")
	if observeTestString(t, submitFix, "state") != "accepted" {
		t.Fatalf("urgent submit response = %v", submitFix)
	}
	h.Clock().Advance(10 * time.Second)
	observeTestSyncTarget(t, h, "main")
	prFix := observeTestCheckPR(t, h, "main", idFix)
	observeTestSetWorkflowRun(t, h, 103, 503, prFix, headFix, "success", 1,
		start.Add(255*time.Second), start.Add(265*time.Second))
	observeTestSetCheckRun(t, h, 205, 503, headFix, "success",
		start.Add(256*time.Second), start.Add(265*time.Second))
	h.Clock().Advance(30 * time.Second)
	observeTestSyncTarget(t, h, "main")
	healthy := observeTestDecode(t, observeTestObserveGet(t, h, "/api/v1/observe/trains/main", nil).body)
	if healthy["breakage"] != nil || observeTestString(t, healthy, "head") != headFix {
		t.Fatalf("view after urgent fix = %v, want closed breakage and head %s", healthy, headFix)
	}

	releaseWT := h.Repo().Worktree("report-release")
	releaseHead := releaseWT.Commit("release", map[string]string{"release.txt": "release\n"})
	releaseWT.Push("release")
	h.GitHub().SetProtection("release", testkit.RequiredCheck{Context: "unit", AppID: 1})
	observeTestRegisterTarget(t, h, "release")
	h.Clock().Advance(20 * time.Second)
	releaseBranch := "train/release/one"
	releaseSegHead := releaseWT.Commit(releaseBranch, map[string]string{"rel.txt": "rel\n"})
	releaseWT.Push(releaseBranch)
	releaseSubmit := observeTestSubmitWithTag(t, h, "release", releaseBranch, releaseSegHead, releaseHead, "", "", "observe-report-release")
	releaseID := observeTestInt(t, releaseSubmit, "segment_id")
	h.Clock().Advance(10 * time.Second)
	observeTestSyncTarget(t, h, "release")
	releasePR := observeTestCheckPR(t, h, "release", releaseID)
	observeTestSetWorkflowRun(t, h, 104, 504, releasePR, releaseSegHead, "success", 1,
		start.Add(320*time.Second), start.Add(350*time.Second))
	observeTestSetCheckRun(t, h, 206, 504, releaseSegHead, "success",
		start.Add(321*time.Second), start.Add(350*time.Second))
	h.Clock().Advance(90 * time.Second)
	observeTestSyncTarget(t, h, "release")

	reportResponse := observeTestObserveGet(t, h, "/api/v1/observe/report", nil)
	observeTestRequireStatus(t, reportResponse, http.StatusOK)
	observeTestRequireJSONHeaders(t, reportResponse, "application/json; charset=utf-8")
	view := observeTestDecode(t, reportResponse.body)
	if observeTestString(t, view, "schema") != "merge-train.observe.report/v1" {
		t.Errorf("report schema = %v", view["schema"])
	}
	now := start.Add(400 * time.Second)
	if got := observeTestParseTime(t, observeTestField(t, view, "from")); !got.Equal(now.Add(-24 * time.Hour)) {
		t.Errorf("report from = %s, want %s", got, now.Add(-24*time.Hour))
	}
	if got := observeTestParseTime(t, observeTestField(t, view, "to")); !got.Equal(now) {
		t.Errorf("report to = %s, want %s", got, now)
	}
	targets := observeTestArray(t, view, "targets")
	if len(targets) != 2 {
		t.Fatalf("report targets = %d, want 2", len(targets))
	}
	if observeTestString(t, observeTestArrayObject(t, targets, 0), "target") != "main" ||
		observeTestString(t, observeTestArrayObject(t, targets, 1), "target") != "release" {
		t.Errorf("report target order = %v", targets)
	}

	mainReport := observeTestFindTargetReport(t, view, "main")
	mainLanded := observeTestArray(t, mainReport, "landed")
	if len(mainLanded) != 3 {
		t.Fatalf("main landed = %d, want 3", len(mainLanded))
	}
	wantDurations := map[int64]int64{id1: 60, id2: 80, idFix: 40}
	wantTags := map[int64]string{id1: "observe-report-seg1", id2: "observe-report-seg2", idFix: "observe-report-fix"}
	for _, item := range mainLanded {
		landedItem := item.(map[string]any)
		id := observeTestInt(t, landedItem, "segment_id")
		want, ok := wantDurations[id]
		if !ok {
			t.Errorf("unexpected landed segment %d", id)
			continue
		}
		if got := observeTestInt(t, landedItem, "duration_seconds"); got != want {
			t.Errorf("landed segment %d duration = %d, want %d", id, got, want)
		}
		if got := observeTestString(t, landedItem, "tag"); got != wantTags[id] {
			t.Errorf("landed segment %d tag = %q, want %q", id, got, wantTags[id])
		}
		delete(wantDurations, id)
	}
	if len(wantDurations) != 0 {
		t.Errorf("missing landed segments: %v", wantDurations)
	}
	mainVoided := observeTestArray(t, mainReport, "voided")
	if len(mainVoided) != 1 {
		t.Fatalf("main voided = %d, want 1", len(mainVoided))
	}
	voidedItem := observeTestArrayObject(t, mainVoided, 0)
	if observeTestInt(t, voidedItem, "segment_id") != id3 || observeTestString(t, voidedItem, "reason") != "cancelled" ||
		observeTestString(t, voidedItem, "reason_detail") != "superseded by test" ||
		!observeTestParseTime(t, observeTestField(t, voidedItem, "voided_at")).Equal(start.Add(220*time.Second)) {
		t.Errorf("main voided item = %v", voidedItem)
	}
	if got := observeTestString(t, voidedItem, "tag"); got != "observe-report-seg3" {
		t.Errorf("main voided tag = %q, want %q", got, "observe-report-seg3")
	}
	mainChecks := observeTestObject(t, mainReport, "checks")
	if observeTestInt(t, mainChecks, "runs") != 4 || observeTestInt(t, mainChecks, "passed") != 3 ||
		observeTestInt(t, mainChecks, "failed") != 1 || observeTestInt(t, mainChecks, "median_run_seconds") != 20 {
		t.Errorf("main checks = %v, want runs 4 passed 3 failed 1 median 20", mainChecks)
	}
	mainRates := observeTestObject(t, mainReport, "rates")
	if ratio := observeTestFloat(t, mainRates, "first_pass"); ratio < 0.666666 || ratio > 0.666667 {
		t.Errorf("main first_pass = %v, want 2/3", mainRates["first_pass"])
	}
	if observeTestInt(t, mainRates, "first_pass_numerator") != 2 ||
		observeTestInt(t, mainRates, "first_pass_denominator") != 3 ||
		observeTestInt(t, mainRates, "median_time_to_land_seconds") != 60 {
		t.Errorf("main rates = %v, want 2/3 and median 60", mainRates)
	}
	mainBreakages := observeTestArray(t, mainReport, "breakages")
	if len(mainBreakages) != 1 {
		t.Fatalf("main breakages = %d, want 1", len(mainBreakages))
	}
	breakageItem := observeTestArrayObject(t, mainBreakages, 0)
	if !observeTestParseTime(t, observeTestField(t, breakageItem, "since")).Equal(start.Add(230*time.Second)) ||
		!observeTestParseTime(t, observeTestField(t, breakageItem, "closed_at")).Equal(start.Add(280*time.Second)) {
		t.Errorf("main breakage = %v, want since T+230s closed T+280s", breakageItem)
	}
	if failing := observeTestArray(t, breakageItem, "failing"); len(failing) == 0 ||
		observeTestString(t, observeTestArrayObject(t, failing, 0), "check") != "unit" {
		t.Errorf("main breakage failing = %v", breakageItem["failing"])
	}
	if observeTestInt(t, mainReport, "retries") != 1 || observeTestInt(t, mainReport, "urgent_inserts") != 1 {
		t.Errorf("main retries/urgent = %v/%v, want 1/1", mainReport["retries"], mainReport["urgent_inserts"])
	}
	mainHasMore := observeTestObject(t, mainReport, "has_more")
	if mainHasMore["landed"] != false || mainHasMore["voided"] != false || mainHasMore["breakages"] != false {
		t.Errorf("main has_more = %v, want all false", mainHasMore)
	}

	checkRunPassed := observeTestReportHistogram(t, mainReport, "merge_train_check_run_duration_seconds", map[string]string{"result": "passed"})
	observeTestRequireUint64s(t, observeTestHistogramCounts(t, checkRunPassed),
		[]uint64{0, 1, 3, 3, 3, 3, 3, 3, 3, 3, 3, 3}, "check_run passed")
	if observeTestFloat(t, checkRunPassed, "sum_seconds") != 70 || observeTestInt(t, checkRunPassed, "count") != 3 {
		t.Errorf("check_run passed sum/count = %v/%v, want 70/3", checkRunPassed["sum_seconds"], checkRunPassed["count"])
	}
	checkRunFailed := observeTestReportHistogram(t, mainReport, "merge_train_check_run_duration_seconds", map[string]string{"result": "failed"})
	observeTestRequireUint64s(t, observeTestHistogramCounts(t, checkRunFailed),
		[]uint64{0, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1}, "check_run failed")
	if observeTestFloat(t, checkRunFailed, "sum_seconds") != 10 || observeTestInt(t, checkRunFailed, "count") != 1 {
		t.Errorf("check_run failed sum/count = %v/%v, want 10/1", checkRunFailed["sum_seconds"], checkRunFailed["count"])
	}
	checkPassed := observeTestReportHistogram(t, mainReport, "merge_train_check_duration_seconds", map[string]string{"result": "passed"})
	if observeTestFloat(t, checkPassed, "sum_seconds") != 66 || observeTestInt(t, checkPassed, "count") != 3 {
		t.Errorf("check passed sum/count = %v/%v, want 66/3", checkPassed["sum_seconds"], checkPassed["count"])
	}
	checkFailed := observeTestReportHistogram(t, mainReport, "merge_train_check_duration_seconds", map[string]string{"result": "failed"})
	if observeTestFloat(t, checkFailed, "sum_seconds") != 9 || observeTestInt(t, checkFailed, "count") != 1 {
		t.Errorf("check failed sum/count = %v/%v, want 9/1", checkFailed["sum_seconds"], checkFailed["count"])
	}
	checkWaitSeg := observeTestReportHistogram(t, mainReport, "merge_train_check_wait_seconds", map[string]string{"kind": "segment"})
	observeTestRequireUint64s(t, observeTestHistogramCounts(t, checkWaitSeg),
		[]uint64{0, 0, 2, 2, 2, 2, 2, 2, 2, 2}, "check_wait segment")
	if observeTestFloat(t, checkWaitSeg, "sum_seconds") != 30 || observeTestInt(t, checkWaitSeg, "count") != 2 {
		t.Errorf("check_wait segment sum/count = %v/%v, want 30/2", checkWaitSeg["sum_seconds"], checkWaitSeg["count"])
	}
	checkWaitUrgent := observeTestReportHistogram(t, mainReport, "merge_train_check_wait_seconds", map[string]string{"kind": "urgent"})
	if observeTestFloat(t, checkWaitUrgent, "sum_seconds") != 15 || observeTestInt(t, checkWaitUrgent, "count") != 1 {
		t.Errorf("check_wait urgent sum/count = %v/%v, want 15/1", checkWaitUrgent["sum_seconds"], checkWaitUrgent["count"])
	}
	segmentLanded := observeTestReportHistogram(t, mainReport, "merge_train_segment_duration_seconds", map[string]string{"kind": "segment", "outcome": "landed"})
	observeTestRequireUint64s(t, observeTestHistogramCounts(t, segmentLanded),
		[]uint64{0, 0, 0, 1, 2, 2, 2, 2, 2, 2, 2, 2}, "segment landed")
	if observeTestFloat(t, segmentLanded, "sum_seconds") != 140 || observeTestInt(t, segmentLanded, "count") != 2 {
		t.Errorf("segment landed sum/count = %v/%v, want 140/2", segmentLanded["sum_seconds"], segmentLanded["count"])
	}
	segmentVoided := observeTestReportHistogram(t, mainReport, "merge_train_segment_duration_seconds", map[string]string{"kind": "segment", "outcome": "voided"})
	if observeTestFloat(t, segmentVoided, "sum_seconds") != 10 || observeTestInt(t, segmentVoided, "count") != 1 {
		t.Errorf("segment voided sum/count = %v/%v, want 10/1", segmentVoided["sum_seconds"], segmentVoided["count"])
	}
	landWait := observeTestReportHistogram(t, mainReport, "merge_train_land_wait_seconds", map[string]string{})
	if observeTestFloat(t, landWait, "sum_seconds") != 0 || observeTestInt(t, landWait, "count") != 3 {
		t.Errorf("land wait sum/count = %v/%v, want 0/3", landWait["sum_seconds"], landWait["count"])
	}
	failureWait := observeTestReportHistogram(t, mainReport, "merge_train_failure_wait_seconds", map[string]string{"action": "retry"})
	if observeTestFloat(t, failureWait, "sum_seconds") != 0 || observeTestInt(t, failureWait, "count") != 1 {
		t.Errorf("failure wait retry sum/count = %v/%v, want 0/1", failureWait["sum_seconds"], failureWait["count"])
	}
	breakageHistogram := observeTestReportHistogram(t, mainReport, "merge_train_breakage_duration_seconds", map[string]string{})
	observeTestRequireUint64s(t, observeTestHistogramCounts(t, breakageHistogram),
		[]uint64{1, 1, 1, 1, 1, 1, 1, 1}, "breakage duration")
	if bounds := observeTestHistogramBounds(t, breakageHistogram); len(bounds) != 7 || bounds[0] != 60 || bounds[6] != 86400 {
		t.Errorf("breakage bounds = %v, want fixed table", bounds)
	}
	if observeTestFloat(t, breakageHistogram, "sum_seconds") != 50 || observeTestInt(t, breakageHistogram, "count") != 1 {
		t.Errorf("breakage sum/count = %v/%v, want 50/1", breakageHistogram["sum_seconds"], breakageHistogram["count"])
	}

	releaseReport := observeTestFindTargetReport(t, view, "release")
	releaseLanded := observeTestArray(t, releaseReport, "landed")
	if len(releaseLanded) != 1 || observeTestInt(t, observeTestArrayObject(t, releaseLanded, 0), "duration_seconds") != 100 {
		t.Errorf("release landed = %v, want one segment of 100s", releaseLanded)
	}
	if len(releaseLanded) == 1 {
		if got := observeTestString(t, observeTestArrayObject(t, releaseLanded, 0), "tag"); got != "observe-report-release" {
			t.Errorf("release landed tag = %q, want %q", got, "observe-report-release")
		}
	}
	releaseChecks := observeTestObject(t, releaseReport, "checks")
	if observeTestInt(t, releaseChecks, "runs") != 1 || observeTestInt(t, releaseChecks, "passed") != 1 ||
		observeTestInt(t, releaseChecks, "failed") != 0 || observeTestInt(t, releaseChecks, "median_run_seconds") != 30 {
		t.Errorf("release checks = %v, want 1/1/0 median 30", releaseChecks)
	}
	releaseRates := observeTestObject(t, releaseReport, "rates")
	if observeTestFloat(t, releaseRates, "first_pass") != 1 || observeTestInt(t, releaseRates, "first_pass_numerator") != 1 ||
		observeTestInt(t, releaseRates, "first_pass_denominator") != 1 ||
		observeTestInt(t, releaseRates, "median_time_to_land_seconds") != 100 {
		t.Errorf("release rates = %v, want 1/1 and median 100", releaseRates)
	}
	if len(observeTestArray(t, releaseReport, "breakages")) != 0 || observeTestInt(t, releaseReport, "retries") != 0 ||
		observeTestInt(t, releaseReport, "urgent_inserts") != 0 {
		t.Errorf("release breakages/retries/urgent = %v/%v/%v, want empty/0/0",
			releaseReport["breakages"], releaseReport["retries"], releaseReport["urgent_inserts"])
	}

	total := observeTestObject(t, view, "total")
	if observeTestInt(t, total, "landed") != 4 || observeTestInt(t, total, "check_runs") != 5 ||
		observeTestInt(t, total, "check_passed") != 4 || observeTestInt(t, total, "check_failed") != 1 ||
		observeTestInt(t, total, "retries") != 1 || observeTestInt(t, total, "urgent_inserts") != 1 ||
		observeTestInt(t, total, "open_breakages") != 0 || observeTestInt(t, total, "breakage_seconds") != 50 {
		t.Errorf("report totals = %v", total)
	}
	if observeTestInt(t, total, "first_pass_numerator") != 3 || observeTestInt(t, total, "first_pass_denominator") != 4 ||
		observeTestFloat(t, total, "first_pass") != 0.75 {
		t.Errorf("report first_pass totals = numerator %v denominator %v ratio %v, want 3/4 = 0.75",
			total["first_pass_numerator"], total["first_pass_denominator"], total["first_pass"])
	}
	if observeTestInt(t, total, "median_time_to_land_seconds") != 70 {
		t.Errorf("report median_time_to_land_seconds = %v, want 70", total["median_time_to_land_seconds"])
	}
	voidedByReason := observeTestObject(t, total, "voided_by_reason")
	if len(voidedByReason) != 1 || observeTestInt(t, voidedByReason, "cancelled") != 1 {
		t.Errorf("report voided_by_reason = %v, want cancelled=1", voidedByReason)
	}
	if errorsList := observeTestArray(t, view, "errors"); len(errorsList) != 0 {
		t.Errorf("report errors = %v, want empty array", errorsList)
	}

	explicitSince := start.Add(250 * time.Second).Format(time.RFC3339)
	sinceResponse := observeTestObserveGet(t, h, "/api/v1/observe/report?since="+url.QueryEscape(explicitSince), nil)
	observeTestRequireStatus(t, sinceResponse, http.StatusOK)
	sinceView := observeTestDecode(t, sinceResponse.body)
	if got := observeTestParseTime(t, observeTestField(t, sinceView, "from")); !got.Equal(start.Add(250 * time.Second)) {
		t.Errorf("explicit since from = %s, want %s", got, start.Add(250*time.Second))
	}
	sinceTotal := observeTestObject(t, sinceView, "total")
	if observeTestInt(t, sinceTotal, "landed") != 2 || observeTestFloat(t, sinceTotal, "first_pass") != 1 {
		t.Errorf("explicit since totals = %v, want landed 2 and first_pass 1", sinceTotal)
	}

	oldestAllowed := start.Add(400*time.Second - 30*24*time.Hour)
	allowedSince := observeTestObserveGet(t, h, "/api/v1/observe/report?since="+url.QueryEscape(oldestAllowed.Format(time.RFC3339Nano)), nil)
	observeTestRequireStatus(t, allowedSince, http.StatusOK)
	allowedView := observeTestDecode(t, allowedSince.body)
	if got := observeTestParseTime(t, observeTestField(t, allowedView, "from")); !got.Equal(oldestAllowed) {
		t.Errorf("30-day boundary from = %s, want %s", got, oldestAllowed)
	}

	tooOld := observeTestObserveGet(t, h, "/api/v1/observe/report?since="+url.QueryEscape(oldestAllowed.Add(-time.Second).Format(time.RFC3339Nano)), nil)
	body := observeTestRequireProblem(t, tooOld, http.StatusBadRequest, "urn:merge-train:invalid-request")
	if body["field"] != "since" {
		t.Errorf("too-old since field = %v, want since", body["field"])
	}
	future := observeTestObserveGet(t, h, "/api/v1/observe/report?since="+url.QueryEscape(start.Add(401*time.Second).Format(time.RFC3339Nano)), nil)
	body = observeTestRequireProblem(t, future, http.StatusBadRequest, "urn:merge-train:invalid-request")
	if body["field"] != "since" {
		t.Errorf("future since field = %v, want since", body["field"])
	}
	malformed := observeTestObserveGet(t, h, "/api/v1/observe/report?since=yesterday", nil)
	body = observeTestRequireProblem(t, malformed, http.StatusBadRequest, "urn:merge-train:invalid-request")
	if body["field"] != "since" {
		t.Errorf("malformed since field = %v, want since", body["field"])
	}
}

// TestObserveReportFailures checks partial, all-target and explicit report read failure mapping over L2 HTTP.
func TestObserveReportFailures(t *testing.T) {
	t.Run("partial failure returns errors", func(t *testing.T) {
		h := observeTestStart(t,
			testkit.WithConfigOverride("train.allowed-targets", []any{"main", "ghost"}),
			testkit.WithConfigOverride("train.poll-interval", "24h"),
		)
		observeTestRequireUnsupportedAccept(t, h, "/api/v1/observe/report")
		response := observeTestObserveGet(t, h, "/api/v1/observe/report", nil)
		observeTestRequireStatus(t, response, http.StatusOK)
		view := observeTestDecode(t, response.body)
		targets := observeTestArray(t, view, "targets")
		if len(targets) != 1 || observeTestString(t, observeTestArrayObject(t, targets, 0), "target") != "main" {
			t.Errorf("partial report targets = %v, want only main", targets)
		}
		errorsList := observeTestArray(t, view, "errors")
		if len(errorsList) != 1 {
			t.Fatalf("partial report errors = %v, want 1", errorsList)
		}
		errorItem := observeTestArrayObject(t, errorsList, 0)
		if observeTestString(t, errorItem, "target") != "ghost" || observeTestString(t, errorItem, "cause") == "" {
			t.Errorf("partial report error = %v, want ghost with cause", errorItem)
		}
		if strings.Contains(strings.ToLower(observeTestString(t, errorItem, "cause")), "token") {
			t.Errorf("report error cause leaks token: %v", errorItem)
		}
		now := observeTestClockStart
		if got := observeTestParseTime(t, observeTestField(t, view, "from")); !got.Equal(now.Add(-24 * time.Hour)) {
			t.Errorf("partial report from = %s, want %s", got, now.Add(-24*time.Hour))
		}
		if got := observeTestParseTime(t, observeTestField(t, view, "to")); !got.Equal(now) {
			t.Errorf("partial report to = %s, want %s", got, now)
		}
		total := observeTestObject(t, view, "total")
		if observeTestInt(t, total, "landed") != 0 || len(observeTestObject(t, total, "voided_by_reason")) != 0 {
			t.Errorf("partial report totals = %v, want zero", total)
		}

		explicitMissing := observeTestObserveGet(t, h, "/api/v1/observe/report?target=ghost", nil)
		observeTestRequireProblem(t, explicitMissing, http.StatusNotFound, "urn:merge-train:not-found")
		explicitDisallowed := observeTestObserveGet(t, h, "/api/v1/observe/report?target=other", nil)
		body := observeTestRequireProblem(t, explicitDisallowed, http.StatusBadRequest, "urn:merge-train:invalid-request")
		if body["target"] != "other" {
			t.Errorf("disallowed report target = %v, want other", body["target"])
		}
		if allowed, ok := body["allowed_targets"].([]any); !ok || len(allowed) != 2 {
			t.Errorf("disallowed report allowed_targets = %#v", body["allowed_targets"])
		}
	})

	t.Run("all targets failed returns unavailable with errors", func(t *testing.T) {
		h := observeTestStart(t,
			testkit.WithConfigOverride("train.default-target", "ghost"),
			testkit.WithConfigOverride("train.allowed-targets", []any{"ghost"}),
			testkit.WithConfigOverride("train.poll-interval", "24h"),
		)
		missing := observeTestObserveGet(t, h, "/api/v1/observe/trains/ghost", nil)
		observeTestRequireProblem(t, missing, http.StatusNotFound, "urn:merge-train:not-found")
		response := observeTestObserveGet(t, h, "/api/v1/observe/report", nil)
		body := observeTestRequireProblem(t, response, http.StatusServiceUnavailable, "urn:merge-train:dependency-unavailable")
		observeTestCheckRetryAfterIfPresent(t, response)
		errorsList, ok := body["errors"].([]any)
		if !ok || len(errorsList) != 1 {
			t.Fatalf("unavailable report errors = %#v, want one target error", body["errors"])
		}
		errorItem := observeTestArrayObject(t, errorsList, 0)
		if observeTestString(t, errorItem, "target") != "ghost" || observeTestString(t, errorItem, "cause") == "" {
			t.Errorf("unavailable report error = %v, want ghost with cause", errorItem)
		}
	})
}
