package train

import (
	"bytes"
	"encoding/json"
	"net/http"
	"os"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	speedhttp "github.com/vislake/speed/pkg/http"
)

type specOperationExpectation struct {
	method      string
	path        string
	statuses    []int
	readOnly    bool
	destructive bool
	idempotent  bool
	response400 any
	response409 any
	response410 any
	exported    bool
}

// TestSpecDeclaresOperationsAndAnnotations checks operation declarations, paths, methods, annotations and MCP export hints.
func TestSpecDeclaresOperationsAndAnnotations(t *testing.T) {
	expected := map[string]specOperationExpectation{
		"train.status": {http.MethodGet, pathStatus, []int{200, 400, 404, 409, 500, 502, 503}, true, false, true, InvalidRequestErrorBody{}, ConflictErrorBody{}, nil, true},
		"train.submit": {http.MethodPost, pathSubmit, []int{200, 400, 404, 409, 415, 500, 502, 503}, false, true, true, InvalidRequestErrorBody{}, ConflictErrorBody{}, nil, true},
		"train.cancel": {http.MethodPost, pathCancel, []int{200, 400, 404, 409, 415, 500}, false, true, false, nil, ConflictErrorBody{}, nil, true},
		"train.retry":  {http.MethodPost, pathRetry, []int{200, 400, 404, 409, 415, 500}, false, false, false, nil, nil, nil, true},
		"train.accept": {http.MethodPost, pathAccept, []int{200, 400, 404, 409, 415, 500}, false, false, false, nil, nil, nil, true},
		"train.events": {http.MethodGet, pathEvents, []int{200, 400, 404, 410, 500}, true, false, true, EventsInvalidRequestErrorBody{}, nil, CursorExpiredErrorBody{}, true},
		"train.watch":  {http.MethodGet, pathWatch, []int{200, 400, 404, 409, 500, 502, 503}, true, false, true, InvalidRequestErrorBody{}, ConflictErrorBody{}, nil, false},
		"train.report": {http.MethodGet, pathReport, []int{200, 400, 404, 500}, true, false, true, InvalidRequestErrorBody{}, nil, nil, true},
		"train.sync":   {http.MethodPost, pathSync, []int{200, 400, 404, 409, 500, 502, 503, 504}, false, false, true, InvalidRequestErrorBody{}, nil, nil, true},
		"train.pause":  {http.MethodPost, pathPause, []int{200, 400, 404, 415, 500}, false, false, true, InvalidRequestErrorBody{}, nil, nil, true},
		"train.resume": {http.MethodPost, pathResume, []int{200, 400, 404, 409, 415, 500}, false, false, false, InvalidRequestErrorBody{}, nil, nil, true},
		"train.config": {http.MethodGet, pathConfig, []int{200, 500}, true, false, true, nil, nil, nil, true},
	}
	if len(trainOperations) != len(expected) {
		t.Fatalf("trainOperations has %d operations, want %d", len(trainOperations), len(expected))
	}
	seen := map[string]bool{}
	for _, declared := range trainOperations {
		descriptor := declared.Descriptor()
		want, ok := expected[descriptor.ID]
		if !ok {
			t.Errorf("unexpected operation %q", descriptor.ID)
			continue
		}
		seen[descriptor.ID] = true
		if descriptor.Method != want.method {
			t.Errorf("%s method = %s, want %s", descriptor.ID, descriptor.Method, want.method)
		}
		if descriptor.Path != want.path {
			t.Errorf("%s path = %s, want %s", descriptor.ID, descriptor.Path, want.path)
		}
		if descriptor.Summary == "" || descriptor.Description == "" {
			t.Errorf("%s summary or description is empty", descriptor.ID)
		}
		if descriptor.Access != speedhttp.AccessPublic {
			t.Errorf("%s access = %v, want public", descriptor.ID, descriptor.Access)
		}
		if !want.exported {
			if descriptor.Tool != nil {
				t.Errorf("%s exports a tool, want none", descriptor.ID)
			}
		} else if descriptor.Tool == nil {
			t.Errorf("%s exports no tool", descriptor.ID)
		} else {
			if !slices.Equal(descriptor.Tool.Servers, []string{"train"}) {
				t.Errorf("%s tool servers = %v, want [train]", descriptor.ID, descriptor.Tool.Servers)
			}
			extension := descriptor.Tool.Extension(descriptor.Method)
			if extension.ReadOnly != want.readOnly || extension.Destructive != want.destructive || extension.Idempotent != want.idempotent {
				t.Errorf("%s hints = readOnly:%v destructive:%v idempotent:%v, want %v/%v/%v",
					descriptor.ID, extension.ReadOnly, extension.Destructive, extension.Idempotent,
					want.readOnly, want.destructive, want.idempotent)
			}
		}
		var statuses []int
		for _, response := range descriptor.Responses {
			statuses = append(statuses, response.Status)
		}
		slices.Sort(statuses)
		if !slices.Equal(statuses, want.statuses) {
			t.Errorf("%s statuses = %v, want %v", descriptor.ID, statuses, want.statuses)
		}
		for _, response := range descriptor.Responses {
			switch response.Status {
			case http.StatusBadRequest:
				if response.ProblemType != problemTypeInvalidRequest {
					t.Errorf("%s 400 problem type = %q, want %q", descriptor.ID, response.ProblemType, problemTypeInvalidRequest)
				}
			}
			if response.Status == 200 {
				if descriptor.ID == "train.watch" {
					if response.Body == nil || response.Body.MediaType != "text/event-stream" {
						t.Errorf("train.watch 200 body = %+v, want text/event-stream", response.Body)
					}
				} else {
					if response.Body == nil || response.Body.MediaType != "application/json" {
						t.Errorf("%s 200 body = %+v, want application/json", descriptor.ID, response.Body)
					}
				}
			}
		}
		if want.response400 != nil {
			assertResponseStructure(t, descriptor, http.StatusBadRequest, reflect.TypeOf(want.response400))
		} else if descriptor.ID != "train.config" {
			assertResponseStructure(t, descriptor, http.StatusBadRequest, reflect.TypeOf(speedhttp.ProblemDocument{}))
		}
		assertResponseStructure(t, descriptor, http.StatusInternalServerError, reflect.TypeOf(speedhttp.ProblemDocument{}))
		for _, response := range descriptor.Responses {
			if response.Status == http.StatusInternalServerError && response.ProblemType != "" {
				t.Errorf("%s 500 problem type = %q, want base problem without a declared type", descriptor.ID, response.ProblemType)
			}
			if response.Status == http.StatusGatewayTimeout && descriptor.ID != "train.sync" {
				t.Errorf("%s declares timeout 504, which only train.sync may use", descriptor.ID)
			}
		}
		if want.response409 != nil {
			assertResponseStructure(t, descriptor, http.StatusConflict, reflect.TypeOf(want.response409))
		}
		if want.response410 != nil {
			assertResponseStructure(t, descriptor, http.StatusGone, reflect.TypeOf(want.response410))
		}
	}
	for id := range expected {
		if !seen[id] {
			t.Errorf("operation %q is missing from trainOperations", id)
		}
	}
	watch := operationDescriptor(t, trainOperations, "train.watch")
	if watch.Simple || watch.SuccessStatus != http.StatusOK || watch.SuccessBody != nil {
		t.Errorf("train.watch descriptor = simple:%v status:%d successBody:%v, want reply operation with nil success body", watch.Simple, watch.SuccessStatus, watch.SuccessBody)
	}
}

// TestSpecOperationDescriptions checks operation descriptions for documented behavior and error notes.
func TestSpecOperationDescriptions(t *testing.T) {
	accept := operationDescriptor(t, trainOperations, "train.accept")
	if !strings.Contains(accept.Description, "no GitHub action") {
		t.Errorf("train.accept description does not state that it triggers no GitHub action: %q", accept.Description)
	}
	descriptionNeedles := map[string][]string{
		"train.status": {"the target head in the snapshot was last recorded from GitHub", "updated by the periodic tick, sync or landing", "submit validation also reads GitHub but does not update it", "not the time of this query", "earlier than this call", "accepted_at of a segment in the same response"},
		"train.retry":  {"rerun passes", "lands as usual", "train.accept is not needed"},
		"train.accept": {"decides to land with this failure", "requiring a passing run", "intermittent failure"},
		"train.report": {"end after their segment is decided", "excludes runs the service itself stopped", "cancel_run action", "conclusion cancelled", "24 hours after it started", "each check when it completes", "still-running workflow", "appear only in performance.jobs"},
	}
	for id, needles := range descriptionNeedles {
		description := operationDescriptor(t, trainOperations, id).Description
		for _, needle := range needles {
			if !strings.Contains(description, needle) {
				t.Errorf("%s description lacks %q: %q", id, needle, description)
			}
		}
	}
	resume := operationDescriptor(t, trainOperations, "train.resume")
	if strings.Contains(resume.Description, "reason or requested_by is missing") {
		t.Errorf("train.resume description treats reason as required: %q", resume.Description)
	}
	var badRequest string
	for _, response := range resume.Responses {
		if response.Status == http.StatusBadRequest {
			badRequest = response.Description
		}
	}
	for _, want := range []string{"requested_by is missing", "optional reason"} {
		if !strings.Contains(badRequest, want) {
			t.Errorf("train.resume 400 description = %q, want it to mention %q", badRequest, want)
		}
	}
}

// TestSpecTrainDeclaration checks the train endpoint, prefix, version and embedded OpenAPI document declaration.
func TestSpecTrainDeclaration(t *testing.T) {
	if trainSpec.Endpoint != "api" || trainSpec.Prefix != "api" || trainSpec.Version != "v1" || trainSpec.Scope != "" {
		t.Errorf("trainSpec = {Endpoint:%q Prefix:%q Version:%q Scope:%q}", trainSpec.Endpoint, trainSpec.Prefix, trainSpec.Version, trainSpec.Scope)
	}
	if len(trainOpenAPIDocument) == 0 || !bytes.Equal(trainSpec.Document, trainOpenAPIDocument) {
		t.Errorf("trainSpec.Document is not the embedded train.json")
	}
	documentBytes := trainSpec.Document
	if os.Getenv("UPDATE") == "1" {
		generated, err := generateOpenAPIDocument()
		if err != nil {
			t.Fatalf("generating the document for inspection: %v", err)
		}
		documentBytes = generated
	}
	var document map[string]any
	if err := json.Unmarshal(documentBytes, &document); err != nil {
		t.Fatalf("trainSpec.Document is not valid JSON: %v", err)
	}
	if _, ok := document["openapi"]; !ok {
		t.Errorf("trainSpec.Document has no openapi field")
	}
	if got := trainSpec.ResolvePath(pathStatus); got != "/api/v1/trains/:target/status" {
		t.Errorf("ResolvePath(status) = %q, want /api/v1/trains/:target/status", got)
	}
	if got := trainSpec.APIRoot(); got != "/api/v1" {
		t.Errorf("APIRoot() = %q, want /api/v1", got)
	}
}

// TestSpecRequestAndResponseFields checks request and response schemas expose the documented fields and modes.
func TestSpecRequestAndResponseFields(t *testing.T) {
	jsonExpectations := []struct {
		name   string
		value  any
		fields []string
	}{
		{"StatusResponse", StatusResponse{}, []string{"target", "target_head", "next_base", "segments", "resources", "broken", "paused", "observed_at", "cursor"}},
		{"SegmentStatus", SegmentStatus{}, []string{"segment_id", "kind", "branch", "base", "head", "state", "check_pr", "tag", "requested_by", "accepted_at", "blocked_by", "blocked_detail", "failure"}},
		{"SubmitRequest", SubmitRequest{}, []string{"target", "branch", "head", "base", "tag", "requested_by", "mode", "reason"}},
		{"SubmitResponse", SubmitResponse{}, []string{"segment_id", "state", "position", "accepted_at", "voided_segments", "cursor"}},
		{"CancelRequest", CancelRequest{}, []string{"reason", "requested_by"}},
		{"CancelResponse", CancelResponse{}, []string{"voided_segments", "next_base", "cursor"}},
		{"RetryRequest", RetryRequest{}, []string{"requested_by"}},
		{"RetryResponse", RetryResponse{}, []string{"state", "cursor"}},
		{"AcceptRequest", AcceptRequest{}, []string{"reason", "requested_by"}},
		{"AcceptResponse", AcceptResponse{}, []string{"state", "cursor"}},
		{"EventsResponse", EventsResponse{}, []string{"events", "next_cursor", "has_more"}},
		{"ReportResponse", ReportResponse{}, []string{"target", "from", "to", "landed", "voided", "checks", "rates", "breakages", "retries", "urgent_inserts", "performance", "has_more"}},
		{"ReportLanded", ReportLanded{}, []string{"segment_id", "tag", "base", "head", "landed_at", "duration_seconds"}},
		{"ReportVoided", ReportVoided{}, []string{"segment_id", "tag", "reason", "reason_detail", "voided_at"}},
		{"ReportBreakage", ReportBreakage{}, []string{"since", "failing", "closed_at"}},
		{"ReportChecks", ReportChecks{}, []string{"runs", "passed", "failed", "median_run_seconds"}},
		{"ReportRates", ReportRates{}, []string{"first_pass", "first_pass_numerator", "first_pass_denominator", "median_time_to_land_seconds"}},
		{"ReportPerformance", ReportPerformance{}, []string{"histograms", "jobs"}},
		{"ReportHistogram", ReportHistogram{}, []string{"name", "labels", "bounds", "counts", "sum_seconds", "count", "p50_seconds", "p90_seconds", "p99_seconds"}},
		{"ReportJob", ReportJob{}, []string{"name", "runs", "passed", "failed", "median_seconds", "p90_seconds"}},
		{"ReportHasMore", ReportHasMore{}, []string{"landed", "voided", "breakages"}},
		{"SyncResponse", SyncResponse{}, []string{"cursor", "observed_at"}},
		{"PauseRequest", PauseRequest{}, []string{"reason", "requested_by"}},
		{"PauseResponse", PauseResponse{}, []string{"state", "since", "reason", "landing_segment_id"}},
		{"ResumeRequest", ResumeRequest{}, []string{"reason", "requested_by"}},
		{"ResumeResponse", ResumeResponse{}, []string{"state"}},
		{"ConfigResponse", ConfigResponse{}, []string{"default_target", "allowed_targets", "max_targets", "targets", "train_capacity", "poll_interval", "failure_timeout", "max_concurrent_jobs", "self_hosted_labels", "history_retention", "event_retention", "cleanup_interval"}},
		{"TargetConfig", TargetConfig{}, []string{"name", "source"}},
		{"FailureCheck", FailureCheck{}, []string{"check", "app_id", "source", "run_id", "job", "tests", "conclusion", "state", "log_url", "target_url"}},
		{"FailureEvidence", FailureEvidence{}, []string{"checks", "diff_files", "diff_file_count", "attempts"}},
		{"BreakageStatus", BreakageStatus{}, []string{"since", "failing", "last_passed"}},
	}
	for _, expectation := range jsonExpectations {
		got := jsonFieldNames(reflect.TypeOf(expectation.value))
		want := append([]string(nil), expectation.fields...)
		slices.Sort(want)
		if !slices.Equal(got, want) {
			t.Errorf("%s JSON fields = %v, want %v", expectation.name, got, want)
		}
	}

	pathAndQuery := []struct {
		name   string
		value  any
		tag    string
		fields []string
	}{
		{"StatusRequest", StatusRequest{}, "path", []string{"target"}},
		{"CancelRequest", CancelRequest{}, "path", []string{"id"}},
		{"RetryRequest", RetryRequest{}, "path", []string{"id"}},
		{"AcceptRequest", AcceptRequest{}, "path", []string{"id"}},
		{"EventsRequest", EventsRequest{}, "path", []string{"target"}},
		{"EventsRequest", EventsRequest{}, "query", []string{"since", "wait", "limit", "until"}},
		{"WatchRequest", WatchRequest{}, "path", []string{"target"}},
		{"ReportRequest", ReportRequest{}, "path", []string{"target"}},
		{"ReportRequest", ReportRequest{}, "query", []string{"since", "limit"}},
		{"SyncRequest", SyncRequest{}, "path", []string{"target"}},
		{"PauseRequest", PauseRequest{}, "path", []string{"target"}},
		{"ResumeRequest", ResumeRequest{}, "path", []string{"target"}},
	}
	for _, expectation := range pathAndQuery {
		got := taggedFieldNames(reflect.TypeOf(expectation.value), expectation.tag)
		want := append([]string(nil), expectation.fields...)
		slices.Sort(want)
		if !slices.Equal(got, want) {
			t.Errorf("%s %s tags = %v, want %v", expectation.name, expectation.tag, got, want)
		}
	}
}

// TestSpecAcceptedAtAndObservedAtFields checks SubmitResponse exposes accepted_at after position and StatusResponse describes observed_at.
func TestSpecAcceptedAtAndObservedAtFields(t *testing.T) {
	submitType := reflect.TypeOf(SubmitResponse{})
	var ordered []string
	for i := 0; i < submitType.NumField(); i++ {
		field := submitType.Field(i)
		ordered = append(ordered, strings.Split(field.Tag.Get("json"), ",")[0])
	}
	wantOrder := []string{"segment_id", "state", "position", "accepted_at", "voided_segments", "cursor"}
	if !slices.Equal(ordered, wantOrder) {
		t.Errorf("SubmitResponse JSON fields = %v, want %v", ordered, wantOrder)
	}
	acceptedAt, ok := submitType.FieldByName("AcceptedAt")
	if !ok {
		t.Fatalf("SubmitResponse has no AcceptedAt field")
	}
	if acceptedAt.Type != reflect.TypeOf(time.Time{}) {
		t.Errorf("SubmitResponse.AcceptedAt type = %v, want time.Time", acceptedAt.Type)
	}
	if got := acceptedAt.Tag.Get("required"); got != "true" {
		t.Errorf("SubmitResponse.AcceptedAt required tag = %q, want true", got)
	}
	if got := acceptedAt.Tag.Get("description"); got != "When the segment was accepted, in UTC." {
		t.Errorf("SubmitResponse.AcceptedAt description = %q, want the train.status accepted_at description", got)
	}
	observedAt, ok := reflect.TypeOf(StatusResponse{}).FieldByName("ObservedAt")
	if !ok {
		t.Fatalf("StatusResponse has no ObservedAt field")
	}
	observedDescription := observedAt.Tag.Get("description")
	for _, needle := range []string{
		"the target head in the snapshot was last recorded from GitHub",
		"updated by the periodic tick, sync or landing",
		"submit validation also reads GitHub but does not update it",
		"not the time of this query",
		"earlier than this call",
		"accepted_at of a segment in the same response",
	} {
		if !strings.Contains(observedDescription, needle) {
			t.Errorf("StatusResponse.ObservedAt description = %q, want it to mention %q", observedDescription, needle)
		}
	}
}

// TestSpecErrorBodyFields checks error bodies include the shared problem fields and declared extensions.
func TestSpecErrorBodyFields(t *testing.T) {
	base := jsonFieldNames(reflect.TypeOf(ErrorBody{}))
	for _, name := range []string{"type", "title", "status", "detail", "instance"} {
		if !slices.Contains(base, name) {
			t.Errorf("ErrorBody is missing %q: %v", name, base)
		}
	}
	cases := []struct {
		name   string
		value  any
		fields []string
	}{
		{"InvalidRequestErrorBody", InvalidRequestErrorBody{}, []string{"type", "title", "status", "detail", "instance", "target", "allowed_targets"}},
		{"EventsInvalidRequestErrorBody", EventsInvalidRequestErrorBody{}, []string{"type", "title", "status", "detail", "instance", "target", "allowed_targets", "latest_cursor"}},
		{"ConflictErrorBody", ConflictErrorBody{}, []string{"type", "title", "status", "detail", "instance", "next_base", "current_target_head", "insert_points", "actual_head", "branch_in_flight", "capacity", "max_targets", "landing_segment_id"}},
		{"CursorExpiredErrorBody", CursorExpiredErrorBody{}, []string{"type", "title", "status", "detail", "instance", "oldest_supported_cursor", "latest_cursor"}},
	}
	for _, testCase := range cases {
		got := jsonFieldNames(reflect.TypeOf(testCase.value))
		want := append([]string(nil), testCase.fields...)
		slices.Sort(want)
		if !slices.Equal(got, want) {
			t.Errorf("%s JSON fields = %v, want %v", testCase.name, got, want)
		}
		if required := requiredJSONFields(reflect.TypeOf(testCase.value)); slices.ContainsFunc(required, func(name string) bool {
			return !slices.Contains([]string{"type", "status"}, name)
		}) {
			t.Errorf("%s marks extension fields required: %v", testCase.name, required)
		}
	}
	conflict := reflect.TypeOf(ConflictErrorBody{})
	for _, field := range []string{"next_base", "current_target_head", "insert_points", "actual_head", "branch_in_flight", "capacity", "max_targets"} {
		if fieldIsRequired(conflict, field) {
			t.Errorf("ConflictErrorBody.%s is marked required", field)
		}
	}
}

// TestSpecPausedStatusWireFormat checks the paused status JSON wire format for false and objects and its schema.
func TestSpecPausedStatusWireFormat(t *testing.T) {
	var zero PausedStatus
	encoded, err := json.Marshal(zero)
	if err != nil {
		t.Fatalf("marshalling false PausedStatus: %v", err)
	}
	if string(encoded) != "false" {
		t.Errorf("unpaused PausedStatus marshalled as %s, want false", encoded)
	}
	since := time.Date(2026, 12, 14, 9, 50, 0, 0, time.UTC)
	paused := PausedStatus{Paused: true, Since: since, Reason: "GitHub incident"}
	encoded, err = json.Marshal(paused)
	if err != nil {
		t.Fatalf("marshalling paused PausedStatus: %v", err)
	}
	var object map[string]any
	if err := json.Unmarshal(encoded, &object); err != nil {
		t.Fatalf("paused PausedStatus is not an object: %s", encoded)
	}
	if object["since"] != since.Format(time.RFC3339) || object["reason"] != "GitHub incident" {
		t.Errorf("paused PausedStatus = %s", encoded)
	}
	var decoded PausedStatus
	if err := json.Unmarshal([]byte("false"), &decoded); err != nil {
		t.Fatalf("unmarshalling false PausedStatus: %v", err)
	}
	if decoded.Paused {
		t.Errorf("false unmarshalled as paused")
	}
	if err := json.Unmarshal(encoded, &decoded); err != nil {
		t.Fatalf("unmarshalling paused PausedStatus: %v", err)
	}
	if !decoded.Paused || !decoded.Since.Equal(since) || decoded.Reason != "GitHub incident" {
		t.Errorf("paused PausedStatus decoded as %+v", decoded)
	}
}

// TestSpecEventWireFormat checks event JSON flattening, schema_version and event payload fields.
func TestSpecEventWireFormat(t *testing.T) {
	at := time.Date(2026, 12, 14, 9, 42, 10, 0, time.UTC)
	event := Event{
		ID:            1843,
		Type:          "segment_failed",
		At:            at,
		Target:        "main",
		SchemaVersion: 1,
		SegmentID:     42,
		Branch:        "train/main/20261214-093500",
		Head:          "f3a9b0c1d2e3f4a5b6c7d8e9f0a1b2c3d4e5f6a7",
		RunURL:        "https://github.com/example/project/actions/runs/902",
		Failure: &FailureEvidence{
			Checks: []FailureCheck{{
				Check:      "unit",
				AppID:      15368,
				Source:     "check_run",
				RunID:      int64Ptr(902),
				Job:        stringPtr("unit"),
				Tests:      []string{"TestCacheEviction"},
				Conclusion: stringPtr("failure"),
			}},
			DiffFiles:     []string{"internal/cache/eviction.go"},
			DiffFileCount: 1,
			Attempts:      1,
		},
	}
	encoded, err := json.Marshal(event)
	if err != nil {
		t.Fatalf("marshalling Event: %v", err)
	}
	var flat map[string]any
	if err := json.Unmarshal(encoded, &flat); err != nil {
		t.Fatalf("decoding Event: %v", err)
	}
	for _, field := range []string{"id", "type", "at", "target", "schema_version", "segment_id", "branch", "head", "run_url", "failure"} {
		if _, ok := flat[field]; !ok {
			t.Errorf("Event JSON lacks %q: %s", field, encoded)
		}
	}
	for _, absent := range []string{"kind", "base", "reason", "next_base", "started_at", "ended_at", "closed_at", "last_head", "voided_segments"} {
		if _, ok := flat[absent]; ok {
			t.Errorf("Event JSON includes empty field %q: %s", absent, encoded)
		}
	}
	if runIDs, ok := flat["run_ids"].([]any); !ok || len(runIDs) != 0 {
		t.Errorf("Event JSON run_ids = %#v, want empty array: %s", flat["run_ids"], encoded)
	}
	failure, _ := flat["failure"].(map[string]any)
	checks, _ := failure["checks"].([]any)
	check, _ := checks[0].(map[string]any)
	if check["state"] != nil || check["target_url"] != nil || check["log_url"] != nil {
		t.Errorf("FailureCheck null fields = %v, want null", check)
	}
	if check["run_id"] != float64(902) {
		t.Errorf("FailureCheck run_id = %v, want 902", check["run_id"])
	}

	minimal, err := json.Marshal(Event{ID: 1, Type: "target_missing", At: at, Target: "main", SchemaVersion: 1})
	if err != nil {
		t.Fatalf("marshalling minimal Event: %v", err)
	}
	var minimalFields map[string]any
	if err := json.Unmarshal(minimal, &minimalFields); err != nil {
		t.Fatalf("decoding minimal Event: %v", err)
	}
	if len(minimalFields) != 7 {
		t.Errorf("minimal Event has fields %v, want the five envelope fields plus last_head and voided_segments", keysAny(minimalFields))
	}
	if lastHead, ok := minimalFields["last_head"].(string); !ok || lastHead != "" {
		t.Errorf("minimal Event last_head = %#v, want empty string", minimalFields["last_head"])
	}
	if voided, ok := minimalFields["voided_segments"].([]any); !ok || len(voided) != 0 {
		t.Errorf("minimal Event voided_segments = %#v, want empty array", minimalFields["voided_segments"])
	}
	var decoded Event
	if err := json.Unmarshal(encoded, &decoded); err != nil {
		t.Fatalf("unmarshalling Event: %v", err)
	}
	if decoded.ID != event.ID || decoded.Type != event.Type || !decoded.At.Equal(at) || decoded.Target != "main" || decoded.SchemaVersion != 1 {
		t.Errorf("Event decoded as %+v", decoded)
	}
	if decoded.Failure == nil || len(decoded.Failure.Checks) != 1 || decoded.Failure.Checks[0].Check != "unit" {
		t.Errorf("Event failure decoded as %+v", decoded.Failure)
	}
}

// TestSpecEventPayloadZeroValues checks that documented event payload fields are emitted with zero values.
func TestSpecEventPayloadZeroValues(t *testing.T) {
	at := time.Date(2026, 12, 14, 9, 42, 10, 0, time.UTC)
	envelopeKeys := []string{"id", "type", "at", "target", "schema_version"}
	cases := []struct {
		name        string
		event       Event
		payloadKeys []string
		zeroValues  map[string]any
	}{
		{
			name:        "segment_accepted normal",
			event:       Event{ID: 1, Type: "segment_accepted", At: at, Target: "main", SchemaVersion: 1, SegmentID: 11},
			payloadKeys: []string{"segment_id", "kind", "branch", "base", "head", "tag", "requested_by"},
			zeroValues:  map[string]any{"kind": "", "branch": "", "base": "", "head": "", "tag": "", "requested_by": ""},
		},
		{
			name:        "segment_accepted urgent",
			event:       Event{ID: 2, Type: "segment_accepted", At: at, Target: "main", SchemaVersion: 1, SegmentID: 12, Kind: "urgent"},
			payloadKeys: []string{"segment_id", "kind", "branch", "base", "head", "tag", "requested_by", "reason", "voided_segments"},
			zeroValues:  map[string]any{"branch": "", "base": "", "head": "", "tag": "", "requested_by": "", "reason": "", "voided_segments": []any{}},
		},
		{
			name:        "segment_retry_requested",
			event:       Event{ID: 3, Type: "segment_retry_requested", At: at, Target: "main", SchemaVersion: 1, SegmentID: 13},
			payloadKeys: []string{"segment_id", "requested_by", "run_ids"},
			zeroValues:  map[string]any{"requested_by": "", "run_ids": []any{}},
		},
		{
			name:        "run_started",
			event:       Event{ID: 4, Type: "run_started", At: at, Target: "main", SchemaVersion: 1, SegmentID: 14},
			payloadKeys: []string{"segment_id", "run_id", "run_url", "trigger", "started_at"},
			zeroValues:  map[string]any{"run_id": float64(0), "run_url": "", "trigger": ""},
		},
		{
			name:        "run_finished",
			event:       Event{ID: 5, Type: "run_finished", At: at, Target: "main", SchemaVersion: 1, SegmentID: 15},
			payloadKeys: []string{"segment_id", "run_id", "run_url", "verdict", "conclusion", "started_at", "ended_at", "failed_jobs", "failed_tests"},
			zeroValues: map[string]any{
				"run_id": float64(0), "run_url": "", "verdict": "", "conclusion": "",
				"failed_jobs": []any{}, "failed_tests": []any{},
			},
		},
		{
			name:        "segment_failed",
			event:       Event{ID: 6, Type: "segment_failed", At: at, Target: "main", SchemaVersion: 1, SegmentID: 16},
			payloadKeys: []string{"segment_id", "run_ids", "failure"},
			zeroValues: map[string]any{
				"run_ids": []any{},
				"failure": map[string]any{
					"checks": []any{}, "diff_files": []any{}, "diff_file_count": float64(0), "attempts": float64(0),
				},
			},
		},
		{
			name:        "segment_passed",
			event:       Event{ID: 7, Type: "segment_passed", At: at, Target: "main", SchemaVersion: 1, SegmentID: 17},
			payloadKeys: []string{"segment_id", "run_ids", "accepted_failure", "reason"},
			zeroValues:  map[string]any{"run_ids": []any{}, "accepted_failure": false, "reason": ""},
		},
		{
			name:        "segment_voided",
			event:       Event{ID: 8, Type: "segment_voided", At: at, Target: "main", SchemaVersion: 1, SegmentID: 18},
			payloadKeys: []string{"segment_id", "branch", "head", "reason", "reason_detail", "by", "next_base"},
			zeroValues:  map[string]any{"branch": "", "head": "", "reason": "", "reason_detail": "", "by": "", "next_base": ""},
		},
		{
			name:        "segment_landed",
			event:       Event{ID: 9, Type: "segment_landed", At: at, Target: "main", SchemaVersion: 1, SegmentID: 19},
			payloadKeys: []string{"segment_id", "base", "head", "landed_at", "duration_seconds"},
			zeroValues:  map[string]any{"base": "", "head": "", "duration_seconds": float64(0)},
		},
		{
			name:        "target_breakage_opened",
			event:       Event{ID: 10, Type: "target_breakage_opened", At: at, Target: "main", SchemaVersion: 1},
			payloadKeys: []string{"since", "failing", "last_passed"},
			zeroValues:  map[string]any{"failing": []any{}, "last_passed": ""},
		},
		{
			name:        "target_breakage_closed",
			event:       Event{ID: 11, Type: "target_breakage_closed", At: at, Target: "main", SchemaVersion: 1},
			payloadKeys: []string{"since", "closed_at", "fixed_by"},
			zeroValues:  map[string]any{"fixed_by": map[string]any{"segment_id": float64(0), "head": ""}},
		},
		{
			name:        "target_paused",
			event:       Event{ID: 12, Type: "target_paused", At: at, Target: "main", SchemaVersion: 1},
			payloadKeys: []string{"since", "reason", "requested_by"},
			zeroValues:  map[string]any{"reason": "", "requested_by": ""},
		},
		{
			name:        "target_resumed",
			event:       Event{ID: 13, Type: "target_resumed", At: at, Target: "main", SchemaVersion: 1},
			payloadKeys: []string{"since", "reason", "requested_by"},
			zeroValues:  map[string]any{"reason": "", "requested_by": ""},
		},
		{
			name:        "target_changed_externally",
			event:       Event{ID: 14, Type: "target_changed_externally", At: at, Target: "main", SchemaVersion: 1},
			payloadKeys: []string{"previous_head", "new_head", "voided_segments"},
			zeroValues:  map[string]any{"previous_head": "", "new_head": "", "voided_segments": []any{}},
		},
		{
			name:        "target_missing",
			event:       Event{ID: 15, Type: "target_missing", At: at, Target: "main", SchemaVersion: 1},
			payloadKeys: []string{"last_head", "voided_segments"},
			zeroValues:  map[string]any{"last_head": "", "voided_segments": []any{}},
		},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			encoded, err := json.Marshal(testCase.event)
			if err != nil {
				t.Fatalf("marshalling Event: %v", err)
			}
			var flat map[string]any
			if err := json.Unmarshal(encoded, &flat); err != nil {
				t.Fatalf("decoding Event %s: %v", encoded, err)
			}
			wantKeys := append(append([]string(nil), envelopeKeys...), testCase.payloadKeys...)
			slices.Sort(wantKeys)
			if gotKeys := keysAny(flat); !slices.Equal(gotKeys, wantKeys) {
				t.Errorf("Event JSON keys = %v, want %v: %s", gotKeys, wantKeys, encoded)
			}
			for field, want := range testCase.zeroValues {
				got, ok := flat[field]
				if !ok {
					t.Errorf("Event JSON lacks %q: %s", field, encoded)
					continue
				}
				if !reflect.DeepEqual(got, want) {
					t.Errorf("Event JSON %s = %#v, want %#v: %s", field, got, want, encoded)
				}
			}
		})
	}
}

// TestSpecPayloadStructs checks event payload structs carry the documented JSON tags and values.
func TestSpecPayloadStructs(t *testing.T) {
	since := time.Date(2026, 12, 14, 9, 50, 0, 0, time.UTC)
	payloads := []struct {
		name   string
		value  any
		fields []string
	}{
		{"SegmentAcceptedPayload", SegmentAcceptedPayload{}, []string{"target", "schema_version", "segment_id", "kind", "branch", "base", "head", "tag", "requested_by", "reason", "voided_segments"}},
		{"SegmentRetryRequestedPayload", SegmentRetryRequestedPayload{}, []string{"target", "schema_version", "segment_id", "requested_by", "run_ids"}},
		{"RunStartedPayload", RunStartedPayload{}, []string{"target", "schema_version", "segment_id", "run_id", "run_url", "trigger", "started_at"}},
		{"RunFinishedPayload", RunFinishedPayload{}, []string{"target", "schema_version", "segment_id", "run_id", "run_url", "verdict", "conclusion", "started_at", "ended_at", "failed_jobs", "failed_tests"}},
		{"SegmentFailedPayload", SegmentFailedPayload{}, []string{"target", "schema_version", "segment_id", "run_ids", "failure"}},
		{"SegmentPassedPayload", SegmentPassedPayload{}, []string{"target", "schema_version", "segment_id", "run_ids", "accepted_failure", "reason"}},
		{"SegmentVoidedPayload", SegmentVoidedPayload{}, []string{"target", "schema_version", "segment_id", "branch", "head", "reason", "reason_detail", "by", "next_base"}},
		{"SegmentLandedPayload", SegmentLandedPayload{}, []string{"target", "schema_version", "segment_id", "base", "head", "landed_at", "duration_seconds"}},
		{"TargetBreakageOpenedPayload", TargetBreakageOpenedPayload{}, []string{"target", "schema_version", "since", "failing", "last_passed"}},
		{"TargetBreakageClosedPayload", TargetBreakageClosedPayload{}, []string{"target", "schema_version", "since", "closed_at", "fixed_by"}},
		{"TargetPausedPayload", TargetPausedPayload{}, []string{"target", "schema_version", "since", "reason", "requested_by"}},
		{"TargetResumedPayload", TargetResumedPayload{}, []string{"target", "schema_version", "since", "reason", "requested_by"}},
		{"TargetChangedExternallyPayload", TargetChangedExternallyPayload{}, []string{"target", "schema_version", "previous_head", "new_head", "voided_segments"}},
		{"TargetMissingPayload", TargetMissingPayload{}, []string{"target", "schema_version", "last_head", "voided_segments"}},
	}
	for _, payload := range payloads {
		got := jsonFieldNames(reflect.TypeOf(payload.value))
		want := append([]string(nil), payload.fields...)
		slices.Sort(want)
		if !slices.Equal(got, want) {
			t.Errorf("%s JSON fields = %v, want %v", payload.name, got, want)
		}
	}
	paused := TargetPausedPayload{Target: "main", SchemaVersion: 1, Since: since, Reason: "incident", RequestedBy: "op"}
	encoded, err := json.Marshal(paused)
	if err != nil {
		t.Fatalf("marshalling TargetPausedPayload: %v", err)
	}
	for _, field := range []string{"target", "schema_version", "since", "reason", "requested_by"} {
		if !bytes.Contains(encoded, []byte(`"`+field+`"`)) {
			t.Errorf("TargetPausedPayload JSON %s lacks %q", encoded, field)
		}
	}
}

func operationDescriptor(t *testing.T, operations speedhttp.Operations, id string) speedhttp.OperationDescriptor {
	t.Helper()
	for _, declared := range operations {
		descriptor := declared.Descriptor()
		if descriptor.ID == id {
			return descriptor
		}
	}
	t.Fatalf("operation %s is missing", id)
	return speedhttp.OperationDescriptor{}
}

func assertResponseStructure(t *testing.T, descriptor speedhttp.OperationDescriptor, status int, want reflect.Type) {
	t.Helper()
	for _, response := range descriptor.Responses {
		if response.Status != status {
			continue
		}
		if response.Body == nil || response.Body.Structure != want {
			got := any(nil)
			if response.Body != nil {
				got = response.Body.Structure
			}
			t.Errorf("%s %d response body structure = %v, want %v", descriptor.ID, status, got, want)
		}
		return
	}
	t.Errorf("%s has no %d response", descriptor.ID, status)
}

func jsonFieldNames(typ reflect.Type) []string {
	names := map[string]bool{}
	collectJSONFields(typ, names)
	out := make([]string, 0, len(names))
	for name := range names {
		out = append(out, name)
	}
	slices.Sort(out)
	return out
}

func collectJSONFields(typ reflect.Type, names map[string]bool) {
	for i := 0; i < typ.NumField(); i++ {
		field := typ.Field(i)
		if field.PkgPath != "" && !field.Anonymous {
			continue
		}
		tag, hasTag := field.Tag.Lookup("json")
		name := ""
		if hasTag {
			name = strings.Split(tag, ",")[0]
		}
		if field.Anonymous && (!hasTag || name == "") {
			embedded := field.Type
			if embedded.Kind() == reflect.Pointer {
				embedded = embedded.Elem()
			}
			if embedded.Kind() == reflect.Struct {
				collectJSONFields(embedded, names)
				continue
			}
		}
		if name == "-" {
			continue
		}
		if !hasTag {
			if isParameterField(field) {
				continue
			}
			name = field.Name
		}
		names[name] = true
	}
}

func taggedFieldNames(typ reflect.Type, tagName string) []string {
	var names []string
	for i := 0; i < typ.NumField(); i++ {
		field := typ.Field(i)
		if field.PkgPath != "" {
			continue
		}
		if tag := field.Tag.Get(tagName); tag != "" {
			names = append(names, strings.Split(tag, ",")[0])
		}
	}
	slices.Sort(names)
	return names
}

func requiredJSONFields(typ reflect.Type) []string {
	var names []string
	for i := 0; i < typ.NumField(); i++ {
		field := typ.Field(i)
		if field.PkgPath != "" && !field.Anonymous {
			continue
		}
		if field.Anonymous {
			names = append(names, requiredJSONFields(field.Type)...)
			continue
		}
		if field.Tag.Get("required") == "true" {
			tag := field.Tag.Get("json")
			names = append(names, strings.Split(tag, ",")[0])
		}
	}
	slices.Sort(names)
	return names
}

func isParameterField(field reflect.StructField) bool {
	for _, source := range []string{"path", "query", "header", "cookie"} {
		if field.Tag.Get(source) != "" {
			return true
		}
	}
	return false
}

func fieldIsRequired(typ reflect.Type, fieldName string) bool {
	for i := 0; i < typ.NumField(); i++ {
		field := typ.Field(i)
		if field.Anonymous {
			embedded := field.Type
			if embedded.Kind() == reflect.Pointer {
				embedded = embedded.Elem()
			}
			if embedded.Kind() == reflect.Struct && fieldIsRequired(embedded, fieldName) {
				return true
			}
			continue
		}
		if strings.Split(field.Tag.Get("json"), ",")[0] == fieldName {
			return field.Tag.Get("required") == "true"
		}
	}
	return false
}

func int64Ptr(value int64) *int64 { return &value }

func stringPtr(value string) *string { return &value }
