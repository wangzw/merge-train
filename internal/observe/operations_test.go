package observe

import (
	"encoding/json"
	"net/http"
	"reflect"
	"sort"
	"testing"
	"time"

	speedhttp "github.com/vislake/speed/pkg/http"
	"github.com/wangzw/merge-train/internal/problem"
)

func operationResponseHeader(response speedhttp.Response, name string) (speedhttp.Header, bool) {
	for _, header := range response.Headers {
		if header.Name == name {
			return header, true
		}
	}
	return speedhttp.Header{}, false
}

func operationHeaderNames(response speedhttp.Response) []string {
	names := make([]string, 0, len(response.Headers))
	for _, header := range response.Headers {
		names = append(names, header.Name)
	}
	return names
}

func operationResponseAt(t *testing.T, descriptor speedhttp.OperationDescriptor, status int) speedhttp.Response {
	t.Helper()
	for _, response := range descriptor.Responses {
		if response.Status == status {
			return response
		}
	}
	t.Fatalf("%s declares no %d response", descriptor.ID, status)
	return speedhttp.Response{}
}

func operationResponseStatuses(descriptor speedhttp.OperationDescriptor) []int {
	statuses := make([]int, 0, len(descriptor.Responses))
	for _, response := range descriptor.Responses {
		statuses = append(statuses, response.Status)
	}
	return statuses
}

func requireHeaderNames(t *testing.T, context string, response speedhttp.Response, want []string) {
	t.Helper()
	got := operationHeaderNames(response)
	if len(got) != len(want) {
		t.Fatalf("%s headers = %v, want %v", context, got, want)
	}
	seen := make(map[string]bool, len(got))
	for _, name := range got {
		seen[name] = true
	}
	for _, name := range want {
		if !seen[name] {
			t.Errorf("%s headers = %v, missing %q", context, got, name)
		}
	}
}

// TestOperationsDeclarations checks the five operations' identifiers, methods,
// paths, public access, absent tool export, request inputs, success media types,
// response headers, and closed error status sets.
func TestOperationsDeclarations(t *testing.T) {
	if observeEndpoint != "api" {
		t.Errorf("observeEndpoint = %q, want %q", observeEndpoint, "api")
	}
	if observeSchema != "merge-train.observe/v1" {
		t.Errorf("observeSchema = %q, want %q", observeSchema, "merge-train.observe/v1")
	}
	if observeEventSchema != "merge-train.observe.event/v1" {
		t.Errorf("observeEventSchema = %q, want %q", observeEventSchema, "merge-train.observe.event/v1")
	}
	if observeAcceptMediaType != "application/vnd.merge-train.observe+json" {
		t.Errorf("observeAcceptMediaType = %q, want the observe vendor media type", observeAcceptMediaType)
	}
	if len(observeOperations) != 5 {
		t.Fatalf("observeOperations has %d operations, want 5", len(observeOperations))
	}
	if observeSpec.Endpoint != "api" || observeSpec.Prefix != "api" || observeSpec.Version != "v1" || observeSpec.Scope != "" {
		t.Errorf("observeSpec = {%q %q %q %q}, want {api api v1 empty}", observeSpec.Endpoint, observeSpec.Prefix, observeSpec.Version, observeSpec.Scope)
	}
	if len(observeSpec.Document) == 0 {
		t.Error("observeSpec.Document is empty")
	}

	expectations := []struct {
		id             string
		path           string
		input          reflect.Type
		successBody    reflect.Type
		successMedia   string
		successHeaders []string
		statuses       []int
	}{
		{
			id:             "observe.trains",
			path:           "/observe/trains",
			input:          reflect.TypeOf(TrainsRequest{}),
			successBody:    reflect.TypeOf(FleetView{}),
			successMedia:   observeJSONMediaType,
			successHeaders: []string{"X-Observe-Schema", "Cache-Control"},
			statuses:       []int{200, 400, 404, 406, 409, 500, 503},
		},
		{
			id:             "observe.train",
			path:           "/observe/trains/:target",
			input:          reflect.TypeOf(TrainRequest{}),
			successBody:    reflect.TypeOf(TrainView{}),
			successMedia:   observeJSONMediaType,
			successHeaders: []string{"X-Observe-Schema", "Cache-Control", "ETag", "X-Observe-Cursor"},
			statuses:       []int{200, 304, 400, 404, 406, 409, 500, 503},
		},
		{
			id:             "observe.changes",
			path:           "/observe/trains/:target/changes",
			input:          reflect.TypeOf(ChangesRequest{}),
			successBody:    reflect.TypeOf(ChangePage{}),
			successMedia:   observeJSONMediaType,
			successHeaders: []string{"X-Observe-Schema", "Cache-Control", "X-Observe-Cursor"},
			statuses:       []int{200, 400, 404, 406, 409, 410, 500, 503},
		},
		{
			id:             "observe.report",
			path:           "/observe/report",
			input:          reflect.TypeOf(ReportRequest{}),
			successBody:    reflect.TypeOf(ReportView{}),
			successMedia:   observeJSONMediaType,
			successHeaders: []string{"X-Observe-Schema", "Cache-Control"},
			statuses:       []int{200, 400, 404, 406, 409, 500, 503},
		},
		{
			id:             "observe.metrics",
			path:           "/observe/metrics",
			input:          reflect.TypeOf(MetricsRequest{}),
			successBody:    nil,
			successMedia:   observeMetricsMediaType,
			successHeaders: []string{"X-Observe-Schema", "Cache-Control"},
			statuses:       []int{200, 400, 404, 406, 409, 500, 503},
		},
	}

	for index, want := range expectations {
		descriptor := observeOperations[index].Descriptor()
		if descriptor.ID != want.id {
			t.Errorf("operation[%d] ID = %q, want %q", index, descriptor.ID, want.id)
		}
		if descriptor.Method != http.MethodGet {
			t.Errorf("%s method = %q, want GET", want.id, descriptor.Method)
		}
		if descriptor.Path != want.path {
			t.Errorf("%s path = %q, want %q", want.id, descriptor.Path, want.path)
		}
		if descriptor.Access != speedhttp.AccessPublic {
			t.Errorf("%s access = %v, want public", want.id, descriptor.Access)
		}
		if descriptor.Tool != nil {
			t.Errorf("%s exports MCP tool %+v, want none", want.id, descriptor.Tool)
		}
		if descriptor.Simple {
			t.Errorf("%s is simple, want reply operation", want.id)
		}
		if descriptor.Request != nil {
			t.Errorf("%s declares request body %+v, want none", want.id, descriptor.Request)
		}
		if descriptor.Input != want.input {
			t.Errorf("%s input = %v, want %v", want.id, descriptor.Input, want.input)
		}
		if descriptor.SuccessStatus != http.StatusOK {
			t.Errorf("%s success status = %d, want 200", want.id, descriptor.SuccessStatus)
		}
		if descriptor.SuccessBody != nil {
			t.Errorf("%s success body = %v, want nil for a reply operation", want.id, descriptor.SuccessBody)
		}
		if got := observeSpec.ResolvePath(descriptor.Path); got != "/api/v1"+want.path {
			t.Errorf("%s resolved path = %q, want %q", want.id, got, "/api/v1"+want.path)
		}
		if got := operationResponseStatuses(descriptor); !reflect.DeepEqual(got, want.statuses) {
			t.Errorf("%s statuses = %v, want %v", want.id, got, want.statuses)
		}

		success := operationResponseAt(t, descriptor, http.StatusOK)
		if success.Body == nil {
			t.Fatalf("%s 200 response has no body", want.id)
		}
		if success.Body.MediaType != want.successMedia {
			t.Errorf("%s 200 media type = %q, want %q", want.id, success.Body.MediaType, want.successMedia)
		}
		if success.Body.Structure != want.successBody {
			t.Errorf("%s 200 structure = %v, want %v", want.id, success.Body.Structure, want.successBody)
		}
		requireHeaderNames(t, want.id+" 200", success, want.successHeaders)
		schemaHeader, _ := operationResponseHeader(success, "X-Observe-Schema")
		if schemaHeader.Value != observeSchema {
			t.Errorf("%s X-Observe-Schema = %q, want %q", want.id, schemaHeader.Value, observeSchema)
		}
		cacheHeader, _ := operationResponseHeader(success, "Cache-Control")
		if cacheHeader.Value != "no-store" {
			t.Errorf("%s Cache-Control = %q, want no-store", want.id, cacheHeader.Value)
		}

		if hasStatus(descriptor, http.StatusUnsupportedMediaType) {
			t.Errorf("%s declares 415, but no request carries a body", want.id)
		}
		if hasStatus(descriptor, http.StatusNotModified) {
			notModified := operationResponseAt(t, descriptor, http.StatusNotModified)
			if notModified.Body != nil {
				t.Errorf("%s 304 response declares a body", want.id)
			}
			requireHeaderNames(t, want.id+" 304", notModified, want.successHeaders)
		}
		if hasStatus(descriptor, http.StatusBadRequest) {
			check400(t, descriptor)
		}
		if hasStatus(descriptor, http.StatusNotFound) {
			notFound := operationResponseAt(t, descriptor, http.StatusNotFound)
			checkProblemStatus(t, want.id, notFound, problem.ProblemTypePrefix+observeNotFoundType, nil)
		}
		if hasStatus(descriptor, http.StatusNotAcceptable) {
			notAcceptable := operationResponseAt(t, descriptor, http.StatusNotAcceptable)
			if notAcceptable.Body == nil || notAcceptable.Body.Structure != reflect.TypeOf(unsupportedAcceptProblem{}) {
				t.Errorf("%s 406 structure = %v, want unsupportedAcceptProblem", want.id, notAcceptable.Body)
			}
			if notAcceptable.ProblemType != "" {
				t.Errorf("%s 406 ProblemType = %q, want empty", want.id, notAcceptable.ProblemType)
			}
		}
		if hasStatus(descriptor, http.StatusGone) {
			gone := operationResponseAt(t, descriptor, http.StatusGone)
			if gone.Body == nil || gone.Body.Structure != reflect.TypeOf(cursorExpiredProblem{}) {
				t.Errorf("%s 410 structure = %v, want cursorExpiredProblem", want.id, gone.Body)
			}
			if gone.ProblemType != problem.ProblemTypePrefix+observeCursorExpiredType {
				t.Errorf("%s 410 ProblemType = %q, want cursor-expired", want.id, gone.ProblemType)
			}
		}
		if hasStatus(descriptor, http.StatusConflict) {
			conflict := operationResponseAt(t, descriptor, http.StatusConflict)
			checkProblemStatus(t, want.id, conflict, "", reflect.TypeOf(conflictProblem{}))
		}
		if hasStatus(descriptor, http.StatusInternalServerError) {
			internal := operationResponseAt(t, descriptor, http.StatusInternalServerError)
			checkProblemStatus(t, want.id, internal, "", nil)
		}
		if hasStatus(descriptor, http.StatusServiceUnavailable) {
			unavailable := operationResponseAt(t, descriptor, http.StatusServiceUnavailable)
			wantShape := reflect.TypeOf(speedhttp.ProblemDocument{})
			if want.id == "observe.report" {
				wantShape = reflect.TypeOf(reportUnavailableProblem{})
			}
			checkProblemStatus(t, want.id, unavailable, problem.ProblemTypePrefix+observeDependencyUnavailableType, wantShape)
			if _, ok := operationResponseHeader(unavailable, "Retry-After"); !ok {
				t.Errorf("%s 503 does not declare Retry-After", want.id)
			}
		}
	}
}

func hasStatus(descriptor speedhttp.OperationDescriptor, status int) bool {
	for _, response := range descriptor.Responses {
		if response.Status == status {
			return true
		}
	}
	return false
}

func checkProblemStatus(t *testing.T, operation string, response speedhttp.Response, problemType string, wantShape reflect.Type) {
	t.Helper()
	if response.Body == nil {
		t.Fatalf("%s %d response has no body", operation, response.Status)
	}
	if response.Body.MediaType != "application/problem+json" {
		t.Errorf("%s %d media type = %q, want application/problem+json", operation, response.Status, response.Body.MediaType)
	}
	if wantShape == nil {
		wantShape = reflect.TypeOf(speedhttp.ProblemDocument{})
	}
	if response.Body.Structure != wantShape {
		t.Errorf("%s %d structure = %v, want %v", operation, response.Status, response.Body.Structure, wantShape)
	}
	if response.ProblemType != problemType {
		t.Errorf("%s %d ProblemType = %q, want %q", operation, response.Status, response.ProblemType, problemType)
	}
}

func check400(t *testing.T, descriptor speedhttp.OperationDescriptor) {
	t.Helper()
	badRequest := operationResponseAt(t, descriptor, http.StatusBadRequest)
	if badRequest.Body == nil || badRequest.Body.Structure != reflect.TypeOf(invalidRequestProblem{}) {
		t.Errorf("%s 400 structure = %v, want invalidRequestProblem", descriptor.ID, badRequest.Body)
	}
	if badRequest.ProblemType != problem.ProblemTypePrefix+observeInvalidRequestType {
		t.Errorf("%s 400 ProblemType = %q, want invalid-request", descriptor.ID, badRequest.ProblemType)
	}
}

// TestOperationsRequestBindings checks each operation's input binds exactly the
// documented Accept, If-None-Match, path and query parameters.
func TestOperationsRequestBindings(t *testing.T) {
	want := map[string]map[string]string{
		"observe.trains": {
			"Accept": "header:Accept",
		},
		"observe.train": {
			"Target":      "path:target",
			"Accept":      "header:Accept",
			"IfNoneMatch": "header:If-None-Match",
		},
		"observe.changes": {
			"Target": "path:target",
			"Cursor": "query:cursor",
			"Wait":   "query:wait",
			"Accept": "header:Accept",
		},
		"observe.report": {
			"Target": "query:target",
			"Since":  "query:since",
			"Accept": "header:Accept",
		},
		"observe.metrics": {
			"Target": "query:target",
			"Accept": "header:Accept",
		},
	}
	for _, declared := range observeOperations {
		descriptor := declared.Descriptor()
		input := descriptor.Input
		if input == nil {
			t.Fatalf("%s has no input", descriptor.ID)
		}
		got := map[string]string{}
		for index := 0; index < input.NumField(); index++ {
			field := input.Field(index)
			tag := ""
			for _, source := range []string{"path", "query", "header", "cookie"} {
				if name := field.Tag.Get(source); name != "" {
					tag = source + ":" + name
					break
				}
			}
			got[field.Name] = tag
		}
		if !reflect.DeepEqual(got, want[descriptor.ID]) {
			t.Errorf("%s bindings = %v, want %v", descriptor.ID, got, want[descriptor.ID])
		}
	}
}

// TestOperationsErrorExtensions checks each extension shape embeds the base
// problem fields and leaves every extension field optional.
func TestOperationsErrorExtensions(t *testing.T) {
	checkEmbeddedProblem := func(t *testing.T, shape reflect.Type) {
		t.Helper()
		field, ok := shape.FieldByName("ProblemDocument")
		if !ok || !field.Anonymous || field.Type != reflect.TypeOf(speedhttp.ProblemDocument{}) {
			t.Errorf("%v does not embed speedhttp.ProblemDocument", shape)
		}
	}
	checkField := func(t *testing.T, shape reflect.Type, name, jsonName string, nullable bool) {
		t.Helper()
		field, ok := shape.FieldByName(name)
		if !ok {
			t.Errorf("%v has no field %s", shape, name)
			return
		}
		if got := field.Tag.Get("json"); got != jsonName {
			t.Errorf("%v.%s json tag = %q, want %q", shape, name, got, jsonName)
		}
		if got := field.Tag.Get("required"); got != "" {
			t.Errorf("%v.%s declares required=%q, want optional", shape, name, got)
		}
		if nullable && field.Tag.Get("nullable") != "true" {
			t.Errorf("%v.%s is not marked nullable", shape, name)
		}
	}

	invalidShape := reflect.TypeOf(invalidRequestProblem{})
	checkEmbeddedProblem(t, invalidShape)
	checkField(t, invalidShape, "Field", "field", true)
	checkField(t, invalidShape, "Allowed", "allowed", true)
	checkField(t, invalidShape, "Target", "target", true)
	checkField(t, invalidShape, "AllowedTargets", "allowed_targets", false)
	checkField(t, invalidShape, "LatestCursor", "latest_cursor", true)

	acceptShape := reflect.TypeOf(unsupportedAcceptProblem{})
	checkEmbeddedProblem(t, acceptShape)
	checkField(t, acceptShape, "SupportedSchemas", "supported_schemas", false)

	expiredShape := reflect.TypeOf(cursorExpiredProblem{})
	checkEmbeddedProblem(t, expiredShape)
	checkField(t, expiredShape, "OldestSupportedCursor", "oldest_supported_cursor", true)
	checkField(t, expiredShape, "LatestCursor", "latest_cursor", true)

	reportShape := reflect.TypeOf(reportUnavailableProblem{})
	checkEmbeddedProblem(t, reportShape)
	checkField(t, reportShape, "Errors", "errors", false)

	conflictShape := reflect.TypeOf(conflictProblem{})
	checkEmbeddedProblem(t, conflictShape)
	checkField(t, conflictShape, "MaxTargets", "max_targets", true)
}

func operationJSONMap(t *testing.T, value any) map[string]any {
	t.Helper()
	encoded, err := json.Marshal(value)
	if err != nil {
		t.Fatalf("json.Marshal(%T): %v", value, err)
	}
	var decoded map[string]any
	if err := json.Unmarshal(encoded, &decoded); err != nil {
		t.Fatalf("json.Unmarshal(%T): %v", value, err)
	}
	return decoded
}

// TestOperationsDTOJSONShapes checks the DTO JSON tags, explicit nulls, empty
// arrays, raw JSON fields, and the omitted first_pass ratio.
func TestOperationsDTOJSONShapes(t *testing.T) {
	requireKeys := func(t *testing.T, context string, object map[string]any, want []string) {
		t.Helper()
		keys := make([]string, 0, len(object))
		for key := range object {
			keys = append(keys, key)
		}
		sort.Strings(keys)
		sort.Strings(want)
		if !reflect.DeepEqual(keys, want) {
			t.Errorf("%s keys = %v, want %v", context, keys, want)
		}
	}

	page := operationJSONMap(t, ChangePage{
		Schema:          "merge-train.observe.changes/v1",
		Cursor:          5,
		NextCursor:      7,
		HasMore:         true,
		SupportedSchema: observeEventSchema,
		Events:          []Change{},
	})
	requireKeys(t, "ChangePage", page, []string{"schema", "cursor", "next_cursor", "has_more", "event_schema", "supported_schema", "unsupported_event_id", "events"})
	for _, key := range []string{"event_schema", "unsupported_event_id"} {
		value, present := page[key]
		if !present || value != nil {
			t.Errorf("ChangePage.%s = %v (present=%v), want present null", key, value, present)
		}
	}
	if page["cursor"] != float64(5) || page["next_cursor"] != float64(7) || page["has_more"] != true {
		t.Errorf("ChangePage numeric fields = %v", page)
	}
	if events, ok := page["events"].([]any); !ok || len(events) != 0 {
		t.Errorf("ChangePage.events = %#v, want empty array", page["events"])
	}

	change := operationJSONMap(t, Change{
		Cursor:  9,
		Schema:  observeEventSchema,
		Type:    "segment_accepted",
		At:      time.Date(2026, 12, 14, 9, 0, 0, 0, time.UTC),
		Target:  "main",
		Payload: map[string]any{"schema_version": 1},
	})
	requireKeys(t, "Change", change, []string{"cursor", "schema", "type", "at", "target", "segment_id", "known", "payload"})
	if segmentID, present := change["segment_id"]; !present || segmentID != nil {
		t.Errorf("Change.segment_id = %v (present=%v), want present null", segmentID, present)
	}
	if known, present := change["known"]; !present || known != false {
		t.Errorf("Change.known = %v (present=%v), want false", known, present)
	}

	failure := json.RawMessage(`{"attempts":1}`)
	train := operationJSONMap(t, TrainView{
		Schema:    "merge-train.observe.train/v1",
		Segments:  []SegmentView{{Blocker: BlockerView{Reason: "none"}, Failure: failure}},
		Breakage:  &BreakageView{Since: time.Time{}, Failing: json.RawMessage(`{"checks":[]}`)},
		Resources: []ResourceView{},
	})
	requireKeys(t, "TrainView", train, []string{"schema", "target", "cursor", "observed_at", "head", "next_base", "phase", "segments", "breakage", "paused", "resources"})
	if value, present := train["paused"]; !present || value != nil {
		t.Errorf("TrainView.paused = %v (present=%v), want present null", value, present)
	}
	if breakage, ok := train["breakage"].(map[string]any); !ok || breakage["failing"] == nil {
		t.Errorf("TrainView.breakage = %#v, want object with failing", train["breakage"])
	}
	if resources, ok := train["resources"].([]any); !ok || len(resources) != 0 {
		t.Errorf("TrainView.resources = %#v, want empty array", train["resources"])
	}
	segments := train["segments"].([]any)
	segment := segments[0].(map[string]any)
	requireKeys(t, "SegmentView", segment, []string{"id", "position", "kind", "branch", "base", "head", "state", "phase", "tag", "requested_by", "accepted_at", "age_seconds", "blocker", "failure"})
	if got := segment["failure"].(map[string]any)["attempts"]; got != float64(1) {
		t.Errorf("segment.failure.attempts = %v, want 1", got)
	}
	blocker := segment["blocker"].(map[string]any)
	requireKeys(t, "BlockerView", blocker, []string{"reason", "detail"})
	if detail, present := blocker["detail"]; !present || detail != nil {
		t.Errorf("blocker.detail = %v (present=%v), want present null", detail, present)
	}

	emptySegment := operationJSONMap(t, SegmentView{Blocker: BlockerView{}})
	if value, present := emptySegment["failure"]; !present || value != nil {
		t.Errorf("SegmentView.failure = %v (present=%v), want present null", value, present)
	}

	resource := operationJSONMap(t, ResourceView{Pool: "hosted", Kind: "hosted"})
	requireKeys(t, "ResourceView", resource, []string{"pool", "kind", "online", "busy", "pending", "max_concurrent_jobs", "in_progress", "available"})
	for _, key := range []string{"max_concurrent_jobs", "available"} {
		if value, present := resource[key]; !present || value != nil {
			t.Errorf("ResourceView.%s = %v (present=%v), want present null", key, value, present)
		}
	}
	maxJobs := 10
	available := 4
	resourceWithValues := operationJSONMap(t, ResourceView{
		Pool: "hosted", Kind: "hosted", MaxConcurrentJobs: &maxJobs, Available: &available,
	})
	if resourceWithValues["max_concurrent_jobs"] != float64(10) || resourceWithValues["available"] != float64(4) {
		t.Errorf("ResourceView nullable values = %v", resourceWithValues)
	}

	breakage := operationJSONMap(t, BreakageView{
		Since:      time.Time{},
		Failing:    json.RawMessage(`{"checks":[]}`),
		LastPassed: nil,
	})
	requireKeys(t, "BreakageView", breakage, []string{"since", "failing", "last_passed"})
	if value, present := breakage["last_passed"]; !present || value != nil {
		t.Errorf("BreakageView.last_passed = %v (present=%v), want present null", value, present)
	}
	lastPassed := "abc123"
	breakageWithLast := operationJSONMap(t, BreakageView{LastPassed: &lastPassed})
	if breakageWithLast["last_passed"] != "abc123" {
		t.Errorf("BreakageView.last_passed = %v, want abc123", breakageWithLast["last_passed"])
	}

	paused := operationJSONMap(t, PausedView{Since: time.Time{}, Reason: "maintenance"})
	requireKeys(t, "PausedView", paused, []string{"since", "reason"})

	fleet := operationJSONMap(t, FleetView{Schema: fleetViewSchema, Targets: []FleetEntry{}})
	requireKeys(t, "FleetView", fleet, []string{"schema", "targets"})
	if targets, ok := fleet["targets"].([]any); !ok || len(targets) != 0 {
		t.Errorf("FleetView.targets = %#v, want empty array", fleet["targets"])
	}
	entry := operationJSONMap(t, FleetEntry{Target: "main", Source: "configured", Phase: "idle"})
	requireKeys(t, "FleetEntry", entry, []string{"target", "source", "phase", "cursor", "head", "next_base", "open_segments", "failed_segments", "broken", "paused", "observed_at"})

	half := 0.5
	report := operationJSONMap(t, ReportView{
		Schema:  observeReportSchema,
		Targets: []TargetReport{},
		Total:   ReportTotals{VoidedByReason: map[string]int{}},
		Errors:  []ReportError{},
	})
	requireKeys(t, "ReportView", report, []string{"schema", "from", "to", "targets", "total", "errors"})
	for _, key := range []string{"targets", "errors"} {
		if items, ok := report[key].([]any); !ok || len(items) != 0 {
			t.Errorf("ReportView.%s = %#v, want empty array", key, report[key])
		}
	}

	closedAt := time.Date(2026, 12, 14, 11, 0, 0, 0, time.UTC)
	targetReport := operationJSONMap(t, TargetReport{
		Target:      "main",
		Landed:      []reportLanded{{SegmentID: 1, Base: "b", Head: "h", LandedAt: time.Time{}, DurationSeconds: 5}},
		Voided:      []reportVoided{{SegmentID: 2, Reason: "cancelled", ReasonDetail: "why", VoidedAt: time.Time{}}},
		Checks:      reportChecks{Runs: 1, Passed: 1, Failed: 0, MedianRunSeconds: 5},
		Rates:       reportRates{FirstPass: &half, FirstPassNumerator: 1, FirstPassDenominator: 2, MedianTimeToLandSeconds: 5},
		Breakages:   []reportBreakage{{Since: time.Time{}, Failing: json.RawMessage(`[]`), ClosedAt: &closedAt}},
		Performance: json.RawMessage(`{"histograms":[]}`),
		HasMore:     json.RawMessage(`{"landed":false}`),
	})
	requireKeys(t, "TargetReport", targetReport, []string{"target", "landed", "voided", "checks", "rates", "breakages", "retries", "urgent_inserts", "performance", "has_more"})
	if _, present := targetReport["from"]; present {
		t.Error("TargetReport serialized from")
	}
	if _, present := targetReport["to"]; present {
		t.Error("TargetReport serialized to")
	}
	requireKeys(t, "reportLanded", targetReport["landed"].([]any)[0].(map[string]any), []string{"segment_id", "tag", "base", "head", "landed_at", "duration_seconds"})
	requireKeys(t, "reportVoided", targetReport["voided"].([]any)[0].(map[string]any), []string{"segment_id", "tag", "reason", "reason_detail", "voided_at"})
	requireKeys(t, "reportChecks", targetReport["checks"].(map[string]any), []string{"runs", "passed", "failed", "median_run_seconds"})
	requireKeys(t, "reportRates", targetReport["rates"].(map[string]any), []string{"first_pass", "first_pass_numerator", "first_pass_denominator", "median_time_to_land_seconds"})
	requireKeys(t, "reportBreakage", targetReport["breakages"].([]any)[0].(map[string]any), []string{"since", "failing", "closed_at"})
	if got := targetReport["performance"].(map[string]any); got["histograms"] == nil {
		t.Errorf("TargetReport.performance = %#v, want raw object", got)
	}
	if got := targetReport["has_more"].(map[string]any); got["landed"] != false {
		t.Errorf("TargetReport.has_more = %#v, want raw object", got)
	}
	openTarget := operationJSONMap(t, TargetReport{
		Target:      "main",
		Landed:      []reportLanded{},
		Voided:      []reportVoided{},
		Breakages:   []reportBreakage{},
		Performance: json.RawMessage(`null`),
		HasMore:     json.RawMessage(`{"landed":false}`),
	})
	requireKeys(t, "TargetReport rates without first_pass", openTarget["rates"].(map[string]any), []string{"first_pass_numerator", "first_pass_denominator", "median_time_to_land_seconds"})
	for _, key := range []string{"landed", "voided", "breakages"} {
		if items, ok := openTarget[key].([]any); !ok || len(items) != 0 {
			t.Errorf("TargetReport.%s = %#v, want empty array", key, openTarget[key])
		}
	}
	if openTarget["performance"] != nil {
		t.Errorf("TargetReport.performance raw null = %#v, want null", openTarget["performance"])
	}
	openBreakage := operationJSONMap(t, reportBreakage{Since: time.Time{}, Failing: json.RawMessage(`[]`)})
	requireKeys(t, "reportBreakage open", openBreakage, []string{"since", "failing"})

	totals := operationJSONMap(t, ReportTotals{VoidedByReason: map[string]int{}})
	requireKeys(t, "ReportTotals", totals, []string{"landed", "voided_by_reason", "check_runs", "check_passed", "check_failed", "first_pass_numerator", "first_pass_denominator", "median_time_to_land_seconds", "open_breakages", "breakage_seconds", "retries", "urgent_inserts"})
	if _, present := totals["first_pass"]; present {
		t.Error("ReportTotals with nil FirstPass serialized first_pass")
	}
	if voided, ok := totals["voided_by_reason"].(map[string]any); !ok || len(voided) != 0 {
		t.Errorf("ReportTotals.voided_by_reason = %#v, want empty object", totals["voided_by_reason"])
	}
	totals = operationJSONMap(t, ReportTotals{VoidedByReason: map[string]int{}, FirstPass: &half})
	if totals["first_pass"] != 0.5 {
		t.Errorf("ReportTotals.first_pass = %v, want 0.5", totals["first_pass"])
	}
	requireKeys(t, "ReportTotals with first_pass", totals, []string{"landed", "voided_by_reason", "check_runs", "check_passed", "check_failed", "first_pass", "first_pass_numerator", "first_pass_denominator", "median_time_to_land_seconds", "open_breakages", "breakage_seconds", "retries", "urgent_inserts"})

	reportError := operationJSONMap(t, ReportError{Target: "main", Cause: "down"})
	requireKeys(t, "ReportError", reportError, []string{"target", "cause"})
	if reportError["target"] != "main" || reportError["cause"] != "down" {
		t.Errorf("ReportError JSON = %v", reportError)
	}

	typeSchema := operationJSONMap(t, TrainView{})
	requireKeys(t, "zero TrainView", typeSchema, []string{"schema", "target", "cursor", "observed_at", "head", "next_base", "phase", "segments", "breakage", "paused", "resources"})
}
