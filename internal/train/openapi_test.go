package train

import (
	"bytes"
	"encoding/json"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/google/jsonschema-go/jsonschema"

	"github.com/wangzw/merge-train/internal/version"
)

// TestOpenAPIDocumentMatchesGenerated checks that the embedded OpenAPI document matches the generated fragment byte for byte.
func TestOpenAPIDocumentMatchesGenerated(t *testing.T) {
	generated, err := generateOpenAPIDocument()
	if err != nil {
		t.Fatalf("generating the OpenAPI fragment: %v", err)
	}
	if os.Getenv("UPDATE") == "1" {
		if err := os.WriteFile("openapi/train.json", generated, 0o644); err != nil {
			t.Fatalf("writing openapi/train.json: %v", err)
		}
		return
	}
	stored, err := os.ReadFile("openapi/train.json")
	if err != nil {
		t.Fatalf("reading openapi/train.json: %v", err)
	}
	if !bytes.Equal(generated, stored) {
		t.Fatalf("openapi/train.json is stale: stored file is %d bytes, generated document is %d bytes; run UPDATE=1 go test ./internal/train -run 'TestOpenAPI'",
			len(stored), len(generated))
	}
	if !bytes.Equal(generated, trainOpenAPIDocument) {
		t.Fatalf("embedded openapi/train.json is stale: embedded file is %d bytes, generated document is %d bytes",
			len(trainOpenAPIDocument), len(generated))
	}
}

// TestOpenAPIGenerationIsStable checks that repeated OpenAPI generation produces identical output.
func TestOpenAPIGenerationIsStable(t *testing.T) {
	first, err := generateOpenAPIDocument()
	if err != nil {
		t.Fatalf("first generation: %v", err)
	}
	second, err := generateOpenAPIDocument()
	if err != nil {
		t.Fatalf("second generation: %v", err)
	}
	if !bytes.Equal(first, second) {
		t.Fatalf("two generations differ: %d and %d bytes", len(first), len(second))
	}
}

// TestOpenAPIDocumentStructure checks the OpenAPI title, version, paths, methods and operation ids.
func TestOpenAPIDocumentStructure(t *testing.T) {
	var document map[string]any
	if err := json.Unmarshal(readOpenAPIDocument(t), &document); err != nil {
		t.Fatalf("decoding train.json: %v", err)
	}
	if got := document["openapi"]; got != "3.1.0" {
		t.Errorf("openapi = %v, want 3.1.0", got)
	}
	info, _ := document["info"].(map[string]any)
	if info["title"] != trainOpenAPITitle {
		t.Errorf("info.title = %v, want %q", info["title"], trainOpenAPITitle)
	}
	if info["version"] != version.Version {
		t.Errorf("info.version = %v, want %q", info["version"], version.Version)
	}

	paths, _ := document["paths"].(map[string]any)
	seen := map[string]struct{ method, path string }{}
	for path, rawItem := range paths {
		item, _ := rawItem.(map[string]any)
		for method, rawOperation := range item {
			operation, ok := rawOperation.(map[string]any)
			if !ok {
				continue
			}
			id, _ := operation["operationId"].(string)
			if id == "" {
				continue
			}
			if _, duplicate := seen[id]; duplicate {
				t.Errorf("operationId %q appears more than once", id)
			}
			seen[id] = struct{ method, path string }{method: method, path: path}
		}
	}
	for _, descriptor := range trainOperations {
		expected := descriptor.Descriptor()
		got, ok := seen[expected.ID]
		if !ok {
			t.Errorf("operation %s is missing from train.json", expected.ID)
			continue
		}
		if got.method != strings.ToLower(expected.Method) {
			t.Errorf("operation %s method = %s, want %s", expected.ID, got.method, strings.ToLower(expected.Method))
		}
		wantPath := openAPIPath(expected.Path)
		if got.path != wantPath {
			t.Errorf("operation %s path = %s, want %s", expected.ID, got.path, wantPath)
		}
	}

	components, _ := document["components"].(map[string]any)
	schemas, _ := components["schemas"].(map[string]any)
	if _, ok := schemas["Problem"]; !ok {
		t.Errorf("train.json has no shared Problem schema")
	}

	watch := operationAt(t, document, "get", "/trains/{target}/watch")
	responses, _ := watch["responses"].(map[string]any)
	var success2xx []string
	for status, rawResponse := range responses {
		if len(status) == 3 && status[0] == '2' {
			success2xx = append(success2xx, status)
			response, _ := rawResponse.(map[string]any)
			content, _ := response["content"].(map[string]any)
			if _, ok := content["text/event-stream"]; !ok {
				t.Errorf("train.watch response %s media types = %v, want text/event-stream", status, keys(content))
			}
			if len(content) != 1 {
				t.Errorf("train.watch response %s carries %v, want only text/event-stream", status, keys(content))
			}
		}
	}
	if !slices.Equal(success2xx, []string{"200"}) {
		t.Errorf("train.watch 2xx statuses = %v, want [200]", success2xx)
	}
	if _, ok := watch["x-speed-mcp"]; ok {
		t.Errorf("train.watch operation carries x-speed-mcp, want no MCP export")
	}
	status := operationAt(t, document, "get", "/trains/{target}/status")
	if _, ok := status["x-speed-mcp"]; !ok {
		t.Errorf("train.status operation lacks x-speed-mcp, want an MCP export")
	}
	for _, id := range []string{"train.status", "train.submit", "train.cancel", "train.retry", "train.accept", "train.events", "train.report", "train.sync", "train.pause", "train.resume", "train.config"} {
		operation := operationByID(t, document, id)
		responses, _ := operation["responses"].(map[string]any)
		response, _ := responses["200"].(map[string]any)
		content, _ := response["content"].(map[string]any)
		if _, ok := content["application/json"]; !ok {
			t.Errorf("%s 200 media types = %v, want application/json", id, keys(content))
		}
	}
}

// TestOpenAPIErrorSchemasCarryExtensions checks that declared error schemas carry their extension fields.
func TestOpenAPIErrorSchemasCarryExtensions(t *testing.T) {
	var document map[string]any
	if err := json.Unmarshal(readOpenAPIDocument(t), &document); err != nil {
		t.Fatalf("decoding train.json: %v", err)
	}
	components, _ := document["components"].(map[string]any)
	schemas, _ := components["schemas"].(map[string]any)

	propertiesOf := func(schemaName string) map[string]any {
		raw, ok := schemas[schemaName]
		if !ok {
			t.Fatalf("component schema %q is missing; components: %v", schemaName, keys(schemas))
		}
		schema, _ := raw.(map[string]any)
		properties, ok := schema["properties"].(map[string]any)
		if !ok {
			t.Fatalf("component schema %q has no properties: %v", schemaName, schema)
		}
		return properties
	}

	conflict := propertiesOf("ConflictErrorBody")
	for _, name := range []string{"type", "title", "status", "detail", "next_base", "current_target_head", "insert_points", "actual_head", "branch_in_flight", "capacity", "max_targets", "landing_segment_id"} {
		if _, ok := conflict[name]; !ok {
			t.Errorf("ConflictErrorBody is missing property %q", name)
		}
	}
	conflictSchema := schemas["ConflictErrorBody"].(map[string]any)
	required := stringSlice(conflictSchema["required"])
	for _, name := range []string{"next_base", "current_target_head", "insert_points", "actual_head", "branch_in_flight", "capacity", "max_targets", "landing_segment_id"} {
		if slices.Contains(required, name) {
			t.Errorf("extension property %q is marked required", name)
		}
	}

	invalid := propertiesOf("InvalidRequestErrorBody")
	for _, name := range []string{"type", "title", "status", "detail", "target", "allowed_targets"} {
		if _, ok := invalid[name]; !ok {
			t.Errorf("InvalidRequestErrorBody is missing property %q", name)
		}
	}

	eventsInvalid := propertiesOf("EventsInvalidRequestErrorBody")
	for _, name := range []string{"target", "allowed_targets", "latest_cursor"} {
		if _, ok := eventsInvalid[name]; !ok {
			t.Errorf("EventsInvalidRequestErrorBody is missing property %q", name)
		}
	}

	expired := propertiesOf("CursorExpiredErrorBody")
	for _, name := range []string{"type", "title", "status", "detail", "oldest_supported_cursor", "latest_cursor"} {
		if _, ok := expired[name]; !ok {
			t.Errorf("CursorExpiredErrorBody is missing property %q", name)
		}
	}
}

// TestOpenAPIRequestAndResponseSchemas checks that request and response schemas cover every documented field.
func TestOpenAPIRequestAndResponseSchemas(t *testing.T) {
	var document map[string]any
	if err := json.Unmarshal(readOpenAPIDocument(t), &document); err != nil {
		t.Fatalf("decoding train.json: %v", err)
	}
	components, _ := document["components"].(map[string]any)
	schemas, _ := components["schemas"].(map[string]any)

	responseFields := map[string][]string{
		"StatusResponse":  {"target", "target_head", "next_base", "segments", "resources", "broken", "paused", "observed_at", "cursor"},
		"SegmentStatus":   {"segment_id", "kind", "branch", "base", "head", "state", "check_pr", "tag", "requested_by", "accepted_at", "blocked_by", "blocked_detail", "failure"},
		"ResourceStatus":  {"online", "busy", "max_concurrent_jobs", "in_progress", "pending", "available"},
		"FailureEvidence": {"checks", "diff_files", "diff_file_count", "attempts"},
		"FailureCheck":    {"check", "app_id", "source", "run_id", "job", "tests", "conclusion", "state", "log_url", "target_url"},
		"Event":           {"id", "type", "at", "target", "schema_version", "segment_id", "kind", "branch", "base", "head", "tag", "requested_by", "reason", "reason_detail", "by", "next_base", "voided_segments", "run_ids", "run_id", "run_url", "trigger", "started_at", "ended_at", "verdict", "conclusion", "failed_jobs", "failed_tests", "failure", "accepted_failure", "landed_at", "duration_seconds", "since", "closed_at", "failing", "last_passed", "fixed_by", "previous_head", "new_head", "last_head"},
		"SubmitResponse":  {"segment_id", "state", "position", "accepted_at", "voided_segments", "cursor"},
		"CancelResponse":  {"voided_segments", "next_base", "cursor"},
		"RetryResponse":   {"state", "cursor"},
		"AcceptResponse":  {"state", "cursor"},
		"EventsResponse":  {"events", "next_cursor", "has_more"},
		"ReportResponse":  {"target", "from", "to", "landed", "voided", "checks", "rates", "breakages", "retries", "urgent_inserts", "performance", "has_more"},
		"ReportLanded":    {"segment_id", "tag", "base", "head", "landed_at", "duration_seconds"},
		"ReportVoided":    {"segment_id", "tag", "reason", "reason_detail", "voided_at"},
		"SyncResponse":    {"cursor", "observed_at"},
		"PauseResponse":   {"state", "since", "reason", "landing_segment_id"},
		"ResumeResponse":  {"state"},
		"ConfigResponse":  {"default_target", "allowed_targets", "max_targets", "targets", "train_capacity", "poll_interval", "failure_timeout", "max_concurrent_jobs", "self_hosted_labels", "history_retention", "event_retention", "cleanup_interval"},
		"TargetConfig":    {"name", "source"},
	}
	for schemaName, fields := range responseFields {
		raw, ok := schemas[schemaName].(map[string]any)
		if !ok {
			t.Errorf("component schema %q is missing", schemaName)
			continue
		}
		properties, _ := raw["properties"].(map[string]any)
		for _, field := range fields {
			if _, ok := properties[field]; !ok {
				t.Errorf("component schema %q lacks property %q", schemaName, field)
			}
		}
	}
	tagDescriptionNeedles := map[string][]string{
		"ReportLanded": {"empty when no tag was supplied"},
		"ReportVoided": {"empty when no tag was supplied", "segment record is no longer available"},
	}
	for _, schemaName := range []string{"ReportLanded", "ReportVoided"} {
		raw, ok := schemas[schemaName].(map[string]any)
		if !ok {
			continue
		}
		if required := stringSlice(raw["required"]); !slices.Contains(required, "tag") {
			t.Errorf("component schema %q required = %v, want tag required", schemaName, required)
		}
		properties, _ := raw["properties"].(map[string]any)
		tagSchema, _ := properties["tag"].(map[string]any)
		if tagSchema["type"] != "string" {
			t.Errorf("component schema %q tag type = %v, want string", schemaName, tagSchema["type"])
		}
		description, _ := tagSchema["description"].(string)
		for _, needle := range tagDescriptionNeedles[schemaName] {
			if !strings.Contains(description, needle) {
				t.Errorf("component schema %q tag description = %q, want it to mention %q", schemaName, description, needle)
			}
		}
	}

	statusComponent := openAPIComponentSchema(t, document, "StatusResponse")
	statusProperties, _ := statusComponent["properties"].(map[string]any)
	observedAtSchema, _ := statusProperties["observed_at"].(map[string]any)
	observedAtDescription, _ := observedAtSchema["description"].(string)
	for _, needle := range []string{
		"the target head in the snapshot was last recorded from GitHub",
		"updated by the periodic tick, sync or landing",
		"submit validation also reads GitHub but does not update it",
		"not the time of this query",
		"earlier than this call",
		"accepted_at of a segment in the same response",
	} {
		if !strings.Contains(observedAtDescription, needle) {
			t.Errorf("StatusResponse.observed_at description = %q, want it to mention %q", observedAtDescription, needle)
		}
	}

	bodyFields := map[string]struct {
		properties []string
		required   []string
	}{
		"train.submit": {[]string{"target", "branch", "head", "base", "tag", "requested_by", "mode", "reason"}, []string{"target", "branch", "head", "base", "requested_by"}},
		"train.cancel": {[]string{"reason", "requested_by"}, []string{"reason", "requested_by"}},
		"train.retry":  {[]string{"requested_by"}, []string{"requested_by"}},
		"train.accept": {[]string{"reason", "requested_by"}, []string{"reason", "requested_by"}},
		"train.pause":  {[]string{"reason", "requested_by"}, []string{"reason", "requested_by"}},
		"train.resume": {[]string{"reason", "requested_by"}, []string{"requested_by"}},
	}
	for id, want := range bodyFields {
		operation := operationByID(t, document, id)
		requestBody, _ := operation["requestBody"].(map[string]any)
		if requestBody == nil {
			t.Errorf("%s has no requestBody", id)
			continue
		}
		if requestBody["required"] != true {
			t.Errorf("%s requestBody required = %v, want true", id, requestBody["required"])
		}
		schema := inlineSchemaFromContent(t, requestBody["content"])
		properties, _ := schema["properties"].(map[string]any)
		gotProperties := make([]string, 0, len(properties))
		for name := range properties {
			gotProperties = append(gotProperties, name)
		}
		slices.Sort(gotProperties)
		wantProperties := append([]string(nil), want.properties...)
		slices.Sort(wantProperties)
		if !slices.Equal(gotProperties, wantProperties) {
			t.Errorf("%s body properties = %v, want %v", id, gotProperties, wantProperties)
		}
		required := stringSlice(schema["required"])
		slices.Sort(required)
		wantRequired := append([]string(nil), want.required...)
		slices.Sort(wantRequired)
		if !slices.Equal(required, wantRequired) {
			t.Errorf("%s body required = %v, want %v", id, required, wantRequired)
		}
		if schema["additionalProperties"] != false {
			t.Errorf("%s body additionalProperties = %v, want false", id, schema["additionalProperties"])
		}
	}

	parameterFields := map[string]struct {
		path  []string
		query []string
	}{
		"train.status": {path: []string{"target"}},
		"train.watch":  {path: []string{"target"}},
		"train.cancel": {path: []string{"id"}},
		"train.retry":  {path: []string{"id"}},
		"train.accept": {path: []string{"id"}},
		"train.events": {path: []string{"target"}, query: []string{"since", "wait", "limit", "until"}},
		"train.report": {path: []string{"target"}, query: []string{"since", "limit"}},
		"train.sync":   {path: []string{"target"}},
		"train.pause":  {path: []string{"target"}},
		"train.resume": {path: []string{"target"}},
		"train.config": {},
	}
	for id, want := range parameterFields {
		operation := operationByID(t, document, id)
		var pathNames, queryNames []string
		parameters, _ := operation["parameters"].([]any)
		for _, rawParameter := range parameters {
			parameter, _ := rawParameter.(map[string]any)
			name, _ := parameter["name"].(string)
			switch parameter["in"] {
			case "path":
				pathNames = append(pathNames, name)
				if parameter["required"] != true {
					t.Errorf("%s path parameter %q is not required", id, name)
				}
			case "query":
				queryNames = append(queryNames, name)
			}
		}
		slices.Sort(pathNames)
		slices.Sort(queryNames)
		wantPath := append([]string(nil), want.path...)
		wantQuery := append([]string(nil), want.query...)
		slices.Sort(wantPath)
		slices.Sort(wantQuery)
		if !slices.Equal(pathNames, wantPath) {
			t.Errorf("%s path parameters = %v, want %v", id, pathNames, wantPath)
		}
		if !slices.Equal(queryNames, wantQuery) {
			t.Errorf("%s query parameters = %v, want %v", id, queryNames, wantQuery)
		}
	}

	responseRefs := map[string]map[string]string{
		"train.status": {"200": "StatusResponse", "400": "InvalidRequestErrorBody", "404": "Problem", "409": "ConflictErrorBody", "500": "Problem", "502": "Problem", "503": "Problem"},
		"train.submit": {"200": "SubmitResponse", "400": "InvalidRequestErrorBody", "404": "Problem", "409": "ConflictErrorBody", "413": "Problem", "415": "Problem", "500": "Problem", "502": "Problem", "503": "Problem"},
		"train.cancel": {"200": "CancelResponse", "400": "Problem", "404": "Problem", "409": "ConflictErrorBody", "413": "Problem", "415": "Problem", "500": "Problem"},
		"train.retry":  {"200": "RetryResponse", "400": "Problem", "404": "Problem", "409": "Problem", "413": "Problem", "415": "Problem", "500": "Problem"},
		"train.accept": {"200": "AcceptResponse", "400": "Problem", "404": "Problem", "409": "Problem", "413": "Problem", "415": "Problem", "500": "Problem"},
		"train.events": {"200": "EventsResponse", "400": "EventsInvalidRequestErrorBody", "404": "Problem", "410": "CursorExpiredErrorBody", "500": "Problem"},
		"train.watch":  {"400": "InvalidRequestErrorBody", "404": "Problem", "409": "ConflictErrorBody", "500": "Problem", "502": "Problem", "503": "Problem"},
		"train.report": {"200": "ReportResponse", "400": "InvalidRequestErrorBody", "404": "Problem", "500": "Problem"},
		"train.sync":   {"200": "SyncResponse", "400": "InvalidRequestErrorBody", "404": "Problem", "409": "Problem", "500": "Problem", "502": "Problem", "503": "Problem", "504": "Problem"},
		"train.pause":  {"200": "PauseResponse", "400": "InvalidRequestErrorBody", "404": "Problem", "413": "Problem", "415": "Problem", "500": "Problem"},
		"train.resume": {"200": "ResumeResponse", "400": "InvalidRequestErrorBody", "404": "Problem", "409": "Problem", "413": "Problem", "415": "Problem", "500": "Problem"},
		"train.config": {"200": "ConfigResponse", "500": "Problem"},
	}
	for id, refs := range responseRefs {
		operation := operationByID(t, document, id)
		responses, _ := operation["responses"].(map[string]any)
		for status, wantRef := range refs {
			response, ok := responses[status].(map[string]any)
			if !ok {
				t.Errorf("%s has no %s response", id, status)
				continue
			}
			if gotRef := responseSchemaRef(t, response); gotRef != wantRef {
				t.Errorf("%s %s response references %q, want %q", id, status, gotRef, wantRef)
			}
		}
	}
}

// TestOpenAPIPausedStatusUnionSchema checks that the paused schema accepts both false and the pause object.
func TestOpenAPIPausedStatusUnionSchema(t *testing.T) {
	var document map[string]any
	if err := json.Unmarshal(readOpenAPIDocument(t), &document); err != nil {
		t.Fatalf("decoding train.json: %v", err)
	}
	component := openAPIComponentSchema(t, document, "PausedStatus")
	oneOf, ok := component["oneOf"].([]any)
	if !ok || len(oneOf) != 2 {
		t.Fatalf("PausedStatus schema oneOf = %#v, want two union branches", component["oneOf"])
	}
	resolved := resolveJSONSchema(t, component)
	if err := resolved.Validate(false); err != nil {
		t.Errorf("PausedStatus schema rejects false: %v", err)
	}
	since := time.Date(2026, 12, 14, 9, 50, 0, 0, time.UTC)
	paused := map[string]any{"since": since.Format(time.RFC3339), "reason": "GitHub incident"}
	if err := resolved.Validate(paused); err != nil {
		t.Errorf("PausedStatus schema rejects pause object: %v", err)
	}
	if err := resolved.Validate(true); err == nil {
		t.Error("PausedStatus schema accepts true, want only false or an object")
	}
	if err := resolved.Validate(map[string]any{"since": since.Format(time.RFC3339)}); err == nil {
		t.Error("PausedStatus schema accepts an object without reason")
	}
	for _, value := range []any{PausedStatus{}, PausedStatus{Paused: true, Since: since, Reason: "GitHub incident"}} {
		encoded, err := json.Marshal(value)
		if err != nil {
			t.Fatalf("marshalling PausedStatus: %v", err)
		}
		var instance any
		if err := json.Unmarshal(encoded, &instance); err != nil {
			t.Fatalf("decoding marshalled PausedStatus %s: %v", encoded, err)
		}
		if err := resolved.Validate(instance); err != nil {
			t.Errorf("PausedStatus schema rejects runtime value %s: %v", encoded, err)
		}
	}
}

// TestOpenAPISubmitResponseStateEnum checks that the submit response state enum allows every open segment state.
func TestOpenAPISubmitResponseStateEnum(t *testing.T) {
	var document map[string]any
	if err := json.Unmarshal(readOpenAPIDocument(t), &document); err != nil {
		t.Fatalf("decoding train.json: %v", err)
	}
	component := openAPIComponentSchema(t, document, "SubmitResponse")
	required := stringSlice(component["required"])
	positionIndex := slices.Index(required, "position")
	if positionIndex < 0 || !slices.Contains(required, "accepted_at") {
		t.Errorf("SubmitResponse required = %v, want position and accepted_at", required)
	} else if acceptedIndex := slices.Index(required, "accepted_at"); acceptedIndex != positionIndex+1 {
		t.Errorf("SubmitResponse required = %v, want accepted_at immediately after position", required)
	}
	properties, _ := component["properties"].(map[string]any)
	acceptedAtSchema, ok := properties["accepted_at"].(map[string]any)
	if !ok {
		t.Fatalf("SubmitResponse has no accepted_at property: %#v", properties)
	}
	if acceptedAtSchema["format"] != "date-time" || acceptedAtSchema["type"] != "string" {
		t.Errorf("SubmitResponse.accepted_at schema = %#v, want date-time string", acceptedAtSchema)
	}
	if got := acceptedAtSchema["description"]; got != "When the segment was accepted, in UTC." {
		t.Errorf("SubmitResponse.accepted_at description = %#v, want the train.status accepted_at description", got)
	}
	resolved := resolveJSONSchema(t, component)
	states := []string{"accepted", "checking", "passed", "failed"}
	for _, state := range states {
		doc := map[string]any{
			"segment_id":      float64(1),
			"state":           state,
			"position":        float64(1),
			"accepted_at":     "2026-12-14T09:00:00Z",
			"voided_segments": []any{},
			"cursor":          float64(2),
		}
		if err := resolved.Validate(doc); err != nil {
			t.Errorf("SubmitResponse schema rejects state %q: %v", state, err)
		}
	}
	bad := map[string]any{
		"segment_id":      float64(1),
		"state":           "voided",
		"position":        float64(1),
		"accepted_at":     "2026-12-14T09:00:00Z",
		"voided_segments": []any{},
		"cursor":          float64(2),
	}
	if err := resolved.Validate(bad); err == nil {
		t.Error("SubmitResponse schema accepts state voided")
	}
	stateSchema, ok := component["properties"].(map[string]any)["state"].(map[string]any)
	if !ok {
		t.Fatalf("SubmitResponse has no state property: %#v", component["properties"])
	}
	enum := stringSlice(stateSchema["enum"])
	want := append([]string(nil), states...)
	slices.Sort(enum)
	slices.Sort(want)
	if !slices.Equal(enum, want) {
		t.Errorf("SubmitResponse.state enum = %v, want %v", stringSlice(stateSchema["enum"]), states)
	}
}

// TestOpenAPIResourceStatusHostedLimitNullability checks that hosted max_concurrent_jobs is nullable in the schema.
func TestOpenAPIResourceStatusHostedLimitNullability(t *testing.T) {
	var document map[string]any
	if err := json.Unmarshal(readOpenAPIDocument(t), &document); err != nil {
		t.Fatalf("decoding train.json: %v", err)
	}
	component := openAPIComponentSchema(t, document, "ResourceStatus")
	properties, _ := component["properties"].(map[string]any)
	maxSchema, ok := properties["max_concurrent_jobs"].(map[string]any)
	if !ok {
		t.Fatalf("ResourceStatus has no max_concurrent_jobs schema: %#v", keys(properties))
	}
	if !schemaAllowsTypes(t, maxSchema, "null", "integer") {
		t.Errorf("max_concurrent_jobs schema = %#v, want nullable integer", maxSchema)
	}
	required := stringSlice(component["required"])
	for _, optional := range []string{"online", "busy", "max_concurrent_jobs", "in_progress"} {
		if slices.Contains(required, optional) {
			t.Errorf("ResourceStatus marks %q required across self-hosted and hosted pools", optional)
		}
	}
}

func inlineSchemaFromContent(t *testing.T, raw any) map[string]any {
	t.Helper()
	content, ok := raw.(map[string]any)
	if !ok {
		t.Fatalf("content is %T, want object", raw)
	}
	media, ok := content["application/json"].(map[string]any)
	if !ok {
		t.Fatalf("content %v has no application/json media type", keys(content))
	}
	schema, ok := media["schema"].(map[string]any)
	if !ok {
		t.Fatalf("application/json schema is %T, want object", media["schema"])
	}
	return schema
}

func responseSchemaRef(t *testing.T, response map[string]any) string {
	t.Helper()
	content, _ := response["content"].(map[string]any)
	for _, mediaType := range keys(content) {
		if mediaType != "application/json" && mediaType != "application/problem+json" {
			continue
		}
		media, _ := content[mediaType].(map[string]any)
		schema, _ := media["schema"].(map[string]any)
		ref, _ := schema["$ref"].(string)
		if name, ok := strings.CutPrefix(ref, "#/components/schemas/"); ok {
			return name
		}
	}
	t.Fatalf("response has no component schema reference: %v", response)
	return ""
}

func readOpenAPIDocument(t *testing.T) []byte {
	t.Helper()
	raw, err := os.ReadFile("openapi/train.json")
	if err != nil {
		t.Fatalf("reading openapi/train.json: %v", err)
	}
	return raw
}

func operationAt(t *testing.T, document map[string]any, method, path string) map[string]any {
	t.Helper()
	paths, _ := document["paths"].(map[string]any)
	item, ok := paths[path].(map[string]any)
	if !ok {
		t.Fatalf("path %q is missing from train.json", path)
	}
	operation, ok := item[method].(map[string]any)
	if !ok {
		t.Fatalf("%s %s is missing from train.json", method, path)
	}
	return operation
}

func operationByID(t *testing.T, document map[string]any, id string) map[string]any {
	t.Helper()
	paths, _ := document["paths"].(map[string]any)
	for _, rawItem := range paths {
		item, _ := rawItem.(map[string]any)
		for _, rawOperation := range item {
			operation, ok := rawOperation.(map[string]any)
			if ok && operation["operationId"] == id {
				return operation
			}
		}
	}
	t.Fatalf("operation %s is missing from train.json", id)
	return nil
}

func stringSlice(raw any) []string {
	items, ok := raw.([]any)
	if !ok {
		return nil
	}
	out := make([]string, 0, len(items))
	for _, item := range items {
		if value, ok := item.(string); ok {
			out = append(out, value)
		}
	}
	return out
}

func keys(values map[string]any) []string {
	out := make([]string, 0, len(values))
	for key := range values {
		out = append(out, key)
	}
	slices.Sort(out)
	return out
}

func openAPIComponentSchema(t *testing.T, document map[string]any, name string) map[string]any {
	t.Helper()
	components, _ := document["components"].(map[string]any)
	schemas, _ := components["schemas"].(map[string]any)
	component, ok := schemas[name].(map[string]any)
	if !ok {
		t.Fatalf("component schema %q is missing", name)
	}
	return component
}

func resolveJSONSchema(t *testing.T, schema map[string]any) *jsonschema.Resolved {
	t.Helper()
	encoded, err := json.Marshal(schema)
	if err != nil {
		t.Fatalf("marshaling schema: %v", err)
	}
	var value jsonschema.Schema
	if err := json.Unmarshal(encoded, &value); err != nil {
		t.Fatalf("decoding schema %s: %v", encoded, err)
	}
	resolved, err := value.Resolve(nil)
	if err != nil {
		t.Fatalf("resolving schema %s: %v", encoded, err)
	}
	return resolved
}

func schemaAllowsTypes(t *testing.T, schema map[string]any, want ...string) bool {
	t.Helper()
	var got []string
	switch typ := schema["type"].(type) {
	case string:
		got = []string{typ}
	case []any:
		for _, item := range typ {
			name, ok := item.(string)
			if !ok {
				t.Fatalf("schema type item is %T, want string", item)
			}
			got = append(got, name)
		}
	default:
		return false
	}
	wantCopy := append([]string(nil), want...)
	slices.Sort(got)
	slices.Sort(wantCopy)
	return slices.Equal(got, wantCopy)
}

func openAPIPath(path string) string {
	var out []byte
	for i := 0; i < len(path); i++ {
		if path[i] == ':' {
			out = append(out, '{')
			for i+1 < len(path) && path[i+1] != '/' {
				i++
				out = append(out, path[i])
			}
			out = append(out, '}')
			continue
		}
		out = append(out, path[i])
	}
	return string(out)
}
