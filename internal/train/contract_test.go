package train

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	speedhttp "github.com/vislake/speed/pkg/http"

	"github.com/wangzw/merge-train/internal/problem"
)

// TestContractGeneratedFiles checks that the generated OpenAPI fragment and MCP manifest match the committed files byte for byte and writes them when UPDATE=1.
func TestContractGeneratedFiles(t *testing.T) {
	openapiDocument, err := generateOpenAPIDocument()
	if err != nil {
		t.Fatalf("generating the OpenAPI fragment: %v", err)
	}
	manifest, err := generateToolsManifest()
	if err != nil {
		t.Fatalf("generating the MCP tool manifest: %v", err)
	}
	if os.Getenv("UPDATE") == "1" {
		if err := os.WriteFile("openapi/train.json", openapiDocument, 0o644); err != nil {
			t.Fatalf("writing openapi/train.json: %v", err)
		}
		if err := os.WriteFile("mcp/tools.json", manifest, 0o644); err != nil {
			t.Fatalf("writing mcp/tools.json: %v", err)
		}
		return
	}
	storedOpenAPI, err := os.ReadFile("openapi/train.json")
	if err != nil {
		t.Fatalf("reading openapi/train.json: %v", err)
	}
	if !bytes.Equal(openapiDocument, storedOpenAPI) {
		t.Fatalf("openapi/train.json is stale: stored file is %d bytes, generated document is %d bytes; run UPDATE=1 go test ./internal/train -run 'TestContract'",
			len(storedOpenAPI), len(openapiDocument))
	}
	if !bytes.Equal(openapiDocument, trainOpenAPIDocument) {
		t.Fatalf("embedded openapi/train.json is stale: embedded file is %d bytes, generated document is %d bytes",
			len(trainOpenAPIDocument), len(openapiDocument))
	}
	storedTools, err := os.ReadFile("mcp/tools.json")
	if err != nil {
		t.Fatalf("reading mcp/tools.json: %v", err)
	}
	if !bytes.Equal(manifest, storedTools) {
		t.Fatalf("mcp/tools.json is stale: stored file is %d bytes, generated manifest is %d bytes; run UPDATE=1 go test ./internal/train -run 'TestContract'",
			len(storedTools), len(manifest))
	}
}

// TestContractNewOperations checks the metadata, annotations and closed response sets of the four new operations.
func TestContractNewOperations(t *testing.T) {
	type expectation struct {
		method       string
		path         string
		readOnly     bool
		destructive  bool
		idempotent   bool
		bodyRequired bool
		statuses     []int
		error400Body reflect.Type
	}
	expected := map[string]expectation{
		"train.retry": {
			method: http.MethodPost, path: pathRetry,
			readOnly: false, destructive: false, idempotent: false,
			bodyRequired: true, statuses: []int{200, 400, 404, 409, 415, 500},
			error400Body: reflect.TypeOf(speedhttp.ProblemDocument{}),
		},
		"train.accept": {
			method: http.MethodPost, path: pathAccept,
			readOnly: false, destructive: false, idempotent: false,
			bodyRequired: true, statuses: []int{200, 400, 404, 409, 415, 500},
			error400Body: reflect.TypeOf(speedhttp.ProblemDocument{}),
		},
		"train.report": {
			method: http.MethodGet, path: pathReport,
			readOnly: true, destructive: false, idempotent: true,
			bodyRequired: false, statuses: []int{200, 400, 404, 500},
			error400Body: reflect.TypeOf(InvalidRequestErrorBody{}),
		},
		"train.sync": {
			method: http.MethodPost, path: pathSync,
			readOnly: false, destructive: false, idempotent: true,
			bodyRequired: false, statuses: []int{200, 400, 404, 409, 500, 502, 503, 504},
			error400Body: reflect.TypeOf(InvalidRequestErrorBody{}),
		},
	}
	descriptionNeedles := map[string][]string{
		"train.retry":  {"rerun_failed_jobs", "GitHub", "rerun passes", "lands as usual", "train.accept is not needed"},
		"train.accept": {"no GitHub action", "decides to land with this failure", "requiring a passing run", "intermittent failure"},
		"train.report": {"SQLite", "no GitHub call", "end after their segment is decided", "excludes runs the service itself stopped", "cancel_run action", "conclusion cancelled", "24 hours after it started", "each check when it completes", "still-running workflow", "appear only in performance.jobs"},
		"train.sync":   {"GitHub", "30 seconds"},
	}
	for id, want := range expected {
		descriptor := operationDescriptor(t, trainOperations, id)
		if descriptor.Method != want.method {
			t.Errorf("%s method = %s, want %s", id, descriptor.Method, want.method)
		}
		if descriptor.Path != want.path {
			t.Errorf("%s path = %s, want %s", id, descriptor.Path, want.path)
		}
		if descriptor.Summary == "" || descriptor.Description == "" {
			t.Errorf("%s summary or description is empty", id)
		}
		for _, needle := range descriptionNeedles[id] {
			if !strings.Contains(descriptor.Description, needle) {
				t.Errorf("%s description lacks %q: %q", id, needle, descriptor.Description)
			}
		}
		if descriptor.Access != speedhttp.AccessPublic {
			t.Errorf("%s access = %v, want public", id, descriptor.Access)
		}
		if descriptor.Tool == nil {
			t.Fatalf("%s exports no tool", id)
		}
		if !slices.Equal(descriptor.Tool.Servers, []string{"train"}) {
			t.Errorf("%s tool servers = %v, want [train]", id, descriptor.Tool.Servers)
		}
		extension := descriptor.Tool.Extension(descriptor.Method)
		if extension.ReadOnly != want.readOnly || extension.Destructive != want.destructive || extension.Idempotent != want.idempotent {
			t.Errorf("%s hints = readOnly:%v destructive:%v idempotent:%v, want %v/%v/%v",
				id, extension.ReadOnly, extension.Destructive, extension.Idempotent,
				want.readOnly, want.destructive, want.idempotent)
		}
		if (descriptor.Request != nil) != want.bodyRequired {
			t.Errorf("%s request body presence = %v, want %v", id, descriptor.Request != nil, want.bodyRequired)
		}
		if descriptor.Request != nil && !descriptor.Request.Required {
			t.Errorf("%s request body is not required", id)
		}
		var statuses []int
		for _, response := range descriptor.Responses {
			statuses = append(statuses, response.Status)
			if response.Status == http.StatusOK {
				if response.Body == nil || baseMediaType(response.Body.MediaType) != "application/json" {
					t.Errorf("%s 200 body = %+v, want application/json", id, response.Body)
				}
				continue
			}
			if response.Body == nil || baseMediaType(response.Body.MediaType) != "application/problem+json" {
				t.Errorf("%s %d body = %+v, want application/problem+json", id, response.Status, response.Body)
			}
		}
		slices.Sort(statuses)
		wantStatuses := append([]int(nil), want.statuses...)
		slices.Sort(wantStatuses)
		if !slices.Equal(statuses, wantStatuses) {
			t.Errorf("%s declared statuses = %v, want %v", id, statuses, wantStatuses)
		}
		assertResponseStructure(t, descriptor, http.StatusBadRequest, want.error400Body)
		for _, response := range descriptor.Responses {
			if response.Status == http.StatusBadRequest && response.ProblemType != problemTypeInvalidRequest {
				t.Errorf("%s 400 problem type = %q, want %q", id, response.ProblemType, problemTypeInvalidRequest)
			}
		}
	}
}

// TestContractStatusObservedAtDescription checks train.status and StatusResponse explain when observed_at is recorded from GitHub and what does not update it.
func TestContractStatusObservedAtDescription(t *testing.T) {
	needles := []string{
		"the target head in the snapshot was last recorded from GitHub",
		"updated by the periodic tick, sync or landing",
		"submit validation also reads GitHub but does not update it",
		"not the time of this query",
		"earlier than this call",
		"accepted_at of a segment in the same response",
	}
	description := operationDescriptor(t, trainOperations, "train.status").Description
	for _, needle := range needles {
		if !strings.Contains(description, needle) {
			t.Errorf("train.status description lacks %q: %q", needle, description)
		}
	}
	observedAt, ok := reflect.TypeOf(StatusResponse{}).FieldByName("ObservedAt")
	if !ok {
		t.Fatal("StatusResponse has no ObservedAt field")
	}
	fieldDescription := observedAt.Tag.Get("description")
	for _, needle := range needles {
		if !strings.Contains(fieldDescription, needle) {
			t.Errorf("StatusResponse.ObservedAt description lacks %q: %q", needle, fieldDescription)
		}
	}
}

// TestMCPToolsNewOperationInputSchemas checks the path, query and body input schema rules of the four new tools.
func TestMCPToolsNewOperationInputSchemas(t *testing.T) {
	raw, err := generateToolsManifest()
	if err != nil {
		t.Fatalf("generating the manifest: %v", err)
	}
	var manifest toolsManifest
	if err := json.Unmarshal(raw, &manifest); err != nil {
		t.Fatalf("decoding the manifest: %v", err)
	}
	byName := make(map[string]toolsManifestEntry, len(manifest.Tools))
	for _, tool := range manifest.Tools {
		byName[tool.Name] = tool
	}
	cases := []struct {
		name         string
		properties   []string
		required     []string
		bodyProperty bool
		bodyFields   []string
		bodyRequired []string
	}{
		{
			name:         "train.retry",
			properties:   []string{"body", "id"},
			required:     []string{"body", "id"},
			bodyProperty: true, bodyFields: []string{"requested_by"}, bodyRequired: []string{"requested_by"},
		},
		{
			name:         "train.accept",
			properties:   []string{"body", "id"},
			required:     []string{"body", "id"},
			bodyProperty: true, bodyFields: []string{"reason", "requested_by"}, bodyRequired: []string{"reason", "requested_by"},
		},
		{
			name:         "train.report",
			properties:   []string{"limit", "since", "target"},
			required:     []string{"target"},
			bodyProperty: false,
		},
		{
			name:         "train.sync",
			properties:   []string{"target"},
			required:     []string{"target"},
			bodyProperty: false,
		},
	}
	for _, testCase := range cases {
		tool, ok := byName[testCase.name]
		if !ok {
			t.Fatalf("tool %s is missing", testCase.name)
		}
		properties := schemaProperties(t, tool.InputSchema)
		if got := keysAny(properties); !slices.Equal(got, testCase.properties) {
			t.Errorf("%s input properties = %v, want %v", testCase.name, got, testCase.properties)
		}
		gotRequired := schemaRequired(t, tool.InputSchema)
		slices.Sort(gotRequired)
		wantRequired := append([]string(nil), testCase.required...)
		slices.Sort(wantRequired)
		if !slices.Equal(gotRequired, wantRequired) {
			t.Errorf("%s input required = %v, want %v", testCase.name, gotRequired, wantRequired)
		}
		if tool.InputSchema["type"] != "object" || tool.InputSchema["additionalProperties"] != false {
			t.Errorf("%s input schema root = %#v, want closed object", testCase.name, tool.InputSchema)
		}
		idSchema, _ := properties["id"].(map[string]any)
		if testCase.name == "train.retry" || testCase.name == "train.accept" {
			if idSchema == nil || idSchema["type"] != "integer" {
				t.Errorf("%s path id schema = %#v, want integer", testCase.name, properties["id"])
			}
		}
		if !slices.Equal(tool.SuccessMediaTypes, []string{"application/json"}) {
			t.Errorf("%s success media types = %v, want [application/json]", testCase.name, tool.SuccessMediaTypes)
		}
		bodySchema, hasBody := properties["body"].(map[string]any)
		if hasBody != testCase.bodyProperty {
			t.Errorf("%s body property present = %v, want %v", testCase.name, hasBody, testCase.bodyProperty)
			continue
		}
		if !testCase.bodyProperty {
			for _, name := range testCase.properties {
				schema, _ := properties[name].(map[string]any)
				if schema == nil || schema["type"] != "string" {
					t.Errorf("%s property %s schema = %#v, want string", testCase.name, name, properties[name])
				}
			}
			continue
		}
		if bodySchema["type"] != "object" || bodySchema["additionalProperties"] != false {
			t.Errorf("%s body schema = %#v, want closed object", testCase.name, bodySchema)
		}
		bodyProperties := schemaProperties(t, bodySchema)
		if got := keysAny(bodyProperties); !slices.Equal(got, testCase.bodyFields) {
			t.Errorf("%s body properties = %v, want %v", testCase.name, got, testCase.bodyFields)
		}
		for _, name := range testCase.bodyFields {
			schema, _ := bodyProperties[name].(map[string]any)
			if schema == nil || schema["type"] != "string" {
				t.Errorf("%s body property %s schema = %#v, want string", testCase.name, name, bodyProperties[name])
			}
		}
		gotBodyRequired := schemaRequired(t, bodySchema)
		slices.Sort(gotBodyRequired)
		wantBodyRequired := append([]string(nil), testCase.bodyRequired...)
		slices.Sort(wantBodyRequired)
		if !slices.Equal(gotBodyRequired, wantBodyRequired) {
			t.Errorf("%s body required = %v, want %v", testCase.name, gotBodyRequired, wantBodyRequired)
		}
	}
}

// TestMCPToolsManifestContract checks every exported tool matches its operation declaration and carries a JSON output schema.
func TestMCPToolsManifestContract(t *testing.T) {
	raw, err := generateToolsManifest()
	if err != nil {
		t.Fatalf("generating the manifest: %v", err)
	}
	var manifest toolsManifest
	if err := json.Unmarshal(raw, &manifest); err != nil {
		t.Fatalf("decoding the manifest: %v", err)
	}
	exportedOperations := 0
	for _, declared := range trainOperations {
		if declared.Descriptor().Tool != nil {
			exportedOperations++
		}
	}
	if len(manifest.Tools) != exportedOperations {
		t.Fatalf("manifest has %d tools, want %d", len(manifest.Tools), exportedOperations)
	}
	byID := make(map[string]toolsManifestEntry, len(manifest.Tools))
	for _, tool := range manifest.Tools {
		if _, duplicate := byID[tool.Name]; duplicate {
			t.Errorf("tool %q appears more than once", tool.Name)
		}
		byID[tool.Name] = tool
	}
	for _, declared := range trainOperations {
		descriptor := declared.Descriptor()
		if descriptor.ID == "train.watch" {
			if descriptor.Tool != nil {
				t.Errorf("train.watch exports a tool, want none")
			}
			if _, ok := byID["train.watch"]; ok {
				t.Errorf("train.watch is in the manifest, want absent")
			}
			continue
		}
		if descriptor.Tool == nil {
			t.Errorf("%s exports no tool", descriptor.ID)
			continue
		}
		tool, ok := byID[descriptor.ID]
		if !ok {
			t.Errorf("tool %q is missing from the manifest", descriptor.ID)
			continue
		}
		if tool.Name != descriptor.ID {
			t.Errorf("tool name = %q, want operationId %q", tool.Name, descriptor.ID)
		}
		if tool.Title != descriptor.Summary {
			t.Errorf("%s title = %q, want %q", descriptor.ID, tool.Title, descriptor.Summary)
		}
		if tool.Description == "" || tool.Description != descriptor.Description {
			t.Errorf("%s description = %q, want operation description %q", descriptor.ID, tool.Description, descriptor.Description)
		}
		if tool.Method != descriptor.Method || tool.Path != openAPIPath(descriptor.Path) {
			t.Errorf("%s targets %s %s, want %s %s", descriptor.ID, tool.Method, tool.Path, descriptor.Method, openAPIPath(descriptor.Path))
		}
		extension := descriptor.Tool.Extension(descriptor.Method)
		if tool.Annotations.ReadOnlyHint != extension.ReadOnly ||
			tool.Annotations.IdempotentHint != extension.Idempotent ||
			tool.Annotations.DestructiveHint == nil || *tool.Annotations.DestructiveHint != extension.Destructive {
			t.Errorf("%s annotations = %+v, want readOnly:%v destructive:%v idempotent:%v",
				descriptor.ID, tool.Annotations, extension.ReadOnly, extension.Destructive, extension.Idempotent)
		}
		if tool.Annotations.OpenWorldHint != nil {
			t.Errorf("%s openWorldHint = %v, want unset", descriptor.ID, *tool.Annotations.OpenWorldHint)
		}
		expectedProperties := make([]string, 0, 8)
		if descriptor.Input != nil {
			expectedProperties = append(expectedProperties, taggedFieldNames(descriptor.Input, "path")...)
			expectedProperties = append(expectedProperties, taggedFieldNames(descriptor.Input, "query")...)
		}
		if descriptor.Request != nil {
			expectedProperties = append(expectedProperties, "body")
		}
		slices.Sort(expectedProperties)
		gotProperties := keysAny(schemaProperties(t, tool.InputSchema))
		if !slices.Equal(gotProperties, expectedProperties) {
			t.Errorf("%s input schema properties = %v, want %v", descriptor.ID, gotProperties, expectedProperties)
		}
		expectedRequired := append([]string(nil), taggedFieldNamesOrNil(descriptor.Input, "path")...)
		if descriptor.Request != nil && descriptor.Request.Required {
			expectedRequired = append(expectedRequired, "body")
		}
		slices.Sort(expectedRequired)
		gotRequired := schemaRequired(t, tool.InputSchema)
		slices.Sort(gotRequired)
		if !slices.Equal(gotRequired, expectedRequired) {
			t.Errorf("%s input schema required = %v, want %v", descriptor.ID, gotRequired, expectedRequired)
		}
		if tool.OutputSchema == nil || tool.OutputSchema["type"] != "object" {
			t.Errorf("%s output schema = %#v, want an object schema", descriptor.ID, tool.OutputSchema)
		}
		if !slices.Equal(tool.SuccessMediaTypes, []string{"application/json"}) {
			t.Errorf("%s success media types = %v, want [application/json]", descriptor.ID, tool.SuccessMediaTypes)
		}
	}
}

func taggedFieldNamesOrNil(typ reflect.Type, tagName string) []string {
	if typ == nil {
		return nil
	}
	return taggedFieldNames(typ, tagName)
}

// TestContractUnsupportedMediaTypeResponses checks every operation with a request body declares the binding 415 response and the generated fragment publishes it.
func TestContractUnsupportedMediaTypeResponses(t *testing.T) {
	document, err := generateOpenAPIDocument()
	if err != nil {
		t.Fatalf("generating the OpenAPI fragment: %v", err)
	}
	var decoded map[string]any
	if err := json.Unmarshal(document, &decoded); err != nil {
		t.Fatalf("decoding train.json: %v", err)
	}
	bodyOperations := 0
	for _, declared := range trainOperations {
		descriptor := declared.Descriptor()
		operation := operationByID(t, decoded, descriptor.ID)
		responses, _ := operation["responses"].(map[string]any)
		_, hasOpenAPI415 := responses["415"]
		var declared415 *speedhttp.Response
		for i := range descriptor.Responses {
			response := &descriptor.Responses[i]
			if response.Status == http.StatusUnsupportedMediaType {
				declared415 = response
			}
		}
		if descriptor.Request == nil {
			if declared415 != nil {
				t.Errorf("%s has no request body but declares a 415 response", descriptor.ID)
			}
			if hasOpenAPI415 {
				t.Errorf("%s OpenAPI has no request body but declares a 415 response", descriptor.ID)
			}
			continue
		}
		bodyOperations++
		if declared415 == nil {
			t.Errorf("%s has a request body but declares no 415 response", descriptor.ID)
			continue
		}
		if declared415.Body == nil || declared415.Body.MediaType != "application/problem+json" || declared415.Body.Structure != reflect.TypeOf(speedhttp.ProblemDocument{}) {
			t.Errorf("%s 415 body = %+v, want base application/problem+json Problem", descriptor.ID, declared415.Body)
		}
		if declared415.ProblemType != "" {
			t.Errorf("%s 415 problem type = %q, want empty base problem", descriptor.ID, declared415.ProblemType)
		}
		raw415, ok := responses["415"].(map[string]any)
		if !ok {
			t.Errorf("%s OpenAPI lacks the 415 response", descriptor.ID)
			continue
		}
		content, _ := raw415["content"].(map[string]any)
		if got := keysAny(content); !slices.Equal(got, []string{"application/problem+json"}) {
			t.Errorf("%s OpenAPI 415 media types = %v, want [application/problem+json]", descriptor.ID, got)
		}
		if gotRef := responseSchemaRef(t, raw415); gotRef != "Problem" {
			t.Errorf("%s OpenAPI 415 schema = %q, want Problem", descriptor.ID, gotRef)
		}
	}
	if bodyOperations == 0 {
		t.Fatal("no operation declares a request body")
	}
}

// TestContractRetryAfterHeader checks rate-limited 503 responses declare the Retry-After header in the operations and generated fragment.
func TestContractRetryAfterHeader(t *testing.T) {
	document, err := generateOpenAPIDocument()
	if err != nil {
		t.Fatalf("generating the OpenAPI fragment: %v", err)
	}
	var decoded map[string]any
	if err := json.Unmarshal(document, &decoded); err != nil {
		t.Fatalf("decoding train.json: %v", err)
	}
	rateLimitedOperations := map[string]bool{
		"train.status": true,
		"train.submit": true,
		"train.watch":  true,
		"train.sync":   true,
	}
	found := 0
	for _, declared := range trainOperations {
		descriptor := declared.Descriptor()
		wantRateLimited := rateLimitedOperations[descriptor.ID]
		operation := operationByID(t, decoded, descriptor.ID)
		responses, _ := operation["responses"].(map[string]any)
		var serviceUnavailable *speedhttp.Response
		for i := range descriptor.Responses {
			response := &descriptor.Responses[i]
			hasRetryAfter := false
			for _, header := range response.Headers {
				if header.Name != "Retry-After" {
					continue
				}
				hasRetryAfter = true
				if strings.TrimSpace(header.Description) == "" {
					t.Errorf("%s %d Retry-After header has no description", descriptor.ID, response.Status)
				}
			}
			if response.Status == http.StatusServiceUnavailable {
				serviceUnavailable = response
				if wantRateLimited && !hasRetryAfter {
					t.Errorf("%s 503 response does not declare Retry-After", descriptor.ID)
				}
				continue
			}
			if hasRetryAfter {
				t.Errorf("%s %d response declares Retry-After, want only on 503", descriptor.ID, response.Status)
			}
		}
		for status, rawResponse := range responses {
			response, _ := rawResponse.(map[string]any)
			headers, _ := response["headers"].(map[string]any)
			_, hasRetryAfter := headers["Retry-After"]
			if status == "503" && wantRateLimited {
				if !hasRetryAfter {
					t.Errorf("%s OpenAPI 503 response lacks Retry-After", descriptor.ID)
				}
				continue
			}
			if hasRetryAfter {
				t.Errorf("%s OpenAPI %s response declares Retry-After, want only on rate-limited 503", descriptor.ID, status)
			}
		}
		if !wantRateLimited {
			if serviceUnavailable != nil {
				t.Errorf("%s declares a 503 response, want only rate-limited operations", descriptor.ID)
			}
			continue
		}
		found++
		if serviceUnavailable == nil {
			t.Errorf("%s does not declare a 503 response", descriptor.ID)
		}
		raw503, ok := responses["503"].(map[string]any)
		if !ok {
			t.Errorf("%s OpenAPI has no 503 response", descriptor.ID)
			continue
		}
		headers, _ := raw503["headers"].(map[string]any)
		retryAfter, ok := headers["Retry-After"].(map[string]any)
		if !ok {
			t.Errorf("%s OpenAPI 503 response has no Retry-After header", descriptor.ID)
			continue
		}
		if description, _ := retryAfter["description"].(string); strings.TrimSpace(description) == "" {
			t.Errorf("%s OpenAPI Retry-After header has no description", descriptor.ID)
		}
		schema, _ := retryAfter["schema"].(map[string]any)
		if schema["type"] != "string" {
			t.Errorf("%s OpenAPI Retry-After schema = %#v, want string", descriptor.ID, schema)
		}
	}
	if found != len(rateLimitedOperations) {
		t.Errorf("found %d rate-limited operations, want %d", found, len(rateLimitedOperations))
	}
}

// TestContractClosedErrorStatuses checks every operation declares exactly its possible response statuses and the generated fragment matches them.
func TestContractClosedErrorStatuses(t *testing.T) {
	document, err := generateOpenAPIDocument()
	if err != nil {
		t.Fatalf("generating the OpenAPI fragment: %v", err)
	}
	var decoded map[string]any
	if err := json.Unmarshal(document, &decoded); err != nil {
		t.Fatalf("decoding train.json: %v", err)
	}
	want := map[string][]string{
		"train.status": {"200", "400", "404", "409", "500", "502", "503"},
		"train.submit": {"200", "400", "404", "409", "413", "415", "500", "502", "503"},
		"train.cancel": {"200", "400", "404", "409", "413", "415", "500"},
		"train.retry":  {"200", "400", "404", "409", "413", "415", "500"},
		"train.accept": {"200", "400", "404", "409", "413", "415", "500"},
		"train.events": {"200", "400", "404", "410", "500"},
		"train.watch":  {"200", "400", "404", "409", "500", "502", "503"},
		"train.report": {"200", "400", "404", "500"},
		"train.sync":   {"200", "400", "404", "409", "500", "502", "503", "504"},
		"train.pause":  {"200", "400", "404", "413", "415", "500"},
		"train.resume": {"200", "400", "404", "409", "413", "415", "500"},
		"train.config": {"200", "500"},
	}
	if len(want) != len(trainOperations) {
		t.Fatalf("expected status table has %d operations, trainOperations has %d", len(want), len(trainOperations))
	}
	for _, declared := range trainOperations {
		descriptor := declared.Descriptor()
		wantStatuses, ok := want[descriptor.ID]
		if !ok {
			t.Errorf("unexpected operation %q", descriptor.ID)
			continue
		}
		operation := operationByID(t, decoded, descriptor.ID)
		responses, _ := operation["responses"].(map[string]any)
		gotOpenAPI := keysAny(responses)
		if !slices.Equal(gotOpenAPI, wantStatuses) {
			t.Errorf("%s OpenAPI statuses = %v, want %v", descriptor.ID, gotOpenAPI, wantStatuses)
		}
		wantDeclared := append([]string(nil), wantStatuses...)
		if descriptor.Request != nil {
			wantDeclared = slices.DeleteFunc(wantDeclared, func(status string) bool { return status == "413" })
		}
		var gotDeclared []string
		for _, response := range descriptor.Responses {
			gotDeclared = append(gotDeclared, fmt.Sprintf("%d", response.Status))
			if response.Status == http.StatusBadRequest && response.ProblemType != problemTypeInvalidRequest {
				t.Errorf("%s 400 problem type = %q, want %q", descriptor.ID, response.ProblemType, problemTypeInvalidRequest)
			}
			if response.Status != http.StatusBadRequest && response.ProblemType != "" {
				t.Errorf("%s %d problem type = %q, want empty", descriptor.ID, response.Status, response.ProblemType)
			}
		}
		slices.Sort(gotDeclared)
		if !slices.Equal(gotDeclared, wantDeclared) {
			t.Errorf("%s declared statuses = %v, want %v", descriptor.ID, gotDeclared, wantDeclared)
		}
		for status, rawResponse := range responses {
			response, _ := rawResponse.(map[string]any)
			content, _ := response["content"].(map[string]any)
			mediaTypes := keysAny(content)
			if status == "200" {
				wantMedia := []string{"application/json"}
				if descriptor.ID == "train.watch" {
					wantMedia = []string{"text/event-stream"}
				}
				if !slices.Equal(mediaTypes, wantMedia) {
					t.Errorf("%s %s media types = %v, want %v", descriptor.ID, status, mediaTypes, wantMedia)
				}
				continue
			}
			if !slices.Equal(mediaTypes, []string{"application/problem+json"}) {
				t.Errorf("%s %s media types = %v, want [application/problem+json]", descriptor.ID, status, mediaTypes)
			}
		}
	}
}

// TestContractOpenAPIDocument checks all operations, the shared Problem schema, watch media type and failure, breakage, resource and pagination schemas are generated.
func TestContractOpenAPIDocument(t *testing.T) {
	documentBytes, err := generateOpenAPIDocument()
	if err != nil {
		t.Fatalf("generating the OpenAPI fragment: %v", err)
	}
	var document map[string]any
	if err := json.Unmarshal(documentBytes, &document); err != nil {
		t.Fatalf("decoding train.json: %v", err)
	}
	paths, _ := document["paths"].(map[string]any)
	seen := map[string]bool{}
	for _, rawItem := range paths {
		item, _ := rawItem.(map[string]any)
		for _, rawOperation := range item {
			operation, ok := rawOperation.(map[string]any)
			if !ok {
				continue
			}
			id, _ := operation["operationId"].(string)
			if id == "" {
				continue
			}
			if seen[id] {
				t.Errorf("operationId %q appears more than once", id)
			}
			seen[id] = true
		}
	}
	for _, declared := range trainOperations {
		descriptor := declared.Descriptor()
		if !seen[descriptor.ID] {
			t.Errorf("operation %s is missing from train.json", descriptor.ID)
			continue
		}
		operation := operationByID(t, document, descriptor.ID)
		responses, _ := operation["responses"].(map[string]any)
		if descriptor.ID == "train.watch" {
			response, _ := responses["200"].(map[string]any)
			content, _ := response["content"].(map[string]any)
			if got := keysAny(content); !slices.Equal(got, []string{"text/event-stream"}) {
				t.Errorf("train.watch 200 media types = %v, want [text/event-stream]", got)
			}
			for status := range responses {
				if strings.HasPrefix(status, "2") && status != "200" {
					t.Errorf("train.watch declares unexpected success status %s", status)
				}
			}
		} else {
			response, _ := responses["200"].(map[string]any)
			content, _ := response["content"].(map[string]any)
			if got := keysAny(content); !slices.Equal(got, []string{"application/json"}) {
				t.Errorf("%s 200 media types = %v, want [application/json]", descriptor.ID, got)
			}
		}
		if descriptor.Request != nil {
			requestBody, _ := operation["requestBody"].(map[string]any)
			if requestBody == nil || requestBody["required"] != true {
				t.Errorf("%s requestBody = %#v, want a required body", descriptor.ID, requestBody)
			}
		} else if _, hasBody := operation["requestBody"]; hasBody {
			t.Errorf("%s declares a requestBody without a body request", descriptor.ID)
		}
	}
	if len(seen) != len(trainOperations) {
		t.Errorf("train.json has %d operationIds, want %d", len(seen), len(trainOperations))
	}
	schemas := openAPIComponents(t, document)
	for _, name := range []string{
		"Problem", "StatusResponse", "SegmentStatus", "FailureEvidence", "FailureCheck", "BreakageStatus",
		"ResourceStatus", "PausedStatus", "SubmitResponse", "CancelResponse", "RetryResponse", "AcceptResponse",
		"EventsResponse", "ReportResponse", "ReportLanded", "ReportVoided", "ReportBreakage", "ReportChecks",
		"ReportRates", "ReportPerformance", "ReportHistogram", "ReportJob", "ReportHasMore", "SyncResponse",
		"PauseResponse", "ResumeResponse", "ConfigResponse", "TargetConfig", "InvalidRequestErrorBody",
		"EventsInvalidRequestErrorBody", "ConflictErrorBody", "CursorExpiredErrorBody",
	} {
		if _, ok := schemas[name]; !ok {
			t.Errorf("train.json lacks component schema %q", name)
		}
	}
	componentFields := map[string][]string{
		"StatusResponse":    {"target", "target_head", "next_base", "segments", "resources", "broken", "paused", "observed_at", "cursor"},
		"SegmentStatus":     {"blocked_by", "blocked_detail", "failure"},
		"FailureEvidence":   {"checks", "diff_files", "diff_file_count", "attempts"},
		"FailureCheck":      {"check", "app_id", "source", "run_id", "job", "tests", "conclusion", "state", "log_url", "target_url"},
		"BreakageStatus":    {"since", "failing", "last_passed"},
		"ResourceStatus":    {"online", "busy", "max_concurrent_jobs", "in_progress", "pending", "available"},
		"EventsResponse":    {"events", "next_cursor", "has_more"},
		"ReportResponse":    {"landed", "voided", "checks", "rates", "breakages", "retries", "urgent_inserts", "performance", "has_more"},
		"ReportHasMore":     {"landed", "voided", "breakages"},
		"ReportPerformance": {"histograms", "jobs"},
	}
	for name, fields := range componentFields {
		properties := componentProperties(t, schemas, name)
		for _, field := range fields {
			if _, ok := properties[field]; !ok {
				t.Errorf("component schema %q lacks property %q", name, field)
			}
		}
	}
}

// TestContractErrorSchemas checks error problem extensions are optional and match the design.
func TestContractErrorSchemas(t *testing.T) {
	documentBytes, err := generateOpenAPIDocument()
	if err != nil {
		t.Fatalf("generating the OpenAPI fragment: %v", err)
	}
	var document map[string]any
	if err := json.Unmarshal(documentBytes, &document); err != nil {
		t.Fatalf("decoding train.json: %v", err)
	}
	schemas := openAPIComponents(t, document)
	baseFields := []string{"type", "title", "status", "detail", "instance"}
	cases := []struct {
		name        string
		extraFields []string
	}{
		{"Problem", nil},
		{"InvalidRequestErrorBody", []string{"target", "allowed_targets"}},
		{"EventsInvalidRequestErrorBody", []string{"target", "allowed_targets", "latest_cursor"}},
		{"ConflictErrorBody", []string{"next_base", "current_target_head", "insert_points", "actual_head", "branch_in_flight", "capacity", "max_targets", "landing_segment_id"}},
		{"CursorExpiredErrorBody", []string{"oldest_supported_cursor", "latest_cursor"}},
	}
	for _, testCase := range cases {
		schema, ok := schemas[testCase.name].(map[string]any)
		if !ok {
			t.Errorf("component schema %q is missing", testCase.name)
			continue
		}
		properties, _ := schema["properties"].(map[string]any)
		for _, field := range append(append([]string(nil), baseFields...), testCase.extraFields...) {
			if _, ok := properties[field]; !ok {
				t.Errorf("%s lacks property %q", testCase.name, field)
			}
		}
		required := stringSlice(schema["required"])
		if !slices.Contains(required, "type") || !slices.Contains(required, "status") {
			t.Errorf("%s required = %v, want type and status", testCase.name, required)
		}
		for _, field := range testCase.extraFields {
			if slices.Contains(required, field) {
				t.Errorf("%s marks extension %q required", testCase.name, field)
			}
		}
	}
	refs := map[string]map[string]string{
		"train.status": {"400": "InvalidRequestErrorBody", "404": "Problem", "409": "ConflictErrorBody", "500": "Problem", "502": "Problem", "503": "Problem"},
		"train.submit": {"400": "InvalidRequestErrorBody", "404": "Problem", "409": "ConflictErrorBody", "413": "Problem", "415": "Problem", "500": "Problem", "502": "Problem", "503": "Problem"},
		"train.cancel": {"400": "Problem", "404": "Problem", "409": "ConflictErrorBody", "413": "Problem", "415": "Problem", "500": "Problem"},
		"train.retry":  {"400": "Problem", "404": "Problem", "409": "Problem", "413": "Problem", "415": "Problem", "500": "Problem"},
		"train.accept": {"400": "Problem", "404": "Problem", "409": "Problem", "413": "Problem", "415": "Problem", "500": "Problem"},
		"train.events": {"400": "EventsInvalidRequestErrorBody", "404": "Problem", "410": "CursorExpiredErrorBody", "500": "Problem"},
		"train.watch":  {"400": "InvalidRequestErrorBody", "404": "Problem", "409": "ConflictErrorBody", "500": "Problem", "502": "Problem", "503": "Problem"},
		"train.report": {"400": "InvalidRequestErrorBody", "404": "Problem", "500": "Problem"},
		"train.sync":   {"400": "InvalidRequestErrorBody", "404": "Problem", "409": "Problem", "500": "Problem", "502": "Problem", "503": "Problem", "504": "Problem"},
		"train.pause":  {"400": "InvalidRequestErrorBody", "404": "Problem", "413": "Problem", "415": "Problem", "500": "Problem"},
		"train.resume": {"400": "InvalidRequestErrorBody", "404": "Problem", "409": "Problem", "413": "Problem", "415": "Problem", "500": "Problem"},
		"train.config": {"500": "Problem"},
	}
	for id, statusRefs := range refs {
		operation := operationByID(t, document, id)
		responses, _ := operation["responses"].(map[string]any)
		for status, wantRef := range statusRefs {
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

// TestContractRoutesRegistered checks every operation registers its HTTP route including the four new operations.
func TestContractRoutesRegistered(t *testing.T) {
	ep := &integrationRecordingEndpoint{}
	registerRoutes(ep, trainSpec, &Service{})
	if len(ep.routes) != len(trainOperations) {
		t.Fatalf("registered %d routes, want %d: %v", len(ep.routes), len(trainOperations), integrationRouteKeys(ep.routes))
	}
	registered := make(map[string]bool, len(ep.routes))
	for _, route := range ep.routes {
		key := route.method + " " + route.path
		if registered[key] {
			t.Errorf("duplicate route %q", key)
		}
		registered[key] = true
		if len(route.handlers) != 1 || route.handlers[0] == nil {
			t.Errorf("route %q has %d handlers, want one non-nil handler", key, len(route.handlers))
		}
	}
	for _, declared := range trainOperations {
		descriptor := declared.Descriptor()
		key := descriptor.Method + " " + trainSpec.ResolvePath(descriptor.Path)
		if !registered[key] {
			t.Errorf("operation %s did not register route %q", descriptor.ID, key)
		}
	}
}

// TestContractHTTPHandlers checks the new HTTP handlers decode tilde targets, bind requests and return problem documents.
func TestContractHTTPHandlers(t *testing.T) {
	t.Run("report and sync decode target and reject disallowed targets", func(t *testing.T) {
		const target = "integ/release-1"
		gh := newFakeGitHub()
		gh.setBranch(target, strings.Repeat("a", 40))
		cfg := supportTestConfig()
		cfg.PollInterval = time.Hour
		h := newIntegrationHarness(t, cfg, gh, newTestClock(supportTestTime), t.TempDir())

		statusHTTP := h.get(t, "/api/v1/trains/integ~release-1/status")
		statusHTTP.expectStatus(t, http.StatusOK)
		if calls := gh.branchHeadCalls(); !slices.Contains(calls, target) {
			t.Errorf("BranchHead calls = %v, want decoded target %q", calls, target)
		}
		if slices.Contains(gh.branchHeadCalls(), "integ~release-1") {
			t.Errorf("BranchHead received undecoded target: %v", gh.branchHeadCalls())
		}

		reportHTTP := h.get(t, "/api/v1/trains/integ~release-1/report?limit=5")
		reportHTTP.expectStatus(t, http.StatusOK)
		var report ReportResponse
		reportHTTP.decodeJSON(t, &report)
		if report.Target != target {
			t.Errorf("report target = %q, want %q", report.Target, target)
		}
		if report.HasMore != (ReportHasMore{}) {
			t.Errorf("report has_more = %+v, want all false", report.HasMore)
		}
		if calls := gh.branchHeadCallCount(target); calls != 1 {
			t.Errorf("report called BranchHead(%q) %d times, want 1", target, calls)
		}

		syncHTTP := h.request(t, http.MethodPost, "/api/v1/trains/integ~release-1/sync", nil, "")
		syncHTTP.expectStatus(t, http.StatusOK)
		var syncResponse SyncResponse
		syncHTTP.decodeJSON(t, &syncResponse)
		if !syncResponse.ObservedAt.Equal(supportTestTime) {
			t.Errorf("sync observed_at = %v, want %v", syncResponse.ObservedAt, supportTestTime)
		}
		if calls := gh.branchHeadCallCount(target); calls != 2 {
			t.Errorf("sync BranchHead(%q) calls = %d, want 2", target, calls)
		}
		if slices.Contains(gh.branchHeadCalls(), "integ~release-1") {
			t.Errorf("sync received undecoded target: %v", gh.branchHeadCalls())
		}

		invalidReport := h.get(t, "/api/v1/trains/integ~release-1/report?limit=abc")
		invalidReport.expectStatus(t, http.StatusBadRequest)
		doc := invalidReport.problem(t)
		integrationProblemString(t, doc, "type", problemTypeInvalidRequest)

		disallowedReport := h.get(t, "/api/v1/trains/other/report")
		disallowedReport.expectStatus(t, http.StatusBadRequest)
		doc = disallowedReport.problem(t)
		integrationProblemString(t, doc, "type", problemTypeInvalidRequest)
		integrationProblemString(t, doc, "target", "other")
		integrationProblemStrings(t, doc, "allowed_targets", []string{"main", "integ/*"})

		disallowedSync := h.request(t, http.MethodPost, "/api/v1/trains/other/sync", nil, "")
		disallowedSync.expectStatus(t, http.StatusBadRequest)
		doc = disallowedSync.problem(t)
		integrationProblemString(t, doc, "type", problemTypeInvalidRequest)
		integrationProblemString(t, doc, "target", "other")
		integrationProblemStrings(t, doc, "allowed_targets", []string{"main", "integ/*"})
	})

	t.Run("retry and accept bind requests and map service problems", func(t *testing.T) {
		head := strings.Repeat("b", 40)
		gh := newFakeGitHub()
		gh.setBranch("main", head)
		cfg := supportTestConfig()
		cfg.PollInterval = time.Hour
		h := newIntegrationHarness(t, cfg, gh, newTestClock(supportTestTime), t.TempDir())
		h.get(t, "/api/v1/trains/main/status").expectStatus(t, http.StatusOK)

		repo := h.svc.repoKey()
		failedAt := supportTestTime
		retrySegment := segmentRow{
			Repo: repo, Target: "main", Branch: "train/main/retry", Kind: "segment",
			Base: head, Head: strings.Repeat("c", 40), RequestedBy: "dev",
			State: "failed", AcceptedAt: supportTestTime, FailedAt: &failedAt,
		}
		if err := h.svc.store.insertSegment(h.db, &retrySegment); err != nil {
			t.Fatalf("seeding retry segment: %v", err)
		}
		run := runRow{
			SegmentID: retrySegment.ID, GitHubRunID: 902, RunAttempt: 1,
			URL: "https://example.test/runs/902", Verdict: "failed", Conclusion: "failure",
			FailedJobs: `["unit"]`, FailedTests: `["TestFail"]`,
		}
		if err := h.svc.store.insertRun(h.db, &run); err != nil {
			t.Fatalf("seeding failed run: %v", err)
		}
		runID := run.ID
		if err := h.svc.store.insertFailure(h.db, retrySegment.ID, failureRow{
			RunID: &runID, Source: "check_run", CheckName: "unit", AppID: 9, Test: "TestFail",
			Job: "unit", Conclusion: "failure", LogURL: "https://example.test/jobs/1",
			Evidence: `{"check":"unit","source":"check_run"}`,
		}, `[]`, 0); err != nil {
			t.Fatalf("seeding failed check: %v", err)
		}
		acceptSegment := segmentRow{
			Repo: repo, Target: "main", Branch: "train/main/accept", Kind: "segment",
			Base: head, Head: strings.Repeat("d", 40), RequestedBy: "dev",
			State: "failed", AcceptedAt: supportTestTime, FailedAt: &failedAt,
		}
		if err := h.svc.store.insertSegment(h.db, &acceptSegment); err != nil {
			t.Fatalf("seeding accept segment: %v", err)
		}

		retryHTTP := h.postJSON(t, fmt.Sprintf("/api/v1/trains/segments/%d/retry", retrySegment.ID), map[string]any{"requested_by": "ops"})
		retryHTTP.expectStatus(t, http.StatusOK)
		var retryResponse RetryResponse
		retryHTTP.decodeJSON(t, &retryResponse)
		if retryResponse.State != "checking" || retryResponse.Cursor <= 0 {
			t.Errorf("retry response = %+v, want checking with a cursor", retryResponse)
		}

		acceptHTTP := h.postJSON(t, fmt.Sprintf("/api/v1/trains/segments/%d/accept", acceptSegment.ID), map[string]any{
			"reason": "known flaky test", "requested_by": "ops",
		})
		acceptHTTP.expectStatus(t, http.StatusOK)
		var acceptResponse AcceptResponse
		acceptHTTP.decodeJSON(t, &acceptResponse)
		if acceptResponse.State != "passed" || acceptResponse.Cursor <= 0 {
			t.Errorf("accept response = %+v, want passed with a cursor", acceptResponse)
		}

		badID := h.request(t, http.MethodPost, "/api/v1/trains/segments/not-an-integer/retry", []byte(`{"requested_by":"ops"}`), "application/json")
		badID.expectStatus(t, http.StatusBadRequest)
		doc := badID.problem(t)
		integrationProblemString(t, doc, "type", problemTypeInvalidRequest)

		missingBody := h.request(t, http.MethodPost, fmt.Sprintf("/api/v1/trains/segments/%d/accept", acceptSegment.ID), nil, "application/json")
		missingBody.expectStatus(t, http.StatusBadRequest)
		doc = missingBody.problem(t)
		integrationProblemString(t, doc, "type", problemTypeInvalidRequest)

		missingRequestedBy := h.postJSON(t, fmt.Sprintf("/api/v1/trains/segments/%d/retry", retrySegment.ID), map[string]any{})
		missingRequestedBy.expectStatus(t, http.StatusBadRequest)
		doc = missingRequestedBy.problem(t)
		integrationProblemString(t, doc, "type", problemTypeInvalidRequest)

		notFailed := h.postJSON(t, fmt.Sprintf("/api/v1/trains/segments/%d/accept", retrySegment.ID), map[string]any{
			"reason": "retry in progress", "requested_by": "ops",
		})
		notFailed.expectStatus(t, http.StatusConflict)
		doc = notFailed.problem(t)
		integrationProblemString(t, doc, "type", problem.ProblemTypePrefix+errorCodeInvalidState)

		missingSegment := h.postJSON(t, "/api/v1/trains/segments/999999/accept", map[string]any{
			"reason": "missing", "requested_by": "ops",
		})
		missingSegment.expectStatus(t, http.StatusNotFound)
		doc = missingSegment.problem(t)
		integrationProblemString(t, doc, "type", problem.ProblemTypePrefix+errorCodeNotFound)
	})
}

func openAPIComponents(t *testing.T, document map[string]any) map[string]any {
	t.Helper()
	components, _ := document["components"].(map[string]any)
	schemas, _ := components["schemas"].(map[string]any)
	if schemas == nil {
		t.Fatal("train.json has no components.schemas")
	}
	return schemas
}

func componentProperties(t *testing.T, schemas map[string]any, name string) map[string]any {
	t.Helper()
	raw, ok := schemas[name].(map[string]any)
	if !ok {
		t.Fatalf("component schema %q is missing", name)
	}
	properties, ok := raw["properties"].(map[string]any)
	if !ok {
		t.Fatalf("component schema %q has no properties", name)
	}
	return properties
}
