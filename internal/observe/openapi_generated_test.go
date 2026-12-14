package observe

import (
	"bytes"
	"encoding/json"
	"os"
	"reflect"
	"sort"
	"testing"

	"github.com/vislake/speed/pkg/http/openapigen"
	"github.com/wangzw/merge-train/internal/version"
)

const observeFragmentPath = "openapi/observe.json"

// TestObserveFragmentIsGeneratedFromDeclarations checks that the committed
// fragment matches what observeOperations generates and writes it when UPDATE=1.
func TestObserveFragmentIsGeneratedFromDeclarations(t *testing.T) {
	generated, err := openapigen.Generate("merge-train", version.Version, observeOperations)
	if err != nil {
		t.Fatalf("generating the observe fragment: %v", err)
	}
	if os.Getenv("UPDATE") == "1" {
		if writeErr := os.WriteFile(observeFragmentPath, generated, 0o644); writeErr != nil {
			t.Fatalf("writing %s: %v", observeFragmentPath, writeErr)
		}
	}
	committed, err := os.ReadFile(observeFragmentPath)
	if err != nil {
		t.Fatalf("reading %s: %v", observeFragmentPath, err)
	}
	if !bytes.Equal(generated, committed) {
		t.Errorf("the committed fragment is out of step with the declarations; regenerate it with " +
			"UPDATE=1 go test ./internal/observe -run TestObserveFragmentIsGeneratedFromDeclarations")
	}
}

func readObserveFragment(t *testing.T) map[string]any {
	t.Helper()
	raw, err := os.ReadFile(observeFragmentPath)
	if err != nil {
		t.Fatalf("reading %s: %v", observeFragmentPath, err)
	}
	var document map[string]any
	if err := json.Unmarshal(raw, &document); err != nil {
		t.Fatalf("decoding %s: %v", observeFragmentPath, err)
	}
	return document
}

func fragmentChild(t *testing.T, value any, key string) any {
	t.Helper()
	node, ok := value.(map[string]any)
	if !ok {
		t.Fatalf("value is %T, not an object", value)
	}
	child, ok := node[key]
	if !ok {
		t.Fatalf("object has no key %q", key)
	}
	return child
}

func fragmentObject(t *testing.T, value any, key string) map[string]any {
	t.Helper()
	node, ok := fragmentChild(t, value, key).(map[string]any)
	if !ok {
		t.Fatalf("object key %q is %T, not an object", key, fragmentChild(t, value, key))
	}
	return node
}

func sortedStringKeys(node map[string]any) []string {
	keys := make([]string, 0, len(node))
	for key := range node {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	return keys
}

func fragmentSchemaRef(t *testing.T, response any) string {
	t.Helper()
	content := fragmentObject(t, response, "content")
	problem := fragmentObject(t, content, "application/problem+json")
	schema := fragmentObject(t, problem, "schema")
	ref, ok := schema["$ref"].(string)
	if !ok {
		t.Fatalf("problem schema has no $ref: %v", schema)
	}
	return ref
}

// TestObserveFragmentContainsOperationsAndProblem checks that the committed
// fragment carries the five public operations without tool export, their
// parameters and statuses, the extension schemas, and the shared Problem schema.
func TestObserveFragmentContainsOperationsAndProblem(t *testing.T) {
	document := readObserveFragment(t)
	if document["openapi"] != "3.1.0" {
		t.Errorf("openapi = %v, want 3.1.0", document["openapi"])
	}
	info := fragmentObject(t, document, "info")
	if info["title"] != "merge-train" || info["version"] != version.Version {
		t.Errorf("info = %v, want merge-train %s", info, version.Version)
	}

	paths := fragmentObject(t, document, "paths")
	wantPaths := map[string]string{
		"/observe/trains":                  "observe.trains",
		"/observe/trains/{target}":         "observe.train",
		"/observe/trains/{target}/changes": "observe.changes",
		"/observe/report":                  "observe.report",
		"/observe/metrics":                 "observe.metrics",
	}
	if len(paths) != len(wantPaths) {
		t.Errorf("paths = %v, want %d observe paths", sortedStringKeys(paths), len(wantPaths))
	}
	for path, operationID := range wantPaths {
		item, ok := paths[path].(map[string]any)
		if !ok {
			t.Errorf("paths[%q] is not an object", path)
			continue
		}
		operation, ok := item["get"].(map[string]any)
		if !ok {
			t.Errorf("paths[%q] has no get operation", path)
			continue
		}
		if operation["operationId"] != operationID {
			t.Errorf("paths[%q] operationId = %v, want %s", path, operation["operationId"], operationID)
		}
		if _, exported := operation["x-speed-mcp"]; exported {
			t.Errorf("%s exports x-speed-mcp, want no tool export", operationID)
		}
		security, ok := operation["security"].([]any)
		if !ok || len(security) != 0 {
			t.Errorf("%s security = %v, want empty public list", operationID, operation["security"])
		}
	}

	checkParameters := func(path string, want map[string]string) {
		t.Helper()
		item := fragmentObject(t, paths, path)
		operation := fragmentObject(t, item, "get")
		raw, ok := operation["parameters"].([]any)
		if !ok {
			t.Fatalf("%s has no parameters array", path)
		}
		got := map[string]string{}
		for _, entry := range raw {
			parameter := entry.(map[string]any)
			got[parameter["name"].(string)] = parameter["in"].(string)
		}
		if !reflect.DeepEqual(got, want) {
			t.Errorf("%s parameters = %v, want %v", path, got, want)
		}
	}
	checkParameters("/observe/trains", map[string]string{"Accept": "header"})
	checkParameters("/observe/trains/{target}", map[string]string{"target": "path", "Accept": "header", "If-None-Match": "header"})
	checkParameters("/observe/trains/{target}/changes", map[string]string{"target": "path", "cursor": "query", "wait": "query", "Accept": "header"})
	checkParameters("/observe/report", map[string]string{"target": "query", "since": "query", "Accept": "header"})
	checkParameters("/observe/metrics", map[string]string{"target": "query", "Accept": "header"})

	components := fragmentObject(t, document, "components")
	schemas := fragmentObject(t, components, "schemas")
	problemSchema, ok := schemas["Problem"].(map[string]any)
	if !ok {
		t.Fatal("components.schemas has no shared Problem schema")
	}
	problemProperties := fragmentObject(t, problemSchema, "properties")
	for _, field := range []string{"type", "title", "status", "detail", "instance"} {
		if _, found := problemProperties[field]; !found {
			t.Errorf("Problem schema is missing property %q", field)
		}
	}

	trains := fragmentObject(t, fragmentObject(t, paths, "/observe/trains"), "get")
	trainsResponses := fragmentObject(t, trains, "responses")
	if got, want := sortedStringKeys(trainsResponses), []string{"200", "400", "404", "406", "409", "500", "503"}; !reflect.DeepEqual(got, want) {
		t.Errorf("observe.trains statuses = %v, want %v", got, want)
	}
	conflictRef := fragmentSchemaRef(t, trainsResponses["409"])
	conflictSchema := fragmentObject(t, schemas, componentName(t, conflictRef))
	if _, found := fragmentObject(t, conflictSchema, "properties")["max_targets"]; !found {
		t.Error("409 schema is missing max_targets")
	}
	if requiredContains(conflictSchema, "max_targets") {
		t.Error("409 max_targets is required, want optional")
	}
	badRequest := fragmentObject(t, fragmentObject(t, paths, "/observe/trains/{target}"), "get")
	badRequestResponses := fragmentObject(t, badRequest, "responses")
	for _, status := range []string{"200", "304", "400", "404", "406", "409", "500", "503"} {
		if _, found := badRequestResponses[status]; !found {
			t.Errorf("observe.train is missing status %s", status)
		}
	}
	fragmentObject(t, badRequestResponses, "304")

	invalidRef := fragmentSchemaRef(t, badRequestResponses["400"])
	invalidSchema := fragmentObject(t, schemas, componentName(t, invalidRef))
	invalidProperties := fragmentObject(t, invalidSchema, "properties")
	for _, field := range []string{"field", "allowed", "target", "allowed_targets", "latest_cursor"} {
		if _, found := invalidProperties[field]; !found {
			t.Errorf("invalid request schema is missing extension %q", field)
		}
	}
	for _, field := range []string{"field", "allowed", "target", "allowed_targets", "latest_cursor"} {
		if requiredContains(invalidSchema, field) {
			t.Errorf("extension field %q is required, want optional", field)
		}
	}

	acceptRef := fragmentSchemaRef(t, badRequestResponses["406"])
	acceptSchema := fragmentObject(t, schemas, componentName(t, acceptRef))
	if _, found := fragmentObject(t, acceptSchema, "properties")["supported_schemas"]; !found {
		t.Error("406 schema is missing supported_schemas")
	}
	if requiredContains(acceptSchema, "supported_schemas") {
		t.Error("supported_schemas is required, want optional")
	}

	changes := fragmentObject(t, fragmentObject(t, paths, "/observe/trains/{target}/changes"), "get")
	changesResponses := fragmentObject(t, changes, "responses")
	for _, status := range []string{"400", "404", "409", "410"} {
		if _, found := changesResponses[status]; !found {
			t.Errorf("observe.changes is missing status %s", status)
		}
	}
	expiredRef := fragmentSchemaRef(t, changesResponses["410"])
	expiredSchema := fragmentObject(t, schemas, componentName(t, expiredRef))
	for _, field := range []string{"oldest_supported_cursor", "latest_cursor"} {
		if _, found := fragmentObject(t, expiredSchema, "properties")[field]; !found {
			t.Errorf("410 schema is missing %q", field)
		}
		if requiredContains(expiredSchema, field) {
			t.Errorf("410 field %q is required, want optional", field)
		}
	}
	unavailable503 := fragmentObject(t, changesResponses, "503")
	if _, found := fragmentObject(t, unavailable503, "headers")["Retry-After"]; !found {
		t.Error("503 response does not declare Retry-After")
	}

	report := fragmentObject(t, fragmentObject(t, paths, "/observe/report"), "get")
	reportResponses := fragmentObject(t, report, "responses")
	for _, status := range []string{"400", "404", "409"} {
		if _, found := reportResponses[status]; !found {
			t.Errorf("observe.report is missing status %s", status)
		}
	}
	reportUnavailableRef := fragmentSchemaRef(t, reportResponses["503"])
	reportUnavailableSchema := fragmentObject(t, schemas, componentName(t, reportUnavailableRef))
	if _, found := fragmentObject(t, reportUnavailableSchema, "properties")["errors"]; !found {
		t.Error("report 503 schema is missing errors")
	}
	if requiredContains(reportUnavailableSchema, "errors") {
		t.Error("report 503 errors is required, want optional")
	}
	metrics := fragmentObject(t, fragmentObject(t, paths, "/observe/metrics"), "get")
	metricsResponses := fragmentObject(t, metrics, "responses")
	for _, status := range []string{"400", "404", "409"} {
		if _, found := metricsResponses[status]; !found {
			t.Errorf("observe.metrics is missing status %s", status)
		}
	}
}

func componentName(t *testing.T, ref string) string {
	t.Helper()
	const prefix = "#/components/schemas/"
	if len(ref) <= len(prefix) || ref[:len(prefix)] != prefix {
		t.Fatalf("unexpected schema reference %q", ref)
	}
	return ref[len(prefix):]
}

func requiredContains(schema map[string]any, field string) bool {
	required, _ := schema["required"].([]any)
	for _, entry := range required {
		if entry == field {
			return true
		}
	}
	return false
}
