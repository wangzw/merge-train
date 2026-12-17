package l2

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/wangzw/merge-train/internal/testkit"
	"github.com/wangzw/merge-train/internal/testkit/mcp"
)

var contractManifestHTTPClient = &http.Client{Transport: &http.Transport{Proxy: nil}}

func contractManifestModuleRoot(t *testing.T) string {
	t.Helper()
	dir, err := os.Getwd()
	if err != nil {
		t.Fatalf("reading working directory: %v", err)
	}
	for {
		if _, err := os.Stat(filepath.Join(dir, "go.mod")); err == nil {
			return dir
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			t.Fatalf("no go.mod found above %s", dir)
		}
		dir = parent
	}
}

func contractManifestCanonical(t *testing.T, value any, label string) string {
	t.Helper()
	var raw []byte
	switch typed := value.(type) {
	case []byte:
		raw = typed
	case json.RawMessage:
		raw = []byte(typed)
	default:
		encoded, err := json.Marshal(typed)
		if err != nil {
			t.Fatalf("encoding %s: %v", label, err)
		}
		raw = encoded
	}
	if len(bytes.TrimSpace(raw)) == 0 {
		return "null"
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.UseNumber()
	var decoded any
	if err := decoder.Decode(&decoded); err != nil {
		t.Fatalf("decoding %s: %v", label, err)
	}
	encoded, err := json.Marshal(decoded)
	if err != nil {
		t.Fatalf("re-encoding %s: %v", label, err)
	}
	return string(encoded)
}

func contractManifestDecodeObject(t *testing.T, raw []byte, label string) map[string]any {
	t.Helper()
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.UseNumber()
	var value map[string]any
	if err := decoder.Decode(&value); err != nil {
		t.Fatalf("decoding %s: %v", label, err)
	}
	return value
}

type contractManifestTool struct {
	Name              string          `json:"name"`
	Title             string          `json:"title"`
	Description       string          `json:"description"`
	Method            string          `json:"method"`
	Path              string          `json:"path"`
	Annotations       json.RawMessage `json:"annotations"`
	SuccessMediaTypes []string        `json:"success_media_types"`
	InputSchema       json.RawMessage `json:"inputSchema"`
	OutputSchema      json.RawMessage `json:"outputSchema"`
}

type contractManifestFile struct {
	Tools []contractManifestTool `json:"tools"`
}

func contractManifestGet(t *testing.T, baseURL, path string) (int, []byte) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), testkit.HangTimeout)
	defer cancel()
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, baseURL+path, nil)
	if err != nil {
		t.Fatalf("building GET %s: %v", path, err)
	}
	response, err := contractManifestHTTPClient.Do(request)
	if err != nil {
		t.Fatalf("GET %s: %v", path, err)
	}
	defer func() { _ = response.Body.Close() }()
	body, err := io.ReadAll(response.Body)
	if err != nil {
		t.Fatalf("reading GET %s: %v", path, err)
	}
	return response.StatusCode, body
}

// TestContractManifestMatchesToolsList checks the MCP tools/list response matches every committed manifest tool field.
func TestContractManifestMatchesToolsList(t *testing.T) {
	root := contractManifestModuleRoot(t)
	manifestBytes, err := os.ReadFile(filepath.Join(root, "internal", "train", "mcp", "tools.json"))
	if err != nil {
		t.Fatalf("reading tools.json: %v", err)
	}
	var manifest contractManifestFile
	if err := json.Unmarshal(manifestBytes, &manifest); err != nil {
		t.Fatalf("decoding tools.json: %v", err)
	}
	if len(manifest.Tools) == 0 {
		t.Fatal("tools.json has no tools")
	}

	h := testkit.NewHarness(t,
		testkit.WithTier(testkit.TierL2),
		testkit.WithTimeout(testkit.HangTimeout),
	)
	h.Start()
	ctx, cancel := context.WithTimeout(context.Background(), testkit.HangTimeout)
	defer cancel()
	session, err := h.MCP().Connect(ctx, mcp.ConnectOptions{})
	if err != nil {
		t.Fatalf("connecting the MCP client: %v", err)
	}
	t.Cleanup(func() { _ = session.Close() })
	listed, err := session.ListTools(ctx)
	if err != nil {
		t.Fatalf("listing MCP tools: %v", err)
	}
	if len(listed) != len(manifest.Tools) {
		t.Fatalf("tools/list returned %d tools, manifest has %d", len(listed), len(manifest.Tools))
	}
	listedByName := make(map[string]mcp.Tool, len(listed))
	for _, tool := range listed {
		if _, duplicate := listedByName[tool.Name]; duplicate {
			t.Errorf("tools/list repeats tool %q", tool.Name)
		}
		listedByName[tool.Name] = tool
	}
	manifestNames := make(map[string]bool, len(manifest.Tools))
	for _, entry := range manifest.Tools {
		if manifestNames[entry.Name] {
			t.Errorf("tools.json repeats tool %q", entry.Name)
		}
		manifestNames[entry.Name] = true
		tool, ok := listedByName[entry.Name]
		if !ok {
			t.Errorf("tools/list lacks tool %q", entry.Name)
			continue
		}
		if tool.Name != entry.Name {
			t.Errorf("tool name = %q, want %q", tool.Name, entry.Name)
		}
		if strings.TrimSpace(entry.Description) == "" || tool.Description != entry.Description {
			t.Errorf("%s description = %q, want %q", entry.Name, tool.Description, entry.Description)
		}
		if tool.Annotations == nil {
			t.Errorf("%s has no annotations in tools/list", entry.Name)
		} else if got, want := contractManifestCanonical(t, tool.Annotations, entry.Name+" listed annotations"), contractManifestCanonical(t, entry.Annotations, entry.Name+" manifest annotations"); got != want {
			t.Errorf("%s annotations = %s, manifest = %s", entry.Name, got, want)
		}
		if len(bytes.TrimSpace(entry.InputSchema)) == 0 || len(bytes.TrimSpace(tool.InputSchema)) == 0 {
			t.Errorf("%s has an empty input schema (manifest %d bytes, listed %d bytes)", entry.Name, len(entry.InputSchema), len(tool.InputSchema))
		} else if got, want := contractManifestCanonical(t, tool.InputSchema, entry.Name+" listed input schema"), contractManifestCanonical(t, entry.InputSchema, entry.Name+" manifest input schema"); got != want {
			t.Errorf("%s input schema = %s, manifest = %s", entry.Name, got, want)
		}
		manifestOutput := len(bytes.TrimSpace(entry.OutputSchema)) > 0 && !bytes.Equal(bytes.TrimSpace(entry.OutputSchema), []byte("null"))
		listedOutput := len(bytes.TrimSpace(tool.OutputSchema)) > 0 && !bytes.Equal(bytes.TrimSpace(tool.OutputSchema), []byte("null"))
		if entry.Name == "train.watch" {
			if manifestOutput {
				t.Errorf("train.watch manifest carries an output schema")
			}
			if listedOutput {
				t.Errorf("train.watch tools/list carries an output schema: %s", tool.OutputSchema)
			}
		}
		if manifestOutput != listedOutput {
			t.Errorf("%s output schema presence = %v in tools/list, %v in manifest", entry.Name, listedOutput, manifestOutput)
			continue
		}
		if manifestOutput {
			if got, want := contractManifestCanonical(t, tool.OutputSchema, entry.Name+" listed output schema"), contractManifestCanonical(t, entry.OutputSchema, entry.Name+" manifest output schema"); got != want {
				t.Errorf("%s output schema = %s, manifest = %s", entry.Name, got, want)
			}
		}
	}
	for _, tool := range listed {
		if !manifestNames[tool.Name] {
			t.Errorf("tools/list advertises %q, which the manifest does not declare", tool.Name)
		}
	}
	watchTool, ok := listedByName["train.watch"]
	if !ok {
		t.Fatal("tools/list lacks train.watch")
	}
	if len(bytes.TrimSpace(watchTool.OutputSchema)) > 0 {
		t.Errorf("train.watch output schema = %s, want none", watchTool.OutputSchema)
	}
	if got := contractManifestCanonical(t, watchTool.Annotations, "train.watch annotations"); !strings.Contains(got, `"readOnlyHint":true`) || !strings.Contains(got, `"idempotentHint":true`) || !strings.Contains(got, `"destructiveHint":false`) {
		t.Errorf("train.watch annotations = %s, want readOnly/in:idempotent true and destructive false", got)
	}
}

// TestContractManifestOpenAPIMergesObserveFragment checks GET /openapi.json publishes the observe fragment alongside the train fragment.
func TestContractManifestOpenAPIMergesObserveFragment(t *testing.T) {
	root := contractManifestModuleRoot(t)
	trainFragmentBytes, err := os.ReadFile(filepath.Join(root, "internal", "train", "openapi", "train.json"))
	if err != nil {
		t.Fatalf("reading train.json: %v", err)
	}
	observeFragmentBytes, err := os.ReadFile(filepath.Join(root, "internal", "observe", "openapi", "observe.json"))
	if err != nil {
		t.Fatalf("reading observe.json: %v", err)
	}
	trainFragment := contractManifestDecodeObject(t, trainFragmentBytes, "train.json")
	observeFragment := contractManifestDecodeObject(t, observeFragmentBytes, "observe.json")

	h := testkit.NewHarness(t,
		testkit.WithTier(testkit.TierL2),
		testkit.WithTimeout(testkit.HangTimeout),
	)
	h.Start()
	status, body := contractManifestGet(t, h.BaseURL(), "/openapi.json")
	if status != http.StatusOK {
		t.Fatalf("GET /openapi.json status = %d, body=%s", status, body)
	}
	document := contractManifestDecodeObject(t, body, "/openapi.json")
	if document["openapi"] != "3.1.0" {
		t.Errorf("/openapi.json openapi = %v, want 3.1.0", document["openapi"])
	}

	fragments, ok := document["x-fragments"].([]any)
	if !ok {
		t.Fatalf("/openapi.json x-fragments = %T, want array", document["x-fragments"])
	}
	fragmentModules := map[string]string{}
	for _, rawFragment := range fragments {
		fragment, _ := rawFragment.(map[string]any)
		module, _ := fragment["module"].(string)
		endpoint, _ := fragment["endpoint"].(string)
		fragmentModules[module] = endpoint
	}
	for _, module := range []string{"train", "observe"} {
		if endpoint, present := fragmentModules[module]; !present || endpoint != "api" {
			t.Errorf("/openapi.json x-fragments for %q = %q (present %v), want endpoint api", module, endpoint, present)
		}
	}

	mergedPaths := contractManifestObject(t, document["paths"], "paths")
	mergedComponents := contractManifestObject(t, document["components"], "components")
	mergedSchemas := contractManifestObject(t, mergedComponents["schemas"], "components.schemas")
	for name, fragment := range map[string]map[string]any{"train": trainFragment, "observe": observeFragment} {
		fragmentPaths := contractManifestObject(t, fragment["paths"], name+" paths")
		for path, rawItem := range fragmentPaths {
			absolute := "/api/v1" + path
			mergedItem, ok := mergedPaths[absolute].(map[string]any)
			if !ok {
				t.Errorf("/openapi.json lacks %s path %s", name, absolute)
				continue
			}
			item, _ := rawItem.(map[string]any)
			for method, rawOperation := range item {
				mergedRaw, ok := mergedItem[method]
				if !ok {
					t.Errorf("/openapi.json path %s lacks method %s", absolute, method)
					continue
				}
				mergedOperation, _ := mergedRaw.(map[string]any)
				operationID, _ := mergedOperation["operationId"].(string)
				originalOperation, _ := rawOperation.(map[string]any)
				if wantID, _ := originalOperation["operationId"].(string); operationID != wantID {
					t.Errorf("%s %s operationId = %q, want %q", method, absolute, operationID, wantID)
				}
				comparable := make(map[string]any, len(mergedOperation))
				for key, value := range mergedOperation {
					switch key {
					case "x-endpoint", "tags":
						continue
					}
					comparable[key] = value
				}
				if got, want := contractManifestCanonical(t, comparable, absolute+" merged operation"), contractManifestCanonical(t, originalOperation, absolute+" fragment operation"); got != want {
					t.Errorf("%s %s merged operation = %s, fragment = %s", method, absolute, got, want)
				}
			}
		}
		components := contractManifestObject(t, fragment["components"], name+" components")
		schemas := contractManifestObject(t, components["schemas"], name+" schemas")
		for schemaName, rawSchema := range schemas {
			mergedSchema, ok := mergedSchemas[schemaName]
			if !ok {
				t.Errorf("/openapi.json lacks %s component schema %q", name, schemaName)
				continue
			}
			if got, want := contractManifestCanonical(t, mergedSchema, schemaName+" merged"), contractManifestCanonical(t, rawSchema, schemaName+" fragment"); got != want {
				t.Errorf("/openapi.json component schema %q from %s = %s, fragment = %s", schemaName, name, got, want)
			}
		}
	}

	for _, path := range []string{"/api/v1/observe/trains", "/api/v1/observe/trains/{target}", "/api/v1/observe/trains/{target}/changes", "/api/v1/observe/report", "/api/v1/observe/metrics"} {
		if _, ok := mergedPaths[path]; !ok {
			t.Errorf("/openapi.json lacks observe path %s", path)
		}
	}
	for _, schemaName := range []string{"FleetView", "TrainView", "ChangePage", "ReportView", "ReportTotals", "ReportError"} {
		schema, ok := mergedSchemas[schemaName].(map[string]any)
		if !ok {
			t.Errorf("/openapi.json lacks observe schema %q", schemaName)
			continue
		}
		if properties, _ := schema["properties"].(map[string]any); len(properties) == 0 {
			t.Errorf("/openapi.json observe schema %q has no properties", schemaName)
		}
	}
	if _, ok := mergedSchemas["Problem"]; !ok {
		t.Error("/openapi.json lacks the shared Problem schema")
	}
}

func contractManifestObject(t *testing.T, value any, label string) map[string]any {
	t.Helper()
	object, ok := value.(map[string]any)
	if !ok {
		t.Fatalf("%s = %T, want object", label, value)
	}
	return object
}
