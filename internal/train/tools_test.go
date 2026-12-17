package train

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"slices"
	"sync"
	"testing"

	mcpsdk "github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/vislake/speed/pkg/config"
	"github.com/vislake/speed/pkg/core"
	speedhttp "github.com/vislake/speed/pkg/http"
	"github.com/vislake/speed/pkg/http/openapigen"
	speedlog "github.com/vislake/speed/pkg/log"
	speedmcp "github.com/vislake/speed/pkg/mcp"
)

// TestToolsManifestMatchesGenerated checks that the embedded MCP tool manifest matches generated output byte for byte.
func TestToolsManifestMatchesGenerated(t *testing.T) {
	generated, err := generateToolsManifest()
	if err != nil {
		t.Fatalf("generating the MCP tool manifest: %v", err)
	}
	if os.Getenv("UPDATE") == "1" {
		if err := os.WriteFile("mcp/tools.json", generated, 0o644); err != nil {
			t.Fatalf("writing mcp/tools.json: %v", err)
		}
		return
	}
	stored, err := os.ReadFile("mcp/tools.json")
	if err != nil {
		t.Fatalf("reading mcp/tools.json: %v", err)
	}
	if !bytes.Equal(generated, stored) {
		t.Fatalf("mcp/tools.json is stale: stored file is %d bytes, generated manifest is %d bytes; run UPDATE=1 go test ./internal/train -run 'TestTools'",
			len(stored), len(generated))
	}
}

// TestToolsGenerationIsStable checks that repeated MCP manifest generation produces identical output.
func TestToolsGenerationIsStable(t *testing.T) {
	first, err := generateToolsManifest()
	if err != nil {
		t.Fatalf("first generation: %v", err)
	}
	second, err := generateToolsManifest()
	if err != nil {
		t.Fatalf("second generation: %v", err)
	}
	if !bytes.Equal(first, second) {
		t.Fatalf("two generations differ: %d and %d bytes", len(first), len(second))
	}
}

// TestToolsManifestEntries checks tool names, methods, paths, annotations and output schema presence.
func TestToolsManifestEntries(t *testing.T) {
	raw, err := generateToolsManifest()
	if err != nil {
		t.Fatalf("generating the manifest: %v", err)
	}
	var manifest toolsManifest
	if err := json.Unmarshal(raw, &manifest); err != nil {
		t.Fatalf("decoding the manifest: %v", err)
	}
	if len(manifest.Tools) != len(trainOperations)-1 {
		t.Fatalf("manifest has %d tools, want %d", len(manifest.Tools), len(trainOperations)-1)
	}
	expected := map[string]struct {
		method      string
		path        string
		readOnly    bool
		destructive bool
		idempotent  bool
	}{
		"train.status": {http.MethodGet, pathStatus, true, false, true},
		"train.submit": {http.MethodPost, pathSubmit, false, true, true},
		"train.cancel": {http.MethodPost, pathCancel, false, true, false},
		"train.retry":  {http.MethodPost, pathRetry, false, false, false},
		"train.accept": {http.MethodPost, pathAccept, false, false, false},
		"train.events": {http.MethodGet, pathEvents, true, false, true},
		"train.report": {http.MethodGet, pathReport, true, false, true},
		"train.sync":   {http.MethodPost, pathSync, false, false, true},
		"train.pause":  {http.MethodPost, pathPause, false, false, true},
		"train.resume": {http.MethodPost, pathResume, false, false, false},
		"train.config": {http.MethodGet, pathConfig, true, false, true},
	}
	seen := map[string]bool{}
	for _, tool := range manifest.Tools {
		want, ok := expected[tool.Name]
		if !ok {
			t.Errorf("unexpected tool %q", tool.Name)
			continue
		}
		seen[tool.Name] = true
		if tool.Method != want.method {
			t.Errorf("%s method = %s, want %s", tool.Name, tool.Method, want.method)
		}
		if tool.Path != openAPIPath(want.path) {
			t.Errorf("%s path = %s, want %s", tool.Name, tool.Path, openAPIPath(want.path))
		}
		if tool.Title == "" || tool.Description == "" {
			t.Errorf("%s title %q or description %q is empty", tool.Name, tool.Title, tool.Description)
		}
		if tool.Annotations.ReadOnlyHint != want.readOnly {
			t.Errorf("%s readOnlyHint = %v, want %v", tool.Name, tool.Annotations.ReadOnlyHint, want.readOnly)
		}
		if tool.Annotations.IdempotentHint != want.idempotent {
			t.Errorf("%s idempotentHint = %v, want %v", tool.Name, tool.Annotations.IdempotentHint, want.idempotent)
		}
		if tool.Annotations.DestructiveHint == nil || *tool.Annotations.DestructiveHint != want.destructive {
			t.Errorf("%s destructiveHint = %v, want %v", tool.Name, tool.Annotations.DestructiveHint, want.destructive)
		}
		if tool.Annotations.OpenWorldHint != nil {
			t.Errorf("%s openWorldHint = %v, want unset", tool.Name, *tool.Annotations.OpenWorldHint)
		}
		if tool.InputSchema["type"] != "object" {
			t.Errorf("%s input schema type = %v, want object", tool.Name, tool.InputSchema["type"])
		}
		if tool.InputSchema["additionalProperties"] != false {
			t.Errorf("%s input schema additionalProperties = %v, want false", tool.Name, tool.InputSchema["additionalProperties"])
		}
		if tool.OutputSchema == nil {
			t.Errorf("%s carries no output schema", tool.Name)
		}
		if !slices.Equal(tool.SuccessMediaTypes, []string{"application/json"}) {
			t.Errorf("%s success media types = %v, want [application/json]", tool.Name, tool.SuccessMediaTypes)
		}
	}
	for name := range expected {
		if !seen[name] {
			t.Errorf("tool %q is missing from the manifest", name)
		}
	}
	for _, tool := range manifest.Tools {
		if tool.Name == "train.watch" {
			t.Errorf("manifest contains train.watch")
		}
	}
}

// TestToolsInputSchemas checks tool input schemas expose path, query and body properties as documented.
func TestToolsInputSchemas(t *testing.T) {
	raw, err := generateToolsManifest()
	if err != nil {
		t.Fatalf("generating the manifest: %v", err)
	}
	var manifest toolsManifest
	if err := json.Unmarshal(raw, &manifest); err != nil {
		t.Fatalf("decoding the manifest: %v", err)
	}
	byName := map[string]toolsManifestEntry{}
	for _, tool := range manifest.Tools {
		byName[tool.Name] = tool
	}

	status := byName["train.status"]
	statusProperties := schemaProperties(t, status.InputSchema)
	if _, ok := statusProperties["target"]; !ok {
		t.Errorf("train.status input schema has no target property: %v", statusProperties)
	}
	if !slices.Equal(schemaRequired(t, status.InputSchema), []string{"target"}) {
		t.Errorf("train.status required = %v, want [target]", schemaRequired(t, status.InputSchema))
	}
	if _, hasBody := statusProperties["body"]; hasBody {
		t.Errorf("train.status input schema carries a body property")
	}

	submit := byName["train.submit"]
	submitProperties := schemaProperties(t, submit.InputSchema)
	if _, ok := submitProperties["body"]; !ok {
		t.Errorf("train.submit input schema has no body property: %v", keysAny(submitProperties))
	}
	if len(submitProperties) != 1 {
		t.Errorf("train.submit input schema properties = %v, want only body", keysAny(submitProperties))
	}
	if !slices.Equal(schemaRequired(t, submit.InputSchema), []string{"body"}) {
		t.Errorf("train.submit required = %v, want [body]", schemaRequired(t, submit.InputSchema))
	}
	body, _ := submitProperties["body"].(map[string]any)
	bodyRequired := schemaRequired(t, body)
	for _, name := range []string{"target", "branch", "head", "base", "requested_by"} {
		if !slices.Contains(bodyRequired, name) {
			t.Errorf("train.submit body required %v lacks %q", bodyRequired, name)
		}
	}
	if slices.Contains(bodyRequired, "tag") || slices.Contains(bodyRequired, "mode") || slices.Contains(bodyRequired, "reason") {
		t.Errorf("train.submit body required %v includes an optional field", bodyRequired)
	}
	if got := body["additionalProperties"]; got != false {
		t.Errorf("train.submit body additionalProperties = %v, want false", got)
	}

	cancel := byName["train.cancel"]
	cancelProperties := schemaProperties(t, cancel.InputSchema)
	if _, ok := cancelProperties["id"]; !ok {
		t.Errorf("train.cancel input schema has no id property")
	}
	if _, ok := cancelProperties["body"]; !ok {
		t.Errorf("train.cancel input schema has no body property")
	}
	if !slices.Equal(schemaRequired(t, cancel.InputSchema), []string{"id", "body"}) {
		t.Errorf("train.cancel required = %v, want [id body]", schemaRequired(t, cancel.InputSchema))
	}

	events := byName["train.events"]
	eventProperties := schemaProperties(t, events.InputSchema)
	for _, name := range []string{"target", "since", "wait", "limit", "until"} {
		if _, ok := eventProperties[name]; !ok {
			t.Errorf("train.events input schema has no %q property", name)
		}
	}
	if !slices.Equal(schemaRequired(t, events.InputSchema), []string{"target"}) {
		t.Errorf("train.events required = %v, want [target]", schemaRequired(t, events.InputSchema))
	}

	config := byName["train.config"]
	if properties := schemaProperties(t, config.InputSchema); len(properties) != 0 {
		t.Errorf("train.config input schema properties = %v, want none", keysAny(properties))
	}
	if len(schemaRequired(t, config.InputSchema)) != 0 {
		t.Errorf("train.config input schema has required fields: %v", schemaRequired(t, config.InputSchema))
	}
}

// TestToolsDescriptionFallback checks tool descriptions fall back to the operation description.
func TestToolsDescriptionFallback(t *testing.T) {
	type fallbackResponse struct {
		Value string `json:"value" required:"true"`
	}
	success := []speedhttp.Response{jsonSuccess("ok")}
	ops := speedhttp.Operations{
		speedhttp.NewOperation[struct{}, fallbackResponse](
			"train.a", http.MethodGet, "/a", "summary-a", "description-a", nil,
			success,
			speedhttp.Public(),
			speedhttp.ExportTool(speedhttp.Tool{Servers: []string{"train"}, Description: "tool-a", ReadOnly: boolPtr(true), Destructive: boolPtr(false), Idempotent: boolPtr(true)}),
		),
		speedhttp.NewOperation[struct{}, fallbackResponse](
			"train.b", http.MethodGet, "/b", "summary-b", "description-b", nil,
			success,
			speedhttp.Public(),
			speedhttp.ExportTool(speedhttp.Tool{Servers: []string{"train"}, ReadOnly: boolPtr(true), Destructive: boolPtr(false), Idempotent: boolPtr(true)}),
		),
		speedhttp.NewOperation[struct{}, fallbackResponse](
			"train.c", http.MethodGet, "/c", "summary-c", "", nil,
			success,
			speedhttp.Public(),
			speedhttp.ExportTool(speedhttp.Tool{Servers: []string{"train"}, ReadOnly: boolPtr(true), Destructive: boolPtr(false), Idempotent: boolPtr(true)}),
		),
	}
	document, err := openapigen.Generate("test", "1", ops)
	if err != nil {
		t.Fatalf("generating the test fragment: %v", err)
	}
	manifest, err := toolsManifestFromDocument(document)
	if err != nil {
		t.Fatalf("building the test manifest: %v", err)
	}
	want := map[string]string{
		"train.a": "tool-a",
		"train.b": "description-b",
		"train.c": "summary-c",
	}
	if len(manifest.Tools) != len(want) {
		t.Fatalf("manifest has %d tools, want %d", len(manifest.Tools), len(want))
	}
	for _, tool := range manifest.Tools {
		if tool.Description != want[tool.Name] {
			t.Errorf("%s description = %q, want %q", tool.Name, tool.Description, want[tool.Name])
		}
	}
}

type toolsConfigReader struct{ sections map[string]json.RawMessage }

func newToolsConfigReader(sections map[string]any) (toolsConfigReader, error) {
	reader := toolsConfigReader{sections: make(map[string]json.RawMessage, len(sections))}
	for path, value := range sections {
		raw, err := json.Marshal(value)
		if err != nil {
			return toolsConfigReader{}, fmt.Errorf("encoding config section %q: %w", path, err)
		}
		reader.sections[path] = raw
	}
	return reader, nil
}

func (r toolsConfigReader) Decode(path string, target any) error {
	raw, ok := r.sections[path]
	if !ok {
		return nil
	}
	return json.Unmarshal(raw, target)
}

type toolsLogSink struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (s *toolsLogSink) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.buf.Write(p)
}

func (s *toolsLogSink) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.buf.String()
}

type toolsCaptureLogger struct{ logger *slog.Logger }

func (l toolsCaptureLogger) Named(string) *slog.Logger   { return l.logger }
func (toolsCaptureLogger) Redaction() speedlog.Redaction { return nil }

func toolsListeningAddress(t *testing.T, sink *toolsLogSink, listener string) string {
	t.Helper()
	for _, line := range bytes.Split([]byte(sink.String()), []byte("\n")) {
		if len(bytes.TrimSpace(line)) == 0 {
			continue
		}
		var record map[string]any
		if err := json.Unmarshal(line, &record); err != nil {
			continue
		}
		if record["msg"] != "an HTTP listener is listening" || record["listener"] != listener {
			continue
		}
		if address, _ := record["address"].(string); address != "" {
			return address
		}
	}
	t.Fatalf("the speed HTTP listener wrote no listening record for %q:\n%s", listener, sink.String())
	return ""
}

// TestToolsManifestMatchesSpeedMCPToolsList checks the train manifest matches a real speed MCP tools/list response.
func TestToolsManifestMatchesSpeedMCPToolsList(t *testing.T) {
	document, err := generateOpenAPIDocument()
	if err != nil {
		t.Fatalf("generating the OpenAPI fragment: %v", err)
	}
	generatedRaw, err := generateToolsManifest()
	if err != nil {
		t.Fatalf("generating the MCP tool manifest: %v", err)
	}
	var custom toolsManifest
	if err := json.Unmarshal(generatedRaw, &custom); err != nil {
		t.Fatalf("decoding the generated manifest: %v", err)
	}
	spec := trainSpec
	spec.Document = document
	reader, err := newToolsConfigReader(map[string]any{
		"http": map[string]any{
			"listeners": map[string]any{"backend": map[string]any{"address": "127.0.0.1:0"}},
			"endpoints": map[string]any{"api": map[string]any{"listener": "backend", "prefixes": []string{"/"}}},
		},
		"mcp": map[string]any{
			"servers": map[string]any{toolServerName: map[string]any{"endpoint": "api", "path": "/mcp/train"}},
		},
	})
	if err != nil {
		t.Fatalf("building the speed configuration reader: %v", err)
	}
	logs := &toolsLogSink{}
	reg := core.New()
	reg.Register(config.Module())
	reg.Register(speedlog.Module())
	reg.Register(speedhttp.Module())
	reg.Register(speedmcp.Module())
	reg.Register(core.Module{Name: ModuleName, Resources: []any{spec}})
	reg.Supply(reader, config.ModuleName)
	reg.Supply(toolsCaptureLogger{logger: slog.New(slog.NewJSONHandler(logs, nil))}, speedlog.ModuleName)

	ctx, cancel := context.WithTimeout(context.Background(), testHangTimeout)
	defer cancel()
	var listed []*mcpsdk.Tool
	err = reg.Drive(ctx, core.Drive{
		Depth: core.StageServe,
		Participants: []string{
			config.ModuleName, speedlog.ModuleName, speedhttp.ModuleName, speedmcp.ModuleName, ModuleName,
		},
		Action: func(ctx context.Context, _ *core.Registry) error {
			endpoint := "http://" + toolsListeningAddress(t, logs, "backend") + "/mcp/train"
			client := mcpsdk.NewClient(&mcpsdk.Implementation{Name: "test", Version: "1"}, nil)
			session, err := client.Connect(ctx, &mcpsdk.StreamableClientTransport{
				Endpoint:             endpoint,
				DisableStandaloneSSE: true,
			}, nil)
			if err != nil {
				return fmt.Errorf("connecting the SDK client to %s: %w", endpoint, err)
			}
			defer func() { _ = session.Close() }()
			result, err := session.ListTools(ctx, nil)
			if err != nil {
				return fmt.Errorf("MCP tools/list on %s: %w", endpoint, err)
			}
			listed = result.Tools
			return nil
		},
	})
	if err != nil {
		t.Fatalf("running the speed MCP assembly: %v", err)
	}
	if len(listed) != len(custom.Tools) {
		t.Fatalf("speed MCP tools/list returned %d tools, custom manifest has %d", len(listed), len(custom.Tools))
	}
	listedByName := make(map[string]*mcpsdk.Tool, len(listed))
	for _, tool := range listed {
		if tool.Name == "train.watch" {
			t.Errorf("speed MCP tools/list contains train.watch")
		}
		listedByName[tool.Name] = tool
	}
	manifestNames := make(map[string]bool, len(custom.Tools))
	for _, entry := range custom.Tools {
		manifestNames[entry.Name] = true
	}
	for _, tool := range listed {
		if !manifestNames[tool.Name] {
			t.Errorf("speed MCP tools/list returns tool %q absent from the generated manifest", tool.Name)
		}
	}
	for _, entry := range custom.Tools {
		listedTool, ok := listedByName[entry.Name]
		if !ok {
			t.Errorf("speed MCP tools/list lacks tool %q", entry.Name)
			continue
		}
		if listedTool.Name != entry.Name {
			t.Errorf("%s name = %q", entry.Name, listedTool.Name)
		}
		if listedTool.Title != entry.Title {
			t.Errorf("%s title = %q, want %q", entry.Name, listedTool.Title, entry.Title)
		}
		if listedTool.Description != entry.Description {
			t.Errorf("%s description = %q, want %q", entry.Name, listedTool.Description, entry.Description)
		}
		annotations := listedTool.Annotations
		if annotations == nil {
			t.Fatalf("%s has no annotations in speed MCP tools/list", entry.Name)
		}
		if annotations.ReadOnlyHint != entry.Annotations.ReadOnlyHint {
			t.Errorf("%s readOnlyHint = %v, want %v", entry.Name, annotations.ReadOnlyHint, entry.Annotations.ReadOnlyHint)
		}
		if annotations.IdempotentHint != entry.Annotations.IdempotentHint {
			t.Errorf("%s idempotentHint = %v, want %v", entry.Name, annotations.IdempotentHint, entry.Annotations.IdempotentHint)
		}
		if !equalBoolPtr(annotations.DestructiveHint, entry.Annotations.DestructiveHint) {
			t.Errorf("%s destructiveHint = %v, custom = %v", entry.Name, annotations.DestructiveHint, entry.Annotations.DestructiveHint)
		}
		if !equalBoolPtr(annotations.OpenWorldHint, entry.Annotations.OpenWorldHint) {
			t.Errorf("%s openWorldHint = %v, custom = %v", entry.Name, annotations.OpenWorldHint, entry.Annotations.OpenWorldHint)
		}
		if got, want := canonicalJSON(t, listedTool.InputSchema), canonicalJSON(t, entry.InputSchema); got != want {
			t.Errorf("%s input schema = %s, custom = %s", entry.Name, got, want)
		}
		if got, want := canonicalJSON(t, listedTool.OutputSchema), canonicalJSON(t, entry.OutputSchema); got != want {
			t.Errorf("%s output schema = %s, custom = %s", entry.Name, got, want)
		}
	}
}

// TestToolsGeneratedSchemasAcceptContractValues checks generated input schemas accept documented request values.
func TestToolsGeneratedSchemasAcceptContractValues(t *testing.T) {
	raw, err := generateToolsManifest()
	if err != nil {
		t.Fatalf("generating the manifest: %v", err)
	}
	var manifest toolsManifest
	if err := json.Unmarshal(raw, &manifest); err != nil {
		t.Fatalf("decoding the manifest: %v", err)
	}
	byName := map[string]toolsManifestEntry{}
	for _, tool := range manifest.Tools {
		byName[tool.Name] = tool
	}

	submit := byName["train.submit"]
	submitSchema := submit.OutputSchema
	submitState, ok := schemaProperties(t, submitSchema)["state"].(map[string]any)
	if !ok {
		t.Fatalf("train.submit output schema has no state property: %#v", submitSchema)
	}
	states := []string{"accepted", "checking", "passed", "failed"}
	enum := stringSlice(submitState["enum"])
	wantEnum := append([]string(nil), states...)
	slices.Sort(enum)
	slices.Sort(wantEnum)
	if !slices.Equal(enum, wantEnum) {
		t.Errorf("train.submit output state enum = %v, want %v", stringSlice(submitState["enum"]), states)
	}
	resolvedSubmit := resolveJSONSchema(t, submitSchema)
	for _, state := range states {
		doc := map[string]any{
			"segment_id":      float64(1),
			"state":           state,
			"position":        float64(1),
			"accepted_at":     "2026-12-14T09:00:00Z",
			"voided_segments": []any{},
			"cursor":          float64(2),
		}
		if err := resolvedSubmit.Validate(doc); err != nil {
			t.Errorf("train.submit output schema rejects state %q: %v", state, err)
		}
	}

	statusOutput := byName["train.status"].OutputSchema
	defs, ok := statusOutput["$defs"].(map[string]any)
	if !ok {
		t.Fatalf("train.status output schema has no $defs: %#v", keysAny(statusOutput))
	}
	paused, ok := defs["PausedStatus"].(map[string]any)
	if !ok {
		t.Fatalf("train.status output schema has no PausedStatus: %#v", keysAny(defs))
	}
	resolvedPaused := resolveJSONSchema(t, paused)
	if err := resolvedPaused.Validate(false); err != nil {
		t.Errorf("published PausedStatus schema rejects false: %v", err)
	}
	if err := resolvedPaused.Validate(map[string]any{
		"since":  "2026-12-14T09:50:00Z",
		"reason": "GitHub incident",
	}); err != nil {
		t.Errorf("published PausedStatus schema rejects pause object: %v", err)
	}
	if err := resolvedPaused.Validate(true); err == nil {
		t.Error("published PausedStatus schema accepts true")
	}
	resource, ok := defs["ResourceStatus"].(map[string]any)
	if !ok {
		t.Fatalf("train.status output schema has no ResourceStatus: %#v", keysAny(defs))
	}
	resourceProps, _ := resource["properties"].(map[string]any)
	maxSchema, ok := resourceProps["max_concurrent_jobs"].(map[string]any)
	if !ok {
		t.Fatalf("published ResourceStatus has no max_concurrent_jobs: %#v", keysAny(resourceProps))
	}
	if !schemaAllowsTypes(t, maxSchema, "null", "integer") {
		t.Errorf("published max_concurrent_jobs schema = %#v, want nullable integer", maxSchema)
	}
}

func equalBoolPtr(left, right *bool) bool {
	if left == nil || right == nil {
		return left == nil && right == nil
	}
	return *left == *right
}

func canonicalJSON(t *testing.T, value any) string {
	t.Helper()
	encoded, err := json.Marshal(value)
	if err != nil {
		t.Fatalf("marshaling %v: %v", value, err)
	}
	return string(encoded)
}

func schemaProperties(t *testing.T, schema map[string]any) map[string]any {
	t.Helper()
	properties, ok := schema["properties"].(map[string]any)
	if !ok {
		t.Fatalf("schema has no properties: %v", schema)
	}
	return properties
}

func schemaRequired(t *testing.T, schema map[string]any) []string {
	t.Helper()
	raw, ok := schema["required"]
	if !ok {
		return nil
	}
	items, ok := raw.([]any)
	if !ok {
		t.Fatalf("schema required is %T, want array", raw)
	}
	out := make([]string, 0, len(items))
	for _, item := range items {
		out = append(out, item.(string))
	}
	return out
}

func keysAny(values map[string]any) []string {
	out := make([]string, 0, len(values))
	for key := range values {
		out = append(out, key)
	}
	slices.Sort(out)
	return out
}
