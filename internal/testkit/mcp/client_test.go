package mcp_test

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"sync"
	"testing"

	mcpsdk "github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/wangzw/merge-train/internal/testkit"
	"github.com/wangzw/merge-train/internal/testkit/mcp"
)

const fixtureProblemText = `{"type":"urn:merge-train:conflict","title":"Conflict","status":409,"detail":"segment already accepted"}`

type fixtureMCPServer struct {
	httpServer *httptest.Server

	mu    sync.Mutex
	paths []string
}

func newFixtureMCPServer(t *testing.T) *fixtureMCPServer {
	t.Helper()
	fixture := &fixtureMCPServer{}
	server := mcpsdk.NewServer(
		&mcpsdk.Implementation{Name: "fixture", Version: "1.0.0"},
		&mcpsdk.ServerOptions{
			Capabilities: &mcpsdk.ServerCapabilities{Tools: &mcpsdk.ToolCapabilities{}},
		},
	)
	fixture.addTools(server)

	getServer := func(*http.Request) *mcpsdk.Server { return server }
	jsonHandler := mcpsdk.NewStreamableHTTPHandler(getServer, &mcpsdk.StreamableHTTPOptions{
		Stateless:                  true,
		JSONResponse:               true,
		DisableLocalhostProtection: true,
	})
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fixture.mu.Lock()
		fixture.paths = append(fixture.paths, r.URL.Path)
		fixture.mu.Unlock()
		jsonHandler.ServeHTTP(w, r)
	})
	fixture.httpServer = httptest.NewServer(handler)
	t.Cleanup(fixture.httpServer.Close)
	return fixture
}

func (f *fixtureMCPServer) URL() string {
	return f.httpServer.URL
}

func (f *fixtureMCPServer) pathsSnapshot() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.paths...)
}

func (f *fixtureMCPServer) addTools(server *mcpsdk.Server) {
	server.AddTool(&mcpsdk.Tool{
		Name:        "echo",
		Description: "Echoes text and a number.",
		Annotations: &mcpsdk.ToolAnnotations{
			ReadOnlyHint:    true,
			DestructiveHint: fixtureBoolPtr(false),
			IdempotentHint:  true,
			Title:           "Echo",
		},
		InputSchema: map[string]any{
			"type": "object",
			"properties": map[string]any{
				"text": map[string]any{"type": "string"},
				"n":    map[string]any{"type": "integer"},
			},
			"additionalProperties": false,
		},
		OutputSchema: map[string]any{
			"type": "object",
			"properties": map[string]any{
				"echo": map[string]any{"type": "string"},
				"n":    map[string]any{"type": "integer"},
			},
		},
	}, func(_ context.Context, req *mcpsdk.CallToolRequest) (*mcpsdk.CallToolResult, error) {
		var args struct {
			Text string `json:"text"`
			N    int    `json:"n"`
		}
		if len(req.Params.Arguments) > 0 {
			if err := json.Unmarshal(req.Params.Arguments, &args); err != nil {
				return fixtureErrorResult("invalid echo arguments: " + err.Error()), nil
			}
		}
		return fixtureStructuredResult(map[string]any{"echo": args.Text, "n": args.N}), nil
	})

	server.AddTool(&mcpsdk.Tool{
		Name:         "fail",
		Description:  "Returns a problem document as an error result.",
		InputSchema:  map[string]any{"type": "object", "properties": map[string]any{}},
		OutputSchema: map[string]any{"type": "object"},
	}, func(_ context.Context, _ *mcpsdk.CallToolRequest) (*mcpsdk.CallToolResult, error) {
		return fixtureErrorResult(fixtureProblemText), nil
	})

	server.AddTool(&mcpsdk.Tool{
		Name:        "inspect",
		Description: "Returns the request metadata and protocol version.",
		InputSchema: map[string]any{
			"type":                 "object",
			"properties":           map[string]any{},
			"additionalProperties": false,
		},
		OutputSchema: map[string]any{
			"type": "object",
			"properties": map[string]any{
				"protocol_version": map[string]any{"type": "string"},
				"meta":             map[string]any{"type": "object"},
				"arguments":        map[string]any{},
			},
		},
	}, func(_ context.Context, req *mcpsdk.CallToolRequest) (*mcpsdk.CallToolResult, error) {
		var arguments any
		if len(req.Params.Arguments) > 0 {
			_ = json.Unmarshal(req.Params.Arguments, &arguments)
		}
		payload := map[string]any{
			"protocol_version": req.ProtocolVersion(),
			"meta":             req.Params.GetMeta(),
			"arguments":        arguments,
		}
		return fixtureStructuredResult(payload), nil
	})
}

func fixtureErrorResult(text string) *mcpsdk.CallToolResult {
	return &mcpsdk.CallToolResult{
		IsError: true,
		Content: []mcpsdk.Content{&mcpsdk.TextContent{Text: text}},
	}
}

func fixtureStructuredResult(payload map[string]any) *mcpsdk.CallToolResult {
	body, err := json.Marshal(payload)
	if err != nil {
		return fixtureErrorResult(err.Error())
	}
	return &mcpsdk.CallToolResult{
		Content:           []mcpsdk.Content{&mcpsdk.TextContent{Text: string(body)}},
		StructuredContent: payload,
	}
}

func fixtureBoolPtr(value bool) *bool {
	return &value
}

func fixtureContext(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), testkit.HangTimeout)
	t.Cleanup(cancel)
	return ctx
}

func fixtureConnect(t *testing.T, fixture *fixtureMCPServer, opts mcp.ConnectOptions) *mcp.Session {
	t.Helper()
	client := mcp.New(fixture.URL(), "/mcp/train")
	session, err := client.Connect(fixtureContext(t), opts)
	if err != nil {
		t.Fatalf("connecting: %v", err)
	}
	t.Cleanup(func() { _ = session.Close() })
	return session
}

func fixtureDecodeRawMap(t *testing.T, raw json.RawMessage) map[string]any {
	t.Helper()
	var value map[string]any
	if err := json.Unmarshal(raw, &value); err != nil {
		t.Fatalf("decoding raw JSON %s: %v", raw, err)
	}
	return value
}

// TestConnectListTools checks tool list decoding and the default protocol negotiation.
func TestConnectListTools(t *testing.T) {
	fixture := newFixtureMCPServer(t)
	ctx := fixtureContext(t)
	session := fixtureConnect(t, fixture, mcp.ConnectOptions{})

	tools, err := session.ListTools(ctx)
	if err != nil {
		t.Fatalf("ListTools: %v", err)
	}
	if len(tools) != 3 {
		t.Fatalf("ListTools returned %d tools, want 3", len(tools))
	}
	byName := make(map[string]mcp.Tool, len(tools))
	for _, tool := range tools {
		byName[tool.Name] = tool
	}
	echo, ok := byName["echo"]
	if !ok {
		t.Fatal("tool list has no echo tool")
	}
	if echo.Description != "Echoes text and a number." {
		t.Errorf("echo description = %q", echo.Description)
	}
	wantAnnotations := map[string]any{
		"readOnlyHint":    true,
		"destructiveHint": false,
		"idempotentHint":  true,
		"title":           "Echo",
	}
	if !reflect.DeepEqual(echo.Annotations, wantAnnotations) {
		t.Errorf("echo annotations = %v, want %v", echo.Annotations, wantAnnotations)
	}
	inputSchema := fixtureDecodeRawMap(t, echo.InputSchema)
	if inputSchema["type"] != "object" {
		t.Errorf("echo input schema type = %v, want object", inputSchema["type"])
	}
	properties, _ := inputSchema["properties"].(map[string]any)
	if _, ok := properties["text"]; !ok {
		t.Errorf("echo input schema properties = %v, want text", properties)
	}
	if inputSchema["additionalProperties"] != false {
		t.Errorf("echo input additionalProperties = %v, want false", inputSchema["additionalProperties"])
	}
	outputSchema := fixtureDecodeRawMap(t, echo.OutputSchema)
	if outputSchema["type"] != "object" {
		t.Errorf("echo output schema type = %v, want object", outputSchema["type"])
	}

	inspect, err := session.CallRaw(ctx, "inspect", nil, mcp.CallOptions{})
	if err != nil {
		t.Fatalf("inspect call: %v", err)
	}
	if got := inspect.Structured["protocol_version"]; got != "2026-07-28" {
		t.Errorf("negotiated protocol version = %v, want 2026-07-28", got)
	}
	for _, path := range fixture.pathsSnapshot() {
		if path != "/mcp/train" {
			t.Errorf("request path = %q, want /mcp/train", path)
		}
	}
}

// TestConnectExplicitProtocolVersion checks that Connect forwards a requested protocol version.
func TestConnectExplicitProtocolVersion(t *testing.T) {
	fixture := newFixtureMCPServer(t)
	ctx := fixtureContext(t)
	session := fixtureConnect(t, fixture, mcp.ConnectOptions{ProtocolVersion: "2025-11-25"})

	inspect, err := session.CallRaw(ctx, "inspect", nil, mcp.CallOptions{})
	if err != nil {
		t.Fatalf("inspect call: %v", err)
	}
	if got := inspect.Structured["protocol_version"]; got != "2025-11-25" {
		t.Errorf("negotiated protocol version = %v, want 2025-11-25", got)
	}
}

// TestCallDecodesContentAndStructured checks ordinary call results and their raw JSON.
func TestCallDecodesContentAndStructured(t *testing.T) {
	fixture := newFixtureMCPServer(t)
	ctx := fixtureContext(t)
	session := fixtureConnect(t, fixture, mcp.ConnectOptions{})

	result, err := session.Call(ctx, "echo", map[string]any{"text": "hello", "n": 41})
	if err != nil {
		t.Fatalf("Call: %v", err)
	}
	if result.IsError {
		t.Fatalf("Call result is an error: %v", result.Content)
	}
	if len(result.Content) != 1 {
		t.Fatalf("Call returned %d content blocks, want 1", len(result.Content))
	}
	var textPayload map[string]any
	if err := json.Unmarshal([]byte(result.Content[0]), &textPayload); err != nil {
		t.Fatalf("decoding content text %q: %v", result.Content[0], err)
	}
	wantStructured := map[string]any{"echo": "hello", "n": float64(41)}
	if !reflect.DeepEqual(result.Structured, wantStructured) {
		t.Errorf("Structured = %v, want %v", result.Structured, wantStructured)
	}
	if !reflect.DeepEqual(textPayload, wantStructured) {
		t.Errorf("content JSON = %v, want %v", textPayload, wantStructured)
	}
	raw := fixtureDecodeRawMap(t, result.Raw)
	if raw["isError"] == true {
		t.Errorf("raw result reports isError: %s", result.Raw)
	}
	if !reflect.DeepEqual(raw["structuredContent"], map[string]any{"echo": "hello", "n": float64(41)}) {
		t.Errorf("raw structuredContent = %v", raw["structuredContent"])
	}
}

// TestCallRawMapsMeta checks that call options become params._meta.
func TestCallRawMapsMeta(t *testing.T) {
	fixture := newFixtureMCPServer(t)
	ctx := fixtureContext(t)
	session := fixtureConnect(t, fixture, mcp.ConnectOptions{})

	options := mcp.CallOptions{
		Meta: map[string]any{"io.example/custom": "yes", "trace": "abc"},
	}
	result, err := session.CallRaw(ctx, "inspect", map[string]any{"answer": 42}, options)
	if err != nil {
		t.Fatalf("CallRaw: %v", err)
	}
	if result.IsError {
		t.Fatalf("CallRaw result is an error: %v", result.Content)
	}
	meta, ok := result.Structured["meta"].(map[string]any)
	if !ok {
		t.Fatalf("server meta = %v, want an object", result.Structured["meta"])
	}
	for key, want := range map[string]any{"io.example/custom": "yes", "trace": "abc"} {
		if got := meta[key]; got != want {
			t.Errorf("server meta %q = %v, want %v", key, got, want)
		}
	}
	wantMeta := map[string]any{"io.example/custom": "yes", "trace": "abc"}
	wantArguments := map[string]any{"answer": float64(42)}
	if !reflect.DeepEqual(result.Structured["arguments"], wantArguments) {
		t.Errorf("server arguments = %v, want %v", result.Structured["arguments"], wantArguments)
	}
	if !reflect.DeepEqual(options.Meta, wantMeta) {
		t.Errorf("CallRaw mutated the caller's Meta map: %v", options.Meta)
	}
}

// TestCallPreservesErrorResultText checks that an isError result keeps its text.
func TestCallPreservesErrorResultText(t *testing.T) {
	fixture := newFixtureMCPServer(t)
	ctx := fixtureContext(t)
	session := fixtureConnect(t, fixture, mcp.ConnectOptions{})

	result, err := session.Call(ctx, "fail", nil)
	if err != nil {
		t.Fatalf("Call fail returned a protocol error: %v", err)
	}
	if !result.IsError {
		t.Fatal("Call fail result is not an error result")
	}
	if len(result.Content) != 1 || result.Content[0] != fixtureProblemText {
		t.Errorf("error content = %q, want %q", result.Content, fixtureProblemText)
	}
	if result.Structured != nil {
		t.Errorf("error structured content = %v, want nil", result.Structured)
	}
	raw := fixtureDecodeRawMap(t, result.Raw)
	if raw["isError"] != true {
		t.Errorf("raw isError = %v, want true", raw["isError"])
	}
	if !strings.Contains(string(result.Raw), "urn:merge-train:conflict") {
		t.Errorf("raw result does not contain the problem document: %s", result.Raw)
	}
}
