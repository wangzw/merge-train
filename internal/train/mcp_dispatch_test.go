package train

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	mcpsdk "github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/vislake/speed/pkg/config"
	"github.com/vislake/speed/pkg/core"
	speedhttp "github.com/vislake/speed/pkg/http"
	speedlog "github.com/vislake/speed/pkg/log"
	speedmcp "github.com/vislake/speed/pkg/mcp"
	"github.com/vislake/speed/pkg/mcp/events"
)

const mcpDispatchTransportModuleName = "test.mcp-dispatch-transport"

type mcpDispatchTransport struct {
	engine *gin.Engine
	err    error
}

func (t *mcpDispatchTransport) Endpoints() []string { return []string{"api"} }

func (t *mcpDispatchTransport) Endpoint(name string) (speedhttp.Endpoint, error) {
	if name != "api" {
		return nil, fmt.Errorf("unknown endpoint %q", name)
	}
	return &mcpDispatchEndpoint{engine: t.engine}, nil
}

func (t *mcpDispatchTransport) Dispatch(context.Context, string, http.ResponseWriter, *http.Request) error {
	return t.err
}

type mcpDispatchEndpoint struct{ engine *gin.Engine }

func (e *mcpDispatchEndpoint) Route(method, path string, handlers ...gin.HandlerFunc) {
	e.engine.Handle(method, path, handlers...)
}

func (e *mcpDispatchEndpoint) Use(speedhttp.Middleware) {}

func (e *mcpDispatchEndpoint) Accepting() bool { return true }

type mcpDispatchProblem struct {
	Type   string `json:"type"`
	Title  string `json:"title"`
	Status int    `json:"status"`
}

func callMCPDispatchProblem(ctx context.Context, session *mcpsdk.ClientSession, params *mcpsdk.CallToolParams) (mcpDispatchProblem, error) {
	result, err := session.CallTool(ctx, params)
	if err != nil {
		return mcpDispatchProblem{}, fmt.Errorf("calling %s: %w", params.Name, err)
	}
	if result == nil || !result.IsError {
		return mcpDispatchProblem{}, fmt.Errorf("%s result = %+v, want an error result", params.Name, result)
	}
	if len(result.Content) != 1 {
		return mcpDispatchProblem{}, fmt.Errorf("%s content = %v, want one problem document", params.Name, result.Content)
	}
	text, ok := result.Content[0].(*mcpsdk.TextContent)
	if !ok {
		return mcpDispatchProblem{}, fmt.Errorf("%s content = %T, want text", params.Name, result.Content[0])
	}
	var problem mcpDispatchProblem
	if err := json.Unmarshal([]byte(text.Text), &problem); err != nil {
		return mcpDispatchProblem{}, fmt.Errorf("decoding the %s refusal %q: %w", params.Name, text.Text, err)
	}
	return problem, nil
}

func requireDispatchRefusalProblem(label string, problem mcpDispatchProblem) error {
	if problem.Type != "about:blank" {
		return fmt.Errorf("%s dispatch refusal type = %q, want about:blank", label, problem.Type)
	}
	if problem.Status != http.StatusServiceUnavailable {
		return fmt.Errorf("%s dispatch refusal status = %d, want 503", label, problem.Status)
	}
	if problem.Title != http.StatusText(http.StatusServiceUnavailable) {
		return fmt.Errorf("%s dispatch refusal title = %q, want %q", label, problem.Title, http.StatusText(http.StatusServiceUnavailable))
	}
	return nil
}

type mcpDispatchExercise func(ctx context.Context, baseURL string, httpClient *http.Client, session *mcpsdk.ClientSession) error

func runMCPDispatchRefusal(t *testing.T, exercise func(context.Context, *mcpsdk.ClientSession) error) {
	t.Helper()
	runMCPDispatchAssembly(t, nil, nil, func(ctx context.Context, _ string, _ *http.Client, session *mcpsdk.ClientSession) error {
		return exercise(ctx, session)
	})
}

func runMCPDispatchAssembly(t *testing.T, extraResources []any, moduleInit func(context.Context, *core.Registry) error, exercise mcpDispatchExercise) {
	t.Helper()
	document, err := generateOpenAPIDocument()
	if err != nil {
		t.Fatalf("generating the OpenAPI fragment: %v", err)
	}
	spec := trainSpec
	spec.Document = document
	reader, err := newToolsConfigReader(map[string]any{
		"mcp": map[string]any{
			"servers": map[string]any{toolServerName: map[string]any{"endpoint": "api", "path": "/mcp/train"}},
		},
	})
	if err != nil {
		t.Fatalf("building the speed configuration reader: %v", err)
	}
	gin.SetMode(gin.TestMode)
	engine := gin.New()
	transport := &mcpDispatchTransport{engine: engine, err: speedhttp.ErrNotAccepting}
	reg := core.New()
	reg.Register(config.Module())
	reg.Register(speedlog.Module())
	reg.Register(core.Module{
		Name: mcpDispatchTransportModuleName,
		Provides: []core.Provision{
			{Token: (*speedhttp.Router)(nil)},
			{Token: (*speedhttp.Dispatcher)(nil)},
		},
		New: func(context.Context, *core.Registry) (any, error) { return transport, nil },
	})
	reg.Register(speedmcp.Module())
	resources := append([]any{spec}, extraResources...)
	reg.Register(core.Module{
		Name:      ModuleName,
		Resources: resources,
		Requires:  []core.Requirement{{Token: (*events.Registry)(nil), Optional: true}},
		Init: func(ctx context.Context, reg *core.Registry, _ any) error {
			if moduleInit == nil {
				return nil
			}
			return moduleInit(ctx, reg)
		},
	})
	reg.Supply(reader, config.ModuleName)
	logs := &toolsLogSink{}
	reg.Supply(toolsCaptureLogger{logger: slog.New(slog.NewJSONHandler(logs, nil))}, speedlog.ModuleName)

	ctx, cancel := context.WithTimeout(context.Background(), testHangTimeout)
	defer cancel()
	err = reg.Drive(ctx, core.Drive{
		Depth: core.StageServe,
		Participants: []string{
			config.ModuleName, speedlog.ModuleName, mcpDispatchTransportModuleName, speedmcp.ModuleName, ModuleName,
		},
		Action: func(ctx context.Context, _ *core.Registry) error {
			server := httptest.NewServer(engine)
			defer server.Close()
			client := mcpsdk.NewClient(&mcpsdk.Implementation{Name: "test", Version: "1"}, nil)
			session, err := client.Connect(ctx, &mcpsdk.StreamableClientTransport{
				Endpoint:             server.URL + "/mcp/train",
				DisableStandaloneSSE: true,
			}, &mcpsdk.ClientSessionOptions{ProtocolVersion: "2026-07-28"})
			if err != nil {
				return fmt.Errorf("connecting the SDK client: %w", err)
			}
			defer func() { _ = session.Close() }()
			httpClient := server.Client()
			httpClient.Timeout = testHangTimeout
			return exercise(ctx, server.URL, httpClient, session)
		},
	})
	if err != nil {
		t.Fatalf("running the speed MCP assembly: %v", err)
	}
}

type mcpEventStandInSource struct {
	opened atomic.Int32
}

var _ events.Source = (*mcpEventStandInSource)(nil)

func (s *mcpEventStandInSource) Open(context.Context, events.Caller, json.RawMessage) (events.Stream, error) {
	s.opened.Add(1)
	return &mcpEventStandInStream{}, nil
}

type mcpEventStandInStream struct{}

var _ events.Stream = (*mcpEventStandInStream)(nil)

func (*mcpEventStandInStream) Latest(context.Context) (string, error) { return "0", nil }

func (*mcpEventStandInStream) Read(context.Context, string, time.Time) (events.Page, error) {
	return events.Page{}, events.ErrEnded
}

func (*mcpEventStandInStream) Changed() <-chan struct{} {
	closed := make(chan struct{})
	close(closed)
	return closed
}

func (*mcpEventStandInStream) Close() {}

// TestMCPDispatchRefusalReturns503Problem checks a replayed tool call whose dispatch is refused returns the speed mcp 503 problem document.
func TestMCPDispatchRefusalReturns503Problem(t *testing.T) {
	runMCPDispatchRefusal(t, func(ctx context.Context, session *mcpsdk.ClientSession) error {
		problem, err := callMCPDispatchProblem(ctx, session, &mcpsdk.CallToolParams{
			Name:      "train.config",
			Arguments: map[string]any{},
		})
		if err != nil {
			return err
		}
		return requireDispatchRefusalProblem("train.config", problem)
	})
}

// TestMCPEventStreamGuardDispatchRefusalIsError checks an events/stream request whose Guard replay is refused returns JSON-RPC -32603 and never opens the source.
func TestMCPEventStreamGuardDispatchRefusalIsError(t *testing.T) {
	source := &mcpEventStandInSource{}
	runMCPDispatchAssembly(t,
		[]any{trainEventType},
		func(_ context.Context, reg *core.Registry) error {
			registry, err := core.Resolve[events.Registry](reg)
			if err != nil {
				return fmt.Errorf("resolving the events registry: %w", err)
			}
			if registry == nil {
				return errors.New("events registry is nil")
			}
			if err := registry.Register("train.event", source); err != nil {
				return fmt.Errorf("registering the train.event source: %w", err)
			}
			return nil
		},
		func(ctx context.Context, baseURL string, httpClient *http.Client, _ *mcpsdk.ClientSession) error {
			body := `{"jsonrpc":"2.0","id":"events-1","method":"events/stream","params":{"name":"train.event","arguments":{"target":"main"},"_meta":{"io.modelcontextprotocol/protocolVersion":"2026-07-28","io.modelcontextprotocol/clientCapabilities":{"extensions":{"io.modelcontextprotocol/events":{}}},"io.modelcontextprotocol/clientInfo":{"name":"merge-train-testkit","version":"0.1.0"}}}}`
			request, err := http.NewRequestWithContext(ctx, http.MethodPost, baseURL+"/mcp/train", strings.NewReader(body))
			if err != nil {
				return fmt.Errorf("building events/stream request: %w", err)
			}
			request.Header.Set("Content-Type", "application/json")
			request.Header.Set("Accept", "application/json, text/event-stream")
			request.Header.Set("Mcp-Protocol-Version", "2026-07-28")
			request.Header.Set("Mcp-Method", "events/stream")
			request.Header.Set("Mcp-Name", "train.event")
			response, err := httpClient.Do(request)
			if err != nil {
				return fmt.Errorf("posting events/stream request: %w", err)
			}
			defer func() { _ = response.Body.Close() }()
			raw, err := io.ReadAll(response.Body)
			if err != nil {
				return fmt.Errorf("reading events/stream refusal: %w", err)
			}
			if response.StatusCode != http.StatusOK {
				return fmt.Errorf("events/stream refusal status = %d, want 200: %s", response.StatusCode, raw)
			}
			if contentType := response.Header.Get("Content-Type"); !strings.HasPrefix(contentType, "application/json") {
				return fmt.Errorf("events/stream refusal Content-Type = %q, want application/json", contentType)
			}
			if bytes.Contains(raw, []byte("data:")) || bytes.Contains(raw, []byte("text/event-stream")) {
				return fmt.Errorf("events/stream refusal carried SSE bytes: %s", raw)
			}
			var envelope struct {
				JSONRPC string `json:"jsonrpc"`
				ID      string `json:"id"`
				Error   *struct {
					Code    int64  `json:"code"`
					Message string `json:"message"`
				} `json:"error"`
			}
			if err := json.Unmarshal(raw, &envelope); err != nil {
				return fmt.Errorf("decoding events/stream refusal %q: %w", raw, err)
			}
			if envelope.JSONRPC != "2.0" || envelope.ID != "events-1" {
				return fmt.Errorf("events/stream refusal envelope = jsonrpc %q id %q, want 2.0 and events-1", envelope.JSONRPC, envelope.ID)
			}
			if envelope.Error == nil || envelope.Error.Code != -32603 {
				return fmt.Errorf("events/stream refusal = %+v, want JSON-RPC error -32603", envelope.Error)
			}
			if opened := source.opened.Load(); opened != 0 {
				return fmt.Errorf("stand-in event source Open was called %d times, want 0", opened)
			}
			return nil
		})
}
