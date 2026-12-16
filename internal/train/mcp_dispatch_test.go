package train

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	mcpsdk "github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/vislake/speed/pkg/config"
	"github.com/vislake/speed/pkg/core"
	speedhttp "github.com/vislake/speed/pkg/http"
	speedlog "github.com/vislake/speed/pkg/log"
	speedmcp "github.com/vislake/speed/pkg/mcp"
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

func runMCPDispatchRefusal(t *testing.T, exercise func(context.Context, *mcpsdk.ClientSession) error) {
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
	reg.Register(core.Module{Name: ModuleName, Resources: []any{spec}})
	reg.Supply(reader, config.ModuleName)
	logs := &toolsLogSink{}
	reg.Supply(toolsCaptureLogger{logger: slog.New(slog.NewJSONHandler(logs, nil))}, speedlog.ModuleName)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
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
			return exercise(ctx, session)
		},
	})
	if err != nil {
		t.Fatalf("running the speed MCP assembly: %v", err)
	}
}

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

// TestMCPWatchDispatchRefusalReturns503Problem checks a replayed push tool call whose dispatch is refused returns the speed mcp 503 problem document before any stream.
func TestMCPWatchDispatchRefusalReturns503Problem(t *testing.T) {
	runMCPDispatchRefusal(t, func(ctx context.Context, session *mcpsdk.ClientSession) error {
		problem, err := callMCPDispatchProblem(ctx, session, &mcpsdk.CallToolParams{
			Name:      "train.watch",
			Arguments: map[string]any{"target": "main"},
			Meta:      mcpsdk.Meta{"progressToken": "watch-dispatch-refusal"},
		})
		if err != nil {
			return err
		}
		return requireDispatchRefusalProblem("train.watch", problem)
	})
}
