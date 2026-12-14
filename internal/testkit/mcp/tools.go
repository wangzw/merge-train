package mcp

import (
	"context"
	"encoding/json"
	"errors"

	mcpsdk "github.com/modelcontextprotocol/go-sdk/mcp"
)

// CallOptions carries metadata for a tool call.
type CallOptions struct {
	// ProgressToken is placed in params._meta as progressToken when non-nil.
	ProgressToken any
	// Meta holds additional params._meta entries copied onto the request.
	Meta map[string]any
}

// Tool is one tool description returned by tools/list.
type Tool struct {
	// Name is the tool identifier used in tool calls.
	Name string
	// Description is the human-readable tool description.
	Description string
	// Annotations holds the tool annotations object, or nil when omitted.
	Annotations map[string]any
	// InputSchema is the tool input schema JSON.
	InputSchema json.RawMessage
	// OutputSchema is the tool output schema JSON, or nil for a push tool.
	OutputSchema json.RawMessage
}

// CallResult is the decoded result of one tool call.
type CallResult struct {
	// IsError reports whether the tool reported an error result.
	IsError bool
	// Content holds the text of each content block in order.
	Content []string
	// Structured holds the structuredContent object when the server sent one.
	Structured map[string]any
	// Raw is the JSON encoding of the tool result as returned by the SDK.
	Raw json.RawMessage
}

// Call calls a tool without extra call options.
func (s *Session) Call(ctx context.Context, name string, args map[string]any) (*CallResult, error) {
	return s.CallRaw(ctx, name, args, CallOptions{})
}

// CallRaw calls a tool with call options. A server error result is returned
// with IsError set on a nil error; transport and protocol failures are errors.
func (s *Session) CallRaw(ctx context.Context, name string, args map[string]any, opts CallOptions) (*CallResult, error) {
	if s == nil || s.sdk == nil || s.state == nil {
		return nil, errSessionClosed
	}
	params := &mcpsdk.CallToolParams{
		Name:      name,
		Arguments: args,
		Meta:      callMeta(opts),
	}
	result, err := s.sdk.CallTool(ctx, params)
	if err != nil {
		return nil, err
	}
	return callResultFromSDK(result)
}

// ListTools returns every tool offered by the server, following pages.
func (s *Session) ListTools(ctx context.Context) ([]Tool, error) {
	if s == nil || s.sdk == nil || s.state == nil {
		return nil, errSessionClosed
	}
	tools := make([]Tool, 0)
	for tool, err := range s.sdk.Tools(ctx, nil) {
		if err != nil {
			return nil, err
		}
		converted, err := toolFromSDK(tool)
		if err != nil {
			return nil, err
		}
		tools = append(tools, converted)
	}
	return tools, nil
}

func callMeta(opts CallOptions) mcpsdk.Meta {
	if len(opts.Meta) == 0 && opts.ProgressToken == nil {
		return nil
	}
	meta := make(mcpsdk.Meta, len(opts.Meta)+1)
	for key, value := range opts.Meta {
		meta[key] = value
	}
	if opts.ProgressToken != nil {
		meta["progressToken"] = opts.ProgressToken
	}
	return meta
}

func callResultFromSDK(result *mcpsdk.CallToolResult) (*CallResult, error) {
	if result == nil {
		return nil, errors.New("mcp: the server returned no tool result")
	}
	converted := &CallResult{
		IsError: result.IsError,
		Content: make([]string, 0, len(result.Content)),
	}
	for _, block := range result.Content {
		text, err := contentText(block)
		if err != nil {
			return nil, err
		}
		converted.Content = append(converted.Content, text)
	}
	if result.StructuredContent != nil {
		raw, err := json.Marshal(result.StructuredContent)
		if err != nil {
			return nil, err
		}
		var structured map[string]any
		if err := json.Unmarshal(raw, &structured); err == nil {
			converted.Structured = structured
		}
	}
	raw, err := json.Marshal(result)
	if err != nil {
		return nil, err
	}
	converted.Raw = raw
	return converted, nil
}

func contentText(block mcpsdk.Content) (string, error) {
	if text, ok := block.(*mcpsdk.TextContent); ok {
		return text.Text, nil
	}
	raw, err := json.Marshal(block)
	if err != nil {
		return "", err
	}
	return string(raw), nil
}

func toolFromSDK(tool *mcpsdk.Tool) (Tool, error) {
	converted := Tool{Name: tool.Name, Description: tool.Description}
	if tool.Annotations != nil {
		raw, err := json.Marshal(tool.Annotations)
		if err != nil {
			return Tool{}, err
		}
		var annotations map[string]any
		if err := json.Unmarshal(raw, &annotations); err != nil {
			return Tool{}, err
		}
		converted.Annotations = annotations
	}
	if tool.InputSchema != nil {
		raw, err := json.Marshal(tool.InputSchema)
		if err != nil {
			return Tool{}, err
		}
		converted.InputSchema = raw
	}
	if tool.OutputSchema != nil {
		raw, err := json.Marshal(tool.OutputSchema)
		if err != nil {
			return Tool{}, err
		}
		converted.OutputSchema = raw
	}
	return converted, nil
}
