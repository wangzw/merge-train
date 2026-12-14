package testkit

import "github.com/wangzw/merge-train/internal/testkit/mcp"

// MCP returns an MCP client bound to the train endpoint of this harness.
func (h *Harness) MCP() *mcp.Client {
	return mcp.New(h.BaseURL(), "/mcp/train")
}
