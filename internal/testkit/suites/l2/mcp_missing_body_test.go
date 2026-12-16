package l2

import (
	"context"
	"encoding/json"
	"net/http"
	"strconv"
	"strings"
	"testing"

	"github.com/wangzw/merge-train/internal/testkit"
	"github.com/wangzw/merge-train/internal/testkit/mcp"
)

const l2InvalidRequestProblemType = "urn:merge-train:invalid-request"

func l2RequireProblem(t *testing.T, result *mcp.CallResult, label string) map[string]any {
	t.Helper()
	if result == nil {
		t.Fatalf("%s returned no result", label)
	}
	if !result.IsError {
		t.Fatalf("%s is not an error result: %q", label, result.Content)
	}
	if len(result.Content) != 1 {
		t.Fatalf("%s content = %q, want one problem document", label, result.Content)
	}
	return entryEquivalenceDecode(t, []byte(result.Content[0]), label)
}

func l2ProblemStatus(t *testing.T, document map[string]any, label string) int {
	t.Helper()
	raw, ok := document["status"].(json.Number)
	if !ok {
		t.Fatalf("%s status = %#v, want a JSON number", label, document["status"])
	}
	status, err := strconv.Atoi(raw.String())
	if err != nil {
		t.Fatalf("%s status = %q: %v", label, raw, err)
	}
	return status
}

func l2DirectProblem(t *testing.T, h *testkit.Harness, path, body, contentType string) (int, map[string]any) {
	t.Helper()
	status, headers, responseBody := entryEquivalenceRequest(t, h, http.MethodPost, path, body, contentType)
	if contentType := headers.Get("Content-Type"); !strings.HasPrefix(contentType, "application/problem+json") {
		t.Errorf("POST %s Content-Type = %q, want application/problem+json", path, contentType)
	}
	document := entryEquivalenceDecode(t, responseBody, "POST "+path+" problem")
	if problemStatus := l2ProblemStatus(t, document, "POST "+path+" problem"); problemStatus != status {
		t.Errorf("POST %s problem status = %d, want HTTP status %d", path, problemStatus, status)
	}
	return status, document
}

// TestMCPMissingBodyReturnsOperationProblem checks MCP calls without body bytes reach the operation's declared 400 problem, matching direct HTTP by status and type while direct HTTP media-type binding keeps its 415 response.
func TestMCPMissingBodyReturnsOperationProblem(t *testing.T) {
	h := entryEquivalenceHarness(t)
	session := entryEquivalenceConnect(t, h)
	ctx, cancel := context.WithTimeout(context.Background(), entryEquivalenceTimeout)
	defer cancel()

	httpEmptyStatus, httpEmptyProblem := l2DirectProblem(t, h, "/api/v1/trains/submit", "", "application/json")
	if httpEmptyStatus != http.StatusBadRequest {
		t.Fatalf("direct HTTP empty body with JSON Content-Type status = %d, want 400, body=%v", httpEmptyStatus, httpEmptyProblem)
	}
	if httpEmptyProblem["type"] != l2InvalidRequestProblemType {
		t.Fatalf("direct HTTP empty body problem type = %v, want %q", httpEmptyProblem["type"], l2InvalidRequestProblemType)
	}
	if detail, present := httpEmptyProblem["detail"]; present {
		t.Errorf("direct HTTP empty body problem has detail %v, want no detail", detail)
	}

	t.Run("direct HTTP binding", func(t *testing.T) {
		missingStatus, missingProblem := l2DirectProblem(t, h, "/api/v1/trains/submit", `{}`, "application/json")
		if missingStatus != http.StatusBadRequest {
			t.Fatalf("direct HTTP missing fields status = %d, want 400, body=%v", missingStatus, missingProblem)
		}
		if missingProblem["type"] != l2InvalidRequestProblemType {
			t.Errorf("direct HTTP missing fields problem type = %v, want %q", missingProblem["type"], l2InvalidRequestProblemType)
		}
		if detail, _ := missingProblem["detail"].(string); strings.TrimSpace(detail) == "" {
			t.Errorf("direct HTTP missing fields problem has no detail: %v", missingProblem)
		}

		for _, testCase := range []struct {
			name        string
			contentType string
		}{
			{name: "missing Content-Type", contentType: ""},
			{name: "wrong Content-Type", contentType: "text/plain"},
		} {
			t.Run(testCase.name, func(t *testing.T) {
				status, document := l2DirectProblem(t, h, "/api/v1/trains/submit", `{}`, testCase.contentType)
				if status != http.StatusUnsupportedMediaType {
					t.Fatalf("direct HTTP status = %d, want 415, body=%v", status, document)
				}
				if document["type"] != "about:blank" {
					t.Errorf("direct HTTP 415 problem type = %v, want about:blank", document["type"])
				}
			})
		}
	})

	t.Run("MCP missing body", func(t *testing.T) {
		cases := []struct {
			name      string
			tool      string
			arguments map[string]any
		}{
			{name: "submit empty arguments", tool: "train.submit", arguments: map[string]any{}},
			{name: "submit omitted arguments", tool: "train.submit", arguments: nil},
			{name: "submit null body", tool: "train.submit", arguments: map[string]any{"body": nil}},
			{name: "pause missing body field", tool: "train.pause", arguments: map[string]any{"target": "main"}},
		}
		for _, testCase := range cases {
			t.Run(testCase.name, func(t *testing.T) {
				result, err := session.Call(ctx, testCase.tool, testCase.arguments)
				if err != nil {
					t.Fatalf("MCP %s: %v", testCase.tool, err)
				}
				document := l2RequireProblem(t, result, "MCP "+testCase.name)
				status := l2ProblemStatus(t, document, "MCP "+testCase.name)
				if status == http.StatusUnsupportedMediaType {
					t.Errorf("MCP %s problem status = 415, want %d", testCase.name, httpEmptyStatus)
				}
				if status != httpEmptyStatus {
					t.Errorf("MCP %s problem status = %d, want direct HTTP status %d", testCase.name, status, httpEmptyStatus)
				}
				if document["type"] != httpEmptyProblem["type"] {
					t.Errorf("MCP %s problem type = %v, want direct HTTP type %v", testCase.name, document["type"], httpEmptyProblem["type"])
				}
				if detail, present := document["detail"]; present {
					t.Errorf("MCP %s problem has detail %v, want no detail for missing body bytes", testCase.name, detail)
				}
			})
		}
	})

	t.Run("zero-input operations", func(t *testing.T) {
		httpStatus, _, httpBody := entryEquivalenceRequest(t, h, http.MethodPost, "/api/v1/trains/main/sync", "", "")
		if httpStatus != http.StatusOK {
			t.Fatalf("direct HTTP zero-input train.sync status = %d, want 200, body=%s", httpStatus, httpBody)
		}
		httpSync := entryEquivalenceDecode(t, httpBody, "direct HTTP train.sync")
		if _, ok := httpSync["cursor"]; !ok {
			t.Errorf("direct HTTP train.sync lacks cursor: %s", httpBody)
		}

		cases := []struct {
			name      string
			tool      string
			arguments map[string]any
			check     func(map[string]any) bool
		}{
			{name: "train.config", tool: "train.config", arguments: map[string]any{}, check: func(document map[string]any) bool {
				_, ok := document["default_target"]
				return ok
			}},
			{name: "train.status", tool: "train.status", arguments: map[string]any{"target": "main"}, check: func(document map[string]any) bool {
				return document["target"] == "main"
			}},
			{name: "train.sync", tool: "train.sync", arguments: map[string]any{"target": "main"}, check: func(document map[string]any) bool {
				_, hasCursor := document["cursor"]
				_, hasObservedAt := document["observed_at"]
				return hasCursor && hasObservedAt
			}},
		}
		for _, testCase := range cases {
			t.Run(testCase.name, func(t *testing.T) {
				result, err := session.Call(ctx, testCase.tool, testCase.arguments)
				if err != nil {
					t.Fatalf("MCP %s: %v", testCase.tool, err)
				}
				if result == nil || result.IsError {
					t.Fatalf("MCP %s returned an error result: %+v", testCase.tool, result)
				}
				if len(result.Content) != 1 {
					t.Fatalf("MCP %s content = %q, want one JSON block", testCase.tool, result.Content)
				}
				document := entryEquivalenceDecode(t, []byte(result.Content[0]), "MCP "+testCase.tool)
				if !testCase.check(document) {
					t.Errorf("MCP %s response = %v, want declared zero-input result", testCase.tool, document)
				}
			})
		}
	})
}
