package l2

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"testing"

	"github.com/wangzw/merge-train/internal/testkit"
	"github.com/wangzw/merge-train/internal/testkit/mcp"
)

func l2MCPErrorResult(t *testing.T, session *mcp.Session, ctx context.Context, tool string, args map[string]any) *mcp.CallResult {
	t.Helper()
	result, err := session.Call(ctx, tool, args)
	if err != nil {
		t.Fatalf("MCP %s: %v", tool, err)
	}
	if result == nil {
		t.Fatalf("MCP %s returned no result", tool)
	}
	if !result.IsError {
		t.Fatalf("MCP %s is not an error result: %q", tool, result.Content)
	}
	if len(result.Content) != 1 {
		t.Fatalf("MCP %s content = %q, want one text block", tool, result.Content)
	}
	return result
}

func l2RequirePlainText(t *testing.T, result *mcp.CallResult, label, want string) {
	t.Helper()
	text := result.Content[0]
	if text != want {
		t.Errorf("%s text = %q, want %q", label, text, want)
	}
	if strings.Contains(text, "urn:merge-train:") {
		t.Errorf("%s text carries a merge-train problem URN: %q", label, text)
	}
	var document map[string]any
	if err := json.Unmarshal([]byte(text), &document); err == nil {
		t.Errorf("%s text is a JSON document, want plain text: %q", label, text)
	}
}

// TestMCPPreReplayRefusalsStayPlainText checks argument and push pre-replay refusals return plain error text without dispatching an HTTP request or wrapping a merge-train problem.
func TestMCPPreReplayRefusalsStayPlainText(t *testing.T) {
	h := entryEquivalenceHarness(t)
	session := entryEquivalenceConnect(t, h)
	ctx, cancel := context.WithTimeout(context.Background(), entryEquivalenceTimeout)
	defer cancel()

	beforeBadStatus := entryEquivalenceMetricCount(t, h, "train.status", "400")
	beforeOKStatus := entryEquivalenceMetricCount(t, h, "train.status", "200")

	const leakedTarget = "ghp_integration_secret/target"
	cases := []struct {
		name   string
		tool   string
		args   map[string]any
		want   string
		noLeak string
	}{
		{
			name: "missing required path argument",
			tool: "train.status",
			args: map[string]any{},
			want: `the required path argument "target" is missing`,
		},
		{
			name: "omitted arguments",
			tool: "train.status",
			args: nil,
			want: `the required path argument "target" is missing`,
		},
		{
			name:   "slash in path segment",
			tool:   "train.status",
			args:   map[string]any{"target": leakedTarget},
			want:   `the path argument "target" is empty, is a directory step, or contains a slash`,
			noLeak: leakedTarget,
		},
		{
			name: "undeclared argument",
			tool: "train.status",
			args: map[string]any{"target": "main", "extra": "x"},
			want: `the argument "extra" is not declared by the tool`,
		},
		{
			name: "undeclared tenant argument",
			tool: "train.status",
			args: map[string]any{"target": "main", "tenant": "acme"},
			want: `the argument "tenant" is not declared by the tool`,
		},
		{
			name: "body on bodyless tool",
			tool: "train.status",
			args: map[string]any{"target": "main", "body": map[string]any{}},
			want: `the argument "body" is not declared by the tool`,
		},
		{
			name: "push call without progress token",
			tool: "train.watch",
			args: map[string]any{"target": "main"},
			want: "this is a push tool call, and it requires a progress token in params._meta, as a string or a number",
		},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			result := l2MCPErrorResult(t, session, ctx, testCase.tool, testCase.args)
			l2RequirePlainText(t, result, "MCP "+testCase.tool, testCase.want)
			if testCase.noLeak != "" {
				if strings.Contains(result.Content[0], testCase.noLeak) {
					t.Errorf("MCP %s refusal echoes the target value: %q", testCase.tool, result.Content[0])
				}
				if strings.Contains(string(result.Raw), testCase.noLeak) {
					t.Errorf("MCP %s raw result echoes the target value: %s", testCase.tool, result.Raw)
				}
			}
			if strings.Contains(result.Content[0], "testkit-github-token") || strings.Contains(string(result.Raw), "testkit-github-token") {
				t.Errorf("MCP %s refusal leaks the GitHub token: %q", testCase.tool, result.Content[0])
			}
		})
	}

	if after := entryEquivalenceMetricCount(t, h, "train.status", "400"); after != beforeBadStatus {
		t.Errorf("train.status 400 metric changed from %v to %v during pre-replay refusals", beforeBadStatus, after)
	}
	if after := entryEquivalenceMetricCount(t, h, "train.status", "200"); after != beforeOKStatus {
		t.Errorf("train.status 200 metric changed from %v to %v during pre-replay refusals", beforeOKStatus, after)
	}

	configResult, err := session.Call(ctx, "train.config", map[string]any{})
	if err != nil {
		t.Fatalf("MCP train.config after refusals: %v", err)
	}
	if configResult.IsError || len(configResult.Content) != 1 {
		t.Fatalf("MCP train.config after refusals = isError:%v content:%q", configResult.IsError, configResult.Content)
	}
	if document := entryEquivalenceDecode(t, []byte(configResult.Content[0]), "MCP train.config"); document["default_target"] != "main" {
		t.Errorf("MCP train.config after refusals = %v, want default_target main", document)
	}
}

func l2MCPPushProblem(t *testing.T, ctx context.Context, session *mcp.Session, args map[string]any, token string) map[string]any {
	t.Helper()
	stream, err := session.CallPush(ctx, "train.watch", args, mcp.CallOptions{ProgressToken: token})
	if err != nil {
		t.Fatalf("starting train.watch push call: %v", err)
	}
	defer func() { _ = stream.Close() }()
	progress, err := stream.Recv(ctx)
	if err == nil {
		t.Fatalf("train.watch returned progress %+v, want a problem error", progress)
	}
	if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) {
		t.Fatalf("train.watch did not return a problem before the deadline: %v", err)
	}
	return entryEquivalenceDecode(t, []byte(err.Error()), "train.watch error")
}

// TestMCPReplayProblemPassThroughAndScalarLiterals checks replayed non-2xx responses pass problem documents through and path/query JSON scalars reach HTTP binding as literals.
func TestMCPReplayProblemPassThroughAndScalarLiterals(t *testing.T) {
	h := entryEquivalenceHarness(t, testkit.WithConfigOverride("train.allowed-targets", []string{"main", "integ/*"}))
	session := entryEquivalenceConnect(t, h)
	ctx, cancel := context.WithTimeout(context.Background(), entryEquivalenceTimeout)
	defer cancel()

	t.Run("watch disallowed target problem before stream", func(t *testing.T) {
		document := l2MCPPushProblem(t, ctx, session, map[string]any{"target": "not-allowed"}, "replay-disallowed")
		if document["type"] != l2InvalidRequestProblemType {
			t.Errorf("train.watch disallowed target type = %v, want %q", document["type"], l2InvalidRequestProblemType)
		}
		if status := l2ProblemStatus(t, document, "train.watch disallowed target"); status != http.StatusBadRequest {
			t.Errorf("train.watch disallowed target status = %d, want 400", status)
		}
		if document["target"] != "not-allowed" {
			t.Errorf("train.watch disallowed target field = %v, want not-allowed", document["target"])
		}
		allowed, ok := document["allowed_targets"].([]any)
		if !ok || len(allowed) != 2 || allowed[0] != "main" || allowed[1] != "integ/*" {
			t.Errorf("train.watch disallowed allowed_targets = %v, want [main integ/*]", document["allowed_targets"])
		}
	})

	t.Run("watch missing target problem before stream", func(t *testing.T) {
		document := l2MCPPushProblem(t, ctx, session, map[string]any{"target": "integ~missing"}, "replay-missing")
		if document["type"] != "urn:merge-train:not-found" {
			t.Errorf("train.watch missing target type = %v, want urn:merge-train:not-found", document["type"])
		}
		if status := l2ProblemStatus(t, document, "train.watch missing target"); status != http.StatusNotFound {
			t.Errorf("train.watch missing target status = %d, want 404", status)
		}
	})

	t.Run("numeric path scalar reaches HTTP binding", func(t *testing.T) {
		result := l2MCPErrorResult(t, session, ctx, "train.status", map[string]any{"target": 123})
		document := l2RequireProblem(t, result, "MCP numeric target")
		if document["type"] != l2InvalidRequestProblemType {
			t.Errorf("numeric target problem type = %v, want %q", document["type"], l2InvalidRequestProblemType)
		}
		if status := l2ProblemStatus(t, document, "MCP numeric target"); status != http.StatusBadRequest {
			t.Errorf("numeric target problem status = %d, want 400", status)
		}
		if document["target"] != "123" {
			t.Errorf("numeric target problem target = %v, want \"123\"", document["target"])
		}
	})

	t.Run("boolean path scalar reaches HTTP binding", func(t *testing.T) {
		result := l2MCPErrorResult(t, session, ctx, "train.status", map[string]any{"target": true})
		document := l2RequireProblem(t, result, "MCP boolean target")
		if document["type"] != l2InvalidRequestProblemType {
			t.Errorf("boolean target problem type = %v, want %q", document["type"], l2InvalidRequestProblemType)
		}
		if status := l2ProblemStatus(t, document, "MCP boolean target"); status != http.StatusBadRequest {
			t.Errorf("boolean target problem status = %d, want 400", status)
		}
		if document["target"] != "true" {
			t.Errorf("boolean target problem target = %v, want \"true\"", document["target"])
		}
	})

	t.Run("allowed numeric target reaches normal handling", func(t *testing.T) {
		allowedHarness := entryEquivalenceHarness(t, testkit.WithConfigOverride("train.allowed-targets", []string{"main", "123"}))
		allowedSession := entryEquivalenceConnect(t, allowedHarness)
		allowedCtx, allowedCancel := context.WithTimeout(context.Background(), entryEquivalenceTimeout)
		defer allowedCancel()
		worktree := allowedHarness.Repo().Worktree("numeric-target")
		worktree.Commit("123", map[string]string{"numeric-target.txt": "numeric\n"})
		worktree.Push("123")

		result, err := allowedSession.Call(allowedCtx, "train.status", map[string]any{"target": 123})
		if err != nil {
			t.Fatalf("MCP train.status allowed numeric target: %v", err)
		}
		if result.IsError || len(result.Content) != 1 {
			t.Fatalf("MCP train.status allowed numeric target = isError:%v content:%q", result.IsError, result.Content)
		}
		document := entryEquivalenceDecode(t, []byte(result.Content[0]), "MCP train.status allowed numeric target")
		if document["target"] != "123" {
			t.Errorf("train.status allowed numeric target = %v, want \"123\"", document["target"])
		}
	})

	t.Run("numeric query scalars paginate seeded events", func(t *testing.T) {
		entryEquivalenceWriteHTTP(t, h, http.MethodPost, "/api/v1/trains/main/pause", map[string]any{
			"requested_by": "ops", "reason": "numeric-limit",
		})
		entryEquivalenceWriteHTTP(t, h, http.MethodPost, "/api/v1/trains/main/resume", map[string]any{
			"requested_by": "ops",
		})
		entryEquivalenceWriteHTTP(t, h, http.MethodPost, "/api/v1/trains/main/pause", map[string]any{
			"requested_by": "ops", "reason": "numeric-since",
		})

		code, _, fullBody := entryEquivalenceRequest(t, h, http.MethodGet, "/api/v1/trains/main/events?since=0&limit=1000", "", "")
		if code != http.StatusOK {
			t.Fatalf("GET train.events status = %d, body=%s", code, fullBody)
		}
		allEvents := entryEquivalenceEvents(t, fullBody, "seeded train.events")
		if len(allEvents) < 3 {
			t.Fatalf("seeded train.events = %d events, want at least 3", len(allEvents))
		}

		result, err := session.Call(ctx, "train.events", map[string]any{"target": "main", "since": 0, "limit": 2})
		if err != nil {
			t.Fatalf("MCP train.events numeric limit: %v", err)
		}
		if result.IsError || len(result.Content) != 1 {
			t.Fatalf("MCP train.events numeric limit = isError:%v content:%q", result.IsError, result.Content)
		}
		events := entryEquivalenceEvents(t, []byte(result.Content[0]), "MCP train.events numeric limit")
		if len(events) != 2 {
			t.Fatalf("MCP train.events limit=2 returned %d events, want 2", len(events))
		}
		for i := range events {
			if events[i]["id"] != allEvents[i]["id"] {
				t.Errorf("MCP train.events limit=2 event %d id = %v, want %v", i, events[i]["id"], allEvents[i]["id"])
			}
		}
		document := entryEquivalenceDecode(t, []byte(result.Content[0]), "MCP train.events numeric limit")
		if document["has_more"] != true {
			t.Errorf("MCP train.events limit=2 has_more = %v, want true", document["has_more"])
		}
		if document["next_cursor"] != allEvents[1]["id"] {
			t.Errorf("MCP train.events limit=2 next_cursor = %v, want %v", document["next_cursor"], allEvents[1]["id"])
		}

		firstID, ok := allEvents[0]["id"].(json.Number)
		if !ok {
			t.Fatalf("seeded event id = %#v, want JSON number", allEvents[0]["id"])
		}
		since, err := firstID.Int64()
		if err != nil {
			t.Fatalf("parsing seeded event id %q: %v", firstID, err)
		}
		result, err = session.Call(ctx, "train.events", map[string]any{"target": "main", "since": since, "limit": 1})
		if err != nil {
			t.Fatalf("MCP train.events numeric since: %v", err)
		}
		if result.IsError || len(result.Content) != 1 {
			t.Fatalf("MCP train.events numeric since = isError:%v content:%q", result.IsError, result.Content)
		}
		events = entryEquivalenceEvents(t, []byte(result.Content[0]), "MCP train.events numeric since")
		if len(events) != 1 || events[0]["id"] != allEvents[1]["id"] {
			t.Fatalf("MCP train.events since=%d limit=1 = %v, want event %v", since, events, allEvents[1]["id"])
		}
		document = entryEquivalenceDecode(t, []byte(result.Content[0]), "MCP train.events numeric since")
		if document["next_cursor"] != allEvents[1]["id"] {
			t.Errorf("MCP train.events since=%d limit=1 next_cursor = %v, want %v", since, document["next_cursor"], allEvents[1]["id"])
		}
		if document["has_more"] != true {
			t.Errorf("MCP train.events since=%d limit=1 has_more = %v, want true", since, document["has_more"])
		}
	})

	t.Run("boolean query scalar reaches HTTP binding", func(t *testing.T) {
		result := l2MCPErrorResult(t, session, ctx, "train.events", map[string]any{"target": "main", "limit": true})
		document := l2RequireProblem(t, result, "MCP boolean limit")
		if document["type"] != l2InvalidRequestProblemType {
			t.Errorf("boolean limit problem type = %v, want %q", document["type"], l2InvalidRequestProblemType)
		}
		if status := l2ProblemStatus(t, document, "MCP boolean limit"); status != http.StatusBadRequest {
			t.Errorf("boolean limit problem status = %d, want 400", status)
		}
		if detail, _ := document["detail"].(string); !strings.Contains(detail, "limit") {
			t.Errorf("boolean limit detail = %q, want it to name limit", detail)
		}
	})
}

// TestMCPResultCapStaysPlainText checks exceeding mcp.max-result-bytes returns speed mcp plain error text, not a merge-train problem document.
func TestMCPResultCapStaysPlainText(t *testing.T) {
	const limit = 64
	h := entryEquivalenceHarness(t, testkit.WithConfigOverride("mcp.max-result-bytes", limit))
	code, _, body := entryEquivalenceRequest(t, h, http.MethodGet, "/api/v1/trains/config", "", "")
	if code != http.StatusOK {
		t.Fatalf("direct HTTP train.config status = %d, body=%s", code, body)
	}
	if len(body) <= limit {
		t.Fatalf("direct HTTP train.config body is %d bytes, want more than the %d-byte test cap", len(body), limit)
	}

	session := entryEquivalenceConnect(t, h)
	ctx, cancel := context.WithTimeout(context.Background(), entryEquivalenceTimeout)
	defer cancel()
	result := l2MCPErrorResult(t, session, ctx, "train.config", map[string]any{})
	l2RequirePlainText(t, result, "MCP train.config over cap", fmt.Sprintf("the response body exceeds the result limit of %d bytes", limit))
}

// TestMCPUnknownToolIsProtocolError checks an unknown tool is an SDK protocol error rather than a tool result or problem document, and the session stays usable.
func TestMCPUnknownToolIsProtocolError(t *testing.T) {
	h := entryEquivalenceHarness(t)
	session := entryEquivalenceConnect(t, h)
	ctx, cancel := context.WithTimeout(context.Background(), entryEquivalenceTimeout)
	defer cancel()

	result, err := session.Call(ctx, "train.nope", map[string]any{})
	if err == nil {
		t.Fatalf("MCP train.nope returned a tool result, want an SDK protocol error: %+v", result)
	}
	if result != nil {
		t.Errorf("MCP train.nope returned result with error: %+v, error %v", result, err)
	}
	if !strings.Contains(err.Error(), `unknown tool "train.nope"`) {
		t.Errorf("MCP train.nope error = %v, want the SDK unknown tool protocol error", err)
	}
	if strings.Contains(err.Error(), "urn:merge-train:") {
		t.Errorf("MCP train.nope error carries a merge-train problem URN: %v", err)
	}
	if errors.Is(err, io.EOF) {
		t.Errorf("MCP train.nope error is EOF, want the SDK protocol error")
	}

	configResult, err := session.Call(ctx, "train.config", map[string]any{})
	if err != nil {
		t.Fatalf("MCP train.config after unknown tool: %v", err)
	}
	if configResult.IsError || len(configResult.Content) != 1 {
		t.Fatalf("MCP train.config after unknown tool = isError:%v content:%q", configResult.IsError, configResult.Content)
	}
}
