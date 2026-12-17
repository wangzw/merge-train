package mcp_test

import (
	"errors"
	"io"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/wangzw/merge-train/internal/testkit"
	"github.com/wangzw/merge-train/internal/testkit/mcp"
)

func fixtureWaitSignal(t *testing.T, signal <-chan struct{}, what string) {
	t.Helper()
	select {
	case <-signal:
	case <-time.After(testkit.HangTimeout):
		t.Fatalf("timed out waiting for %s", what)
	}
}

// TestCallPushCollectsProgressInOrder checks ordered progress, token echo, SSE metadata and the final EOF.
func TestCallPushCollectsProgressInOrder(t *testing.T) {
	fixture := newFixtureMCPServer(t)
	ctx := fixtureContext(t)
	session := fixtureConnect(t, fixture, mcp.ConnectOptions{})

	stream, err := session.CallPush(ctx, "events.stream", map[string]any{"count": 3}, mcp.CallOptions{
		ProgressToken: "push-token",
	})
	if err != nil {
		t.Fatalf("CallPush: %v", err)
	}
	var received []mcp.Progress
	for {
		progress, err := stream.Recv(ctx)
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			t.Fatalf("Recv: %v", err)
		}
		received = append(received, progress)
	}
	if err := stream.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if len(received) != 3 {
		t.Fatalf("received %d progress notifications, want 3: %+v", len(received), received)
	}
	wantMessages := []string{
		`{"id":1001,"type":"segment_accepted"}`,
		`{"id":1002,"type":"segment_accepted"}`,
		`{"id":1003,"type":"segment_accepted"}`,
	}
	wantEvents := []string{"update", "message", "message"}
	wantIDs := []string{"evt-1", "", "7"}
	for i, progress := range received {
		if progress.Token != "push-token" {
			t.Errorf("progress %d token = %v, want push-token", i, progress.Token)
		}
		if progress.Progress != int64(i+1) {
			t.Errorf("progress %d value = %d, want %d", i, progress.Progress, i+1)
		}
		if progress.Message != wantMessages[i] {
			t.Errorf("progress %d message = %q, want %q", i, progress.Message, wantMessages[i])
		}
		if progress.SSEEvent != wantEvents[i] {
			t.Errorf("progress %d SSE event = %q, want %q", i, progress.SSEEvent, wantEvents[i])
		}
		if progress.SSEID != wantIDs[i] {
			t.Errorf("progress %d SSE id = %q, want %q", i, progress.SSEID, wantIDs[i])
		}
	}
}

// TestCallPushEchoesNumericToken checks that a numeric progress token comes back as a JSON number.
func TestCallPushEchoesNumericToken(t *testing.T) {
	fixture := newFixtureMCPServer(t)
	ctx := fixtureContext(t)
	session := fixtureConnect(t, fixture, mcp.ConnectOptions{})

	stream, err := session.CallPush(ctx, "events.stream", map[string]any{"count": 1}, mcp.CallOptions{
		ProgressToken: 7,
	})
	if err != nil {
		t.Fatalf("CallPush: %v", err)
	}
	defer func() { _ = stream.Close() }()
	progress, err := stream.Recv(ctx)
	if err != nil {
		t.Fatalf("Recv: %v", err)
	}
	token, ok := progress.Token.(float64)
	if !ok || token != 7 {
		t.Errorf("token = %v (%T), want the number 7", progress.Token, progress.Token)
	}
	if _, err := stream.Recv(ctx); !errors.Is(err, io.EOF) {
		t.Fatalf("second Recv error = %v, want io.EOF", err)
	}
}

// TestCallPushEmptyStreamEndsInEOF checks that a push call without progress ends in io.EOF.
func TestCallPushEmptyStreamEndsInEOF(t *testing.T) {
	fixture := newFixtureMCPServer(t)
	ctx := fixtureContext(t)
	session := fixtureConnect(t, fixture, mcp.ConnectOptions{})

	stream, err := session.CallPush(ctx, "events.stream", map[string]any{"count": 0}, mcp.CallOptions{
		ProgressToken: "empty-token",
	})
	if err != nil {
		t.Fatalf("CallPush: %v", err)
	}
	progress, err := stream.Recv(ctx)
	if !errors.Is(err, io.EOF) {
		t.Fatalf("Recv = %+v, %v; want io.EOF", progress, err)
	}
	if err := stream.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
}

// TestCallPushCloseCancelsUnfinishedCall checks that Close cancels the server request.
func TestCallPushCloseCancelsUnfinishedCall(t *testing.T) {
	fixture := newFixtureMCPServer(t)
	ctx := fixtureContext(t)
	session := fixtureConnect(t, fixture, mcp.ConnectOptions{})

	stream, err := session.CallPush(ctx, "events.stream", map[string]any{"mode": "block"}, mcp.CallOptions{
		ProgressToken: "cancel-token",
	})
	if err != nil {
		t.Fatalf("CallPush: %v", err)
	}
	fixtureWaitSignal(t, fixture.blockStarted, "the blocked tool call")
	ready, err := stream.Recv(ctx)
	if err != nil {
		t.Fatalf("Recv ready: %v", err)
	}
	if ready.Message != `{"type":"ready"}` || ready.Token != "cancel-token" {
		t.Errorf("ready progress = %+v", ready)
	}
	if ready.SSEEvent != "ready" || ready.SSEID != "ready-1" {
		t.Errorf("ready SSE meta = event %q id %q", ready.SSEEvent, ready.SSEID)
	}

	if err := stream.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	fixtureWaitSignal(t, fixture.blockCanceled, "the server to observe cancellation")
	if err := stream.Close(); err != nil {
		t.Fatalf("second Close: %v", err)
	}
	if _, err := stream.Recv(ctx); err == nil || errors.Is(err, io.EOF) {
		t.Fatalf("Recv after Close error = %v, want a closed-stream error", err)
	}
}

// TestCallPushRefusesOldProtocolAndMissingToken checks that the SDK client sends both conditions to the server.
func TestCallPushRefusesOldProtocolAndMissingToken(t *testing.T) {
	t.Run("old protocol", func(t *testing.T) {
		fixture := newFixtureMCPServer(t)
		ctx := fixtureContext(t)
		session := fixtureConnect(t, fixture, mcp.ConnectOptions{ProtocolVersion: "2025-11-25"})

		result, err := session.CallRaw(ctx, "events.stream", nil, mcp.CallOptions{ProgressToken: "old-token"})
		if err != nil {
			t.Fatalf("CallRaw returned a protocol error: %v", err)
		}
		if !result.IsError {
			t.Fatal("an old-protocol push call is not an error result")
		}
		if len(result.Content) == 0 || !strings.Contains(result.Content[0], "protocol version 2026-07-28") {
			t.Fatalf("error content = %q, want the protocol refusal", result.Content)
		}
		if !strings.Contains(result.Content[0], `"2025-11-25"`) {
			t.Fatalf("error content = %q, want the negotiated version", result.Content[0])
		}

		stream, err := session.CallPush(ctx, "events.stream", nil, mcp.CallOptions{ProgressToken: "old-token-2"})
		if err != nil {
			t.Fatalf("CallPush: %v", err)
		}
		_, err = stream.Recv(ctx)
		if err == nil || errors.Is(err, io.EOF) {
			t.Fatalf("Recv error = %v, want the protocol refusal", err)
		}
		if !strings.Contains(err.Error(), "protocol version 2026-07-28") {
			t.Errorf("Recv error = %q, want the protocol refusal", err)
		}
		_ = stream.Close()
		for _, call := range fixture.callsSnapshot() {
			if call.Tool == "events.stream" && call.Protocol != "2025-11-25" {
				t.Errorf("server saw protocol %q, want 2025-11-25", call.Protocol)
			}
		}
	})

	t.Run("missing token", func(t *testing.T) {
		fixture := newFixtureMCPServer(t)
		ctx := fixtureContext(t)
		session := fixtureConnect(t, fixture, mcp.ConnectOptions{})

		result, err := session.CallRaw(ctx, "events.stream", nil, mcp.CallOptions{})
		if err != nil {
			t.Fatalf("CallRaw returned a protocol error: %v", err)
		}
		if !result.IsError {
			t.Fatal("a tokenless push call is not an error result")
		}
		if len(result.Content) == 0 || !strings.Contains(result.Content[0], "progress token") {
			t.Fatalf("error content = %q, want the progress token refusal", result.Content)
		}

		stream, err := session.CallPush(ctx, "events.stream", nil, mcp.CallOptions{})
		if err != nil {
			t.Fatalf("CallPush: %v", err)
		}
		_, err = stream.Recv(ctx)
		if err == nil || errors.Is(err, io.EOF) {
			t.Fatalf("Recv error = %v, want the progress token refusal", err)
		}
		if !strings.Contains(err.Error(), "progress token") {
			t.Errorf("Recv error = %q, want the progress token refusal", err)
		}
		_ = stream.Close()
		calls := fixture.callsSnapshot()
		found := false
		for _, call := range calls {
			if call.Tool == "events.stream" {
				found = true
				if call.Protocol != "2026-07-28" {
					t.Errorf("server saw protocol %q, want 2026-07-28", call.Protocol)
				}
				if call.Token != nil {
					t.Errorf("server saw token %v, want nil", call.Token)
				}
			}
		}
		if !found {
			t.Fatal("server recorded no events.stream call")
		}
	})
}

// TestCallPushDeliversAllProgressBeforeEOFWhenHandlerIsDelayed checks that a delayed handler does not lose progress before EOF.
func TestCallPushDeliversAllProgressBeforeEOFWhenHandlerIsDelayed(t *testing.T) {
	fixture := newFixtureMCPServer(t)
	ctx := fixtureContext(t)
	session := fixtureConnect(t, fixture, mcp.ConnectOptions{})

	const want = 3
	entered := make(chan struct{}, 1)
	release := make(chan struct{})
	var releaseOnce sync.Once
	unblock := func() { releaseOnce.Do(func() { close(release) }) }
	t.Cleanup(unblock)
	mcp.SetProgressHookForTest(session, func(progress mcp.Progress) {
		if progress.Progress != 1 {
			return
		}
		select {
		case entered <- struct{}{}:
		default:
		}
		<-release
	})

	stream, err := session.CallPush(ctx, "events.stream", map[string]any{"count": want}, mcp.CallOptions{
		ProgressToken: "delayed-token",
	})
	if err != nil {
		t.Fatalf("CallPush: %v", err)
	}
	var received []mcp.Progress
	for {
		progress, err := stream.Recv(ctx)
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			t.Fatalf("Recv: %v", err)
		}
		received = append(received, progress)
		if len(received) == 1 {
			fixtureWaitSignal(t, entered, "the delayed progress handler")
			unblock()
		}
	}
	if err := stream.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if len(received) != want {
		t.Fatalf("received %d progress notifications before EOF, want %d: %+v", len(received), want, received)
	}
	for i, progress := range received {
		if progress.Token != "delayed-token" || progress.Progress != int64(i+1) {
			t.Errorf("progress %d = %+v, want token delayed-token and progress %d", i, progress, i+1)
		}
	}
}

// TestCallPushProgressMetaDecoding checks SSE event and identifier extraction.
func TestCallPushProgressMetaDecoding(t *testing.T) {
	fixture := newFixtureMCPServer(t)
	ctx := fixtureContext(t)
	session := fixtureConnect(t, fixture, mcp.ConnectOptions{})

	stream, err := session.CallPush(ctx, "events.stream", map[string]any{"count": 1}, mcp.CallOptions{
		ProgressToken: "meta-token",
	})
	if err != nil {
		t.Fatalf("CallPush: %v", err)
	}
	defer func() { _ = stream.Close() }()
	progress, err := stream.Recv(ctx)
	if err != nil {
		t.Fatalf("Recv: %v", err)
	}
	want := mcp.Progress{
		Token:    "meta-token",
		Progress: 1,
		Message:  `{"id":1001,"type":"segment_accepted"}`,
		SSEEvent: "update",
		SSEID:    "evt-1",
	}
	if !reflect.DeepEqual(progress, want) {
		t.Errorf("progress = %+v, want %+v", progress, want)
	}
}
