package host

import (
	"bytes"
	"context"
	"os"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"
)

// TestSignalContextFirstSignalCancelsWithoutExit checks that one stop signal cancels the context without invoking the exit function.
func TestSignalContextFirstSignalCancelsWithoutExit(t *testing.T) {
	signals := make(chan os.Signal, 2)
	defer close(signals)
	var calls atomic.Int32
	ctx := signalContext(context.Background(), signals, func(int) { calls.Add(1) })
	select {
	case <-ctx.Done():
		t.Fatal("context was cancelled before any signal")
	default:
	}
	signals <- syscall.SIGTERM
	select {
	case <-ctx.Done():
	case <-time.After(2 * time.Second):
		t.Fatal("context was not cancelled by the first signal")
	}
	if got := calls.Load(); got != 0 {
		t.Fatalf("exit function called %d times after one signal, want 0", got)
	}
}

// TestSignalContextSecondSignalExitsOnce checks that a second stop signal writes the interrupted line and calls the exit function once with status 130.
func TestSignalContextSecondSignalExitsOnce(t *testing.T) {
	t.Run("exit function", func(t *testing.T) {
		signals := make(chan os.Signal, 2)
		defer close(signals)
		exits := make(chan int, 2)
		ctx := signalContext(context.Background(), signals, func(code int) { exits <- code })
		signals <- syscall.SIGINT
		select {
		case <-ctx.Done():
		case <-time.After(2 * time.Second):
			t.Fatal("context was not cancelled by the first signal")
		}
		signals <- syscall.SIGINT
		select {
		case code := <-exits:
			if code != 130 {
				t.Fatalf("exit code = %d, want 130", code)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("exit function was not called by the second signal")
		}
		select {
		case code := <-exits:
			t.Fatalf("exit function was called a second time with %d", code)
		case <-time.After(50 * time.Millisecond):
		}
	})

	t.Run("interrupted message", func(t *testing.T) {
		signals := make(chan os.Signal, 2)
		defer close(signals)
		var output bytes.Buffer
		exits := make(chan int, 2)
		ctx := signalContextWithOutput(context.Background(), signals, func(code int) { exits <- code }, &output)
		signals <- syscall.SIGTERM
		select {
		case <-ctx.Done():
		case <-time.After(2 * time.Second):
			t.Fatal("context was not cancelled by the first signal")
		}
		signals <- syscall.SIGTERM
		select {
		case code := <-exits:
			if code != 130 {
				t.Fatalf("exit code = %d, want 130", code)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("exit function was not called by the second signal")
		}
		if got := output.String(); !strings.HasPrefix(got, "interrupted: ") {
			t.Fatalf("stderr message = %q, want an interrupted prefix", got)
		}
	})
}

// TestSignalContextParentCancelledDoesNotTriggerExit checks that an already cancelled parent context never invokes the exit function when signals arrive.
func TestSignalContextParentCancelledDoesNotTriggerExit(t *testing.T) {
	parent, cancel := context.WithCancel(context.Background())
	cancel()
	signals := make(chan os.Signal, 2)
	defer close(signals)
	exits := make(chan int, 2)
	ctx := signalContext(parent, signals, func(code int) { exits <- code })
	select {
	case <-ctx.Done():
	case <-time.After(2 * time.Second):
		t.Fatal("returned context was not cancelled with its parent")
	}
	signals <- syscall.SIGTERM
	signals <- syscall.SIGTERM
	select {
	case code := <-exits:
		t.Fatalf("exit function called with %d after the parent context was cancelled", code)
	case <-time.After(100 * time.Millisecond):
	}
}
