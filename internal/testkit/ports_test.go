package testkit

import (
	"context"
	"fmt"
	"log/slog"
	"net"
	"sync"
	"testing"
	"time"
)

// TestPortsParallelLoopbackListeners checks parallel :0 listeners yield distinct log-derived addresses.
func TestPortsParallelLoopbackListeners(t *testing.T) {
	capture := newListenerLogCapture()
	logger := slog.New(capture)
	var wg sync.WaitGroup
	addresses := make([]string, 2)
	errs := make([]error, 2)
	for i := 0; i < 2; i++ {
		wg.Add(1)
		go func(index int) {
			defer wg.Done()
			listener, err := net.Listen("tcp", loopbackEphemeralAddress)
			if err != nil {
				errs[index] = err
				return
			}
			defer func() { _ = listener.Close() }()
			name := fmt.Sprintf("listener-%d", index)
			logger.Info(listenerLogMessage, "listener", name, "address", listener.Addr().String(), "configured", loopbackEphemeralAddress)
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()
			address, err := capture.waitAddress(ctx, name)
			if err != nil {
				errs[index] = err
				return
			}
			addresses[index] = address
		}(i)
	}
	wg.Wait()
	for i, err := range errs {
		if err != nil {
			t.Fatalf("listener %d: %v", i, err)
		}
	}
	if addresses[0] == addresses[1] {
		t.Fatalf("parallel listeners captured the same address %q", addresses[0])
	}
	for i, address := range addresses {
		host, port, err := net.SplitHostPort(address)
		if err != nil {
			t.Fatalf("address %q: %v", address, err)
		}
		if host != "127.0.0.1" || port == "" || port == "0" {
			t.Fatalf("listener %d address = %q, want bound loopback ephemeral port", i, address)
		}
		name := fmt.Sprintf("listener-%d", i)
		if got, ok := capture.Address(name); !ok || got != address {
			t.Fatalf("capture.Address(%q) = %q, %v, want %q", name, got, ok, address)
		}
	}
}
