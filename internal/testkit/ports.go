package testkit

import (
	"context"
	"log/slog"
	"sync"
)

const (
	loopbackEphemeralAddress = "127.0.0.1:0"
	listenerLogMessage       = "an HTTP listener is listening"
)

type listenerLogCapture struct {
	mu        sync.Mutex
	addresses map[string]string
	changed   chan struct{}
}

func newListenerLogCapture() *listenerLogCapture {
	return &listenerLogCapture{
		addresses: map[string]string{},
		changed:   make(chan struct{}),
	}
}

func (c *listenerLogCapture) Enabled(context.Context, slog.Level) bool { return true }

func (c *listenerLogCapture) Handle(_ context.Context, record slog.Record) error {
	if record.Message != listenerLogMessage {
		return nil
	}
	var listener, address string
	record.Attrs(func(attr slog.Attr) bool {
		switch attr.Key {
		case "listener":
			listener = attr.Value.String()
		case "address":
			address = attr.Value.String()
		}
		return true
	})
	if listener == "" || address == "" {
		return nil
	}
	c.mu.Lock()
	c.addresses[listener] = address
	close(c.changed)
	c.changed = make(chan struct{})
	c.mu.Unlock()
	return nil
}

func (c *listenerLogCapture) WithAttrs([]slog.Attr) slog.Handler { return c }

func (c *listenerLogCapture) WithGroup(string) slog.Handler { return c }

func (c *listenerLogCapture) Address(listener string) (string, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	address, ok := c.addresses[listener]
	return address, ok
}

func (c *listenerLogCapture) waitAddress(ctx context.Context, listener string) (string, error) {
	for {
		c.mu.Lock()
		address, ok := c.addresses[listener]
		changed := c.changed
		c.mu.Unlock()
		if ok {
			return address, nil
		}
		select {
		case <-ctx.Done():
			return "", ctx.Err()
		case <-changed:
		}
	}
}
