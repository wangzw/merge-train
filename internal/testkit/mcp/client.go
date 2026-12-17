// Package mcp provides a test client for merge-train MCP endpoints.
package mcp

import (
	"context"
	"errors"
	"net/http"
	"strings"
	"sync"

	mcpsdk "github.com/modelcontextprotocol/go-sdk/mcp"
)

const defaultProtocolVersion = "2026-07-28"

var errSessionClosed = errors.New("mcp: session is closed")

// Client connects test sessions to one MCP HTTP endpoint.
type Client struct {
	endpoint   string
	httpClient *http.Client
}

// New returns a Client whose endpoint is path below baseURL. Path segments are
// joined with a single slash.
func New(baseURL, path string) *Client {
	endpoint := strings.TrimRight(baseURL, "/")
	if trimmed := strings.Trim(path, "/"); trimmed != "" {
		endpoint += "/" + trimmed
	}
	transport := http.DefaultTransport
	if base, ok := transport.(*http.Transport); ok {
		cloned := base.Clone()
		cloned.Proxy = nil
		transport = cloned
	}
	return &Client{
		endpoint:   endpoint,
		httpClient: &http.Client{Transport: transport},
	}
}

// ConnectOptions configures the protocol handshake of Connect.
type ConnectOptions struct {
	// ProtocolVersion is the requested MCP protocol version. An empty value
	// requests "2026-07-28".
	ProtocolVersion string
}

// Session is one connected MCP session. Call, ListTools, ListEvents and
// OpenEvents may be used concurrently; Close closes event streams and ends the
// session.
type Session struct {
	sdk      *mcpsdk.ClientSession
	endpoint string
	http     *http.Client

	mu        sync.Mutex
	streams   map[*EventStream]struct{}
	nextEvent uint64
	closed    bool

	closeOnce sync.Once
	closeErr  error
}

// Connect opens a session to the endpoint. The context bounds the handshake.
func (c *Client) Connect(ctx context.Context, opts ConnectOptions) (*Session, error) {
	version := opts.ProtocolVersion
	if version == "" {
		version = defaultProtocolVersion
	}
	sdkClient := mcpsdk.NewClient(
		&mcpsdk.Implementation{Name: "merge-train-testkit", Version: "0.1.0"},
		&mcpsdk.ClientOptions{},
	)
	transport := &mcpsdk.StreamableClientTransport{
		Endpoint:             c.endpoint,
		HTTPClient:           c.httpClient,
		DisableStandaloneSSE: true,
	}
	sdkSession, err := sdkClient.Connect(ctx, transport,
		&mcpsdk.ClientSessionOptions{ProtocolVersion: version})
	if err != nil {
		return nil, err
	}
	return &Session{
		sdk:      sdkSession,
		endpoint: c.endpoint,
		http:     c.httpClient,
		streams:  make(map[*EventStream]struct{}),
	}, nil
}

// Close closes all event streams, then the session and idle connections. It
// is idempotent.
func (s *Session) Close() error {
	if s == nil {
		return nil
	}
	s.closeOnce.Do(func() {
		s.closeErr = s.close()
	})
	return s.closeErr
}

func (s *Session) close() error {
	s.mu.Lock()
	s.closed = true
	streams := make([]*EventStream, 0, len(s.streams))
	for stream := range s.streams {
		streams = append(streams, stream)
	}
	s.mu.Unlock()

	var errs []error
	for _, stream := range streams {
		errs = append(errs, stream.Close())
	}
	if s.sdk != nil {
		errs = append(errs, s.sdk.Close())
	}
	if s.http != nil {
		s.http.CloseIdleConnections()
	}
	return errors.Join(errs...)
}
