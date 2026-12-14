package mcp

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime"
	"net/http"
	"strings"
	"sync"

	mcpsdk "github.com/modelcontextprotocol/go-sdk/mcp"
)

const sseMetaKey = "io.speed/sse"

// Progress is one progress notification received for a push call.
type Progress struct {
	// Token is the progress token echoed by the server.
	Token any
	// Progress is the progress value reported by the server.
	Progress int64
	// Message is the progress message, which carries the SSE data text.
	Message string
	// SSEEvent is the SSE event name carried in the notification metadata.
	SSEEvent string
	// SSEID is the SSE event identifier carried in the notification metadata.
	SSEID string
}

// PushStream receives progress notifications of one push tool call in order.
type PushStream struct {
	state  *sessionState
	key    string
	hasKey bool
	cancel context.CancelFunc

	mu           sync.Mutex
	wake         chan struct{}
	queue        []Progress
	callDone     bool
	doneErr      error
	closed       bool
	closeOnce    sync.Once
	callFinished chan struct{}
}

// CallPush starts a push tool call and returns a stream of its progress
// notifications. The server's error result, if any, is reported by Recv as an
// error; a normal completion yields io.EOF after every progress notification.
func (s *Session) CallPush(ctx context.Context, name string, args map[string]any, opts CallOptions) (*PushStream, error) {
	if s == nil || s.sdk == nil || s.state == nil {
		return nil, errSessionClosed
	}
	meta := callMeta(opts)
	token := opts.ProgressToken
	if token == nil && meta != nil {
		token = meta["progressToken"]
	}
	var key string
	hasKey := false
	if token != nil {
		encoded, err := tokenKey(token)
		if err != nil {
			return nil, err
		}
		key, hasKey = encoded, true
	}
	if ctx == nil {
		ctx = context.Background()
	}
	callCtx, cancel := context.WithCancel(ctx)
	stream := &PushStream{
		state:        s.state,
		key:          key,
		hasKey:       hasKey,
		cancel:       cancel,
		wake:         make(chan struct{}, 1),
		callFinished: make(chan struct{}),
	}
	if hasKey {
		if err := s.state.register(key, stream); err != nil {
			cancel()
			return nil, err
		}
	}
	params := &mcpsdk.CallToolParams{Name: name, Arguments: args, Meta: meta}
	go func() {
		result, err := s.sdk.CallTool(callCtx, params)
		stream.finish(result, err)
	}()
	return stream, nil
}

// Recv returns the next progress notification. It returns io.EOF when the
// call completes normally, an error when the call fails or the stream is
// closed, and ctx.Err when ctx ends while waiting.
func (p *PushStream) Recv(ctx context.Context) (Progress, error) {
	if p == nil {
		return Progress{}, errPushStreamClosed
	}
	if ctx == nil {
		ctx = context.Background()
	}
	for {
		p.mu.Lock()
		if p.closed {
			p.mu.Unlock()
			return Progress{}, errPushStreamClosed
		}
		if len(p.queue) > 0 {
			progress := p.queue[0]
			p.queue = p.queue[1:]
			p.mu.Unlock()
			return progress, nil
		}
		if p.callDone {
			err := p.doneErr
			p.mu.Unlock()
			if err == nil {
				err = io.EOF
			}
			return Progress{}, err
		}
		p.mu.Unlock()

		select {
		case <-p.wake:
		case <-ctx.Done():
			return Progress{}, ctx.Err()
		}
	}
}

// Close cancels the unfinished call, stops delivering notifications and waits
// for the call to stop. It is idempotent.
func (p *PushStream) Close() error {
	if p == nil {
		return nil
	}
	p.closeOnce.Do(func() {
		p.mu.Lock()
		p.closed = true
		p.signalLocked()
		p.mu.Unlock()
		p.cancel()
		if p.hasKey {
			p.state.unregister(p.key, p)
		}
	})
	<-p.callFinished
	return nil
}

func (p *PushStream) finish(result *mcpsdk.CallToolResult, err error) {
	p.mu.Lock()
	p.callDone = true
	switch {
	case p.closed:
		p.doneErr = errPushStreamClosed
	case err != nil:
		p.doneErr = err
	case result != nil && result.IsError:
		p.doneErr = errors.New(resultErrorText(result))
	default:
		p.doneErr = io.EOF
	}
	p.signalLocked()
	p.mu.Unlock()
	close(p.callFinished)
}

func (p *PushStream) enqueue(progress Progress) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed || p.callDone {
		return
	}
	p.queue = append(p.queue, progress)
	p.signalLocked()
}

func (p *PushStream) signalLocked() {
	select {
	case p.wake <- struct{}{}:
	default:
	}
}

func resultErrorText(result *mcpsdk.CallToolResult) string {
	texts := make([]string, 0, len(result.Content))
	for _, block := range result.Content {
		if text, ok := block.(*mcpsdk.TextContent); ok {
			texts = append(texts, text.Text)
			continue
		}
		if raw, err := json.Marshal(block); err == nil {
			texts = append(texts, string(raw))
		}
	}
	if len(texts) == 0 {
		return "mcp: the tool call returned an error result"
	}
	return strings.Join(texts, "\n")
}

func tokenKey(token any) (string, error) {
	if token == nil {
		return "", errors.New("mcp: nil progress token")
	}
	encoded, err := json.Marshal(token)
	if err != nil {
		return "", fmt.Errorf("mcp: encoding the progress token: %w", err)
	}
	return string(encoded), nil
}

type sessionState struct {
	mu           sync.Mutex
	closed       bool
	streams      map[string]map[*PushStream]struct{}
	afterEnqueue func(Progress)
}

func newSessionState() *sessionState {
	return &sessionState{streams: make(map[string]map[*PushStream]struct{})}
}

func (st *sessionState) register(key string, stream *PushStream) error {
	st.mu.Lock()
	defer st.mu.Unlock()
	if st.closed {
		return errSessionClosed
	}
	subscribers := st.streams[key]
	if subscribers == nil {
		subscribers = make(map[*PushStream]struct{})
		st.streams[key] = subscribers
	}
	subscribers[stream] = struct{}{}
	return nil
}

func (st *sessionState) unregister(key string, stream *PushStream) {
	st.mu.Lock()
	defer st.mu.Unlock()
	subscribers := st.streams[key]
	if subscribers == nil {
		return
	}
	delete(subscribers, stream)
	if len(subscribers) == 0 {
		delete(st.streams, key)
	}
}

func (st *sessionState) closeAll() {
	st.mu.Lock()
	st.closed = true
	streams := make([]*PushStream, 0)
	for _, subscribers := range st.streams {
		for stream := range subscribers {
			streams = append(streams, stream)
		}
	}
	st.mu.Unlock()
	for _, stream := range streams {
		_ = stream.Close()
	}
}

func (st *sessionState) deliverProgress(params *mcpsdk.ProgressNotificationParams) {
	if params == nil {
		return
	}
	key, err := tokenKey(params.ProgressToken)
	if err != nil {
		return
	}
	st.mu.Lock()
	subscribers := st.streams[key]
	streams := make([]*PushStream, 0, len(subscribers))
	for stream := range subscribers {
		streams = append(streams, stream)
	}
	hook := st.afterEnqueue
	st.mu.Unlock()
	if len(streams) == 0 {
		return
	}
	progress := progressFromParams(params)
	for _, stream := range streams {
		stream.enqueue(progress)
	}
	if hook != nil {
		hook(progress)
	}
}

type progressTransport struct {
	base  http.RoundTripper
	state *sessionState
}

func (t *progressTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	resp, err := t.base.RoundTrip(req)
	if err != nil || resp == nil {
		return resp, err
	}
	if resp.Body != nil && isEventStream(resp.Header.Get("Content-Type")) {
		resp.Body = &progressBody{body: resp.Body, state: t.state}
	}
	return resp, nil
}

func (t *progressTransport) CloseIdleConnections() {
	if closer, ok := t.base.(interface{ CloseIdleConnections() }); ok {
		closer.CloseIdleConnections()
	}
}

func newProgressHTTPClient(base *http.Client, state *sessionState) *http.Client {
	if base == nil {
		base = &http.Client{}
	}
	cloned := *base
	transport := base.Transport
	if transport == nil {
		transport = http.DefaultTransport
	}
	cloned.Transport = &progressTransport{base: transport, state: state}
	return &cloned
}

func isEventStream(contentType string) bool {
	mediaType, _, err := mime.ParseMediaType(contentType)
	if err != nil {
		mediaType = contentType
	}
	return strings.EqualFold(strings.TrimSpace(mediaType), "text/event-stream")
}

type progressBody struct {
	body    io.ReadCloser
	state   *sessionState
	buf     []byte
	event   string
	data    []byte
	hasData bool
}

func (b *progressBody) Read(p []byte) (int, error) {
	n, err := b.body.Read(p)
	if n > 0 {
		b.buf = append(b.buf, p[:n]...)
		b.consume(false)
	}
	if errors.Is(err, io.EOF) {
		b.consume(true)
	}
	return n, err
}

func (b *progressBody) Close() error {
	return b.body.Close()
}

func (b *progressBody) consume(eof bool) {
	for {
		idx := bytes.IndexByte(b.buf, '\n')
		if idx < 0 {
			break
		}
		line := b.buf[:idx]
		b.buf = b.buf[idx+1:]
		b.feedLine(bytes.TrimRight(line, "\r\n"))
	}
	if !eof {
		return
	}
	if len(b.buf) > 0 {
		b.feedLine(bytes.TrimRight(b.buf, "\r\n"))
		b.buf = nil
	}
	b.dispatch()
}

func (b *progressBody) feedLine(line []byte) {
	if len(line) == 0 {
		b.dispatch()
		return
	}
	field := line
	var value []byte
	if idx := bytes.IndexByte(line, ':'); idx >= 0 {
		field = line[:idx]
		value = bytes.TrimPrefix(line[idx+1:], []byte{' '})
	}
	switch string(field) {
	case "event":
		b.event = string(value)
	case "data":
		if b.hasData {
			b.data = append(b.data, '\n')
		}
		b.data = append(b.data, value...)
		b.hasData = true
	}
}

func (b *progressBody) dispatch() {
	event := b.event
	data := b.data
	hasData := b.hasData
	b.event = ""
	b.data = nil
	b.hasData = false
	if !hasData || len(data) == 0 {
		return
	}
	if event != "" && event != "message" {
		return
	}
	var message struct {
		Method string                             `json:"method"`
		Params *mcpsdk.ProgressNotificationParams `json:"params"`
	}
	if err := json.Unmarshal(data, &message); err != nil {
		return
	}
	if message.Method != "notifications/progress" || message.Params == nil {
		return
	}
	b.state.deliverProgress(message.Params)
}

func progressFromParams(params *mcpsdk.ProgressNotificationParams) Progress {
	progress := Progress{
		Token:    params.ProgressToken,
		Progress: int64(params.Progress),
		Message:  params.Message,
	}
	meta, ok := params.Meta[sseMetaKey].(map[string]any)
	if !ok {
		return progress
	}
	if event, ok := meta["event"].(string); ok {
		progress.SSEEvent = event
	}
	if id, ok := meta["id"]; ok && id != nil {
		progress.SSEID = fmt.Sprint(id)
	}
	return progress
}
