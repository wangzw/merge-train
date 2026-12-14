package train

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/gin-gonic/gin"
	speedhttp "github.com/vislake/speed/pkg/http"

	"github.com/wangzw/merge-train/internal/problem"
)

const (
	watchBufferCapacity = 64
	watchEventName      = "message"
)

type watchReadyFrame struct {
	Type       string    `json:"type"`
	Target     string    `json:"target"`
	Cursor     int64     `json:"cursor"`
	ObservedAt time.Time `json:"observed_at"`
}

type sseWatcher struct {
	events       chan Event
	closedCh     chan struct{}
	gracefulCh   chan struct{}
	closedOnce   sync.Once
	gracefulOnce sync.Once
	mu           sync.Mutex
	closed       bool
}

func newSSEWatcher() *sseWatcher {
	return &sseWatcher{
		events:     make(chan Event, watchBufferCapacity),
		closedCh:   make(chan struct{}),
		gracefulCh: make(chan struct{}),
	}
}

func (w *sseWatcher) enqueue(event Event) bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed {
		return false
	}
	select {
	case w.events <- event:
		return true
	default:
		return false
	}
}

func (w *sseWatcher) close() {
	w.mu.Lock()
	w.closed = true
	w.mu.Unlock()
	w.closedOnce.Do(func() { close(w.closedCh) })
}

func (w *sseWatcher) closeGraceful() {
	w.mu.Lock()
	w.closed = true
	w.mu.Unlock()
	w.gracefulOnce.Do(func() { close(w.gracefulCh) })
}

type watchStream struct {
	mu       sync.Mutex
	stopped  bool
	sending  bool
	stopCh   chan struct{}
	stopOnce sync.Once
}

func newWatchStream() *watchStream {
	return &watchStream{stopCh: make(chan struct{})}
}

func (s *watchStream) trySend(writer *speedhttp.SSEWriter, data []byte) (bool, error) {
	s.mu.Lock()
	if s.stopped {
		s.mu.Unlock()
		return false, nil
	}
	s.sending = true
	s.mu.Unlock()

	err := writer.Send(watchEventName, data)

	s.mu.Lock()
	s.sending = false
	s.mu.Unlock()
	return true, err
}

func (s *watchStream) terminate(w http.ResponseWriter) {
	s.mu.Lock()
	s.stopped = true
	sending := s.sending
	s.mu.Unlock()
	s.stopOnce.Do(func() { close(s.stopCh) })
	if sending {
		interruptWatchWrite(w)
	}
}

func writeWatchStream(c *gin.Context, sub watchSubscription, w *sseWatcher, stream *watchStream) error {
	writer := speedhttp.NewSSEWriter(c.Writer, c.Writer)
	ready, err := json.Marshal(watchReadyFrame{
		Type:       "ready",
		Target:     sub.Target,
		Cursor:     sub.Cursor,
		ObservedAt: sub.ObservedAt.UTC(),
	})
	if err != nil {
		return err
	}
	if ok, err := stream.trySend(writer, ready); !ok || err != nil {
		return err
	}
	for {
		select {
		case <-stream.stopCh:
			return nil
		case <-w.closedCh:
			return nil
		case <-w.gracefulCh:
			return drainWatchEvents(writer, w, stream)
		case event := <-w.events:
			data, err := json.Marshal(event)
			if err != nil {
				return err
			}
			if ok, err := stream.trySend(writer, data); !ok || err != nil {
				return err
			}
		}
	}
}

func drainWatchEvents(writer *speedhttp.SSEWriter, w *sseWatcher, stream *watchStream) error {
	for {
		select {
		case <-stream.stopCh:
			return nil
		case <-w.closedCh:
			return nil
		default:
		}
		select {
		case event := <-w.events:
			data, err := json.Marshal(event)
			if err != nil {
				return err
			}
			if ok, err := stream.trySend(writer, data); !ok || err != nil {
				return err
			}
		default:
			return nil
		}
	}
}

func newWatchHandler(s *Service) gin.HandlerFunc {
	return newWatchHandlerWithDraining(s, speedhttp.Draining)
}

func newWatchHandlerWithDraining(s *Service, drainingFor func(context.Context) <-chan struct{}) gin.HandlerFunc {
	if drainingFor == nil {
		drainingFor = speedhttp.Draining
	}
	return func(c *gin.Context) {
		target := watchTargetFromPath(c.Param("target"))
		ctx := c.Request.Context()
		actor, perr := s.actorFor(ctx, target, targetAutoRegister)
		if perr != nil {
			failWatchProblem(c, perr)
			return
		}
		w := newSSEWatcher()
		sub, ok := actor.subscribeWatch(ctx, w)
		if !ok {
			if perr := s.watchSubscribeProblem(ctx, target); perr != nil {
				failWatchProblem(c, perr)
			}
			return
		}
		defer actor.unsubscribeWatch(w)

		c.Header("Content-Type", "text/event-stream")
		c.Header("Cache-Control", "no-store")
		c.Status(http.StatusOK)
		c.Writer.WriteHeaderNow()
		c.Writer.Flush()

		stream := newWatchStream()
		done := make(chan struct{})
		go func() {
			defer close(done)
			_ = writeWatchStream(c, sub, w, stream)
		}()

		draining := drainingFor(ctx)
		writerDone := false
		select {
		case <-ctx.Done():
		case <-draining:
		case <-w.closedCh:
		case <-w.gracefulCh:
			select {
			case <-done:
				writerDone = true
			case <-ctx.Done():
			case <-draining:
			case <-w.closedCh:
			}
		case <-done:
			writerDone = true
		}
		stream.terminate(c.Writer)
		if !writerDone {
			<-done
		}
	}
}

func watchTargetFromPath(raw string) string {
	return strings.ReplaceAll(raw, "~", "/")
}

func (s *Service) watchSubscribeProblem(ctx context.Context, target string) *problem.Error {
	if err := ctx.Err(); err != nil {
		return contextProblem(s, err)
	}
	if s == nil || s.store == nil || s.db == nil {
		return newInternalProblem(s, errTargetUnavailable)
	}
	row, found, err := s.store.targetByKey(s.db, s.repoKey(), target)
	if err != nil {
		return newStoreProblem(s, "loading target", err)
	}
	if !found || row.InvalidAt != nil {
		return newNotFoundProblem("target not found", "target is not registered or is invalid")
	}
	return newInternalProblem(s, errTargetUnavailable)
}

func failWatchProblem(c *gin.Context, perr *problem.Error) {
	for name, value := range perr.Headers {
		c.Header(name, value)
	}
	speedhttp.Fail(c, perr.Problem())
}

func interruptWatchWrite(w http.ResponseWriter) {
	rc := http.NewResponseController(w)
	if err := rc.SetWriteDeadline(time.Now()); err == nil {
		return
	}
	target := unwrapResponseWriter(w)
	if closer, ok := target.(io.Closer); ok {
		_ = closer.Close()
		return
	}
	if hijacker, ok := target.(http.Hijacker); ok {
		conn, _, err := hijacker.Hijack()
		if err == nil && conn != nil {
			_ = conn.Close()
		}
	}
}

func unwrapResponseWriter(w http.ResponseWriter) http.ResponseWriter {
	for {
		unwrapper, ok := w.(interface{ Unwrap() http.ResponseWriter })
		if !ok {
			return w
		}
		next := unwrapper.Unwrap()
		if next == nil || next == w {
			return w
		}
		w = next
	}
}
