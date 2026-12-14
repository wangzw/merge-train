package observe

import (
	nethttp "net/http"
	"strconv"
	"strings"

	"github.com/gin-gonic/gin"

	"github.com/vislake/speed/pkg/http"

	"github.com/wangzw/merge-train/internal/clock"
	"github.com/wangzw/merge-train/internal/metrics"
)

type middlewareOptions struct {
	Operations map[routeKey]string
	Recorder   metrics.Recorder
	Clock      clock.Clock
	OnRequest  func(operation string, status int)
	SkipPath   func(path string) bool
}

func newObserveMiddleware(opts middlewareOptions) http.Middleware {
	clk := opts.Clock
	if clk == nil {
		clk = clock.Real()
	}
	return http.Middleware{
		Name:  "observe",
		Stage: http.StageObserve,
		Handler: func(c *gin.Context) {
			request := c.Request
			if opts.SkipPath != nil && opts.SkipPath(request.URL.Path) {
				c.Next()
				return
			}
			if isInternalDispatch(request.Context()) {
				c.Next()
				return
			}
			operation, ok := opts.Operations[routeKey{
				Method: strings.ToUpper(request.Method),
				Route:  c.FullPath(),
			}]
			if !ok || operation == "" || operation == "train.watch" {
				c.Next()
				return
			}

			meter := metrics.NewWaitMeter()
			c.Request = request.WithContext(metrics.WithWaitMeter(request.Context(), meter))
			start := clk.Now()
			c.Next()
			elapsed := clk.Now().Sub(start)

			wait := meter.Total()
			if wait < 0 {
				wait = 0
			}
			duration := elapsed - wait
			if duration < 0 {
				duration = 0
			}
			status := c.Writer.Status()
			if status == 0 {
				status = nethttp.StatusOK
			}

			if opts.Recorder != nil {
				opts.Recorder.RecordHistogram(
					"merge_train_operation_duration_seconds",
					metrics.Labels{"operation": operation, "status": strconv.Itoa(status)},
					duration.Seconds(),
				)
				if operation == "train.events" || operation == "observe.changes" {
					opts.Recorder.RecordHistogram(
						"merge_train_events_wait_seconds",
						metrics.Labels{"operation": operation},
						wait.Seconds(),
					)
				}
			}
			if strings.HasPrefix(operation, "observe.") && opts.OnRequest != nil {
				opts.OnRequest(operation, status)
			}
		},
	}
}
