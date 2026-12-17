package github

import (
	"math"
	"net/http"
	"time"

	"github.com/wangzw/merge-train/internal/metrics"
)

const (
	githubRequestDurationMetric = "merge_train_github_request_duration_seconds"
	metricOutcomeOK             = "ok"
	metricOutcomeError          = "error"
	metricOutcomeNotDeclared    = "not_declared"
)

func requestOutcomeOK(status int) bool {
	return (status >= 200 && status < 300) || status == http.StatusNotModified
}

type requestOptions struct {
	expectedOutcome func(*Error) string
}

type requestOption func(*requestOptions)

func withExpectedOutcome(classify func(*Error) string) requestOption {
	return func(opts *requestOptions) {
		opts.expectedOutcome = classify
	}
}

func resolveRequestOptions(opts []requestOption) requestOptions {
	var resolved requestOptions
	for _, opt := range opts {
		if opt != nil {
			opt(&resolved)
		}
	}
	return resolved
}

func responseOutcome(status int, header http.Header, body []byte, at time.Time, opts requestOptions) string {
	if requestOutcomeOK(status) {
		return metricOutcomeOK
	}
	return errorOutcome(classifyHTTP(status, header, body, at), opts)
}

func errorOutcome(err *Error, opts requestOptions) string {
	if opts.expectedOutcome != nil {
		if outcome := opts.expectedOutcome(err); outcome != "" {
			return outcome
		}
	}
	return metricOutcomeError
}

type requestTimer struct {
	view   *clientView
	method string
	start  time.Time
}

func (v *clientView) beginRequest(method string) requestTimer {
	return requestTimer{
		view:   v,
		method: method,
		start:  v.factory.now(),
	}
}

func (t requestTimer) finish(ok bool, end time.Time) {
	outcome := metricOutcomeError
	if ok {
		outcome = metricOutcomeOK
	}
	t.finishOutcome(outcome, end)
}

func (t requestTimer) finishOutcome(outcome string, end time.Time) {
	if t.view == nil || t.view.factory == nil || t.view.factory.recorder == nil {
		return
	}
	elapsed := end.Sub(t.start)
	if elapsed < 0 {
		elapsed = 0
	}
	seconds := elapsed.Seconds()
	if math.IsNaN(seconds) || math.IsInf(seconds, 0) || seconds < 0 {
		seconds = 0
	}
	t.view.factory.recorder.RecordHistogram(githubRequestDurationMetric, metrics.Labels{
		"method":  t.method,
		"outcome": outcome,
	}, seconds)
}
