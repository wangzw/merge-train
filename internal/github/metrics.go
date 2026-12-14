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
)

func requestOutcomeOK(status int) bool {
	return (status >= 200 && status < 300) || status == http.StatusNotModified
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
	outcome := metricOutcomeError
	if ok {
		outcome = metricOutcomeOK
	}
	t.view.factory.recorder.RecordHistogram(githubRequestDurationMetric, metrics.Labels{
		"method":  t.method,
		"outcome": outcome,
	}, seconds)
}
