package observe

import (
	"context"
	nethttp "net/http"

	speedhttp "github.com/vislake/speed/pkg/http"
)

func (s *metricsService) handleMetrics(ctx context.Context, in MetricsRequest, _ *speedhttp.Meta) (speedhttp.Reply, error) {
	if s == nil {
		return nil, errRuntimeConfig("observe metrics service is unavailable")
	}
	if !s.cfg.Metrics {
		return nil, errNotFound("metrics endpoint is disabled")
	}
	if perr := negotiateObserveAccept(in.Accept); perr != nil {
		return nil, perr
	}
	result := s.collect(ctx, in.Target)
	if result.immediateProblem != nil {
		return nil, result.immediateProblem
	}
	if result.targetCount == 0 {
		return speedhttp.BytesReply(nethttp.StatusOK, observeMetricsMediaType, []byte{}), nil
	}
	if result.succeeded == 0 {
		return nil, errDependencyUnavailable("metrics collection failed for all targets", nil)
	}
	samples := result.samples
	if in.Target != "" {
		samples = metricsFilterSamplesByTarget(samples, in.Target)
	}
	metricsSortSamples(samples)
	body := renderPrometheus(samples)
	return speedhttp.BytesReply(nethttp.StatusOK, observeMetricsMediaType, body), nil
}
