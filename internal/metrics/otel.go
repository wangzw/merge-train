package metrics

import (
	"context"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

const meterScopeName = "merge-train/observe"

func (r *recorder) recordOTel(def *metricDef, labels Labels, seconds float64) {
	if r.meter == nil {
		return
	}
	inst, ok := r.instrument(def)
	if !ok {
		return
	}
	attrs := make([]attribute.KeyValue, 0, len(def.labels))
	for _, l := range def.labels {
		attrs = append(attrs, attribute.String(l.key, labels[l.key]))
	}
	inst.Record(context.Background(), seconds, metric.WithAttributes(attrs...))
}

func (r *recorder) instrument(def *metricDef) (metric.Float64Histogram, bool) {
	r.instMu.Lock()
	defer r.instMu.Unlock()
	if _, failed := r.failedInstruments[def.name]; failed {
		return nil, false
	}
	if inst, ok := r.instruments[def.name]; ok {
		return inst, true
	}
	inst, err := r.meter.Float64Histogram(def.name, metric.WithExplicitBucketBoundaries(def.bounds...))
	if err != nil {
		r.failedInstruments[def.name] = struct{}{}
		return nil, false
	}
	r.instruments[def.name] = inst
	return inst, true
}
