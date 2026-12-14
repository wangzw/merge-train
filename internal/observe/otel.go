package observe

import (
	"context"
	"fmt"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

func (s *metricsService) registerOTel() error {
	if s == nil || !s.cfg.Metrics || s.mp == nil {
		return nil
	}
	s.otelMu.Lock()
	defer s.otelMu.Unlock()
	if s.otelRegistered {
		return nil
	}

	meter := s.mp.Meter(metricsOtelScopeName)
	gauges := make(map[string]metric.Float64ObservableGauge)
	counters := make(map[string]metric.Int64ObservableCounter)
	var observables []metric.Observable
	for _, def := range allMetricDefinitions() {
		switch def.Type {
		case catalogMetricTypeGauge:
			instrument, err := meter.Float64ObservableGauge(
				def.Name,
				metric.WithUnit(def.Unit),
				metric.WithDescription(def.Help),
			)
			if err != nil {
				return fmt.Errorf("observe: create OTel gauge %s: %w", def.Name, err)
			}
			gauges[def.Name] = instrument
			observables = append(observables, instrument)
		case catalogMetricTypeCounter:
			instrument, err := meter.Int64ObservableCounter(
				def.Name,
				metric.WithUnit(def.Unit),
				metric.WithDescription(def.Help),
			)
			if err != nil {
				return fmt.Errorf("observe: create OTel counter %s: %w", def.Name, err)
			}
			counters[def.Name] = instrument
			observables = append(observables, instrument)
		}
	}

	registration, err := meter.RegisterCallback(func(ctx context.Context, observer metric.Observer) error {
		if ctx == nil {
			ctx = context.Background()
		}
		s.observeOTel(ctx, observer, gauges, counters)
		return nil
	}, observables...)
	if err != nil {
		return fmt.Errorf("observe: register OTel callback: %w", err)
	}
	s.otelRegistration = registration
	s.otelRegistered = true
	return nil
}

func (s *metricsService) observeOTel(ctx context.Context, observer metric.Observer,
	gauges map[string]metric.Float64ObservableGauge, counters map[string]metric.Int64ObservableCounter) {
	result := s.collect(ctx, "")
	metricsSortSamples(result.samples)
	for _, sample := range result.samples {
		attributes := metricsLabelAttributes(sample.Labels)
		var options []metric.ObserveOption
		if len(attributes) > 0 {
			options = append(options, metric.WithAttributes(attributes...))
		}
		switch sample.Type {
		case catalogMetricTypeGauge:
			instrument, ok := gauges[sample.Name]
			if !ok {
				continue
			}
			observer.ObserveFloat64(instrument, sample.Value, options...)
		case catalogMetricTypeCounter:
			instrument, ok := counters[sample.Name]
			if !ok {
				continue
			}
			observer.ObserveInt64(instrument, int64(sample.Value), options...)
		}
	}
}

func metricsLabelAttributes(labels map[string]string) []attribute.KeyValue {
	if len(labels) == 0 {
		return nil
	}
	keys := promSortedLabelKeys(labels)
	attributes := make([]attribute.KeyValue, 0, len(keys))
	for _, key := range keys {
		attributes = append(attributes, attribute.String(key, labels[key]))
	}
	return attributes
}

func (s *metricsService) unregisterOTel() error {
	if s == nil {
		return nil
	}
	s.otelMu.Lock()
	if !s.otelRegistered {
		s.otelMu.Unlock()
		return nil
	}
	registration := s.otelRegistration
	s.otelRegistration = nil
	s.otelRegistered = false
	s.otelMu.Unlock()
	if registration == nil {
		return nil
	}
	return registration.Unregister()
}
