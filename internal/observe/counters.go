package observe

import (
	"cmp"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
)

type counterRecorder interface {
	addRequest(operation string, status int)
	addDelivered(eventType string)
	addIncompatible(target, eventType string)
}

type requestCounterKey struct {
	operation string
	status    int
}

type incompatibleCounterKey struct {
	target    string
	eventType string
}

type observeCounters struct {
	mu           sync.Mutex
	requests     map[requestCounterKey]*atomic.Uint64
	delivered    map[string]*atomic.Uint64
	incompatible map[incompatibleCounterKey]*atomic.Uint64
}

var _ counterRecorder = (*observeCounters)(nil)

func newObserveCounters() *observeCounters {
	return &observeCounters{
		requests:     make(map[requestCounterKey]*atomic.Uint64),
		delivered:    make(map[string]*atomic.Uint64),
		incompatible: make(map[incompatibleCounterKey]*atomic.Uint64),
	}
}

func (c *observeCounters) addRequest(operation string, status int) {
	if c == nil {
		return
	}
	key := requestCounterKey{operation: operation, status: status}
	c.mu.Lock()
	if c.requests == nil {
		c.requests = make(map[requestCounterKey]*atomic.Uint64)
	}
	counter := c.requests[key]
	if counter == nil {
		counter = &atomic.Uint64{}
		c.requests[key] = counter
	}
	c.mu.Unlock()
	counter.Add(1)
}

func (c *observeCounters) addDelivered(eventType string) {
	if c == nil {
		return
	}
	c.mu.Lock()
	if c.delivered == nil {
		c.delivered = make(map[string]*atomic.Uint64)
	}
	counter := c.delivered[eventType]
	if counter == nil {
		counter = &atomic.Uint64{}
		c.delivered[eventType] = counter
	}
	c.mu.Unlock()
	counter.Add(1)
}

func (c *observeCounters) addIncompatible(target, eventType string) {
	if c == nil {
		return
	}
	key := incompatibleCounterKey{target: target, eventType: eventType}
	c.mu.Lock()
	if c.incompatible == nil {
		c.incompatible = make(map[incompatibleCounterKey]*atomic.Uint64)
	}
	counter := c.incompatible[key]
	if counter == nil {
		counter = &atomic.Uint64{}
		c.incompatible[key] = counter
	}
	c.mu.Unlock()
	counter.Add(1)
}

func (c *observeCounters) samples() []MetricSample {
	if c == nil {
		return nil
	}
	type requestSample struct {
		key   requestCounterKey
		count uint64
	}
	type incompatibleSample struct {
		key   incompatibleCounterKey
		count uint64
	}
	var requests []requestSample
	var delivered map[string]uint64
	var incompatible []incompatibleSample

	c.mu.Lock()
	if len(c.requests) > 0 {
		requests = make([]requestSample, 0, len(c.requests))
		for key, counter := range c.requests {
			requests = append(requests, requestSample{key: key, count: counter.Load()})
		}
	}
	if len(c.delivered) > 0 {
		delivered = make(map[string]uint64, len(c.delivered))
		for eventType, counter := range c.delivered {
			delivered[eventType] = counter.Load()
		}
	}
	if len(c.incompatible) > 0 {
		incompatible = make([]incompatibleSample, 0, len(c.incompatible))
		for key, counter := range c.incompatible {
			incompatible = append(incompatible, incompatibleSample{key: key, count: counter.Load()})
		}
	}
	c.mu.Unlock()

	out := make([]MetricSample, 0, len(requests)+len(delivered)+len(incompatible))
	for _, s := range requests {
		out = append(out, MetricSample{
			Name: "observe_requests_total",
			Type: catalogMetricTypeCounter,
			Labels: map[string]string{
				"operation": s.key.operation,
				"status":    strconv.Itoa(s.key.status),
			},
			Value: float64(s.count),
		})
	}
	for eventType, count := range delivered {
		out = append(out, MetricSample{
			Name:   "observe_events_delivered_total",
			Type:   catalogMetricTypeCounter,
			Labels: map[string]string{"type": eventType},
			Value:  float64(count),
		})
	}
	for _, s := range incompatible {
		out = append(out, MetricSample{
			Name: "observe_schema_incompatible_total",
			Type: catalogMetricTypeCounter,
			Labels: map[string]string{
				"target":     s.key.target,
				"event_type": s.key.eventType,
			},
			Value: float64(s.count),
		})
	}
	slices.SortFunc(out, func(a, b MetricSample) int {
		if c := cmp.Compare(a.Name, b.Name); c != 0 {
			return c
		}
		return promCompareLabels(a.Labels, b.Labels)
	})
	return out
}
