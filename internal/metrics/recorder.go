package metrics

import (
	"cmp"
	"slices"
	"strconv"
	"strings"
	"sync"

	"github.com/vislake/speed/pkg/observability"
	"go.opentelemetry.io/otel/metric"
)

type seriesKey struct {
	name   string
	labels string
}

type series struct {
	name   string
	labels Labels
	counts []uint64
	sum    float64
	count  uint64
}

type recorder struct {
	mu     sync.Mutex
	series map[seriesKey]*series

	meter             metric.Meter
	instMu            sync.Mutex
	instruments       map[string]metric.Float64Histogram
	failedInstruments map[string]struct{}
}

var (
	_ Recorder = (*recorder)(nil)
	_ Reader   = (*recorder)(nil)
)

// NewWithMeterProvider returns a Recorder and Reader sharing one implementation
// instance; both are safe for concurrent use. A non-nil provider also receives
// synchronous OTel samples; instruments are created lazily per metric, and
// creation failure falls back to in-process-only recording.
func NewWithMeterProvider(mp observability.MeterProvider) (Recorder, Reader) {
	r := &recorder{
		series:            make(map[seriesKey]*series),
		instruments:       make(map[string]metric.Float64Histogram),
		failedInstruments: make(map[string]struct{}),
	}
	if mp != nil {
		r.meter = mp.Meter(meterScopeName)
	}
	return r, r
}

func (r *recorder) RecordHistogram(name string, labels Labels, seconds float64) {
	def, ok := lookupMetric(name)
	if !ok || !validLabels(def, labels) || !validSeconds(seconds) {
		return
	}
	key := seriesKey{name: name, labels: canonicalLabels(def, labels)}
	r.mu.Lock()
	s := r.series[key]
	if s == nil {
		s = &series{
			name:   name,
			labels: cloneLabels(labels),
			counts: make([]uint64, len(def.bounds)+1),
		}
		r.series[key] = s
	}
	for i, bound := range def.bounds {
		if seconds <= bound {
			s.counts[i]++
		}
	}
	s.counts[len(def.bounds)]++
	s.sum += seconds
	s.count++
	r.mu.Unlock()
	r.recordOTel(def, labels, seconds)
}

func (r *recorder) Histograms() []Histogram {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([]Histogram, 0, len(r.series))
	for _, s := range r.series {
		def, ok := lookupMetric(s.name)
		if !ok {
			continue
		}
		out = append(out, Histogram{
			Name:   s.name,
			Labels: cloneLabels(s.labels),
			Bounds: slices.Clone(def.bounds),
			Counts: slices.Clone(s.counts),
			Sum:    s.sum,
			Count:  s.count,
		})
	}
	slices.SortFunc(out, func(a, b Histogram) int {
		if c := cmp.Compare(a.Name, b.Name); c != 0 {
			return c
		}
		return compareLabels(a.Labels, b.Labels)
	})
	return out
}

func cloneLabels(in Labels) Labels {
	out := make(Labels, len(in))
	for k, v := range in {
		out[k] = v
	}
	return out
}

func canonicalLabels(def *metricDef, labels Labels) string {
	keys := make([]string, 0, len(def.labels))
	for _, l := range def.labels {
		keys = append(keys, l.key)
	}
	slices.Sort(keys)
	var b strings.Builder
	for _, k := range keys {
		v := labels[k]
		b.WriteString(strconv.Itoa(len(k)))
		b.WriteByte(':')
		b.WriteString(k)
		b.WriteString(strconv.Itoa(len(v)))
		b.WriteByte(':')
		b.WriteString(v)
	}
	return b.String()
}

func compareLabels(a, b Labels) int {
	ak := sortedLabelKeys(a)
	bk := sortedLabelKeys(b)
	for i := 0; i < len(ak) && i < len(bk); i++ {
		if c := cmp.Compare(ak[i], bk[i]); c != 0 {
			return c
		}
		if c := cmp.Compare(a[ak[i]], b[bk[i]]); c != 0 {
			return c
		}
	}
	return cmp.Compare(len(ak), len(bk))
}

func sortedLabelKeys(labels Labels) []string {
	keys := make([]string, 0, len(labels))
	for k := range labels {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	return keys
}
