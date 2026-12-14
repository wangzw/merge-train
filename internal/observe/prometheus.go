package observe

import (
	"bytes"
	"cmp"
	"math"
	"slices"
	"strconv"
	"strings"
)

type promLabelPair struct {
	name, value string
}

type promScalarSeries struct {
	labels map[string]string
	value  float64
}

type promHistogramSeries struct {
	labels    map[string]string
	histogram *HistogramSample
}

type promMetricFamily struct {
	def        metricDefinition
	scalars    map[string]promScalarSeries
	histograms map[string]promHistogramSeries
}

type promBucket struct {
	bound float64
	count uint64
}

type promDefinitionLookup func(string) (metricDefinition, bool)

func renderPrometheus(samples []MetricSample) []byte {
	defs := make(map[string]metricDefinition)
	for _, def := range allMetricDefinitions() {
		defs[def.Name] = def
	}
	return renderPrometheusWithLookup(samples, func(name string) (metricDefinition, bool) {
		def, ok := defs[name]
		return def, ok
	})
}

func renderPrometheusWithLookup(samples []MetricSample, lookup promDefinitionLookup) []byte {
	families := make(map[string]*promMetricFamily)
	for _, sample := range samples {
		def, ok := lookup(sample.Name)
		if !ok {
			continue
		}
		if def.Type == catalogMetricTypeHistogram && sample.Histogram == nil {
			continue
		}
		fam := families[sample.Name]
		if fam == nil {
			fam = &promMetricFamily{
				def:        def,
				scalars:    make(map[string]promScalarSeries),
				histograms: make(map[string]promHistogramSeries),
			}
			families[sample.Name] = fam
		}
		key := promLabelSignature(sample.Labels)
		if def.Type == catalogMetricTypeHistogram {
			fam.histograms[key] = promHistogramSeries{
				labels:    promCloneLabels(sample.Labels),
				histogram: promCloneHistogram(sample.Histogram),
			}
			continue
		}
		fam.scalars[key] = promScalarSeries{
			labels: promCloneLabels(sample.Labels),
			value:  sample.Value,
		}
	}

	names := make([]string, 0, len(families))
	for name := range families {
		names = append(names, name)
	}
	slices.Sort(names)

	var buf bytes.Buffer
	for _, name := range names {
		fam := families[name]
		if len(fam.scalars) == 0 && len(fam.histograms) == 0 {
			continue
		}
		buf.WriteString("# HELP ")
		buf.WriteString(name)
		buf.WriteByte(' ')
		buf.WriteString(promEscapeHelp(fam.def.Help))
		buf.WriteByte('\n')
		buf.WriteString("# TYPE ")
		buf.WriteString(name)
		buf.WriteByte(' ')
		buf.WriteString(fam.def.Type)
		buf.WriteByte('\n')

		if fam.def.Type == catalogMetricTypeHistogram {
			series := make([]promHistogramSeries, 0, len(fam.histograms))
			for _, s := range fam.histograms {
				series = append(series, s)
			}
			slices.SortFunc(series, func(a, b promHistogramSeries) int {
				return promCompareLabels(a.labels, b.labels)
			})
			for _, s := range series {
				promWriteHistogram(&buf, name, s)
			}
			continue
		}

		series := make([]promScalarSeries, 0, len(fam.scalars))
		for _, s := range fam.scalars {
			series = append(series, s)
		}
		slices.SortFunc(series, func(a, b promScalarSeries) int {
			return promCompareLabels(a.labels, b.labels)
		})
		for _, s := range series {
			promWriteSample(&buf, name, promSortedLabelPairs(s.labels), promFormatFloat(s.value))
		}
	}
	return buf.Bytes()
}

func promWriteHistogram(buf *bytes.Buffer, name string, s promHistogramSeries) {
	h := s.histogram
	base := promSortedLabelPairs(s.labels)
	buckets := make([]promBucket, 0, len(h.Bounds))
	for i, bound := range h.Bounds {
		var count uint64
		if i < len(h.Counts) {
			count = h.Counts[i]
		}
		buckets = append(buckets, promBucket{bound: bound, count: count})
	}
	slices.SortStableFunc(buckets, func(a, b promBucket) int {
		return cmp.Compare(a.bound, b.bound)
	})
	for _, bucket := range buckets {
		labels := append(slices.Clone(base), promLabelPair{name: "le", value: promFormatFloat(bucket.bound)})
		promWriteSample(buf, name+"_bucket", labels, strconv.FormatUint(bucket.count, 10))
	}
	infLabels := append(slices.Clone(base), promLabelPair{name: "le", value: "+Inf"})
	promWriteSample(buf, name+"_bucket", infLabels, strconv.FormatUint(h.Count, 10))
	promWriteSample(buf, name+"_sum", base, promFormatFloat(h.Sum))
	promWriteSample(buf, name+"_count", base, strconv.FormatUint(h.Count, 10))
}

func promWriteSample(buf *bytes.Buffer, name string, labels []promLabelPair, value string) {
	buf.WriteString(name)
	if len(labels) > 0 {
		buf.WriteByte('{')
		for i, label := range labels {
			if i > 0 {
				buf.WriteByte(',')
			}
			buf.WriteString(label.name)
			buf.WriteString(`="`)
			buf.WriteString(promEscapeLabelValue(label.value))
			buf.WriteByte('"')
		}
		buf.WriteByte('}')
	}
	buf.WriteByte(' ')
	buf.WriteString(value)
	buf.WriteByte('\n')
}

func promEscapeLabelValue(value string) string {
	if !strings.ContainsAny(value, "\\\"\n") {
		return value
	}
	var b strings.Builder
	b.Grow(len(value) + 4)
	for i := 0; i < len(value); i++ {
		switch value[i] {
		case '\\':
			b.WriteString(`\\`)
		case '"':
			b.WriteString(`\"`)
		case '\n':
			b.WriteString(`\n`)
		default:
			b.WriteByte(value[i])
		}
	}
	return b.String()
}

func promEscapeHelp(help string) string {
	if !strings.ContainsAny(help, "\\\n") {
		return help
	}
	var b strings.Builder
	b.Grow(len(help) + 4)
	for i := 0; i < len(help); i++ {
		switch help[i] {
		case '\\':
			b.WriteString(`\\`)
		case '\n':
			b.WriteString(`\n`)
		default:
			b.WriteByte(help[i])
		}
	}
	return b.String()
}

func promFormatFloat(v float64) string {
	switch {
	case math.IsNaN(v):
		return "NaN"
	case math.IsInf(v, 1):
		return "+Inf"
	case math.IsInf(v, -1):
		return "-Inf"
	case v == 0:
		return "0"
	case v == math.Trunc(v):
		return strconv.FormatFloat(v, 'f', 0, 64)
	default:
		return strconv.FormatFloat(v, 'g', -1, 64)
	}
}

func promLabelSignature(labels map[string]string) string {
	if len(labels) == 0 {
		return ""
	}
	keys := promSortedLabelKeys(labels)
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

func promSortedLabelKeys(labels map[string]string) []string {
	keys := make([]string, 0, len(labels))
	for k := range labels {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	return keys
}

func promSortedLabelPairs(labels map[string]string) []promLabelPair {
	if len(labels) == 0 {
		return nil
	}
	keys := promSortedLabelKeys(labels)
	pairs := make([]promLabelPair, 0, len(keys))
	for _, k := range keys {
		pairs = append(pairs, promLabelPair{name: k, value: labels[k]})
	}
	return pairs
}

func promCompareLabels(a, b map[string]string) int {
	ak := promSortedLabelKeys(a)
	bk := promSortedLabelKeys(b)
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

func promCloneLabels(labels map[string]string) map[string]string {
	if labels == nil {
		return nil
	}
	out := make(map[string]string, len(labels))
	for k, v := range labels {
		out[k] = v
	}
	return out
}

func promCloneHistogram(h *HistogramSample) *HistogramSample {
	if h == nil {
		return nil
	}
	return &HistogramSample{
		Bounds: slices.Clone(h.Bounds),
		Counts: slices.Clone(h.Counts),
		Sum:    h.Sum,
		Count:  h.Count,
	}
}
