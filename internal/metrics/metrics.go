// Package metrics records in-process histograms, validates them against the
// metric catalog, and exposes them to speed's metrics module.
package metrics

// Labels identifies one histogram series by metric label names and values.
type Labels map[string]string

// Recorder records histogram samples by metric name. Implementations are safe
// for concurrent use.
type Recorder interface {
	// RecordHistogram records seconds under name and labels. Unknown metrics,
	// invalid labels, and non-finite or negative values are dropped. Safe for
	// concurrent use.
	RecordHistogram(name string, labels Labels, seconds float64)
}

// Histogram is one accumulated histogram series.
type Histogram struct {
	// Name is the catalog metric name.
	Name string
	// Labels are the series label values.
	Labels Labels
	// Bounds are the finite bucket upper bounds in ascending order.
	Bounds []float64
	// Counts are cumulative bucket counts; the final count is the +Inf bucket.
	Counts []uint64
	// Sum is the total of all recorded samples.
	Sum float64
	// Count is the number of recorded samples.
	Count uint64
}

// Reader returns accumulated in-process histograms. Implementations are safe
// for concurrent use.
type Reader interface {
	// Histograms returns independent copies sorted by metric name and labels.
	// Safe for concurrent use.
	Histograms() []Histogram
}
