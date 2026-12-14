package metrics

type noopRecorder struct{}

var (
	_ Recorder = (*noopRecorder)(nil)
	_ Reader   = (*noopRecorder)(nil)
)

func (*noopRecorder) RecordHistogram(string, Labels, float64) {}

func (*noopRecorder) Histograms() []Histogram {
	return []Histogram{}
}

// NewNoop returns a Recorder and Reader backed by one instance that discards
// every sample and reports no histograms.
func NewNoop() (Recorder, Reader) {
	n := &noopRecorder{}
	return n, n
}
