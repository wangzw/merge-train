package observe

import (
	"context"
	"errors"
	"maps"
	"net/http"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"go.opentelemetry.io/otel/metric"

	"github.com/wangzw/merge-train/internal/metrics"
	"github.com/wangzw/merge-train/internal/problem"
)

type otelTestGauge struct {
	metric.Float64ObservableGauge
	name        string
	unit        string
	description string
}

type otelTestCounter struct {
	metric.Int64ObservableCounter
	name        string
	unit        string
	description string
}

type otelTestRegistration struct {
	metric.Registration
	mu              sync.Mutex
	unregisterCalls int
	err             error
}

func (r *otelTestRegistration) Unregister() error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.unregisterCalls++
	return r.err
}

func (r *otelTestRegistration) calls() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.unregisterCalls
}

type otelTestProvider struct {
	metric.MeterProvider
	mu               sync.Mutex
	meterNames       []string
	createdGauges    []*otelTestGauge
	createdCounters  []*otelTestCounter
	instrumentErrs   map[string]error
	registerCalls    int
	registerErr      error
	unregisterErr    error
	callback         metric.Callback
	registeredInstrs []metric.Observable
	registration     *otelTestRegistration
}

func (p *otelTestProvider) Meter(name string, _ ...metric.MeterOption) metric.Meter {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.meterNames = append(p.meterNames, name)
	return &otelTestMeter{provider: p}
}

type otelTestMeter struct {
	metric.Meter
	provider *otelTestProvider
}

func (m *otelTestMeter) Float64ObservableGauge(name string, opts ...metric.Float64ObservableGaugeOption) (metric.Float64ObservableGauge, error) {
	cfg := metric.NewFloat64ObservableGaugeConfig(opts...)
	m.provider.mu.Lock()
	defer m.provider.mu.Unlock()
	if err := m.provider.instrumentErrs[name]; err != nil {
		return nil, err
	}
	gauge := &otelTestGauge{
		name:        name,
		unit:        cfg.Unit(),
		description: cfg.Description(),
	}
	m.provider.createdGauges = append(m.provider.createdGauges, gauge)
	return gauge, nil
}

func (m *otelTestMeter) Int64ObservableCounter(name string, opts ...metric.Int64ObservableCounterOption) (metric.Int64ObservableCounter, error) {
	cfg := metric.NewInt64ObservableCounterConfig(opts...)
	m.provider.mu.Lock()
	defer m.provider.mu.Unlock()
	if err := m.provider.instrumentErrs[name]; err != nil {
		return nil, err
	}
	counter := &otelTestCounter{
		name:        name,
		unit:        cfg.Unit(),
		description: cfg.Description(),
	}
	m.provider.createdCounters = append(m.provider.createdCounters, counter)
	return counter, nil
}

func (m *otelTestMeter) RegisterCallback(callback metric.Callback, instruments ...metric.Observable) (metric.Registration, error) {
	p := m.provider
	p.mu.Lock()
	defer p.mu.Unlock()
	p.registerCalls++
	if p.registerErr != nil {
		return nil, p.registerErr
	}
	p.callback = callback
	p.registeredInstrs = slices.Clone(instruments)
	registration := &otelTestRegistration{err: p.unregisterErr}
	p.registration = registration
	return registration, nil
}

type otelTestObserved struct {
	kind       string
	name       string
	floatValue float64
	intValue   int64
	labels     map[string]string
}

type otelTestObserver struct {
	metric.Observer
	mu           sync.Mutex
	observations []otelTestObserved
}

func (o *otelTestObserver) ObserveFloat64(obsrv metric.Float64Observable, value float64, opts ...metric.ObserveOption) {
	name := ""
	if gauge, ok := obsrv.(*otelTestGauge); ok {
		name = gauge.name
	}
	o.mu.Lock()
	o.observations = append(o.observations, otelTestObserved{
		kind:       catalogMetricTypeGauge,
		name:       name,
		floatValue: value,
		labels:     otelTestObserveLabels(opts),
	})
	o.mu.Unlock()
}

func (o *otelTestObserver) ObserveInt64(obsrv metric.Int64Observable, value int64, opts ...metric.ObserveOption) {
	name := ""
	if counter, ok := obsrv.(*otelTestCounter); ok {
		name = counter.name
	}
	o.mu.Lock()
	o.observations = append(o.observations, otelTestObserved{
		kind:     catalogMetricTypeCounter,
		name:     name,
		intValue: value,
		labels:   otelTestObserveLabels(opts),
	})
	o.mu.Unlock()
}

func otelTestObserveLabels(opts []metric.ObserveOption) map[string]string {
	cfg := metric.NewObserveConfig(opts)
	labels := make(map[string]string)
	attributes := cfg.Attributes()
	for _, kv := range attributes.ToSlice() {
		labels[string(kv.Key)] = kv.Value.AsString()
	}
	return labels
}

func otelTestCallback(t *testing.T, provider *otelTestProvider) metric.Callback {
	t.Helper()
	provider.mu.Lock()
	defer provider.mu.Unlock()
	if provider.callback == nil {
		t.Fatal("provider has no registered callback")
	}
	return provider.callback
}

func otelTestObservations(t *testing.T, observer *otelTestObserver) []otelTestObserved {
	t.Helper()
	observer.mu.Lock()
	defer observer.mu.Unlock()
	return slices.Clone(observer.observations)
}

func otelTestFindObservation(t *testing.T, observations []otelTestObserved, kind, name string, labels map[string]string) otelTestObserved {
	t.Helper()
	var matches []otelTestObserved
	for _, observation := range observations {
		if observation.kind == kind && observation.name == name && maps.Equal(observation.labels, labels) {
			matches = append(matches, observation)
		}
	}
	if len(matches) != 1 {
		t.Fatalf("observations %s/%s labels %v = %d matches, want 1; observations: %+v", kind, name, labels, len(matches), observations)
	}
	return matches[0]
}

// TestOTelRegistrationScopeInstrumentsAndCallback checks meter scope,
// instrument names, units and descriptions, callback instrument set, and that
// the callback observes only gauges and counters with matching attributes.
func TestOTelRegistrationScopeInstrumentsAndCallback(t *testing.T) {
	observedAt := time.Date(2026, 12, 14, 16, 0, 0, 0, time.UTC)
	provider := &otelTestProvider{}
	performance := metricsTestPerformanceJSON(t,
		metricsTestReportHistogram(t,
			"merge_train_check_run_duration_seconds",
			map[string]string{"result": "passed"},
			[]uint64{0, 0, 0, 1, 1, 1, 1, 1, 1, 1, 1, 1},
			12,
			1,
		),
	)
	report := trainReport{
		Target:      "main",
		Landed:      []trainLanded{{SegmentID: 1}},
		Voided:      []trainVoided{{SegmentID: 2, Reason: "cancelled"}},
		Checks:      trainChecks{Runs: 2, Passed: 1, Failed: 1},
		Rates:       trainRates{FirstPass: 0.5, FirstPassNumerator: 1, FirstPassDenominator: 2, MedianTimeToLandSeconds: 60},
		Retries:     1,
		Performance: performance,
	}
	train := &metricsTestTrain{
		configFn: func(context.Context) (trainConfig, *problem.Error, error) {
			return trainConfig{Targets: []trainConfigTarget{{Name: "main"}}}, nil, nil
		},
		statusFn: func(_ context.Context, target string) (trainStatus, *problem.Error, error) {
			return trainStatus{Target: target, ObservedAt: observedAt}, nil, nil
		},
		reportFn: func(_ context.Context, target string, _ *time.Time, _ int) (trainReport, *problem.Error, error) {
			return report, nil, nil
		},
	}
	reader := &metricsTestReader{histograms: []metrics.Histogram{
		{
			Name:   metricsNameOperationDuration,
			Labels: metrics.Labels{"operation": "observe.train", "status": "200"},
			Bounds: []float64{0.1, 1}, Counts: []uint64{1, 1, 1}, Sum: 0.2, Count: 1,
		},
		{
			Name:   metricsNameTickDuration,
			Labels: metrics.Labels{"target": "main"},
			Bounds: []float64{0.1, 1}, Counts: []uint64{1, 1}, Sum: 0.05, Count: 2,
		},
	}}
	counters := newObserveCounters()
	counters.addRequest("observe.train", 200)
	counters.addRequest("observe.train", 200)
	counters.addDelivered("segment_landed")
	counters.addIncompatible("main", "event_future")
	view := TrainView{
		Target:     "main",
		ObservedAt: observedAt,
		Segments: []SegmentView{
			{State: "accepted", AgeSeconds: 10, Blocker: BlockerView{Reason: "none"}},
		},
		Resources: []ResourceView{
			{Pool: "self-hosted-linux", Kind: "self-hosted", Available: metricsTestIntPtr(3)},
		},
	}
	svc := newMetricsService(metricsTestConfig(), train, nil, nil, reader, counters, provider,
		metricsTestProjectorMap(map[string]TrainView{"main": view}),
		func() time.Time { return observedAt })

	if err := svc.registerOTel(); err != nil {
		t.Fatalf("registerOTel() = %v, want nil", err)
	}

	provider.mu.Lock()
	if !slices.Equal(provider.meterNames, []string{metricsOtelScopeName}) {
		t.Errorf("meter names = %v, want [%s]", provider.meterNames, metricsOtelScopeName)
	}
	gauges := slices.Clone(provider.createdGauges)
	countersCreated := slices.Clone(provider.createdCounters)
	registerCalls := provider.registerCalls
	registeredInstrs := slices.Clone(provider.registeredInstrs)
	provider.mu.Unlock()
	if metricsOtelScopeName != "merge-train/observe" {
		t.Errorf("scope = %q, want merge-train/observe", metricsOtelScopeName)
	}
	if registerCalls != 1 {
		t.Errorf("RegisterCallback calls = %d, want 1", registerCalls)
	}

	var wantGauges, wantCounters []metricDefinition
	for _, def := range allMetricDefinitions() {
		switch def.Type {
		case catalogMetricTypeGauge:
			wantGauges = append(wantGauges, def)
		case catalogMetricTypeCounter:
			wantCounters = append(wantCounters, def)
		}
	}
	if len(gauges) != len(wantGauges) {
		t.Fatalf("created %d gauges, want %d", len(gauges), len(wantGauges))
	}
	byGaugeName := make(map[string]*otelTestGauge, len(gauges))
	for _, gauge := range gauges {
		byGaugeName[gauge.name] = gauge
	}
	for _, def := range wantGauges {
		gauge := byGaugeName[def.Name]
		if gauge == nil {
			t.Errorf("missing gauge instrument %s", def.Name)
			continue
		}
		if gauge.unit != def.Unit || gauge.description != def.Help {
			t.Errorf("gauge %s unit=%q description=%q, want %q and %q", def.Name, gauge.unit, gauge.description, def.Unit, def.Help)
		}
	}
	if len(countersCreated) != len(wantCounters) {
		t.Fatalf("created %d counters, want %d", len(countersCreated), len(wantCounters))
	}
	byCounterName := make(map[string]*otelTestCounter, len(countersCreated))
	for _, counter := range countersCreated {
		byCounterName[counter.name] = counter
	}
	for _, def := range wantCounters {
		counter := byCounterName[def.Name]
		if counter == nil {
			t.Errorf("missing counter instrument %s", def.Name)
			continue
		}
		if counter.unit != def.Unit || counter.description != def.Help {
			t.Errorf("counter %s unit=%q description=%q, want %q and %q", def.Name, counter.unit, counter.description, def.Unit, def.Help)
		}
	}
	if len(registeredInstrs) != len(wantGauges)+len(wantCounters) {
		t.Errorf("registered instruments = %d, want %d", len(registeredInstrs), len(wantGauges)+len(wantCounters))
	}
	registeredSet := make(map[any]bool, len(registeredInstrs))
	for _, instrument := range registeredInstrs {
		registeredSet[instrument] = true
	}
	for _, gauge := range gauges {
		if !registeredSet[gauge] {
			t.Errorf("gauge %s is not registered with the callback", gauge.name)
		}
	}
	for _, counter := range countersCreated {
		if !registeredSet[counter] {
			t.Errorf("counter %s is not registered with the callback", counter.name)
		}
	}

	collected := svc.collect(context.Background(), "")
	expectedObservations := 0
	for _, sample := range collected.samples {
		if sample.Type == catalogMetricTypeGauge || sample.Type == catalogMetricTypeCounter {
			expectedObservations++
		}
	}
	observer := &otelTestObserver{}
	if err := otelTestCallback(t, provider)(context.Background(), observer); err != nil {
		t.Fatalf("callback returned %v, want nil", err)
	}
	observations := otelTestObservations(t, observer)
	if len(observations) != expectedObservations {
		t.Errorf("observations = %d, want one per gauge and counter sample (%d)", len(observations), expectedObservations)
	}

	histogramNames := make(map[string]bool)
	for _, def := range allMetricDefinitions() {
		if def.Type == catalogMetricTypeHistogram {
			histogramNames[def.Name] = true
		}
	}
	observedNames := make(map[string]bool)
	for _, observation := range observations {
		if histogramNames[observation.name] {
			t.Errorf("callback observed histogram metric %s", observation.name)
		}
		def, ok := definitionOf(observation.name)
		if !ok {
			t.Errorf("callback observed unknown metric %q", observation.name)
			continue
		}
		if def.Type != observation.kind {
			t.Errorf("callback observed %s as %s, want %s", observation.name, observation.kind, def.Type)
		}
		observedNames[observation.name] = true
		wantLabels := slices.Clone(def.Labels)
		slices.Sort(wantLabels)
		gotLabels := make([]string, 0, len(observation.labels))
		for label := range observation.labels {
			gotLabels = append(gotLabels, label)
		}
		slices.Sort(gotLabels)
		if !slices.Equal(gotLabels, wantLabels) {
			t.Errorf("%s observation label keys = %v, want %v", observation.name, gotLabels, wantLabels)
		}
	}
	if observedNames["merge_train_check_run_duration_seconds"] || observedNames["merge_train_operation_duration_seconds"] ||
		observedNames["merge_train_tick_duration_seconds"] {
		t.Errorf("callback observed a histogram metric: %v", observedNames)
	}
	if len(observedNames) == 0 {
		t.Fatal("callback observed no metrics")
	}

	queue := otelTestFindObservation(t, observations, catalogMetricTypeGauge, metricsNameQueueDepth, map[string]string{"target": "main"})
	if queue.floatValue != 1 {
		t.Errorf("queue depth observation = %v, want 1", queue.floatValue)
	}
	ratio := otelTestFindObservation(t, observations, catalogMetricTypeGauge, metricsNameFirstPassRatio, map[string]string{"target": "main"})
	if ratio.floatValue != 0.5 {
		t.Errorf("first pass ratio observation = %v, want 0.5", ratio.floatValue)
	}
	landed := otelTestFindObservation(t, observations, catalogMetricTypeGauge, metricsNameLanded30d, map[string]string{"target": "main"})
	if landed.floatValue != 1 {
		t.Errorf("landed observation = %v, want 1", landed.floatValue)
	}
	requests := otelTestFindObservation(t, observations, catalogMetricTypeCounter, "observe_requests_total",
		map[string]string{"operation": "observe.train", "status": "200"})
	if requests.intValue != 2 {
		t.Errorf("requests observation = %d, want 2", requests.intValue)
	}
	delivered := otelTestFindObservation(t, observations, catalogMetricTypeCounter, "observe_events_delivered_total",
		map[string]string{"type": "segment_landed"})
	if delivered.intValue != 1 {
		t.Errorf("delivered observation = %d, want 1", delivered.intValue)
	}
	incompatible := otelTestFindObservation(t, observations, catalogMetricTypeCounter, "observe_schema_incompatible_total",
		map[string]string{"target": "main", "event_type": "event_future"})
	if incompatible.intValue != 1 {
		t.Errorf("incompatible observation = %d, want 1", incompatible.intValue)
	}
	if _, _, _, events := train.counts(); events != 0 {
		t.Errorf("callback called train.events %d times, want 0", events)
	}
}

// TestOTelUnregisterIdempotentAndErrors covers repeated register and unregister
// calls and propagation of the unregister error.
func TestOTelUnregisterIdempotentAndErrors(t *testing.T) {
	t.Run("idempotent", func(t *testing.T) {
		provider := &otelTestProvider{}
		svc := newMetricsService(metricsTestConfig(), &metricsTestTrain{}, nil, nil, nil, nil, provider, nil, nil)
		if err := svc.registerOTel(); err != nil {
			t.Fatalf("registerOTel() = %v, want nil", err)
		}
		if err := svc.registerOTel(); err != nil {
			t.Fatalf("second registerOTel() = %v, want nil", err)
		}
		provider.mu.Lock()
		meterNames := slices.Clone(provider.meterNames)
		registerCalls := provider.registerCalls
		registration := provider.registration
		provider.mu.Unlock()
		if len(meterNames) != 1 || registerCalls != 1 {
			t.Errorf("meter calls=%v register calls=%d, want 1 and 1", meterNames, registerCalls)
		}
		if err := svc.unregisterOTel(); err != nil {
			t.Fatalf("unregisterOTel() = %v, want nil", err)
		}
		if err := svc.unregisterOTel(); err != nil {
			t.Fatalf("second unregisterOTel() = %v, want nil", err)
		}
		if registration == nil || registration.calls() != 1 {
			t.Errorf("registration calls = %v, want 1", registration)
		}
	})

	t.Run("error_propagation", func(t *testing.T) {
		unregisterErr := errors.New("unregister failed")
		provider := &otelTestProvider{unregisterErr: unregisterErr}
		svc := newMetricsService(metricsTestConfig(), &metricsTestTrain{}, nil, nil, nil, nil, provider, nil, nil)
		if err := svc.registerOTel(); err != nil {
			t.Fatalf("registerOTel() = %v, want nil", err)
		}
		if err := svc.unregisterOTel(); !errors.Is(err, unregisterErr) {
			t.Errorf("unregisterOTel() = %v, want %v", err, unregisterErr)
		}
		if err := svc.unregisterOTel(); err != nil {
			t.Errorf("second unregisterOTel() = %v, want nil", err)
		}
	})
}

// TestOTelRegistrationErrors covers instrument creation and callback
// registration failures.
func TestOTelRegistrationErrors(t *testing.T) {
	t.Run("instrument_error", func(t *testing.T) {
		instrumentErr := errors.New("instrument failed")
		provider := &otelTestProvider{instrumentErrs: map[string]error{"observe_requests_total": instrumentErr}}
		svc := newMetricsService(metricsTestConfig(), &metricsTestTrain{}, nil, nil, nil, nil, provider, nil, nil)
		err := svc.registerOTel()
		if !errors.Is(err, instrumentErr) {
			t.Fatalf("registerOTel() = %v, want %v", err, instrumentErr)
		}
		provider.mu.Lock()
		registerCalls := provider.registerCalls
		provider.mu.Unlock()
		if registerCalls != 0 {
			t.Errorf("RegisterCallback calls = %d, want 0 after instrument error", registerCalls)
		}
		if err := svc.unregisterOTel(); err != nil {
			t.Errorf("unregisterOTel() = %v, want nil", err)
		}
	})

	t.Run("callback_error", func(t *testing.T) {
		registerErr := errors.New("callback failed")
		provider := &otelTestProvider{registerErr: registerErr}
		svc := newMetricsService(metricsTestConfig(), &metricsTestTrain{}, nil, nil, nil, nil, provider, nil, nil)
		err := svc.registerOTel()
		if !errors.Is(err, registerErr) {
			t.Fatalf("registerOTel() = %v, want %v", err, registerErr)
		}
		if err := svc.unregisterOTel(); err != nil {
			t.Errorf("unregisterOTel() = %v, want nil", err)
		}
	})
}

// TestOTelAbsentProviderAndMetricsDisabled checks registration is skipped
// without a provider or when metrics are disabled, and the endpoint still works
// without a provider.
func TestOTelAbsentProviderAndMetricsDisabled(t *testing.T) {
	observedAt := time.Date(2026, 12, 14, 17, 0, 0, 0, time.UTC)
	train := &metricsTestTrain{
		configFn: func(context.Context) (trainConfig, *problem.Error, error) {
			return trainConfig{Targets: []trainConfigTarget{{Name: "main"}}}, nil, nil
		},
		statusFn: func(_ context.Context, target string) (trainStatus, *problem.Error, error) {
			return trainStatus{Target: target, ObservedAt: observedAt}, nil, nil
		},
		reportFn: func(_ context.Context, target string, _ *time.Time, _ int) (trainReport, *problem.Error, error) {
			return trainReport{Target: target}, nil, nil
		},
	}
	view := TrainView{Target: "main", ObservedAt: observedAt}
	svc := newMetricsService(metricsTestConfig(), train, nil, nil, nil, nil, nil,
		metricsTestProjectorMap(map[string]TrainView{"main": view}),
		func() time.Time { return observedAt })
	if err := svc.registerOTel(); err != nil {
		t.Fatalf("registerOTel() without provider = %v, want nil", err)
	}
	if err := svc.unregisterOTel(); err != nil {
		t.Fatalf("unregisterOTel() without provider = %v, want nil", err)
	}
	recorder := prometheusEndpointTestRequest(t, svc, "", "")
	if recorder.Code != http.StatusOK {
		t.Fatalf("metrics endpoint without provider answered %d, want 200: %s", recorder.Code, recorder.Body.String())
	}
	if got := recorder.Header().Get("Content-Type"); got != observeMetricsMediaType {
		t.Errorf("Content-Type = %q, want %q", got, observeMetricsMediaType)
	}
	if body := recorder.Body.String(); body == "" || !strings.Contains(body, `merge_train_queue_depth{target="main"}`) {
		t.Errorf("endpoint body without provider = %q, want metrics output", body)
	}

	disabledProvider := &otelTestProvider{}
	disabledCfg := metricsTestConfig()
	disabledCfg.Metrics = false
	disabledTrain := &metricsTestTrain{}
	disabled := newMetricsService(disabledCfg, disabledTrain, nil, nil, nil, nil, disabledProvider, nil, nil)
	if err := disabled.registerOTel(); err != nil {
		t.Fatalf("registerOTel() with metrics disabled = %v, want nil", err)
	}
	if err := disabled.unregisterOTel(); err != nil {
		t.Fatalf("unregisterOTel() with metrics disabled = %v, want nil", err)
	}
	disabledProvider.mu.Lock()
	meterNames := slices.Clone(disabledProvider.meterNames)
	registerCalls := disabledProvider.registerCalls
	disabledProvider.mu.Unlock()
	if len(meterNames) != 0 || registerCalls != 0 {
		t.Errorf("disabled metrics registered OTel: meters=%v registerCalls=%d", meterNames, registerCalls)
	}
	if _, err := disabled.handleMetrics(context.Background(), MetricsRequest{}, nil); err == nil {
		t.Fatal("handleMetrics with metrics disabled returned nil error")
	} else {
		var perr *problem.Error
		if !errors.As(err, &perr) {
			t.Fatalf("handleMetrics disabled error = %T, want *problem.Error", err)
		}
		if perr.Status != http.StatusNotFound || perr.Type != problem.ProblemTypePrefix+"not-found" {
			t.Errorf("handleMetrics disabled problem = %+v, want 404 not-found", perr)
		}
	}
	if status, report, config, _ := disabledTrain.counts(); status+report+config != 0 {
		t.Errorf("disabled metrics called train: status=%d report=%d config=%d", status, report, config)
	}
}

// TestOTelAllGaugeAndCounterObservations checks every gauge and counter sample
// value and attribute set flows through the OTel callback while histograms stay
// out of the callback.
func TestOTelAllGaugeAndCounterObservations(t *testing.T) {
	observedAt := time.Date(2026, 12, 14, 18, 0, 0, 0, time.UTC)
	performance := metricsTestPerformanceJSON(t,
		metricsTestReportHistogram(t,
			"merge_train_check_run_duration_seconds",
			map[string]string{"result": "passed"},
			[]uint64{0, 0, 0, 1, 1, 1, 1, 1, 1, 1, 1, 1},
			12,
			1,
		),
	)
	report := trainReport{
		Target:        "main",
		From:          observedAt.Add(-24 * time.Hour),
		To:            observedAt,
		Landed:        []trainLanded{{SegmentID: 1}, {SegmentID: 2}},
		Voided:        []trainVoided{{SegmentID: 3, Reason: "cancelled"}, {SegmentID: 4, Reason: "timeout"}},
		Checks:        trainChecks{Runs: 5, Passed: 3, Failed: 1, MedianRunSeconds: 30},
		Rates:         trainRates{FirstPass: 0.6, FirstPassNumerator: 3, FirstPassDenominator: 5, MedianTimeToLandSeconds: 120},
		Retries:       2,
		UrgentInserts: 3,
		Performance:   performance,
	}
	train := &metricsTestTrain{
		configFn: func(context.Context) (trainConfig, *problem.Error, error) {
			return trainConfig{Targets: []trainConfigTarget{{Name: "main"}}}, nil, nil
		},
		statusFn: func(_ context.Context, target string) (trainStatus, *problem.Error, error) {
			return trainStatus{Target: target, ObservedAt: observedAt}, nil, nil
		},
		reportFn: func(_ context.Context, target string, _ *time.Time, _ int) (trainReport, *problem.Error, error) {
			return report, nil, nil
		},
	}
	view := TrainView{
		Target:     "main",
		ObservedAt: observedAt,
		Segments: []SegmentView{
			{State: "accepted", AgeSeconds: 10, Blocker: BlockerView{Reason: "resources"}},
			{State: "checking", AgeSeconds: 20, Blocker: BlockerView{Reason: "waiting_for_check"}},
			{State: "passed", AgeSeconds: 15, Blocker: BlockerView{Reason: "none"}},
			{State: "failed", AgeSeconds: 5, Blocker: BlockerView{Reason: "failure_pending"}},
		},
		Breakage: &BreakageView{Since: observedAt.Add(-time.Hour)},
		Paused:   &PausedView{Since: observedAt.Add(-2 * time.Hour), Reason: "maintenance"},
		Resources: []ResourceView{
			{Pool: "hosted", Kind: "hosted", Available: metricsTestIntPtr(4), MaxConcurrentJobs: metricsTestIntPtr(10)},
			{Pool: "self-hosted-linux", Kind: "self-hosted", Available: metricsTestIntPtr(9)},
		},
	}
	reader := &metricsTestReader{histograms: []metrics.Histogram{{
		Name:   metricsNameOperationDuration,
		Labels: metrics.Labels{"operation": "observe.metrics", "status": "200"},
		Bounds: []float64{0.1},
		Counts: []uint64{1, 1},
		Sum:    0.05,
		Count:  1,
	}}}
	counters := newObserveCounters()
	counters.addRequest("observe.metrics", 200)
	counters.addDelivered("segment_landed")
	counters.addIncompatible("main", "event_future")
	provider := &otelTestProvider{}
	svc := newMetricsService(metricsTestConfig(), train, nil, nil, reader, counters, provider,
		metricsTestProjectorMap(map[string]TrainView{"main": view}),
		func() time.Time { return observedAt })
	if err := svc.registerOTel(); err != nil {
		t.Fatalf("registerOTel() = %v, want nil", err)
	}
	expected := svc.collect(context.Background(), "main").samples
	observer := &otelTestObserver{}
	if err := otelTestCallback(t, provider)(context.Background(), observer); err != nil {
		t.Fatalf("callback returned %v, want nil", err)
	}
	observations := otelTestObservations(t, observer)
	wantCount := 0
	for _, sample := range expected {
		if sample.Type == catalogMetricTypeGauge || sample.Type == catalogMetricTypeCounter {
			wantCount++
		}
	}
	if len(observations) != wantCount {
		t.Fatalf("observations = %d, want %d gauge/counter samples", len(observations), wantCount)
	}
	for _, sample := range expected {
		if sample.Type != catalogMetricTypeGauge && sample.Type != catalogMetricTypeCounter {
			continue
		}
		observation := otelTestFindObservation(t, observations, sample.Type, sample.Name, sample.Labels)
		if sample.Type == catalogMetricTypeGauge {
			if observation.floatValue != sample.Value {
				t.Errorf("%s labels %v = %v, want %v", sample.Name, sample.Labels, observation.floatValue, sample.Value)
			}
		} else if observation.intValue != int64(sample.Value) {
			t.Errorf("%s labels %v = %d, want %d", sample.Name, sample.Labels, observation.intValue, int64(sample.Value))
		}
	}
	observedNames := make(map[string]bool)
	for _, observation := range observations {
		observedNames[observation.name] = true
	}
	for _, def := range allMetricDefinitions() {
		if def.Type != catalogMetricTypeGauge && def.Type != catalogMetricTypeCounter {
			continue
		}
		if !observedNames[def.Name] {
			t.Errorf("callback did not observe %s", def.Name)
		}
	}
	queue := otelTestFindObservation(t, observations, catalogMetricTypeGauge, metricsNameQueueDepth, map[string]string{"target": "main"})
	if queue.floatValue != 4 {
		t.Errorf("queue depth observation = %v, want 4", queue.floatValue)
	}
	resourceObs := otelTestFindObservation(t, observations, catalogMetricTypeGauge, metricsNameResourcesAvailable,
		map[string]string{"target": "main", "pool": "hosted"})
	if resourceObs.floatValue != 4 {
		t.Errorf("hosted available observation = %v, want 4", resourceObs.floatValue)
	}
	ratio := otelTestFindObservation(t, observations, catalogMetricTypeGauge, metricsNameFirstPassRatio, map[string]string{"target": "main"})
	if ratio.floatValue != 0.6 {
		t.Errorf("first pass observation = %v, want 0.6", ratio.floatValue)
	}
	other := otelTestFindObservation(t, observations, catalogMetricTypeGauge, metricsNameCheckRuns30d,
		map[string]string{"target": "main", "result": "other"})
	if other.floatValue != 1 {
		t.Errorf("other check runs observation = %v, want 1", other.floatValue)
	}
	if _, _, _, events := train.counts(); events != 0 {
		t.Errorf("callback called train.events %d times, want 0", events)
	}
}
