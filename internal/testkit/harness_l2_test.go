package testkit

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/metric/embedded"
	"go.opentelemetry.io/otel/metric/noop"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	yamlv3 "go.yaml.in/yaml/v3"

	"github.com/wangzw/merge-train/internal/testkit/mcp"
)

func l2StartHarness(t *testing.T, opts ...Option) *Harness {
	t.Helper()
	all := append([]Option{WithTier(TierL2), WithTimeout(10 * time.Second)}, opts...)
	h := NewHarness(t, all...)
	h.Start()
	return h
}

func l2Do(t *testing.T, h *Harness, method, path, body string, headers map[string]string) (int, http.Header, []byte) {
	t.Helper()
	var reader io.Reader
	if body != "" {
		reader = strings.NewReader(body)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, method, h.BaseURL()+path, reader)
	if err != nil {
		t.Fatalf("building request %s %s: %v", method, path, err)
	}
	if body != "" {
		req.Header.Set("Content-Type", "application/json")
	}
	for key, value := range headers {
		req.Header.Set(key, value)
	}
	resp, err := l2HTTPClient.Do(req)
	if err != nil {
		t.Fatalf("%s %s: %v", method, path, err)
	}
	defer func() { _ = resp.Body.Close() }()
	data, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("reading %s %s response: %v", method, path, err)
	}
	return resp.StatusCode, resp.Header.Clone(), data
}

func l2ConfigString(t *testing.T, doc map[string]any, key string) string {
	t.Helper()
	value, ok := lookupConfigPath(doc, key)
	if !ok {
		t.Fatalf("config key %s is missing", key)
	}
	text, ok := value.(string)
	if !ok {
		t.Fatalf("config key %s = %#v, want string", key, value)
	}
	return text
}

func l2ConfigStrings(t *testing.T, doc map[string]any, key string) []string {
	t.Helper()
	values, present, err := configStringsValue(doc, key)
	if err != nil {
		t.Fatalf("reading config key %s: %v", key, err)
	}
	if !present {
		t.Fatalf("config key %s is missing", key)
	}
	return values
}

func l2ContainsString(values []string, want string) bool {
	for _, value := range values {
		if value == want {
			return true
		}
	}
	return false
}

func l2MeterProvider(t *testing.T) (*sdkmetric.MeterProvider, *sdkmetric.ManualReader) {
	t.Helper()
	reader := sdkmetric.NewManualReader()
	provider := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	t.Cleanup(func() {
		if err := provider.Shutdown(context.Background()); err != nil {
			t.Errorf("shutdown meter provider: %v", err)
		}
	})
	return provider, reader
}

func l2CollectMetrics(t *testing.T, reader *sdkmetric.ManualReader) metricdata.ResourceMetrics {
	t.Helper()
	var collected metricdata.ResourceMetrics
	if err := reader.Collect(context.Background(), &collected); err != nil {
		t.Fatalf("collect OTel metrics: %v", err)
	}
	return collected
}

func l2MetricDataCount(collected metricdata.ResourceMetrics) int {
	count := 0
	for _, scope := range collected.ScopeMetrics {
		count += len(scope.Metrics)
	}
	return count
}

func l2ConfigResponse(t *testing.T, h *Harness) map[string]any {
	t.Helper()
	status, _, body := l2Do(t, h, http.MethodGet, "/api/v1/trains/config", "", nil)
	if status != http.StatusOK {
		t.Fatalf("GET train.config status = %d, body=%s", status, body)
	}
	var document map[string]any
	if err := json.Unmarshal(body, &document); err != nil {
		t.Fatalf("decoding train.config response %s: %v", body, err)
	}
	return document
}

func l2ResponseStrings(t *testing.T, document map[string]any, key string) []string {
	t.Helper()
	raw, ok := document[key].([]any)
	if !ok {
		t.Fatalf("response field %q = %#v, want array", key, document[key])
	}
	out := make([]string, 0, len(raw))
	for _, item := range raw {
		text, ok := item.(string)
		if !ok {
			t.Fatalf("response field %q item = %#v, want string", key, item)
		}
		out = append(out, text)
	}
	return out
}

// TestHarnessL2StartStopAndEndpoints checks the L2 configuration, HTTP endpoints, MCP binding, read-only database and stop behavior.
func TestHarnessL2StartStopAndEndpoints(t *testing.T) {
	h := l2StartHarness(t, WithClockStart(time.Date(2026, 4, 5, 6, 7, 8, 0, time.UTC)))
	h.WaitIdle()

	layout := []string{
		filepath.Join(h.ProjectDir(), ".merge-train", "config.yaml"),
		filepath.Join(h.ProjectDir(), ".merge-train", ".gitignore"),
		filepath.Join(h.ProjectDir(), ".merge-train", "state.db"),
		filepath.Join(h.ProjectDir(), ".merge-train", "logs"),
		filepath.Join(h.ProjectDir(), ".merge-train", "backups"),
		filepath.Join(h.ProjectDir(), ".merge-train", "tmp"),
		filepath.Join(h.ProjectDir(), ".merge-train", "worktrees"),
	}
	for _, path := range layout {
		if _, err := os.Stat(path); err != nil {
			t.Fatalf("layout path %s: %v", path, err)
		}
	}

	configData, err := os.ReadFile(l2ConfigFilePath(h))
	if err != nil {
		t.Fatalf("reading project config: %v", err)
	}
	doc, err := l2DecodeConfigDocument(configData)
	if err != nil {
		t.Fatalf("decoding project config: %v", err)
	}
	if address := l2ConfigString(t, doc, "http.listeners.loopback.address"); address != loopbackEphemeralAddress {
		t.Fatalf("listener address = %q, want %q", address, loopbackEphemeralAddress)
	}
	if got := l2ConfigStrings(t, doc, "http.endpoints.api.prefixes"); !l2ContainsString(got, "/api") || !l2ContainsString(got, "/mcp") {
		t.Fatalf("api prefixes = %v", got)
	}
	for _, prefix := range []string{"/health", "/ready", "/openapi.json"} {
		if got := l2ConfigStrings(t, doc, "http.endpoints.ops.prefixes"); !l2ContainsString(got, prefix) {
			t.Fatalf("ops prefixes = %v, missing %s", got, prefix)
		}
	}
	if got := l2ConfigString(t, doc, "ops.endpoint"); got != "ops" {
		t.Fatalf("ops.endpoint = %q, want ops", got)
	}
	if got := l2ConfigString(t, doc, "mcp.servers.train.path"); got != "/mcp/train" {
		t.Fatalf("mcp.servers.train.path = %q, want /mcp/train", got)
	}
	if got := l2ConfigString(t, doc, "github.base-url"); got != h.GitHub().URL() {
		t.Fatalf("github.base-url = %q, want %q", got, h.GitHub().URL())
	}
	dsn := l2ConfigString(t, doc, "db.sqlite.dsn")
	if !strings.HasPrefix(dsn, "file:") || !strings.Contains(dsn, filepath.ToSlash(h.stateDB)) {
		t.Fatalf("db.sqlite.dsn = %q, want file URI for %s", dsn, h.stateDB)
	}
	logOutputs, ok := lookupConfigPath(doc, "log.outputs")
	if !ok {
		t.Fatal("log.outputs is missing")
	}
	if !l2LogOutputHasPath(logOutputs, h.logPath()) {
		t.Fatalf("log.outputs = %#v, want file output at %s", logOutputs, h.logPath())
	}

	if status, _, body := l2Do(t, h, http.MethodGet, "/health", "", nil); status != http.StatusOK {
		t.Fatalf("GET /health status = %d, body=%s", status, body)
	}
	if status, _, body := l2Do(t, h, http.MethodGet, "/ready", "", nil); status != http.StatusOK || !strings.Contains(string(body), "ready") {
		t.Fatalf("GET /ready status = %d, body=%s", status, body)
	}
	if status, _, body := l2Do(t, h, http.MethodGet, "/openapi.json", "", nil); status != http.StatusOK {
		t.Fatalf("GET /openapi.json status = %d, body=%s", status, body)
	} else if !strings.Contains(string(body), "/api/v1/trains/") || !strings.Contains(string(body), "/api/v1/observe/") {
		t.Fatalf("openapi document lacks train or observe fragment: %s", body)
	}
	status, _, body := l2Do(t, h, http.MethodGet, "/api/v1/trains/main/status", "", nil)
	if status != http.StatusOK {
		t.Fatalf("GET train.status status = %d, body=%s", status, body)
	}
	var statusDocument map[string]any
	if err := json.Unmarshal(body, &statusDocument); err != nil {
		t.Fatalf("decoding train.status response %s: %v", body, err)
	}
	if statusDocument["target"] != "main" {
		t.Fatalf("train.status target = %#v, want main", statusDocument["target"])
	}
	status, _, body = l2Do(t, h, http.MethodGet, "/api/v1/observe/trains", "", nil)
	if status != http.StatusOK {
		t.Fatalf("GET observe.trains status = %d, body=%s", status, body)
	}
	var observeDocument map[string]any
	if err := json.Unmarshal(body, &observeDocument); err != nil {
		t.Fatalf("decoding observe.trains response %s: %v", body, err)
	}
	if _, ok := observeDocument["targets"].([]any); !ok {
		t.Fatalf("observe.trains targets = %#v, want array", observeDocument["targets"])
	}

	base := h.BaseURL()
	address := strings.TrimPrefix(base, "http://")
	logData, err := os.ReadFile(h.logPath())
	if err != nil {
		t.Fatalf("reading log file: %v", err)
	}
	if !strings.Contains(string(logData), listenerLogMessage) || !strings.Contains(string(logData), address) {
		t.Fatalf("log file lacks listener record for %s:\n%s", address, logData)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	session, err := h.MCP().Connect(ctx, mcp.ConnectOptions{})
	if err != nil {
		t.Fatalf("MCP Connect: %v", err)
	}
	tools, err := session.ListTools(ctx)
	if err != nil {
		t.Fatalf("MCP ListTools: %v", err)
	}
	if closeErr := session.Close(); closeErr != nil {
		t.Fatalf("MCP Close: %v", closeErr)
	}
	foundTool := false
	for _, tool := range tools {
		if tool.Name == "train.status" {
			foundTool = true
		}
	}
	if !foundTool {
		t.Fatalf("MCP tools = %+v, missing train.status", tools)
	}

	db := h.ReadOnlyDB()
	var targets int
	if err := db.QueryRowContext(ctx, "SELECT COUNT(*) FROM targets").Scan(&targets); err != nil {
		t.Fatalf("counting targets through ReadOnlyDB: %v", err)
	}
	if targets != 1 {
		t.Fatalf("targets = %d, want 1", targets)
	}
	_, writeErr := db.ExecContext(ctx,
		"INSERT INTO targets (repo, target, updated) VALUES (?, ?, ?)",
		"example/project", "other", time.Now().UTC().Format(time.RFC3339Nano))
	if writeErr == nil || !strings.Contains(strings.ToLower(writeErr.Error()), "readonly") {
		t.Fatalf("ReadOnlyDB write error = %v, want readonly refusal", writeErr)
	}

	h.Stop()
	stoppedCtx, stoppedCancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
	defer stoppedCancel()
	request, err := http.NewRequestWithContext(stoppedCtx, http.MethodGet, base+"/ready", nil)
	if err != nil {
		t.Fatalf("building post-stop request: %v", err)
	}
	if response, err := l2HTTPClient.Do(request); err == nil {
		_ = response.Body.Close()
		t.Fatalf("GET /ready after Stop status = %d, want connection failure", response.StatusCode)
	}
	if _, err := os.Stat(h.stateDB); err != nil {
		t.Fatalf("state.db after Stop: %v", err)
	}
}

func l2LogOutputHasPath(raw any, want string) bool {
	list, ok := raw.([]any)
	if !ok {
		return false
	}
	for _, item := range list {
		entry, ok := item.(map[string]any)
		if !ok {
			continue
		}
		if to, _ := entry["to"].(string); to == "file" {
			if path, _ := entry["path"].(string); path == want {
				return true
			}
		}
	}
	return false
}

// TestHarnessL2ParallelListeners checks concurrent L2 harnesses bind distinct ephemeral addresses reported by the listener log.
func TestHarnessL2ParallelListeners(t *testing.T) {
	const count = 4
	harnesses := make([]*Harness, count)
	for i := range harnesses {
		harnesses[i] = NewHarness(t, WithTier(TierL2), WithTimeout(15*time.Second))
	}
	start := make(chan struct{})
	errs := make(chan error, count)
	var wg sync.WaitGroup
	for _, h := range harnesses {
		wg.Add(1)
		go func(h *Harness) {
			defer wg.Done()
			<-start
			errs <- h.start()
		}(h)
	}
	close(start)
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatalf("starting parallel L2 harness: %v", err)
		}
	}
	seen := make(map[string]int, count)
	for i, h := range harnesses {
		base := h.BaseURL()
		address := strings.TrimPrefix(base, "http://")
		if address == "" || address == base || strings.HasSuffix(address, ":0") {
			t.Fatalf("harness %d BaseURL = %q is not an ephemeral loopback address", i, base)
		}
		if previous, duplicate := seen[address]; duplicate {
			t.Fatalf("harnesses %d and %d share listener address %s", previous, i, address)
		}
		seen[address] = i
		logData, err := os.ReadFile(h.logPath())
		if err != nil {
			t.Fatalf("harness %d reading log: %v", i, err)
		}
		if !strings.Contains(string(logData), listenerLogMessage) || !strings.Contains(string(logData), address) {
			t.Fatalf("harness %d log lacks listener address %s:\n%s", i, address, logData)
		}
		if status, _, body := l2Do(t, h, http.MethodGet, "/ready", "", nil); status != http.StatusOK {
			t.Fatalf("harness %d GET /ready status = %d, body=%s", i, status, body)
		}
	}
	for _, h := range harnesses {
		h.Stop()
	}
}

// TestHarnessL2ConfigReload checks configuration changes take effect only after Restart.
func TestHarnessL2ConfigReload(t *testing.T) {
	overridePath := filepath.Join(t.TempDir(), "override.json")
	if err := os.WriteFile(overridePath,
		[]byte(`{"train":{"allowed_targets":["main","integ/*"],"max_concurrent_jobs":2}}`), 0o644); err != nil {
		t.Fatalf("writing initial override: %v", err)
	}
	h := l2StartHarness(t, WithConfigFile(overridePath))

	initial := l2ConfigResponse(t, h)
	if got := l2ResponseStrings(t, initial, "allowed_targets"); !l2ContainsString(got, "integ/*") {
		t.Fatalf("initial allowed_targets = %v, want integ/*", got)
	}
	if got, _ := initial["max_concurrent_jobs"].(float64); got != 2 {
		t.Fatalf("initial max_concurrent_jobs = %#v, want 2", initial["max_concurrent_jobs"])
	}

	if err := os.WriteFile(overridePath,
		[]byte(`{"train":{"allowed_targets":["main","release/*"],"max_concurrent_jobs":3}}`), 0o644); err != nil {
		t.Fatalf("updating override: %v", err)
	}
	beforeRestart := l2ConfigResponse(t, h)
	if got := l2ResponseStrings(t, beforeRestart, "allowed_targets"); !l2ContainsString(got, "integ/*") || l2ContainsString(got, "release/*") {
		t.Fatalf("allowed_targets before Restart = %v, want old integ/*", got)
	}
	if got, _ := beforeRestart["max_concurrent_jobs"].(float64); got != 2 {
		t.Fatalf("max_concurrent_jobs before Restart = %#v, want 2", beforeRestart["max_concurrent_jobs"])
	}

	h.Restart()
	afterRestart := l2ConfigResponse(t, h)
	if got := l2ResponseStrings(t, afterRestart, "allowed_targets"); !l2ContainsString(got, "release/*") || l2ContainsString(got, "integ/*") {
		t.Fatalf("allowed_targets after Restart = %v, want release/*", got)
	}
	if got, _ := afterRestart["max_concurrent_jobs"].(float64); got != 3 {
		t.Fatalf("max_concurrent_jobs after Restart = %#v, want 3", afterRestart["max_concurrent_jobs"])
	}

	configData, err := os.ReadFile(l2ConfigFilePath(h))
	if err != nil {
		t.Fatalf("reading rendered config: %v", err)
	}
	doc, err := l2DecodeConfigDocument(configData)
	if err != nil {
		t.Fatalf("decoding rendered config: %v", err)
	}
	if err := setConfigPath(doc, "train.allowed-targets", []any{"main", "hotfix/*"}); err != nil {
		t.Fatalf("editing allowed-targets: %v", err)
	}
	if err := setConfigPath(doc, "train.max-concurrent-jobs", 4); err != nil {
		t.Fatalf("editing max-concurrent-jobs: %v", err)
	}
	edited, err := yamlv3.Marshal(doc)
	if err != nil {
		t.Fatalf("encoding edited config: %v", err)
	}
	if err := os.WriteFile(l2ConfigFilePath(h), edited, 0o644); err != nil {
		t.Fatalf("writing edited project config: %v", err)
	}
	beforeEditedRestart := l2ConfigResponse(t, h)
	if got := l2ResponseStrings(t, beforeEditedRestart, "allowed_targets"); !l2ContainsString(got, "release/*") {
		t.Fatalf("allowed_targets before file Restart = %v, want release/*", got)
	}

	h.Restart()
	afterEditedRestart := l2ConfigResponse(t, h)
	if got := l2ResponseStrings(t, afterEditedRestart, "allowed_targets"); !l2ContainsString(got, "hotfix/*") {
		t.Fatalf("allowed_targets after project config edit = %v, want hotfix/*", got)
	}
	if got, _ := afterEditedRestart["max_concurrent_jobs"].(float64); got != 4 {
		t.Fatalf("max_concurrent_jobs after project config edit = %#v, want 4", afterEditedRestart["max_concurrent_jobs"])
	}
}

// TestHarnessL2MetricsDisabledNoOTel checks observe.metrics=false returns 404 and creates no OTel instruments or callbacks.
func TestHarnessL2MetricsDisabledNoOTel(t *testing.T) {
	spy := &spyMeterProvider{}
	h := l2StartHarness(t,
		WithMeterProvider(spy),
		WithConfigOverride("observe.metrics", false),
	)
	if status, _, body := l2Do(t, h, http.MethodGet, "/api/v1/observe/metrics", "", nil); status != http.StatusNotFound {
		t.Fatalf("GET observe.metrics status = %d, want 404, body=%s", status, body)
	}
	if status, _, body := l2Do(t, h, http.MethodGet, "/api/v1/observe/trains", "", nil); status != http.StatusOK {
		t.Fatalf("GET observe.trains status = %d, body=%s", status, body)
	}
	for i := 0; i < 2; i++ {
		if status, _, body := l2Do(t, h, http.MethodGet, "/api/v1/trains/main/status", "", nil); status != http.StatusOK {
			t.Fatalf("GET train.status status = %d, body=%s", status, body)
		}
	}
	instruments, callbacks, meters := spy.snapshot()
	if len(instruments) != 0 {
		t.Fatalf("metrics disabled created %d OTel instruments %v (meters %v), want none", len(instruments), instruments, meters)
	}
	if callbacks != 0 {
		t.Fatalf("metrics disabled registered %d OTel callbacks (meters %v), want none", callbacks, meters)
	}
}

type spyMeterProvider struct {
	embedded.MeterProvider
	mu          sync.Mutex
	meters      []string
	instruments []string
	callbacks   int
}

func (p *spyMeterProvider) Meter(name string, _ ...metric.MeterOption) metric.Meter {
	p.mu.Lock()
	p.meters = append(p.meters, name)
	p.mu.Unlock()
	return &spyMeter{provider: p}
}

func (p *spyMeterProvider) recordInstrument(name string) {
	p.mu.Lock()
	p.instruments = append(p.instruments, name)
	p.mu.Unlock()
}

func (p *spyMeterProvider) recordCallback() {
	p.mu.Lock()
	p.callbacks++
	p.mu.Unlock()
}

func (p *spyMeterProvider) snapshot() ([]string, int, []string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([]string(nil), p.instruments...), p.callbacks, append([]string(nil), p.meters...)
}

type spyMeter struct {
	noop.Meter
	provider *spyMeterProvider
}

func (m *spyMeter) Int64Counter(name string, options ...metric.Int64CounterOption) (metric.Int64Counter, error) {
	m.provider.recordInstrument(name)
	return m.Meter.Int64Counter(name, options...)
}

func (m *spyMeter) Int64UpDownCounter(name string, options ...metric.Int64UpDownCounterOption) (metric.Int64UpDownCounter, error) {
	m.provider.recordInstrument(name)
	return m.Meter.Int64UpDownCounter(name, options...)
}

func (m *spyMeter) Int64Histogram(name string, options ...metric.Int64HistogramOption) (metric.Int64Histogram, error) {
	m.provider.recordInstrument(name)
	return m.Meter.Int64Histogram(name, options...)
}

func (m *spyMeter) Int64Gauge(name string, options ...metric.Int64GaugeOption) (metric.Int64Gauge, error) {
	m.provider.recordInstrument(name)
	return m.Meter.Int64Gauge(name, options...)
}

func (m *spyMeter) Int64ObservableCounter(name string, options ...metric.Int64ObservableCounterOption) (metric.Int64ObservableCounter, error) {
	m.provider.recordInstrument(name)
	return m.Meter.Int64ObservableCounter(name, options...)
}

func (m *spyMeter) Int64ObservableUpDownCounter(name string, options ...metric.Int64ObservableUpDownCounterOption) (metric.Int64ObservableUpDownCounter, error) {
	m.provider.recordInstrument(name)
	return m.Meter.Int64ObservableUpDownCounter(name, options...)
}

func (m *spyMeter) Int64ObservableGauge(name string, options ...metric.Int64ObservableGaugeOption) (metric.Int64ObservableGauge, error) {
	m.provider.recordInstrument(name)
	return m.Meter.Int64ObservableGauge(name, options...)
}

func (m *spyMeter) Float64Counter(name string, options ...metric.Float64CounterOption) (metric.Float64Counter, error) {
	m.provider.recordInstrument(name)
	return m.Meter.Float64Counter(name, options...)
}

func (m *spyMeter) Float64UpDownCounter(name string, options ...metric.Float64UpDownCounterOption) (metric.Float64UpDownCounter, error) {
	m.provider.recordInstrument(name)
	return m.Meter.Float64UpDownCounter(name, options...)
}

func (m *spyMeter) Float64Histogram(name string, options ...metric.Float64HistogramOption) (metric.Float64Histogram, error) {
	m.provider.recordInstrument(name)
	return m.Meter.Float64Histogram(name, options...)
}

func (m *spyMeter) Float64Gauge(name string, options ...metric.Float64GaugeOption) (metric.Float64Gauge, error) {
	m.provider.recordInstrument(name)
	return m.Meter.Float64Gauge(name, options...)
}

func (m *spyMeter) Float64ObservableCounter(name string, options ...metric.Float64ObservableCounterOption) (metric.Float64ObservableCounter, error) {
	m.provider.recordInstrument(name)
	return m.Meter.Float64ObservableCounter(name, options...)
}

func (m *spyMeter) Float64ObservableUpDownCounter(name string, options ...metric.Float64ObservableUpDownCounterOption) (metric.Float64ObservableUpDownCounter, error) {
	m.provider.recordInstrument(name)
	return m.Meter.Float64ObservableUpDownCounter(name, options...)
}

func (m *spyMeter) Float64ObservableGauge(name string, options ...metric.Float64ObservableGaugeOption) (metric.Float64ObservableGauge, error) {
	m.provider.recordInstrument(name)
	return m.Meter.Float64ObservableGauge(name, options...)
}

func (m *spyMeter) RegisterCallback(callback metric.Callback, instruments ...metric.Observable) (metric.Registration, error) {
	m.provider.recordCallback()
	return m.Meter.RegisterCallback(callback, instruments...)
}

// TestHarnessL2MeterProviderReceivesSamples checks WithMeterProvider receives synchronous histograms and observable callbacks.
func TestHarnessL2MeterProviderReceivesSamples(t *testing.T) {
	provider, reader := l2MeterProvider(t)
	h := l2StartHarness(t, WithMeterProvider(provider))
	if status, _, body := l2Do(t, h, http.MethodGet, "/api/v1/trains/main/status", "", nil); status != http.StatusOK {
		t.Fatalf("GET train.status status = %d, body=%s", status, body)
	}
	collected := l2CollectMetrics(t, reader)
	sawHistogram := false
	sawObservable := false
	for _, scope := range collected.ScopeMetrics {
		if scope.Scope.Name != "merge-train/observe" {
			t.Errorf("metric scope = %q, want merge-train/observe", scope.Scope.Name)
		}
		for _, metric := range scope.Metrics {
			switch data := metric.Data.(type) {
			case metricdata.Histogram[float64]:
				if metric.Name == "merge_train_operation_duration_seconds" && len(data.DataPoints) > 0 && data.DataPoints[0].Count > 0 {
					sawHistogram = true
				}
			case metricdata.Gauge[float64]:
				if len(data.DataPoints) > 0 {
					sawObservable = true
				}
			case metricdata.Sum[float64]:
				if len(data.DataPoints) > 0 {
					sawObservable = true
				}
			case metricdata.Sum[int64]:
				if len(data.DataPoints) > 0 {
					sawObservable = true
				}
			}
		}
	}
	if !sawHistogram {
		t.Fatalf("provider did not receive merge_train_operation_duration_seconds histogram: %+v", collected)
	}
	if !sawObservable {
		t.Fatalf("provider did not receive observable gauge or counter samples: %+v", collected)
	}
}

// TestHarnessL2RestartPreservesState checks Restart reuses substitutes and preserves project state while replacing the HTTP listener.
func TestHarnessL2RestartPreservesState(t *testing.T) {
	h := l2StartHarness(t, WithClockStart(time.Date(2026, 6, 7, 8, 9, 10, 0, time.UTC)))
	originalFake := h.GitHub()
	originalRepo := h.Repo()
	originalClock := h.Clock()
	originalDir := h.ProjectDir()
	if status, _, body := l2Do(t, h, http.MethodPost, "/api/v1/trains/main/pause",
		`{"reason":"maintenance","requested_by":"ops"}`, nil); status != http.StatusOK {
		t.Fatalf("POST train.pause status = %d, body=%s", status, body)
	}
	h.WaitIdle()
	h.Restart()
	if h.GitHub() != originalFake || h.Repo() != originalRepo || h.Clock() != originalClock || h.ProjectDir() != originalDir {
		t.Fatal("Restart replaced sandbox substitutes or project directory")
	}
	if status, _, body := l2Do(t, h, http.MethodGet, "/ready", "", nil); status != http.StatusOK {
		t.Fatalf("GET /ready after Restart status = %d, body=%s", status, body)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	var paused int
	if err := h.ReadOnlyDB().QueryRowContext(ctx, "SELECT paused FROM targets WHERE target = ?", "main").Scan(&paused); err != nil {
		t.Fatalf("reading paused state after Restart: %v", err)
	}
	if paused != 1 {
		t.Fatalf("paused after Restart = %d, want 1", paused)
	}
	h.WaitIdle()
}

// TestHarnessL2WaitCleanup checks virtual clock cleanup removes expired events through the L2 harness.
func TestHarnessL2WaitCleanup(t *testing.T) {
	retention := 30 * 24 * time.Hour
	h := l2StartHarness(t,
		WithConfigOverride("train.cleanup-interval", time.Minute),
		WithConfigOverride("train.history-retention", retention),
		WithConfigOverride("train.event-retention", retention),
	)
	if status, _, body := l2Do(t, h, http.MethodPost, "/api/v1/trains/main/pause",
		`{"reason":"maintenance","requested_by":"ops"}`, nil); status != http.StatusOK {
		t.Fatalf("POST train.pause status = %d, body=%s", status, body)
	}
	if status, _, body := l2Do(t, h, http.MethodPost, "/api/v1/trains/main/resume",
		`{"requested_by":"ops"}`, nil); status != http.StatusOK {
		t.Fatalf("POST train.resume status = %d, body=%s", status, body)
	}
	h.WaitIdle()
	db := h.ReadOnlyDB()
	var before int
	if err := db.QueryRow("SELECT COUNT(*) FROM events").Scan(&before); err != nil {
		t.Fatalf("counting events before cleanup: %v", err)
	}
	if before != 2 {
		t.Fatalf("events before cleanup = %d, want 2", before)
	}
	h.Clock().Advance(retention + 24*time.Hour)
	h.WaitCleanup()
	var after int
	if err := db.QueryRow("SELECT COUNT(*) FROM events").Scan(&after); err != nil {
		t.Fatalf("counting events after cleanup: %v", err)
	}
	if after != 0 {
		t.Fatalf("events after cleanup = %d, want 0", after)
	}
	status, _, body := l2Do(t, h, http.MethodGet, "/api/v1/trains/main/status", "", nil)
	if status != http.StatusOK {
		t.Fatalf("GET train.status after cleanup status = %d, body=%s", status, body)
	}
	var document map[string]any
	if err := json.Unmarshal(body, &document); err != nil {
		t.Fatalf("decoding train.status response: %v", err)
	}
	if cursor, _ := document["cursor"].(float64); cursor != 2 {
		t.Fatalf("target cursor after cleanup = %#v, want 2", document["cursor"])
	}
	if status, _, body := l2Do(t, h, http.MethodPost, "/api/v1/trains/main/pause",
		`{"reason":"again","requested_by":"ops"}`, nil); status != http.StatusOK {
		t.Fatalf("POST train.pause after cleanup status = %d, body=%s", status, body)
	}
	var nextID int64
	if err := db.QueryRow("SELECT MAX(id) FROM events").Scan(&nextID); err != nil {
		t.Fatalf("reading max event id: %v", err)
	}
	if nextID <= 2 {
		t.Fatalf("new event id = %d, want greater than 2", nextID)
	}
}
