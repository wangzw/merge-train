package observe

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	speedconfig "github.com/vislake/speed/pkg/config"
	jsonformat "github.com/vislake/speed/pkg/config/format/json"
	yamlformat "github.com/vislake/speed/pkg/config/format/yaml"
	filesource "github.com/vislake/speed/pkg/config/source/file"
	"github.com/vislake/speed/pkg/core"
	"github.com/wangzw/merge-train/internal/problem"
)

func readObserveConfigDocument(t *testing.T, document string) (Config, error) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "config.json")
	if err := os.WriteFile(path, []byte(document), 0o600); err != nil {
		t.Fatalf("writing config document: %v", err)
	}
	reg := core.New()
	reg.Register(speedconfig.Module())
	reg.Register(jsonformat.Module())
	reg.Register(filesource.Module())
	reg.Register(core.Module{
		Name: "host",
		Resources: []any{
			speedconfig.HostIdentity{DefaultLocator: "file:" + path},
		},
	})
	reg.Register(core.Module{
		Name:      "observe-schema",
		Resources: []any{schema()},
	})
	reader, err := speedconfig.Load(t.Context(), reg, nil)
	if err != nil {
		t.Fatalf("loading config: %v", err)
	}
	reg.Supply(reader, speedconfig.ModuleName)
	return readConfig(reg)
}

func readObserveYAMLConfigDocument(t *testing.T, document string) (Config, error) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "config.yaml")
	if err := os.WriteFile(path, []byte(document), 0o600); err != nil {
		t.Fatalf("writing YAML config document: %v", err)
	}
	reg := core.New()
	reg.Register(speedconfig.Module())
	reg.Register(yamlformat.Module())
	reg.Register(filesource.Module())
	reg.Register(core.Module{
		Name: "host",
		Resources: []any{
			speedconfig.HostIdentity{DefaultLocator: "file:" + path},
		},
	})
	reg.Register(core.Module{
		Name:      "observe-schema",
		Resources: []any{schema()},
	})
	reader, err := speedconfig.Load(t.Context(), reg, nil)
	if err != nil {
		return Config{}, err
	}
	reg.Supply(reader, speedconfig.ModuleName)
	return readConfig(reg)
}

// TestConfigSchemaDefaults checks the observe schema namespace, every item origin,
// and the five documented defaults.
func TestConfigSchemaDefaults(t *testing.T) {
	declared := schema()
	if declared.Namespace != ConfigNamespace {
		t.Errorf("schema namespace = %q, want %q", declared.Namespace, ConfigNamespace)
	}
	if len(declared.Mounts) != 1 {
		t.Fatalf("schema mounts = %d, want 1", len(declared.Mounts))
	}
	prototype, ok := declared.Mounts[0].Value.(*Config)
	if !ok {
		t.Fatalf("schema prototype type = %T, want *Config", declared.Mounts[0].Value)
	}
	wantDefaults := Config{
		TrainEndpoint:  "api",
		PageSize:       200,
		ReportWindow:   24 * time.Hour,
		Metrics:        true,
		MetricsTimeout: 2 * time.Second,
	}
	if *prototype != wantDefaults {
		t.Errorf("schema defaults = %+v, want %+v", *prototype, wantDefaults)
	}
	wantItems := []string{schemaTrainEndpointItem, schemaPageSizeItem, schemaReportWindowItem, schemaMetricsItem, schemaMetricsTimeoutItem}
	if len(declared.Items) != len(wantItems) {
		t.Fatalf("schema items = %d, want %d", len(declared.Items), len(wantItems))
	}
	for _, item := range wantItems {
		metadata, found := declared.Items[item]
		if !found {
			t.Errorf("schema declares no item %q", item)
			continue
		}
		if metadata.Origins != speedconfig.OriginPrimary {
			t.Errorf("item %q origins = %v, want primary only", item, metadata.Origins)
		}
	}
}

// TestConfigReadsDefaultsAndOverrides checks decoding an absent observe section
// gives the defaults and a complete section overrides each value.
func TestConfigReadsDefaultsAndOverrides(t *testing.T) {
	got, err := readObserveConfigDocument(t, `{}`)
	if err != nil {
		t.Fatalf("readConfig() error = %v", err)
	}
	if want := defaultConfig(); got != want {
		t.Errorf("readConfig() = %+v, want defaults %+v", got, want)
	}

	got, err = readObserveConfigDocument(t, `{
		"observe": {
			"train-endpoint": "api-train",
			"page-size": 1000,
			"report-window": "48h",
			"metrics": false,
			"metrics-timeout": "1500ms"
		}
	}`)
	if err != nil {
		t.Fatalf("readConfig() override error = %v", err)
	}
	want := Config{
		TrainEndpoint:  "api-train",
		PageSize:       1000,
		ReportWindow:   48 * time.Hour,
		Metrics:        false,
		MetricsTimeout: 1500 * time.Millisecond,
	}
	if got != want {
		t.Errorf("readConfig() override = %+v, want %+v", got, want)
	}

	got, err = readObserveConfigDocument(t, `{"observe":{"page-size":42}}`)
	if err != nil {
		t.Fatalf("readConfig() partial override error = %v", err)
	}
	want = defaultConfig()
	want.PageSize = 42
	if got != want {
		t.Errorf("readConfig() partial override = %+v, want %+v", got, want)
	}
}

type observeConfigReaderStub struct{}

func (observeConfigReaderStub) Decode(path string, target any) error {
	if path != ConfigNamespace {
		return fmt.Errorf("unexpected config path %q", path)
	}
	cfg, ok := target.(*Config)
	if !ok {
		return fmt.Errorf("unexpected decode target %T", target)
	}
	cfg.TrainEndpoint = "stub-endpoint"
	cfg.PageSize = 12
	cfg.ReportWindow = 2 * time.Hour
	cfg.Metrics = false
	cfg.MetricsTimeout = time.Second
	return nil
}

// TestConfigReadAcceptsReaderWritingConfig checks readConfig also decodes through
// the exported Config type when a reader targets it directly.
func TestConfigReadAcceptsReaderWritingConfig(t *testing.T) {
	reg := core.New()
	reg.Register(speedconfig.Module())
	reg.Supply(observeConfigReaderStub{}, speedconfig.ModuleName)
	got, err := readConfig(reg)
	if err != nil {
		t.Fatalf("readConfig() stub error = %v", err)
	}
	want := Config{
		TrainEndpoint:  "stub-endpoint",
		PageSize:       12,
		ReportWindow:   2 * time.Hour,
		Metrics:        false,
		MetricsTimeout: time.Second,
	}
	if got != want {
		t.Errorf("readConfig() stub = %+v, want %+v", got, want)
	}
}

// TestConfigReadReturnsDecodeErrorUnchanged checks readConfig passes the decoder's
// own error through and reports a missing reader.
func TestConfigReadReturnsDecodeErrorUnchanged(t *testing.T) {
	_, err := readObserveConfigDocument(t, `{"observe":{"page-size":"many"}}`)
	if err == nil {
		t.Fatal("readConfig() error = nil, want a decode error")
	}
	if !errors.Is(err, speedconfig.ErrTypeMismatch) {
		t.Errorf("readConfig() error = %v, want ErrTypeMismatch unchanged", err)
	}

	_, err = readConfig(core.New())
	if err == nil {
		t.Fatal("readConfig() without a reader error = nil, want an error")
	}
	if !errors.Is(err, core.ErrMissingProvider) {
		t.Errorf("readConfig() without a reader error = %v, want ErrMissingProvider", err)
	}
}

type observeConfigErrorReaderStub struct {
	err error
}

func (r observeConfigErrorReaderStub) Decode(string, any) error {
	return r.err
}

// TestConfigKebabKeysLoadDesignTemplateYAML checks the observe schema accepts
// the design-template kebab-case YAML snippet and rejects the old underscore keys.
func TestConfigKebabKeysLoadDesignTemplateYAML(t *testing.T) {
	const template = `observe:
  train-endpoint: api-train
  page-size: 100
  report-window: 48h
  metrics: false
  metrics-timeout: 1500ms
`
	got, err := readObserveYAMLConfigDocument(t, template)
	if err != nil {
		t.Fatalf("loading design-template YAML snippet: %v", err)
	}
	want := Config{
		TrainEndpoint:  "api-train",
		PageSize:       100,
		ReportWindow:   48 * time.Hour,
		Metrics:        false,
		MetricsTimeout: 1500 * time.Millisecond,
	}
	if got != want {
		t.Errorf("YAML config = %+v, want %+v", got, want)
	}

	const underscoreKeys = `observe:
  train_endpoint: api
  page_size: 200
  report_window: 24h
  metrics: true
  metrics_timeout: 2s
`
	if _, err := readObserveYAMLConfigDocument(t, underscoreKeys); err == nil {
		t.Fatal("loading underscore observe keys succeeded, want rejection")
	}
}

// TestConfigReadNonSentinelDecodeErrorIsReturned checks readConfig returns a
// reader's non-sentinel decode error instead of falling back to another type.
func TestConfigReadNonSentinelDecodeErrorIsReturned(t *testing.T) {
	customErr := errors.New("custom decode failure")
	reg := core.New()
	reg.Register(speedconfig.Module())
	reg.Supply(observeConfigErrorReaderStub{err: customErr}, speedconfig.ModuleName)
	_, err := readConfig(reg)
	if !errors.Is(err, customErr) {
		t.Fatalf("readConfig() error = %v, want %v unchanged", err, customErr)
	}
}

// TestConfigValidateBoundaries checks every accepted boundary and the ConfigError
// key, value and detail of each rejected value.
func TestConfigValidateBoundaries(t *testing.T) {
	valid := []Config{
		defaultConfig(),
		func() Config {
			c := defaultConfig()
			c.TrainEndpoint = "train"
			c.PageSize = 1
			c.ReportWindow = time.Hour
			c.Metrics = false
			c.MetricsTimeout = time.Nanosecond
			return c
		}(),
		func() Config {
			c := defaultConfig()
			c.PageSize = 1000
			c.ReportWindow = 29 * 24 * time.Hour
			c.MetricsTimeout = time.Second
			return c
		}(),
	}
	for index, cfg := range valid {
		if err := cfg.validate(); err != nil {
			t.Errorf("valid[%d] validate() = %v, want nil", index, err)
		}
	}

	cases := []struct {
		name       string
		mutate     func(*Config)
		wantKey    string
		wantValue  string
		wantDetail string
	}{
		{
			name:       "empty endpoint",
			mutate:     func(c *Config) { c.TrainEndpoint = "" },
			wantKey:    "observe.train-endpoint",
			wantValue:  "",
			wantDetail: "must be non-empty",
		},
		{
			name:       "blank endpoint",
			mutate:     func(c *Config) { c.TrainEndpoint = "   " },
			wantKey:    "observe.train-endpoint",
			wantValue:  "   ",
			wantDetail: "must be non-empty",
		},
		{
			name:       "page size zero",
			mutate:     func(c *Config) { c.PageSize = 0 },
			wantKey:    "observe.page-size",
			wantValue:  "0",
			wantDetail: "must be between 1 and 1000",
		},
		{
			name:       "page size over maximum",
			mutate:     func(c *Config) { c.PageSize = 1001 },
			wantKey:    "observe.page-size",
			wantValue:  "1001",
			wantDetail: "must be between 1 and 1000",
		},
		{
			name:       "report window below minimum",
			mutate:     func(c *Config) { c.ReportWindow = time.Hour - time.Nanosecond },
			wantKey:    "observe.report-window",
			wantValue:  "59m59.999999999s",
			wantDetail: "must be between 1h and 29d",
		},
		{
			name:       "report window above maximum",
			mutate:     func(c *Config) { c.ReportWindow = 29*24*time.Hour + time.Nanosecond },
			wantKey:    "observe.report-window",
			wantValue:  "696h0m0.000000001s",
			wantDetail: "must be between 1h and 29d",
		},
		{
			name:       "metrics timeout zero",
			mutate:     func(c *Config) { c.MetricsTimeout = 0 },
			wantKey:    "observe.metrics-timeout",
			wantValue:  "0s",
			wantDetail: "must be greater than 0",
		},
		{
			name:       "metrics timeout negative",
			mutate:     func(c *Config) { c.MetricsTimeout = -time.Second },
			wantKey:    "observe.metrics-timeout",
			wantValue:  "-1s",
			wantDetail: "must be greater than 0",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cfg := defaultConfig()
			tc.mutate(&cfg)
			err := cfg.validate()
			if err == nil {
				t.Fatal("validate() = nil, want *problem.ConfigError")
			}
			var configErr *problem.ConfigError
			if !errors.As(err, &configErr) {
				t.Fatalf("validate() error type = %T, want *problem.ConfigError", err)
			}
			if configErr.Key != tc.wantKey {
				t.Errorf("ConfigError.Key = %q, want %q", configErr.Key, tc.wantKey)
			}
			if configErr.Value != tc.wantValue {
				t.Errorf("ConfigError.Value = %q, want %q", configErr.Value, tc.wantValue)
			}
			if configErr.Detail != tc.wantDetail {
				t.Errorf("ConfigError.Detail = %q, want %q", configErr.Detail, tc.wantDetail)
			}
		})
	}
}

// TestConfigConstants checks the exported module name and config namespace.
func TestConfigConstants(t *testing.T) {
	if ModuleName != "observe" {
		t.Errorf("ModuleName = %q, want %q", ModuleName, "observe")
	}
	if ConfigNamespace != "observe" {
		t.Errorf("ConfigNamespace = %q, want %q", ConfigNamespace, "observe")
	}
	if !defaultConfig().Metrics {
		t.Error("default metrics flag is not true")
	}
}
