package train

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	speedconfig "github.com/vislake/speed/pkg/config"
	jsonformat "github.com/vislake/speed/pkg/config/format/json"
	yamlformat "github.com/vislake/speed/pkg/config/format/yaml"
	filesource "github.com/vislake/speed/pkg/config/source/file"
	"github.com/vislake/speed/pkg/core"

	"github.com/wangzw/merge-train/internal/problem"
)

func newTrainConfigTestRegistry(t *testing.T, document, filename string, format core.Module) *core.Registry {
	t.Helper()
	path := filepath.Join(t.TempDir(), filename)
	if err := os.WriteFile(path, []byte(document), 0o600); err != nil {
		t.Fatalf("writing config document: %v", err)
	}
	reg := core.New()
	reg.Register(speedconfig.Module())
	reg.Register(format)
	reg.Register(filesource.Module())
	reg.Register(core.Module{
		Name:      "host",
		Resources: []any{speedconfig.HostIdentity{DefaultLocator: "file:" + path}},
	})
	reg.Register(core.Module{
		Name:      "train-schema",
		Resources: []any{trainConfigSchema(), githubConfigSchema()},
	})
	reader, err := speedconfig.Load(t.Context(), reg, nil)
	if err != nil {
		t.Fatalf("loading config: %v", err)
	}
	reg.Supply(reader, speedconfig.ModuleName)
	return reg
}

func readTrainConfigJSON(t *testing.T, document string) (Config, error) {
	t.Helper()
	return readConfig(newTrainConfigTestRegistry(t, document, "config.json", jsonformat.Module()))
}

func readTrainConfigYAML(t *testing.T, document string) (Config, error) {
	t.Helper()
	return readConfig(newTrainConfigTestRegistry(t, document, "config.yaml", yamlformat.Module()))
}

func trainConfigJSON(t *testing.T, train map[string]any) string {
	t.Helper()
	payload := map[string]any{}
	if train != nil {
		payload["train"] = train
	}
	data, err := json.Marshal(payload)
	if err != nil {
		t.Fatalf("marshaling config document: %v", err)
	}
	return string(data)
}

func validTrainConfigMap() map[string]any {
	return map[string]any{
		"default-target":  "main",
		"allowed-targets": []any{"main", "integ/*"},
	}
}

func intPtrForTest(v int) *int { return &v }

// TestConfigSchemaDeclaresKeysDefaultsAndRequiredTarget checks both schemas expose the documented keys, defaults and required item.
func TestConfigSchemaDeclaresKeysDefaultsAndRequiredTarget(t *testing.T) {
	trainSchema := trainConfigSchema()
	if trainSchema.Namespace != ConfigNamespace || ConfigNamespace != "train" {
		t.Errorf("train namespace = %q, want %q", trainSchema.Namespace, "train")
	}
	if len(trainSchema.Mounts) != 1 {
		t.Fatalf("train schema mounts = %d, want 1", len(trainSchema.Mounts))
	}
	prototype, ok := trainSchema.Mounts[0].Value.(*trainConfigDocument)
	if !ok {
		t.Fatalf("train schema prototype type = %T, want *trainConfigDocument", trainSchema.Mounts[0].Value)
	}
	wantPrototype := trainConfigDocument{
		MaxTargets:       defaultMaxTargets,
		TrainCapacity:    defaultTrainCapacity,
		PollInterval:     defaultPollIntervalText,
		FailureTimeout:   defaultFailureTimeoutText,
		HistoryRetention: defaultHistoryRetentionText,
		EventRetention:   defaultEventRetentionText,
		CleanupInterval:  defaultCleanupIntervalText,
	}
	if !reflect.DeepEqual(*prototype, wantPrototype) {
		t.Errorf("train schema defaults = %+v, want %+v", *prototype, wantPrototype)
	}
	wantTrainItems := []string{
		"default-target",
		"allowed-targets",
		"max-targets",
		"train-capacity",
		"poll-interval",
		"failure-timeout",
		"max-concurrent-jobs",
		"self-hosted-labels",
		"history-retention",
		"event-retention",
		"cleanup-interval",
	}
	if len(trainSchema.Items) != len(wantTrainItems) {
		t.Fatalf("train schema items = %d, want %d", len(trainSchema.Items), len(wantTrainItems))
	}
	for _, key := range wantTrainItems {
		item, found := trainSchema.Items[key]
		if !found {
			t.Errorf("train schema declares no item %q", key)
			continue
		}
		if item.Origins != speedconfig.OriginPrimary {
			t.Errorf("train item %q origins = %v, want primary only", key, item.Origins)
		}
		wantRequired := key == "default-target"
		if item.Required != wantRequired {
			t.Errorf("train item %q required = %v, want %v", key, item.Required, wantRequired)
		}
	}

	githubSchema := githubConfigSchema()
	if githubSchema.Namespace != "github" {
		t.Errorf("github namespace = %q, want %q", githubSchema.Namespace, "github")
	}
	if len(githubSchema.Mounts) != 1 {
		t.Fatalf("github schema mounts = %d, want 1", len(githubSchema.Mounts))
	}
	githubProto, ok := githubSchema.Mounts[0].Value.(*githubConfigDocument)
	if !ok {
		t.Fatalf("github schema prototype type = %T, want *githubConfigDocument", githubSchema.Mounts[0].Value)
	}
	if *githubProto != (githubConfigDocument{BaseURL: defaultGitHubBaseURL}) {
		t.Errorf("github schema defaults = %+v, want base-url %q", *githubProto, defaultGitHubBaseURL)
	}
	wantGitHubItems := []string{"owner", "repo", "base-url"}
	if len(githubSchema.Items) != len(wantGitHubItems) {
		t.Fatalf("github schema items = %d, want %d", len(githubSchema.Items), len(wantGitHubItems))
	}
	for _, key := range wantGitHubItems {
		item, found := githubSchema.Items[key]
		if !found {
			t.Errorf("github schema declares no item %q", key)
			continue
		}
		if item.Origins != speedconfig.OriginPrimary {
			t.Errorf("github item %q origins = %v, want primary only", key, item.Origins)
		}
		if item.Required {
			t.Errorf("github item %q is required, want optional", key)
		}
	}
}

// TestConfigReadsDefaultsOverridesAndYAML checks defaults, partial and full JSON overrides, and YAML kebab-case keys.
func TestConfigReadsDefaultsOverridesAndYAML(t *testing.T) {
	got, err := readTrainConfigJSON(t, `{"train":{"default-target":"main"}}`)
	if err != nil {
		t.Fatalf("readConfig() defaults error = %v", err)
	}
	want := defaultConfig()
	want.DefaultTarget = "main"
	want.AllowedTargets = []string{"main"}
	want.GitHub.BaseURL = defaultGitHubBaseURL
	if !reflect.DeepEqual(got, want) {
		t.Errorf("readConfig() defaults = %+v, want %+v", got, want)
	}

	got, err = readTrainConfigJSON(t, `{"train":{"default-target":"main","allowed-targets":[]}}`)
	if err != nil {
		t.Fatalf("readConfig() empty allowed-targets error = %v", err)
	}
	emptyAllowedWant := defaultConfig()
	emptyAllowedWant.DefaultTarget = "main"
	emptyAllowedWant.AllowedTargets = []string{"main"}
	if !reflect.DeepEqual(got, emptyAllowedWant) {
		t.Errorf("readConfig() empty allowed-targets = %+v, want %+v", got, emptyAllowedWant)
	}

	got, err = readTrainConfigJSON(t, `{
		"train": {
			"default-target": "integ/release-1",
			"allowed-targets": ["main", "integ/*"],
			"max-targets": 1000,
			"train-capacity": 16,
			"poll-interval": "45s",
			"failure-timeout": "1h30m",
			"max-concurrent-jobs": 20,
			"self-hosted-labels": ["self-hosted-linux", "gpu"],
			"history-retention": "90d",
			"event-retention": "2160h",
			"cleanup-interval": "15m"
		},
		"github": {
			"owner": "example",
			"repo": "project",
			"base-url": "http://127.0.0.1:1234"
		}
	}`)
	if err != nil {
		t.Fatalf("readConfig() overrides error = %v", err)
	}
	want = Config{
		DefaultTarget:     "integ/release-1",
		AllowedTargets:    []string{"main", "integ/*"},
		MaxTargets:        1000,
		TrainCapacity:     16,
		PollInterval:      45 * time.Second,
		FailureTimeout:    90 * time.Minute,
		MaxConcurrentJobs: intPtrForTest(20),
		SelfHostedLabels:  []string{"self-hosted-linux", "gpu"},
		HistoryRetention:  90 * 24 * time.Hour,
		EventRetention:    90 * 24 * time.Hour,
		CleanupInterval:   15 * time.Minute,
		GitHub: GitHubConfig{
			Owner:   "example",
			Repo:    "project",
			BaseURL: "http://127.0.0.1:1234",
		},
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("readConfig() overrides = %+v, want %+v", got, want)
	}

	got, err = readTrainConfigJSON(t, `{"train":{"default-target":"main","train-capacity":4},"github":{"owner":"o","repo":"r"}}`)
	if err != nil {
		t.Fatalf("readConfig() partial override error = %v", err)
	}
	want = defaultConfig()
	want.DefaultTarget = "main"
	want.AllowedTargets = []string{"main"}
	want.TrainCapacity = 4
	want.GitHub.Owner = "o"
	want.GitHub.Repo = "r"
	if !reflect.DeepEqual(got, want) {
		t.Errorf("readConfig() partial override = %+v, want %+v", got, want)
	}

	got, err = readTrainConfigYAML(t, `
train:
  default-target: main
  allowed-targets: [main, "integ/*"]
  max-targets: 32
  train-capacity: 4
  poll-interval: 5s
  failure-timeout: 45m
  max-concurrent-jobs: 10
  self-hosted-labels: [self-hosted-linux]
  history-retention: 30d
  event-retention: 720h
  cleanup-interval: 5m
github:
  owner: o
  repo: r
`)
	if err != nil {
		t.Fatalf("readConfig() YAML error = %v", err)
	}
	if got.MaxTargets != 32 || got.TrainCapacity != 4 || got.PollInterval != 5*time.Second ||
		got.FailureTimeout != 45*time.Minute || got.MaxConcurrentJobs == nil || *got.MaxConcurrentJobs != 10 ||
		!reflect.DeepEqual(got.SelfHostedLabels, []string{"self-hosted-linux"}) ||
		got.HistoryRetention != 30*24*time.Hour || got.EventRetention != 30*24*time.Hour ||
		got.CleanupInterval != 5*time.Minute || got.GitHub.Owner != "o" || got.GitHub.Repo != "r" {
		t.Errorf("readConfig() YAML = %+v, want parsed kebab-case keys", got)
	}
}

// TestConfigValidationRejectsInvalidValues checks each invalid configuration value yields a ConfigError with key and raw value.
func TestConfigValidationRejectsInvalidValues(t *testing.T) {
	cases := []struct {
		name      string
		document  string
		wantKey   string
		wantValue string
	}{
		{name: "missing default target", document: `{}`, wantKey: "train.default-target", wantValue: ""},
		{name: "empty default target", document: `{"train":{"default-target":""}}`, wantKey: "train.default-target", wantValue: ""},
		{
			name:      "allowed target bad pattern",
			document:  trainConfigJSON(t, map[string]any{"default-target": "main", "allowed-targets": []any{"["}}),
			wantKey:   "train.allowed-targets",
			wantValue: "[",
		},
		{
			name:      "allowed target empty pattern",
			document:  trainConfigJSON(t, map[string]any{"default-target": "main", "allowed-targets": []any{""}}),
			wantKey:   "train.allowed-targets",
			wantValue: "",
		},
		{
			name:      "default target does not match",
			document:  trainConfigJSON(t, map[string]any{"default-target": "main", "allowed-targets": []any{"integ/*"}}),
			wantKey:   "train.default-target",
			wantValue: "main",
		},
		{name: "max targets zero", document: trainConfigJSON(t, map[string]any{"default-target": "main", "max-targets": 0}), wantKey: "train.max-targets", wantValue: "0"},
		{name: "max targets over limit", document: trainConfigJSON(t, map[string]any{"default-target": "main", "max-targets": 1001}), wantKey: "train.max-targets", wantValue: "1001"},
		{name: "max targets negative", document: trainConfigJSON(t, map[string]any{"default-target": "main", "max-targets": -1}), wantKey: "train.max-targets", wantValue: "-1"},
		{name: "train capacity zero", document: trainConfigJSON(t, map[string]any{"default-target": "main", "train-capacity": 0}), wantKey: "train.train-capacity", wantValue: "0"},
		{name: "train capacity negative", document: trainConfigJSON(t, map[string]any{"default-target": "main", "train-capacity": -2}), wantKey: "train.train-capacity", wantValue: "-2"},
		{name: "poll interval zero", document: trainConfigJSON(t, map[string]any{"default-target": "main", "poll-interval": "0s"}), wantKey: "train.poll-interval", wantValue: "0s"},
		{name: "poll interval negative", document: trainConfigJSON(t, map[string]any{"default-target": "main", "poll-interval": "-5s"}), wantKey: "train.poll-interval", wantValue: "-5s"},
		{name: "poll interval malformed", document: trainConfigJSON(t, map[string]any{"default-target": "main", "poll-interval": "bogus"}), wantKey: "train.poll-interval", wantValue: "bogus"},
		{name: "failure timeout zero", document: trainConfigJSON(t, map[string]any{"default-target": "main", "failure-timeout": "0s"}), wantKey: "train.failure-timeout", wantValue: "0s"},
		{name: "failure timeout negative", document: trainConfigJSON(t, map[string]any{"default-target": "main", "failure-timeout": "-1m"}), wantKey: "train.failure-timeout", wantValue: "-1m"},
		{name: "failure timeout malformed", document: trainConfigJSON(t, map[string]any{"default-target": "main", "failure-timeout": "later"}), wantKey: "train.failure-timeout", wantValue: "later"},
		{name: "max concurrent jobs zero", document: trainConfigJSON(t, map[string]any{"default-target": "main", "max-concurrent-jobs": 0}), wantKey: "train.max-concurrent-jobs", wantValue: "0"},
		{name: "max concurrent jobs negative", document: trainConfigJSON(t, map[string]any{"default-target": "main", "max-concurrent-jobs": -3}), wantKey: "train.max-concurrent-jobs", wantValue: "-3"},
		{name: "self hosted empty label", document: trainConfigJSON(t, map[string]any{"default-target": "main", "self-hosted-labels": []any{""}}), wantKey: "train.self-hosted-labels", wantValue: ""},
		{name: "self hosted duplicate", document: trainConfigJSON(t, map[string]any{"default-target": "main", "self-hosted-labels": []any{"a", "a"}}), wantKey: "train.self-hosted-labels", wantValue: "a"},
		{name: "self hosted reserved hosted", document: trainConfigJSON(t, map[string]any{"default-target": "main", "self-hosted-labels": []any{"hosted"}}), wantKey: "train.self-hosted-labels", wantValue: "hosted"},
		{name: "self hosted reserved hosted case", document: trainConfigJSON(t, map[string]any{"default-target": "main", "self-hosted-labels": []any{"Hosted"}}), wantKey: "train.self-hosted-labels", wantValue: "Hosted"},
		{name: "history retention below minimum", document: trainConfigJSON(t, map[string]any{"default-target": "main", "history-retention": "29d"}), wantKey: "train.history-retention", wantValue: "29d"},
		{name: "history retention partial day", document: trainConfigJSON(t, map[string]any{"default-target": "main", "history-retention": "1.5d"}), wantKey: "train.history-retention", wantValue: "1.5d"},
		{name: "history retention malformed", document: trainConfigJSON(t, map[string]any{"default-target": "main", "history-retention": "long"}), wantKey: "train.history-retention", wantValue: "long"},
		{name: "event retention below minimum", document: trainConfigJSON(t, map[string]any{"default-target": "main", "event-retention": "29d"}), wantKey: "train.event-retention", wantValue: "29d"},
		{name: "event retention malformed", document: trainConfigJSON(t, map[string]any{"default-target": "main", "event-retention": "-"}), wantKey: "train.event-retention", wantValue: "-"},
		{name: "cleanup interval below minimum", document: trainConfigJSON(t, map[string]any{"default-target": "main", "cleanup-interval": "30s"}), wantKey: "train.cleanup-interval", wantValue: "30s"},
		{name: "cleanup interval zero", document: trainConfigJSON(t, map[string]any{"default-target": "main", "cleanup-interval": "0s"}), wantKey: "train.cleanup-interval", wantValue: "0s"},
		{name: "cleanup interval malformed", document: trainConfigJSON(t, map[string]any{"default-target": "main", "cleanup-interval": "soon"}), wantKey: "train.cleanup-interval", wantValue: "soon"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := readTrainConfigJSON(t, tc.document)
			if err == nil {
				t.Fatal("readConfig() error = nil, want ConfigError")
			}
			var configErr *problem.ConfigError
			if !errors.As(err, &configErr) {
				t.Fatalf("readConfig() error = %T %v, want *problem.ConfigError", err, err)
			}
			if configErr.Key != tc.wantKey {
				t.Errorf("ConfigError.Key = %q, want %q", configErr.Key, tc.wantKey)
			}
			if configErr.Value != tc.wantValue {
				t.Errorf("ConfigError.Value = %q, want %q", configErr.Value, tc.wantValue)
			}
			if strings.TrimSpace(configErr.Detail) == "" {
				t.Error("ConfigError.Detail is empty, want a reason")
			}
		})
	}
}

// TestConfigValidationAcceptsBoundaries checks the inclusive limits and optional values that are valid.
func TestConfigValidationAcceptsBoundaries(t *testing.T) {
	cases := []map[string]any{
		{"default-target": "main", "max-targets": 1, "train-capacity": 1},
		{"default-target": "main", "max-targets": 1000},
		{"default-target": "main", "poll-interval": "1ms", "failure-timeout": "1s"},
		{"default-target": "main", "max-concurrent-jobs": 1},
		{"default-target": "main", "max-concurrent-jobs": nil},
		{"default-target": "main", "self-hosted-labels": []any{}},
		{"default-target": "main", "self-hosted-labels": []any{"self-hosted-linux", "gpu"}},
		{"default-target": "main", "history-retention": "30d", "event-retention": "720h", "cleanup-interval": "1m"},
		{"default-target": "integ/release-1", "allowed-targets": []any{"integ/*"}},
		{"default-target": "a/b/c", "allowed-targets": []any{"*"}},
	}
	for i, train := range cases {
		document := trainConfigJSON(t, train)
		got, err := readTrainConfigJSON(t, document)
		if err != nil {
			t.Errorf("case %d (%s): readConfig() error = %v, want valid", i, document, err)
			continue
		}
		if got.DefaultTarget == "" {
			t.Errorf("case %d: DefaultTarget empty", i)
		}
	}
}

// TestConfigTargetMatching checks match-all star differs from path.Match patterns and default targets must match.
func TestConfigTargetMatching(t *testing.T) {
	cases := []struct {
		patterns []string
		target   string
		want     bool
	}{
		{patterns: []string{"*"}, target: "main", want: true},
		{patterns: []string{"*"}, target: "integ/release-1", want: true},
		{patterns: []string{"*"}, target: "a/b/c", want: true},
		{patterns: []string{"integ/*"}, target: "integ/release-1", want: true},
		{patterns: []string{"integ/*"}, target: "integ/a/b", want: false},
		{patterns: []string{"integ/*"}, target: "feature/x", want: false},
		{patterns: []string{"integ*"}, target: "integration", want: true},
		{patterns: []string{"integ*"}, target: "integ/release-1", want: false},
		{patterns: []string{"feature/*", "main"}, target: "main", want: true},
		{patterns: []string{"feature/*", "main"}, target: "feature/a", want: true},
		{patterns: []string{"feature/*", "main"}, target: "feature/a/b", want: false},
		{patterns: nil, target: "main", want: false},
	}
	for _, tc := range cases {
		if got := targetAllowed(tc.patterns, tc.target); got != tc.want {
			t.Errorf("targetAllowed(%v, %q) = %v, want %v", tc.patterns, tc.target, got, tc.want)
		}
		cfg := Config{AllowedTargets: tc.patterns}
		if got := cfg.allowsTarget(tc.target); got != tc.want {
			t.Errorf("Config.allowsTarget(%q) = %v, want %v", tc.target, got, tc.want)
		}
	}

	if _, err := readTrainConfigJSON(t, trainConfigJSON(t, map[string]any{"default-target": "integ/a/b", "allowed-targets": []any{"integ/*"}})); err == nil {
		t.Error("default-target integ/a/b with allowed integ/* error = nil, want ConfigError")
	} else {
		var configErr *problem.ConfigError
		if !errors.As(err, &configErr) || configErr.Key != "train.default-target" {
			t.Errorf("error = %v, want train.default-target ConfigError", err)
		}
	}
}

// TestConfigValidateDirect checks programmatic Config validation reports keys and formatted values.
func TestConfigValidateDirect(t *testing.T) {
	valid := func() Config {
		cfg := defaultConfig()
		cfg.DefaultTarget = "main"
		cfg.AllowedTargets = []string{"main", "integ/*"}
		cfg.GitHub.Owner = "example"
		cfg.GitHub.Repo = "project"
		return cfg
	}
	cases := []struct {
		name      string
		mutate    func(*Config)
		wantKey   string
		wantValue string
	}{
		{name: "default target empty", mutate: func(c *Config) { c.DefaultTarget = "" }, wantKey: "train.default-target", wantValue: ""},
		{name: "default target unmatched", mutate: func(c *Config) { c.DefaultTarget = "other"; c.AllowedTargets = []string{"main"} }, wantKey: "train.default-target", wantValue: "other"},
		{name: "allowed bad pattern", mutate: func(c *Config) { c.AllowedTargets = []string{"["} }, wantKey: "train.allowed-targets", wantValue: "["},
		{name: "max targets zero", mutate: func(c *Config) { c.MaxTargets = 0 }, wantKey: "train.max-targets", wantValue: "0"},
		{name: "max targets over", mutate: func(c *Config) { c.MaxTargets = 1001 }, wantKey: "train.max-targets", wantValue: "1001"},
		{name: "capacity zero", mutate: func(c *Config) { c.TrainCapacity = 0 }, wantKey: "train.train-capacity", wantValue: "0"},
		{name: "poll zero", mutate: func(c *Config) { c.PollInterval = 0 }, wantKey: "train.poll-interval", wantValue: "0s"},
		{name: "poll negative", mutate: func(c *Config) { c.PollInterval = -5 * time.Second }, wantKey: "train.poll-interval", wantValue: "-5s"},
		{name: "failure zero", mutate: func(c *Config) { c.FailureTimeout = 0 }, wantKey: "train.failure-timeout", wantValue: "0s"},
		{name: "failure negative", mutate: func(c *Config) { c.FailureTimeout = -2 * time.Minute }, wantKey: "train.failure-timeout", wantValue: "-2m"},
		{name: "max concurrent zero", mutate: func(c *Config) { c.MaxConcurrentJobs = intPtrForTest(0) }, wantKey: "train.max-concurrent-jobs", wantValue: "0"},
		{name: "self hosted duplicate", mutate: func(c *Config) { c.SelfHostedLabels = []string{"a", "a"} }, wantKey: "train.self-hosted-labels", wantValue: "a"},
		{name: "self hosted reserved", mutate: func(c *Config) { c.SelfHostedLabels = []string{"hosted"} }, wantKey: "train.self-hosted-labels", wantValue: "hosted"},
		{name: "history retention", mutate: func(c *Config) { c.HistoryRetention = 29 * 24 * time.Hour }, wantKey: "train.history-retention", wantValue: "29d"},
		{name: "event retention", mutate: func(c *Config) { c.EventRetention = 29 * 24 * time.Hour }, wantKey: "train.event-retention", wantValue: "29d"},
		{name: "cleanup interval", mutate: func(c *Config) { c.CleanupInterval = 59 * time.Second }, wantKey: "train.cleanup-interval", wantValue: "59s"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cfg := valid()
			tc.mutate(&cfg)
			err := cfg.validate()
			var configErr *problem.ConfigError
			if !errors.As(err, &configErr) {
				t.Fatalf("validate() error = %v, want *problem.ConfigError", err)
			}
			if configErr.Key != tc.wantKey || configErr.Value != tc.wantValue {
				t.Errorf("ConfigError = {Key:%q Value:%q}, want {Key:%q Value:%q}", configErr.Key, configErr.Value, tc.wantKey, tc.wantValue)
			}
		})
	}
	if err := valid().validate(); err != nil {
		t.Errorf("valid Config.validate() error = %v, want nil", err)
	}
}

// TestConfigRetentionAndDurationParsing checks retention text forms and compact duration formatting.
func TestConfigRetentionAndDurationParsing(t *testing.T) {
	retentionCases := []struct {
		raw     string
		want    time.Duration
		wantErr bool
	}{
		{raw: "90d", want: 90 * 24 * time.Hour},
		{raw: "30d", want: 30 * 24 * time.Hour},
		{raw: "2160h", want: 90 * 24 * time.Hour},
		{raw: "720h", want: 30 * 24 * time.Hour},
		{raw: "29d", wantErr: true},
		{raw: "719h", wantErr: true},
		{raw: "1.5d", wantErr: true},
		{raw: "bogus", wantErr: true},
		{raw: "", wantErr: true},
	}
	for _, tc := range retentionCases {
		got, err := parseRetention("train.history-retention", tc.raw)
		if tc.wantErr {
			if err == nil {
				t.Errorf("parseRetention(%q) error = nil, want error", tc.raw)
			} else if _, ok := err.(*problem.ConfigError); !ok {
				t.Errorf("parseRetention(%q) error type = %T, want *problem.ConfigError", tc.raw, err)
			}
			continue
		}
		if err != nil {
			t.Errorf("parseRetention(%q) error = %v", tc.raw, err)
			continue
		}
		if got != tc.want {
			t.Errorf("parseRetention(%q) = %v, want %v", tc.raw, got, tc.want)
		}
	}

	formatCases := []struct {
		in   time.Duration
		want string
	}{
		{in: 90 * 24 * time.Hour, want: "90d"},
		{in: 30 * 24 * time.Hour, want: "30d"},
		{in: 24 * time.Hour, want: "1d"},
		{in: 36 * time.Hour, want: "36h"},
		{in: 20 * time.Second, want: "20s"},
		{in: 30 * time.Minute, want: "30m"},
		{in: time.Hour, want: "1h"},
		{in: 90 * time.Second, want: "1m30s"},
		{in: 1500 * time.Millisecond, want: "1.5s"},
		{in: time.Hour + 30*time.Second, want: "1h30s"},
		{in: 0, want: "0s"},
		{in: -30 * time.Minute, want: "-30m"},
	}
	for _, tc := range formatCases {
		if got := formatDuration(tc.in); got != tc.want {
			t.Errorf("formatDuration(%v) = %q, want %q", tc.in, got, tc.want)
		}
	}
}

type trainTestConfigReader struct {
	calls    []string
	err      error
	failPath string
}

func (r *trainTestConfigReader) Decode(path string, _ any) error {
	r.calls = append(r.calls, path)
	if r.err != nil && (r.failPath == "" || r.failPath == path) {
		return r.err
	}
	return nil
}

// TestConfigReadAndDecodeErrors checks reader resolution, both decoded namespaces and decode error propagation.
func TestConfigReadAndDecodeErrors(t *testing.T) {
	if _, err := readConfig(core.New()); !errors.Is(err, core.ErrMissingProvider) {
		t.Errorf("readConfig() without reader error = %v, want ErrMissingProvider", err)
	}

	sentinel := errors.New("decode failed")
	reader := &trainTestConfigReader{err: sentinel}
	_, err := decodeConfig(reader)
	if !errors.Is(err, sentinel) {
		t.Errorf("decodeConfig() error = %v, want sentinel", err)
	}
	var configErr *problem.ConfigError
	if errors.As(err, &configErr) {
		t.Errorf("decodeConfig() mapped decode error to ConfigError: %v", err)
	}

	recording := &trainTestConfigReader{}
	_, err = decodeConfig(recording)
	if err == nil {
		t.Fatal("decodeConfig() with zero documents error = nil, want missing default target error")
	}
	if !reflect.DeepEqual(recording.calls, []string{ConfigNamespace, githubConfigNamespace}) {
		t.Errorf("decoded paths = %v, want [%s %s]", recording.calls, ConfigNamespace, githubConfigNamespace)
	}
	if _, ok := err.(*problem.ConfigError); !ok {
		t.Errorf("decodeConfig() zero documents error type = %T, want *problem.ConfigError", err)
	}
}
